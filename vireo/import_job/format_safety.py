"""Reconcile the card with the files verified during this import."""

from __future__ import annotations

import os
import stat
from pathlib import Path
from typing import TYPE_CHECKING

from import_dedup import compute_file_hash
from import_job.remote_view import RemoteToolError
from import_job.snapshots import _capture_source_snapshots
from ingest import _allowed_source_extensions, discover_source_files
from sidecar_identity import is_sidecar_name, photo_sidecars

if TYPE_CHECKING:
    from import_job.dest_fs import DestFS
    from import_job.destination import _DestContext
    from import_job.import_types import StopCheck
    from import_job.planning import _ImportPlan
    from import_job.state import ImportParams, _ImportBatchState, _ImportRunState
    from import_job.transports import _LocalTransport, _RsyncTransport


def _version(fs: DestFS, path: str) -> tuple[int, ...] | None:
    try:
        if fs.remote is not None and fs.remote.covers(path):
            st = fs.stat(path)
        else:
            st = os.lstat(path)
    except (OSError, RemoteToolError):
        return None
    if not stat.S_ISREG(st.st_mode):
        return None
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


# Windows reports creation time as st_ctime, so a same-size rewrite that
# restores mtime keeps the same version there. Recheck those bytes.
_STAT_MISSES_REWRITES = os.name == "nt"


def remember_verified(state: _ImportRunState, fs: DestFS, path: str, digest: str | None = None) -> None:
    state.verified_versions.setdefault(path, _version(fs, path))
    if digest is not None:
        state.verified_hashes.setdefault(path, digest)


def _content_changed(state: _ImportRunState, fs: DestFS, path: str, stop: StopCheck) -> bool:
    digest = state.verified_hashes.get(path)
    if not _STAT_MISSES_REWRITES or digest is None or (fs.remote is not None and fs.remote.covers(path)):
        return False
    try:
        return fs.twin_hash(path, stop) != digest
    except (OSError, RemoteToolError):
        return True


def _sidecar_key(path: str | Path) -> tuple[int, int]:
    # The probe may return bird.xmp while the card lists BIRD.XMP.
    st = os.stat(path)
    return st.st_dev, st.st_ino


def _sidecar_target(src: str, dest: str, sidecar: str) -> str:
    base, ext = os.path.splitext(sidecar)
    return (dest if base == src else os.path.splitext(dest)[0]) + ext


def remember_twin(state: _ImportRunState, fs: DestFS, src: str, dest: str, digest: str | None = None) -> None:
    """A duplicate may already have identical metadata. Never modify it."""
    remember_verified(state, fs, dest, digest)
    if digest and state.part_copies is not None:
        state.part_copies.setdefault(src, {})[dest] = digest
    for sidecar in photo_sidecars(src):
        try:
            key = _sidecar_key(sidecar)
        except OSError:
            continue
        state.sidecar_copies.setdefault(key, set()).add(_sidecar_target(src, dest, sidecar))


def protect_landings(
    state: _ImportRunState, batch: _ImportBatchState, ctx: _DestContext,
    transport: _LocalTransport | _RsyncTransport, stop: StopCheck,
) -> None:
    """Copy adjacent metadata before scanning, preserving the chosen photo suffix."""
    for item in batch.landed:
        if state.cancelled or stop():
            state.cancelled = True
            return
        src, dest = item.source_path, item.dest_path
        remember_verified(state, ctx.fs, dest, item.verified_hash)
        if state.part_copies is not None:
            state.part_copies.setdefault(src, {})[dest] = item.verified_hash
        for sidecar in photo_sidecars(src):
            target = _sidecar_target(src, dest, sidecar)
            try:
                targets = state.sidecar_copies.setdefault(_sidecar_key(sidecar), set())
                if target in targets:
                    continue
                # An adoption may have existing edits. Only attach new metadata
                # to a photo we actually copied. Recheck existing XMP below.
                if item.origin == "copied" and not ctx.fs.lexists(target):
                    digest = compute_file_hash(sidecar)
                    if digest is None:
                        raise OSError("Unreadable sidecar")
                    transport.copy_sidecar(state, sidecar, target, digest)
                targets.add(target)
            except (OSError, RemoteToolError) as exc:
                state.unsafe_files.append({"path": sidecar, "reason": f"XMP copy failed: {exc}"})


def _sidecar_archived(state: _ImportRunState, fs: DestFS, path: Path, stop: StopCheck) -> bool:
    try:
        targets = state.sidecar_copies.get(_sidecar_key(path), set())
        digest = compute_file_hash(str(path))
    except OSError:
        return False
    for target in targets:
        try:
            if digest and _version(fs, target) is not None and fs.twin_hash(target, stop) == digest:
                if state.part_copies is None:
                    return True
                state.part_copies.setdefault(str(path), {})[target] = digest
        except (OSError, RemoteToolError):
            continue
    return bool(state.part_copies and str(path) in state.part_copies)


def _archive_unchanged(state: _ImportRunState, fs: DestFS, stop: StopCheck) -> bool:
    """Recheck every verified archive file; False when the user stopped the run."""
    fs.begin_batch()
    for path, expected in state.verified_versions.items():
        if stop():
            state.cancelled = True
            return False
        if expected is None or _version(fs, path) != expected or _content_changed(state, fs, path, stop):
            state.unsafe_files.append({"path": path, "reason": "Archive file changed or disappeared after verification"})
    return True


def _check_part(state: _ImportRunState, plan: _ImportPlan, fs: DestFS, stop: StopCheck) -> None:
    """Check one part of a split import: its files and the sidecars beside them.

    The rest of the card belongs to other parts. The import that started this
    part compares the whole card, including sidecars no photo owns, once every
    part is done.
    """
    if not _archive_unchanged(state, fs, stop):
        return
    assert state.part_copies is not None
    for file in plan.files:
        if stop():
            state.cancelled = True
            return
        if str(file) not in state.part_copies:
            # Identical siblings can share a landing without their own catalog row.
            digest = compute_file_hash(str(file))
            matches = {p: h for p, h in state.verified_hashes.items() if h == digest}
            if matches:
                state.part_copies[str(file)] = matches
            else:
                state.unsafe_files.append({"path": str(file), "reason": "No verified landing for this photo"})
        for sidecar in photo_sidecars(str(file)):
            if not _sidecar_archived(state, fs, Path(sidecar), stop):
                state.unsafe_files.append({"path": sidecar, "reason": "No verified archive copy of this XMP sidecar"})
    state.part_archived = (
        not state.unsafe_files and not state.dup_link_failed
        and state.copied + state.skipped_duplicate == len(plan.files)
    )


def check_format_safety(
    state: _ImportRunState, params: ImportParams, plan: _ImportPlan, fs: DestFS, stop: StopCheck,
) -> None:
    """Recheck the archive and enumerate the whole card again immediately before the verdict."""
    from import_job.result import _import_partial_scope

    if (state.cancelled or state.failed or state.discovery_errors or state.unverified_duplicate
            or plan.vanished_paths):
        return
    if params.part is not None:
        _check_part(state, plan, fs, stop)
        return
    if plan.deselected or _import_partial_scope(params):
        return
    if not _archive_unchanged(state, fs, stop):
        return

    files = []
    extensions = [*_allowed_source_extensions(params.file_types), ".xmp"]
    for root in params.sources:
        for file in discover_source_files(root, extensions, onerror=state.discovery_errors.append):
            if stop():
                state.cancelled = True
                return
            if not is_sidecar_name(file.name):
                files.append(file)
                continue
            if not _sidecar_archived(state, fs, file, stop):
                state.unsafe_files.append({"path": str(file), "reason": "No verified archive copy of this XMP sidecar"})
    current = _capture_source_snapshots(files, params.sources)
    for root, snapshot in plan.source_snapshots.items():
        if current.get(root) != snapshot:
            state.unsafe_files.append({"path": root, "reason": "Card contents changed during import. Import again."})
