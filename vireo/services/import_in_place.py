"""Admission and background workflow for in-place imports.

``enqueue_import_in_place`` validates the request and registers the job.
``_InPlaceImportJob`` holds what the request admitted, and each execution
of the job keeps its progress, scan scope and outcomes on an
``_InPlaceImportRun``.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict, cast

from app_paths import media_root
from db import Database
from metadata import scan_metadata_warning
from new_images import invalidate_new_images_after_scan
from services import saved_processes, workspace_folders
from services.imports import ImportFailure, import_photos_ok
from services.local_folder import local_copy_scan_conflict, stage_pending_source_paths
from services.local_workspace import stage_boundary_lock

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from types import ModuleType

    from jobs import JobRunner
    from services.imports import ImportService
    from services.service_types import JobDict, JsonDict

    # A deferred working-copy scope entry: a recursive root, or ``(dir, "exact")``.
    _WorkingCopyScopeEntry = str | tuple[str, str]

log = logging.getLogger(__name__)


class _SnapshotExclusion(TypedDict):
    """The folders a snapshot import left out, and how many files that dropped."""

    folders: list[str]
    files: int


@dataclass(frozen=True)
class _InPlaceSources:
    """What an in-place import scans: explicit folders or a new-images snapshot."""

    sources: list[str]
    """The source folders; in snapshot mode, the snapshot's roots."""

    recursive: bool
    """Scan below each source folder."""

    conflict_paths: list[str]
    """The paths re-checked against local copies when the job registers:
    the explicit sources, or every path in the snapshot."""

    source_snapshot_id: int | None = None
    """The frozen new-images snapshot being admitted, if any."""

    snapshot_paths: list[str] | None = None
    """The snapshot's file paths (snapshot mode only)."""

    snapshot_paths_by_root: dict[str, list[str]] | None = None
    """``snapshot_paths`` grouped by the registered root they live under."""

    library_batch: JsonDict | None = None
    snapshot_exclusion: _SnapshotExclusion | None = None
    """The folders the request excluded from the snapshot."""


@dataclass(frozen=True)
class _InPlaceOptions:
    """The request's import options, validated before the workspace switch."""

    import_tags: list[str]
    location_choices: list[JsonDict]
    explicit_after_import: bool
    """Whether the request named ``after_import``; when it did not, the
    import workspace's default process is resolved after the switch."""

    after_import: int | None
    """The explicitly requested after-import process."""

    restart_config: JsonDict | None = None
    """The restart provenance merged into the job config, including a
    frozen ``after_import_snapshot`` that replaces resolving the process."""


def restart_import_in_place(service: ImportService, db: Database, job_id: str) -> dict | ImportFailure:
    """Replay saved settings once; later attempts continue from the child run.

    Serialize validation and registration, including filesystem preflight,
    without holding the runner's lock while inspecting sources.
    """
    with service.in_place_restart_lock:
        parent = db.job_history.get(job_id)
        if parent is None:
            return ImportFailure("Import job not found", 404)
        if parent["type"] != "import-in-place":
            return ImportFailure("Only in-place imports can be restarted here")
        live = service.get_runner().get(job_id)
        status = live["status"] if live else parent["status"]
        if status not in ("failed", "cancelled"):
            return ImportFailure("Only failed or cancelled imports can be restarted", 409)
        if parent["workspace_id"] != db.active_workspace_id:
            return ImportFailure("Switch to the import's original workspace to restart it", 409)
        if db.workspaces.get(parent["workspace_id"]) is None:
            return ImportFailure("The import's original workspace is no longer available", 409)
        child = next((job for job in service.get_runner().list_jobs()
                      if job.get("type") == "import-in-place"
                      and (job.get("config") or {}).get("restarted_from") == job_id), None)
        child = child or db.job_history.in_place_restart(job_id)
        if child is not None:
            return ImportFailure(
                "This import was already restarted; continue from the later run", 409,
                {"restart_job_id": child["id"]},
            )
        try:
            config = json.loads(parent["config"])
        except (TypeError, ValueError):
            config = None
        if not isinstance(config, dict):
            return ImportFailure("The original import settings are no longer available", 409)
        if config.get("library_source_id"):
            return ImportFailure("Check the library folder again to retry only files still missing", 409)
        body = {key: config[key] for key in (
            "recursive", "after_import", "tags", "location_choices", "location_from_gps", "allow_missing_exiftool",
        ) if key in config}
        # Snapshot admission accepts the snapshot id OR explicit roots,
        # never both. Replaying roots would broaden a frozen file selection.
        if config.get("source_snapshot_id") is not None:
            body["source_snapshot_id"] = config["source_snapshot_id"]
            if config.get("exclude_folders"):
                body["exclude_folders"] = config["exclude_folders"]
        else:
            body["sources"] = config.get("sources")
        # A queued processing job swept as never-started after a crash is
        # still owed. Recheck the actual handoff rather than inheriting a
        # permanent skip flag from the previous attempt.
        owner = job_id
        if db.job_history.chained_job_row(owner) is None:
            owner = config.get("after_import_owner") or job_id
        restart_config = {
            "restarted_from": job_id,
            "after_import_owner": owner,
            "skip_after_import": db.job_history.chained_job_row(owner) is not None,
        }
        if "after_import_snapshot" in config:
            restart_config["after_import_snapshot"] = config["after_import_snapshot"]
        return enqueue_import_in_place(service, db, body, restart_config=restart_config)


def enqueue_import_in_place(
    service: ImportService, db: Database, body: dict, *, restart_config: JsonDict | None = None,
) -> dict | ImportFailure:
    """Import existing folders or a new-images snapshot without copying.

    This is the in-place companion to ``/api/jobs/import-photos``: scan
    selected source folders into the active workspace, leave originals at
    their current paths, and optionally enqueue the same after-import
    processing strategy used by archive-copy imports. Snapshot mode is the
    catalog-admission boundary for files discovered below registered roots:
    it scans only the frozen paths and never promotes their leaf folders to
    additional workspace roots.
    """
    source_snapshot_id = body.get("source_snapshot_id")
    copy_only_error = _copy_only_option_error(body)
    if copy_only_error is not None:
        return copy_only_error
    dependency_error = service._validate_import_metadata_dependency(body)
    if dependency_error is not None:
        return dependency_error
    sources, _conflict_paths, sources_error = _requested_in_place_sources(
        service, db, body, source_snapshot_id,
    )
    if sources_error is not None:
        return sources_error

    recursive = bool(body.get("recursive", True))
    import_tags, location_choices, tag_options_err = (
        service._validate_import_tag_options(body)
    )
    if tag_options_err is not None:
        return tag_options_err
    if source_snapshot_id is not None:
        snapshot_sources, snapshot_err = _snapshot_sources(
            service, db, body, source_snapshot_id, recursive,
        )
        if snapshot_err is not None:
            return snapshot_err
        in_place_sources = cast("_InPlaceSources", snapshot_sources)
    else:
        # ``_requested_in_place_sources`` returned on any invalid source.
        in_place_sources = _InPlaceSources(
            sources=cast("list[str]", sources),
            recursive=recursive,
            conflict_paths=cast("list[str]", _conflict_paths),
        )
    # Preflight an explicit after_import before creating a workspace so
    # a bad value doesn't leave an orphan Card Import behind. The
    # omitted branch has to wait until AFTER the workspace switch — see
    # below.
    explicit_after_import, after_import, err = _explicit_after_import(
        service, db, body, restart_config,
    )
    if err is not None:
        return err

    active_ws, created_workspace, previous_active_ws, workspace_err = (
        service._prepare_import_workspace(db, body)
    )
    if workspace_err is not None:
        return workspace_err

    # Each check above returned on its error, so the casts below hold.
    options = _InPlaceOptions(
        import_tags=cast("list[str]", import_tags),
        location_choices=cast("list[JsonDict]", location_choices),
        explicit_after_import=cast("bool", explicit_after_import),
        after_import=after_import,
        restart_config=restart_config,
    )

    # Everything from here to ``runner.start`` runs inside
    # ``_admit_into_import_workspace``: a ``new_workspace_name`` request
    # has already committed the workspace and switched active to it, so
    # any failure, returned or raised, must undo both. Add new checks
    # before ``_prepare_import_workspace`` or inside ``_admit_in_place_job``.
    def admit() -> str | ImportFailure:
        return _admit_in_place_job(
            service, db, body,
            active_ws=cast("int", active_ws),
            created_workspace=created_workspace,
            in_place_sources=in_place_sources,
            options=options,
        )

    return service._admit_into_import_workspace(
        db, created_workspace, previous_active_ws, admit,
    )


def _snapshot_sources(
    service: ImportService, db: Database, body: JsonDict, source_snapshot_id: int,
    recursive: bool,
) -> tuple[_InPlaceSources | None, ImportFailure | None]:
    """Resolve a snapshot request's frozen paths into what the import scans."""
    (
        snapshot_paths, snapshot_paths_by_root, snapshot_exclusion,
        snapshot_err,
    ) = _resolve_snapshot_paths(
        service, db, source_snapshot_id, body.get("exclude_folders"),
    )
    if snapshot_err is not None:
        return None, snapshot_err
    # Without an error ``_resolve_snapshot_paths`` returns both path sets.
    snapshot_paths = cast("list[str]", snapshot_paths)
    snapshot_paths_by_root = cast("dict[str, list[str]]", snapshot_paths_by_root)
    return _InPlaceSources(
        sources=sorted(snapshot_paths_by_root),
        recursive=recursive,
        # Re-checked atomically with ``runner.start`` when the job
        # registers. See the explicit-sources branch of
        # ``_requested_in_place_sources`` for why the pre-flight check is
        # not sufficient on its own.
        conflict_paths=list(snapshot_paths),
        source_snapshot_id=source_snapshot_id,
        snapshot_paths=snapshot_paths,
        snapshot_paths_by_root=snapshot_paths_by_root,
        snapshot_exclusion=snapshot_exclusion,
    ), None


def _requested_in_place_sources(
    service: ImportService, db: Database, body: JsonDict, source_snapshot_id: object,
) -> tuple[list[str] | None, list[str] | None, ImportFailure | None]:
    """Normalize and check the request's sources.

    Returns ``(sources, conflict_paths, error)``. ``conflict_paths`` is
    None in snapshot mode, whose paths are resolved from the snapshot later.
    """
    from image_loader import is_excluded_scan_path

    sources = body.get("sources")
    if isinstance(sources, str):
        sources = [sources]
    conflict_paths = None
    if source_snapshot_id is not None:
        snapshot_request_error = _snapshot_request_error(
            body, sources, source_snapshot_id,
        )
        if snapshot_request_error is not None:
            return None, None, snapshot_request_error
    else:
        if "exclude_folders" in body:
            return None, None, ImportFailure(
                "exclude_folders requires source_snapshot_id"
            )
        sources_error = _explicit_sources_error(
            service, db, sources, is_excluded_scan_path,
        )
        if sources_error is not None:
            return None, None, sources_error
        # Re-checked atomically with ``runner.start`` (in the admit step)
        # so a stage request that races between the pre-flight release and
        # job registration still blocks on the same boundary lock.
        # ``_explicit_sources_error`` refused anything but a list of paths.
        conflict_paths = list(cast("list[str]", sources))
    return sources, conflict_paths, None


def _explicit_after_import(
    service: ImportService, db: Database, body: JsonDict, restart_config: JsonDict | None,
) -> tuple[bool | None, int | None, ImportFailure | None]:
    """Validate an explicit ``after_import``.

    Returns ``(explicit_after_import, after_import, error)``.
    """
    explicit_after_import = "after_import" in body
    after_import = None
    if explicit_after_import:
        after_import = body.get("after_import")
        # A restart carrying a frozen ``after_import_snapshot`` captured at
        # the parent import's enqueue time waives the "process still exists"
        # check: the snapshot substitutes for ``saved_processes.resolve_process`` in
        # ``_admit_in_place_job``, so a Settings delete between the failed
        # run and the restart no longer strands the recovery (same pattern
        # as the archive-import recovery-retry path in ``import_photos.py``).
        has_frozen_snapshot = (
            restart_config is not None
            and restart_config.get("after_import_snapshot") is not None
        )
        err = service._validate_after_import(
            after_import, db, allow_missing=has_frozen_snapshot,
        )
        if err is not None:
            return None, None, err
    return explicit_after_import, after_import, None


def enqueue_library_batch(service: ImportService, db: Database, source: JsonDict, batch: JsonDict) -> str | ImportFailure:
    """Only the folder scheduler supplies a batch. Never accept file paths from a request."""
    from services.library_sources import validate_batch

    validate_batch(db, batch, service.config["THUMB_CACHE_DIR"])
    original = db.active_workspace_id
    try:
        db.set_active_workspace(source["import_context"])
        process = source["process_id"]
        error = service._validate_import_metadata_dependency({}) or service._validate_after_import(process, db)
        if error:
            return error
        root = source["path"]
        paths = list(batch["files"])
        return _admit_in_place_job(
            service, db, {}, active_ws=db.require_workspace_id(), created_workspace=None,
            in_place_sources=_InPlaceSources(
                sources=[root], recursive=bool(source["recursive"]), conflict_paths=paths,
                snapshot_paths=paths, snapshot_paths_by_root={root: paths}, library_batch=batch,
            ),
            options=_InPlaceOptions(import_tags=[], location_choices=[], explicit_after_import=True,
                                    after_import=process),
        )
    finally:
        db.set_active_workspace(original)


def _admit_in_place_job(
    service: ImportService, db: Database, body: JsonDict, *, active_ws: int,
    created_workspace: JsonDict | None, in_place_sources: _InPlaceSources,
    options: _InPlaceOptions,
) -> str | ImportFailure:
    """The admission steps after the workspace switch; returns a job id or
    an ``ImportFailure``. ``runner.start`` must stay the last step."""
    after_import = options.after_import
    restart_config = options.restart_config
    source_snapshot_id = in_place_sources.source_snapshot_id
    # Resolve the omitted-default AFTER the workspace switch. Reading
    # pipeline.default_process_id off the previously-active workspace
    # would leak that workspace's override into a new-workspace import.
    if not options.explicit_after_import:
        after_import, err = _default_after_import(service, db)
        if err is not None:
            return err

    if restart_config and "after_import_snapshot" in restart_config:
        # Use the frozen snapshot captured when the parent import was
        # enqueued; skip ``_after_import_process_snapshot`` so a saved
        # process deleted between the failed run and this restart cannot
        # strand the recovery.
        after_import_snapshot = restart_config["after_import_snapshot"]
    else:
        after_import_snapshot, err = _after_import_process_snapshot(
            db, after_import,
        )
        if err is not None:
            return err

    runner = service.get_runner()
    thumb_cache_dir = service.config["THUMB_CACHE_DIR"]
    vireo_dir = media_root(thumb_cache_dir)
    snapshot_import_lock = None
    if source_snapshot_id is not None:
        snapshot_import_lock = _snapshot_import_lock(
            service, active_ws, source_snapshot_id,
        )

    import_job = _InPlaceImportJob(
        service=service,
        runner=runner,
        active_ws=active_ws,
        sources=in_place_sources.sources,
        snapshot_paths=in_place_sources.snapshot_paths,
        snapshot_paths_by_root=in_place_sources.snapshot_paths_by_root,
        source_snapshot_id=source_snapshot_id,
        snapshot_exclusion=in_place_sources.snapshot_exclusion,
        recursive=in_place_sources.recursive,
        import_tags=options.import_tags,
        location_choices=options.location_choices,
        after_import=after_import,
        after_import_snapshot=after_import_snapshot,
        thumb_cache_dir=thumb_cache_dir,
        vireo_dir=vireo_dir,
        snapshot_import_lock=snapshot_import_lock,
        library_batch=in_place_sources.library_batch,
    )
    job_config = import_job.job_config(body, created_workspace)
    if in_place_sources.library_batch:
        job_config["library_source_id"] = in_place_sources.library_batch["id"]
    if restart_config:
        job_config.update(restart_config)
    # The folders it catalogs bound every file it reads and the photos it
    # writes, so it may run beside a NAS transfer of other folders. Resolved
    # here, not under the runner lock, which must not do I/O.
    workspace_paths = [os.path.realpath(path) for path in in_place_sources.sources]
    # Snapshot-backed imports serialize on ``snapshot_import_lock`` for
    # the entire worker call. Pausing inside that critical section would
    # sleep while holding the shared lock, so a queued second import for
    # the same snapshot would block on the bare lock acquisition and
    # could not reach any runner checkpoint — cancelling it would have
    # no effect until the first import resumed. Keep this mode
    # non-pausable while the lock is in play; other in-place imports
    # remain pausable.
    #
    # Re-check ``local_copy_scan_conflict`` and register the runner job
    # atomically under ``stage_boundary_lock``. A folder-stage request
    # that arrives after the earlier pre-flight release but before this
    # registration would otherwise see no import job and be admitted,
    # letting the stage rebase paths this import is about to walk.
    with stage_boundary_lock():
        conflict = _local_copy_conflict(db, runner, in_place_sources.conflict_paths)
        if conflict:
            return ImportFailure(conflict, 409)
        return runner.start(
            "import-in-place", import_job.work, config=job_config,
            workspace_id=active_ws,
            pausable=snapshot_import_lock is None,
            workspace_paths=workspace_paths,
        )


def _default_after_import(service: ImportService, db: Database) -> tuple[int | None, ImportFailure | None]:
    """The active workspace's default after-import process, validated."""
    import config as cfg

    effective_cfg = db.get_effective_config(cfg.load())
    after_import = (
        effective_cfg.get("pipeline", {}).get("default_process_id")
    )
    err = service._validate_after_import(after_import, db)
    if err is not None:
        return None, err
    return after_import, None


def _after_import_process_snapshot(
    db: Database, after_import: int | None,
) -> tuple[JsonDict | None, ImportFailure | None]:
    """Snapshot the chosen saved process's stage flags at enqueue time.

    A mid-import edit or delete then can't silently change (or void)
    the after-import run the user already accepted. An in-place
    import can take many minutes on a full card, and until the
    chain hook fires the pipeline_job's actual toggles are still up
    for grabs — resolving here freezes them.
    """
    after_import_snapshot = None
    if after_import is not None:
        try:
            after_import_snapshot = saved_processes.resolve_process(db, after_import)
        except ValueError as e:
            return None, ImportFailure(str(e), 404)
    return after_import_snapshot, None


def _snapshot_import_lock(service: ImportService, active_ws: int, source_snapshot_id: int) -> threading.Lock:
    snapshot_lock_key = (active_ws, source_snapshot_id)
    with service.snapshot_import_locks_guard:
        return service.snapshot_import_locks.setdefault(
            snapshot_lock_key, threading.Lock(),
        )


def _copy_only_option_error(body: JsonDict) -> ImportFailure | None:
    """Reject the options that only make sense when copying to an archive."""
    if body.get("local_processing"):
        return ImportFailure("Local processing with temporary storage requires Copy to archive")
    if body.get("defer_nas_transfer"):
        return ImportFailure("Keeping photos local before NAS transfer requires Copy to archive")
    if body.get("after_process_move") is not None:
        return ImportFailure(
            "after_process_move is not supported for import-in-place — "
            "photos stay where they are; use Copy to archive"
        )
    return None


def _snapshot_request_error(body: JsonDict, sources: object, source_snapshot_id: object) -> ImportFailure | None:
    """Reject a snapshot request that also names sources or a new workspace."""
    if sources:
        return ImportFailure(
            "source_snapshot_id cannot be combined with sources"
        )
    if "new_workspace_name" in body:
        return ImportFailure(
            "a new-images snapshot belongs to the active workspace "
            "and cannot be imported into a new workspace"
        )
    if (
        isinstance(source_snapshot_id, bool)
        or not isinstance(source_snapshot_id, int)
    ):
        return ImportFailure("source_snapshot_id must be an integer")
    return None


def _explicit_sources_error(
    service: ImportService, db: Database, sources: object, is_excluded_scan_path: Callable[[str], bool],
) -> ImportFailure | None:
    """Validate explicit source folders and pre-flight the local-copy check."""
    if not sources or not isinstance(sources, list) or not all(
        isinstance(s, str) and s for s in sources
    ):
        return ImportFailure("sources must be a non-empty list of paths")
    for s in sources:
        if is_excluded_scan_path(s):
            return ImportFailure(
                f"source is inside a macOS app-managed library and "
                f"cannot be imported: {s}"
            )
        if not os.path.isdir(s):
            return ImportFailure(f"source directory not found: {s}")
    return _preflight_local_copy_conflict(service, db, sources)


def _local_copy_conflict(db: Database, runner: JobRunner | None, paths: Sequence[str]) -> str | None:
    """The local-copy conflict for ``paths``; the caller holds ``stage_boundary_lock``."""
    pending_sources = stage_pending_source_paths(
        runner.list_jobs
        if runner is not None else None,
        db,
    )
    return local_copy_scan_conflict(
        db, paths,
        active_workspace_id=db.active_workspace_id,
        pending_stage_sources=pending_sources,
    )


def _preflight_local_copy_conflict(service: ImportService, db: Database, paths: Sequence[str]) -> ImportFailure | None:
    runner = service.get_runner()
    with stage_boundary_lock():
        conflict = _local_copy_conflict(db, runner, paths)
    if conflict:
        return ImportFailure(conflict, 409)
    return None


def _resolve_snapshot_paths(
    service: ImportService, db: Database, source_snapshot_id: int, exclude_folders: object,
) -> tuple[
    list[str] | None, dict[str, list[str]] | None, _SnapshotExclusion | None, ImportFailure | None,
]:
    """The snapshot's frozen paths, grouped by the registered root holding each.

    Files directly in ``exclude_folders`` (folders the user left out on the
    Import page) are dropped first; the rest of the import only ever sees
    the kept paths.

    Returns ``(snapshot_paths, snapshot_paths_by_root, exclusion, error)``,
    where ``exclusion`` is ``{"folders": [...], "files": n}`` or None.
    """
    from new_images import exclude_snapshot_folders

    snap = db.workspaces.get_new_images_snapshot(source_snapshot_id)
    if snap is None:
        return None, None, None, ImportFailure(
            f"source_snapshot_id {source_snapshot_id} not found",
            status=404,
        )
    try:
        snapshot_paths = exclude_snapshot_folders(
            list(snap["file_paths"]), exclude_folders,
        )
    except ValueError as e:
        return None, None, None, ImportFailure(str(e))
    exclusion: _SnapshotExclusion | None = None
    if exclude_folders:
        # ``exclude_snapshot_folders`` raised unless it is a list of paths.
        exclusion = {
            "folders": sorted(set(cast("list[str]", exclude_folders))),
            "files": len(snap["file_paths"]) - len(snapshot_paths),
        }

    # Resolve each frozen path to one of the workspace's registered
    # roots. The snapshot was created from these roots, but validate
    # again at enqueue time so a stale/crafted snapshot can never use
    # Import as a path-admission escape hatch after workspace roots
    # change.
    from new_images import mapped_roots as _mapped_new_image_roots

    registered_roots = sorted(
        (
            (os.path.normpath(r["path"]), r["path"])
            for r in _mapped_new_image_roots(
                db, db.active_workspace_id, include_missing=True,
            )
        ),
        key=lambda item: len(item[0]),
        reverse=True,
    )

    snapshot_paths_by_root: dict[str, list[str]] = {}
    for path in snapshot_paths:
        root = _registered_root_for(path, registered_roots)
        if root is None:
            return None, None, None, ImportFailure(
                "new-images snapshot contains a path outside the "
                f"active workspace's registered folders: {path}"
            )
        snapshot_paths_by_root.setdefault(root, []).append(path)
    # A snapshot can have been captured before a descendant of one of
    # its roots was staged as a local copy by another workspace. The
    # worker restricts the scan to snapshot_paths but the scanner
    # canonicalizes folder paths via realpath, so a frozen file inside
    # a staged source would still be catalogued a second time at its
    # original path. Refuse the whole import if any snapshot path
    # falls within (or is aliased to) a staged source; the user syncs
    # or discards the local copy first.
    conflict_error = _preflight_local_copy_conflict(
        service, db, snapshot_paths,
    )
    if conflict_error is not None:
        return None, None, None, conflict_error
    return snapshot_paths, snapshot_paths_by_root, exclusion, None


def _registered_root_for(path: str, registered_roots: Sequence[tuple[str, str]]) -> str | None:
    candidate = os.path.normpath(path)
    for normalized_root, stored_root in registered_roots:
        try:
            if (
                os.path.commonpath([candidate, normalized_root])
                == normalized_root
            ):
                # Containment uses normalized paths, but scanner's
                # parent walk is lexical. Preserve the spelling
                # that produced the frozen snapshot paths so a
                # registered root containing ".." still meets its
                # restricted descendants exactly.
                return stored_root
        except ValueError:
            continue
    return None


@dataclass
class _InPlaceImportJob:
    """What the request admitted, fixed when the job is enqueued."""

    service: ImportService
    runner: JobRunner
    active_ws: int
    sources: list[str]
    snapshot_paths: list[str] | None
    snapshot_paths_by_root: dict[str, list[str]] | None
    source_snapshot_id: int | None
    snapshot_exclusion: _SnapshotExclusion | None
    recursive: bool
    import_tags: list[str]
    location_choices: list[JsonDict]
    after_import: int | None
    after_import_snapshot: JsonDict | None
    thumb_cache_dir: str
    vireo_dir: str
    snapshot_import_lock: threading.Lock | None
    library_batch: JsonDict | None = None

    def job_config(self, body: JsonDict, created_workspace: JsonDict | None) -> JsonDict:
        exclusion = self.snapshot_exclusion
        return {
            "sources": self.sources,
            "source_snapshot_id": self.source_snapshot_id,
            "exclude_folders": exclusion["folders"] if exclusion else [],
            "destination": None,
            "recursive": self.recursive,
            "after_import": self.after_import,
            "after_import_snapshot": self.after_import_snapshot,
            "tags": self.import_tags,
            "location_choices": self.location_choices,
            "allow_missing_exiftool": bool(
                body.get("allow_missing_exiftool", False)
            ),
            "mode": "in_place",
            "workspace_id": self.active_ws,
            "created_workspace": created_workspace,
        }

    def work(self, job: JobDict) -> JsonDict:
        if self.snapshot_import_lock is None:
            return self._run_import_in_place(job)
        with self.snapshot_import_lock:
            return self._run_import_in_place(job)

    def _run_import_in_place(self, job: JobDict) -> JsonDict:
        # Scan callbacks form reference cycles that can outlive the job.
        # Release SQLite files on every return/error without waiting for GC.
        with Database(self.service.db_path) as thread_db:
            return _InPlaceImportRun(self, job, thread_db).run()

    def _chain_after_import(self, job: JobDict, result: JsonDict) -> None:
        service = self.service
        after_import = self.after_import
        photo_ids = result.get("photo_ids") or []
        job_config = job.get("config") or {}
        if job_config.get("skip_after_import"):
            result["after_import_skipped"] = "processing already started by an earlier import"
            return

        # A frozen snapshot can still yield existing IDs through the
        # scanner callback when it is replayed. Those IDs make tagging
        # idempotent, but they must not create another import collection
        # or enqueue an expensive Process run: this Import admitted
        # nothing new.
        if (
            import_photos_ok(result)
            and (result.get("source_snapshot_id") is not None or self.library_batch is not None)
            and result.get("imported") == 0
            and not job_config.get("restarted_from")
        ):
            result["after_import_skipped"] = (
                "import-only" if after_import is None else "no new photos"
            )
            return

        carry_photo_ids = list(
            (job.get("config") or {}).get("carry_photo_ids") or []
        )
        thread_db, col_id = service._record_import_collection(
            result, self.active_ws, chain_photo_ids=carry_photo_ids, library=self.library_batch is not None,
        )
        chain_scope = photo_ids + list(
            result.get("carried_photo_ids") or []
        )

        if after_import is None:
            result["after_import_skipped"] = "import-only"
            return
        # ``photos_ok``: every photo was imported. A sidecar whose keywords
        # were not imported fails the job but not that: the photos are
        # cataloged, so processing still runs.
        if not import_photos_ok(result):
            result["after_import_skipped"] = "import failed"
            return
        if result.get("cancelled"):
            result["after_import_skipped"] = "import cancelled"
            return
        if not chain_scope:
            result["after_import_skipped"] = "no photos"
            return
        if col_id is None:
            result["after_import_skipped"] = (
                "failed to create import collection"
            )
            return
        # ``_record_import_collection`` returns its database with the id.
        thread_db = cast("Database", thread_db)
        scope_options: JsonDict = {"library_targets": tuple(chain_scope)} if self.library_batch else {}
        try:
            process_job_id, model_warning, process_blocker = service.enqueue_process_job(
                thread_db, self.runner, self.active_ws,
                collection_id=col_id,
                process_id=after_import,
                chained_from=job["id"],
                expanded=self.after_import_snapshot,
                **scope_options,
            )
            if process_blocker:
                result["after_import_skipped"] = process_blocker
                return
            result["process_job_id"] = process_job_id
            if model_warning:
                result["model_warning"] = model_warning
        except Exception as e:
            log.exception("after-import chaining failed")
            result["after_import_skipped"] = (
                f"failed to enqueue processing: {e}"
            )


@dataclass
class _SourceScope:
    """The snapshot restriction one source's scan replays."""

    files: set[str] | None = None
    dirs: list[str] | None = None
    dir_identities: dict[str, object] = field(default_factory=dict)


class _InPlaceImportRun:
    """State shared by every phase of one in-place import job run."""

    def __init__(self, plan: _InPlaceImportJob, job: JobDict, thread_db: Database) -> None:
        self.plan = plan
        self.job = job
        self.thread_db = thread_db
        self.runner = plan.runner
        self.sources = plan.sources
        self.snapshot_paths = plan.snapshot_paths
        self.snapshot_paths_by_root = plan.snapshot_paths_by_root

        self.photo_ids: list[int] = []
        self.seen_photo_ids: set[int] = set()
        self.reported_photo_identities = {}
        self.indexed_paths: set[str] = set()
        self.root_errors: list[str] = []
        # One line per sidecar whose keywords a scan could not import
        # (``ScanHooks.sidecar_error``). The photo is cataloged but missing
        # those keywords, so each line is a failed item: the job ends
        # "failed" (the rollup rule) while every other photo is imported.
        from scanner import SidecarFailures

        self.sidecar_failures = SidecarFailures(on_new=self._record_job_error)
        self.scan_acc = {
            "prior": 0,
            "last_current": 0,
            "last_total": 0,
            "overall_total": 0,
            "source_index": 0,
        }
        self.working_copy_scope: list[_WorkingCopyScopeEntry] = []
        # Photos the deferred working-copy pass could not make a copy for,
        # and the error that stopped the whole pass if one did; the
        # result's notice names both (see ``_add_working_copy_notice``).
        self.working_copy_failures: list[str] = []
        self.working_copy_pass_error: str | None = None
        self.working_copy_scope_baselines: dict[_WorkingCopyScopeEntry, dict[str, bool]] = {}
        self.working_copy_scope_identities: dict[_WorkingCopyScopeEntry, dict[str, object]] = {}
        self.source_mount_baselines: dict[str, dict[str, bool]] = {}
        self.source_mount_identities: dict[str, dict[str, object]] = {}

        self.snapshot_requested = len(self.snapshot_paths or [])
        self.snapshot_missing: list[str] = []
        self.snapshot_unreadable: list[str] = []
        self.snapshot_eligible = set(self.snapshot_paths or [])
        self.snapshot_known_before: dict[str, int] = {}

        self.source_manifests: dict[str, list[Path]] = {}
        # Per-source dict of directory-path → mount identity captured at
        # discovery time. Discovery walks each source and produces a
        # frozen list of files, but only the source root's identity is
        # baselined earlier (source_mount_identities). Later sources can
        # wait minutes behind earlier ones, and in that window a nested
        # child dir or symlink under an already-discovered source may be
        # swapped for an ordinary photo subtree with the same name — a
        # replacement is_excluded_scan_path cannot recognize and the
        # source-root check does not see. Recording an identity per
        # unique parent directory of the manifest lets the scan loop
        # reject the source before scanner.stat()s the frozen filenames
        # under the replacement.
        self.source_manifest_dir_identities: dict[str, dict[str, object]] = {}
        self.source_discovery_failures: set[str] = set()
        self.cancelled = False

    # -- the run -----------------------------------------------------

    def run(self) -> JsonDict:
        import errno as errno_mod

        import config as cfg
        from ingest import discover_source_files
        from pipeline_job import (
            _archive_mount_baseline,
            _changed_mount_since_baseline,
            _load_known_mount_roots,
            _mount_identity,
            _mount_identity_baseline,
            _record_known_mount_roots,
            _unmounted_since_baseline,
        )
        from scanner import (
            ScanCancelled,
            _extract_working_copies,
            is_excluded_scan_path,
        )
        from scanner import (
            scan as do_scan,
        )

        self.errno_mod = errno_mod
        self.discover_source_files = discover_source_files
        self.archive_mount_baseline = _archive_mount_baseline
        self.changed_mount_since_baseline = _changed_mount_since_baseline
        self.mount_identity = _mount_identity
        self.mount_identity_baseline = _mount_identity_baseline
        self.record_known_mount_roots = _record_known_mount_roots
        self.unmounted_since_baseline = _unmounted_since_baseline
        self.scan_cancelled = ScanCancelled
        self.extract_working_copies = _extract_working_copies
        self.is_excluded_scan_path = is_excluded_scan_path
        self.do_scan = do_scan

        self._start(cfg)
        self._baseline_source_mounts(_load_known_mount_roots)
        if self.snapshot_paths is not None:
            self._freeze_snapshot_outcomes()
        self._discover_sources()
        self._publish_overall_total()
        self._scan_sources()
        if not self.cancelled and self.working_copy_scope:
            self._extract_deferred_working_copies()
        return self._finish()

    def _start(self, cfg: ModuleType) -> None:
        thread_db = self.thread_db
        thread_db.set_active_workspace(self.plan.active_ws)
        if self.plan.library_batch:
            from services.library_sources import validate_batch

            validate_batch(thread_db, self.plan.library_batch, self.plan.thumb_cache_dir)
        elif workspace_folders.check_folder_health(thread_db):
            self.plan.service.invalidate_missing_originals()
        effective_cfg = thread_db.get_effective_config(cfg.load())
        self.pipeline_cfg = effective_cfg.get("pipeline", {})

        self.job["_start_time"] = time.time()
        self.runner.set_steps(self.job["id"], [
            {"id": "scan", "label": "Import in place"},
        ])
        self.runner.update_step(self.job["id"], "scan", status="running")

    def _baseline_source_mounts(self, load_known_mount_roots: Callable[[Database], set[str]]) -> None:
        known_mount_roots = load_known_mount_roots(self.thread_db)
        for source in self.sources:
            source_key = str(Path(source))
            baseline = self.archive_mount_baseline(
                source, known_mount_roots,
            )
            self.source_mount_baselines[source_key] = baseline
            identities = self.mount_identity_baseline(baseline)
            # Mount roots catch detach/remount; the source directory's
            # own inode also catches a local root renamed and replaced
            # while later sources are still scanning.
            identities[source_key] = self.mount_identity(source_key)
            self.source_mount_identities[source_key] = identities
            self.record_known_mount_roots(self.thread_db, baseline)

    def _active_photo_ids_by_path(self) -> dict[str, int]:
        """Map primary and companion paths to active photo records."""
        if self.plan.library_batch:
            rows = self.thread_db.library.catalog_paths(self.plan.sources[0])
        else:
            rows = self.thread_db.photo_visibility.active_path_rows(self.plan.active_ws)
        result = {}
        for row in rows:
            result[
                os.path.join(row["folder_path"], row["filename"])
            ] = row["id"]
            if row["companion_path"]:
                companion_path = row["companion_path"]
                if not os.path.isabs(companion_path):
                    companion_path = os.path.join(
                        row["folder_path"], companion_path,
                    )
                result[companion_path] = row["id"]
        return result

    def _freeze_snapshot_outcomes(self) -> None:
        # Freeze execution outcomes before scanning. Missing and
        # unreadable files stay visible in the result instead of
        # silently shrinking the banner's promised count.
        self.snapshot_eligible.clear()
        # ``run`` calls this only for a snapshot import.
        for path in cast("list[str]", self.snapshot_paths):
            if not os.path.isfile(path):
                self.snapshot_missing.append(path)
                continue
            try:
                with open(path, "rb") as fh:
                    fh.read(1)
            except OSError:
                self.snapshot_unreadable.append(path)
                continue
            self.snapshot_eligible.add(path)

        # Record active-workspace membership before the scan so a
        # concurrent/repeated import is reported as idempotent rather
        # than as a newly admitted photo.
        self.snapshot_known_before = {
            path: photo_id
            for path, photo_id in self._active_photo_ids_by_path().items()
            if path in self.snapshot_eligible
        }

    def _record_error(self, msg: str) -> None:
        self.root_errors.append(msg)
        self._record_job_error(msg)

    def _record_job_error(self, msg: str) -> None:
        if msg not in self.job["errors"]:
            self.job["errors"].append(msg)

    # -- scanner callbacks -------------------------------------------

    def _photo_cb(self, photo_id: int, path: str) -> None:
        if self.plan.library_batch:
            # The scanner may already own the write unit for this photo.
            # A restricted import never grants access to unselected siblings.
            with self.thread_db.transaction(join=True):
                self.thread_db.library.retain_photos([photo_id])
        if photo_id not in self.seen_photo_ids:
            self.seen_photo_ids.add(photo_id)
            self.photo_ids.append(photo_id)
        self.indexed_paths.add(path)
        self.runner.update_step(
            self.job["id"], "scan", current_file=os.path.basename(path),
        )

    def _photo_merged_cb(self, old_id: int, new_id: int | None, path: str) -> None:
        """Follow a JPEG photo the scan's pairing pass merged into its RAW.

        ``old_id`` no longer names a photo and could be given to the next
        insert, so the import collection, tags and chained Process job take
        the RAW instead.
        """
        if old_id not in self.seen_photo_ids:
            return
        self.seen_photo_ids.discard(old_id)
        self.photo_ids = [pid for pid in self.photo_ids if pid != old_id]
        # Pairing changes catalog membership, not which source files the
        # import scanned. The survivor may be outside a frozen snapshot;
        # recording its path would count a second outcome for one JPEG.
        if new_id is not None and new_id not in self.seen_photo_ids:
            self.seen_photo_ids.add(new_id)
            self.photo_ids.append(new_id)

    def _progress_cb(self, current: int, total: int) -> None:
        job = self.job
        scan_acc = self.scan_acc
        scan_acc["last_current"] = current
        scan_acc["last_total"] = total
        cum_current = scan_acc["prior"] + current
        cum_total = scan_acc["overall_total"]
        job["progress"]["current"] = cum_current
        job["progress"]["total"] = cum_total
        self.runner.update_step(
            job["id"], "scan",
            progress={"current": cum_current, "total": cum_total},
        )
        self.runner.push_event(job["id"], "progress", {
            "current": cum_current,
            "total": cum_total,
            "current_file": job["progress"].get("current_file", ""),
            "phase": "Importing in place",
            "source_current": current, "source_total": total,
            # Explicitly clear a completed discovery/metadata phase.
            # JobRunner mirrors progress by merging keys, so omitting
            # these would leave the old phase active for poll clients.
            "phase_current": None,
            "phase_total": None,
            "phase_label": None,
        })

    def _status_cb(
        self, message: str, phase_current: int | None = None, phase_total: int | None = None,
        phase_label: str | None = None,
    ) -> None:
        job = self.job
        sources = self.sources
        visible_phase_label = phase_label
        if (
            phase_label
            and phase_label != "Generating working copies"
            and len(sources) > 1
        ):
            visible_phase_label = (
                f"{phase_label} — source "
                f"{self.scan_acc['source_index']} of {len(sources)}"
            )
        job["progress"]["current_file"] = message
        step_update: JsonDict = {"current_file": message}
        if (
            phase_total
            and phase_label == "Generating working copies"
        ):
            # The scan counter can already be complete while working
            # copies are still being generated. Put the active phase
            # on the expanded Jobs-page step too, rather than leaving
            # that row pinned at a misleading 100%.
            step_update["progress"] = {
                "current": phase_current or 0,
                "total": phase_total,
            }
        self.runner.update_step(job["id"], "scan", **step_update)
        self.runner.push_event(job["id"], "progress", {
            "current": job["progress"].get("current", 0),
            "total": job["progress"].get("total", 0),
            "current_file": message,
            "phase": visible_phase_label or message,
            "phase_current": phase_current,
            "phase_total": phase_total,
            "phase_label": visible_phase_label,
        })

    def _advance_scan_acc(self) -> None:
        self.scan_acc["prior"] += self.scan_acc["last_current"]
        self.scan_acc["last_current"] = 0
        self.scan_acc["last_total"] = 0

    def _cancel_check(self) -> bool:
        return self.runner.is_cancelled(self.job["id"])

    def _pause_check(self) -> bool:
        return self.runner.pause_requested(self.job["id"])

    def _cancel_only_check(self) -> bool:
        return self.runner.cancellation_requested(self.job["id"])

    # -- discovery ---------------------------------------------------

    def _emit_discovery(self, source_index: int, source: str, checked: int = 0, found: int = 0) -> None:
        sources = self.sources
        source_name = os.path.basename(os.path.normpath(source)) or source
        message = (
            f"Discovering source {source_index} of {len(sources)}: "
            f"{source_name}"
        )
        if checked:
            message += f" ({found:,} files found)"
        self.runner.update_step(self.job["id"], "scan", current_file=message)
        self.runner.push_event(self.job["id"], "progress", {
            "current": 0,
            "total": 0,
            "current_file": message,
            "phase": message,
            "phase_current": source_index - 1,
            "phase_total": len(sources),
            "phase_label": "Discovering sources",
        })

    def _discover_sources(self) -> None:
        """Discover every source before processing any of them.

        Discovering each source just-in-time would make the UI call a
        partial denominator "Overall" and then move backward when the next
        source adds more files. Freezing these manifests keeps the total
        stable and also excludes files that arrive mid-import.
        """
        sources = self.sources
        for source_index, source in enumerate(sources, 1):
            if self._cancel_check():
                self.cancelled = True
                break
            self._emit_discovery(source_index, source)
            try:
                manifest = self._discover_manifest(source_index, source)
            except self.scan_cancelled:
                self.cancelled = True
                break
            except Exception as exc:
                log.exception(
                    "In-place import discovery failed for source %s", source,
                )
                self._record_error(f"[{source}] discovery failed: {exc}")
                self.source_discovery_failures.add(source)
                manifest = []
            self.source_manifests[source] = manifest
            # Baseline the identity of each unique parent directory in
            # the manifest. Deduplicating first bounds this to the tree
            # depth actually observed, not the file count. Only applied
            # to sources whose manifest came from a filesystem walk here:
            # snapshot-mode manifests take an explicit path list captured
            # earlier by the caller, and their per-directory identity is
            # already captured just before scan by restricted_dir_identities
            # and rechecked post-scan when scoping working-copy extraction.
            # See source_manifest_dir_identities for the full rationale.
            if self.snapshot_paths_by_root is None:
                manifest_dir_identities: dict[str, object] = {}
                for manifest_path in manifest:
                    parent_key = str(Path(manifest_path).parent)
                    if parent_key in manifest_dir_identities:
                        continue
                    manifest_dir_identities[parent_key] = self.mount_identity(
                        parent_key,
                    )
                self.source_manifest_dir_identities[source] = manifest_dir_identities
            self.scan_acc["overall_total"] += len(manifest)
            self.runner.push_event(self.job["id"], "progress", {
                "current": 0,
                "total": 0,
                "current_file": (
                    f"Discovered {len(manifest):,} files in source "
                    f"{source_index} of {len(sources)}"
                ),
                "phase": "Discovering sources",
                "phase_current": source_index,
                "phase_total": len(sources),
                "phase_label": "Discovering sources",
            })

    def _discover_manifest(self, source_index: int, source: str) -> list[Path]:
        if self.snapshot_paths_by_root is not None:
            return sorted(
                Path(path)
                for path in self.snapshot_paths_by_root[source]
                if path in self.snapshot_eligible
            )
        errno_mod = self.errno_mod

        def discovery_onerror(exc: OSError) -> None:
            if exc.errno in (errno_mod.EPERM, errno_mod.EACCES):
                raise exc
            log.warning(
                "Import-in-place discovery error at %s: %s",
                exc.filename, exc,
            )

        return self.discover_source_files(
            source,
            file_types="both",
            recursive=self.plan.recursive,
            onerror=discovery_onerror,
            cancel_check=self._cancel_check,
            progress_callback=lambda checked, found, i=source_index,
            s=source: self._emit_discovery(i, s, checked, found),
        )

    def _publish_overall_total(self) -> None:
        job = self.job
        overall_total = self.scan_acc["overall_total"]
        # Publish the overall denominator only after every source has
        # contributed. From this event onward it never changes.
        job["progress"]["current"] = 0
        job["progress"]["total"] = overall_total
        self.runner.update_step(
            job["id"], "scan",
            progress={
                "current": 0,
                "total": overall_total,
            },
            current_file="",
        )
        self.runner.push_event(job["id"], "progress", {
            "current": 0,
            "total": overall_total,
            "current_file": "",
            "phase": "Importing in place",
            "phase_current": None,
            "phase_total": None,
            "phase_label": None,
        })

    # -- per-source scan ---------------------------------------------

    def _scan_sources(self) -> None:
        for idx, source in enumerate(self.sources, 1):
            # Discovery can observe a transient pause request and raise
            # ScanCancelled before the runner settles into its paused
            # state. Keep the local outcome authoritative even if the
            # runner is resumed before this loop checks again; later
            # sources do not have frozen manifests in that case.
            if self.cancelled or self._cancel_check():
                self.cancelled = True
                break
            if source in self.source_discovery_failures:
                continue
            self._scan_source(idx, source)
            if self.cancelled:
                break

    def _scan_source(self, idx: int, source: str) -> None:
        scan_acc = self.scan_acc
        scan_acc["source_index"] = idx
        scan_acc["last_current"] = 0
        scan_acc["last_total"] = len(self.source_manifests[source])
        scope = self._source_scope(source)
        if scope is None:
            return
        self._announce_source(idx, source)
        try:
            self._revalidate_source_mounts(source)
            self._scan_manifest(source, scope)
            self._retain_working_copy_scope(source, scope)
        except Exception as exc:
            if isinstance(exc, self.scan_cancelled) and self._cancel_check():
                self.cancelled = True
                return
            log.exception("In-place import failed for source %s", source)
            self._record_error(f"[{source}] {exc}")
            self._advance_past_failed_source()
        finally:
            self._finish_source(source)

    def _source_scope(self, source: str) -> _SourceScope | None:
        """The snapshot restriction for ``source``, or None to skip it."""
        if self.snapshot_paths_by_root is None:
            return _SourceScope()
        restricted_files = {
            path for path in self.snapshot_paths_by_root[source]
            if path in self.snapshot_eligible
        }
        if not restricted_files:
            # The snapshot may consist entirely of files that
            # vanished after discovery. No scanner call will run,
            # but the cached banner count is still stale.
            try:
                invalidate_new_images_after_scan(self.thread_db, source)
            except Exception:
                log.exception(
                    "Failed to invalidate new-image cache for %s",
                    source,
                )
            return None
        restricted_dirs = sorted(
            {os.path.dirname(path) for path in restricted_files}
        )
        restricted_dir_identities: dict[str, object] = {
            str(Path(directory)): self.mount_identity(directory)
            for directory in restricted_dirs
        }
        return _SourceScope(
            files=restricted_files,
            dirs=restricted_dirs,
            dir_identities=restricted_dir_identities,
        )

    def _announce_source(self, idx: int, source: str) -> None:
        job = self.job
        sources = self.sources
        phase = (
            f"Importing source {idx} of {len(sources)}: {source}"
            if len(sources) > 1 else "Importing in place"
        )
        self.runner.update_step(
            job["id"], "scan",
            current_file=phase,
            source_index=idx,
        )
        self.runner.push_event(job["id"], "progress", {
            "current": job["progress"].get("current", 0),
            "total": job["progress"].get("total", 0),
            "current_file": phase,
            "phase": phase,
            "phase_current": None,
            "phase_total": None,
            "phase_label": None,
        })

    def _revalidate_source_mounts(self, source: str) -> None:
        errno_mod = self.errno_mod
        # Revalidate the source's mount identity before replaying
        # its frozen manifest. Between discovery and scan a
        # removable/network source (or a local directory) can be
        # detached and replaced at the same path while later
        # sources are still being discovered; ``root_path.is_dir()``
        # inside scanner.scan would still be true, so common camera
        # filenames such as ``DCIM/.../IMG_0001.JPG`` would be
        # cataloged from the wrong volume. The post-scan check that
        # already gates working-copy extraction runs too late to
        # prevent that catalog contamination — do the check here.
        changed_source_mount = self.changed_mount_since_baseline(
            self.source_mount_identities.get(str(Path(source)), {}),
        )
        if changed_source_mount is not None:
            raise FileNotFoundError(
                errno_mod.ENOENT,
                (
                    "source mount changed since discovery "
                    f"({changed_source_mount}); refusing to "
                    "replay frozen manifest against replacement "
                    "filesystem"
                ),
                source,
            )
        # The source-root check above cannot see a nested
        # directory, mount, or symlink that was replaced with an
        # ordinary photo subtree after discovery: the root's own
        # inode stayed the same. Revalidate every parent
        # directory of the frozen manifest here, so the scanner
        # cannot stat the frozen filenames under a substituted
        # subtree and catalog the wrong files.
        changed_manifest_dir = self.changed_mount_since_baseline(
            self.source_manifest_dir_identities.get(source, {}),
        )
        if changed_manifest_dir is not None:
            raise FileNotFoundError(
                errno_mod.ENOENT,
                (
                    "nested directory changed since discovery "
                    f"({changed_manifest_dir}); refusing to "
                    "replay frozen manifest against replacement "
                    "subtree"
                ),
                source,
            )

    def _scan_manifest(self, source: str, scope: _SourceScope) -> None:
        from scanner import ScanControl, ScanHooks, ScanOptions

        plan = self.plan
        # scan() commits rows incrementally and can raise after
        # thousands have landed, so read counts from a sink dict
        # rather than the return value — the same pattern the
        # multi-root scan job uses. Frozen manifests widen the
        # window in which promised files can vanish before their
        # source is processed; the vanished bucket must be
        # surfaced as a source failure or a successful import
        # report would silently follow a partial catalog.
        source_scan_counts: dict[str, int] = {}
        self.do_scan(
            source, self.thread_db,
            options=ScanOptions(
                # Photos are cataloged globally. Reuse unchanged
                # records when linking them into another workspace
                # instead of rereading metadata and hashes over NAS.
                incremental=True,
                repair_missing_metadata=True,
                extract_full_metadata=self.pipeline_cfg.get(
                    "extract_full_metadata", True,
                ),
                recursive=plan.recursive,
                restrict_dirs=scope.dirs,
                restrict_files=scope.files,
                vireo_dir=plan.vireo_dir,
                thumb_cache_dir=plan.thumb_cache_dir,
                # Pair companions during each scan, but defer RAW
                # working-copy generation until every source has been
                # cataloged. One combined pass gives the UI a truthful
                # total instead of restarting a 0..N phase per source.
                skip_working_copies=True,
                photo_grants_only=plan.library_batch is not None,
                register_restrict_dirs_as_roots=(
                    self.snapshot_paths_by_root is None
                ),
                discovered_files=self.source_manifests[source],
            ),
            hooks=ScanHooks(
                progress=self._progress_cb,
                photo=self._photo_cb,
                photo_merged=self._photo_merged_cb,
                status=self._status_cb,
                sidecar_error=self.sidecar_failures.record,
            ),
            control=ScanControl(
                cancel_check=self._cancel_check,
                pause_check=self._pause_check,
                cancel_only_check=self._cancel_only_check,
            ),
            reported_photo_identities=self.reported_photo_identities,
            counts=source_scan_counts,
        )
        vanished_count = source_scan_counts.get("vanished", 0)
        if vanished_count:
            msg = (
                f"[{source}] {vanished_count} file(s) vanished "
                "between discovery and scan; import is incomplete"
            )
            log.warning(
                "In-place import: %d file(s) promised by the "
                "frozen manifest for %s were missing at scan "
                "time",
                vanished_count, source,
            )
            self._record_error(msg)

    def _retain_working_copy_scope(self, source: str, scope: _SourceScope) -> None:
        # Retain extraction scope only after the scan returns and
        # only while its paths are still valid. A selected volume
        # can disappear after request validation; handing that
        # stale scope to the deferred extractor would mark every
        # pre-existing RAW row as failed for 24 hours.
        if scope.dirs is not None:
            for directory in scope.dirs:
                if (
                    not self.is_excluded_scan_path(Path(directory))
                    and os.path.isdir(directory)
                ):
                    entry = (directory, "exact")
                    self.working_copy_scope.append(entry)
                    self.working_copy_scope_baselines[entry] = (
                        self.source_mount_baselines.get(
                            str(Path(source)), {},
                        )
                    )
                    entry_identities = dict(
                        self.source_mount_identities.get(
                            str(Path(source)), {},
                        )
                    )
                    directory_key = str(Path(directory))
                    entry_identities[directory_key] = (
                        scope.dir_identities.get(directory_key)
                    )
                    self.working_copy_scope_identities[entry] = entry_identities
        elif (
            not self.is_excluded_scan_path(Path(source))
            and os.path.isdir(source)
        ):
            # scanner.scan converts its root to Path before it
            # catalogs folder strings, which removes lexical
            # trailing separators and ``.`` components. Use that
            # exact spelling for the deferred SQL scope too.
            normalized_source = str(Path(source))
            entry = (
                (normalized_source, "exact")
                if not self.plan.recursive else normalized_source
            )
            self.working_copy_scope.append(entry)
            self.working_copy_scope_baselines[entry] = (
                self.source_mount_baselines.get(normalized_source, {})
            )
            self.working_copy_scope_identities[entry] = (
                self.source_mount_identities.get(normalized_source, {})
            )

    def _advance_past_failed_source(self) -> None:
        job = self.job
        scan_acc = self.scan_acc
        # Advance the counter past this source's frozen
        # manifest so the overall denominator is still
        # reached even when the scan failed — a source that
        # disconnected after discovery (scanner raises
        # FileNotFoundError on the missing root) would
        # otherwise leave the progress bar permanently below
        # its promised total. scan_acc["last_total"] holds
        # this source's frozen size; the ``finally`` block
        # below rolls it into ``prior`` via advance_scan_acc.
        if scan_acc["last_current"] < scan_acc["last_total"]:
            scan_acc["last_current"] = scan_acc["last_total"]
            # Emit a progress event now so the bar visibly
            # moves past this source instead of only jumping
            # once a later source's photo_cb re-publishes.
            # The frozen denominator is preserved; ``current``
            # advances by the failed source's manifest size.
            cum_current = (
                scan_acc["prior"] + scan_acc["last_current"]
            )
            cum_total = scan_acc["overall_total"]
            job["progress"]["current"] = cum_current
            job["progress"]["total"] = cum_total
            self.runner.update_step(
                job["id"], "scan",
                progress={"current": cum_current, "total": cum_total},
            )
            self.runner.push_event(job["id"], "progress", {
                "current": cum_current,
                "total": cum_total,
                "current_file": job["progress"].get("current_file", ""),
                "phase": "Importing in place",
                "phase_current": None,
                "phase_total": None,
                "phase_label": None,
            })

    def _finish_source(self, source: str) -> None:
        try:
            invalidate_new_images_after_scan(self.thread_db, source)
        except Exception as cache_exc:
            log.exception(
                "Failed to invalidate new-image cache for %s", source,
            )
            self._record_error(
                f"[{source}] cache invalidation failed after import: "
                f"{cache_exc}"
            )
        # scanner.scan touches disk and may reconcile ghost rows
        # (e.g. a user restored an original before running
        # import-in-place). The pre-scan health-check invalidation
        # only fires when a folder flips missing/ok, so also drop
        # the missing-originals cache once the scan itself has
        # run — even on partial failure, since rows are committed
        # incrementally.
        try:
            self.plan.service.invalidate_missing_originals()
        except Exception:
            log.exception(
                "Failed to invalidate missing-originals cache after in-place import scan of %s",
                source,
            )
        self._advance_scan_acc()

    # -- working copies ----------------------------------------------

    def _extract_deferred_working_copies(self) -> None:
        revalidated_scope = self._revalidated_working_copy_scope()
        if revalidated_scope:
            # Share this list with the batch so a crash partway through
            # still names every photo it had already marked failed;
            # otherwise ``_record_error`` would carry the pass-level
            # error alone and the per-photo failures the pass committed
            # would stay as silent 24h markers on the catalog rows.
            self.working_copy_failures = []
            try:
                self.extract_working_copies(
                    self.thread_db,
                    self.plan.vireo_dir,
                    status_callback=self._status_cb,
                    scope=revalidated_scope,
                    cancel_check=self._cancel_check,
                    failed_paths_sink=self.working_copy_failures,
                )
            except Exception as exc:
                # A notice, not a job error, as in a copy import: the
                # photos are cataloged in place, and only their derived
                # working copies are missing. The next scan of their
                # folders makes the ones this pass never reached.
                log.exception(
                    "In-place import working-copy generation failed",
                )
                self.working_copy_pass_error = str(exc) or type(exc).__name__

    def _revalidated_working_copy_scope(self) -> list[_WorkingCopyScopeEntry]:
        # A removable source can disappear after its scan succeeded
        # but before the aggregate extract pass runs (later sources
        # were still scanning, or a card was pulled between the loop
        # ending and this call). Revalidate every retained scope
        # entry now so the extractor never reads a vanished volume
        # and stamps 24h ``working_copy_failed_at`` markers on its
        # pre-existing catalog rows.
        revalidated_scope = []
        for entry in self.working_copy_scope:
            if isinstance(entry, tuple):
                path = entry[0]
            else:
                path = entry
            try:
                detached_mount = self.unmounted_since_baseline(
                    self.working_copy_scope_baselines.get(entry, {}),
                )
                changed_mount = self.changed_mount_since_baseline(
                    self.working_copy_scope_identities.get(entry, {}),
                )
                still_available = (
                    not self.is_excluded_scan_path(Path(path))
                    and detached_mount is None
                    and changed_mount is None
                    and os.path.isdir(path)
                )
            except OSError:
                still_available = False
                detached_mount = None
                changed_mount = None
            if still_available:
                revalidated_scope.append(entry)
            else:
                log.info(
                    "Skipping deferred working-copy scope %s: no "
                    "longer present, excluded, or mount changed%s",
                    path,
                    (
                        f" ({detached_mount or changed_mount})"
                        if detached_mount or changed_mount
                        else ""
                    ),
                )
        return revalidated_scope

    # -- result ------------------------------------------------------

    def _finish(self) -> JsonDict:
        if self.snapshot_paths is not None:
            # Pairing can merge a JPEG photo into its RAW and delete the
            # JPEG's row after photo_cb saw it (``_photo_merged_cb`` follows
            # that). Resolve the frozen paths again anyway so collections,
            # tags, and a chained Process job receive durable catalog IDs.
            catalog_ids_after = self._active_photo_ids_by_path()
            self.photo_ids = list(dict.fromkeys(
                catalog_ids_after[path]
                for path in self.snapshot_paths
                if path in self.indexed_paths and path in catalog_ids_after
            ))
        if self.plan.library_batch and self.photo_ids:
            with self.thread_db.transaction():
                self.thread_db.library.retain_photos(self.photo_ids)
        indexed = len(self.photo_ids)
        snapshot_unindexed = sorted(
            self.snapshot_eligible - self.indexed_paths
        ) if self.snapshot_paths is not None else []
        if self.cancelled or self._cancel_check():
            return self._cancelled_result(indexed, snapshot_unindexed)
        return self._completed_result(indexed, snapshot_unindexed)

    def _snapshot_result_fields(self, snapshot_unindexed: list[str]) -> JsonDict:
        known_before = set(self.snapshot_known_before)
        exclusion = self.plan.snapshot_exclusion
        return {
            "source_snapshot_id": self.plan.source_snapshot_id,
            "requested": self.snapshot_requested,
            "imported": len(self.indexed_paths - known_before),
            "already_cataloged": len(self.indexed_paths & known_before),
            "missing": len(self.snapshot_missing),
            "missing_paths": self.snapshot_missing[:100],
            "unreadable": len(self.snapshot_unreadable),
            "unreadable_paths": self.snapshot_unreadable[:100],
            "unindexed": len(snapshot_unindexed),
            "unindexed_paths": snapshot_unindexed[:100],
            "excluded_folders": len(exclusion["folders"]) if exclusion else 0,
            "excluded": exclusion["files"] if exclusion else 0,
        }

    def _apply_import_tags(self, result: JsonDict) -> None:
        plan = self.plan
        plan.service._apply_import_tags(
            plan.active_ws, self.photo_ids, plan.import_tags,
            plan.location_choices, result, job=self.job, runner=self.runner,
        )

    def _cancelled_result(self, indexed: int, snapshot_unindexed: list[str]) -> JsonDict:
        summary = f"{indexed} photos (cancelled)" + self._working_copy_summary_suffix()
        self.runner.update_step(
            self.job["id"], "scan", status="cancelled",
            summary=summary,
        )
        result = {
            "mode": "in_place",
            "ok": False,
            "cancelled": True,
            "discovered": indexed,
            "indexed": indexed,
            "failed": len(self.root_errors),
            "errors": self.root_errors + self.sidecar_failures.messages,
            "photo_ids": self.photo_ids,
        }
        self._add_sidecar_failures(result)
        if self.snapshot_paths is not None:
            result.update(self._snapshot_result_fields(snapshot_unindexed))
        # The working-copy pass commits a 24h failure marker on every
        # photo it marked failed before cancel. Carry those paths through
        # so the result and step summary say so, matching the completed
        # path; the per-photo markers would otherwise stay silent.
        self._add_working_copy_notice(result)
        self._apply_import_tags(result)
        return result

    def _add_sidecar_failures(self, result: JsonDict) -> None:
        """Name the photos whose sidecar keywords were not imported.

        The same lines are in ``errors``; this key lets the Import page
        list them apart from the errors about the photos themselves.
        """
        if self.sidecar_failures.messages:
            result["sidecar_failures"] = list(self.sidecar_failures.messages)

    def _add_working_copy_notice(self, result: JsonDict) -> None:
        """Name the photos left without a working copy (a notice, not an error).

        Covers per-photo failures and a crash of the whole pass. The photos
        were cataloged either way; failing the import over a derived copy
        would skip after-import processing.
        """
        from scanner import import_working_copy_notice

        notice = import_working_copy_notice(
            self.working_copy_failures, self.working_copy_pass_error,
        )
        if notice:
            result["working_copy_notice"] = notice
        if self.working_copy_failures:
            result["working_copy_failures"] = list(self.working_copy_failures)

    def _working_copy_summary_suffix(self) -> str:
        """The scan step's note on working copies the pass could not make."""
        parts = []
        if self.working_copy_failures:
            parts.append(f"{len(self.working_copy_failures):,} without a working copy")
        if self.working_copy_pass_error:
            parts.append("working copies stopped early")
        return "".join(f", {part}" for part in parts)

    def _completed_result(self, indexed: int, snapshot_unindexed: list[str]) -> JsonDict:
        snapshot_missing = self.snapshot_missing
        snapshot_unreadable = self.snapshot_unreadable
        metadata_warning = scan_metadata_warning()
        summary = f"{indexed} photos" + self._working_copy_summary_suffix()
        if metadata_warning:
            summary += f" — {metadata_warning}"
        snapshot_failures = (
            len(snapshot_missing)
            + len(snapshot_unreadable)
            + len(snapshot_unindexed)
        )
        all_errors = list(self.root_errors)
        if snapshot_missing:
            all_errors.append(
                f"{len(snapshot_missing)} snapshot file"
                f"{'s were' if len(snapshot_missing) != 1 else ' was'} "
                "missing at import time"
            )
        if snapshot_unreadable:
            all_errors.append(
                f"{len(snapshot_unreadable)} snapshot file"
                f"{'s were' if len(snapshot_unreadable) != 1 else ' was'} "
                "unreadable at import time"
            )
        if snapshot_unindexed:
            all_errors.append(
                f"{len(snapshot_unindexed)} available snapshot file"
                f"{'s were' if len(snapshot_unindexed) != 1 else ' was'} "
                "not indexed"
            )
        # Every photo was imported unless something above failed; a sidecar
        # whose keywords were not imported fails the job without that.
        photos_ok = not all_errors
        all_errors += self.sidecar_failures.messages
        if self.sidecar_failures.messages:
            summary += f", {self.sidecar_failures.note()}"
        self.runner.update_step(
            self.job["id"], "scan",
            status="failed" if all_errors else "completed",
            summary=summary,
            error=all_errors[0] if all_errors else None,
            error_count=len(all_errors) if all_errors else None,
        )
        result = {
            "mode": "in_place",
            "ok": not all_errors,
            "photos_ok": photos_ok,
            "discovered": indexed,
            "indexed": indexed,
            "failed": (
                snapshot_failures
                if self.snapshot_paths is not None else len(self.root_errors)
            ),
            "errors": all_errors,
            "photo_ids": self.photo_ids,
        }
        if self.snapshot_paths is not None:
            result.update(self._snapshot_result_fields(snapshot_unindexed))
        self._add_working_copy_notice(result)
        self._add_sidecar_failures(result)
        self._apply_import_tags(result)
        # Pause before publishing the collection or handing off to a
        # child job. Once the handoff starts, late parent requests must
        # not claim they can stop the independently running child.
        if not self.runner.begin_uncancellable(self.job["id"]):
            result["cancelled"] = True
        self.plan._chain_after_import(self.job, result)
        return result
