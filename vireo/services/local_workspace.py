"""Managed local copies for workspaces backed by slower storage.

The catalog continues to be the path source of truth.  Once staging has
finished successfully, folder paths belonging exclusively to the workspace are
rebased to a managed local tree.  Sync-back publishes only local changes, then
restores the original catalog paths and removes the managed copy.

Lifecycle state and the folder path mapping live in SQLite
(``local_workspaces`` / ``local_workspace_folders``) so every state
transition commits in the same transaction as the catalog path updates it
describes — there is no window where the catalog and the recorded state can
disagree.  The JSON manifest beside the copied files is a pure file
inventory (the staged baseline used for change detection and conflict
checks), never a state store.

States: ``staging`` (copy in progress or interrupted; catalog untouched),
``active`` (catalog rebased to the local tree), ``syncing`` (a sync-back
began publishing to the source and did not finish).
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import stat
import tempfile
import threading
import time
import unicodedata
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn, TypedDict

from file_replace import replace_file
from services import folder_merges, workspace_folders
from services.trash import TrashService

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
    from collections.abc import Set as AbstractSet

    from db import Database
    from services.service_types import JsonDict

    # A manifest file key: (root index, path relative to that root).
    ManifestKey = tuple[int, str]
    # One walked entry: (path relative to the walk root, full path, lstat).
    WalkEntry = tuple[str, str, os.stat_result]
    # One entry of the managed local tree: (full path, lstat).
    LocalEntry = tuple[str, os.stat_result]
    # Returns True once the caller wants the transfer to stop.
    CancelCheck = Callable[[], bool]
    # Called once before the first irreversible step; False aborts it.
    BeginCommit = Callable[[], bool]
    # Copy progress: (files copied, total files, bytes copied, total bytes, rel).
    CopyProgress = Callable[[int, int, int, int, str], None]
    # Scan or publish progress: (entries done, total entries, rel).
    StepProgress = Callable[[int, int, str], None]

MANIFEST_VERSION = 2

# Job types of the workspace-scoped stage/sync/discard transitions. The status
# endpoint whitelists them, and folder moves refuse to race one.
LOCAL_WORKSPACE_JOB_TYPES = frozenset(
    {"work-locally-stage", "work-locally-sync", "work-locally-discard"}
)
# Keep at least 5% of a destination volume free after a local copy, with
# sensible bounds for very small and very large disks.  The lower bound
# preserves the historical 1 GiB safety margin; the upper bound avoids making
# large external SSDs unnecessarily unusable for Work Locally.
LOCAL_RESERVE_BYTES = 1024**3
LOCAL_MAX_RESERVE_BYTES = 20 * 1024**3
LOCAL_RESERVE_FRACTION = 0.05
# A copied entry consumes at least one destination allocation unit even when
# its logical size is zero. Four KiB is the common minimum on APFS, NTFS, and
# ext filesystems; the separate volume reserve covers larger cluster sizes and
# filesystem metadata without making ordinary photo folders look enormous.
LOCAL_ALLOCATION_UNIT_BYTES = 4096

# Serializes stage/sync/discard per workspace. A short global guard covers
# stage's cross-workspace overlap validation so two concurrent stages cannot
# both pass the guards before either records its claim, and folder-mutating
# routes take the same guard around their (check, write) so a stage claim
# that would rebase the folder cannot slip in between the check and the write.
_LOCKS: dict[int, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()
_STAGE_GUARD = threading.Lock()


def _workspace_lock(workspace_id: int) -> threading.RLock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(int(workspace_id), threading.RLock())


def stage_boundary_lock() -> threading.Lock:
    """Return the shared lock every guard-plus-mutation critical section must hold.

    Stage's initial state-and-mapping insert holds this lock, so a folder- or
    workspace-membership route that reads ``local_workspace_folders`` /
    ``local_workspaces`` and then mutates ``folders`` / ``workspace_folders``
    can wrap the whole (read, write) in the same lock to atomically block the
    "guard says free → stage claims it → mutation runs on a now-claimed
    folder" race called out in the review.
    """
    return _STAGE_GUARD


class RootRecord(TypedDict):
    """One staged source root: the catalog folder and both of its locations."""

    folder_id: int
    source_path: str
    local_path: str


class FolderRecord(TypedDict):
    """One catalog folder a workspace stage rebases into the managed copy."""

    folder_id: int
    source_path: str
    local_path: str
    status: str


class DiskSpace(TypedDict):
    """Capacity of the volume a local copy would land on."""

    total_bytes: int
    free_bytes: int
    reserve_bytes: int
    device: int
    probe_path: str


class LocalWorkspaceError(RuntimeError):
    """A user-actionable local workspace failure."""


class LocalWorkspaceConflict(LocalWorkspaceError):
    """The source changed after staging and must not be overwritten."""

    def __init__(self, paths: list[str]) -> None:
        self.paths = paths
        preview = ", ".join(paths[:3])
        if len(paths) > 3:
            preview += f", and {len(paths) - 3} more"
        super().__init__(f"Files changed on the source while working locally: {preview}")


class LocalWorkspaceCancelled(LocalWorkspaceError):
    """The caller cancelled a still-interruptible transfer."""


class LocalWorkspaceTrashRefused(LocalWorkspaceError):
    """The Trash refused source files a sync was deleting, so they were kept.

    ``failures`` holds one ``{"path", "error"}`` per kept file and ``keys``
    the manifest keys of those files. The sync stops before it publishes
    anything and the session stays in ``syncing``, so finishing the sync
    offers the same deletions again.
    """

    def __init__(self, failures: list[JsonDict], keys: list[ManifestKey]) -> None:
        self.failures = failures
        self.keys = keys
        count = len(failures)
        preview = ", ".join(f"{item['path']} ({item['error']})" for item in failures[:3])
        if count > 3:
            preview += f", and {count - 3} more"
        super().__init__(
            f"{count} source file{'' if count == 1 else 's'} could not be moved to the Trash "
            f"and {'was' if count == 1 else 'were'} kept: {preview}. "
            "Local changes were not synced."
        )


@dataclass(frozen=True)
class SourceDeletion:
    """How a sync removes the source files the local copy no longer has.

    Files go to the Trash through ``trash``. ``permanent_limit`` is the
    user's answer after the Trash refused some of them: ``None`` keeps
    every refused file, a number allows that many of the files recorded as
    refused to be unlinked instead.
    """

    trash: TrashService
    permanent_limit: int | None = None


@dataclass(frozen=True)
class SourceRemoval:
    """What a sync's deletion pass did on source storage."""

    trashed: int = 0
    deleted_permanently: int = 0
    links_removed: int = 0


def local_space_reserve(total_bytes: int) -> int:
    """Return the free-space reserve Work Locally keeps on a volume."""
    proportional = int(max(0, total_bytes) * LOCAL_RESERVE_FRACTION)
    return min(LOCAL_MAX_RESERVE_BYTES, max(LOCAL_RESERVE_BYTES, proportional))


def destination_disk_space(path: str | Path, *, cancel_check: CancelCheck | None = None) -> DiskSpace:
    """Return capacity details for the volume containing ``path``.

    Destination folders commonly do not exist yet. Walk up to the closest
    existing ancestor so the preview can report capacity before staging has
    created anything.
    """
    requested = Path(path).expanduser()
    probe = requested
    while True:
        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Folder scan cancelled")
        if os.path.lexists(probe):
            break
        parent = probe.parent
        if parent == probe:
            break
        probe = parent
    if cancel_check and cancel_check():
        raise LocalWorkspaceCancelled("Folder scan cancelled")
    try:
        usage = shutil.disk_usage(probe)
        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Folder scan cancelled")
        device = os.stat(probe).st_dev
    except OSError as exc:
        raise LocalWorkspaceError(
            f"Could not check free space at {requested}: {exc}"
        ) from exc
    return {
        "total_bytes": usage.total,
        "free_bytes": usage.free,
        "reserve_bytes": local_space_reserve(usage.total),
        "device": device,
        "probe_path": str(probe),
    }


def destination_case_insensitive(path: str | Path, *, cancel_check: CancelCheck | None = None) -> bool:
    """Probe whether the existing volume containing ``path`` folds case."""
    return _destination_name_alias(path, normalization=False, cancel_check=cancel_check)


def destination_unicode_normalization_insensitive(
    path: str | Path, *, cancel_check: CancelCheck | None = None,
) -> bool:
    """Probe Unicode normalization independently of the volume's case policy."""
    return _destination_name_alias(path, normalization=True, cancel_check=cancel_check)


def _destination_name_alias(
    path: str | Path, *, normalization: bool, cancel_check: CancelCheck | None = None,
) -> bool:
    """Create a temporary name and test the alternate spelling on its volume."""
    base = Path(path).expanduser()
    while True:
        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Folder scan cancelled")
        if base.is_dir():
            break
        parent = base.parent
        if parent == base:
            break
        base = parent
    if cancel_check and cancel_check():
        raise LocalWorkspaceCancelled("Folder scan cancelled")
    try:
        prefix = "VireoUnicodeProbe-é-" if normalization else "VireoCaseProbe-"
        fd, probe = tempfile.mkstemp(prefix=prefix, dir=str(base))
    except OSError as exc:
        raise LocalWorkspaceError(
            f"Could not inspect the destination filesystem at {path}: {exc}"
        ) from exc
    os.close(fd)
    try:
        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Folder scan cancelled")
        name = os.path.basename(probe)
        alternate_name = unicodedata.normalize("NFD", name) if normalization else name.lower()
        alternate = os.path.join(os.path.dirname(probe), alternate_name)
        result = alternate != probe and os.path.exists(alternate)
        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Folder scan cancelled")
        return result
    finally:
        with suppress(FileNotFoundError):
            os.unlink(probe)


def _estimated_destination_bytes(st: os.stat_result) -> int:
    """Conservatively estimate allocation consumed by one copied entry."""
    if stat.S_ISREG(st.st_mode):
        units = max(
            1,
            (st.st_size + LOCAL_ALLOCATION_UNIT_BYTES - 1)
            // LOCAL_ALLOCATION_UNIT_BYTES,
        )
        return units * LOCAL_ALLOCATION_UNIT_BYTES
    return LOCAL_ALLOCATION_UNIT_BYTES


def _validated_tree_entries(source: str, *, cancel_check: CancelCheck | None = None) -> Iterator[WalkEntry]:
    """Yield safe, supported entries from a validated source directory."""
    if cancel_check and cancel_check():
        raise LocalWorkspaceCancelled("Folder scan cancelled")
    try:
        root_st = os.lstat(source)
    except OSError as exc:
        raise LocalWorkspaceError(f"Workspace folder is unavailable: {source}") from exc
    if cancel_check and cancel_check():
        raise LocalWorkspaceCancelled("Folder scan cancelled")
    if stat.S_ISLNK(root_st.st_mode):
        raise LocalWorkspaceError(
            f"Workspace root is a symlink and cannot be staged: {source}"
        )
    if not stat.S_ISDIR(root_st.st_mode):
        raise LocalWorkspaceError(f"Workspace folder is unavailable: {source}")

    try:
        for rel, full, st in _walk_entries(source, cancel_check=cancel_check):
            # Filesystem calls on network volumes may take a long time and
            # cannot be interrupted while the kernel is servicing them. Check
            # immediately after each one returns so an obsolete preflight does
            # not continue walking the rest of the tree.
            if cancel_check and cancel_check():
                raise LocalWorkspaceCancelled("Folder scan cancelled")
            mode = st.st_mode
            if stat.S_ISLNK(mode):
                if not _symlink_stays_within(full, source):
                    raise LocalWorkspaceError(
                        f"Symlink escapes or uses an absolute target and cannot be staged: {full}"
                    )
            elif not stat.S_ISREG(mode) and not stat.S_ISDIR(mode):
                raise LocalWorkspaceError(f"Unsupported special file in workspace: {full}")
            yield rel, full, st
    except OSError as exc:
        raise LocalWorkspaceError(
            f"Could not read workspace directory: {exc}"
        ) from exc


def source_tree_size(source: str, *, cancel_check: CancelCheck | None = None) -> tuple[int, int, int]:
    """Return copied-file count, logical bytes, and estimated allocated bytes."""

    total_files = 0
    total_bytes = 0
    # The destination root directory itself is created for every source.
    estimated_bytes = LOCAL_ALLOCATION_UNIT_BYTES
    for _rel, _full, st in _validated_tree_entries(
        source, cancel_check=cancel_check
    ):
        mode = st.st_mode
        if stat.S_ISREG(mode):
            total_bytes += st.st_size
            total_files += 1
            estimated_bytes += _estimated_destination_bytes(st)
        elif stat.S_ISLNK(mode):
            total_files += 1
            estimated_bytes += _estimated_destination_bytes(st)
        elif stat.S_ISDIR(mode):
            estimated_bytes += _estimated_destination_bytes(st)
    return total_files, total_bytes, estimated_bytes


def workspace_dir(vireo_dir: str, workspace_id: int) -> Path:
    return Path(vireo_dir) / "local-workspaces" / str(int(workspace_id))


def _remove_workspace_dir(vireo_dir: str, workspace_id: int) -> None:
    """Remove a workspace's managed-copy directory safely.

    ``shutil.rmtree(..., ignore_errors=True)`` on a symlinked directory
    silently leaves the symlink in place; a stale or user-created symlink at
    ``local-workspaces/<id>`` would then let staging/discard write the
    managed copy into whatever tree the symlink points at (or make the next
    stage's ``base / "files"`` land under a foreign directory). Reject the
    symlink by unlinking it first so we never touch — or follow it into —
    an unrelated tree.
    """
    base = workspace_dir(vireo_dir, workspace_id)
    try:
        st = os.lstat(base)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(st.st_mode):
        with suppress(FileNotFoundError):
            os.unlink(base)
        return
    if stat.S_ISDIR(st.st_mode):
        shutil.rmtree(base, ignore_errors=True)
        return
    # A regular file or special file where a directory is expected is stale
    # debris; remove it so staging can create the directory fresh.
    with suppress(FileNotFoundError):
        os.unlink(base)


def manifest_path(vireo_dir: str, workspace_id: int) -> Path:
    return workspace_dir(vireo_dir, workspace_id) / "manifest.json"


def _sync_recovery_path(vireo_dir: str, workspace_id: int) -> Path:
    """The confirmed-deletion set persisted at the sync recovery boundary."""
    return workspace_dir(vireo_dir, workspace_id) / "sync-recovery.json"


def _sync_recovery_payload(
    deleted_keys: Iterable[ManifestKey], trash_refused: AbstractSet[ManifestKey] = frozenset()
) -> JsonDict:
    """The recovery marker's contents: confirmed deletions and Trash refusals.

    ``trash_refused`` lists the confirmed deletions the Trash kept on the
    last attempt, the only files a later attempt may delete permanently.
    """
    deleted = [(int(root_index), rel) for root_index, rel in deleted_keys]
    return {
        "confirmed_deletions": [list(key) for key in deleted],
        "trash_refused": [list(key) for key in deleted if key in trash_refused],
    }


def _confirmed_after_resume(
    deleted: Sequence[ManifestKey], recovery_confirmed: AbstractSet[ManifestKey] | None
) -> list[ManifestKey]:
    """The confirmed-deletion set a resumed sync writes back to its marker.

    It keeps every deletion an earlier attempt confirmed, not only the ones
    still pending. A confirmed file that an earlier attempt removed and the
    user then restored locally is republished because the marker lists it,
    and a sync the Trash stops can be resumed any number of times.
    """
    return sorted(set(deleted) | (recovery_confirmed or set()))


def _write_sync_recovery(
    vireo_dir: str,
    workspace_id: int,
    deleted_keys: Iterable[ManifestKey],
    trash_refused: AbstractSet[ManifestKey] = frozenset(),
) -> None:
    """Record the deletion set the user confirmed before the sync began.

    A resumed sync must not silently authorize any additional source
    deletion that appeared after the first attempt was interrupted — the
    user only confirmed the deletions listed here.
    """
    path = _sync_recovery_path(vireo_dir, workspace_id)
    _write_manifest(path, _sync_recovery_payload(deleted_keys, trash_refused))


def _load_trash_refused(path: Path) -> set[ManifestKey]:
    """The keys a recovery marker records as refused by the Trash.

    Only these may be deleted permanently. A missing or unreadable marker
    records none, so the Trash is tried again first.
    """
    try:
        with path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return set()
    refused = data.get("trash_refused") if isinstance(data, dict) else None
    result: set[ManifestKey] = set()
    for entry in refused if isinstance(refused, list) else []:
        if isinstance(entry, list) and len(entry) == 2:
            with suppress(TypeError, ValueError):
                result.add((int(entry[0]), str(entry[1])))
    return result


def _load_sync_recovery(vireo_dir: str, workspace_id: int) -> set[ManifestKey] | None:
    """Return the confirmed-deletion key set from the sync recovery file, or None."""
    path = _sync_recovery_path(vireo_dir, workspace_id)
    try:
        with path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as exc:
        raise LocalWorkspaceError(f"Sync recovery marker is unreadable: {exc}") from exc
    confirmed = data.get("confirmed_deletions")
    if not isinstance(confirmed, list):
        return set()
    result: set[ManifestKey] = set()
    for entry in confirmed:
        if isinstance(entry, list) and len(entry) == 2:
            root_index, rel = entry
            try:
                result.add((int(root_index), str(rel)))
            except (TypeError, ValueError):
                continue
    return result


def local_state(db: Database, workspace_id: int) -> JsonDict | None:
    """Return the workspace's local-workspace state row, or None."""
    row = db.local_workspaces.get_state(workspace_id)
    return dict(row) if row else None


def has_local_workspace(db: Database, workspace_id: int) -> bool:
    return local_state(db, workspace_id) is not None


def folder_has_local_workspace(db: Database, folder_id: int) -> tuple[bool, int | None]:
    """True if this folder is covered by any workspace's local_workspace_folders row.

    Folder-level mutations (relocate/delete on ``/api/folders/<id>``) rebase or
    remove the ``folders`` row that ``local_workspace_folders`` and the manifest
    point at, so a later sync/discard would be unable to restore the catalog.
    Returns the workspace_id so callers can name it in the refusal message.
    """
    row = db.local_workspaces.workspace_for_folder(folder_id)
    if row is None:
        return False, None
    return True, int(row["workspace_id"])


def _db_mappings(db: Database, workspace_id: int) -> list[JsonDict]:
    rows = db.local_workspaces.mappings(workspace_id)
    return [dict(row) for row in rows]


def _db_roots(db: Database, workspace_id: int) -> list[JsonDict]:
    return [m for m in _db_mappings(db, workspace_id) if m["is_root"]]


def _write_manifest(path: Path, data: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    with tmp.open("w", encoding="utf-8") as handle:
        json.dump(data, handle, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    # Windows AV/indexers can hold the destination open transiently; use the
    # same retry-aware replace as config writes.
    replace_file(str(tmp), str(path))


def _load_manifest(vireo_dir: str, workspace_id: int) -> JsonDict | None:
    path = manifest_path(vireo_dir, workspace_id)
    try:
        with path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as exc:
        raise LocalWorkspaceError(f"Local workspace manifest is unreadable: {exc}") from exc
    if data.get("version") != MANIFEST_VERSION:
        raise LocalWorkspaceError("Local workspace manifest was created by an unsupported Vireo version")
    if int(data.get("workspace_id", -1)) != int(workspace_id):
        raise LocalWorkspaceError("Local workspace manifest belongs to another workspace")
    return data


def _norm(path: str) -> str:
    return os.path.normcase(os.path.abspath(path))


def _is_within(path: str, root: str) -> bool:
    try:
        return os.path.commonpath([_norm(path), _norm(root)]) == _norm(root)
    except ValueError:
        return False


def _physical_is_within(path: str, root: str) -> bool:
    try:
        resolved_path = os.path.normcase(os.path.realpath(path))
        resolved_root = os.path.normcase(os.path.realpath(root))
        return os.path.commonpath([resolved_path, resolved_root]) == resolved_root
    except (ValueError, OSError):
        return False


def _symlink_target_stays_within(target: str, link_path: str, root: str) -> bool:
    if os.path.isabs(target):
        return False
    parent_rel = os.path.relpath(os.path.dirname(link_path), root)
    lexical_parts = [] if parent_rel == os.curdir else list(Path(parent_rel).parts)
    for part in Path(target).parts:
        if part in {"", os.curdir}:
            continue
        if part == os.pardir:
            if not lexical_parts:
                return False
            lexical_parts.pop()
        else:
            lexical_parts.append(part)
    resolved = os.path.join(os.path.dirname(link_path), target)
    return _physical_is_within(resolved, root)


def _symlink_stays_within(path: str, root: str) -> bool:
    return _symlink_target_stays_within(os.readlink(path), path, root)


def _relative(path: str, root: str) -> str:
    rel = os.path.relpath(path, root)
    if rel == os.curdir:
        return ""
    if rel == os.pardir or rel.startswith(os.pardir + os.sep):
        raise LocalWorkspaceError(f"Path is outside workspace root: {path}")
    return rel


def _sha256(path: str, cancel_check: CancelCheck | None = None) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            if cancel_check and cancel_check():
                raise LocalWorkspaceCancelled("Local workspace transfer cancelled")
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _raise_walk_error(error: OSError) -> NoReturn:
    raise LocalWorkspaceError(f"Could not read workspace directory: {error}") from error


def _dest_case_insensitive(local_base: Path) -> bool:
    """Probe whether the local base directory's filesystem folds case.

    Two source paths that only differ in case (``Bird.jpg`` vs
    ``bird.jpg``) copy to the same destination on Windows/macOS defaults;
    the second silently overwrites the first while the manifest still
    records both entries. Callers use this probe to reject such source
    pairs before any file is copied.
    """
    base = local_base.parent
    base.mkdir(parents=True, exist_ok=True)
    return destination_case_insensitive(base)


def _open_walk_directory(
    dirpath: str, root: str, directory_st: os.stat_result | None
) -> tuple[int | None, os.stat_result | None]:
    """Open ``dirpath`` with ``O_NOFOLLOW`` for enumeration.

    Returns ``(dir_fd, swapped_st)``. ``dir_fd`` is None where the platform
    has no ``O_NOFOLLOW`` (enumerate by path then). ``swapped_st`` is set
    when a queued child stopped being a directory before the open: the
    caller yields it with that fresh stat instead of descending.
    """
    if not hasattr(os, "O_NOFOLLOW"):
        return None, None
    open_flags = os.O_RDONLY | os.O_NOFOLLOW
    if hasattr(os, "O_DIRECTORY"):
        open_flags |= os.O_DIRECTORY
    try:
        return os.open(dirpath, open_flags), None
    except OSError as error:
        if error.errno in {errno.ELOOP, errno.ENOTDIR, errno.ENOENT}:
            # dirpath became a symlink, changed type, or was removed
            # between our lstat and this open. Re-lstat so the caller
            # sees the fresh type; a queued child is yielded with its
            # new stat while a root topology change is fatal.
            try:
                swapped_st = os.lstat(dirpath)
            except OSError as swapped_err:
                _raise_walk_error(swapped_err)
            if directory_st is None:
                raise LocalWorkspaceError(
                    f"Workspace root changed during directory scan: {root}"
                ) from error
            if stat.S_ISDIR(swapped_st.st_mode):
                # A transient open failure followed by a directory
                # lstat is ambiguous: skipping it would silently omit
                # the entire subtree from size checks and staging.
                raise LocalWorkspaceError(
                    f"Workspace directory changed during directory scan: {dirpath}"
                ) from error
            return None, swapped_st
        _raise_walk_error(error)


def _scan_walk_directory(
    dirpath: str,
    root: str,
    dir_fd: int | None,
    child_directories: list[tuple[str, os.stat_result]],
    cancel_check: CancelCheck | None = None,
) -> Iterator[WalkEntry]:
    """Yield the non-directory entries of one directory; queue its subdirectories.

    Enumerates through ``dir_fd`` when one is open (and closes it), else by
    path. Subdirectories are appended to ``child_directories`` with their
    ``lstat`` for the caller to descend into.
    """
    scan_target = dir_fd if dir_fd is not None else dirpath
    try:
        entries = os.scandir(scan_target)
        with entries:
            iterator = iter(entries)
            while True:
                if cancel_check and cancel_check():
                    raise LocalWorkspaceCancelled("Folder scan cancelled")
                try:
                    entry = next(iterator)
                except StopIteration:
                    break
                if cancel_check and cancel_check():
                    raise LocalWorkspaceCancelled("Folder scan cancelled")
                full = os.path.join(dirpath, entry.name)
                # entry.stat with the fd-based scandir routes through
                # fstatat on the parent descriptor, so an intermediate
                # swap cannot redirect the stat of the final component.
                # On Windows DirEntry.stat leaves st_dev/st_ino zero, so
                # versions taken here would never match a later os.lstat.
                # Windows scandir has no dir_fd, so lstat by path is no
                # weaker there.
                st = os.lstat(full) if os.name == "nt" else entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(st.st_mode):
                    child_directories.append((full, st))
                else:
                    yield _relative(full, root), full, st
    except OSError as error:
        _raise_walk_error(error)
    finally:
        if dir_fd is not None:
            with suppress(OSError):
                os.close(dir_fd)


def _walk_entries(root: str, *, cancel_check: CancelCheck | None = None) -> Iterator[WalkEntry]:
    """Yield ``(rel, full, lstat)`` for every entry under root.

    Directories are included (so callers can recreate structure, including
    empty directories); directory symlinks are yielded as link entries and
    not descended into. Child directories are re-stat'ed immediately before
    descent so a symlink replacement cannot redirect traversal outside root.
    On Unix the directory is then reopened with ``O_NOFOLLOW`` before its
    contents are enumerated, which closes the narrow window between the
    fresh ``lstat`` and the ``scandir`` opendir; a swap in that window
    fails the open with ``ELOOP`` instead of letting ``scandir`` follow a
    replacement symlink into an unrelated tree. Per-entry ``stat`` is done
    via the parent's directory descriptor so intermediate ancestor swaps
    cannot redirect the child's stat either.

    ``cancel_check`` is checked between ``scandir`` entries, before every
    ``os.lstat``, and between the ``lstat`` and the potentially blocking
    directory open. On a slow network volume, any of these operations may
    block, but the scan stops as soon as the current filesystem call returns
    instead of letting a directory-wide batch finish first.
    """
    pending: list[tuple[str, os.stat_result | None]] = [(root, None)]
    while pending:
        dirpath, directory_st = pending.pop()
        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Folder scan cancelled")
        try:
            current_st = os.lstat(dirpath)
        except OSError as error:
            _raise_walk_error(error)
        # Slow SMB shares can block for many seconds inside the enumeration
        # below. Recheck cancellation between the potentially blocking lstat
        # above and the open/scandir so an obsolete preflight does not have
        # to wait for another whole filesystem call before it can back out.
        # This matters most for the root, whose lstat is not followed by a
        # yield, but it applies to popped children too.
        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Folder scan cancelled")
        # A queued child that is no longer a directory (replaced by a symlink
        # or a plain file since the parent's scandir listed it) is yielded
        # with the fresh stat and skipped for descent. The caller's symlink
        # guard then refuses escaping targets; a type flip to a regular file
        # is reported through the normal unsupported-type check.
        if directory_st is not None and not stat.S_ISDIR(current_st.st_mode):
            yield _relative(dirpath, root), dirpath, current_st
            continue
        if directory_st is None and not stat.S_ISDIR(current_st.st_mode):
            raise LocalWorkspaceError(
                f"Workspace root changed during directory scan: {root}"
            )
        # Open the directory with O_NOFOLLOW so a symlink swap in the tiny
        # window between the lstat above and scandir cannot silently redirect
        # enumeration into an unrelated tree. Enumerating through the fd also
        # keeps per-entry stat calls anchored to the parent's descriptor, so
        # an intermediate ancestor swap cannot escape either. On Windows
        # (no O_NOFOLLOW) NTFS symlink creation requires elevation, so fall
        # back to the direct path.
        dir_fd, swapped_st = _open_walk_directory(dirpath, root, directory_st)
        if swapped_st is not None:
            yield _relative(dirpath, root), dirpath, swapped_st
            continue
        if directory_st is not None:
            yield _relative(dirpath, root), dirpath, current_st
        child_directories: list[tuple[str, os.stat_result]] = []
        yield from _scan_walk_directory(dirpath, root, dir_fd, child_directories, cancel_check)

        # Stack order preserves scandir's depth-first ordering.
        for child in reversed(child_directories):
            if cancel_check and cancel_check():
                raise LocalWorkspaceCancelled("Folder scan cancelled")
            pending.append(child)


def _collect_source_entries(
    roots: Sequence[RootRecord], local_base: Path
) -> tuple[dict[int, list[WalkEntry]], int, int]:
    """Walk every source root once; validate entries and total up the copy.

    Returns (entries per root index, total_files, total_bytes). The entry
    lists are reused by the copy loop so staging enumerates the (slow)
    source storage exactly once.
    """
    per_root: dict[int, list[WalkEntry]] = {}
    total_bytes = 0
    estimated_bytes = 0
    total_files = 0
    local_base.parent.mkdir(parents=True, exist_ok=True)
    case_insensitive_target = _dest_case_insensitive(local_base)
    for index, root in enumerate(roots):
        source = root["source_path"]
        estimated_bytes += LOCAL_ALLOCATION_UNIT_BYTES
        entries: list[WalkEntry] = []
        folded_seen: dict[str, str] = {}
        for rel, full, st in _validated_tree_entries(source):
            mode = st.st_mode
            if stat.S_ISREG(mode):
                total_bytes += st.st_size
                total_files += 1
                estimated_bytes += _estimated_destination_bytes(st)
            elif stat.S_ISLNK(mode):
                total_files += 1
                estimated_bytes += _estimated_destination_bytes(st)
            elif stat.S_ISDIR(mode):
                estimated_bytes += _estimated_destination_bytes(st)
            if case_insensitive_target and rel:
                # Normalize Unicode form before folding case: macOS
                # (HFS+/APFS) and Windows also collapse canonically
                # equivalent codepoint sequences (e.g. NFC/NFD forms of
                # "é"), so two source paths that look different but
                # canonicalize to the same destination name would
                # otherwise pass this probe and let the second copy
                # silently overwrite the first while the manifest still
                # records both entries.
                key = unicodedata.normalize("NFC", rel).casefold()
                prior = folded_seen.get(key)
                if prior is not None and prior != rel:
                    raise LocalWorkspaceError(
                        "Source paths only differ in case or Unicode "
                        "normalization and would collide on the local "
                        f"filesystem: {os.path.join(source, prior)} vs {full}"
                    )
                folded_seen[key] = rel
            entries.append((rel, full, st))
        per_root[index] = entries

    usage = shutil.disk_usage(local_base.parent)
    reserve = local_space_reserve(usage.total)
    required = estimated_bytes + reserve
    if usage.free < required:
        raise LocalWorkspaceError(
            f"Not enough local space: need {required:,} bytes including safety reserve, "
            f"but only {usage.free:,} bytes are free"
        )
    return per_root, total_files, total_bytes


def _open_source_regular_within_root(source_root: str, source: str) -> int:
    """Open ``source`` for read while refusing symlink swaps in any component.

    ``O_NOFOLLOW`` only protects the final path component; if a NAS-side
    process replaces an intermediate ancestor with a symlink after
    ``_collect_source_entries()`` walked it, a bare ``os.open(source)`` would
    follow that symlink and read a file from outside the workspace (staging
    would then record the smuggled bytes as part of the managed copy).

    On platforms that expose ``O_NOFOLLOW``/``O_DIRECTORY`` we descend the
    ancestor chain one component at a time using ``dir_fd`` + ``O_NOFOLLOW``,
    so a symlink swap anywhere between ``source_root`` and ``source`` fails
    the open with ``ELOOP`` instead of silently escaping. ``source_root`` is
    already validated up front (``_preflight_sources`` / the
    ``sync_back`` lstat guard reject symlinked roots) so it is safe to open
    without ``O_NOFOLLOW``.

    On Windows (no ``O_NOFOLLOW``) NTFS symlinks require elevated privileges
    to create, so this falls back to opening ``source`` directly.
    """
    base_flags = os.O_RDONLY
    if hasattr(os, "O_BINARY"):
        base_flags |= os.O_BINARY
    if not hasattr(os, "O_NOFOLLOW"):
        return os.open(source, base_flags)

    rel = os.path.relpath(source, source_root)
    if rel == "." or rel.startswith(".."):
        # The caller passed a source outside its recorded root — treat it
        # as a topology change and refuse before opening anything.
        raise LocalWorkspaceError(
            f"Source entry is not under its recorded root: {source}"
        )
    parts = rel.split(os.sep)

    dir_open_flags = os.O_RDONLY | os.O_NOFOLLOW
    if hasattr(os, "O_DIRECTORY"):
        dir_open_flags |= os.O_DIRECTORY
    file_open_flags = base_flags | os.O_NOFOLLOW

    root_flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        root_flags |= os.O_DIRECTORY
    root_fd = os.open(source_root, root_flags)
    open_fds = [root_fd]
    try:
        dir_fd = root_fd
        for part in parts[:-1]:
            new_fd = os.open(part, dir_open_flags, dir_fd=dir_fd)
            open_fds.append(new_fd)
            dir_fd = new_fd
        return os.open(parts[-1], file_open_flags, dir_fd=dir_fd)
    finally:
        for fd in open_fds:
            with suppress(OSError):
                os.close(fd)


def _copy_regular_with_hash(
    source: str, destination: str, source_root: str, cancel_check: CancelCheck | None = None
) -> JsonDict:
    os.makedirs(os.path.dirname(destination), exist_ok=True)
    # A source entry that was a regular file during _walk_entries can be
    # swapped to a symlink or FIFO before we open it: a bare open() would then
    # follow the link (reading from outside the workspace) or block on the
    # FIFO. Re-lstat immediately before open and fstat the opened descriptor
    # so a type flip in either window aborts staging instead of quietly
    # copying the wrong bytes. _open_source_regular_within_root descends the
    # ancestor chain with O_NOFOLLOW so an intermediate-directory swap to a
    # symlink cannot escape the workspace either.
    for attempt in range(2):
        before = os.stat(source, follow_symlinks=False)
        if not stat.S_ISREG(before.st_mode):
            raise LocalWorkspaceError(
                f"Source entry is no longer a regular file and cannot be staged: {source}"
            )
        fd, tmp = tempfile.mkstemp(
            prefix=f".{os.path.basename(destination)}.vireo-copying-",
            dir=os.path.dirname(destination),
        )
        os.close(fd)
        digest = hashlib.sha256()
        source_fd = None
        try:
            try:
                source_fd = _open_source_regular_within_root(source_root, source)
            except LocalWorkspaceError:
                raise
            except OSError as exc:
                raise LocalWorkspaceError(
                    f"Source entry could not be opened as a regular file: {source}"
                ) from exc
            fd_stat = os.fstat(source_fd)
            if not stat.S_ISREG(fd_stat.st_mode):
                raise LocalWorkspaceError(
                    f"Source entry is no longer a regular file and cannot be staged: {source}"
                )
            src = os.fdopen(source_fd, "rb")
            source_fd = None
            with src, open(tmp, "wb") as dst:
                while True:
                    if cancel_check and cancel_check():
                        raise LocalWorkspaceCancelled("Local workspace transfer cancelled")
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    dst.write(chunk)
                    digest.update(chunk)
            # No per-file fsync: until the activation transaction commits, a
            # crash resolves to state 'staging' and the whole tree is
            # discarded and re-staged, so individual durability buys nothing.
            shutil.copystat(source, tmp, follow_symlinks=False)
            after = os.stat(source, follow_symlinks=False)
            if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                os.unlink(tmp)
                if attempt == 0:
                    continue
                raise LocalWorkspaceError(f"Source kept changing while it was copied: {source}")
            replace_file(tmp, destination)
            return {
                "type": "file",
                "size": after.st_size,
                "mtime_ns": after.st_mtime_ns,
                "sha256": digest.hexdigest(),
            }
        except BaseException:
            if source_fd is not None:
                with suppress(OSError):
                    os.close(source_fd)
            with suppress(FileNotFoundError):
                os.unlink(tmp)
            raise
    raise AssertionError("copy retry loop exhausted")


def _copy_entry(
    source: str,
    destination: str,
    st: os.stat_result,
    source_root: str,
    cancel_check: CancelCheck | None = None,
) -> JsonDict | None:
    mode = st.st_mode
    if stat.S_ISDIR(mode):
        os.makedirs(destination, exist_ok=True)
        return None
    if stat.S_ISLNK(mode):
        # A NAS-side swap between _collect_source_entries and here can point
        # the link at an absolute or escaping target: re-lstat and readlink
        # once, validate that exact target, and create the local link from
        # the same value so a swap between the check and the symlink call
        # cannot smuggle an unsafe target into the managed tree.
        try:
            current_st = os.lstat(source)
        except OSError as exc:
            raise LocalWorkspaceError(
                f"Source symlink is no longer readable: {source}"
            ) from exc
        if not stat.S_ISLNK(current_st.st_mode):
            raise LocalWorkspaceError(
                f"Source entry changed type before it could be staged: {source}"
            )
        try:
            target = os.readlink(source)
        except OSError as exc:
            raise LocalWorkspaceError(
                f"Source symlink is no longer readable: {source}"
            ) from exc
        if not _symlink_target_stays_within(target, source, source_root):
            raise LocalWorkspaceError(
                f"Symlink escapes or uses an absolute target and cannot be staged: {source}"
            )
        os.makedirs(os.path.dirname(destination), exist_ok=True)
        with suppress(FileNotFoundError):
            os.unlink(destination)
        os.symlink(target, destination)
        return {"type": "symlink", "target": target}
    if not stat.S_ISREG(mode):
        raise LocalWorkspaceError(f"Unsupported special file in workspace: {source}")
    return _copy_regular_with_hash(source, destination, source_root, cancel_check)


def _other_local_source_roots(db: Database, workspace_id: int) -> list[str]:
    rows = db.local_workspaces.other_source_roots(workspace_id)
    return [row["source_path"] for row in rows]


def _root_records(
    db: Database, workspace_id: int, local_base: Path
) -> tuple[list[RootRecord], list[FolderRecord]]:
    roots = [dict(row) for row in workspace_folders.get_workspace_folder_roots(db, workspace_id)]
    folders = [dict(row) for row in workspace_folders.get_workspace_folders(db, workspace_id)]
    if not roots:
        raise LocalWorkspaceError("Add at least one folder before working locally")

    # Sort by the normalized path key only; a tie-breaker over row dicts would
    # raise TypeError before the informative overlap error could run when two
    # roots normalize to the same value (e.g. case-only variants on a
    # case-insensitive workspace).
    normalized = sorted(
        ((_norm(row["path"]), row) for row in roots), key=lambda pair: pair[0]
    )
    for index, (path, _row) in enumerate(normalized):
        for other, _other_row in normalized[index + 1 :]:
            if _is_within(other, path):
                raise LocalWorkspaceError("Workspace roots overlap; remove the nested root before working locally")

    shared = db.local_workspaces.shared_folder_path(workspace_id)
    if shared:
        raise LocalWorkspaceError(
            f"Folder is also used by another workspace: {shared['path']}. "
            "Remove the shared folder there before working locally."
        )

    # A recursive root in another workspace may cover one of these folders
    # without having materialized the exact workspace_folders row yet. Since
    # folders.path is global, rebasing that covered folder would still break
    # the other workspace. Check path coverage in both directions as well as
    # the exact-ID links above. Another active local workspace's catalog rows
    # point at its managed copy, so its claim on the original source roots
    # comes from local_workspace_folders.
    other_roots = db.local_workspaces.other_workspace_root_paths(workspace_id)
    other_root_paths = {row["path"] for row in other_roots}
    other_root_paths.update(_other_local_source_roots(db, workspace_id))
    for folder in folders:
        for other_root_path in other_root_paths:
            if _is_within(folder["path"], other_root_path) or _is_within(other_root_path, folder["path"]):
                raise LocalWorkspaceError(
                    f"Folder overlaps a root used by another workspace: {other_root_path}. "
                    "Remove the overlapping folder there before working locally."
                )

    root_records: list[RootRecord] = []
    for index, row in enumerate(roots):
        name = Path(row["path"].rstrip("/\\")).name or f"root-{row['id']}"
        safe_name = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in name)
        root_records.append(
            {
                "folder_id": row["id"],
                "source_path": row["path"],
                "local_path": str(local_base / f"{index + 1}-{safe_name}"),
            }
        )

    for root in root_records:
        if _physical_is_within(root["local_path"], root["source_path"]) or _physical_is_within(
            root["source_path"], root["local_path"]
        ):
            raise LocalWorkspaceError(
                "Managed local storage overlaps a workspace source folder; "
                "move Vireo's data directory to local storage first"
            )

    folder_records: list[FolderRecord] = []
    for folder in folders:
        matches = [root for root in root_records if _is_within(folder["path"], root["source_path"])]
        if not matches:
            raise LocalWorkspaceError(f"Workspace folder is not beneath a workspace root: {folder['path']}")
        root = max(matches, key=lambda item: len(_norm(item["source_path"])))
        local_path = os.path.join(root["local_path"], _relative(folder["path"], root["source_path"]))
        folder_records.append(
            {
                "folder_id": folder["id"],
                "source_path": folder["path"],
                "local_path": os.path.normpath(local_path),
                "status": folder["status"],
            }
        )
    return root_records, folder_records


def _delete_state_rows(db: Database, workspace_id: int) -> None:
    db.local_workspaces.delete_mappings(workspace_id)
    db.local_workspaces.delete_state(workspace_id)


def _copy_staged_entries(
    roots: Sequence[RootRecord],
    entries_per_root: Mapping[int, Sequence[WalkEntry]],
    manifest: JsonDict,
    *,
    progress: CopyProgress | None = None,
    cancel_check: CancelCheck | None = None,
) -> None:
    """Copy every collected source entry locally, recording each in ``manifest["files"]``."""
    total_files = manifest["total_files"]
    total_bytes = manifest["total_bytes"]
    copied = 0
    copied_bytes = 0
    for root_index, root in enumerate(roots):
        os.makedirs(root["local_path"], exist_ok=True)
        for rel, source, st in entries_per_root[root_index]:
            if cancel_check and cancel_check():
                raise LocalWorkspaceCancelled("Local workspace transfer cancelled")
            destination = os.path.join(root["local_path"], rel)
            record = _copy_entry(source, destination, st, root["source_path"], cancel_check)
            if record is None:
                continue
            record.update({"root": root_index, "path": rel})
            manifest["files"].append(record)
            copied += 1
            copied_bytes += record.get("size", 0)
            if progress:
                progress(copied, total_files, copied_bytes, total_bytes, rel)


def stage_workspace(
    db: Database,
    workspace_id: int,
    vireo_dir: str,
    *,
    progress: CopyProgress | None = None,
    cancel_check: CancelCheck | None = None,
    begin_commit: BeginCommit | None = None,
) -> JsonDict:
    """Copy a workspace locally and atomically rebase its catalog paths."""
    with _workspace_lock(workspace_id):
        base = workspace_dir(vireo_dir, workspace_id)
        with _STAGE_GUARD:
            if local_state(db, workspace_id):
                raise LocalWorkspaceError("This workspace is already staged locally")
            # A leftover tree without a state row is debris from a crash
            # after a completed restore; staging owns this directory.
            # _remove_workspace_dir refuses to follow a symlink here — a
            # stale or user-created symlink to another directory would
            # otherwise survive shutil.rmtree(ignore_errors=True) and make
            # later ``base / "files"`` writes land in that foreign tree.
            _remove_workspace_dir(vireo_dir, workspace_id)

            roots, folders = _root_records(db, workspace_id, base / "files")

            # Record the claim (state + folder mapping) before any copying so
            # concurrent stages and the delete-workspace guard see it, and a
            # crash during the copy resolves to a cleanable 'staging' row.
            db.begin_immediate()
            try:
                db.local_workspaces.create_staging(workspace_id, time.time())
                root_ids = {root["folder_id"]: index for index, root in enumerate(roots)}
                for folder in folders:
                    db.local_workspaces.add_mapping(workspace_id, folder, root_ids)
                db.commit()
            except BaseException:
                db.rollback()
                raise

        try:
            # The (slow) source enumeration happens outside the global stage
            # guard so a large workspace doesn't block other stages; a
            # failure here resolves through the 'staging' cleanup below.
            entries_per_root, total_files, total_bytes = _collect_source_entries(roots, base)
            manifest: JsonDict = {
                "version": MANIFEST_VERSION,
                "workspace_id": workspace_id,
                "created_at": time.time(),
                "total_files": total_files,
                "total_bytes": total_bytes,
                "roots": [
                    {"folder_id": r["folder_id"], "source_path": r["source_path"], "local_path": r["local_path"]}
                    for r in roots
                ],
                "files": [],
            }
            _copy_staged_entries(roots, entries_per_root, manifest, progress=progress, cancel_check=cancel_check)

            if cancel_check and cancel_check():
                raise LocalWorkspaceCancelled("Local workspace transfer cancelled")
            # From here on the catalog rebase may commit; the caller must stop
            # honoring cancellation or the job would report 'cancelled' for a
            # stage that actually activated.
            if begin_commit and not begin_commit():
                raise LocalWorkspaceCancelled("Local workspace transfer cancelled")

            _write_manifest(manifest_path(vireo_dir, workspace_id), manifest)
            db.begin_immediate()
            try:
                for folder in folders:
                    db.local_folders.rebase_folder_if_unchanged(folder)
                    if db.local_folders.last_change_count() != 1:
                        raise LocalWorkspaceError(f"Catalog folder changed while staging: {folder['source_path']}")
                db.local_workspaces.activate(workspace_id, time.time())
                db.commit()
            except BaseException:
                db.rollback()
                raise
            db.invalidate_new_images_cache_for_workspace(workspace_id)

            return {
                "ok": True,
                "files": total_files,
                "bytes": total_bytes,
                "local_path": str(base / "files"),
            }
        except BaseException:
            # The catalog only changes in the activation transaction; if the
            # state row still says 'staging', nothing was rebased and the
            # partial copy is safe to remove.
            current = local_state(db, workspace_id)
            if current and current.get("state") == "staging":
                _remove_workspace_dir(vireo_dir, workspace_id)
                _delete_state_rows(db, workspace_id)
                db.commit()
            raise


def _entry_type(st: os.stat_result) -> str:
    mode = st.st_mode
    if stat.S_ISLNK(mode):
        return "symlink"
    if stat.S_ISREG(mode):
        return "file"
    if stat.S_ISDIR(mode):
        return "dir"
    return "special"


def _same_metadata(full: str, st: os.stat_result, baseline: Mapping[str, object]) -> bool:
    """Size + mtime_ns comparison against the staged baseline.

    Staging preserves the source mtime on the local copy (copystat), so an
    untouched local file matches its baseline exactly; any real edit writes a
    new mtime. This is the rsync trade: an edit that deliberately restores
    both size and nanosecond mtime would be missed.
    """
    kind = _entry_type(st)
    if kind != baseline.get("type"):
        return False
    if kind == "symlink":
        return os.readlink(full) == baseline.get("target")
    return st.st_size == baseline.get("size") and st.st_mtime_ns == baseline.get("mtime_ns")


def _same_content(first: str, second: str, cancel_check: CancelCheck | None = None) -> bool:
    try:
        first_st = os.lstat(first)
    except FileNotFoundError:
        first_st = None
    try:
        second_st = os.lstat(second)
    except FileNotFoundError:
        second_st = None
    if first_st is None or second_st is None:
        return first_st is None and second_st is None
    first_kind, second_kind = _entry_type(first_st), _entry_type(second_st)
    if first_kind != second_kind:
        return False
    if first_kind == "symlink":
        return os.readlink(first) == os.readlink(second)
    if first_kind != "file" or first_st.st_size != second_st.st_size:
        return False
    return _sha256(first, cancel_check) == _sha256(second, cancel_check)


def _managed_root_state(local_path: str) -> str:
    """Classify a managed local root: 'ok', 'missing', 'symlink', or 'invalid'.

    ``os.path.isdir`` follows symlinks, so a managed root replaced with a
    symlink to another directory after staging would pass an isdir gate and
    let status/sync traverse the outside tree. Reject the symlink case
    explicitly instead of following it.
    """
    try:
        st = os.lstat(local_path)
    except (FileNotFoundError, NotADirectoryError):
        return "missing"
    if stat.S_ISLNK(st.st_mode):
        return "symlink"
    if stat.S_ISDIR(st.st_mode):
        return "ok"
    return "invalid"


def _manifest_maps(manifest: JsonDict) -> tuple[dict[ManifestKey, JsonDict], dict[ManifestKey, LocalEntry]]:
    """Return (baseline entries, current local entries with stats)."""
    baseline: dict[ManifestKey, JsonDict] = {(item["root"], item["path"]): item for item in manifest["files"]}
    local: dict[ManifestKey, LocalEntry] = {}
    for root_index, root in enumerate(manifest["roots"]):
        root_state = _managed_root_state(root["local_path"])
        if root_state == "symlink":
            raise LocalWorkspaceError(
                f"Managed local folder is now a symlink and cannot be trusted: {root['local_path']}. "
                "Discard restores the catalog without touching source files."
            )
        if root_state != "ok":
            continue
        for rel, full, st in _walk_entries(root["local_path"]):
            kind = _entry_type(st)
            if kind == "dir":
                continue
            if kind == "special":
                raise LocalWorkspaceError(f"Unsupported special file in the managed local workspace: {full}")
            if kind == "symlink" and not _symlink_stays_within(full, root["local_path"]):
                raise LocalWorkspaceError(
                    f"Symlink escapes or uses an absolute target in the managed local workspace: {full}"
                )
            local[(root_index, rel)] = (full, st)
    return baseline, local


def _local_changes(
    manifest: JsonDict,
) -> tuple[dict[ManifestKey, JsonDict], dict[ManifestKey, LocalEntry], list[ManifestKey], list[ManifestKey]]:
    """Return (baseline, local, changed keys, deleted keys) by metadata."""
    baseline, local = _manifest_maps(manifest)
    deleted = sorted(set(baseline) - set(local))
    changed: list[ManifestKey] = []
    for key, (full, st) in sorted(local.items()):
        original = baseline.get(key)
        if original is None or not _same_metadata(full, st, original):
            changed.append(key)
    return baseline, local, changed, deleted


def status(db: Database, workspace_id: int, vireo_dir: str) -> JsonDict:
    """Return lightweight local-workspace state and local change counts."""
    state_row = local_state(db, workspace_id)
    if not state_row:
        return {"state": "remote", "workspace_id": workspace_id}

    roots = _db_roots(db, workspace_id)
    result: JsonDict = {
        "state": state_row["state"],
        "workspace_id": workspace_id,
        "created_at": state_row.get("created_at"),
        "local_path": str(workspace_dir(vireo_dir, workspace_id) / "files"),
        "source_paths": [root["source_path"] for root in roots],
    }

    manifest = None
    manifest_error = None
    try:
        manifest = _load_manifest(vireo_dir, workspace_id)
    except LocalWorkspaceError as exc:
        manifest_error = str(exc)

    if manifest:
        result["total_files"] = manifest.get("total_files", 0)
        result["total_bytes"] = manifest.get("total_bytes", 0)

    if result["state"] == "staging":
        # Either a copy job is currently running (the caller reports the live
        # job alongside this payload) or the copy was interrupted and needs
        # cleanup. The catalog has not been touched either way.
        return result

    if result["state"] == "syncing":
        # A sync-back was interrupted after publishing at least one source
        # file. Finishing the sync preserves those edits; discard requires an
        # explicit acknowledgement that unpublished local changes are lost.
        result["state"] = "recovery"
        result["recovery_kind"] = "sync"
        result.update(_change_summary(manifest, manifest_error))
        return result

    # Symlinked managed roots are treated the same as missing here so the
    # Workspace page reaches the recovery UI (Discard restores the catalog
    # without walking the tampered local tree).
    missing_local_roots = [
        root["local_path"] for root in roots if _managed_root_state(root["local_path"]) != "ok"
    ]
    if missing_local_roots:
        result["state"] = "recovery"
        result["missing_local_paths"] = missing_local_roots
        return result

    result.update(_change_summary(manifest, manifest_error))
    result["source_available"] = all(os.path.isdir(root["source_path"]) for root in roots)
    return result


def _change_summary(manifest: JsonDict | None, manifest_error: str | None) -> JsonDict:
    """Compute change counts, degrading to an explanation instead of failing.

    The Workspace page must keep rendering (and keep Discard reachable) even
    when the local tree contains something sync would refuse — an escaping
    symlink, a special file, or a missing/corrupt manifest.
    """
    if manifest is None:
        return {
            "changes_error": manifest_error or "The staged file inventory is missing; sync is unavailable but Discard still restores the catalog.",
            "sync_available": False,
        }
    try:
        _baseline, _local, changed, deleted = _local_changes(manifest)
    except LocalWorkspaceError as exc:
        return {"changes_error": str(exc), "sync_available": False}
    created = sum(1 for key in changed if key not in _baseline)
    modified = len(changed) - created
    return {
        "changes": {"created": created, "modified": modified, "deleted": len(deleted)},
        "sync_available": True,
    }


def _version(st: os.stat_result) -> tuple[int, ...]:
    return (st.st_dev, st.st_ino, st.st_mode, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def _current_version(path: str) -> tuple[int, ...] | None:
    try:
        return _version(os.lstat(path))
    except (FileNotFoundError, NotADirectoryError):
        return None


def _source_versions(
    manifest: JsonDict, changed: Sequence[ManifestKey], deleted: Sequence[ManifestKey],
) -> dict[str, tuple[int, ...] | None]:
    paths = (os.path.join(manifest["roots"][index]["source_path"], rel)
             for index, rel in (*changed, *deleted))
    return {path: _current_version(path) for path in paths}


def _check_version(path: str, expected: tuple[int, ...] | None) -> None:
    current = _current_version(path)
    if current != expected:
        # Removing confirmed children changes their directory's timestamps.
        if current and expected and stat.S_ISDIR(current[2]) and current[:3] == expected[:3]:
            return
        raise LocalWorkspaceConflict([path])


def _check_local_inventory(manifest: JsonDict, local: Mapping[ManifestKey, LocalEntry]) -> None:
    """Keep the session recoverable when new edits arrive during sync."""
    _, current = _manifest_maps(manifest)
    conflicts = [entry[0] for key, entry in current.items()
                 if key not in local or _version(entry[1]) != _version(local[key][1])]
    conflicts.extend(local[key][0] for key in local.keys() - current.keys())
    if conflicts:
        raise LocalWorkspaceConflict(conflicts)


def _retire_local_files(
    manifest: JsonDict, local: Mapping[ManifestKey, LocalEntry], session: Path,
) -> None:
    """After catalog restore, never recursively remove an active photo tree."""
    _check_local_inventory(manifest, local)
    for path, st in local.values():
        _check_version(path, _version(st))
        os.unlink(path)
    for root in manifest["roots"]:
        path = root["local_path"]
        for directory, _, _ in os.walk(path, topdown=False):
            try:
                os.rmdir(directory)
            except OSError as exc:
                raise LocalWorkspaceError(f"Could not remove local data at {directory}: {exc}") from exc
        if os.path.lexists(path):
            raise LocalWorkspaceError(f"Local files were left at {path}")

    # Discard and staging may erase a whole managed directory. Sync may
    # remove only the session's own metadata and empty directories.
    for name in ("manifest.json", "sync-recovery.json"):
        (session / name).unlink(missing_ok=True)
    for directory, _, _ in os.walk(session, topdown=False):
        try:
            os.rmdir(directory)
        except OSError as exc:
            raise LocalWorkspaceError(f"Local data was left at {directory}: {exc}") from exc


def _atomic_publish(local_path: str, remote_path: str, expected: tuple[int, ...] | None) -> None:
    os.makedirs(os.path.dirname(remote_path), exist_ok=True)
    fd, temp = tempfile.mkstemp(
        prefix=f".{os.path.basename(remote_path)}.vireo-syncing-",
        dir=os.path.dirname(remote_path),
    )
    os.close(fd)
    if os.path.islink(local_path):
        try:
            os.unlink(temp)
            os.symlink(os.readlink(local_path), temp)
            _check_version(remote_path, expected)
            replace_file(temp, remote_path)
            return
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temp)
            raise
    try:
        shutil.copy2(local_path, temp, follow_symlinks=False)
        # Open for write so os.fsync works on Windows (its _commit backend
        # rejects read-only handles with EBADF).
        with open(temp, "rb+") as handle:
            os.fsync(handle.fileno())
        if not _same_content(local_path, temp):
            raise LocalWorkspaceError(f"Copy verification failed for {remote_path}. Local file kept.")
        _check_version(remote_path, expected)
        replace_file(temp, remote_path)
    except BaseException:
        with suppress(FileNotFoundError):
            os.unlink(temp)
        raise


def _prepare_publish_target(remote_path: str) -> None:
    """Clear an empty directory tree occupying a publish target.

    A local edit can replace a tracked directory with a file of the same
    name; its baseline files appear in the deleted set (removed before
    publishes run), leaving empty directories behind. Anything non-empty
    means the source gained files we never confirmed against — refuse.
    """
    if not os.path.isdir(remote_path) or os.path.islink(remote_path):
        return
    for dirpath, _dirnames, filenames in os.walk(remote_path, topdown=False):
        if filenames:
            raise LocalWorkspaceConflict([os.path.join(dirpath, filenames[0])])
        os.rmdir(dirpath)


def _ancestor_conflicts(
    mutation_keys: Iterable[ManifestKey], manifest: JsonDict, deleted_set: AbstractSet[ManifestKey]
) -> list[str]:
    """Source paths where a non-directory blocks a mutation.

    Both publishing ``a/b/c`` and deleting ``a/b/c`` need every ancestor of
    ``c`` to be a real directory on the source; a file or a symlink sitting
    at ``a/b`` would make the publish fail mid-sync, or (for a symlink to a
    directory) silently redirect the write or unlink outside the workspace.
    Ancestors that the deletion pass is about to remove (a local
    file→directory replacement) are not conflicts.
    """
    conflicts: list[str] = []
    checked: set[str] = set()
    for root_index, rel in mutation_keys:
        source_root = manifest["roots"][root_index]["source_path"]
        parent = os.path.dirname(os.path.join(source_root, rel))
        while _is_within(parent, source_root) and _norm(parent) != _norm(source_root):
            if parent in checked:
                break
            checked.add(parent)
            try:
                parent_st = os.lstat(parent)
            except FileNotFoundError:
                parent = os.path.dirname(parent)
                continue
            except OSError as exc:
                raise LocalWorkspaceError(f"Could not stat source ancestor {parent}: {exc}") from exc
            if not stat.S_ISDIR(parent_st.st_mode) and (
                root_index,
                _relative(parent, source_root),
            ) not in deleted_set:
                conflicts.append(parent)
            parent = os.path.dirname(parent)
    return conflicts


def _restore_catalog(db: Database, workspace_id: int) -> None:
    """Atomically restore catalog paths from the recorded mapping.

    Runs as one transaction: merge any rows that re-tracked a source path
    while the workspace was staged (self-healing instead of refusing), rename
    the mapped rows back through unique temp paths (swaps/nesting can never
    trip the folders.path UNIQUE constraint midway), rebase any stray rows
    created under the managed local tree during the session, then drop the
    local-workspace state in the same commit.
    """
    mappings = _db_mappings(db, workspace_id)
    mapped_ids = {m["folder_id"] for m in mappings}
    local_roots = [m for m in mappings if m["is_root"]]

    db.begin_immediate()
    try:
        # Self-heal: another row occupying a restore target (e.g. an import
        # or scan re-created the source path while staged) is merged into
        # the staged row instead of wedging both sync and discard.
        for mapping in mappings:
            conflict = db.local_folders.path_conflict(mapping["source_path"], mapping["folder_id"])
            if conflict and conflict["id"] not in mapped_ids:
                # The merge never commits, so the whole restore stays in the
                # BEGIN IMMEDIATE opened above; a failure below still rolls back
                # every merge/rebase together instead of leaving a
                # partially-restored catalog with local-workspace state.
                folder_merges.merge_into_existing(
                    db, conflict["id"], mapping["folder_id"], mapping["source_path"]
                )

        for mapping in mappings:
            db.local_folders.set_catalog_path(f"__vireo_local_restore__/{workspace_id}/{mapping['folder_id']}", mapping["folder_id"])
        for mapping in mappings:
            db.local_folders.restore_catalog_folder(mapping)

        # Stray rows created under the managed local tree mid-session (e.g. a
        # scan of the local copy materialized a subfolder) rebase to the
        # matching source location; a row already there absorbs them.
        relinked = list(mapped_ids)
        rows = db.local_folders.catalog_rows()
        for row in rows:
            if row["id"] in mapped_ids:
                continue
            matches = [root for root in local_roots if _is_within(row["path"], root["local_path"])]
            if not matches:
                continue
            root = max(matches, key=lambda item: len(_norm(item["local_path"])))
            target = os.path.normpath(
                os.path.join(root["source_path"], _relative(row["path"], root["local_path"]))
            )
            existing = db.local_folders.path_conflict(target, row["id"])
            if existing:
                folder_merges.merge_into_existing(db, row["id"], existing["id"], target)
            else:
                db.local_folders.set_catalog_path(target, row["id"])
                relinked.append(row["id"])

        db.folders.relink_parents_by_path(relinked)
        _delete_state_rows(db, workspace_id)
        db.commit()
    except BaseException:
        db.rollback()
        raise
    db.invalidate_new_images_cache_for_workspace(workspace_id)


def _verify_sync_roots(manifest: JsonDict) -> None:
    """Refuse to sync unless every source and managed local root is intact."""
    for root in manifest["roots"]:
        try:
            source_st = os.lstat(root["source_path"])
        except OSError:
            raise LocalWorkspaceError(f"Source storage is unavailable: {root['source_path']}") from None
        # os.path.isdir follows symlinks; a root replaced with a symlink
        # to another directory after staging would let sync publish and
        # delete through the link into a tree outside the recorded
        # workspace. Reject any non-directory or symlinked root here.
        if stat.S_ISLNK(source_st.st_mode):
            raise LocalWorkspaceError(
                f"Source storage changed shape after staging (now a symlink): {root['source_path']}"
            )
        if not stat.S_ISDIR(source_st.st_mode):
            raise LocalWorkspaceError(f"Source storage is unavailable: {root['source_path']}")
        local_state_kind = _managed_root_state(root["local_path"])
        if local_state_kind == "symlink":
            raise LocalWorkspaceError(
                f"Managed local folder is now a symlink and cannot be trusted: {root['local_path']}. "
                "Discard restores the catalog without touching source files."
            )
        if local_state_kind != "ok":
            raise LocalWorkspaceError(
                f"Managed local folder is unavailable: {root['local_path']}. "
                "Restore it or discard the local workspace; source files were not changed."
            )


def _add_recovery_republish(
    changed: list[ManifestKey],
    local: Mapping[ManifestKey, LocalEntry],
    resuming: bool,
    recovery_confirmed: AbstractSet[ManifestKey] | None,
) -> set[ManifestKey]:
    """Queue confirmed deletions restored locally for republishing.

    Appends the restored keys to ``changed`` in place and returns them.
    """
    # When resuming a partially-completed sync, the first attempt may have
    # already unlinked confirmed-deletion source files. Any such key that
    # the user has since restored in the managed local copy must be
    # republished: falling through as "unchanged" (metadata matching
    # baseline) would leave the source deleted and the local restore
    # silently discarded, while a modified-metadata restore would raise
    # a source-missing conflict that recovery cannot get out of. Both
    # cases finish the previously-confirmed operation by writing the
    # current local file back to source.
    recovery_republish: set[ManifestKey] = set()
    if resuming and recovery_confirmed:
        changed_set = set(changed)
        for key in recovery_confirmed:
            if key in local:
                recovery_republish.add(key)
                if key not in changed_set:
                    changed.append(key)
                    changed_set.add(key)
    return recovery_republish


def _check_deletion_confirmation(
    deleted: Sequence[ManifestKey],
    *,
    allow_deletions: bool,
    confirmed_deletions: int | None,
    resuming: bool,
    recovery_confirmed: AbstractSet[ManifestKey] | None,
) -> bool:
    """Refuse source deletions the user has not confirmed.

    Returns whether a resumed sync carries a fresh count-bound confirmation.
    """
    if deleted and not allow_deletions:
        raise LocalWorkspaceError(f"Local work deleted {len(deleted)} file(s); confirm deletions before syncing")
    # Fresh count-bound check applies to both initial and resumed syncs:
    # if the caller sent a count and it no longer matches the current
    # deletion set, force the UI to re-prompt against the current facts.
    if confirmed_deletions is not None and len(deleted) > confirmed_deletions:
        raise LocalWorkspaceError(
            f"Local deletions changed since you confirmed: {len(deleted)} file(s) would now be "
            "deleted from the source. Review and confirm again."
        )
    # Resume path: any deletion that appeared after the first attempt was
    # interrupted was NOT part of the user's original count-bound
    # confirmation. A caller providing a fresh ``confirmed_deletions`` that
    # matches the current deletion count counts as re-confirming the
    # current set; sync_back rewrites the recovery marker so a second
    # interruption resumes against those same deletions. Without a fresh
    # count the marker gate refuses instead of silently authorizing extra
    # source deletions when "Finish Sync-back" is clicked.
    fresh_confirmation = (
        resuming and confirmed_deletions is not None and confirmed_deletions == len(deleted)
    )
    if resuming and recovery_confirmed is not None and not fresh_confirmation:
        new_deletions = [key for key in deleted if key not in recovery_confirmed]
        if new_deletions:
            raise LocalWorkspaceError(
                f"Local deletions changed since sync was interrupted: "
                f"{len(new_deletions)} file(s) would now be deleted from the source "
                "that were not part of your original confirmation. Review and confirm again."
            )
    return fresh_confirmation


def _sync_conflicts(
    manifest: JsonDict,
    baseline: Mapping[ManifestKey, JsonDict],
    local: Mapping[ManifestKey, LocalEntry],
    changed: Sequence[ManifestKey],
    deleted: Sequence[ManifestKey],
    recovery_republish: AbstractSet[ManifestKey],
    cancel_check: CancelCheck | None = None,
) -> list[str]:
    """Source paths a sync would clobber: outside edits and blocked targets."""
    # Conflict scan. Only paths sync would write or delete can clobber
    # anything, so only those are verified — by full content hash, since
    # a source edit can preserve size and mtime. Unchanged local files
    # are never published, so a source-side edit to them simply survives.
    conflicts: list[str] = []
    at_risk = [key for key in changed if key in baseline] + list(deleted)
    for key in at_risk:
        root_index, rel = key
        original = baseline[key]
        remote_path = os.path.join(manifest["roots"][root_index]["source_path"], rel)
        remote_matches, remote_sha = _source_state(remote_path, original, cancel_check)
        if remote_matches:
            continue
        entry = local.get(key)
        local_path = entry[0] if entry else None
        # A prior interrupted sync may already have published this exact
        # result. Treat it as resumable, not as an outside conflict.
        if local_path is None and not os.path.lexists(remote_path):
            continue
        # A prior interrupted sync may already have unlinked a
        # confirmed-deletion source file that the user then restored in
        # the managed local copy. Republishing the restored local file
        # completes the previously-confirmed operation instead of leaving
        # the source deleted; the missing remote is not an outside
        # conflict here.
        if key in recovery_republish and not os.path.lexists(remote_path):
            continue
        if local_path and _matches_remote(local_path, remote_path, remote_sha, cancel_check):
            continue
        conflicts.append(remote_path)

    deleted_set = set(deleted)
    for key in changed:
        if key in baseline:
            continue
        root_index, rel = key
        remote_path = os.path.join(manifest["roots"][root_index]["source_path"], rel)
        if not os.path.lexists(remote_path):
            continue
        if os.path.isdir(remote_path) and not os.path.islink(remote_path):
            # A local edit replaced this directory with a file. That is
            # only safe if the deletions about to run empty the source
            # directory completely; anything else there is outside work.
            conflicts.extend(
                full
                for entry_rel, full, st in _walk_entries(remote_path)
                if not stat.S_ISDIR(st.st_mode)
                and (root_index, os.path.join(rel, entry_rel)) not in deleted_set
            )
        elif not _same_content(local[key][0], remote_path, cancel_check):
            conflicts.append(remote_path)

    conflicts.extend(
        _ancestor_conflicts(list(changed) + list(deleted), manifest, deleted_set)
    )
    return conflicts


def _permanent_deletions(
    deleted: Sequence[ManifestKey],
    source_deletion: SourceDeletion,
    trash_refused: AbstractSet[ManifestKey],
) -> set[ManifestKey]:
    """The deletions this sync may unlink instead of sending to the Trash.

    Only files an earlier attempt recorded as refused by the Trash qualify,
    and no more of them than the user confirmed: the question listed that
    many files.
    """
    limit = source_deletion.permanent_limit
    if limit is None:
        return set()
    permanent = {key for key in deleted if key in trash_refused}
    if len(permanent) > limit:
        raise LocalWorkspaceError(
            f"{len(permanent)} source file(s) would now be deleted permanently, more than the "
            f"{limit} you confirmed. Review and confirm again."
        )
    return permanent


def _delete_from_source(
    manifest: JsonDict,
    deleted: Sequence[ManifestKey],
    source_deletion: SourceDeletion,
    permanent: AbstractSet[ManifestKey],
    report: StepProgress | None = None,
    *, versions: Mapping[str, tuple[int, ...] | None],
) -> SourceRemoval:
    """Move to the Trash each source file the local copy no longer has.

    ``report(done, total, rel)`` counts within the deletions. Files in
    ``permanent`` are unlinked. So is a symlink: it has no content of its
    own, and Finder would trash the file it points at. A path already gone
    needs nothing; a resumed sync meets those. Raises
    ``LocalWorkspaceTrashRefused`` when the Trash keeps any file.
    """
    total = len(deleted)
    done = links = unlinked = 0
    to_trash: dict[str, ManifestKey] = {}
    for key in deleted:
        root_index, rel = key
        remote_path = os.path.join(manifest["roots"][root_index]["source_path"], rel)
        try:
            _check_version(remote_path, versions[remote_path])
            is_link = stat.S_ISLNK(os.lstat(remote_path).st_mode)
        except FileNotFoundError:
            pass
        else:
            if not is_link and key not in permanent:
                to_trash[remote_path] = key
                continue
            with suppress(FileNotFoundError):
                os.unlink(remote_path)
            links += is_link
            unlinked += not is_link
        done += 1
        if report:
            report(done, total, rel)
    if not to_trash:
        return SourceRemoval(deleted_permanently=unlinked, links_removed=links)

    def trash_progress(current: int, _total: int, name: str) -> None:
        if report:
            report(done + current, total, name)

    for path in to_trash:
        _check_version(path, versions[path])
    moved, _successful, failures = source_deletion.trash.trash_paths(
        list(to_trash), progress_callback=trash_progress
    )
    if failures:
        raise LocalWorkspaceTrashRefused(
            failures, [to_trash[item["path"]] for item in failures if item["path"] in to_trash]
        )
    return SourceRemoval(trashed=moved, deleted_permanently=unlinked, links_removed=links)


def _publish_sync_changes(
    manifest: JsonDict,
    local: Mapping[ManifestKey, LocalEntry],
    changed: Sequence[ManifestKey],
    deleted: Sequence[ManifestKey],
    progress: StepProgress | None = None,
    *,
    source_deletion: SourceDeletion,
    permanent: AbstractSet[ManifestKey] = frozenset(),
    versions: Mapping[str, tuple[int, ...] | None],
) -> SourceRemoval:
    """Apply local deletions, then publish created and modified files to source."""
    total = len(changed) + len(deleted)

    def report_deletion(current: int, _total: int, rel: str) -> None:
        if progress:
            progress(current, total, rel)

    # Deletions first: a local rename of a directory to a file (or vice
    # versa) needs the old source entries gone before publishes create
    # their replacements. A file the Trash keeps stops the sync here, before
    # anything is published.
    _check_local_inventory(manifest, local)
    for path, expected in versions.items():
        _check_version(path, expected)
    removal = _delete_from_source(manifest, deleted, source_deletion, permanent, report_deletion, versions=versions)
    published = {}
    done = len(deleted)
    for key in changed:
        root_index, rel = key
        remote_path = os.path.join(manifest["roots"][root_index]["source_path"], rel)
        expected = versions[remote_path]
        _check_version(remote_path, expected)
        if expected and stat.S_ISDIR(expected[2]):
            _prepare_publish_target(remote_path)
            expected = None
        _atomic_publish(local[key][0], remote_path, expected)
        published[remote_path] = _current_version(remote_path)
        if not _same_content(local[key][0], remote_path):
            raise LocalWorkspaceError(f"Could not verify {remote_path}. Local file kept.")
        done += 1
        if progress:
            progress(done, total, rel)
    _check_local_inventory(manifest, local)
    for path, expected in published.items():
        _check_version(path, expected)
    return removal


def _sync_result(
    changed: Sequence[ManifestKey], deleted: Sequence[ManifestKey], removal: SourceRemoval
) -> JsonDict:
    """The counts a finished sync reports.

    ``deleted`` is every source file the sync removed, including those an
    interrupted attempt already had; the three counts after it say where
    this run's went.
    """
    return {
        "ok": True,
        "created_or_modified": len(changed),
        "deleted": len(deleted),
        "trashed": removal.trashed,
        "deleted_permanently": removal.deleted_permanently,
        "links_removed": removal.links_removed,
    }


def sync_summary(result: Mapping[str, int]) -> str:
    """One line for a finished sync: what it published and where its deletions went.

    A resumed sync finds some deletions already made by the attempt before
    it; those are counted as already removed, not as this run's work.
    """
    trashed = result["trashed"]
    permanently = result["deleted_permanently"]
    links = result["links_removed"]
    earlier = result["deleted"] - trashed - permanently - links
    parts = [f"{result['created_or_modified']} published"]
    for count, text in (
        (trashed, "moved to Trash"),
        (permanently, "deleted permanently"),
        (links, "symlink removed" if links == 1 else "symlinks removed"),
        (earlier, "already removed"),
    ):
        if count > 0:
            parts.append(f"{count} {text}")
    if len(parts) == 1:
        parts.append("0 deleted")
    return ", ".join(parts)


def trash_refused_summary(total: int) -> str:
    """The step summary of a sync the Trash stopped."""
    return (
        f"{total} source file{'' if total == 1 else 's'} could not be moved to the Trash "
        f"and {'was' if total == 1 else 'were'} kept; local changes were not synced"
    )


# How many kept files a job result names; ``trash_failed_total`` has them all.
TRASH_FAILED_LISTED = 20


def trash_refused_result(refused: LocalWorkspaceTrashRefused) -> JsonDict:
    """The job result of a sync the Trash stopped: failed, naming the kept files."""
    listed = refused.failures[:TRASH_FAILED_LISTED]
    total = len(refused.failures)
    return {
        "ok": False,
        "trash_failed": listed,
        "trash_failed_total": total,
        "errors": [f"{item['path']}: {item['error']}" for item in listed],
        "errors_total": total,
    }


def permanent_deletion_limit(delete_permanently: object, count: object) -> int | None:
    """Read a request's answer to "delete permanently instead?".

    ``None`` unless ``delete_permanently`` is JSON ``true``; then ``count``,
    the number of files the question listed, must be a whole number.
    """
    if delete_permanently is not True:
        return None
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise LocalWorkspaceError(
            "Deleting permanently needs the number of files you confirmed"
        )
    return count


def _publish_or_record_refusal(
    recovery_path: Path,
    confirmed: Sequence[ManifestKey],
    manifest: JsonDict,
    local: Mapping[ManifestKey, LocalEntry],
    changed: Sequence[ManifestKey],
    deleted: Sequence[ManifestKey],
    progress: StepProgress | None,
    *,
    source_deletion: SourceDeletion,
    permanent: AbstractSet[ManifestKey],
    versions: Mapping[str, tuple[int, ...] | None],
) -> SourceRemoval:
    """Publish a sync's changes, recording the files the Trash refused.

    The record in the recovery marker is what lets a later attempt delete
    exactly those files permanently, and only if the user then says so.
    ``confirmed`` is the marker's confirmed-deletion set, written back as is.
    """
    try:
        return _publish_sync_changes(
            manifest, local, changed, deleted, progress,
            source_deletion=source_deletion, permanent=permanent, versions=versions,
        )
    except LocalWorkspaceTrashRefused as refused:
        _write_manifest(recovery_path, _sync_recovery_payload(confirmed, set(refused.keys)))
        raise


def sync_back(
    db: Database,
    workspace_id: int,
    vireo_dir: str,
    *,
    allow_deletions: bool = False,
    confirmed_deletions: int | None = None,
    progress: StepProgress | None = None,
    cancel_check: CancelCheck | None = None,
    begin_commit: BeginCommit | None = None,
    source_deletion: SourceDeletion | None = None,
) -> JsonDict:
    """Publish local changes, restore source paths, and remove the local copy.

    Source files the local copy no longer has go to the Trash
    (``source_deletion``; the real Trash when not given). If the Trash keeps
    any, the sync raises ``LocalWorkspaceTrashRefused`` before publishing and
    stays resumable.
    """
    source_deletion = source_deletion or SourceDeletion(TrashService())
    recovery_path = _sync_recovery_path(vireo_dir, workspace_id)
    with _workspace_lock(workspace_id):
        state_row = local_state(db, workspace_id)
        if not state_row or state_row["state"] not in {"active", "syncing"}:
            raise LocalWorkspaceError("This workspace is not working locally")
        resuming = state_row["state"] == "syncing"
        # A resumed sync inherits the deletion confirmation from the original
        # attempt, but only for the exact deletions the user confirmed then
        # — any new deletion that appeared after the interruption still needs
        # a fresh count-bound confirmation, which is validated below against
        # the persisted recovery marker OR a fresh ``confirmed_deletions``
        # count the caller sends alongside ``confirm_deletions: true``.
        recovery_confirmed: set[ManifestKey] | None = None
        trash_refused: set[ManifestKey] = set()
        if resuming:
            allow_deletions = True
            recovery_confirmed = _load_sync_recovery(vireo_dir, workspace_id)
            trash_refused = _load_trash_refused(recovery_path)

        manifest = _load_manifest(vireo_dir, workspace_id)
        if manifest is None:
            raise LocalWorkspaceError(
                "The staged file inventory is missing, so local changes cannot be verified. "
                "Discard restores the catalog without touching source files."
            )

        _verify_sync_roots(manifest)

        baseline, local, changed, deleted = _local_changes(manifest)
        recovery_republish = _add_recovery_republish(changed, local, resuming, recovery_confirmed)
        fresh_confirmation = _check_deletion_confirmation(
            deleted,
            allow_deletions=allow_deletions,
            confirmed_deletions=confirmed_deletions,
            resuming=resuming,
            recovery_confirmed=recovery_confirmed,
        )
        permanent = _permanent_deletions(deleted, source_deletion, trash_refused)

        versions = _source_versions(manifest, changed, deleted)
        conflicts = _sync_conflicts(
            manifest, baseline, local, changed, deleted, recovery_republish, cancel_check
        )
        if conflicts:
            raise LocalWorkspaceConflict(sorted(set(conflicts)))

        if cancel_check and cancel_check():
            raise LocalWorkspaceCancelled("Local workspace sync cancelled")
        if begin_commit and not begin_commit():
            raise LocalWorkspaceCancelled("Local workspace sync cancelled")

        # Persist the recovery boundary before the first source mutation, so
        # an interruption is recognized as a partially-published sync. The
        # recovery marker records the confirmed deletion set so a resumed
        # sync cannot silently authorize additional deletions that appeared
        # after the first attempt was interrupted. On a fresh count-bound
        # confirmation during resume, rewrite the marker so a second
        # interruption resumes against the newly-confirmed set instead of the
        # original (now smaller) one.
        confirmed = _confirmed_after_resume(deleted, recovery_confirmed)
        if not resuming:
            _write_sync_recovery(vireo_dir, workspace_id, confirmed)
            db.local_workspaces.mark_syncing(workspace_id)
            db.commit()
        elif fresh_confirmation:
            _write_sync_recovery(vireo_dir, workspace_id, confirmed, trash_refused & set(deleted))

        removal = _publish_or_record_refusal(
            recovery_path, confirmed, manifest, local, changed, deleted, progress,
            source_deletion=source_deletion, permanent=permanent, versions=versions,
        )

        _restore_catalog(db, workspace_id)
        _retire_local_files(manifest, local, workspace_dir(vireo_dir, workspace_id))
        return {**_sync_result(changed, deleted, removal), "files_examined": len(local)}


def _source_state(
    remote_path: str, baseline: Mapping[str, object], cancel_check: CancelCheck | None = None
) -> tuple[bool, str | None]:
    """Compare a source entry against the staged baseline by content.

    Returns (matches, remote sha256 or None). The hash is computed at most
    once and handed back so callers never re-read the remote file.
    """
    try:
        st = os.lstat(remote_path)
    except FileNotFoundError:
        return False, None
    kind = _entry_type(st)
    if kind != baseline.get("type"):
        return False, None
    if kind == "symlink":
        return os.readlink(remote_path) == baseline.get("target"), None
    if st.st_size != baseline.get("size"):
        return False, None
    remote_sha = _sha256(remote_path, cancel_check)
    return remote_sha == baseline.get("sha256"), remote_sha


def _matches_remote(
    local_path: str, remote_path: str, remote_sha: str | None, cancel_check: CancelCheck | None = None
) -> bool:
    """Check whether the local entry equals the source entry, reusing the
    remote hash computed by the conflict scan when available."""
    if remote_sha is None:
        return _same_content(local_path, remote_path, cancel_check)
    try:
        st = os.lstat(local_path)
    except FileNotFoundError:
        return False
    if _entry_type(st) != "file":
        return False
    return _sha256(local_path, cancel_check) == remote_sha


def discard_local(
    db: Database, workspace_id: int, vireo_dir: str, *, acknowledge_published: bool = False
) -> JsonDict:
    """Restore catalog paths and remove local changes without touching source files."""
    with _workspace_lock(workspace_id):
        state_row = local_state(db, workspace_id)
        if not state_row:
            raise LocalWorkspaceError("This workspace is not working locally")
        state = state_row["state"]
        if state == "staging":
            _remove_workspace_dir(vireo_dir, workspace_id)
            _delete_state_rows(db, workspace_id)
            db.commit()
            return {"ok": True, "discarded": True}
        if state == "syncing" and not acknowledge_published:
            raise LocalWorkspaceError(
                "A sync-back was interrupted after some files were already published to the source. "
                "Finish the sync-back to preserve those edits, or discard again acknowledging that "
                "unpublished local changes will be lost."
            )
        if state not in {"active", "syncing"}:
            raise LocalWorkspaceError("Local workspace is not in a recoverable state")

        _restore_catalog(db, workspace_id)
        _remove_workspace_dir(vireo_dir, workspace_id)
        return {"ok": True, "discarded": True}
