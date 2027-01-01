"""Manage linked library folders and their descendants.

Changes to library folders affect the count of new images. Defer cache
invalidation with ``db.after_commit`` until the outer transaction commits.
Otherwise a concurrent poll can read the old folder links and publish
stale results for the new cache generation.

The SQL is ``WorkspaceFolderRepository``'s (``db.workspace_folders``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import volume_reachability

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Callable, Iterable

    from db import Database
    from repositories.folders import FolderCheckProgress


def _link_folder_subtree(
        db: Database, workspace_id: int, folder_id: int, *, is_root: bool,
        restore_removed: bool) -> None:
    """Link a folder + descendants to the library (no commit).

    Without ``restore_removed``, descendants the library explicitly
    removed stay removed; the folder itself is always linked.
    """
    repo = db.workspace_folders
    folder_ids = db.folders.subtree_ids_by_path(folder_id)
    if not restore_removed:
        removed = repo.removed_ids(workspace_id)
        # The directly imported/scanned folder is intentional. Known
        # descendants need their own scan or explicit add to restore
        # them; registering a parent must not resurrect missing rows.
        folder_ids = [fid for fid in folder_ids if fid == folder_id or fid not in removed]
    repo.add_subtree(
        workspace_id, folder_id, folder_ids,
        is_root=is_root, restore_removed=restore_removed)


def add_workspace_folder(
        db: Database, workspace_id: int, folder_id: int, *, is_root: bool = True,
        restore_removed: bool = True) -> None:
    """Link a folder and descendants, restoring explicit removals by default.

    One unit of work; inside a caller's unit it is a savepoint, so a later
    failure there rolls the link back with the rest (the staged-tree merge,
    the move's destination link). Scanner registration and internal merges
    pass ``restore_removed=False``: only the directly visited folder
    restores membership, not removed descendants.
    """
    with db.transaction():
        _link_folder_subtree(
            db, workspace_id, folder_id, is_root=is_root, restore_removed=restore_removed)
        # The folder's untracked files now count toward the library's
        # new-images backlog. Drop any stale cached payload so the next read
        # recomputes against the updated folder set. Deferred to the
        # outermost commit so a nested savepoint release never bumps the
        # cache generation while a concurrent poller can still read the
        # pre-commit folder links.
        db.after_commit(lambda: db.invalidate_new_images_cache_for_workspace(workspace_id))


def add_workspace_folder_exact(
        db: Database, workspace_id: int, folder_id: int, *, is_root: bool = False) -> None:
    """Link exactly one folder to the library, without its descendants.

    Scanner-owned restricted scopes use this when the caller has already
    selected the exact folders being touched. The regular
    :func:`add_workspace_folder` deliberately materializes a whole known
    subtree for user-selected roots; using it here could attach unrelated
    catalog folders that happen to sit below the same filesystem parent.
    """
    with db.transaction():
        db.workspace_folders.add_exact(
            workspace_id, folder_id, is_root=is_root)
        db.after_commit(lambda: db.invalidate_new_images_cache_for_workspace(workspace_id))


def remember_workspace_folder_removals(
        db: Database, workspace_id: int, folder_ids: Iterable[int], *,
        recursive: bool = False) -> None:
    """Record removals in the caller's unlink/delete transaction."""
    repo = db.workspace_folders
    folder_ids = list(folder_ids)
    roots = repo.removal_root_ids(folder_ids) if recursive else set()
    repo.remember_removals(workspace_id, folder_ids, roots, recursive=recursive)


def remove_workspace_folder(db: Database, workspace_id: int, folder_id: int) -> None:
    """Unlink a single folder from the library."""
    # The removal record and the unlink land together.
    with db.transaction():
        remember_workspace_folder_removals(db, workspace_id, [folder_id])
        db.workspace_folders.remove(workspace_id, folder_id)
        # The folder no longer contributes to the library's new-images
        # backlog. Drop the cached payload so the banner reflects the change.
        db.after_commit(lambda: db.invalidate_new_images_cache_for_workspace(workspace_id))


def remove_workspace_folder_tree(db: Database, workspace_id: int, folder_id: int) -> None:
    """Unlink a folder and its path descendants from the library."""
    folder_ids = db.folders.subtree_ids_by_path(folder_id)
    # The removal records and the unlinks land together.
    with db.transaction():
        remember_workspace_folder_removals(db, workspace_id, folder_ids, recursive=True)
        db.workspace_folders.remove_tree(workspace_id, folder_ids)
        # The folder no longer contributes to the library's new-images
        # backlog. Drop the cached payload so the banner reflects the change.
        db.after_commit(lambda: db.invalidate_new_images_cache_for_workspace(workspace_id))


def materialize_workspace_descendants(db: Database, workspace_id: int) -> None:
    """Ensure linked folders include all known path descendants.

    Also picks up descendants whose ``folders.path`` was rebased under
    ``local-folders/`` by staging: a pure ``folders.path`` walk from the
    ancestor root no longer reaches them, but their
    ``local_folder_mappings.source_path`` still records the original
    location and lets us bridge the gap.
    """
    repo = db.workspace_folders
    candidate_ids = repo.unlinked_descendant_ids(workspace_id)
    if candidate_ids:
        candidate_ids -= repo.removed_ids(workspace_id)
    if not candidate_ids:
        return
    with db.transaction():
        repo.link_descendants(workspace_id, candidate_ids)
        db.after_commit(lambda: db.invalidate_new_images_cache_for_workspace(workspace_id))


def get_workspace_folders(db: Database, workspace_id: int) -> list[sqlite3.Row]:
    """Return all explicit folder links for the library.

    Parent folders are recursive roots: if a linked folder has known
    descendants in ``folders``, keep those descendants linked internally so
    existing library-scoped photo queries continue to work.
    """
    materialize_workspace_descendants(db, workspace_id)
    return db.workspace_folders.list_folders(workspace_id)


def get_workspace_root_folder_ids(db: Database, workspace_id: int | None = None) -> list[int]:
    """Return just the ids of the library's user-facing roots.

    ``get_workspace_folder_roots`` computes a per-root subtree photo
    count with a correlated prefix scan over ``photos`` — sub-second on
    a small catalog, ~0.75s on an 88k-photo library. Pollers that only
    need to know *which* roots exist (the Work Locally blocker poll runs
    every 15s on Browse) must not pay for counts they discard.

    Default to the catalog key, as in ``get_workspace_folder_roots``.
    """
    if workspace_id is None:
        workspace_id = db.catalog_key
    # Preserve the recovery side effect of get_workspace_folder_roots:
    # a descendant can be discovered after its recursive ancestor was
    # linked, and blocker polling must make that relationship visible to
    # workspace_local_root_ids even though this fast path skips photo
    # counts. This only writes when an unmaterialized descendant exists.
    materialize_workspace_descendants(db, workspace_id)
    return db.workspace_folders.root_ids(workspace_id)


def get_workspace_folder_roots(db: Database, workspace_id: int) -> list[sqlite3.Row]:
    """Return user-facing library roots, hiding covered descendants.

    ``workspace_photo_count`` includes all linked descendants. The direct
    count in ``folders.photo_count`` would miss photos in subfolders. For
    staged folders, also match ``local_folder_mappings.source_path`` so
    rebasing paths under ``local-folders/`` preserves the original counts.
    """
    materialize_workspace_descendants(db, workspace_id)
    return db.workspace_folders.roots(workspace_id)


def workspace_has_folder_link(db: Database, folder_id: int, workspace_id: int | None = None) -> bool:
    """True iff the library has a real or inherited folder link.

    An individual photo grant cannot authorize relocating the whole folder
    and changing the paths of unrelated photos.
    """
    if workspace_id is None:
        workspace_id = db.catalog_key
    return db.workspace_folders.has_folder_link(
        workspace_id, folder_id,
    )


def get_audit_root_paths(db: Database, workspace_id: int | None = None) -> list[str]:
    """Paths of the library's audit scan roots.

    Only linked folders can be scanned. An individual photo grant must
    never expose its siblings to Untracked Files or allow a later import
    of the whole folder.
    """
    if workspace_id is None:
        workspace_id = db.catalog_key
    return db.workspace_folders.audit_root_paths(workspace_id)


def get_workspace_extensions(db: Database) -> list[str]:
    """Return distinct lowercased file extensions for photos in the
    library, sorted alphabetically.

    Used by the smart-collection rule editor to populate the Extension
    value dropdown — a free-text input silently failed when users typed
    ``JPG`` instead of ``.jpg`` or vice versa. Lowercasing here means the
    UI never has to think about case, and storing-side variations
    (``.jpg`` vs ``.JPG`` from older imports) collapse into one option.
    Empty/NULL extensions are skipped. A RAW+JPEG pair contributes both
    formats, since the extension rule matches a photo by either file.

    Folders whose status is not ``'ok'`` or ``'partial'`` are excluded so
    the dropdown stays consistent with ``_build_collection_query``, which
    joins on the same status filter. Otherwise an extension found only in
    a missing folder would appear as a selectable option but match zero
    photos when used in a rule — exactly the silent-failure mode this
    change is meant to prevent.
    """
    ws = db.catalog_key
    return db.workspace_folders.extensions(ws)


def add_folder(
        db: Database, path: str, name: str | None = None, parent_id: int | None = None, *,
        workspace_root: bool = True, link_to_workspace: bool = True) -> int:
    """Insert a folder. Automatically links it to the library.

    ``workspace_root`` controls whether that automatic link is a
    user-facing library root. Scanner-discovered descendants pass
    ``False`` so recursive roots do not expand over time.

    ``link_to_workspace`` controls whether the auto-link happens at
    all. Restricted scans (a subfolder of an existing archive tree)
    pass ``False`` for the parent chain leading up to the restrict
    roots: those parents only need to exist for ``folders.parent_id``
    integrity, and letting ``add_workspace_folder`` fire would
    subtree-cascade every pre-existing descendant of the destination
    into the library.

    Returns the folder id.
    """
    # The folder row and its library link land together.
    with db.transaction():
        folder_id = db.folders.add(path, name, parent_id)
        # Auto-link to library
        workspace_id = db.catalog_key
        if link_to_workspace and workspace_id is not None:
            add_workspace_folder(
                db, workspace_id,
                folder_id,
                is_root=workspace_root,
                restore_removed=False,
            )
    return folder_id


def check_folder_health(db: Database, *, checkpoint: Callable[[], object] | None = None,
                        progress: FolderCheckProgress | None = None, patience: float = 0) -> int:
    """Refresh every folder's ok/missing status in one unit; return how many changed.

    The filesystem probes run before the unit's first write, so no writer
    lock is held across them; an interrupted pass (``checkpoint`` raising)
    rolls the unit back and publishes nothing.

    A folder on a volume that is connected but not answering reads as
    missing after one bounded probe of the volume. A plain ``exists`` reaches
    the same answer only after the network filesystem's timeout, once per
    folder. With ``patience``, a volume that misses that probe gets so many
    seconds to answer first: a large transfer can keep it busy for longer than
    the probe waits. A check the user is waiting for leaves it at 0.
    """
    exists = (volume_reachability.patient_exists(patience, checkpoint or (lambda: None))
              if patience else volume_reachability.exists_without_stalling)
    with db.transaction():
        if checkpoint is None:
            return db.folders.check_health(progress=progress, exists=exists)
        return db.folders.check_health(checkpoint=checkpoint, progress=progress, exists=exists)


def workspace_unlinked_folder_count(db: Database, folder_paths: Iterable[str]) -> int:
    """Count distinct paths in ``folder_paths`` whose folders are not
    linked to the library.

    A folder path is "unlinked" when either no row exists in ``folders``
    for that path or a row exists but no ``workspace_folders`` entry
    connects it to the library.

    The import plan reports work when a scan would link folders to the
    library even if their photos already have catalog records.
    """
    if not folder_paths:
        return 0
    ws = db.catalog_key
    unique = list({p for p in folder_paths if p})
    if not unique:
        return 0
    return db.workspace_folders.unlinked_folder_count(ws, unique)
