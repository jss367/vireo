"""Photo membership for Process requests: folder scopes, and photos in folders marked missing."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Set

    from db import Database


def folder_photo_ids(
    db: Database, folder_ids: list[int], excluded_paths: Set[str] = frozenset(),
    excluded_photo_ids: Set[int] = frozenset(),
) -> list[int] | None:
    """Resolve visible subtree photos, or None if a selected root is unavailable."""
    workspace = db.active_workspace_id
    descendants: set[int] = set()
    for fid in folder_ids:
        if not db.workspace_folders.visible_ids(workspace, [fid]):
            return None
        descendants.update(db.folders.subtree_ids(fid))
        # Legacy descendants may have a NULL parent despite living under the root.
        descendants.update(db.workspace_folders.visible_ids(workspace, db.folders.subtree_ids_by_path(fid)))
    folders = list(descendants)
    paths = db.folders.paths_by_id(folders) if excluded_paths else {}
    photo_ids = []
    for row in db.photos.in_workspace_folders(folders, workspace):
        if row["id"] in excluded_photo_ids:
            continue
        if excluded_paths:
            path = os.path.join(paths.get(row["folder_id"]) or "", row["filename"] or "")
            if path in excluded_paths:
                continue
        photo_ids.append(row["id"])
    return photo_ids


def missing_folder_photos(
    db: Database, photo_ids: Iterable[int], excluded_photo_ids: Set[int] = frozenset(),
) -> dict[str, list[int]]:
    """The given photos that sit in folders marked missing, by folder path.

    A Process run reads its photos through ``collections.get_photos``, which
    leaves these out, so no stage tries them. A folder that has come back
    keeps the mark until the next folder check. Excluded photos and photos
    marked not wildlife are left out: the run would skip them anyway.
    """
    rows = [row for row in db.photos.in_missing_folders(photo_ids) if row["id"] not in excluded_photo_ids]
    wildlife = set(db.photos.filter_out_wildlife_excluded([row["id"] for row in rows]))
    folders: dict[str, list[int]] = {}
    for row in rows:
        if row["id"] in wildlife:
            folders.setdefault(row["folder_path"] or "a folder with no path", []).append(row["id"])
    return folders


def collection_missing_folder_photos(
    db: Database, collection_id: int | None, excluded_photo_ids: Set[int] = frozenset(),
) -> dict[str, list[int]]:
    """``missing_folder_photos`` for the members of a collection."""
    if collection_id is None or not db.collections.count_photo_availability(collection_id)["offline"]:
        return {}
    members = db.collections.get_photos(collection_id, per_page=1_000_000, include_offline_folders=True)
    return missing_folder_photos(db, [row["id"] for row in members], excluded_photo_ids)


def missing_folder_note(folders: Mapping[str, list[int]], *, processed: int, finished: bool) -> str | None:
    """One sentence on the photos a run leaves out because their folder is marked missing.

    ``processed`` is how many photos the run does take. ``finished`` chooses
    between a plan ("will be skipped") and a result ("were skipped").
    """
    count = sum(len(ids) for ids in folders.values())
    if not count:
        return None
    paths = sorted(folders)
    where = paths[0] if len(paths) == 1 else f"{paths[0]} and {len(paths) - 1} more"
    owner = "its folder is" if count == 1 else "their folder is" if len(paths) == 1 else "their folders are"
    photos = "photo" if count == 1 else "photos"
    if finished:
        subject = (
            f"{count} more {'photo was' if count == 1 else 'photos were'} skipped" if processed
            else "The only photo was skipped" if count == 1 else f"All {count} photos were skipped"
        )
        action = "Choose Review on the missing folders notice and Check Again, then run Process again"
    else:
        subject = (
            f"{count} {photos} will be skipped" if processed
            else "The only photo cannot be processed" if count == 1
            else f"None of the {count} photos can be processed"
        )
        action = "Choose Review on the missing folders notice and Check Again to include them"
    return f"{subject}: {owner} marked missing ({where}). {action}"
