"""Workspace archive commits observed by open Browse pages."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict


def version(db: Database) -> int:
    """Small enough to include in the existing pending-transfer poll."""
    return int(db.meta.get(f"archive_version:{db.require_workspace_id()}") or 0)


def _moves_key(db: Database) -> str:
    return f"archive_moves:{db.require_workspace_id()}"


def record(db: Database, source: str, destination: str) -> None:
    """Publish a root rewrite inside the transaction that repoints the photos.

    Keep a bounded history so a sleeping tab can catch up across several
    commits. One root pair covers every descendant, including folders folded
    into an existing archive row whose staged ID no longer exists.
    """
    revision = version(db) + 1
    key = _moves_key(db)
    moves = json.loads(db.meta.get(key) or "[]")
    moves.append({"version": revision, "source": source, "destination": destination})
    db.meta.set(key, json.dumps(moves[-64:]))
    db.meta.set(f"archive_version:{db.require_workspace_id()}", revision)


def annotate_destinations(
    db: Database, folders: list[JsonDict], previous: int | None, current: int,
) -> None:
    """Match only destinations visible in the same workspace snapshot."""
    if previous is None or previous >= current:
        return
    # Use the same path rules as the catalog rewrite, including on Windows
    # when the stored root uses forward slashes.
    paths = db.folders
    roots: dict[str, list[str]] = {}
    for move in json.loads(db.meta.get(_moves_key(db)) or "[]"):
        if move["version"] > previous:
            key = paths.path_for_subtree_match(move["destination"])
            roots.setdefault(key, []).append(move["source"])
    for folder in folders:
        path = folder["path"]
        parent = path
        while parent:
            for source in roots.get(paths.path_for_subtree_match(parent), []):
                suffix = paths.subtree_relative(path, parent)
                original = paths.join_subtree_path(source, suffix)
                folder.setdefault("archived_from", []).append(original)
            parent = paths.stored_parent_path(parent)
