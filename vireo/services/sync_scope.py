"""Bound XMP review and the eventual write to the same pending rows."""

from __future__ import annotations

import hashlib
import json
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database


class InvalidScope(ValueError):
    """The selected folder or saved import is unavailable."""


class StaleReview(ValueError):
    """The requested changes are no longer in the reviewed scope."""


def _static_import(row: Row) -> bool:
    # An import collection can be edited into a smart collection later.
    # Its historical count is not proof that the rule still lists photos.
    try:
        rules = json.loads(row["rules"])
    except (TypeError, ValueError):
        return False
    return (isinstance(rules, list) and len(rules) == 1 and isinstance(rules[0], dict)
            and rules[0].get("field") == "photo_ids" and isinstance(rules[0].get("value"), list)
            and rules[0].get("op", "in") == "in" and not row["visual_json"])


def choices(db: Database) -> list[dict[str, str]]:
    """Read only for the scope picker, never for background status polling."""
    imports = [
        {"value": f"import:{row['id']}", "label": row["name"]}
        for row in sorted(db.collections.list_all(include_import_time=True), key=lambda r: r["import_recorded_at"] or "")
        if row["import_recorded_at"] and _static_import(row)
    ]
    folders = [
        {"value": f"folder:{row['id']}", "label": row["path"]}
        for row in db.pending_changes.pending_folders()
    ]
    return [*reversed(imports), *folders]


def review_rows(db: Database, workspace_id: int, scope: str | None) -> list[Row]:
    if scope is None:
        return db.pending_changes.list_for_review(workspace_id)
    if not isinstance(scope, str) or not re.fullmatch(r"(folder|import):[1-9][0-9]{0,18}", scope):
        raise InvalidScope("Choose a folder or saved import.")
    kind, raw_id = scope.split(":")
    key = int(raw_id)
    if key >= 2**63:
        raise InvalidScope("Invalid scope ID.")
    if kind == "folder":
        return db.pending_changes.list_for_review(workspace_id, folder_id=key)
    record = db.collections.import_provenance(key)
    collection = db.collections.get(key)
    if not record or not record["import_recorded_at"] or not collection or not _static_import(collection):
        raise InvalidScope("This saved import is no longer available.")
    return db.pending_changes.list_for_review(workspace_id, photo_ids=db.collections.get_photo_ids(key))


def revision(rows: list[Row], scope: str | None) -> str:
    digest = hashlib.sha256()
    if scope:
        digest.update((scope + "\0").encode())
    for row in rows:
        if scope:
            digest.update(f"{row['folder_id']}\0{row['folder_path']}\0{row['filename']}\0".encode())
        digest.update((
            f"{row['id']}\0{row['change_token'] or ''}\0"
            f"{row['photo_id']}\0{row['change_type']}\0"
            f"{row['value'] or ''}\n"
        ).encode())
    return digest.hexdigest()[:24]


def checked_rows(db: Database, scope: str, expected: str | None, ids: list[int]) -> list[Row]:
    """Reread at claim time. Queue IDs can be reused and photos can move."""
    if not scope:
        raise InvalidScope("Choose a folder or saved import.")
    rows = review_rows(db, db.catalog_key, scope)
    if not ids or revision(rows, scope) != expected or not set(ids) <= {row["id"] for row in rows}:
        raise StaleReview("Pending changes changed. Review this selection again.")
    return rows
