"""Associate finished derivatives with their source without modifying originals."""

from __future__ import annotations

import hashlib
import os
import stat
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from edit_recipe import recipe_to_json

if TYPE_CHECKING:
    import sqlite3

    from db import Database
    from services.service_types import JsonDict


def _fingerprint(path: str) -> tuple[int, str]:
    if not stat.S_ISREG(os.lstat(path).st_mode):
        raise ValueError("Choose a regular image file.")
    with open(path, "rb") as stream:
        size = os.fstat(stream.fileno()).st_size
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return size, digest


def record(
    db: Database,
    photo: sqlite3.Row,
    folder: str,
    export_id: str,
    path: str,
    size: tuple[int, int],
    settings: JsonDict,
    recipe: JsonDict | None,
    version: JsonDict | None,
    preset: str | None,
) -> None:
    """Read the final file only after the last metadata writer has closed it."""
    exported_at = datetime.now(UTC).isoformat()
    length, digest = _fingerprint(path)
    details = {
        "source_path": os.path.join(folder, photo["filename"]),
        "original_path": path,
        "width": size[0],
        "height": size[1],
        "bytes": length,
        "sha256": digest,
        "settings": settings,
        "preset": preset,
        "version": version,
        "recipe": recipe,
    }
    with db.transaction(join=True):
        db.photo_exports.add(photo, export_id, path, exported_at, details)


def record_jpeg(
    db: Database, photo: sqlite3.Row, path: str, quality: int, recipe: JsonDict | None,
    metadata: list[str], label: str, automatic: bool,
) -> str:
    from PIL import Image

    settings = dict(format="jpg", destination=os.path.dirname(path), quality=quality,
                    metadata_fields=metadata, publication=label, automatic=automatic)
    export_id = str(uuid.uuid4())
    with Image.open(path) as image:
        size = image.size
    record(db, photo, photo["folder_path"], export_id, path, size, settings, recipe, None, None)
    return export_id


def history(db: Database, photo_id: int) -> list[JsonDict]:
    rows = db.photo_exports.records(photo_id)
    if not rows:
        return []
    current = db.get_photo_edit_recipe(photo_id)
    versions = {v["id"]: v for v in db.photo_versions.list(photo_id)}
    for row in rows:
        version = row["version"]
        if version and version["id"] not in versions:
            row["edit_status"] = "version_missing"
        else:
            if version:
                row["version_revision"] = versions[version["id"]]["revision"]
            recipe = versions[version["id"]]["recipe"] if version else current
            changed = recipe_to_json(recipe) != recipe_to_json(row["recipe"])
            row["edit_status"] = "changed" if changed else "current"
        # Don't read the contents of every export on a network share just
        # to display history. Verify the bytes on each file action.
        try:
            info = os.lstat(row["path"])
            same = stat.S_ISREG(info.st_mode) and info.st_size == row["bytes"]
            row["file_status"] = "present" if same else "changed"
        except OSError:
            row["file_status"] = "unavailable"
    return rows


def verified_path(row: JsonDict, path: object) -> str:
    """Restrict launching and relinking to the exact rendered image."""
    if not isinstance(path, str) or not os.path.isabs(path) or "\0" in path:
        raise ValueError("Enter the full path to the exported image.")
    path = os.path.abspath(path)
    suffix = os.path.splitext(path)[1].lower()
    formats = {"jpg": {".jpg", ".jpeg"}, "png": {".png"}, "tiff": {".tif", ".tiff"}}
    if suffix not in formats[row["settings"]["format"]]:
        raise ValueError("Choose an image with the original export format.")
    if os.lstat(path).st_size != row["bytes"] or _fingerprint(path)[1] != row["sha256"]:
        raise ValueError("This file differs from the saved export. Locate the unchanged file.")
    return path
