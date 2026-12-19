"""Keep the last offline copy until its owner explicitly agrees to discard it."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from app_paths import default_path, media_root
from offline_cache import managed_offline_path, original_preparation_guard, releasable_cached_paths

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Sequence

    from db import Database


class OfflineCopiesAtRisk(Exception):
    def __init__(self, rows: list[sqlite3.Row]) -> None:
        super().__init__("An original or related file is unavailable or has changed. Review the offline copies first.")
        self.ids = [row["photo_id"] for row in rows]
        self.names = [row["filename"] for row in rows[:5]]
        self.version = _version(rows)


def _version(rows: list[sqlite3.Row]) -> str:
    """Bind the answer to the specific catalog paths and cache generations shown."""
    snapshot = sorted((row["photo_id"], dict(row)) for row in rows)
    return hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()


class OfflineRemoval:
    def __init__(self, thumb_dir: str, confirmation: object = None) -> None:
        self.thumb_dir = thumb_dir
        self.base = os.path.realpath(media_root(thumb_dir))
        self.confirmation = confirmation

    def check(self, db: Database, ids: Sequence[int], *, companions: bool = False) -> None:
        """Check the exact removal set before any row or sidecar is removed."""
        if companions:
            ids = db.photos.resolve_for_delete(ids, include_companions=True)["ids"]
        risks = []
        for row in db.caches.offline_for_removal(ids):
            photo = {"filename": row["filename"], "companion_path": row["companion_name"]}
            try:
                releasable_cached_paths(self.base, row["photo_id"], photo, row, row)
            except (OSError, ValueError):
                risks.append(row)
        if risks:
            warning = OfflineCopiesAtRisk(risks)
            if self.confirmation != warning.version:
                raise warning

    def save(self, db: Database, ids: list[int], destination: str) -> str:
        """Save independent copies. No success or failure here authorizes deletion."""
        parent = Path(destination).expanduser()
        if not parent.is_absolute() or not parent.is_dir():
            raise ValueError("Choose an existing folder for the saved copies.")
        parent = parent.resolve()
        # A custom thumbnail directory's parent may be the user's home.
        # Only the managed subdirectories there are off limits.
        roots = [Path(default_path("data")), Path(default_path("thumbnails")).parent, Path(self.thumb_dir)]
        roots.extend(Path(self.base) / name for name in ("offline", "previews", "working", "originals"))
        if any(parent.is_relative_to(root.resolve()) for root in roots):
            raise ValueError("Choose a folder outside Vireo’s cache.")
        visible = db.photo_visibility.visible_photo_ids(ids)
        rows = db.caches.offline_for_removal(visible)
        if not rows or len(rows) != len(ids) or self.confirmation != _version(rows):
            raise ValueError("The selection or offline copies changed. Review the photos again.")
        folder = Path(tempfile.mkdtemp(prefix="Vireo recovered photos ", dir=parent))
        for row in rows:
            pid = row["photo_id"]
            with original_preparation_guard(self.base, pid):
                current = db.caches.offline_for_removal([pid])
                if current != [row]:
                    raise ValueError("An offline copy changed. Review the photos again.")
                target = folder
                if len(rows) > 1:
                    target = folder / str(pid)
                    target.mkdir()
                self._save_photo(row, target)
        return str(folder)

    def _save_photo(self, row: sqlite3.Row, target: Path) -> None:
        from move.contents import files_match
        from staged_copy import copy_via_temp

        filename = row["filename"]
        for family, column, name in (
            ("originals", "original_path", filename),
            ("xmp", "xmp_path", Path(filename).stem + ".xmp"),
            ("companions", "companion_path", row["companion_name"]),
        ):
            if not row[column]:
                continue
            source = Path(managed_offline_path(self.base, row["photo_id"], family, row[column]))
            if not name:
                name = Path(filename).stem + source.suffix
            if not source.is_file() or Path(name).name != name or name in (".", ".."):
                raise ValueError("Could not safely save an offline file. Nothing was removed.")
            output = target / name
            copy_via_temp(str(source), str(output))
            if not files_match(source, output):
                raise OSError("A saved copy did not match the offline file.")
