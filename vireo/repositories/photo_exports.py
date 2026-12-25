"""History is owned by the photo, including exports of its independent versions."""

from __future__ import annotations

import json
import sqlite3
from typing import Any


class PhotoExportsRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def add(
        self, photo: sqlite3.Row, export_id: str, path: str, exported_at: str, details: dict[str, Any]
    ) -> None:
        # A long render may outlive its source. Never attach the result to
        # a different photo that has since acquired the same SQLite row id.
        cursor = self.conn.execute(
            """INSERT INTO photo_exports(id, photo_id, path, exported_at, details)
               SELECT ?, id, ?, ?, ? FROM photos
               WHERE id=? AND folder_id=? AND filename=? AND file_size IS ? AND file_mtime IS ?""",
            (
                export_id,
                path,
                exported_at,
                json.dumps(details),
                photo["id"],
                photo["folder_id"],
                photo["filename"],
                photo["file_size"],
                photo["file_mtime"],
            ),
        )
        if not cursor.rowcount:
            raise ValueError("The source photo changed during export.")

    def records(self, photo_id: int, export_id: str | None = None) -> list[dict[str, Any]]:
        clause = " AND id=?" if export_id else ""
        args = (photo_id, export_id) if export_id else (photo_id,)
        rows = self.conn.execute(
            "SELECT id, path, exported_at, details FROM photo_exports WHERE photo_id=?"
            + clause
            + " ORDER BY exported_at DESC, rowid DESC",
            args,
        )
        return [
            dict(json.loads(row["details"]), id=row["id"], path=row["path"], exported_at=row["exported_at"])
            for row in rows
        ]

    def latest_jpeg_id(self, photo_id: int) -> str | None:
        """Read just the menu target, without probing any output volumes."""
        row = self.conn.execute(
            """SELECT id FROM photo_exports WHERE photo_id=?
               AND json_extract(details, '$.settings.format')='jpg'
               ORDER BY exported_at DESC, rowid DESC LIMIT 1""",
            (photo_id,),
        ).fetchone()
        return row["id"] if row else None

    def relink(self, photo_id: int, export_id: str, old_path: str, new_path: str) -> bool:
        return bool(
            self.conn.execute(
                "UPDATE photo_exports SET path=? WHERE photo_id=? AND id=? AND path=?",
                (new_path, photo_id, export_id, old_path),
            ).rowcount
        )
