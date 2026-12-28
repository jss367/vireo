"""History is owned by the photo, including exports of its independent versions."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from repositories.photo_sql import LIBRARY_VISIBLE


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

    def publish(self, operation: str, destination: str, created: str, entries: list[dict[str, Any]]) -> None:
        self.conn.executemany(
            """INSERT INTO publications(operation, photo_id, created_at, destination, status, position, details)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            [(operation, item["photo_id"], created, destination, item["status"], index, json.dumps(item["details"]))
             for index, item in enumerate(entries)],
        )

    def outcome(self, operation: str, pid: int, status: str, details: dict[str, Any] | None = None) -> None:
        """Merge a destination's receipt without replacing the reviewed settings."""
        self.conn.execute(
            """UPDATE publications SET status=?, details=json_patch(details,?)
               WHERE operation=? AND photo_id=?""", (status, json.dumps(details or {}), operation, pid),
        )

    def publications(self, pid: int) -> list[dict[str, Any]]:
        items = []
        rows = self.conn.execute(
            """SELECT operation, created_at, destination, status, position, details
               FROM publications WHERE photo_id=? ORDER BY created_at DESC""", (pid,))
        existing = set()
        for row in rows:
            details = json.loads(row["details"])
            if row["destination"] == "iNaturalist":
                if details.get("observation_id"):
                    existing.add(str(details["observation_id"]))
                details["views"] = [dict(view) for view in self.conn.execute(
                    """SELECT v.photo_id, p.filename, v.status FROM publications v
                       JOIN photos p ON p.id=v.photo_id WHERE v.operation=?
                       AND EXISTS (SELECT 1 FROM photo_workspace_visibility w WHERE w.photo_id=p.id)
                       ORDER BY v.position""", (row["operation"],))]
            items.append({**dict(row), "details": details})
        for obs in self.conn.execute(
            "SELECT observation_id, submitted_at FROM inat_submissions WHERE photo_id=?", (pid,),
        ):
            if str(obs["observation_id"]) not in existing:
                items.append({"destination": "iNaturalist", "status": "attached",
                              "created_at": obs["submitted_at"].replace(" ", "T") + "Z",
                              "details": {"observation_id": obs["observation_id"]}})
        return sorted(items, key=lambda item: item["created_at"], reverse=True)

    def deliveries(self, destination: str, profile: str, album: str, ids: list[int]) -> dict[int, list[dict[str, Any]]]:
        """Only this account and album can satisfy a subsequent delivery."""
        rows = self.conn.execute(
            """SELECT photo_id, status, details FROM publications
               WHERE destination=? AND photo_id IN (SELECT value FROM json_each(?))
               AND json_extract(details, '$.profile')=? AND json_extract(details, '$.album')=?
               AND status IN ('uploaded', 'unconfirmed') ORDER BY created_at DESC""",
            (destination, json.dumps(ids), profile, album),
        )
        result: dict[int, list[dict[str, Any]]] = {}
        for pid, status, raw in rows:
            result.setdefault(pid, []).append({"status": status, **json.loads(raw)})
        return result

    def ebird_marks(self, checklist: str) -> dict[str, dict[str, Any]]:
        rows = self.conn.execute(
            f"""SELECT operation, photo_id, p.filename, json_extract(details,'$.code') AS code
               FROM publications JOIN photos p ON p.id=photo_id
               WHERE {LIBRARY_VISIBLE} AND destination='eBird' AND json_extract(details,'$.checklist')=?""",
            (checklist,),
        )
        return {row["code"]: dict(row) for row in rows}

    def clear_ebird_mark(self, operation: str) -> None:
        self.conn.execute("DELETE FROM publications WHERE destination='eBird' AND operation=?", (operation,))

    def album_receipts(self, profile: str, album_id: str, media_ids: set[str] | None) -> list[dict[str, Any]]:
        """Live membership follows media IDs, including photos moved from another album."""
        rows = self.conn.execute(
            """SELECT photo_id, status, json_extract(details, '$.media_id') AS media_id
               FROM publications WHERE destination='Google Photos'
               AND json_extract(details, '$.profile')=?
               AND ((json_extract(details, '$.album_id')=? AND status IN ('unconfirmed','uploaded'))
                    OR (status='uploaded' AND json_extract(details, '$.media_id') IN
                        (SELECT value FROM json_each(?))))""",
            (profile, album_id, json.dumps(list(media_ids or ()))),
        )
        return [dict(row) for row in rows]
