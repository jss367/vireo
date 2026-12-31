"""Persistence for iNaturalist submissions.

Submissions are catalog-wide (keyed by photo, not workspace), so the
repository takes no catalog key. Callers reach it as ``db.inat`` (a fresh
repository per access, see ``Database.inat``); there are no forwarding
wrappers on ``Database``.
"""

import json
import sqlite3
from collections.abc import Iterable
from typing import Any


class InatRepository:
    def __init__(self, conn: sqlite3.Connection, *, chunk_size: int = 800) -> None:
        self.conn = conn
        self.chunk_size = chunk_size

    def record_submission(self, photo_id: int, observation_id: int | str,
                          observation_url: str) -> None:
        """Record a successful iNaturalist submission (no commit)."""
        self.conn.execute(
            """INSERT OR IGNORE INTO inat_submissions
               (photo_id, observation_id, observation_url)
               VALUES (?, ?, ?)""",
            (photo_id, observation_id, observation_url),
        )

    def get_submissions(self, photo_ids: Iterable[int]) -> dict[int, dict[str, Any]]:
        """Return {photo_id: {observation_id, observation_url, submitted_at}} for given IDs."""
        if not photo_ids:
            return {}
        result = {}
        for chunk in self._chunks(list(dict.fromkeys(photo_ids))):
            placeholders = ",".join("?" * len(chunk))
            rows = self.conn.execute(
                f"SELECT photo_id, observation_id, observation_url, submitted_at"
                f" FROM inat_submissions WHERE photo_id IN ({placeholders})"
                f" ORDER BY submitted_at DESC, id DESC",
                list(chunk),
            ).fetchall()
            # Rows arrive newest-first; keep the first seen per photo so each
            # photo maps to its most recent submission (a dict comprehension
            # here would let older rows overwrite newer ones).
            for r in rows:
                if r["photo_id"] not in result:
                    result[r["photo_id"]] = dict(r)
        return result

    def sent_photos(self, observation_ids: Iterable[int], start: str, end: str) -> list[dict[str, Any]]:
        """Photos sent with these observations, or captured from ``start`` to ``end`` and sent with any.

        ``start`` and ``end`` are capture times as the catalog stores them.
        Submissions belong to the catalog, so photos outside the current
        view count.
        """
        rows = self.conn.execute(
            """SELECT s.observation_id, s.observation_url, p.id AS photo_id, p.filename, p.timestamp
               FROM inat_submissions s JOIN photos p ON p.id = s.photo_id
               WHERE s.observation_id IN (SELECT value FROM json_each(?))
                  OR p.timestamp BETWEEN ? AND ?
               ORDER BY s.observation_id, p.timestamp, p.id""",
            (json.dumps(list(observation_ids)), start, end),
        ).fetchall()
        return [dict(row) for row in rows]

    def _chunks(self, values):
        values = list(values)
        return (
            values[index:index + self.chunk_size]
            for index in range(0, len(values), self.chunk_size)
        )

    def nearby_views(self, photo_id: int, catalog: int, trip: dict[str, Any]) -> list[dict[str, Any]]:
        """Bound the feature read to nearby exposures in the current trip and library."""
        from repositories.species_curation import _life_list_trip_filter

        scope, params = _life_list_trip_filter(trip)
        rows = self.conn.execute(f"""
            WITH nearby AS (
                SELECT p.id, (julianday(p.timestamp)-julianday(a.timestamp))*86400 AS seconds
                FROM photos a JOIN photos p ON p.folder_id=a.folder_id
                JOIN photo_workspace_visibility v ON v.photo_id=p.id AND v.workspace_id=?
                WHERE a.id=? AND p.flag IS NOT 'rejected' AND p.wildlife_excluded=0
                  AND p.camera_model IS a.camera_model AND p.camera_make IS a.camera_make
                  AND p.timestamp BETWEEN replace(datetime(a.timestamp,'-91 seconds'),' ','T')
                      AND replace(datetime(a.timestamp,'+91 seconds'),' ','T')
                  AND ABS(seconds)<=90 {scope}
                ORDER BY ABS(seconds), p.id LIMIT 240
            )
            SELECT p.id, p.filename, n.seconds, p.burst_id, p.file_hash, p.phash_crop,
                   p.dino_subject_embedding, p.dino_embedding_variant, p.quality_score,
                   p.crop_complete, p.subject_size, p.latitude, p.longitude
            FROM nearby n JOIN photos p ON p.id=n.id""", (catalog, photo_id, *params))
        return [dict(row) for row in rows]
