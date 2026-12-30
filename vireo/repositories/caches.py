"""Persistence for the on-disk caches: the preview LRU and offline originals.

It also reads and writes the "do not adopt this preview" markers in
``preview_cache_invalidations`` (``preview_cache.mark_preview_cache_invalid``
decides when to commit them).

The caches are catalog-wide (keyed by photo id, not by workspace), so the
repository takes no catalog key. No writer here commits: the route, job or
service that calls it owns the transaction (``with db.transaction():``).

The thumbnail cache's catalog column, ``photos.thumb_path``, is reconciled
with the files on disk here too, for ``thumbnails.backfill_thumb_paths``.

Callers reach it as ``db.caches`` (a fresh repository per access, see
``Database.caches``); there are no forwarding wrappers on ``Database``.
"""

import sqlite3
from collections.abc import Callable, Iterable, Sequence


class CachesRepository:
    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        execute_with_retry: Callable[..., sqlite3.Cursor],
    ) -> None:
        self.conn = conn
        self.execute_with_retry = execute_with_retry

    # -- preview_cache LRU ---------------------------------------------------

    def preview_insert(self, photo_id: int, size: int, bytes_: int) -> None:
        """Insert or replace a preview_cache entry. last_access_at = now()."""
        import time
        self.conn.execute(
            "INSERT OR REPLACE INTO preview_cache "
            "(photo_id, size, bytes, last_access_at) VALUES (?, ?, ?, ?)",
            (photo_id, size, bytes_, time.time()),
        )

    def preview_touch(self, photo_id: int, size: int) -> None:
        """Update last_access_at for an existing entry. No-op if missing."""
        import time
        self.conn.execute(
            "UPDATE preview_cache SET last_access_at=? WHERE photo_id=? AND size=?",
            (time.time(), photo_id, size),
        )

    def preview_delete(self, photo_id: int, size: int) -> None:
        """Delete a preview_cache entry (caller removes the file)."""
        self.conn.execute(
            "DELETE FROM preview_cache WHERE photo_id=? AND size=?",
            (photo_id, size),
        )

    def preview_total_bytes(self) -> int:
        """Return total bytes tracked across ordinary and paired previews."""
        row = self.conn.execute(
            "SELECT (SELECT COALESCE(SUM(bytes), 0) FROM preview_cache) + "
            "(SELECT COALESCE(SUM(bytes), 0) FROM paired_preview_cache) AS total"
        ).fetchone()
        return row["total"]

    def preview_entry_count(self) -> int:
        """Number of tracked ordinary plus paired preview entries."""
        return self.conn.execute(
            "SELECT (SELECT COUNT(*) FROM preview_cache) + "
            "(SELECT COUNT(*) FROM paired_preview_cache) AS c"
        ).fetchone()["c"]

    def preview_average_bytes(self) -> float | None:
        """Mean size of the non-empty ordinary and paired entries, or None if there are none."""
        return self.conn.execute(
            "SELECT AVG(bytes) AS a FROM ("
            "SELECT bytes FROM preview_cache UNION ALL "
            "SELECT bytes FROM paired_preview_cache) WHERE bytes > 0"
        ).fetchone()["a"]

    def preview_delete_all_except(self, keep_keys: Sequence[tuple[int, int]]) -> None:
        """Delete every ordinary entry except the ``(photo_id, size)`` pairs in ``keep_keys``.

        Paired entries are untouched. Does not commit. The kept keys are
        staged in a temp table, 400 pairs (800 bind parameters) per insert,
        so the delete is not a giant ``NOT IN`` list past SQLite's variable
        limit; the table is dropped even if a statement fails. With no kept
        keys every ordinary entry is deleted.
        """
        if keep_keys:
            self.conn.execute(
                "CREATE TEMP TABLE _pc_failed (photo_id INTEGER, size INTEGER)"
            )
            try:
                CHUNK = 400
                for i in range(0, len(keep_keys), CHUNK):
                    batch = keep_keys[i:i + CHUNK]
                    placeholders = ",".join(["(?,?)"] * len(batch))
                    flat = [v for pair in batch for v in pair]
                    self.conn.execute(
                        f"INSERT INTO _pc_failed (photo_id, size) VALUES {placeholders}",
                        flat,
                    )
                self.conn.execute(
                    "DELETE FROM preview_cache WHERE (photo_id, size) NOT IN "
                    "(SELECT photo_id, size FROM _pc_failed)"
                )
            finally:
                self.conn.execute("DROP TABLE _pc_failed")
        else:
            self.conn.execute("DELETE FROM preview_cache")

    def preview_preferences(self) -> dict[int, tuple[str, bool]]:
        """Only non-default review decisions need a place in the eviction index."""
        return {
            row[0]: (row[1], bool(row[2]))
            for row in self.conn.execute(
                """SELECT p.id, p.flag, e.photo_id IS NOT NULL
                     FROM photos p LEFT JOIN photo_edit_recipes e ON e.photo_id=p.id
                    WHERE p.flag IN ('flagged', 'rejected') OR e.photo_id IS NOT NULL"""
            )
        }

    def preview_oldest_first(self) -> list[sqlite3.Row]:
        """Return all rows ordered by last_access_at ascending (oldest first)."""
        return self.conn.execute(
            "SELECT photo_id, size, bytes, last_access_at FROM preview_cache "
            "ORDER BY last_access_at ASC"
        ).fetchall()

    def preview_get(self, photo_id: int, size: int) -> sqlite3.Row | None:
        """Return the row for (photo_id, size), or None."""
        return self.conn.execute(
            "SELECT photo_id, size, bytes, last_access_at FROM preview_cache "
            "WHERE photo_id=? AND size=?",
            (photo_id, size),
        ).fetchone()

    def preview_invalidated(self, photo_id: int, size: int) -> bool:
        """True when ``(photo_id, size)`` carries a "do not adopt" marker.

        Reads ``preview_cache_invalidations`` (part of the canonical schema).
        """
        row = self.conn.execute(
            "SELECT 1 FROM preview_cache_invalidations "
            "WHERE photo_id=? AND size=?",
            (photo_id, size),
        ).fetchone()
        return row is not None

    def paired_preview_insert(self, photo_id: int, filename: str, bytes_: int) -> None:
        """Join the publisher's transaction; the filename includes source state."""
        import time
        self.conn.execute(
            "INSERT OR REPLACE INTO paired_preview_cache "
            "(filename, photo_id, bytes, last_access_at) VALUES (?, ?, ?, ?)",
            (filename, photo_id, bytes_, time.time()),
        )

    def paired_preview_get(self, filename: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM paired_preview_cache WHERE filename=?", (filename,),
        ).fetchone()

    def paired_preview_touch(self, filename: str) -> None:
        import time
        self.conn.execute(
            "UPDATE paired_preview_cache SET last_access_at=? WHERE filename=?",
            (time.time(), filename),
        )

    def paired_preview_oldest_first(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM paired_preview_cache ORDER BY last_access_at",
        ).fetchall()

    def paired_preview_delete(self, filename: str) -> None:
        """Delete one paired_preview_cache entry (caller removes the file)."""
        self.conn.execute(
            "DELETE FROM paired_preview_cache WHERE filename=?", (filename,),
        )

    def preview_delete_entries(
        self, preview_keys: Iterable[tuple[int, int]], paired_filenames: Iterable[str],
    ) -> None:
        """Delete ordinary entries by (photo_id, size) and paired ones by filename (no commit)."""
        self.conn.executemany(
            "DELETE FROM preview_cache WHERE photo_id=? AND size=?",
            list(preview_keys),
        )
        self.conn.executemany(
            "DELETE FROM paired_preview_cache WHERE filename=?",
            [(filename,) for filename in paired_filenames],
        )

    def preview_clear_all(self) -> None:
        """Delete every ordinary and paired preview entry (caller removes the files)."""
        self.conn.execute("DELETE FROM preview_cache")
        self.conn.execute("DELETE FROM paired_preview_cache")

    # -- offline original cache ----------------------------------------------

    def offline_original_upsert(
        self,
        photo_id: int,
        original_path: str | None,
        xmp_path: str | None,
        companion_path: str | None,
        bytes_: int,
        source_size: int | None,
        source_mtime: float | None,
        cached_at: float,
        status: str,
        error: str | None = None,
    ) -> None:
        self.execute_with_retry(
            self.conn,
            """INSERT OR REPLACE INTO offline_originals
               (photo_id, original_path, xmp_path, companion_path, bytes,
                source_size, source_mtime, cached_at, status, error)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                photo_id,
                original_path,
                xmp_path,
                companion_path,
                bytes_,
                source_size,
                source_mtime,
                cached_at,
                status,
                error,
            ),
        )

    def offline_for_removal(self, ids: Sequence[int]) -> list[sqlite3.Row]:
        """Look up only rows with offline files, including companion snapshots."""
        from sql_chunks import chunked

        rows = []
        for chunk in chunked(ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT o.*, p.filename, p.companion_path AS companion_name, f.path
                    FROM offline_originals o JOIN photos p ON p.id=o.photo_id
                    JOIN folders f ON f.id=p.folder_id
                    WHERE o.photo_id IN ({placeholders})
                    AND (o.original_path IS NOT NULL OR o.xmp_path IS NOT NULL
                         OR o.companion_path IS NOT NULL)""", chunk,
            ))
        return rows

    def offline_original_get(self, photo_id: int) -> sqlite3.Row | None:
        return self.conn.execute(
            """SELECT photo_id, original_path, xmp_path, companion_path, bytes,
                      source_size, source_mtime, cached_at, status, error
               FROM offline_originals WHERE photo_id=?""",
            (photo_id,),
        ).fetchone()

    def offline_original_ids(
        self, *, workspace_id: int | None = None,
        folder_ids: Sequence[int] | None = None,
    ) -> list[int]:
        """Cached originals, optionally scoped to visible photos and folders.

        Rows left behind by a failed cache attempt (``missing_source`` or
        other non-``cached`` statuses) are excluded: Storage counts and bytes
        only cover ``status='cached'`` rows, so bulk release scopes must do
        the same to keep released counts honest.
        """
        from sql_chunks import chunked

        chunks = [None] if folder_ids is None else chunked(folder_ids)
        ids = []
        for chunk in chunks:
            query = "SELECT o.photo_id FROM offline_originals o JOIN photos p ON p.id=o.photo_id"
            params: list = []
            conditions = ["o.status='cached'"]
            if workspace_id is not None:
                query += " JOIN photo_workspace_visibility wf ON wf.photo_id=p.id"
                conditions.append("wf.workspace_id=?")
                params.append(workspace_id)
            if chunk is not None:
                conditions.append(f"p.folder_id IN ({','.join('?' for _ in chunk)})")
                params.extend(chunk)
            query += " WHERE " + " AND ".join(conditions)
            ids.extend(row["photo_id"] for row in self.conn.execute(query, params))
        return sorted(set(ids))

    def offline_original_estimate(self, photo_ids: Sequence[int]) -> tuple[int, int]:
        """Count cached originals and recorded bytes without touching source storage."""
        from sql_chunks import chunked

        count = size = 0
        for chunk in chunked(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            row = self.conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM offline_originals "
                f"WHERE status='cached' AND photo_id IN ({placeholders})", chunk,
            ).fetchone()
            count += row[0]
            size += row[1]
        return count, size

    def offline_original_delete(self, photo_id: int) -> None:
        self.execute_with_retry(
            self.conn,
            "DELETE FROM offline_originals WHERE photo_id=?",
            (photo_id,),
        )

    def offline_original_total_bytes(self) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(bytes), 0) AS total FROM offline_originals "
            "WHERE status='cached'"
        ).fetchone()
        return row["total"]

    def offline_original_cached_count(self) -> int:
        """Number of offline originals with ``status='cached'``."""
        return self.conn.execute(
            "SELECT COUNT(*) AS c FROM offline_originals WHERE status='cached'"
        ).fetchone()["c"]

    def mark_preview_invalidated(self, photo_id: int, size: int | str) -> None:
        """Record the "do not adopt this preview" marker; the caller commits."""
        self.conn.execute(
            "INSERT OR IGNORE INTO preview_cache_invalidations (photo_id, size) "
            "VALUES (?, ?)",
            (photo_id, size),
        )

    def clear_preview_invalidation(self, photo_id: int, size: int | str) -> None:
        self.conn.execute(
            "DELETE FROM preview_cache_invalidations WHERE photo_id=? AND size=?",
            (photo_id, size),
        )

    def photo_exists(self, photo_id: int) -> bool:
        """True when the catalog still has this photo.

        ``preview_cache`` rows reference ``photos``; the startup preview
        adoption checks this before tracking (or instead unlinks) a file.
        """
        return self.conn.execute(
            "SELECT 1 FROM photos WHERE id=?", (photo_id,)
        ).fetchone() is not None

    def clear_thumbnail_path(self, pid: int) -> None:
        self.conn.execute(
            "UPDATE photos SET thumb_path = NULL WHERE id = ?", (pid,),
        )

    def thumbnail_path_rows(self) -> list[sqlite3.Row]:
        """``(id, thumb_path)`` of every photo, for the thumb_path reconciliation."""
        return self.conn.execute(
            "SELECT id, thumb_path FROM photos"
        ).fetchall()

    def unedited_thumbnail_rows(self) -> list[sqlite3.Row]:
        """Every photo that has a thumbnail and no edit recipe, in id order.

        Each row carries the folder path and the columns thumbnail source
        selection reads, for the pass that replaces stand-in thumbnails
        (``thumbnail_repair``).
        """
        return self.conn.execute(
            "SELECT p.id, p.folder_id, p.filename, p.working_copy_path, "
            "p.companion_path, p.file_mtime, p.working_copy_failed_at, "
            "p.working_copy_failed_mtime, p.working_copy_failed_source, "
            "f.path AS folder_path "
            "FROM photos p JOIN folders f ON f.id = p.folder_id "
            "WHERE p.thumb_path IS NOT NULL AND NOT EXISTS ("
            "SELECT 1 FROM photo_edit_recipes r WHERE r.photo_id = p.id) "
            "ORDER BY p.id"
        ).fetchall()

    def is_unedited_photo(self, photo_id: int, folder_id: int, filename: str) -> bool:
        """Whether ``photo_id`` is still this file and still has no edit recipe.

        Row ids are reused after a delete and a photo can be edited at any
        time, so a pass that listed ``unedited_thumbnail_rows`` earlier asks
        again before it publishes a thumbnail under the id.
        """
        return self.conn.execute(
            "SELECT 1 FROM photos p WHERE p.id = ? AND p.folder_id = ? "
            "AND p.filename = ? AND NOT EXISTS ("
            "SELECT 1 FROM photo_edit_recipes r WHERE r.photo_id = p.id)",
            (photo_id, folder_id, filename),
        ).fetchone() is not None

    def missing_scene_hashes(self, photo_ids: Sequence[int]) -> set[int]:
        """Photos still missing a full-frame hash in one thumbnail batch."""
        if not photo_ids:
            return set()
        placeholders = ",".join("?" * len(photo_ids))
        return {
            row[0] for row in self.conn.execute(
                f"SELECT id FROM photos WHERE id IN ({placeholders}) AND phash IS NULL",
                photo_ids,
            )
        }

    def fill_scene_hashes(
        self, rows: Iterable[tuple[str, int, int, str, int, float]],
    ) -> None:
        """Only fill a gap if the same source still owns the thumbnail.

        The scanner can replace a file or reuse a deleted companion's id
        while the batch is being rendered. A scan or Cull hash takes priority.
        """
        self.conn.executemany(
            """UPDATE photos SET phash=? WHERE id=? AND folder_id=? AND filename=?
                 AND file_size IS ? AND file_mtime IS ? AND phash IS NULL""",
            rows,
        )

    def set_thumbnail_paths(self, pairs: Iterable[tuple[str, int]]) -> None:
        """Set ``thumb_path`` for ``(thumb_path, photo_id)`` pairs; the caller
        commits (the pipeline's thumbnail stage batches them, and the
        thumb_path reconciliation stamps them in one transaction)."""
        self.conn.executemany(
            "UPDATE photos SET thumb_path=? WHERE id=?",
            pairs,
        )

    def clear_thumbnail_paths(self, ids: Iterable[tuple[int]]) -> None:
        """Clear ``thumb_path`` for ``(photo_id,)`` rows; the caller commits."""
        self.conn.executemany(
            "UPDATE photos SET thumb_path=NULL WHERE id=?",
            ids,
        )

    def delete_preview_rows(self, removed_preview_rows: Sequence[tuple[int, int]]) -> None:
        self.conn.executemany(
            "DELETE FROM preview_cache WHERE photo_id = ? AND size = ?",
            removed_preview_rows,
        )

    def preview_sizes(self, pid: int) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT size FROM preview_cache WHERE photo_id = ?",
            (pid,),
        ).fetchall()

    def preview_keys_for_photos(self, photo_ids: Sequence[int]) -> list[sqlite3.Row]:
        """``(photo_id, size)`` of every preview entry for ``photo_ids`` (caller chunks)."""
        ph = ",".join("?" * len(photo_ids))
        return self.conn.execute(
            f"SELECT photo_id, size FROM preview_cache WHERE photo_id IN ({ph})",
            photo_ids,
        ).fetchall()

    def delete_photo_previews(self, pid: int) -> None:
        """Forget every preview entry of one photo, in the caller's transaction."""
        self.conn.execute(
            "DELETE FROM preview_cache WHERE photo_id = ?",
            (pid,),
        )
