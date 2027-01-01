"""Persistence for core photo rows: insert, lookups, listing and deletion.

Callers reach it through the ``db.photos`` accessor, which builds a fresh
repository per access. Library queries check visibility by folder or
individual photo using the catalog key. Catalog queries can also reach
unlinked rows.

The listing reads compose the rules engine and sort clauses of a
``CollectionRepository`` built on the same connection when they are needed,
folder subtrees from ``repositories.folder_subtrees`` and the coordinate
filter ``append_location_status_filter`` defined here.
``services.catalog_deletion.delete_photos``
keeps the companion resolution, the new-images cache invalidation and the
pipeline cache prune; ``services.photo_ingest.add_photo`` runs the
duplicate auto-resolve hook after ``add``. Ratings, flags, wildlife exclusion (``photo_review``) and color labels
(``photo_labels``) have their own repositories. The working-copy and
thumbnail column writes here are the ones the on-demand image routes make,
plus the catalog-wide eviction reset a raised working-copy quota triggers.
"""

import os

from repositories.collections import CollectionRepository
from repositories.folder_subtrees import folder_subtree_ids
from repositories.photo_row_deletion import photo_row_deletion
from repositories.photo_sql import (
    CAMERA_SERIAL_SQL,
    CAPTURE_TIME_STATE_SQL,
    CLOCK_PLACE_SQL,
    EMPTY_ACTIVE_MASK_SQL,
    REVIEWED_GPS_EXISTS,
    location_keyword_exists_sql,
)
from repositories.photo_visibility import photo_visible_in_workspace_sql
from repositories.retained_regions import retained_region_sql
from repositories.top_species import TOP_SPECIES_RANKING_SQL
from sql_chunks import chunked


def append_location_status_filter(conditions: list[str], location_status: str | None) -> None:
    """Filter by the coordinate source reported on Browse cards.

    Reviewed GPS takes precedence over EXIF, followed by an assigned location.
    These source categories do not alter raw numeric GPS rule predicates.
    """
    if location_status is None:
        return
    assigned_exists = location_keyword_exists_sql(with_coordinates=True)
    no_exif = "(p.latitude IS NULL OR p.longitude IS NULL)"
    if location_status == "reviewed_gps":
        conditions.append(REVIEWED_GPS_EXISTS)
    elif location_status == "exif":
        conditions.append(
            f"p.latitude IS NOT NULL AND p.longitude IS NOT NULL AND NOT {REVIEWED_GPS_EXISTS}"
        )
    elif location_status == "assigned":
        conditions.append(f"{no_exif} AND NOT {REVIEWED_GPS_EXISTS} AND {assigned_exists}")
    elif location_status == "none":
        conditions.append(f"{no_exif} AND NOT {REVIEWED_GPS_EXISTS} AND NOT {assigned_exists}")
    else:
        raise ValueError(
            "location_status must be 'reviewed_gps', 'exif', 'assigned', or 'none'"
        )


class PhotoRepository:
    def __init__(
        self,
        conn,
        resolve_workspace_id,
        *,
        chunk_size=800,
        filter_subject_chunk=800,
        photo_cols,
        photo_detail_cols,
        execute_with_retry,
        inclusive_date_to,
        keyword_token_clause,
    ):
        self.conn = conn
        # ``Database._ws_id``, uncalled: the library-scoped reads resolve
        # the library before any SQL, and the catalog-wide ones
        # never do, so one repository serves both.
        self._resolve_workspace_id = resolve_workspace_id
        self.chunk_size = chunk_size
        # ``Database._FILTER_SUBJECT_CHUNK``, read when the façade builds
        # this repository so patches of it still apply.
        self.filter_subject_chunk = filter_subject_chunk
        # ``Database.PHOTO_COLS`` / ``PHOTO_DETAIL_COLS``: the column lists
        # stay on the façade, where the collection reads use them too.
        self.photo_cols = photo_cols
        self.photo_detail_cols = photo_detail_cols
        # ``db`` module helpers, passed in so repositories import no ``db``
        # code and monkeypatches of the module functions still apply.
        self.execute_with_retry = execute_with_retry
        self.inclusive_date_to = inclusive_date_to
        self.keyword_token_clause = keyword_token_clause

    @property
    def workspace_id(self):
        """The fixed catalog key for library queries."""
        return self._resolve_workspace_id()

    def get_folder_subtree_ids(self, folder_id):
        """``folder_id`` plus its descendants visible in the library."""
        return folder_subtree_ids(self.conn, self.workspace_id, folder_id)

    def _collections(self):
        """The rules engine and sort clauses, on this connection and workspace."""
        return CollectionRepository(self.conn, self._resolve_workspace_id)

    def build_query_from_rules(self, rules):
        """A rule tree as SQL parts (``CollectionRepository.build_query_from_rules``)."""
        return self._collections().build_query_from_rules(rules)

    def _build_collection_query(self, collection_id):
        """A collection's rules as SQL parts, or None (``CollectionRepository``)."""
        return self._collections()._build_collection_query(collection_id)

    def _photo_sort_clause(self, sort):
        """The photo-list ORDER BY for ``sort`` (``CollectionRepository``)."""
        return self._collections()._photo_sort_clause(sort)

    def _chunks(self, values, size=None):
        """Yield ``values`` in lists of at most ``size`` (default chunk_size)."""
        values = list(values)
        if size is None:
            size = self.chunk_size
        for idx in range(0, len(values), size):
            yield values[idx:idx + size]

    # -- rows and lookups ----------------------------------------------------

    def filter_out_wildlife_excluded(self, photo_ids):
        """Return ``photo_ids`` minus the ones explicitly excluded from wildlife classification, in order."""
        if not photo_ids:
            return []
        photo_ids_list = list(photo_ids)
        excluded = set()
        for chunk in self._chunks(photo_ids_list, self.filter_subject_chunk):
            placeholders = ",".join("?" * len(chunk))
            rows = self.conn.execute(
                f"""SELECT id FROM photos
                    WHERE wildlife_excluded = 1
                      AND id IN ({placeholders})""",
                chunk,
            ).fetchall()
            excluded.update(r["id"] for r in rows)
        return [pid for pid in photo_ids_list if pid not in excluded]

    def add(
        self,
        folder_id,
        filename,
        extension,
        file_size,
        file_mtime,
        timestamp=None,
        width=None,
        height=None,
        xmp_mtime=None,
        file_hash=None,
    ):
        """Insert a photo (or find the existing row), commit.

        Returns ``(photo_id, inserted)``: ``inserted`` is True only when this
        call actually created the row. On a race where a concurrent writer
        inserts the same (folder, filename) first, the ``INSERT OR IGNORE``
        is a no-op and the SELECT fallback returns the winner's id with
        ``inserted=False``; callers that gate recycled-id or inherited-
        membership cleanup must consult ``inserted`` rather than their own
        pre-check, since the pre-check cannot see a concurrent insert.
        """
        cur = self.execute_with_retry(
            self.conn,
            """INSERT OR IGNORE INTO photos
               (folder_id, filename, extension, file_size, file_mtime, xmp_mtime,
                timestamp, width, height, file_hash)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                folder_id,
                filename,
                extension,
                file_size,
                file_mtime,
                xmp_mtime,
                timestamp,
                width,
                height,
                file_hash,
            ),
        )
        if cur.rowcount > 0:
            return cur.lastrowid, True
        row = self.conn.execute(
            "SELECT id FROM photos WHERE folder_id = ? AND filename = ?",
            (folder_id, filename),
        ).fetchone()
        return row["id"], False

    def get(self, photo_id, verify_workspace=False):
        """Return a single photo by id, including full metadata.

        Args:
            photo_id: the photo's primary key.
            verify_workspace: if True, only return the photo when it belongs
                to a folder visible in the library.  Callers in
                route handlers should pass True; background jobs that already
                scope their photo lists can leave it False.
        """
        if verify_workspace:
            return self.conn.execute(
                f"""SELECT {self.photo_detail_cols} FROM photos
                    WHERE id = ? AND id IN (
                        SELECT photo_id FROM photo_workspace_visibility
                        WHERE workspace_id = ?)""",
                (photo_id, self.workspace_id),
            ).fetchone()
        return self.conn.execute(
            f"SELECT {self.photo_detail_cols} FROM photos WHERE id = ?", (photo_id,)
        ).fetchone()

    def get_filenames(self, photo_ids):
        """Return {photo_id: (folder_id, filename)} for the ids that exist.

        Path resolution needs two columns; selecting whole photo rows for
        thousands of photos drags along ``exif_data`` and every measurement
        column for nothing. Ids with no photo row are simply absent, which is
        how callers detect a deleted photo.
        """
        if not photo_ids:
            return {}
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"SELECT id, folder_id, filename FROM photos "
                f"WHERE id IN ({placeholders})",
                list(chunk),
            ).fetchall()
            for row in rows:
                result[row["id"]] = (row["folder_id"], row["filename"])
        return result

    def existing_ids(self, photo_ids):
        """Which of ``photo_ids`` have a ``photos`` row, in any workspace."""
        found = set()
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            found.update(
                r["id"] for r in self.conn.execute(
                    f"SELECT id FROM photos WHERE id IN ({placeholders})",
                    chunk,
                ).fetchall()
            )
        return found

    def gpx_capture_rows(self, ids, *, include_assigned=False, camera_gps_between=None):
        """Stream candidates without scanning unrelated photos for a selection.

        ``camera_gps_between`` adds photos with camera GPS whose stored capture
        time falls in any of these pairs of ISO times. The bounds keep an
        all-photos request from reading the metadata of every photo with GPS.

        Only an explicit all-photos request passes None. An empty collection
        must stay empty. A named place can supply a fallback point even when
        the photo has neither a recorded fix nor a reviewed position.
        """
        no_camera_gps = "p.latitude IS NULL OR p.longitude IS NULL"
        conditions = ["wf.workspace_id = ?", f"NOT {REVIEWED_GPS_EXISTS}"]
        params = [self.workspace_id]
        windows = camera_gps_between or ()
        conditions.append(f"({no_camera_gps}{' OR p.timestamp BETWEEN ? AND ?' * len(windows)})")
        for window in windows:
            params.extend(window)
        if not include_assigned:
            conditions.append(f"NOT {location_keyword_exists_sql(with_coordinates=True)}")
        where = " AND ".join(conditions)
        batches = [None] if ids is None else self._chunks(sorted(set(ids)))
        for chunk in batches:
            selection = ""
            if chunk:
                selection = " AND p.id IN (" + ",".join("?" for _ in chunk) + ")"
            yield from self.conn.execute(
                f"""SELECT p.id, p.filename, p.timestamp, p.latitude, p.longitude,
                    CASE WHEN json_valid(p.exif_data) THEN
                    COALESCE(json_extract(p.exif_data, '$.EXIF.OffsetTimeOriginal'),
                             json_extract(p.exif_data, '$.EXIF.OffsetTime'),
                             json_extract(p.exif_data, '$.EXIF.OffsetTimeDigitized')) END AS offset
                    FROM photos p JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                    JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
                    WHERE {where}{selection} ORDER BY p.id""", [*params, *(chunk or ())],
            )

    def gpx_camera_rows(self, photo_ids):
        """Read body identity only for library photos matched to the track."""
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, COALESCE(p.camera_model, CASE WHEN json_valid(p.exif_data)
                        THEN json_extract(p.exif_data, '$.EXIF.Model') END) AS model,
                        COALESCE(p.camera_make, CASE WHEN json_valid(p.exif_data)
                        THEN json_extract(p.exif_data, '$.EXIF.Make') END) AS make,
                        CASE WHEN json_valid(p.exif_data) THEN {CAMERA_SERIAL_SQL} END AS serial
                    FROM photos p JOIN photo_workspace_visibility wf ON wf.photo_id=p.id
                    WHERE wf.workspace_id=? AND p.id IN ({placeholders})""", [self.workspace_id, *chunk],
            )
            result.update({r["id"]: r for r in rows})
        return result

    def capture_time_sources(self, photo_ids):
        """Fetch the visible sources in chunks, in the selected order."""
        by_id = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, p.folder_id, p.filename, p.companion_path, p.timestamp,
                           p.file_hash, CASE WHEN json_valid(p.exif_data)
                           THEN json_object('EXIF', json_extract(p.exif_data, '$.EXIF')) END AS exif_data
                    FROM photos p JOIN photo_workspace_visibility wf ON wf.photo_id=p.id
                    WHERE wf.workspace_id=? AND p.id IN ({placeholders})""",
                [self.workspace_id, *chunk],
            )
            by_id.update((row["id"], row) for row in rows)
        return [by_id[pid] for pid in photo_ids if pid in by_id]

    def update_capture_time(self, source, assignments, params):
        """Do not publish a correction against a moved, replaced or rescanned row."""
        updated = self.conn.execute(
            f"""UPDATE photos SET {', '.join(assignments)}
                WHERE id=? AND folder_id=? AND filename=? AND companion_path IS ?
                  AND file_hash IS ? AND timestamp IS ?""",
            [*params, source["id"], source["folder_id"], source["filename"], source["companion_path"],
             source["file_hash"], source["timestamp"]],
        )
        if updated.rowcount != 1:
            raise ValueError("The catalog changed during correction. Review the backup and rescan.")

    def record_capture_time(self, photo_id, changed_at, filename, before_time, before_offset,
                            after_time, after_offset, before_hash, after_hash):
        self.conn.execute(
            """INSERT INTO capture_time_history
               (photo_id, changed_at, filename, before_time, before_offset, after_time,
                after_offset, before_hash, after_hash) VALUES (?,?,?,?,?,?,?,?,?)""",
            (photo_id, changed_at, filename, before_time, before_offset, after_time,
             after_offset, before_hash, after_hash),
        )

    def capture_time_history(self, photo_id):
        return [dict(row) for row in self.conn.execute(
            """SELECT changed_at, filename, before_time, before_offset, after_time, after_offset,
                      before_hash, after_hash FROM capture_time_history
               WHERE photo_id=? ORDER BY id DESC""", (photo_id,),
        )]

    def capture_time_states(self, photo_ids):
        states = []
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                "SELECT p.id, p.timestamp, p.file_mtime, p.file_hash, "
                f"CASE WHEN json_valid(p.exif_data) THEN {CAPTURE_TIME_STATE_SQL} END, {CLOCK_PLACE_SQL} FROM photos p "
                f"JOIN photo_workspace_visibility wf ON wf.photo_id=p.id "
                f"WHERE wf.workspace_id=? AND p.id IN ({placeholders})",
                [self.workspace_id, *chunk],
            )
            states.extend(tuple(row) for row in rows)
        return states

    def get_by_ids(self, photo_ids, *, include_exif=False):
        """Return photos for a list of IDs.

        Returns a dict mapping photo_id -> Row for efficient lookup. Large
        id lists are chunked so the IN-clause stays under SQLite's
        bound-parameter cap (999 on legacy builds, 32766 modern).
        """
        if not photo_ids:
            return {}
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"SELECT {self.photo_cols}{', exif_data' if include_exif else ''} "
                f"FROM photos WHERE id IN ({placeholders})",
                list(chunk),
            ).fetchall()
            for row in rows:
                result[row["id"]] = row
        return result

    def scan_thumbnail_rows(self, photo_ids):
        """The scan's surviving library photos, even if their drive just went offline.

        Include the folder path in the snapshot. A later folder-health update
        must not turn a missing path into a filename relative to the process.
        """
        workspace = self.workspace_id
        columns = ", ".join(f"p.{c.strip()}" for c in self.photo_cols.split(","))
        rows = []
        for chunk in self._chunks(photo_ids):
            marks = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT {columns}, f.path AS folder_path
                    FROM photos p JOIN folders f ON f.id = p.folder_id
                    WHERE p.id IN ({marks}) AND {photo_visible_in_workspace_sql("p.id")}
                    ORDER BY p.folder_id, p.id""",
                [*chunk, workspace, workspace],
            ))
        return rows

    def publication_inputs(self, photo_ids: list[int]) -> dict[int, dict]:
        """Visible render and ranking inputs beyond the subject evidence signature."""
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, f.path AS folder_path, p.filename, p.file_hash, p.timestamp,
                           p.working_copy_path, p.companion_path, p.exif_data, p.lens, p.focal_length,
                           p.aperture, p.flag, p.rating, p.width, p.height, p.quality_score, p.subject_sharpness,
                           p.sharpness, p.subject_size, p.subject_detail_px, p.eye_x, p.eye_y, p.eye_conf, p.eye_kp_fingerprint,
                           p.mask_path, pm.path AS active_path, pm.detector_model,
                           pm.prompt_x, pm.prompt_y, pm.prompt_w, pm.prompt_h,
                           e.recipe_json, s.revision, s.status, s.fingerprint, s.adjustments
                    FROM photos p JOIN folders f ON f.id=p.folder_id
                    JOIN photo_workspace_visibility v ON v.photo_id=p.id
                    LEFT JOIN photo_masks pm ON pm.photo_id=p.id AND pm.variant=p.active_mask_variant
                    LEFT JOIN photo_edit_recipes e ON e.photo_id=p.id
                    LEFT JOIN edit_suggestions s ON s.photo_id=p.id
                    WHERE v.workspace_id=? AND p.id IN ({placeholders})""",
                [self.workspace_id, *chunk],
            )
            result.update({row["id"]: dict(row) for row in rows})
        return result

    def review_rows(self, photo_ids: list[int]) -> dict[int, dict]:
        """Visible catalog fields only. Never resolve paths or inspect originals."""
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, p.folder_id, f.path AS folder_path, p.filename,
                           p.file_size, p.file_mtime, p.timestamp, p.file_hash,
                           p.working_copy_path, p.flag, p.rating, p.latitude, p.longitude,
                           g.latitude AS reviewed_latitude, g.longitude AS reviewed_longitude,
                           p.width, p.height, p.sharpness, p.subject_sharpness, p.subject_size,
                           p.subject_detail_px, p.quality_score
                    FROM photos p JOIN folders f ON f.id=p.folder_id
                    JOIN photo_workspace_visibility v ON v.photo_id=p.id
                    LEFT JOIN reviewed_gps g ON g.photo_id=p.id
                    WHERE v.workspace_id=? AND p.id IN ({placeholders})""",
                [self.workspace_id, *chunk],
            )
            result.update({row["id"]: dict(row) for row in rows})
        return result

    def get_folder_statuses(self, photo_ids):
        """Return ``{photo_id: folder_status}`` for the requested photos."""
        if not photo_ids:
            return {}
        result = {}
        for chunk in self._chunks(list(dict.fromkeys(photo_ids))):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, f.status
                    FROM photos p
                    JOIN folders f ON f.id = p.folder_id
                    WHERE p.id IN ({placeholders})""",
                list(chunk),
            ).fetchall()
            result.update({row["id"]: row["status"] for row in rows})
        return result

    def get_with_folder_path(self, photo_id):
        """One photo's whole row plus its folder's ``folder_path``, or None.

        ``SELECT p.*``, so the row carries the embedding BLOBs too.
        """
        return self.conn.execute(
            """SELECT p.*, f.path as folder_path FROM photos p
               JOIN folders f ON f.id = p.folder_id WHERE p.id = ?""",
            (photo_id,),
        ).fetchone()

    def file_in_workspace(self, photo_id, workspace_id):
        """``filename`` and ``folder_path`` of one photo ``workspace_id`` can see, or None.

        ``workspace_id`` is explicit, so ``None`` matches no row rather than
        raising.
        """
        return self.conn.execute(
            """SELECT p.filename, f.path AS folder_path
               FROM photos p
               JOIN folders f ON p.folder_id = f.id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               WHERE p.id = ? AND wf.workspace_id = ?""",
            (photo_id, workspace_id),
        ).fetchone()

    def best_batch_rows_by_ids(self, photo_ids):
        """Best Batch rows for the named photos the library can see in online folders.

        Rows carry ``id``, ``folder_id``, ``filename``, ``extension``,
        ``timestamp``, ``flag``, ``rating``, ``quality_score`` and
        ``sharpness``, in no particular order. Photos in folders that are not
        ``'ok'``/``'partial'`` are absent. The caller restores selection order
        after collecting all chunks, before scoring the group together.
        """
        result = []
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            result.extend(self.conn.execute(
                f"""SELECT p.id, p.folder_id, p.filename, p.extension, p.timestamp,
                          p.flag, p.rating, p.quality_score, p.sharpness
                   FROM photos p
                   JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                   JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
                   WHERE wf.workspace_id = ? AND p.id IN ({placeholders})""",
                (self.workspace_id, *chunk),
            ))
        return result

    def best_batch_sequence_rows(self, folder_id, filename_prefix):
        """Best Batch rows of one folder whose filename starts with ``filename_prefix``.

        Same columns and workspace/online-folder scope as
        ``best_batch_rows_by_ids``, ordered by filename then id. The caller
        narrows to the frames that share the seed's digit width and extension.
        """
        return self.conn.execute(
            """SELECT p.id, p.folder_id, p.filename, p.extension, p.timestamp,
                      p.flag, p.rating, p.quality_score, p.sharpness
               FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
               WHERE wf.workspace_id = ? AND p.folder_id = ? AND p.filename LIKE ?
               ORDER BY p.filename ASC, p.id ASC""",
            (self.workspace_id, folder_id, f"{filename_prefix}%"),
        ).fetchall()

    def best_batch_folder_rows(self, folder_id):
        """Best Batch rows of one folder in capture-time order (untimed last).

        Same columns and scope as ``best_batch_rows_by_ids``. Serves the
        capture-time fallback of ``best_batch_scope`` and the folder burst
        listing, which re-sorts by filename sequence itself.
        """
        sql = """SELECT p.id, p.folder_id, p.filename, p.extension, p.timestamp,
                        p.flag, p.rating, p.quality_score, p.sharpness
                 FROM photos p
                 JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                 JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
                 WHERE wf.workspace_id = ? AND p.folder_id = ?
                 ORDER BY p.timestamp IS NULL, p.timestamp ASC, p.filename ASC, p.id ASC"""
        return self.conn.execute(sql, (self.workspace_id, folder_id)).fetchall()

    def count_folder_photos(self, folder_id):
        """How many photos of one folder the library sees in an online folder."""
        return self.conn.execute(
            """SELECT COUNT(*) FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
               WHERE wf.workspace_id = ? AND p.folder_id = ?""",
            (self.workspace_id, folder_id),
        ).fetchone()[0]

    def analysis_evidence_rows(self, photo_ids, min_conf):
        """``{photo_id: Row}`` of the analysis state the burst evidence pack reports.

        Each row carries ``id``, ``has_mask``, ``has_quality``, ``has_eye``
        (0/1 for ``mask_path``, ``subject_tenengrad`` and ``eye_tenengrad``
        being set; ``has_quality`` is 0 when the mask covers no pixels, whose
        measurements describe nothing), ``crop_complete``, ``subject_size`` and
        ``detection_count``: the photo's animal boxes from a real detector
        (not the ``full-image`` fallback) at or above ``min_conf``. Not
        library-scoped; callers pass ids they have already resolved.
        """
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id,
                           (p.mask_path IS NOT NULL) AS has_mask,
                           (SELECT pm.variant FROM photo_masks pm
                             WHERE pm.photo_id = p.id
                               AND pm.variant = p.active_mask_variant
                               AND pm.path = p.mask_path LIMIT 1) AS mask_variant,
                           (p.subject_tenengrad IS NOT NULL
                            AND NOT {EMPTY_ACTIVE_MASK_SQL}) AS has_quality,
                           (p.eye_tenengrad IS NOT NULL) AS has_eye,
                           p.crop_complete, p.subject_size,
                           (SELECT COUNT(*) FROM detections d
                             WHERE d.photo_id = p.id
                               AND d.category = 'animal'
                               AND d.detector_model != 'full-image'
                               AND {retained_region_sql('d')}) AS detection_count
                      FROM photos p WHERE p.id IN ({placeholders})""",
                (min_conf, *chunk),
            ).fetchall()
            result.update({r["id"]: r for r in rows})
        return result

    def flags_ratings_and_eyes(self, photo_ids):
        """``{photo_id: Row}`` with ``id``, ``flag``, ``rating`` and the eye fields.

        The eye fields are ``eye_x``, ``eye_y``, ``eye_conf`` and
        ``eye_tenengrad``. Ids with no photo row are absent.
        """
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT id, flag, rating,
                           eye_x, eye_y, eye_conf, eye_tenengrad
                      FROM photos WHERE id IN ({placeholders})""",
                chunk,
            ).fetchall()
            result.update({r["id"]: r for r in rows})
        return result

    def in_workspace_folders(self, folder_ids, workspace_id):
        """Rows (``id``, ``folder_id``, ``filename``) of the library's photos in ``folder_ids``.

        Visibility is ``photo_workspace_visibility`` (folder links plus
        photo-only grants). Rows come one ``IN`` chunk at a time, in the
        order of ``folder_ids``' chunks; no ORDER BY within a chunk.
        """
        photos = []
        for chunk in self._chunks(folder_ids):
            marks = ",".join("?" for _ in chunk)
            photos.extend(self.conn.execute(
                f"SELECT p.id, p.folder_id, p.filename FROM photos p "
                f"JOIN photo_workspace_visibility pv ON pv.photo_id = p.id "
                f"WHERE p.folder_id IN ({marks}) AND pv.workspace_id = ?",
                [*chunk, workspace_id],
            ))
        return photos

    def in_missing_folders(self, photo_ids):
        """Rows (``id``, ``folder_path``) of the given photos whose folder is marked missing.

        Missing is any folder status other than ``ok`` or ``partial``, the
        test the collection queries apply when they leave such photos out.
        """
        rows = []
        for chunk in self._chunks(list(photo_ids)):
            marks = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"SELECT p.id, f.path AS folder_path FROM photos p "
                f"JOIN folders f ON f.id = p.folder_id "
                f"WHERE p.id IN ({marks}) "
                f"AND (f.status IS NULL OR f.status NOT IN ('ok', 'partial'))",
                chunk,
            ))
        return rows

    def count(self):
        """Return photo count for the library.

        Filters out photos whose folder is flagged ``'missing'`` so callers
        like browse/cull/move see only photos they can actually act on. For
        a total inventory that survives an unmounted drive (e.g. the
        dashboard's headline number), use ``count_in_workspace``.
        """
        return self.conn.execute(
            """SELECT COUNT(*) FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
               WHERE wf.workspace_id = ?""",
            (self.workspace_id,),
        ).fetchone()[0]

    def count_in_workspace(self):
        """Return total photo count for the library, including
        photos in folders flagged ``'missing'``.

        The dashboard wants this number — when a drive unmounts, the photos
        are still part of the library's inventory, just temporarily
        inaccessible. Falling back to ``count`` (which filters out
        missing folders) makes the dashboard say "0 photos" for an
        established workspace, hiding the fact that the data is fine and
        only the volume is offline.
        """
        return self.conn.execute(
            """SELECT COUNT(*) FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               WHERE wf.workspace_id = ?""",
            (self.workspace_id,),
        ).fetchone()[0]

    def count_all(self):
        """Return the number of photo rows in the catalog, every workspace's."""
        return self.conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0]

    def by_paths(self, paths):
        """Return {abs_path: photo_id} for any of ``paths`` already in DB.

        Photos are global (not library-scoped), so the import-mode plan
        can ask "do these files already exist in Vireo?" without caring
        which workspace owns the folder. Paths missing from the result are
        genuinely new and the next pipeline run will create photo rows for
        them — that's what makes "Will run (N)" honest in import mode.

        Splits the input by directory so the SQL stays a single
        ``WHERE f.path = ? AND p.filename IN (...)`` per directory and
        respects SQLite's parameter cap.
        """
        if not paths:
            return {}
        by_dir = {}
        for p in paths:
            by_dir.setdefault(os.path.dirname(p), {}).setdefault(
                os.path.basename(p), []
            ).append(p)

        out = {}
        BATCH = 800  # leave headroom under SQLite's default 999-param cap
        for dir_path, originals_by_name in by_dir.items():
            fnames = list(originals_by_name)
            for i in range(0, len(fnames), BATCH):
                chunk = fnames[i:i + BATCH]
                placeholders = ",".join("?" for _ in chunk)
                rows = self.conn.execute(
                    f"""SELECT p.id, p.filename
                        FROM photos p
                        JOIN folders f ON f.id = p.folder_id
                        WHERE f.path = ? AND p.filename IN ({placeholders})""",
                    (dir_path, *chunk),
                ).fetchall()
                for r in rows:
                    for original_path in originals_by_name.get(r["filename"], []):
                        out[original_path] = r["id"]
        return out

    def ids_at_paths(self, paths):
        """Ids of the photos stored at ``paths``, in one join.

        The (directory, filename) pairs go through a temp table rather than
        bound parameters, so any number of paths is one statement. A path
        listed twice yields its id twice. The temp-table insert opens a
        transaction on the connection that this method does not end.
        """
        self.conn.execute(
            "CREATE TEMP TABLE IF NOT EXISTS _imported_paths (dirpath TEXT, fname TEXT)"
        )
        self.conn.execute("DELETE FROM _imported_paths")
        self.conn.executemany(
            "INSERT INTO _imported_paths (dirpath, fname) VALUES (?, ?)",
            [(os.path.dirname(p), os.path.basename(p)) for p in paths],
        )
        rows = self.conn.execute(
            """SELECT p.id FROM photos p
               JOIN folders f ON p.folder_id = f.id
               JOIN _imported_paths ip ON f.path = ip.dirpath
                                       AND p.filename = ip.fname"""
        ).fetchall()
        photo_ids = [r["id"] for r in rows]
        self.conn.execute("DROP TABLE IF EXISTS _imported_paths")
        return photo_ids

    def ids_in_folders(self, folder_ids):
        """Ids of every photo whose folder is one of ``folder_ids``."""
        ids = []
        for chunk in self._chunks(folder_ids):
            placeholders = ",".join("?" for _ in chunk)
            ids.extend(row["id"] for row in self.conn.execute(
                f"SELECT id FROM photos WHERE folder_id IN ({placeholders})",
                list(chunk),
            ))
        return ids

    # -- library-scoped listing -------------------------------------------

    def get_calendar_data(
        self,
        year,
        folder_id=None,
        collection_id=None,
        rules=None,
    ):
        """Return daily photo counts for a given year, scoped to library.

        Metadata filtering arrives exclusively as a universal-filter ``rules``
        tree (the legacy per-field params were removed in Phase 5 once the
        filter bar became the only caller).
        """
        ws = self.workspace_id
        conditions = ["wf.workspace_id = ?", "p.timestamp IS NOT NULL",
                      "substr(p.timestamp, 1, 4) = ?"]
        join_params = []
        where_params = [ws, str(year)]
        if rules is not None:
            r_folder_join, r_join_clause, r_where, r_params = (
                self.build_query_from_rules(rules)
            )
            conditions.append(
                "p.id IN (SELECT DISTINCT p.id FROM photos p "
                f"{r_folder_join} {r_join_clause} {r_where})"
            )
            where_params.extend(r_params)

        # Dashboard-scoped collection Browse composes the collection with the
        # active rules/folder — the calendar must match the grid, so restrict
        # counts to photos in the collection (same subquery shape as
        # get_browse_summary). Match get_photos / _append_collection_restriction:
        # raise on a missing/invalid collection instead of silently returning
        # unfiltered workspace data (which would mislead users into thinking
        # the collection contains those photos).
        if collection_id is not None:
            parts = self._build_collection_query(collection_id)
            if parts is None:
                raise ValueError("collection not found in the library")
            coll_folder_join, coll_join_clause, coll_where, coll_params = parts
            coll_subquery = (
                f"SELECT DISTINCT p.id FROM photos p "
                f"{coll_folder_join} {coll_join_clause} {coll_where}"
            )
            conditions.append(f"p.id IN ({coll_subquery})")
            where_params.extend(coll_params)

        join_clause = ("JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
                       "\nJOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')")

        if folder_id is not None:
            subtree = self.get_folder_subtree_ids(folder_id)
            placeholders = ",".join("?" for _ in subtree)
            conditions.append(f"p.folder_id IN ({placeholders})")
            where_params.extend(subtree)

        params = join_params + where_params

        where = "WHERE " + " AND ".join(conditions)

        rows = self.conn.execute(
            f"""SELECT substr(p.timestamp, 1, 10) as day, COUNT(DISTINCT p.id) as count
            FROM photos p {join_clause} {where}
            GROUP BY day ORDER BY day""",
            params,
        ).fetchall()

        days = {r["day"]: r["count"] for r in rows}

        # Year bounds from all library photos (unfiltered)
        bounds = self.conn.execute(
            """SELECT MIN(substr(p.timestamp, 1, 4)) as min_y,
                      MAX(substr(p.timestamp, 1, 4)) as max_y
            FROM photos p
            JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
            JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
            WHERE wf.workspace_id = ? AND p.timestamp IS NOT NULL""",
            (ws,),
        ).fetchone()

        return {
            "year": year,
            "days": days,
            "min_year": int(bounds["min_y"]) if bounds["min_y"] else year,
            "max_year": int(bounds["max_y"]) if bounds["max_y"] else year,
        }

    def list_page(
        self,
        folder_id=None,
        collection_id=None,
        page=1,
        per_page=50,
        sort="date",
        rating_min=None,
        date_from=None,
        date_to=None,
        keyword=None,
        keyword_match_case=False,
        keyword_whole_word=False,
        color_label=None,
        flag=None,
        location_status=None,
    ):
        """Return one page of the library's filtered photo list."""
        conditions = ["wf.workspace_id = ?"]
        where_params = [self.workspace_id]
        join_params = []

        if folder_id is not None:
            subtree = self.get_folder_subtree_ids(folder_id)
            placeholders = ",".join("?" for _ in subtree)
            conditions.append(f"p.folder_id IN ({placeholders})")
            where_params.extend(subtree)
        if collection_id is not None:
            parts = self._build_collection_query(collection_id)
            if parts is None:
                raise ValueError("collection not found in the library")
            coll_folder_join, coll_join_clause, coll_where, coll_params = parts
            coll_subquery = (
                "SELECT DISTINCT p.id FROM photos p "
                f"{coll_folder_join} {coll_join_clause} {coll_where}"
            )
            conditions.append(f"p.id IN ({coll_subquery})")
            where_params.extend(coll_params)
        if rating_min is not None:
            conditions.append("p.rating >= ?")
            where_params.append(rating_min)
        if date_from is not None:
            conditions.append("p.timestamp >= ?")
            where_params.append(date_from)
        if date_to is not None:
            conditions.append("p.timestamp <= ?")
            where_params.append(self.inclusive_date_to(date_to))
        if flag is not None:
            conditions.append("COALESCE(p.flag, 'none') = ?")
            where_params.append(flag)
        append_location_status_filter(conditions, location_status)

        join_clause = ("JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
                       "\nJOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')")
        if keyword is not None:
            kw_clause, kw_params = self.keyword_token_clause(
                keyword,
                match_case=keyword_match_case,
                whole_word=keyword_whole_word,
            )
            if kw_clause:
                conditions.append(kw_clause)
                where_params.extend(kw_params)

        if color_label is not None:
            join_clause += "\nJOIN photo_color_labels pcl ON pcl.photo_id = p.id AND pcl.workspace_id = ?"
            join_params.append(self.workspace_id)
            conditions.append("pcl.color = ?")
            where_params.append(color_label)

        # join_params must precede where_params because JOIN placeholders appear
        # in the SQL before the WHERE placeholders.
        params = join_params + where_params

        where = "WHERE " + " AND ".join(conditions)

        order, order_params = self._photo_sort_clause(sort)

        page = max(1, page)
        offset = (page - 1) * per_page
        params.extend(order_params)
        params.extend([per_page, offset])

        pcols = ", ".join(f"p.{c.strip()}" for c in self.photo_cols.split(","))
        distinct = "DISTINCT " if keyword is not None else ""
        query = f"""
            SELECT {distinct}{pcols} FROM photos p
            {join_clause}
            {where}
            ORDER BY {order}
            LIMIT ? OFFSET ?
        """
        return self.conn.execute(query, params).fetchall()

    def get_ids(
        self,
        folder_id=None,
        collection_id=None,
        sort="date",
        rating_min=None,
        date_from=None,
        date_to=None,
        keyword=None,
        keyword_match_case=False,
        keyword_whole_word=False,
        color_label=None,
        flag=None,
        location_status=None,
    ):
        """Return every filtered photo id in the library, in sort order."""
        conditions = ["wf.workspace_id = ?"]
        where_params = [self.workspace_id]
        join_params = []

        if folder_id is not None:
            subtree = self.get_folder_subtree_ids(folder_id)
            placeholders = ",".join("?" for _ in subtree)
            conditions.append(f"p.folder_id IN ({placeholders})")
            where_params.extend(subtree)
        if collection_id is not None:
            parts = self._build_collection_query(collection_id)
            if parts is None:
                raise ValueError("collection not found in the library")
            coll_folder_join, coll_join_clause, coll_where, coll_params = parts
            coll_subquery = (
                "SELECT DISTINCT p.id FROM photos p "
                f"{coll_folder_join} {coll_join_clause} {coll_where}"
            )
            conditions.append(f"p.id IN ({coll_subquery})")
            where_params.extend(coll_params)
        if rating_min is not None:
            conditions.append("p.rating >= ?")
            where_params.append(rating_min)
        if date_from is not None:
            conditions.append("p.timestamp >= ?")
            where_params.append(date_from)
        if date_to is not None:
            conditions.append("p.timestamp <= ?")
            where_params.append(self.inclusive_date_to(date_to))
        if flag is not None:
            conditions.append("COALESCE(p.flag, 'none') = ?")
            where_params.append(flag)
        append_location_status_filter(conditions, location_status)

        join_clause = ("JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
                       "\nJOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')")
        if keyword is not None:
            kw_clause, kw_params = self.keyword_token_clause(
                keyword,
                match_case=keyword_match_case,
                whole_word=keyword_whole_word,
            )
            if kw_clause:
                conditions.append(kw_clause)
                where_params.extend(kw_params)

        if color_label is not None:
            join_clause += "\nJOIN photo_color_labels pcl ON pcl.photo_id = p.id AND pcl.workspace_id = ?"
            join_params.append(self.workspace_id)
            conditions.append("pcl.color = ?")
            where_params.append(color_label)

        params = join_params + where_params
        where = "WHERE " + " AND ".join(conditions)

        order, order_params = self._photo_sort_clause(sort)
        params = params + order_params
        distinct = "DISTINCT " if keyword is not None else ""
        query = f"""
            SELECT {distinct}p.id FROM photos p
            {join_clause}
            {where}
            ORDER BY {order}
        """
        return [row["id"] for row in self.conn.execute(query, params).fetchall()]

    def get_position(
        self,
        photo_id,
        folder_id=None,
        collection_id=None,
        sort="date",
    ):
        """Return a photo's zero-based position, or None when not listed."""
        conditions = ["wf.workspace_id = ?"]
        params = [self.workspace_id]

        if folder_id is not None:
            subtree = self.get_folder_subtree_ids(folder_id)
            placeholders = ",".join("?" for _ in subtree)
            conditions.append(f"p.folder_id IN ({placeholders})")
            params.extend(subtree)
        if collection_id is not None:
            parts = self._build_collection_query(collection_id)
            if parts is None:
                raise ValueError("collection not found in the library")
            coll_folder_join, coll_join_clause, coll_where, coll_params = parts
            coll_subquery = (
                "SELECT DISTINCT p.id FROM photos p "
                f"{coll_folder_join} {coll_join_clause} {coll_where}"
            )
            conditions.append(f"p.id IN ({coll_subquery})")
            params.extend(coll_params)

        order, order_params = self._photo_sort_clause(sort)
        where = "WHERE " + " AND ".join(conditions)
        # The ORDER BY lives inside the select list here, so its parameters
        # bind *before* the WHERE's — unlike the paged reads above, where the
        # clause trails the WHERE.
        row = self.conn.execute(
            f"""
            SELECT position
            FROM (
                SELECT p.id,
                       ROW_NUMBER() OVER (ORDER BY {order}) - 1 AS position
                FROM photos p
                JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                JOIN folders f ON f.id = p.folder_id
                    AND f.status IN ('ok', 'partial')
                {where}
            ) ordered_photos
            WHERE id = ?
            """,
            order_params + params + [photo_id],
        ).fetchone()
        return int(row["position"]) if row is not None else None

    def count_filtered(
        self,
        folder_id=None,
        collection_id=None,
        rating_min=None,
        date_from=None,
        date_to=None,
        keyword=None,
        keyword_match_case=False,
        keyword_whole_word=False,
        color_label=None,
        flag=None,
        location_status=None,
    ):
        """Return how many library photos match the filters."""
        conditions = ["wf.workspace_id = ?"]
        where_params = [self.workspace_id]
        join_params = []

        if folder_id is not None:
            subtree = self.get_folder_subtree_ids(folder_id)
            placeholders = ",".join("?" for _ in subtree)
            conditions.append(f"p.folder_id IN ({placeholders})")
            where_params.extend(subtree)
        if collection_id is not None:
            parts = self._build_collection_query(collection_id)
            if parts is None:
                raise ValueError("collection not found in the library")
            coll_folder_join, coll_join_clause, coll_where, coll_params = parts
            coll_subquery = (
                "SELECT DISTINCT p.id FROM photos p "
                f"{coll_folder_join} {coll_join_clause} {coll_where}"
            )
            conditions.append(f"p.id IN ({coll_subquery})")
            where_params.extend(coll_params)
        if rating_min is not None:
            conditions.append("p.rating >= ?")
            where_params.append(rating_min)
        if date_from is not None:
            conditions.append("p.timestamp >= ?")
            where_params.append(date_from)
        if date_to is not None:
            conditions.append("p.timestamp <= ?")
            where_params.append(self.inclusive_date_to(date_to))
        if flag is not None:
            conditions.append("COALESCE(p.flag, 'none') = ?")
            where_params.append(flag)
        append_location_status_filter(conditions, location_status)

        join_clause = ("JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
                       "\nJOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')")
        if keyword is not None:
            kw_clause, kw_params = self.keyword_token_clause(
                keyword,
                match_case=keyword_match_case,
                whole_word=keyword_whole_word,
            )
            if kw_clause:
                conditions.append(kw_clause)
                where_params.extend(kw_params)

        if color_label is not None:
            join_clause += "\nJOIN photo_color_labels pcl ON pcl.photo_id = p.id AND pcl.workspace_id = ?"
            join_params.append(self.workspace_id)
            conditions.append("pcl.color = ?")
            where_params.append(color_label)

        # join_params must precede where_params because JOIN placeholders appear
        # in the SQL before the WHERE placeholders.
        params = join_params + where_params

        where = "WHERE " + " AND ".join(conditions)

        query = f"""
            SELECT COUNT(DISTINCT p.id) FROM photos p
            {join_clause}
            {where}
        """
        return self.conn.execute(query, params).fetchone()[0]

    @staticmethod
    def _browse_summary_scope(
        ws, folder_id, collection_id, rules, get_folder_subtree_ids,
        build_collection_query, build_query_from_rules,
    ):
        """``(conditions, join_params, where_params)`` for the summary's photo set."""
        # Build shared filter conditions. Metadata filtering arrives
        # exclusively as a universal-filter ``rules`` tree (legacy per-field
        # params removed in Phase 5).
        conditions = ["wf.workspace_id = ?"]
        join_params = []
        where_params = [ws]
        if folder_id is not None:
            subtree = get_folder_subtree_ids(folder_id)
            placeholders = ",".join("?" for _ in subtree)
            conditions.append(f"p.folder_id IN ({placeholders})")
            where_params.extend(subtree)

        # When browsing a collection, restrict photos to those matching the
        # collection's rules by using a subquery from _build_collection_query.
        # Match get_photos / _append_collection_restriction: raise on a
        # missing/invalid collection instead of silently returning unfiltered
        # workspace numbers (which would mislead users into thinking the
        # collection contains those photos).
        if collection_id is not None:
            parts = build_collection_query(collection_id)
            if parts is None:
                raise ValueError("collection not found in the library")
            coll_folder_join, coll_join_clause, coll_where, coll_params = parts
            # Build a subquery that returns the photo IDs in this collection.
            # Use alias "p" to match the alias expected by _build_collection_query;
            # the subquery is wrapped in parentheses so "p" is scoped to it and
            # does not conflict with the outer query's "p" alias.
            coll_subquery = (
                f"SELECT DISTINCT p.id FROM photos p "
                f"{coll_folder_join} {coll_join_clause} {coll_where}"
            )
            conditions.append(f"p.id IN ({coll_subquery})")
            where_params.extend(coll_params)

        if rules is not None:
            r_folder_join, r_join_clause, r_where, r_params = (
                build_query_from_rules(rules)
            )
            rules_subquery = (
                f"SELECT DISTINCT p.id FROM photos p "
                f"{r_folder_join} {r_join_clause} {r_where}"
            )
            conditions.append(f"p.id IN ({rules_subquery})")
            where_params.extend(r_params)
        return conditions, join_params, where_params

    def get_browse_summary(
        self,
        folder_id=None,
        collection_id=None,
        rules=None,
        *,
        detector_confidence,
    ):
        """Return the browse panel's totals, classified count, top species
        and folder breakdown.

        ``detector_confidence()`` returns the library's detector floor; it
        is called when the filtered photo set is ready.
        """
        ws = self.workspace_id

        conditions, join_params, where_params = self._browse_summary_scope(
            ws, folder_id, collection_id, rules, self.get_folder_subtree_ids,
            self._build_collection_query, self.build_query_from_rules,
        )

        join_clause = ("JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
                       "\nJOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')")
        # join_params must precede where_params because JOIN placeholders appear
        # in the SQL before the WHERE placeholders.
        params = join_params + where_params

        where = "WHERE " + " AND ".join(conditions)

        # Every aggregate below describes the same filtered set, and a
        # metadata search is by far the costliest part of computing it, so
        # the matching ids are materialized once. The TEMP table lives on
        # this request's connection and is dropped before returning. The
        # caller runs this inside ``with db.transaction(join=True):`` so all
        # four aggregates read one snapshot without committing a caller's
        # open transaction (as the pipeline's scope staging does).
        try:
            self.conn.execute("DROP TABLE IF EXISTS temp._browse_summary_ids")
            self.conn.execute(
                "CREATE TEMP TABLE _browse_summary_ids (id INTEGER PRIMARY KEY)"
            )
            self.conn.execute(
                "INSERT INTO _browse_summary_ids (id) "
                f"SELECT DISTINCT p.id FROM photos p {join_clause} {where}",
                params,
            )
            summary = self._browse_summary_aggregates(ws, detector_confidence)
        finally:
            self.conn.execute("DROP TABLE IF EXISTS temp._browse_summary_ids")
        unfiltered = folder_id is None and collection_id is None and rules is None
        total = summary["filtered_total"] if unfiltered else self.count()
        return {"total": total, **summary}

    def library_analysis(self, rel, detector_confidence):
        """Use the exact Library membership, including individually granted photos."""
        self.conn.execute("CREATE TEMP TABLE _browse_summary_ids (id INTEGER PRIMARY KEY)")
        try:
            self.conn.execute(
                f"INSERT INTO _browse_summary_ids SELECT p.id FROM photos p "
                f"JOIN folders f ON f.id=p.folder_id WHERE f.status IN ('ok','partial') AND p.id IN ({rel.sql})",
                rel.params,
            )
            return self._browse_summary_aggregates(self.workspace_id, lambda: detector_confidence)
        finally:
            self.conn.execute("DROP TABLE temp._browse_summary_ids")
    def _browse_summary_aggregates(self, ws, detector_confidence):
        """The Browse summary's aggregates over ``temp._browse_summary_ids``."""
        filtered_total = self.conn.execute(
            "SELECT COUNT(*) FROM _browse_summary_ids"
        ).fetchone()[0]

        # Classified vs unclassified (within filter).  Detections and
        # predictions are global; workspace scoping comes from the filtered
        # ids and the detector_confidence read-time threshold.
        min_conf = detector_confidence()
        classified = self.conn.execute(
            f"""SELECT COUNT(*) FROM _browse_summary_ids s
               WHERE EXISTS (
                   SELECT 1 FROM detections det
                   WHERE det.photo_id = s.id AND {retained_region_sql('det')}
                     AND EXISTS (SELECT 1 FROM predictions pred WHERE pred.detection_id = det.id))""",
            (min_conf,),
        ).fetchone()[0]

        # Top species (within filter).  Review status is library-scoped via
        # prediction_review; absent rows are treated as 'pending' (which is
        # included — we only want to exclude 'rejected' reviews).
        # Pin to the most recent labels_fingerprint per
        # (detection, classifier_model) so a workspace that rotated label
        # sets doesn't have stale higher-confidence rows from an old
        # fingerprint dominating the top-species ranking.
        # The ranking is computed per photo, so limiting it to the filtered
        # ids changes no rank; without the limit it ranks every prediction
        # in the catalog before the join discards the photos out of scope.
        top_species = self.conn.execute(
            f"""WITH best_pred AS (
                    {TOP_SPECIES_RANKING_SQL}
                    AND det.photo_id IN (SELECT id FROM _browse_summary_ids)
                )
                SELECT bp.species, COUNT(DISTINCT s.id) as count
                FROM _browse_summary_ids s
                JOIN best_pred bp ON bp.photo_id = s.id AND bp.rn = 1
                GROUP BY bp.species
                ORDER BY count DESC, bp.species COLLATE NOCASE""",
            (ws, min_conf),
        ).fetchall()

        # Folder breakdown (within filter)
        folder_counts = self.conn.execute(
            """SELECT f.id as folder_id, f.name, COUNT(*) as count
                FROM _browse_summary_ids s
                JOIN photos p ON p.id = s.id
                JOIN folders f ON f.id = p.folder_id
                GROUP BY f.id
                ORDER BY count DESC"""
        ).fetchall()

        return {
            "filtered_total": filtered_total,
            "classified": classified,
            "unclassified": filtered_total - classified,
            "top_species": [{"species": r["species"], "count": r["count"]} for r in top_species],
            "folder_counts": [{"folder_id": r["folder_id"], "name": r["name"], "count": r["count"]} for r in folder_counts],
            "analysis": self._browse_analysis_coverage(min_conf),
        }

    def _browse_analysis_coverage(self, min_conf):
        """Recorded runs and results over this request's filtered TEMP ids.

        A consistent run follows the existing model-run cache gate: an empty
        result or at least one remaining detection for the recorded model.
        Qualifying animal boxes are a separate, threshold-dependent metric.
        """
        row = self.conn.execute(
            f"""SELECT
                 SUM(EXISTS (
                     SELECT 1 FROM detections det
                      WHERE det.photo_id = s.id AND det.category = 'animal'
                        AND det.detector_model != 'full-image'
                        AND {retained_region_sql('det')})) AS with_detection,
                 SUM(EXISTS (
                     SELECT 1 FROM detector_runs dr
                      WHERE dr.photo_id = s.id AND dr.detector_model != 'full-image'
                        AND (dr.box_count = 0 OR EXISTS (
                            SELECT 1 FROM detections d
                             WHERE d.photo_id = dr.photo_id
                               AND d.detector_model = dr.detector_model)))) AS with_detection_run,
                 SUM(p.subject_tenengrad IS NOT NULL) AS with_quality,
                 SUM(p.eye_tenengrad IS NOT NULL) AS with_eye,
                 SUM(p.miss_computed_at IS NOT NULL) AS with_misses
               FROM _browse_summary_ids s JOIN photos p ON p.id = s.id""",
            (min_conf,),
        ).fetchone()
        return {key: int(row[key] or 0) for key in (
            "with_detection", "with_detection_run", "with_quality", "with_eye", "with_misses",
        )}

    # -- companions and deletion ---------------------------------------------

    def count_with_companions(self, photo_ids):
        """How many of ``photo_ids`` carry a companion file in the
        library.

        The delete dialog offers "Also delete N companion files" off this
        number, and the browser cannot compute it: a Browse selection can
        hold photos it has never loaded — every frame of a collapsed stack,
        or a Select-all that reaches past the loaded page — and a count taken
        over only the loaded ones hides the checkbox, so a disk delete leaves
        the companions of the rest behind. Counted here, where every row is
        known. Chunked for the same reason as ``resolve_for_delete``:
        callers pass whole selections.

        Ids whose folder is not visible in the library do not count:
        this endpoint sits next to ``/api/photos/by-ids``, which explicitly
        scopes its ids to the caller's workspace, and metadata about other
        workspaces' photos must not leak here either.
        """
        total = 0
        ws_id = self.workspace_id
        for chunk in self._chunks(list(dict.fromkeys(photo_ids or []))):
            placeholders = ",".join("?" for _ in chunk)
            row = self.conn.execute(
                f"SELECT COUNT(*) AS n FROM photos p "
                f"JOIN photo_workspace_visibility wf ON wf.photo_id = p.id "
                f"WHERE p.id IN ({placeholders}) "
                f"AND wf.workspace_id = ? "
                f"AND NULLIF(p.companion_path, '') IS NOT NULL",
                list(chunk) + [ws_id],
            ).fetchone()
            total += int(row["n"] or 0)
        return total

    def resolve_for_delete(self, photo_ids, include_companions=False):
        """Resolve photo ids to the rows and paths a delete would remove.

        This is intentionally read-only. Disk-delete callers use it to move
        originals to Trash *before* deleting their catalog rows, so a failed
        filesystem operation leaves the photo visible and retryable in Vireo.

        Returns a dict with ``ids``, ``files``, and the private ``_rows`` used
        by ``catalog_deletion.delete_photos``. ``files`` retains the long-standing cleanup
        shape and additionally includes ``folder_id`` for callers that need to
        group related paths.
        """
        if not photo_ids:
            return {"ids": [], "files": [], "_rows": []}

        # Resolve to actual existing photos. Chunked — callers like
        # /api/audit/remove-missing pass arbitrarily large id lists straight
        # from the request body.
        rows = []
        for chunk in self._chunks(list(dict.fromkeys(photo_ids))):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"SELECT p.id, p.filename, p.companion_path, p.folder_id, f.path AS folder_path "
                f"FROM photos p JOIN folders f ON p.folder_id = f.id "
                f"WHERE p.id IN ({placeholders})",
                list(chunk),
            ).fetchall())

        if not rows:
            return {"ids": [], "files": [], "_rows": []}

        # Resolve companions
        if include_companions:
            companion_ids = []
            for row in rows:
                if row["companion_path"]:
                    comp = self.conn.execute(
                        "SELECT id FROM photos WHERE folder_id = ? AND filename = ?",
                        (row["folder_id"], row["companion_path"]),
                    ).fetchone()
                    if comp and comp["id"] not in photo_ids:
                        companion_ids.append(comp["id"])
            if companion_ids:
                rows = list(rows)
                for chunk in self._chunks(dict.fromkeys(companion_ids)):
                    comp_ph = ",".join("?" for _ in chunk)
                    rows.extend(self.conn.execute(
                        f"SELECT p.id, p.filename, p.companion_path, p.folder_id, f.path AS folder_path "
                        f"FROM photos p JOIN folders f ON p.folder_id = f.id "
                        f"WHERE p.id IN ({comp_ph})",
                        list(chunk),
                    ).fetchall())

        all_ids = list({row["id"] for row in rows})

        # Collect file info before deleting
        files = [
            {
                "photo_id": row["id"],
                "folder_id": row["folder_id"],
                "folder_path": row["folder_path"],
                "filename": row["filename"],
                "companion_path": row["companion_path"],
            }
            for row in rows
        ]

        return {"ids": all_ids, "files": files, "_rows": rows}

    def _expire_drained_move_provenance(self, deleted_stems_by_folder, folder_paths):
        """Clear move provenance whose last same-stem source sibling was deleted."""
        # A moved RAW/JPEG sibling stores the source folder path as
        # provenance so another same-stem sibling can follow it to the
        # destination without tripping the sidecar collision
        # guard. Once delete_photos removes the last such sibling from
        # the source, that proof is no longer valid: a later unrelated
        # photo imported at the same path must not inherit the old
        # sidecar. Find source stems drained by this delete and expire
        # their provenance in the same transaction.
        drained_stems_by_path = {}
        for folder_id, deleted_stems in deleted_stems_by_folder.items():
            remaining_stems = {
                os.path.splitext(row["filename"])[0]
                for row in self.conn.execute(
                    "SELECT filename FROM photos WHERE folder_id = ?",
                    (folder_id,),
                )
            }
            drained = deleted_stems - remaining_stems
            if drained:
                drained_stems_by_path.setdefault(
                    folder_paths[folder_id], set()
                ).update(drained)

        stale_provenance_ids = []
        provenance_paths = list(drained_stems_by_path)
        for path_chunk in self._chunks(provenance_paths):
            path_ph = ",".join("?" for _ in path_chunk)
            for row in self.conn.execute(
                f"SELECT id, filename, last_move_source_folder_path "
                f"FROM photos WHERE last_move_source_folder_path "
                f"IN ({path_ph})",
                path_chunk,
            ):
                stem = os.path.splitext(row["filename"])[0]
                if stem in drained_stems_by_path[
                    row["last_move_source_folder_path"]
                ]:
                    stale_provenance_ids.append(row["id"])
        for stale_chunk in self._chunks(stale_provenance_ids):
            stale_ph = ",".join("?" for _ in stale_chunk)
            self.conn.execute(
                f"UPDATE photos SET "
                f"last_move_source_folder_path = NULL "
                f"WHERE id IN ({stale_ph})",
                stale_chunk,
            )

    def delete(
        self,
        all_ids,
        folder_counts,
        deleted_stems_by_folder,
        folder_paths,
        *,
        workspace_id_fn,
    ):
        """Delete the resolved photos, their dependents and stale provenance.

        Does not commit: the caller's unit of work owns the transaction, so
        a failure part-way rolls every chunk back. ``workspace_id_fn``
        supplies the catalog key inside that transaction.
        """
        # Chunk the all_ids IN-clauses. ``include_companions=True`` can double
        # the id count from the caller's input chunk (companions get merged in
        # above), so a 900-id outer chunk can reach ~1800 here — past the 999
        # SQLITE_MAX_VARIABLE_NUMBER on legacy builds. All chunked statements
        # share the same transaction, so partial-failure rollback still works.
        id_chunks = list(self._chunks(all_ids))

        # Delete associated data (non-cascading FKs)
        for chunk in id_chunks:
            ph = ",".join("?" for _ in chunk)
            self.conn.execute(f"DELETE FROM photo_keywords WHERE photo_id IN ({ph})", chunk)
            self.conn.execute(
                f"DELETE FROM photo_embedded_keyword_offered WHERE photo_id IN ({ph})",
                chunk,
            )
            self.conn.execute(f"DELETE FROM pending_changes WHERE photo_id IN ({ph})", chunk)
            # Deleting detections cascades to predictions via ON DELETE CASCADE
            self.conn.execute(f"DELETE FROM detections WHERE photo_id IN ({ph})", chunk)

        # The library is still resolved here so a delete
        # without one rolls back.
        workspace_id_fn()

        # Delete photos (cascades to edit_history_items, inat_submissions)
        # and take them out of every workspace's static collections.
        with photo_row_deletion(self.conn) as photo_rows:
            photo_rows.delete(dict.fromkeys(all_ids))

        self._expire_drained_move_provenance(deleted_stems_by_folder, folder_paths)

        # Update folder counts
        for fid, count in folder_counts.items():
            self.conn.execute(
                "UPDATE folders SET photo_count = photo_count - ? WHERE id = ?",
                (count, fid),
            )

    # -- quality scores ------------------------------------------------------

    def update_sharpness(self, photo_id, sharpness):
        """Set photo sharpness score (no commit)."""
        self.conn.execute(
            "UPDATE photos SET sharpness = ? WHERE id = ?", (sharpness, photo_id)
        )

    def update_quality(
        self,
        photo_id,
        subject_sharpness=None,
        subject_size=None,
        quality_score=None,
        sharpness=None,
    ):
        """Update all quality-related scores for a photo (no commit)."""
        self.conn.execute(
            """UPDATE photos SET
               subject_sharpness=?, subject_size=?, quality_score=?, sharpness=?
               WHERE id=?""",
            (
                subject_sharpness,
                subject_size,
                quality_score,
                sharpness,
                photo_id,
            ),
        )

    # -- working copy and thumbnail columns ----------------------------------

    def working_copy_path(self, photo_id):
        """The photo's ``working_copy_path``, or None (unset or unknown id)."""
        row = self.conn.execute(
            "SELECT working_copy_path FROM photos WHERE id=?",
            (photo_id,),
        ).fetchone()
        return row["working_copy_path"] if row else None

    def record_generated_original(self, photo_id, working_copy_path, *,
                                  tracked, dimensions=None):
        """Record an on-demand full-resolution render on the photo row (no commit).

        ``tracked`` stores ``working_copy_path`` and clears the eviction
        marker; untracked clears the path and marks it evicted at the source
        mtime (``-1`` without one), ignoring ``working_copy_path``.
        ``dimensions`` (``(width, height)``) also sets the photo's size.
        """
        if tracked:
            updates = [
                "working_copy_path=?",
                "working_copy_evicted_mtime=NULL",
            ]
            params = [working_copy_path]
        else:
            updates = [
                "working_copy_path=NULL",
                "working_copy_evicted_mtime=COALESCE(file_mtime, -1)",
            ]
            params = []
        if dimensions is not None:
            updates.extend(["width=?", "height=?"])
            params.extend(dimensions)
        params.append(photo_id)
        self.conn.execute(
            f"UPDATE photos SET {', '.join(updates)} WHERE id=?",
            params,
        )

    def clear_working_copy_evictions(self):
        """Make every evicted working copy eligible for backfill again (no commit).

        Clears ``working_copy_evicted_mtime`` on every evicted row, and the
        ``working_copy_failed_*`` marker on those rows where it was recorded
        against the RAW source (``'source'``) of a photo with a companion
        JPEG.
        """
        self.conn.execute(
            "UPDATE photos SET working_copy_evicted_mtime=NULL, "
            "working_copy_failed_at=CASE WHEN "
            "working_copy_failed_source='source' "
            "AND companion_path IS NOT NULL THEN NULL "
            "ELSE working_copy_failed_at END, "
            "working_copy_failed_mtime=CASE WHEN "
            "working_copy_failed_source='source' "
            "AND companion_path IS NOT NULL THEN NULL "
            "ELSE working_copy_failed_mtime END, "
            "working_copy_failed_source=CASE WHEN "
            "working_copy_failed_source='source' "
            "AND companion_path IS NOT NULL THEN NULL "
            "ELSE working_copy_failed_source END "
            "WHERE working_copy_evicted_mtime IS NOT NULL"
        )

    def set_thumb_path(self, photo_id, thumb_path):
        """Store the photo's thumbnail filename (no commit)."""
        self.conn.execute(
            "UPDATE photos SET thumb_path=? WHERE id=?",
            (thumb_path, photo_id),
        )

    def clear_all_thumb_paths(self):
        """Set every photo's ``thumb_path`` to NULL (no commit)."""
        self.conn.execute(
            "UPDATE photos SET thumb_path = NULL "
            "WHERE thumb_path IS NOT NULL"
        )

    def clear_thumb_paths(self, photo_ids):
        """Set ``thumb_path`` to NULL for ``photo_ids`` (no commit).

        Chunked with ``sql_chunks.chunked`` (900 ids per statement).
        """
        for chunk in chunked(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            self.conn.execute(
                f"UPDATE photos SET thumb_path = NULL "
                f"WHERE id IN ({placeholders})",
                chunk,
            )
