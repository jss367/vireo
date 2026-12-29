"""Library audit results and photo integrity checks.

The legacy column ``workspace_id`` stores the fixed catalog key. Each check
records one result for the library, independent of the current photo view.
Camera Clocks and GPS Jumps share the stored metadata in ``camera_clock_rows``.
Hash verdicts are written by photo ID. The calling service owns the transaction.
"""

import json
import sqlite3
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any

from repositories.photo_row_deletion import photo_row_deletion
from repositories.photo_sql import CAMERA_SERIAL_SQL, CAPTURE_TIME_STATE_SQL, CLOCK_PLACE_SQL
from repositories.prediction_review import prediction_review_join, prediction_review_status
from repositories.retained_regions import retained_region_sql
from repositories.subject_order import primary_order_sql


class AuditRepository:
    def __init__(self, conn: sqlite3.Connection,
                 workspace_id_fn: Callable[[], int], *,
                 chunk_size: int = 800) -> None:
        self.conn = conn
        self.workspace_id_fn = workspace_id_fn
        self.chunk_size = chunk_size

    # -- audit runs ----------------------------------------------------------

    def record_run(self, check_name: str, problem_count: int) -> None:
        """Record that an audit check ran now and what it found.

        Each check replaces its previous result for this library. The audit summary reads these to decide whether the
        archive can honestly be called intact.
        """
        workspace_id = self.workspace_id_fn()
        self.conn.execute(
            "INSERT OR REPLACE INTO audit_runs "
            "(workspace_id, check_name, ran_at, problem_count) "
            "VALUES (?, ?, ?, ?)",
            (workspace_id, check_name, datetime.now().isoformat(),
             int(problem_count)),
        )

    def get_runs(self) -> dict[str, dict[str, Any]]:
        """Return {check_name: {ran_at, problem_count}} for this library."""
        workspace_id = self.workspace_id_fn()
        rows = self.conn.execute(
            "SELECT check_name, ran_at, problem_count FROM audit_runs "
            "WHERE workspace_id = ?",
            (workspace_id,),
        ).fetchall()
        return {
            r["check_name"]: {
                "ran_at": r["ran_at"],
                "problem_count": r["problem_count"],
            }
            for r in rows
        }

    def stage_photo_checks(self) -> None:
        """Freeze eligible identities before the first check on the job's private connection."""
        self.conn.execute("""
            CREATE TEMP TABLE audit_scope AS
            SELECT p.id, p.folder_id, p.filename FROM photo_workspace_visibility v
            JOIN photos p ON p.id=v.photo_id JOIN folders f ON f.id=p.folder_id
            WHERE v.workspace_id=? AND f.status IN ('ok','partial')
        """, (self.workspace_id_fn(),))

    def complete_photo_checks(self, ran_at: str, unchecked: list[str]) -> None:
        """Skip unavailable folders and photos removed or replaced during the run."""
        self.conn.execute("""
            INSERT INTO photo_audit_coverage(photo_id, ran_at)
            SELECT s.id, ? FROM temp.audit_scope s
            JOIN photos p ON p.id=s.id AND p.folder_id=s.folder_id AND p.filename=s.filename
            JOIN folders f ON f.id=p.folder_id
            WHERE f.status IN ('ok','partial') AND f.path NOT IN (SELECT value FROM json_each(?))
            ON CONFLICT(photo_id) DO UPDATE SET ran_at=MAX(ran_at, excluded.ran_at)
        """, (ran_at, json.dumps(unchecked)))
        # A combined job can keep this connection open for hours to read originals.
        self.conn.execute("DROP TABLE temp.audit_scope")

    def save_report(self, job_id: str, review: str | None, check: str, count: int, payload: bytes) -> str:
        """Store one completed check. The runner replaces its history row at finish,
        so a cascading reference to job_history would erase the new report.
        """
        ws = self.workspace_id_fn()
        ran_at = datetime.now().isoformat()
        self.conn.execute("""
            DELETE FROM audit_reports WHERE workspace_id=? AND job_id<>?
                AND NOT EXISTS (SELECT 1 FROM job_history WHERE id=audit_reports.job_id)
        """, (ws, job_id))
        self.conn.execute("""
            INSERT OR REPLACE INTO audit_reports(workspace_id, review, job_id, check_name, ran_at, problem_count, payload)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (ws, review, job_id, check, ran_at, count, payload))
        return ran_at

    def reports(self, review: str | None, job_id: str | None = None) -> dict[str, dict[str, Any]]:
        """The most recent completed result of each check in this scope."""
        rows = self.conn.execute("""
            SELECT job_id, check_name, ran_at, problem_count FROM audit_reports
            WHERE workspace_id=? AND review IS ? AND (? IS NULL OR job_id=?)
            ORDER BY ran_at DESC
        """, (self.workspace_id_fn(), review, job_id, job_id))
        results: dict[str, dict[str, Any]] = {}
        for row in rows:
            results.setdefault(row["check_name"], dict(row))
        return results

    def action_history(self, review: str | None, last_photo_check: str) -> list[sqlite3.Row]:
        """Completion dates and measured rates, without fetching any report payloads.

        Older combined jobs finished the photo checks before verifying files.
        A single-check rerun must not advance the date of the whole group.
        """
        return self.conn.execute("""
            SELECT r.review IS ? AS same_scope, r.ran_at, r.check_name,
                   CASE WHEN json_valid(j.result) THEN json_extract(j.result, '$.audit_timing.units') END AS units,
                   CASE WHEN json_valid(j.result) THEN json_extract(j.result, '$.audit_timing.seconds') END AS seconds
            FROM audit_reports r JOIN job_history j ON j.id=r.job_id
            WHERE r.workspace_id=? AND (r.review IS NULL) = (? IS NULL)
              AND (r.check_name='integrity' OR
                   (r.check_name=? AND CASE WHEN json_valid(j.config)
                       THEN json_extract(j.config, '$.check') END IN ('photos','all')))
            ORDER BY same_scope DESC, r.ran_at DESC
        """, (review, self.workspace_id_fn(), review, last_photo_check)).fetchall()

    def report(self, review: str | None, job_id: str, check: str) -> bytes | None:
        row = self.conn.execute("""
            SELECT payload FROM audit_reports
            WHERE workspace_id=? AND review IS ? AND job_id=? AND check_name=?
        """, (self.workspace_id_fn(), review, job_id, check)).fetchone()
        return row[0] if row else None

    def file_rows(self) -> list[sqlite3.Row]:
        """Only the fields needed for a file walk, without a Browse page limit."""
        return self.conn.execute("""
            SELECT p.id, p.filename, f.path AS folder_path
            FROM photo_workspace_visibility v JOIN photos p ON p.id=v.photo_id
            JOIN folders f ON f.id=p.folder_id
            WHERE v.workspace_id=? AND f.status IN ('ok','partial')
            ORDER BY p.folder_id, p.filename
        """, (self.workspace_id_fn(),)).fetchall()

    def subject_findings(self, floor: float) -> list[dict[str, Any]]:
        """Inspect active outputs against the same retained animal the reviewer sees.

        Treats a classification as evidence only when it is not rejected in
        this library and carries the current labels fingerprint for its
        (detection, classifier_model), matching the reads Highlights and
        product surfaces use. A legacy ``photos.quality_score`` without a
        ``photo_subject_state`` row is reported as stale too, so a migrated
        catalog with no provenance for its scores cannot look clean. The saved
        per-photo floor and model define the candidate set for projected
        outputs, including weak rescues; legacy rows use the library floor.
        A score is proven only by the selected region's matching measurement;
        selecting a primary alone does not measure a legacy score.
        """
        ws = self.workspace_id_fn()
        rows = self.conn.execute(f"""
            WITH evidence AS MATERIALIZED (
                SELECT p.id, p.filename, p.quality_score, p.active_mask_variant,
                       (SELECT d.id FROM detections d WHERE d.photo_id=p.id
                        AND d.category='animal' AND d.detector_model!='full-image'
                        AND {retained_region_sql('d', floor='COALESCE(policy.min_conf, ?)')}
                        AND (policy.detector_model IS NULL OR d.detector_model IN (policy.detector_model, 'reviewer-selected'))
                        ORDER BY {primary_order_sql("d")} LIMIT 1) AS detection_id
                FROM photo_workspace_visibility v JOIN photos p ON p.id=v.photo_id
                LEFT JOIN photo_subject_state policy ON policy.photo_id=p.id
                JOIN folders f ON f.id=p.folder_id
                WHERE v.workspace_id=? AND f.status IN ('ok','partial')
            )
            SELECT e.id, e.filename, e.detection_id,
                   d.detector_model IS 'reviewer-selected' AND d.frame_id IS NULL
                       AND d.runtime_fingerprint IN ('reviewer-v1', 'reviewer-aligned-v1') AS unverified_box,
                   d.id IS NOT NULL AND NOT EXISTS (
                       SELECT 1 FROM predictions pr
                       {prediction_review_join('pr')}
                       WHERE pr.detection_id = d.id
                         AND pr.species IS NOT NULL
                         AND {prediction_review_status()} != 'rejected'
                         AND pr.labels_fingerprint = (
                             SELECT pr2.labels_fingerprint FROM predictions pr2
                             WHERE pr2.detection_id = pr.detection_id
                               AND pr2.classifier_model = pr.classifier_model
                             ORDER BY pr2.created_at DESC, pr2.id DESC LIMIT 1
                         )
                   ) AND EXISTS (
                       SELECT 1 FROM detections old
                       JOIN predictions pr ON pr.detection_id = old.id
                       {prediction_review_join('pr')}
                       WHERE old.photo_id = e.id
                         AND old.detector_model = 'full-image'
                         AND pr.species IS NOT NULL
                         AND {prediction_review_status()} != 'rejected'
                         AND pr.labels_fingerprint = (
                             SELECT pr2.labels_fingerprint FROM predictions pr2
                             WHERE pr2.detection_id = pr.detection_id
                               AND pr2.classifier_model = pr.classifier_model
                             ORDER BY pr2.created_at DESC, pr2.id DESC LIMIT 1
                         )
                   ) AS unnamed,
                   pm.photo_id IS NOT NULL AND (d.id IS NULL OR NOT (
                       pm.detector_model IS d.detector_model AND pm.prompt_x IS d.box_x
                       AND pm.prompt_y IS d.box_y AND pm.prompt_w IS d.box_w
                       AND pm.prompt_h IS d.box_h)) AS stale_mask,
                   e.quality_score IS NOT NULL AND
                       (st.photo_id IS NULL OR st.detection_id IS NOT d.id OR NOT EXISTS (
                           SELECT 1 FROM detection_subjects measured
                           WHERE measured.detection_id=d.id
                             AND measured.quality_score=e.quality_score
                       )) AS stale_score
            FROM evidence e LEFT JOIN detections d ON d.id=e.detection_id
            LEFT JOIN photo_subject_state st ON st.photo_id=e.id
            LEFT JOIN photo_masks pm ON pm.photo_id=e.id AND pm.variant=e.active_mask_variant
            WHERE unnamed OR stale_mask OR stale_score OR unverified_box ORDER BY e.id
        """, (floor, ws, ws, ws))
        return [dict(row) for row in rows]

    # -- hash integrity ------------------------------------------------------

    def get_integrity_photos(self, ids: Sequence[int] | None = None) -> list[dict[str, Any]]:
        """Return the library snapshot or refresh one verification batch before committing."""
        workspace_id = self.workspace_id_fn()
        condition = ""
        if ids is not None:
            if not ids:
                return []
            condition = " WHERE p.id IN (" + ",".join("?" for _ in ids) + ")"
        rows = self.conn.execute(
            f"""SELECT p.id, p.filename, p.file_hash, p.file_mtime,
                      p.hash_status, p.hash_checked_at, f.path AS folder_path
               FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                    AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                    AND f.status IN ('ok', 'partial')
               {condition}
               ORDER BY p.id""",
            (workspace_id, *(ids or ())),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_integrity_flagged(self) -> list[dict[str, Any]]:
        """Return library photos whose last hash check found a problem."""
        workspace_id = self.workspace_id_fn()
        rows = self.conn.execute(
            """SELECT p.id AS photo_id, p.filename, p.hash_status,
                      p.hash_checked_at, f.path AS folder_path
               FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                    AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                    AND f.status IN ('ok', 'partial')
               WHERE p.hash_status IN ('modified', 'corrupt', 'unreadable')
               ORDER BY p.hash_status, p.filename""",
            (workspace_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_integrity_stats(self) -> dict[str, int]:
        """Return hash-verification coverage for the library.

        ``unchecked`` is load-bearing for the summary banner: photos added
        after the last verify run have hash_checked_at NULL, so a green
        light can't silently cover files that were never re-hashed.
        """
        workspace_id = self.workspace_id_fn()
        row = self.conn.execute(
            """SELECT COUNT(*) AS total, SUM(p.file_size) AS file_bytes,
                      SUM(CASE WHEN p.hash_checked_at IS NOT NULL
                          THEN 1 ELSE 0 END) AS checked,
                      SUM(CASE WHEN p.hash_status IN
                          ('modified', 'corrupt', 'unreadable')
                          THEN 1 ELSE 0 END) AS flagged
               FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                    AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                    AND f.status IN ('ok', 'partial')""",
            (workspace_id,),
        ).fetchone()
        total = row["total"] or 0
        checked = row["checked"] or 0
        return {
            "total": total,
            "file_bytes": row["file_bytes"] or 0,
            "checked": checked,
            "unchecked": total - checked,
            "flagged": row["flagged"] or 0,
        }

    def update_photo_hash_check(self, photo_id: int, status: str,
                                file_hash: str | None = None,
                                clear_file_hash: bool = False) -> None:
        """Record a hash-verification verdict for one photo (no commit).

        When ``file_hash`` is given the stored baseline is replaced too
        (first-time baselining, or the user accepting an external edit).
        Set ``clear_file_hash=True`` to explicitly NULL the stored hash:
        used for zero-byte files so ``EMPTY_FILE_SHA256`` never lands in
        the ``file_hash`` column (it would otherwise collide as an exact
        duplicate of every other empty placeholder).
        """
        if clear_file_hash and file_hash is not None:
            raise ValueError(
                "clear_file_hash and file_hash are mutually exclusive"
            )
        now = datetime.now().isoformat()
        if clear_file_hash:
            self.conn.execute(
                "UPDATE photos SET hash_status = ?, hash_checked_at = ?, "
                "file_hash = NULL WHERE id = ?",
                (status, now, photo_id),
            )
        elif file_hash is not None:
            self.conn.execute(
                "UPDATE photos SET hash_status = ?, hash_checked_at = ?, "
                "file_hash = ? WHERE id = ?",
                (status, now, file_hash, photo_id),
            )
        else:
            self.conn.execute(
                "UPDATE photos SET hash_status = ?, hash_checked_at = ? "
                "WHERE id = ?",
                (status, now, photo_id),
            )

    # -- camera clocks ---------------------------------------------------------

    def camera_clock_rows(self, folder_id: int | None = None) -> list[sqlite3.Row]:
        """Each library photo's clock evidence, read from its stored metadata.

        One row per photo in a reachable folder whose metadata parses as JSON:
        ``id``, ``filename``, ``folder_id``, ``folder_path`` and the EXIF
        values the Camera Clocks check reads (capture time and its subseconds,
        recorded offsets, camera make, model and serial number, shutter count,
        GPS time and position, exposure settings), and a single location tag.
        The caller parses the values stored by ExifTool. The serial coalesces every body-identity tag
        ``services/same_shot_duplicates.py`` recognizes in either group, so
        two bodies of the same model do not merge when their serial lives in
        ``BodySerialNumber`` or ``CameraSerialNumber``.
        """
        workspace_id = self.workspace_id_fn()
        folder_filter = " AND p.folder_id = ?" if folder_id is not None else ""
        params = (workspace_id, folder_id) if folder_id is not None else (workspace_id,)
        return self.conn.execute(
            f"""SELECT p.id, p.filename, p.folder_id, f.path AS folder_path,
                      place.id AS place_id, place.name AS place_name,
                      (SELECT evidence FROM reviewed_gps WHERE photo_id=p.id) AS gps_review,
                      p.timestamp, p.file_mtime, p.file_hash,
                      {CAPTURE_TIME_STATE_SQL} AS clock_state,
                      {CLOCK_PLACE_SQL} AS clock_place,
                      json_extract(p.exif_data, '$.EXIF.ExposureTime') AS exposure_time,
                      json_extract(p.exif_data, '$.EXIF.FNumber') AS f_number,
                      json_extract(p.exif_data, '$.EXIF.ISO') AS iso,
                      json_extract(p.exif_data, '$.EXIF.Flash') AS flash,
                      json_extract(p.exif_data, '$.EXIF.DateTimeOriginal') AS date_time_original,
                      json_extract(p.exif_data, '$.EXIF.CreateDate') AS create_date,
                      json_extract(p.exif_data, '$.EXIF.SubSecTimeOriginal') AS subsec,
                      json_extract(p.exif_data, '$.EXIF.SubSecTime') AS subsec_fallback,
                      json_extract(p.exif_data, '$.EXIF.OffsetTimeOriginal') AS offset_original,
                      json_extract(p.exif_data, '$.EXIF.OffsetTime') AS offset_time,
                      json_extract(p.exif_data, '$.EXIF.OffsetTimeDigitized') AS offset_digitized,
                      json_extract(p.exif_data, '$.EXIF.Make') AS make,
                      json_extract(p.exif_data, '$.EXIF.Model') AS model,
                      {CAMERA_SERIAL_SQL} AS serial,
                      json_extract(p.exif_data, '$.MakerNotes.ShutterCount') AS shutter_count,
                      json_extract(p.exif_data, '$.Composite.GPSDateTime') AS gps_date_time,
                      json_extract(p.exif_data, '$.Composite.GPSLatitude') AS gps_latitude,
                      json_extract(p.exif_data, '$.Composite.GPSLongitude') AS gps_longitude
               FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                    AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                    AND f.status IN ('ok', 'partial')
               LEFT JOIN keywords place ON place.id = (
                   SELECT CASE WHEN count(*)=1 AND min(pk.source)='manual' THEN min(k.id) END
                   FROM photo_keywords pk JOIN keywords k ON k.id=pk.keyword_id
                   WHERE pk.photo_id=p.id AND k.type='location'
               )
               WHERE p.exif_data IS NOT NULL AND json_valid(p.exif_data)""" + folder_filter,
            params,
        ).fetchall()

    def saved_gps_reviews(self, folder_id=None):
        folder_filter = " AND p.folder_id=?" if folder_id is not None else ""
        params = (self.workspace_id_fn(),) if folder_id is None else (self.workspace_id_fn(), folder_id)
        return self.conn.execute("""
            SELECT g.*, p.filename, p.folder_id, f.path AS folder
            FROM reviewed_gps g JOIN photos p ON p.id=g.photo_id
            JOIN folders f ON f.id=p.folder_id
            JOIN photo_workspace_visibility wf ON wf.photo_id=p.id AND wf.workspace_id=?
            """ + folder_filter + " ORDER BY p.folder_id, g.evidence, p.filename", params).fetchall()

    def apply_gps_review(self, photo_ids, evidence, latitude, longitude):
        self.conn.executemany(
            "INSERT INTO reviewed_gps(photo_id, evidence, latitude, longitude) VALUES (?, ?, ?, ?)",
            ((pid, evidence, latitude, longitude) for pid in photo_ids),
        )

    def remove_gps_review(self, photo_ids, evidence):
        self.conn.executemany(
            "DELETE FROM reviewed_gps WHERE photo_id=? AND evidence=?",
            ((pid, evidence) for pid in photo_ids),
        )

    # -- repairs ---------------------------------------------------------------

    def drift_history_state(self, photo_id: int) -> str:
        """Small audit snapshot of the metadata and queue a drift repair changes."""
        workspace_id = self.workspace_id_fn()
        keywords = [dict(row) for row in self.conn.execute(
            "SELECT pk.keyword_id, k.name, pk.source FROM photo_keywords pk "
            "JOIN keywords k ON k.id = pk.keyword_id "
            "WHERE pk.photo_id = ? ORDER BY pk.keyword_id", (photo_id,),
        )]
        pending = [dict(row) for row in self.conn.execute(
            "SELECT id, change_type, value FROM pending_changes "
            "WHERE photo_id = ? AND workspace_id = ? ORDER BY id",
            (photo_id, workspace_id),
        )]
        photo = self.conn.execute(
            "SELECT xmp_mtime FROM photos WHERE id = ?", (photo_id,),
        ).fetchone()
        return json.dumps({
            'keywords': keywords, 'pending_changes': pending,
            'xmp_mtime': photo['xmp_mtime'] if photo else None,
        }, sort_keys=True)

    def remove_orphan_rows(self, photo_ids: Sequence[int]) -> None:
        """Delete the catalog rows of orphaned photos, in the caller's transaction.

        For each photo, drops its ``photo_keywords``, embedded-keyword offers
        and ``pending_changes`` first, then deletes the photo rows through
        ``photo_row_deletion`` so static collections drop them too. Catalog
        wide (the caller confirms the ids); does not commit.
        """
        with photo_row_deletion(self.conn) as photo_rows:
            for pid in photo_ids:
                self.conn.execute("DELETE FROM photo_keywords WHERE photo_id = ?", (pid,))
                self.conn.execute(
                    "DELETE FROM photo_embedded_keyword_offered WHERE photo_id = ?", (pid,),
                )
                self.conn.execute("DELETE FROM pending_changes WHERE photo_id = ?", (pid,))
            photo_rows.delete(dict.fromkeys(photo_ids))

    def cataloged_names_in_folder(self, folder_path: str) -> list[sqlite3.Row]:
        """Filenames and companion paths of the photos in the folder stored at ``folder_path``.

        One column per row: each photo's ``filename``, plus the
        ``companion_path`` of those that have one (``UNION``, so duplicates
        collapse). Catalog-wide.
        """
        return self.conn.execute(
            "SELECT p.filename FROM photos p JOIN folders f ON f.id=p.folder_id WHERE f.path=? "
            "UNION SELECT p.companion_path FROM photos p JOIN folders f ON f.id=p.folder_id "
            "WHERE f.path=? AND p.companion_path IS NOT NULL",
            (folder_path, folder_path),
        ).fetchall()

    def photo_location(self, photo_id: int) -> sqlite3.Row | None:
        """``filename`` and folder ``path`` of one photo, or None (no row, or no folder row)."""
        return self.conn.execute(
            "SELECT p.filename, f.path FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?",
            (photo_id,),
        ).fetchone()
