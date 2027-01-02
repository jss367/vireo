"""Persistence for the dashboard, coverage and pipeline-plan counters.

Everything here is a read over the library's photos, detections,
classifier runs, masks and caches. The composition lives in
``services/stage_counts.py`` and ``services/dashboard_stats.py``: they
resolve the effective library ``detector_confidence`` and
``preview_max_size`` through ``Database.get_effective_config``, build the
photo scope (``scope_clause`` here, or the Dashboard's
``dashboard_scope_clause``, which reaches into the folder and collection
domains), and pass the resulting SQL fragment and parameters in. The query
text is unchanged from ``db.py``; the large-library budgets in
``docs/ARCHITECTURE.md`` depend on it.

Library queries use the catalog key supplied by ``workspace_id_fn``.
Some counters accept a key directly.
Callers reach the repository as ``db.stats`` (a fresh repository
per access, see ``Database.stats``); there are no forwarding wrappers on
``Database``.
"""

import sqlite3
from collections.abc import Callable, Iterable, Sequence

from repositories.keyword_identity_sql import identity_sql
from repositories.photo_sql import (
    CAPTURE_DAY_SQL,
    CURRENT_SEGMENTATION_MISS_SQL,
    EMPTY_ACTIVE_MASK_SQL,
    LIBRARY_VISIBLE,
)
from repositories.prediction_review import prediction_review_join, prediction_review_status
from repositories.retained_regions import retained_region_sql

# A ``photo_masks pm`` row that has pixels, or was stored before sizes were.
# A mask without pixels is pending work for the mask stage, so the counters
# of reusable masks leave it out.
# A folder is reachable while Vireo can read its files. Every other state,
# an unset one included, is offline.
_REACHABLE_FOLDER = "f.status IN ('ok', 'partial')"
_OFFLINE_FOLDER = "COALESCE(f.status, '') NOT IN ('ok', 'partial')"


def _classified_sql() -> str:
    """Whether photo ``p`` has a prediction on a retained detection.

    Binds the detector confidence floor once."""
    return f"""EXISTS (
                           SELECT 1 FROM detections d JOIN predictions pr ON pr.detection_id=d.id
                           WHERE d.photo_id=p.id AND {retained_region_sql("d")})"""


_VISIBILITY_JOIN = "JOIN photo_workspace_visibility wf ON wf.photo_id = p.id AND wf.workspace_id = ?"

_NOT_EMPTY_MASK_SQL = f"""(pm.subject_size IS NULL OR pm.subject_size != 0)
    AND NOT ({CURRENT_SEGMENTATION_MISS_SQL}
             AND json_extract(p.segmentation_miss, '$.variant') = pm.variant)"""


class StatsRepository:
    def __init__(self, conn: sqlite3.Connection,
                 workspace_id_fn: Callable[[], int], *,
                 coverage_photo_columns: Sequence[tuple[str, str]],
                 chunk_size: int) -> None:
        self.conn = conn
        self.workspace_id_fn = workspace_id_fn
        # ``Database._COVERAGE_PHOTO_COLUMNS``: the (key, predicate) pairs
        # behind the coverage SELECT fragment, in result order.
        self.coverage_photo_columns = coverage_photo_columns
        # Largest photo-id scope bound inline; a larger one is staged.
        self.chunk_size = chunk_size

    def coverage_select_fragment(self) -> str:
        """The ``SUM(CASE ...) AS <key>`` columns of the coverage SELECT."""
        parts = [
            f"SUM(CASE WHEN {pred} THEN 1 ELSE 0 END) AS {key}"
            for key, pred in self.coverage_photo_columns
        ]
        return ",\n                ".join(parts)

    def scope_clause(
        self, photo_ids: Iterable[int] | None, table_alias: str = "p",
    ) -> tuple[str, list[int]]:
        """Build a (clause, params) pair to scope a query to photo_ids.

        Returns ('', []) when photo_ids is None (whole-library scope).
        Returns (' AND p.id IN (NULL)', []) for an empty set, which is the
        intentional "no photos in scope" sentinel — callers asked for
        "this collection" and the collection resolved to zero photos.

        Scopes larger than one parameter chunk are staged in a
        connection-local temp table instead of inline placeholders, which
        would exceed SQLITE_MAX_VARIABLE_NUMBER (999 on legacy builds) for
        big collections. The staged scope is only valid for the query the
        caller runs immediately after this call — the next large-scope call
        overwrites it.
        """
        if photo_ids is None:
            return "", []
        ids = list(photo_ids)
        if not ids:
            return f" AND {table_alias}.id IN (NULL)", []
        if len(ids) <= self.chunk_size:
            placeholders = ",".join("?" for _ in ids)
            return f" AND {table_alias}.id IN ({placeholders})", ids
        self.stage_scope_ids("scope_ids", ids)
        return f" AND {table_alias}.id IN (SELECT id FROM scope_ids)", []

    def folder_linked(self, folder_id):
        """Return whether ``folder_id`` is linked to the library."""
        linked = self.conn.execute(
            "SELECT 1 FROM workspace_visible_folders "
            "WHERE workspace_id = ? AND folder_id = ?",
            (self.workspace_id_fn(), folder_id),
        ).fetchone()
        return bool(linked)

    def cull_coverage(self, rel):
        """Analysis recorded for the current view, regardless of the last run's scope."""
        if rel.entire_library:
            # Sum the indexed expressions directly. COUNT(column) would fetch
            # the wide photo row for every mask or score in the library.
            return dict(self.conn.execute(
                f"""SELECT coalesce(sum(p.mask_path IS NOT NULL), 0) AS masks,
                           coalesce(sum(p.quality_score IS NOT NULL), 0) AS scored
                    FROM photos p INDEXED BY idx_photos_cull_coverage
                    JOIN folders f ON f.id=p.folder_id
                    WHERE {LIBRARY_VISIBLE} IS TRUE
                      AND (p.mask_path IS NOT NULL OR p.quality_score IS NOT NULL)"""
            ).fetchone())
        row = self.conn.execute(
            f"""SELECT count(p.mask_path) AS masks, count(p.quality_score) AS scored
                FROM ({rel.sql}) s JOIN photos p ON p.id=s.id""", rel.params,
        ).fetchone()
        return dict(row)

    def library_coverage(self, rel, min_conf):
        """Per-folder processing coverage using the Library's exact photo relation."""
        rows = self.conn.execute(
            f"""SELECT f.id AS folder_id, f.name, f.path, count(*) AS total,
                       count(*) FILTER (WHERE EXISTS (
                           SELECT 1 FROM detections d WHERE d.photo_id=p.id
                             AND {retained_region_sql("d")})) AS detected,
                       count(*) FILTER (WHERE {_classified_sql()}) AS classified,
                       {self.coverage_select_fragment()}
                FROM ({rel.sql}) s JOIN photos p ON p.id=s.id JOIN folders f ON f.id=p.folder_id
                WHERE f.status IN ('ok','partial')
                GROUP BY f.id ORDER BY total DESC, f.path COLLATE NOCASE, f.id""",
            [min_conf, min_conf, *rel.params],
        )
        return [dict(row) for row in rows]

    def get_coverage(self, min_conf, scope_sql, scope_params, select_fragment):
        """Per-stage coverage counts over accessible library photos."""
        ws = self.workspace_id_fn()
        photo_row = self.conn.execute(
            f"""SELECT
                COUNT(*) AS total,
                {select_fragment}
            FROM photos p
            JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
            JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
            WHERE wf.workspace_id = ?{scope_sql}""",
            (ws, *scope_params),
        ).fetchone()
        detected = self.conn.execute(
            f"""SELECT COUNT(DISTINCT d.photo_id)
               FROM detections d
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
               WHERE wf.workspace_id = ?
                 AND {retained_region_sql('d')}{scope_sql}""",
            (ws, min_conf, *scope_params),
        ).fetchone()[0] or 0
        classified = self.conn.execute(
            f"""SELECT COUNT(DISTINCT d.photo_id)
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
               WHERE wf.workspace_id = ?
                 AND {retained_region_sql('d')}{scope_sql}""",
            (ws, min_conf, *scope_params),
        ).fetchone()[0] or 0
        result = {"total": photo_row["total"] or 0}
        for key, _ in self.coverage_photo_columns:
            result[key] = photo_row[key] or 0
        result["detected"] = detected
        result["classified"] = classified
        return result

    def get_folder_coverage(
        self, min_conf, scope_sql, scope_params, photo_scope_sql,
        photo_scope_params, folder_subtree, select_fragment,
    ):
        """Per-folder coverage rows; ``folder_subtree`` limits the folders."""
        ws = self.workspace_id_fn()
        folder_filter_sql = ""
        folder_filter_params = []
        if folder_subtree is not None:
            placeholders = ",".join("?" for _ in folder_subtree)
            folder_filter_sql = f" AND f.id IN ({placeholders})"
            folder_filter_params = folder_subtree
        photo_rows = self.conn.execute(
            f"""SELECT
                f.id AS folder_id,
                f.path AS path,
                f.name AS name,
                COUNT(p.id) AS total,
                {select_fragment}
            FROM folders f
            JOIN workspace_visible_folders wf ON wf.folder_id = f.id
            LEFT JOIN photo_workspace_visibility pv
              ON pv.folder_id = f.id AND pv.workspace_id = wf.workspace_id
            LEFT JOIN photos p ON p.id = pv.photo_id{photo_scope_sql}
            WHERE wf.workspace_id = ? AND f.status IN ('ok', 'partial'){folder_filter_sql}
            GROUP BY f.id
            ORDER BY f.path""",
            (*photo_scope_params, ws, *folder_filter_params),
        ).fetchall()
        det_rows = self.conn.execute(
            f"""SELECT p.folder_id AS folder_id,
                      COUNT(DISTINCT d.photo_id) AS detected
               FROM detections d
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
               WHERE wf.workspace_id = ?
                 AND {retained_region_sql('d')}{scope_sql}
               GROUP BY p.folder_id""",
            (ws, min_conf, *scope_params),
        ).fetchall()
        cls_rows = self.conn.execute(
            f"""SELECT p.folder_id AS folder_id,
                      COUNT(DISTINCT d.photo_id) AS classified
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
               WHERE wf.workspace_id = ?
                 AND {retained_region_sql('d')}{scope_sql}
               GROUP BY p.folder_id""",
            (ws, min_conf, *scope_params),
        ).fetchall()
        det_by_folder = {r["folder_id"]: r["detected"] for r in det_rows}
        cls_by_folder = {r["folder_id"]: r["classified"] for r in cls_rows}
        out = []
        for r in photo_rows:
            entry = {
                "folder_id": r["folder_id"],
                "path": r["path"],
                "name": r["name"],
                "total": r["total"] or 0,
            }
            for key, _ in self.coverage_photo_columns:
                entry[key] = r[key] or 0
            entry["detected"] = det_by_folder.get(r["folder_id"], 0)
            entry["classified"] = cls_by_folder.get(r["folder_id"], 0)
            out.append(entry)
        return out

    def stage_scope_ids(self, table: str, ids: Iterable[int]) -> None:
        """Stage a read scope in a connection-local TEMP table (no commit).

        Callers stage inside ``with db.transaction(join=True):``
        (``services.stage_counts.staged_scope_clause``): that commits when no
        transaction was open, so none is left open across the reads that
        follow, and is a savepoint inside one a caller already owns, so an
        atomic edit that happens to query a large selection is not committed.
        """
        if table not in {"scope_ids", "missing_subtree_ids"}:
            raise ValueError("Unknown scope table")
        self.conn.execute(f"CREATE TEMP TABLE IF NOT EXISTS {table} (id INTEGER PRIMARY KEY)")
        self.conn.execute(f"DELETE FROM {table}")
        self.conn.executemany(
            f"INSERT OR IGNORE INTO {table} (id) VALUES (?)", ((i,) for i in ids),
        )

    def count_real_detections_in_scope(self, min_conf, scope_sql, scope_params):
        """Count photos with real detections and the detections themselves."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT COUNT(*) AS total_dets,
                       COUNT(DISTINCT d.photo_id) AS photos_with_dets
                FROM detections d
                JOIN photos p ON p.id = d.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                WHERE d.detector_model != 'full-image' AND COALESCE(d.category, 'animal') = 'animal'
                  AND {retained_region_sql('d')}{scope_sql}""",
            (ws, min_conf, *scope_params),
        ).fetchone()
        return {
            "photos_with_dets": row["photos_with_dets"] or 0,
            "total_dets": row["total_dets"] or 0,
        }

    def count_primary_detections_in_scope(self, min_conf, scope_sql, scope_params):
        """Count photos whose primary real detection is pipeline-classifiable."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""WITH ranked AS (
                    SELECT d.id, d.photo_id,
                           ROW_NUMBER() OVER (
                             PARTITION BY d.photo_id
                             ORDER BY d.detector_confidence DESC, d.id ASC
                           ) AS rn
                      FROM detections d
                      JOIN photos p ON p.id = d.photo_id
                      JOIN photo_workspace_visibility wf
                        ON wf.photo_id = p.id AND wf.workspace_id = ?
                     WHERE d.detector_model != 'full-image'
                       AND COALESCE(d.category, 'animal') = 'animal'
                       AND {retained_region_sql('d')}{scope_sql}
                )
                SELECT COUNT(*) AS primary_dets,
                       COUNT(DISTINCT photo_id) AS photos_with_dets
                  FROM ranked
                 WHERE rn = 1""",
            (ws, min_conf, *scope_params),
        ).fetchone()
        return {
            "photos_with_dets": row["photos_with_dets"] or 0,
            "total_dets": row["primary_dets"] or 0,
        }

    def count_classify_pending_pairs(
        self, classifier_model, labels_fingerprint, min_conf, scope_sql,
        scope_params,
    ):
        """Count real detections with no complete run for (model, fp)."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT COUNT(*) AS pending
                FROM detections d
                JOIN photos p ON p.id = d.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                LEFT JOIN classifier_runs cr
                  ON cr.detection_id = d.id
                 AND cr.classifier_model = ?
                 AND cr.labels_fingerprint = ?
                   AND cr.input_recipe IS NULL AND cr.runtime_fingerprint != 'incomplete'
                WHERE d.detector_model != 'full-image' AND COALESCE(d.category, 'animal') = 'animal'
                  AND {retained_region_sql('d')}
                  AND cr.detection_id IS NULL{scope_sql}""",
            (ws, classifier_model, labels_fingerprint, min_conf, *scope_params),
        ).fetchone()
        return row["pending"] or 0

    def count_primary_classify_pending_pairs(
        self, classifier_model, labels_fingerprint, min_conf, scope_sql,
        scope_params,
    ):
        """Count primary detections lacking a classifier run for (model, fp)."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""WITH ranked AS (
                    SELECT d.id, d.photo_id,
                           ROW_NUMBER() OVER (
                             PARTITION BY d.photo_id
                             ORDER BY d.detector_confidence DESC, d.id ASC
                           ) AS rn
                      FROM detections d
                      JOIN photos p ON p.id = d.photo_id
                      JOIN photo_workspace_visibility wf
                        ON wf.photo_id = p.id AND wf.workspace_id = ?
                     WHERE d.detector_model != 'full-image'
                       AND COALESCE(d.category, 'animal') = 'animal'
                       AND {retained_region_sql('d')}{scope_sql}
                )
                SELECT COUNT(*) AS pending
                  FROM ranked d
                  LEFT JOIN classifier_runs cr
                    ON cr.detection_id = d.id
                   AND cr.classifier_model = ?
                   AND cr.labels_fingerprint = ?
                   AND cr.input_recipe IS NULL AND cr.runtime_fingerprint != 'incomplete'
                 WHERE d.rn = 1
                   AND cr.detection_id IS NULL""",
            (ws, min_conf, *scope_params, classifier_model, labels_fingerprint),
        ).fetchone()
        return row["pending"] or 0

    def count_classify_stale(
        self, classifier_model, labels_fingerprint, min_conf, scope_sql,
        scope_params,
    ):
        """Count real detections with only stale runs for ``classifier_model``."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT d.id) AS n
                FROM detections d
                JOIN photos p ON p.id = d.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE d.detector_model != 'full-image' AND COALESCE(d.category, 'animal') = 'animal'
                 AND {retained_region_sql('d')}
                 AND EXISTS (
                    SELECT 1 FROM classifier_runs cr_stale
                     WHERE cr_stale.detection_id = d.id
                       AND cr_stale.classifier_model = ?
                       AND cr_stale.labels_fingerprint != ?
                 )
                 AND NOT EXISTS (
                    SELECT 1 FROM classifier_runs cr_cur
                     WHERE cr_cur.detection_id = d.id
                       AND cr_cur.classifier_model = ?
                       AND cr_cur.labels_fingerprint = ?
                 ){scope_sql}""",
            (ws, min_conf, classifier_model, labels_fingerprint,
             classifier_model, labels_fingerprint, *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_primary_classify_stale(
        self, classifier_model, labels_fingerprint, min_conf, scope_sql,
        scope_params,
    ):
        """Count stale classifier runs on primary detections only."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""WITH ranked AS (
                    SELECT d.id, d.photo_id,
                           ROW_NUMBER() OVER (
                             PARTITION BY d.photo_id
                             ORDER BY d.detector_confidence DESC, d.id ASC
                           ) AS rn
                      FROM detections d
                      JOIN photos p ON p.id = d.photo_id
                      JOIN photo_workspace_visibility wf
                        ON wf.photo_id = p.id AND wf.workspace_id = ?
                     WHERE d.detector_model != 'full-image'
                       AND COALESCE(d.category, 'animal') = 'animal'
                       AND {retained_region_sql('d')}{scope_sql}
                )
                SELECT COUNT(*) AS n
                  FROM ranked d
                 WHERE d.rn = 1
                   AND EXISTS (
                      SELECT 1 FROM classifier_runs cr_stale
                       WHERE cr_stale.detection_id = d.id
                         AND cr_stale.classifier_model = ?
                         AND cr_stale.labels_fingerprint != ?
                   )
                   AND NOT EXISTS (
                      SELECT 1 FROM classifier_runs cr_cur
                       WHERE cr_cur.detection_id = d.id
                         AND cr_cur.classifier_model = ?
                         AND cr_cur.labels_fingerprint = ?
                   )""",
            (ws, min_conf, *scope_params, classifier_model, labels_fingerprint,
             classifier_model, labels_fingerprint),
        ).fetchone()
        return row["n"] or 0

    def count_full_image_fallback_photos(
        self, detector_model, min_conf, scope_sql, scope_params,
    ):
        """Count photos eligible for full-image fallback classification.

        A blank frame is never classified, so the three fallback counters
        leave it out.
        """
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT COUNT(*) AS n
                  FROM photos p
                  JOIN photo_workspace_visibility wf
                    ON wf.photo_id = p.id AND wf.workspace_id = ?
                 JOIN detector_runs dr
                    ON dr.photo_id = p.id
                   AND dr.detector_model = ?
                 WHERE (dr.box_count = 0 OR EXISTS (
                         SELECT 1 FROM detections consistent
                          WHERE consistent.photo_id = p.id
                            AND consistent.detector_model = dr.detector_model
                       ))
                   AND COALESCE(dr.blank_frame, 0) = 0
                   AND NOT EXISTS (
                         SELECT 1 FROM detections d
                          WHERE d.photo_id = p.id
                            AND d.detector_model != 'full-image'
                            AND {retained_region_sql('d')}
                       ){scope_sql}""",
            (ws, detector_model, min_conf, *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_full_image_classify_pending_pairs(
        self, classifier_model, labels_fingerprint, detector_model, min_conf,
        scope_sql, scope_params,
    ):
        """Count fallback photos lacking a classifier run for (model, fp)."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""WITH full_anchor AS (
                    SELECT photo_id, MIN(id) AS detection_id
                      FROM detections
                     WHERE detector_model = 'full-image'
                     GROUP BY photo_id
                  ),
                  fallback AS (
                    SELECT p.id AS photo_id, fa.detection_id
                      FROM photos p
                      JOIN photo_workspace_visibility wf
                        ON wf.photo_id = p.id AND wf.workspace_id = ?
                      JOIN detector_runs dr
                        ON dr.photo_id = p.id
                       AND dr.detector_model = ?
                      LEFT JOIN full_anchor fa ON fa.photo_id = p.id
                     WHERE (dr.box_count = 0 OR EXISTS (
                             SELECT 1 FROM detections consistent
                              WHERE consistent.photo_id = p.id
                                AND consistent.detector_model = dr.detector_model
                           ))
                       AND COALESCE(dr.blank_frame, 0) = 0
                       AND NOT EXISTS (
                             SELECT 1 FROM detections d
                              WHERE d.photo_id = p.id
                                AND d.detector_model != 'full-image'
                                AND {retained_region_sql('d')}
                           ){scope_sql}
                  )
                SELECT COUNT(*) AS pending
                  FROM fallback f
                  LEFT JOIN classifier_runs cr
                    ON cr.detection_id = f.detection_id
                   AND cr.classifier_model = ?
                   AND cr.labels_fingerprint = ?
                   AND cr.input_recipe IS NULL AND cr.runtime_fingerprint != 'incomplete'
                 WHERE f.detection_id IS NULL
                    OR cr.detection_id IS NULL""",
            (
                ws, detector_model, min_conf, *scope_params,
                classifier_model, labels_fingerprint,
            ),
        ).fetchone()
        return row["pending"] or 0

    def count_full_image_classify_stale(
        self, classifier_model, labels_fingerprint, detector_model, min_conf,
        scope_sql, scope_params,
    ):
        """Count fallback anchors with stale runs and no current run."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""WITH full_anchor AS (
                    SELECT photo_id, MIN(id) AS detection_id
                      FROM detections
                     WHERE detector_model = 'full-image'
                     GROUP BY photo_id
                  ),
                  fallback AS (
                    SELECT p.id AS photo_id, fa.detection_id
                      FROM photos p
                      JOIN photo_workspace_visibility wf
                        ON wf.photo_id = p.id AND wf.workspace_id = ?
                      JOIN detector_runs dr
                        ON dr.photo_id = p.id
                       AND dr.detector_model = ?
                      JOIN full_anchor fa ON fa.photo_id = p.id
                     WHERE (dr.box_count = 0 OR EXISTS (
                             SELECT 1 FROM detections consistent
                              WHERE consistent.photo_id = p.id
                                AND consistent.detector_model = dr.detector_model
                           ))
                       AND COALESCE(dr.blank_frame, 0) = 0
                       AND NOT EXISTS (
                             SELECT 1 FROM detections d
                              WHERE d.photo_id = p.id
                                AND d.detector_model != 'full-image'
                                AND {retained_region_sql('d')}
                           ){scope_sql}
                  )
                SELECT COUNT(*) AS n
                  FROM fallback f
                 WHERE EXISTS (
                         SELECT 1 FROM classifier_runs cr_stale
                          WHERE cr_stale.detection_id = f.detection_id
                            AND cr_stale.classifier_model = ?
                            AND cr_stale.labels_fingerprint != ?
                       )
                   AND NOT EXISTS (
                         SELECT 1 FROM classifier_runs cr_cur
                          WHERE cr_cur.detection_id = f.detection_id
                            AND cr_cur.classifier_model = ?
                            AND cr_cur.labels_fingerprint = ?
                       )""",
            (
                ws, detector_model, min_conf, *scope_params,
                classifier_model, labels_fingerprint,
                classifier_model, labels_fingerprint,
            ),
        ).fetchone()
        return row["n"] or 0

    def classification_inventory_counts(self, workspace_id, min_conf):
        """Return ``(total_real_detections, pair_rows, pred_counts)``.

        ``pair_rows`` are the per-(model, fingerprint) classifier-run
        aggregates; ``pred_counts`` maps (model, fingerprint) to its
        predictions row count.
        """
        # Scalar: total real detections in scope.
        total_row = self.conn.execute(
            f"""SELECT COUNT(*) AS n
               FROM detections d
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE d.detector_model != 'full-image'
                 AND {retained_region_sql('d')}""",
            (workspace_id, min_conf),
        ).fetchone()
        total_real_detections = total_row["n"] or 0

        # Per-pair aggregates from classifier_runs joined to in-scope detections.
        pair_rows = self.conn.execute(
            f"""SELECT cr.classifier_model      AS classifier_model,
                      cr.labels_fingerprint    AS labels_fingerprint,
                      COUNT(DISTINCT cr.detection_id) AS classified_dets,
                      COUNT(DISTINCT d.photo_id)      AS photos_covered,
                      MAX(cr.run_at)           AS last_run
               FROM classifier_runs cr
               JOIN detections d ON d.id = cr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE d.detector_model != 'full-image'
                 AND {retained_region_sql('d')}
               GROUP BY cr.classifier_model, cr.labels_fingerprint""",
            (workspace_id, min_conf),
        ).fetchall()

        # Per-pair predictions row count (so the grand total can sum it).
        pred_count_rows = self.conn.execute(
            f"""SELECT pr.classifier_model      AS classifier_model,
                      pr.labels_fingerprint    AS labels_fingerprint,
                      COUNT(*)                 AS n
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE d.detector_model != 'full-image'
                 AND {retained_region_sql('d')}
               GROUP BY pr.classifier_model, pr.labels_fingerprint""",
            (workspace_id, min_conf),
        ).fetchall()
        pred_counts = {
            (r["classifier_model"], r["labels_fingerprint"]): r["n"]
            for r in pred_count_rows
        }
        return total_real_detections, pair_rows, pred_counts

    def sampled_top1_medians(
        self, workspace_id: int, min_conf: float, sample_per_pair: int,
    ) -> dict[tuple[str, str], tuple[float | None, int]]:
        """Return {(model, fingerprint): (median, sample_size)} from a sampled
        set of top-1-per-detection prediction confidences.

        SQLite has no built-in median; we pull a per-pair sample (at most
        ``sample_per_pair`` rows) of the max confidence per (detection, model,
        fingerprint) tuple and median in Python. Sampling is fine for the UX
        signal — if classified_dets is small, the sample is the whole set.
        """
        # Top-1 per (detection, model, fp) — predictions UNIQUE on
        # (detection_id, classifier_model, labels_fingerprint, species), so
        # MAX(confidence) within that group is the top-1 confidence. The
        # outer window orders by RANDOM() so the per-pair cap picks an
        # unbiased sample rather than the oldest detection IDs (which would
        # under-represent recent reclassifications and bias the median).
        # Cap rows per (model, fp) pair in SQL via ROW_NUMBER so a workspace
        # with millions of predictions doesn't materialize them all in Python.
        rows = self.conn.execute(
            f"""SELECT classifier_model, labels_fingerprint, top1
               FROM (
                 SELECT classifier_model,
                        labels_fingerprint,
                        top1,
                        ROW_NUMBER() OVER (
                          PARTITION BY classifier_model, labels_fingerprint
                          ORDER BY RANDOM()
                        ) AS rn
                 FROM (
                   SELECT pr.classifier_model      AS classifier_model,
                          pr.labels_fingerprint    AS labels_fingerprint,
                          pr.detection_id          AS detection_id,
                          MAX(pr.confidence)       AS top1
                   FROM predictions pr
                   JOIN detections d ON d.id = pr.detection_id
                   JOIN photos p ON p.id = d.photo_id
                   JOIN photo_workspace_visibility wf
                     ON wf.photo_id = p.id
                    AND wf.workspace_id = ?
                   WHERE d.detector_model != 'full-image'
                     AND {retained_region_sql('d')}
                     AND pr.confidence IS NOT NULL
                   GROUP BY pr.classifier_model, pr.labels_fingerprint,
                            pr.detection_id
                 )
               )
               WHERE rn <= ?""",
            (workspace_id, min_conf, sample_per_pair),
        ).fetchall()

        # Bucket by pair (already capped at sample_per_pair by SQL).
        buckets = {}
        for r in rows:
            key = (r["classifier_model"], r["labels_fingerprint"])
            buckets.setdefault(key, []).append(r["top1"])

        out = {}
        for key, vals in buckets.items():
            if not vals:
                out[key] = (None, 0)
                continue
            vals_sorted = sorted(vals)
            n = len(vals_sorted)
            mid = n // 2
            if n % 2 == 1:
                med = vals_sorted[mid]
            else:
                med = (vals_sorted[mid - 1] + vals_sorted[mid]) / 2.0
            out[key] = (float(med), n)
        return out

    def mask_rescue_photos(self, scope_sql, scope_params):
        """Only sequence metadata needed to find rescue candidates in scope."""
        return self.conn.execute(
            f"""SELECT p.id, p.folder_id, p.timestamp FROM photos p
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                WHERE 1=1{scope_sql}""",
            (self.workspace_id_fn(), *scope_params),
        ).fetchall()

    def _stage_rescue_floors(self, rescue_floors):
        """Put each rescued photo's floor in the TEMP table ``mask_rescue_floors``."""
        self.conn.execute("CREATE TEMP TABLE IF NOT EXISTS mask_rescue_floors "
                          "(photo_id INTEGER PRIMARY KEY, min_conf REAL NOT NULL)")
        self.conn.execute("DELETE FROM mask_rescue_floors")
        self.conn.executemany("INSERT INTO mask_rescue_floors VALUES (?, ?)", rescue_floors.items())

    def _mask_detection_predicates(self, alias, rescue_floors):
        """Stage the floors once. Build each predicate with its own outer
        alias so the aliases inside its subqueries stay intact.
        """
        if rescue_floors:
            self._stage_rescue_floors(rescue_floors)
        return self._mask_detection_predicate(alias, rescue_floors), self._mask_detection_predicate("d2", rescue_floors)

    @staticmethod
    def _mask_detection_predicate(alias, rescue_floors):
        """Use the extraction stage's floor and detector gate per photo.

        A separate temp table keeps large rescue sets off SQLite's parameter
        limit and does not overwrite the caller's staged photo scope.
        """
        ordinary = f"{alias}.detector_model != 'full-image' AND {retained_region_sql(alias)}"
        if not rescue_floors:
            return ordinary
        return f"""(
            (NOT EXISTS (SELECT 1 FROM mask_rescue_floors r WHERE r.photo_id = {alias}.photo_id)
             AND {ordinary})
            OR ({alias}.detector_model IN ('megadetector-v6', 'reviewer-selected')
                AND {alias}.category = 'animal'
                AND EXISTS (SELECT 1 FROM mask_rescue_floors r
                            WHERE r.photo_id = {alias}.photo_id
                              AND {retained_region_sql(alias, floor='r.min_conf')}))
        )"""

    @staticmethod
    def _mask_floor(alias, min_conf, rescue_floors):
        """The floor ``_mask_detection_predicate`` applies to the detection's photo, as SQL."""
        library = repr(float(min_conf))
        if not rescue_floors:
            return library
        return (f"COALESCE((SELECT r.min_conf FROM mask_rescue_floors r "
                f"WHERE r.photo_id = {alias}.photo_id), {library})")

    def count_photos_pending_masks(
        self, min_conf, sam2_variant, scope_sql, scope_params, *, rescue_floors=None,
    ):
        """Return (pending, eligible) for the extract-masks stage.

        A mask without pixels (``subject_size = 0``) is pending: the stage
        does not reuse it and runs segmentation again unless a matching
        no-subject answer has been recorded since then.
        """
        ws = self.workspace_id_fn()
        detection_predicate, primary = self._mask_detection_predicates("d", rescue_floors)
        from detection_id import COMPANION_FRAME_RUNTIME
        from repositories.subject_order import primary_order_sql

        # Check the primary for the library and rescue floor. Merely
        # finding the old detection among today's candidates is insufficient.
        selected = f"""(
                SELECT d2.id FROM detections d2 WHERE d2.photo_id = p.id
                  AND d2.category = 'animal' AND {primary}
                ORDER BY {primary_order_sql("d2", floor=self._mask_floor("d2", min_conf, rescue_floors))} LIMIT 1)"""
        answered = f"""{CURRENT_SEGMENTATION_MISS_SQL}
            AND json_extract(p.segmentation_miss, '$.detection_id') = {selected}"""
        # Only inspect the primary for a flagged detection. A secondary
        # box carried over from a JPEG cannot block the selected subject.
        companion = f"""COUNT(DISTINCT CASE WHEN d.runtime_fingerprint = ?
            AND COALESCE(p.wildlife_excluded, 0) = 0
            THEN CASE WHEN d.id = {selected} THEN p.id END END)"""
        if sam2_variant:
            row = self.conn.execute(
                f"""SELECT
                      COUNT(DISTINCT p.id) AS eligible,
                      {companion} AS companion_boxes,
                      COUNT(DISTINCT CASE
                        WHEN {answered} AND json_extract(p.segmentation_miss, '$.variant') = ?
                        THEN NULL
                        WHEN p.mask_path IS NULL
                          OR pm.photo_id IS NULL
                          OR pm.path IS NULL
                          OR pm.path = ''
                          OR pm.subject_size = 0
                        THEN p.id END) AS pending
                    FROM photos p
                    JOIN photo_workspace_visibility wf
                      ON wf.photo_id = p.id AND wf.workspace_id = ?
                    JOIN detections d
                      ON d.photo_id = p.id
                     AND {detection_predicate}
                    LEFT JOIN photo_masks pm
                      ON pm.photo_id = p.id AND pm.variant = ?
                    WHERE 1=1{scope_sql}""",
                (COMPANION_FRAME_RUNTIME, min_conf, min_conf, sam2_variant, ws, min_conf, sam2_variant, *scope_params),
            ).fetchone()
        else:
            row = self.conn.execute(
                f"""SELECT
                      COUNT(DISTINCT p.id) AS eligible,
                      {companion} AS companion_boxes,
                      COUNT(DISTINCT CASE WHEN {answered} THEN NULL
                                          WHEN p.mask_path IS NULL
                                            OR {EMPTY_ACTIVE_MASK_SQL}
                                          THEN p.id END)
                        AS pending
                    FROM photos p
                    JOIN photo_workspace_visibility wf
                      ON wf.photo_id = p.id AND wf.workspace_id = ?
                    JOIN detections d
                      ON d.photo_id = p.id
                     AND {detection_predicate}
                    WHERE 1=1{scope_sql}""",
                (COMPANION_FRAME_RUNTIME, min_conf, min_conf, ws, min_conf, *scope_params),
            ).fetchone()
        return {
            "eligible": row["eligible"] or 0,
            "pending": row["pending"] or 0,
            **({"companion_boxes": row["companion_boxes"]} if row["companion_boxes"] else {}),
        }

    def has_quality_input_recipe(self, scope_sql, scope_params):
        """Whether any library photo in scope has a recipe-rendered quality
        input, i.e. a prior run analysed it with RAW exposure correction."""
        return self.conn.execute(
            "SELECT 1 FROM photos p JOIN photo_workspace_visibility wf ON wf.photo_id=p.id "
            "WHERE wf.workspace_id=? AND p.quality_input_recipe IS NOT NULL"
            + scope_sql + " LIMIT 1", [self.workspace_id_fn(), *scope_params],
        ).fetchone() is not None

    def count_photos_missing_thumb(self, scope_sql, scope_params):
        """Return (eligible, pending) for the thumbnails substage."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT
                  COUNT(*) AS eligible,
                  SUM(CASE WHEN p.thumb_path IS NULL THEN 1 ELSE 0 END)
                    AS pending
                FROM photos p
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                WHERE 1=1{scope_sql}""",
            (ws, *scope_params),
        ).fetchone()
        return {
            "eligible": row["eligible"] or 0,
            "pending": row["pending"] or 0,
        }

    def count_photos_missing_preview(self, size, scope_sql, scope_params):
        """Return (eligible, pending) for the previews substage at ``size``."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT
                  COUNT(*) AS eligible,
                  SUM(CASE WHEN pc.photo_id IS NULL THEN 1 ELSE 0 END)
                    AS pending
                FROM photos p
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                LEFT JOIN preview_cache pc
                  ON pc.photo_id = p.id AND pc.size = ?
                WHERE 1=1{scope_sql}""",
            (ws, size, *scope_params),
        ).fetchone()
        return {
            "eligible": row["eligible"] or 0,
            "pending": row["pending"] or 0,
        }

    def count_photos_missing_thumb_or_preview(self, size, scope_sql, scope_params):
        """Return (eligible, pending) over photos missing a thumb or preview."""
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT
                  COUNT(*) AS eligible,
                  SUM(CASE
                        WHEN p.thumb_path IS NULL OR pc.photo_id IS NULL
                        THEN 1 ELSE 0 END) AS pending
                FROM photos p
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                LEFT JOIN preview_cache pc
                  ON pc.photo_id = p.id AND pc.size = ?
                WHERE 1=1{scope_sql}""",
            (ws, size, *scope_params),
        ).fetchone()
        return {
            "eligible": row["eligible"] or 0,
            "pending": row["pending"] or 0,
        }

    def count_extract_stale(
        self, sam2_variant, detector_confidence, scope_sql, scope_params, *, rescue_floors=None,
    ):
        """Count done-looking masks whose prompt no longer matches the primary.

        A mask without pixels is left to ``count_photos_pending_masks``.
        """
        ws = self.workspace_id_fn()
        detection_predicate, primary_predicate = self._mask_detection_predicates("d0", rescue_floors)
        from repositories.subject_order import primary_order_sql
        row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT pm.photo_id) AS n
                FROM photo_masks pm
                JOIN photos p ON p.id = pm.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE pm.variant = ?
                 AND p.mask_path IS NOT NULL
                 AND pm.path IS NOT NULL
                 AND pm.path != ''
                 AND {_NOT_EMPTY_MASK_SQL}
                 AND EXISTS (
                    SELECT 1 FROM detections d0
                     WHERE d0.photo_id = pm.photo_id
                       AND {detection_predicate}
                 )
                 AND NOT EXISTS (
                    SELECT 1 FROM detections d
                     WHERE d.id = (
                           SELECT d2.id
                             FROM detections d2
                            WHERE d2.photo_id = pm.photo_id
                              AND {primary_predicate}
                            ORDER BY {primary_order_sql("d2", floor=self._mask_floor("d2", detector_confidence, rescue_floors))}
                            LIMIT 1
                       )
                       AND d.detector_model = pm.detector_model
                       AND d.box_x = pm.prompt_x
                       AND d.box_y = pm.prompt_y
                       AND d.box_w = pm.prompt_w
                       AND d.box_h = pm.prompt_h
                 ){scope_sql}""",
            (ws, sam2_variant, detector_confidence, detector_confidence,
             *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_mask_detail_pending(
        self, sam2_variant, detector_confidence, scope_sql, scope_params, *, rescue_floors=None,
    ):
        """Count current, complete masks that lack a subject detail measurement.

        The complement of ``count_extract_stale`` on the same rows: the
        selected-variant row is active, has a path, matches the primary
        detection's prompt (so it is a cache hit the stage re-activates
        rather than re-extracts) and ``subject_detail`` is NULL. Disjoint
        from both ``pending`` (no usable row, or a mask without pixels) and
        ``stale`` (prompt mismatch, re-extracted with its detail) by those
        gates.
        """
        ws = self.workspace_id_fn()
        detection_predicate, primary_predicate = self._mask_detection_predicates("d0", rescue_floors)
        from repositories.subject_order import primary_order_sql
        row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT pm.photo_id) AS n
                FROM photo_masks pm
                JOIN photos p ON p.id = pm.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE pm.variant = ?
                 AND p.mask_path IS NOT NULL
                 AND pm.path IS NOT NULL
                 AND pm.path != ''
                 AND {_NOT_EMPTY_MASK_SQL}
                 AND pm.subject_detail IS NULL
                 AND EXISTS (
                    SELECT 1 FROM detections d
                     WHERE d.id = (
                           SELECT d2.id
                             FROM detections d2
                            WHERE d2.photo_id = pm.photo_id
                              AND {primary_predicate}
                            ORDER BY {primary_order_sql("d2", floor=self._mask_floor("d2", detector_confidence, rescue_floors))}
                            LIMIT 1
                       )
                       AND d.detector_model = pm.detector_model
                       AND d.box_x = pm.prompt_x
                       AND d.box_y = pm.prompt_y
                       AND d.box_w = pm.prompt_w
                       AND d.box_h = pm.prompt_h
                 ){scope_sql}""",
            (ws, sam2_variant, detector_confidence, *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_rescue_unscored(self, sam2_variant, scope_sql, scope_params, *, rescue_floors):
        """Count weak-rescued photos whose kept mask's subject box has no quality score.

        The subject is the top-ordered MegaDetector or reviewer animal region
        at the photo's rescue floor, as the mask stage picks it, and the
        score is its ``detection_subjects`` row. Only a photo whose
        selected-variant mask is active, has pixels, matches that region's
        prompt and carries its subject detail is counted, so the count is
        disjoint from ``pending``, ``stale`` and ``count_mask_detail_pending``:
        the stage keeps the mask and measures the box.
        """
        if not rescue_floors:
            return 0
        from repositories.subject_order import primary_order_sql
        self._stage_rescue_floors(rescue_floors)
        floor = "(SELECT r2.min_conf FROM mask_rescue_floors r2 WHERE r2.photo_id = d2.photo_id)"
        row = self.conn.execute(
            f"""SELECT COUNT(*) AS n
                FROM mask_rescue_floors r
                JOIN photos p ON p.id = r.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                JOIN detections d ON d.id = (
                     SELECT d2.id FROM detections d2
                      WHERE d2.photo_id = p.id
                        AND d2.detector_model IN ('megadetector-v6', 'reviewer-selected')
                        AND d2.category = 'animal'
                        AND {retained_region_sql("d2", floor="r.min_conf")}
                      ORDER BY {primary_order_sql("d2", floor=floor)}
                      LIMIT 1)
                JOIN photo_masks pm
                  ON pm.photo_id = p.id
                 AND pm.variant = ?
                 AND pm.detector_model = d.detector_model
                 AND pm.prompt_x = d.box_x
                 AND pm.prompt_y = d.box_y
                 AND pm.prompt_w = d.box_w
                 AND pm.prompt_h = d.box_h
               WHERE p.mask_path IS NOT NULL
                 AND pm.path IS NOT NULL
                 AND pm.path != ''
                 AND {_NOT_EMPTY_MASK_SQL}
                 AND pm.subject_detail IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM detection_subjects s
                                  WHERE s.detection_id = d.id){scope_sql}""",
            (self.workspace_id_fn(), sam2_variant, *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_set_aside_masks(
        self, sam2_variant, detector_confidence, scope_sql, scope_params, *, rescue_floors=None,
    ):
        """Count photos whose mask a migration set aside and the stage may reuse.

        The photo has no active mask (so it is already in ``pending``), and
        its selected-variant row was the active one when it was set aside
        and still matches the primary detection's prompt. The stage checks
        each against the original before reusing it, so this is how many it
        will check, not how many will pass. A mask without pixels is not
        checked: the stage runs segmentation again.
        """
        ws = self.workspace_id_fn()
        if rescue_floors:
            self._stage_rescue_floors(rescue_floors)
        primary_predicate = self._mask_detection_predicate("d2", rescue_floors)
        from repositories.subject_order import primary_order_sql
        row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT pm.photo_id) AS n
                FROM photo_masks pm
                JOIN photos p ON p.id = pm.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE pm.variant = ?
                 AND pm.set_aside_by IS NOT NULL
                 AND pm.set_aside_active = 1
                 AND {_NOT_EMPTY_MASK_SQL}
                 AND p.mask_path IS NULL
                 AND EXISTS (
                    SELECT 1 FROM detections d
                     WHERE d.id = (
                           SELECT d2.id
                             FROM detections d2
                            WHERE d2.photo_id = pm.photo_id
                              AND {primary_predicate}
                            ORDER BY {primary_order_sql("d2", floor=self._mask_floor("d2", detector_confidence, rescue_floors))}
                            LIMIT 1
                       )
                       AND d.detector_model = pm.detector_model
                       AND d.box_x = pm.prompt_x
                       AND d.box_y = pm.prompt_y
                       AND d.box_w = pm.prompt_w
                       AND d.box_h = pm.prompt_h
                 ){scope_sql}""",
            (ws, sam2_variant, detector_confidence, *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_eye_keypoint_eligible(self, min_conf, scope_sql, scope_params, *, rescue=True):
        """Count photos eligible for the eye-keypoint stage.

        ``rescue`` is ``measured_subject_sql``'s: with it, a weak-rescued
        frame's subject counts, as in ``list_photos_for_eye_keypoint_stage``.
        """
        from repositories.subject_order import measured_floor_sql, measured_subject_sql, primary_order_sql
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT p.id) AS n
                FROM photos p
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                JOIN detections d
                  ON d.photo_id = p.id
                 AND {measured_subject_sql("d", rescue=rescue)}
                JOIN predictions pr ON pr.detection_id = d.id
                JOIN photo_masks pm
                  ON pm.photo_id = p.id
                 AND pm.variant = p.active_mask_variant
                 AND pm.detector_model = d.detector_model
                 AND pm.prompt_x = d.box_x
                 AND pm.prompt_y = d.box_y
                 AND pm.prompt_w = d.box_w
                 AND pm.prompt_h = d.box_h
                WHERE p.mask_path IS NOT NULL
                  AND p.active_mask_variant IS NOT NULL
                  AND d.id = (
                      SELECT d2.id FROM detections d2
                      WHERE d2.photo_id = p.id
                        AND {measured_subject_sql("d2", rescue=rescue)}
                      ORDER BY {primary_order_sql("d2", floor=measured_floor_sql("d2", min_conf, rescue=rescue))}
                      LIMIT 1
                  ){scope_sql}""",
            (ws, min_conf, min_conf, *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_eye_keypoint_stale(self, min_conf, scope_sql, scope_params, *, rescue=True):
        """Count eligible photos stamped under a non-current eye fingerprint."""
        from catalog_stamps import EYE_KP_FINGERPRINT_VERSION
        from repositories.subject_order import measured_floor_sql, measured_subject_sql, primary_order_sql
        ws = self.workspace_id_fn()
        row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT p.id) AS n
                FROM photos p
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                JOIN detections d
                  ON d.photo_id = p.id
                 AND {measured_subject_sql("d", rescue=rescue)}
                JOIN predictions pr ON pr.detection_id = d.id
                JOIN photo_masks pm
                  ON pm.photo_id = p.id
                 AND pm.variant = p.active_mask_variant
                 AND pm.detector_model = d.detector_model
                 AND pm.prompt_x = d.box_x
                 AND pm.prompt_y = d.box_y
                 AND pm.prompt_w = d.box_w
                 AND pm.prompt_h = d.box_h
                WHERE p.mask_path IS NOT NULL
                  AND p.active_mask_variant IS NOT NULL
                  AND p.eye_tenengrad IS NOT NULL
                  AND (p.eye_kp_fingerprint IS NULL
                       OR p.eye_kp_fingerprint != ?)
                  AND d.id = (
                      SELECT d2.id FROM detections d2
                      WHERE d2.photo_id = p.id
                        AND {measured_subject_sql("d2", rescue=rescue)}
                      ORDER BY {primary_order_sql("d2", floor=measured_floor_sql("d2", min_conf, rescue=rescue))}
                      LIMIT 1
                  ){scope_sql}""",
            (ws, min_conf, EYE_KP_FINGERPRINT_VERSION, min_conf, *scope_params),
        ).fetchone()
        return row["n"] or 0

    def count_eye_keypoint_attemptable(
        self, min_species_conf, min_conf, scope_sql, scope_params, *, rescue=True,
    ):
        """Count photos whose winning prediction the eye stage would attempt."""
        from repositories.subject_order import measured_floor_sql, measured_subject_sql, primary_order_sql
        ws = self.workspace_id_fn()
        # Window function pins the same per-photo prediction the stage
        # would pick (taxonomy-present first, then detector_conf desc,
        # then species_conf desc) so the attemptable filter is applied to
        # the *winner*, not to any prediction the photo happens to carry.
        # The labels_fingerprint subquery mirrors
        # list_photos_for_eye_keypoint_stage so re-classified detections
        # only contribute their latest prediction set. The selected-
        # primary and active-mask predicates mirror
        # list_photos_for_eye_keypoint_stage so predictions on non-primary
        # detections and photos with a stale mask are excluded from the
        # target — the stage cannot produce keypoints for those.
        row = self.conn.execute(
            f"""WITH ranked AS (
                    SELECT p.id AS photo_id,
                           pr.confidence AS species_conf,
                           pr.taxonomy_class,
                           ROW_NUMBER() OVER (
                               PARTITION BY p.id
                               ORDER BY
                                 CASE
                                     WHEN pr.taxonomy_class IS NOT NULL
                                       OR pr.scientific_name IS NOT NULL
                                     THEN 0 ELSE 1
                                 END,
                                 d.detector_confidence DESC,
                                 pr.confidence DESC
                           ) AS rn
                    FROM photos p
                    JOIN photo_workspace_visibility wf
                      ON wf.photo_id = p.id
                     AND wf.workspace_id = ?
                    JOIN detections d
                      ON d.photo_id = p.id
                     AND {measured_subject_sql("d", rescue=rescue)}
                    JOIN predictions pr ON pr.detection_id = d.id
                    JOIN photo_masks pm
                      ON pm.photo_id = p.id
                     AND pm.variant = p.active_mask_variant
                     AND pm.detector_model = d.detector_model
                     AND pm.prompt_x = d.box_x
                     AND pm.prompt_y = d.box_y
                     AND pm.prompt_w = d.box_w
                     AND pm.prompt_h = d.box_h
                    WHERE p.mask_path IS NOT NULL
                      AND p.active_mask_variant IS NOT NULL
                      AND d.id = (
                          SELECT d2.id FROM detections d2
                          WHERE d2.photo_id = p.id
                            AND {measured_subject_sql("d2", rescue=rescue)}
                          ORDER BY {primary_order_sql("d2", floor=measured_floor_sql("d2", min_conf, rescue=rescue))}
                          LIMIT 1
                      )
                      AND pr.labels_fingerprint = (
                          SELECT pr2.labels_fingerprint FROM predictions pr2
                          WHERE pr2.detection_id = pr.detection_id
                            AND pr2.classifier_model = pr.classifier_model
                          ORDER BY pr2.created_at DESC, pr2.id DESC
                          LIMIT 1
                      ){scope_sql}
                )
                SELECT COUNT(*) AS n FROM ranked
                WHERE rn = 1
                  AND taxonomy_class IN ('Aves', 'Mammalia')
                  AND species_conf >= ?""",
            (ws, min_conf, min_conf, *scope_params, min_species_conf),
        ).fetchone()
        return row["n"] or 0

    def _dashboard_overview(self, ws, scope_sql, scope_params):
        """The Dashboard's headline photo, folder and keyword counts."""
        return self.conn.execute(
            f"""SELECT COUNT(DISTINCT p.id) AS total_photos,
                       COUNT(DISTINCT p.folder_id) AS folder_count,
                       COUNT(DISTINCT ({identity_sql()})) AS keyword_count,
                       COUNT(DISTINCT CASE
                         WHEN f.status IN ('ok', 'partial') THEN p.id END
                       ) AS accessible_photos,
                       COUNT(DISTINCT CASE
                         WHEN f.status NOT IN ('ok', 'partial') THEN f.id END
                       ) AS missing_folder_count
                FROM photos p
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                JOIN folders f ON f.id = p.folder_id
                LEFT JOIN photo_keywords pk ON pk.photo_id = p.id
                LEFT JOIN keywords k ON k.id = pk.keyword_id
                WHERE 1=1{scope_sql}""",
            (ws, *scope_params),
        ).fetchone()

    def get_dashboard_headline(self, ws, scope_sql, scope_params):
        """Counts for the four overview cards and the offline-folder note."""
        overview = dict(self._dashboard_overview(ws, scope_sql, scope_params))
        pending_changes = self.conn.execute(
            f"""SELECT COUNT(*)
                FROM pending_changes pc
                JOIN photos p ON p.id = pc.photo_id
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                WHERE pc.workspace_id = ?{scope_sql}""",
            (ws, ws, *scope_params),
        ).fetchone()[0]

        overview["pending_changes"] = pending_changes
        return overview

    def library_attention(self, rel, preview_size, pending_sync, min_conf):
        """Photo gaps follow the view. Sync and duplicate review operate catalog-wide.

        Each ``offline_*`` count is the same gap among photos whose folder is
        offline. The catalog still knows it, and no job can close it until
        the folder is back, so a page reports it beside the reachable count."""
        from repositories.photos import append_location_status_filter

        missing = []
        append_location_status_filter(missing, "none")
        no_preview = "NOT EXISTS (SELECT 1 FROM preview_cache pc WHERE pc.photo_id=p.id AND pc.size=?)"
        gaps = self.conn.execute(
            f"""SELECT count(*) FILTER (WHERE {' AND '.join(missing)}) AS missing_location,
                       count(*) FILTER (WHERE ? AND {_REACHABLE_FOLDER} AND {no_preview}) AS missing_previews,
                       count(*) FILTER (WHERE {_OFFLINE_FOLDER}) AS offline_photos,
                       count(*) FILTER (WHERE {_OFFLINE_FOLDER} AND NOT {_classified_sql()}) AS offline_unclassified,
                       count(*) FILTER (WHERE ? AND {_OFFLINE_FOLDER} AND {no_preview}) AS offline_missing_previews
                FROM ({rel.sql}) s JOIN photos p ON p.id=s.id JOIN folders f ON f.id=p.folder_id""",
            [bool(preview_size), preview_size, min_conf, bool(preview_size), preview_size, *rel.params],
        ).fetchone()
        duplicates, offline_duplicates = self._duplicate_group_counts("", f" AND {LIBRARY_VISIBLE}", ())
        return {**dict(gaps), "preview_size": preview_size, "pending_sync": pending_sync,
                "duplicate_groups": duplicates, "offline_duplicate_groups": offline_duplicates}

    def library_charts(self, rel):
        """Library membership can span multiple grants. Its relation returns unique photo ids."""
        return self._dashboard_charts(f"JOIN ({rel.sql}) visible ON visible.id=p.id", rel.params)

    def _dashboard_charts(self, visibility_join, params):
        keywords, months, ratings, flags = self._dashboard_metadata_charts(visibility_join, params)
        hours, quality = self._dashboard_hour_and_quality(visibility_join, params)
        return {
            "top_keywords": [dict(r) for r in keywords],
            "photos_by_month": [dict(r) for r in months],
            "rating_distribution": [dict(r) for r in ratings],
            "flag_distribution": [dict(r) for r in flags],
            "photos_by_hour": [dict(r) for r in hours],
            "quality_distribution": [dict(r) for r in quality],
        }

    def _dashboard_metadata_charts(self, visibility_join, params):
        """Top keywords and the month, rating and flag distributions."""
        # The four pure-metadata aggregates below (top_keywords,
        # photos_by_month, rating_dist, flag_dist) intentionally don't filter
        # on folder status. They read DB-resident metadata that doesn't depend
        # on disk access, so an unmounted drive shouldn't blank the charts —
        # the dashboard should still describe the full workspace inventory.
        # Share taxon/place identity with Keywords and Browse. Unresolved
        # same-name tags stay separate until their identity is established.
        top_keywords = self.conn.execute(
            f"""WITH scoped_tags AS MATERIALIZED (
                 SELECT pk.keyword_id, pk.photo_id FROM photo_keywords pk
                 JOIN photos p ON p.id = pk.photo_id
                 {visibility_join}
               ), identified AS (
                 SELECT k.*, {identity_sql()} AS identity FROM keywords k
                 WHERE k.id IN (SELECT keyword_id FROM scoped_tags)
               ), canonical AS (
                 SELECT *, ROW_NUMBER() OVER (
                   PARTITION BY identity ORDER BY parent_id IS NOT NULL, id
                 ) AS rn FROM identified
               ), counts AS (
               SELECT k.identity, COUNT(DISTINCT pk.photo_id) AS photo_count
               FROM identified k
               JOIN scoped_tags pk ON pk.keyword_id = k.id
               GROUP BY k.identity
               )
               SELECT c.id, c.name, c.is_species, c.identity, counts.photo_count
               FROM counts JOIN canonical c ON c.identity = counts.identity AND c.rn = 1
               ORDER BY photo_count DESC, c.name, c.id
               LIMIT 30""",
            params,
        ).fetchall()

        photos_by_month = self.conn.execute(
            f"""SELECT substr(p.timestamp, 1, 7) as month, COUNT(*) as count
            FROM photos p
            {visibility_join}
            WHERE ({CAPTURE_DAY_SQL}) IS NOT NULL
            GROUP BY month
            ORDER BY month""",
            params,
        ).fetchall()

        rating_dist = self.conn.execute(
            f"""SELECT p.rating, COUNT(*) as count
            FROM photos p
            {visibility_join}
            GROUP BY p.rating
            ORDER BY p.rating""",
            params,
        ).fetchall()

        flag_dist = self.conn.execute(
            f"""SELECT p.flag, COUNT(*) as count
            FROM photos p
            {visibility_join}
            GROUP BY p.flag""",
            params,
        ).fetchall()
        return top_keywords, photos_by_month, rating_dist, flag_dist

    def _dashboard_classification_counts(
        self, ws, min_conf, scope_sql, scope_params,
    ):
        """Prediction review status and classified-photo counts."""

        # Review status lives in prediction_review (library-scoped).
        # Left-joining lets us count pending rows (those without a review row)
        # and bucket them into the pending column via COALESCE.
        #
        # Filter by detector_confidence so dashboard status counts stay in
        # sync with what the UI threshold actually shows, and scope to the
        # most recent labels_fingerprint per (detection, classifier_model)
        # so stale-label predictions from a prior label set don't drift the
        # totals away from the active labeling context.
        rows = self.conn.execute(
            f"""WITH eligible AS MATERIALIZED (
               SELECT d.photo_id, {prediction_review_status()} AS status,
                      f.status IN ('ok', 'partial') AS accessible
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = p.id AND wf.workspace_id = ?
               LEFT JOIN folders f ON f.id = p.folder_id
               {prediction_review_join('pr')}
               WHERE {retained_region_sql('d')}
                 AND pr.labels_fingerprint = (
                    SELECT pr2.labels_fingerprint FROM predictions pr2
                    WHERE pr2.detection_id = pr.detection_id
                      AND pr2.classifier_model = pr.classifier_model
                    ORDER BY pr2.created_at DESC, pr2.id DESC
                    LIMIT 1
                 ){scope_sql}
               )
               SELECT NULL AS status, COUNT(DISTINCT photo_id) AS count,
                      COUNT(DISTINCT CASE WHEN accessible THEN photo_id END) AS accessible_count
               FROM eligible
               UNION ALL
               SELECT status, COUNT(*), NULL FROM eligible GROUP BY status
               ORDER BY status""",
            (ws, ws, min_conf, *scope_params),
        ).fetchall()
        # NULL sorts first. The totals row also exists for an empty scope.
        totals = rows[0]
        statuses = [{"status": row["status"], "count": row["count"]} for row in rows[1:]]
        return statuses, totals["count"], totals["accessible_count"]

    def _dashboard_hour_and_quality(self, visibility_join, params):
        """The capture-hour and quality-score distributions."""
        # photos_by_hour and quality_dist are also pure-metadata aggregates;
        # see the comment above the top_keywords block for the rationale.
        photos_by_hour = self.conn.execute(
            f"""SELECT CAST(substr(p.timestamp, 12, 2) AS INTEGER) as hour, COUNT(*) as count
            FROM photos p
            {visibility_join}
            WHERE p.timestamp IS NOT NULL AND length(p.timestamp) >= 13
            GROUP BY hour
            ORDER BY hour""",
            params,
        ).fetchall()

        quality_dist = self.conn.execute(
            f"""SELECT
                CASE
                    WHEN p.quality_score IS NULL THEN -1
                    ELSE CAST(p.quality_score * 10 AS INTEGER)
                END as bucket,
                COUNT(*) as count
            FROM photos p
            {visibility_join}
            GROUP BY bucket
            ORDER BY bucket""",
            params,
        ).fetchall()
        return photos_by_hour, quality_dist

    def _dashboard_gap_counts(
        self, ws, min_conf, preview_size, scope_sql, scope_params,
        location_conditions,
    ):
        """Detected photos and the Needs Attention gap counts."""

        # min_conf already hoisted at top of get_dashboard_stats.
        # No folder-status filter — detections persist in the DB regardless
        # of disk presence, and prediction_status / classified_count above
        # don't filter either, so detected_count must match to keep the
        # dashboard's classified-vs-detected ratio internally consistent
        # when a folder is offline.
        detected_count = self.conn.execute(
            f"""SELECT COUNT(DISTINCT d.photo_id)
               FROM detections d
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               WHERE wf.workspace_id = ?
                 AND {retained_region_sql('d')}{scope_sql}""",
            (ws, min_conf, *scope_params),
        ).fetchone()[0]

        scope = (ws, scope_sql, scope_params)
        missing_location, offline_missing_location = self._missing_location_counts(scope, location_conditions)
        missing_previews, offline_missing_previews = self._missing_preview_counts(scope, preview_size)
        duplicate_groups, offline_duplicate_groups = self._duplicate_group_counts(
            _VISIBILITY_JOIN, scope_sql, (ws, *scope_params),
        )
        return detected_count, {
            "missing_location": missing_location,
            "missing_previews": missing_previews,
            "duplicate_groups": duplicate_groups,
            "offline_missing_location": offline_missing_location,
            "offline_missing_previews": offline_missing_previews,
            "offline_duplicate_groups": offline_duplicate_groups,
        }

    def _missing_location_counts(self, scope, location_conditions):
        """Photos with no map location, as ``(reachable, offline)`` by their folder."""
        ws, scope_sql, scope_params = scope
        return tuple(self.conn.execute(
            f"""SELECT COUNT(DISTINCT CASE WHEN {_REACHABLE_FOLDER} THEN p.id END),
                       COUNT(DISTINCT CASE WHEN {_OFFLINE_FOLDER} THEN p.id END)
                FROM photos p
                {_VISIBILITY_JOIN}
                JOIN folders f ON f.id = p.folder_id
                WHERE {' AND '.join(location_conditions)}{scope_sql}""",
            (ws, *scope_params),
        ).fetchone())

    def _missing_preview_counts(self, scope, preview_size):
        """Photos with no cached preview of ``preview_size``, as ``(reachable, offline)``."""
        if not preview_size:
            return 0, 0
        ws, scope_sql, scope_params = scope
        return tuple(self.conn.execute(
            f"""SELECT COUNT(DISTINCT CASE WHEN {_REACHABLE_FOLDER} THEN p.id END),
                       COUNT(DISTINCT CASE WHEN {_OFFLINE_FOLDER} THEN p.id END)
                FROM photos p
                {_VISIBILITY_JOIN}
                JOIN folders f ON f.id = p.folder_id
                LEFT JOIN preview_cache pc
                  ON pc.photo_id = p.id AND pc.size = ?
                WHERE pc.photo_id IS NULL{scope_sql}""",
            (ws, preview_size, *scope_params),
        ).fetchone())

    def _duplicate_group_counts(self, visibility_join, scope_sql, params):
        """Duplicate groups as ``(reachable, offline)``.

        A reachable group has two or more copies in reachable folders. An
        offline group only forms once the copies in offline folders are
        counted, so nothing can resolve it until those folders are back."""
        reachable, every = self.conn.execute(
            f"""SELECT COALESCE(SUM(reachable > 1), 0), COUNT(*) FROM (
                  SELECT SUM(CASE WHEN {_REACHABLE_FOLDER} THEN 1 ELSE 0 END) AS reachable
                  FROM photos p
                  {visibility_join}
                  JOIN folders f ON f.id = p.folder_id
                  WHERE p.file_hash IS NOT NULL
                    AND COALESCE(p.flag, 'none') != 'rejected'{scope_sql}
                  GROUP BY p.file_hash
                  HAVING COUNT(*) > 1
                )""",
            params,
        ).fetchone()
        return reachable, every - reachable

    def get_dashboard(
        self, min_conf, preview_size, scope_sql, scope_params,
        location_conditions,
    ):
        """Scoped aggregate statistics and actionable gaps for the Dashboard.

        ``location_conditions`` is the Browse "no location" predicate list
        (``Database._append_location_status_filter(..., "none")``).
        """
        ws = self.workspace_id_fn()

        overview = self.get_dashboard_headline(ws, scope_sql, scope_params)
        charts = self._dashboard_charts(
            f"JOIN photo_workspace_visibility wf ON wf.photo_id = p.id AND wf.workspace_id = ?{scope_sql}",
            (ws, *scope_params),
        )
        (
            prediction_status, classified_count, accessible_classified_count,
        ) = self._dashboard_classification_counts(
            ws, min_conf, scope_sql, scope_params,
        )
        detected_count, gaps = self._dashboard_gap_counts(
            ws, min_conf, preview_size, scope_sql, scope_params,
            location_conditions,
        )

        offline_photos = overview["total_photos"] - overview["accessible_photos"]
        offline_classified = classified_count - accessible_classified_count
        return {
            **charts,
            "prediction_status": prediction_status,
            "classified_count": classified_count,
            "detected_count": detected_count,
            **overview,
            "attention": {
                "unclassified": max(
                    0,
                    overview["accessible_photos"] - accessible_classified_count,
                ),
                "preview_size": preview_size,
                "preview_enabled": bool(preview_size),
                "pending_sync": overview["pending_changes"],
                "offline_photos": offline_photos,
                "offline_unclassified": max(0, offline_photos - offline_classified),
                **gaps,
            },
        }
