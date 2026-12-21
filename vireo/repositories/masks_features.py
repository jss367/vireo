"""Persistence for SAM masks, pipeline features, and embeddings.

``photo_masks``, ``photo_embeddings``, ``subject_raw_analysis`` and the
feature columns on ``photos`` are catalog-wide: a mask or an embedding is a
pure function of the photo and the model that produced it. The selectors
that the pipeline page and stages read (variant coverage, the SAM rerun
warning, the mask and eye-keypoint stage queues, stored embeddings) are
scoped to the active workspace through ``self.workspace_id``, which resolves
``workspace_id_fn`` (``Database._ws_id``) when read: each of them reads it
before running any SQL, so with no workspace active they raise
``RuntimeError`` having touched nothing. Building the repository never
resolves it, and the photo- and variant-keyed methods never read it.

Callers reach it as ``db.masks_features`` (a fresh repository per access,
see ``Database.masks_features``); there are no forwarding wrappers on
``Database``. It keeps everything that is not SQL: the workspace detector
floor (``get_effective_config``), the photo-scope clause (``StatsRepository.scope_clause``),
and the workspace guard on embedding writes. The masks directory arrives
as a value; the cleanup deletes remove files through ``remove_file``
(``safe_remove_mask_file``, the containment check) between the reads and
the ``DELETE``.
"""

import json
import logging
import os
import sqlite3
import stat
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, fields
from typing import Any

from repositories import UNSET
from repositories.photo_sql import CURRENT_SEGMENTATION_MISS_SQL, SEGMENTATION_INPUTS_SQL
from repositories.photo_visibility import photo_visible_in_workspace_sql
from repositories.retained_regions import retained_region_sql
from sql_chunks import chunked

# A migration stopped trusting the mask (``photo_masks.set_aside_by``). Only
# the mask stage, which checks the mask against the original, may use it again.
SET_ASIDE_MASK_MSG = (
    "This mask was set aside by an upgrade; run Process to check it against the original"
)
_SET_ASIDE_CLEARED = (
    "set_aside_by=NULL, set_aside_reason=NULL, set_aside_active=0, "
    "set_aside_embedding=NULL, set_aside_embedding_variant=NULL"
)


@dataclass(frozen=True)
class MaskQuality:
    """The subject measurements stored on a ``photo_masks`` row.

    Each field is the column of the same name; None stores NULL (not yet
    measured). ``subject_size`` is the fraction of the frame the mask
    covers; the rest are the ``quality.compute_*`` features of the masked
    subject and ``quality_input_recipe`` names the pixels they were read
    from. ``subject_detail`` / ``subject_detail_px`` are
    ``quality.compute_subject_detail``, the fixed-scale sharpness that is
    comparable across encounters.
    """

    subject_size: float | None = None
    subject_tenengrad: float | None = None
    bg_tenengrad: float | None = None
    crop_complete: float | None = None
    quality_input_recipe: str | None = None
    subject_clip_high: float | None = None
    subject_clip_low: float | None = None
    subject_y_median: float | None = None
    bg_separation: float | None = None
    phash_crop: str | None = None
    noise_estimate: float | None = None
    subject_detail: float | None = None
    subject_detail_px: float | None = None
    comparison_inputs: str | None = None


@dataclass(frozen=True)
class PipelineFeatures:
    """A patch of the pipeline feature columns on one ``photos`` row.

    Each field is the column of the same name. A field left at ``UNSET`` is
    not written; an explicit None clears the column.
    """

    mask_path: Any = UNSET
    subject_tenengrad: Any = UNSET
    bg_tenengrad: Any = UNSET
    crop_complete: Any = UNSET
    bg_separation: Any = UNSET
    subject_clip_high: Any = UNSET
    subject_clip_low: Any = UNSET
    subject_y_median: Any = UNSET
    phash_crop: Any = UNSET
    noise_estimate: Any = UNSET
    eye_x: Any = UNSET
    eye_y: Any = UNSET
    eye_conf: Any = UNSET
    eye_tenengrad: Any = UNSET
    eye_kp_fingerprint: Any = UNSET
    quality_input_recipe: Any = UNSET
    subject_detail: Any = UNSET
    subject_detail_px: Any = UNSET

    def columns(self) -> dict[str, Any]:
        """The columns this patch writes, in field order."""
        return {
            f.name: getattr(self, f.name)
            for f in fields(self)
            if getattr(self, f.name) is not UNSET
        }


def _first_eye_stage_row_per_photo(rows: Sequence[sqlite3.Row]) -> list[dict[str, Any]]:
    """The best-ordered row for each photo, as the eye stage consumes it."""
    seen = set()
    result = []
    for r in rows:
        if r["id"] in seen:
            continue
        seen.add(r["id"])
        result.append({
            "id": r["id"],
            "folder_id": r["folder_id"],
            "filename": r["filename"],
            "width": r["width"],
            "height": r["height"],
            "mask_path": r["mask_path"],
            "detection_id": r["detection_id"],
            "box_x": r["box_x"],
            "box_y": r["box_y"],
            "box_w": r["box_w"],
            "box_h": r["box_h"],
            "species_conf": r["species_conf"],
            "taxonomy_class": r["taxonomy_class"],
            "scientific_name": r["scientific_name"],
            "species": r["species"],
        })
    return result


log = logging.getLogger(__name__)


def safe_remove_mask_file(masks_dir: str | None, path: str | None) -> None:
    """``os.remove`` ``path`` only if it resolves inside ``masks_dir``.

    ``masks_dir`` is the realpath of the catalog's masks directory
    (``Database._masks_dir_real``), or None when it cannot be resolved, in
    which case nothing is removed. The user-triggerable storage cleanup endpoints feed
    ``photo_masks.path`` straight into this; without the realpath
    containment check, a corrupted or migrated row pointing at
    ``/etc/...`` could cause arbitrary file deletion. Mirrors the
    defense already in place on ``/api/masks/<pid>/<variant>.png``.
    """
    if not path:
        return
    if masks_dir is None:
        log.warning(
            "Refusing to remove mask file %s (no masks dir resolved)",
            path,
        )
        return
    try:
        abs_path = os.path.realpath(path)
    except OSError:
        log.warning("Failed to resolve mask path %s", path)
        return
    if not (abs_path == masks_dir
            or abs_path.startswith(masks_dir + os.sep)):
        log.warning(
            "Refusing to remove mask file %s outside masks dir %s",
            path, masks_dir,
        )
        return
    try:
        if os.path.isfile(abs_path):
            os.remove(abs_path)
    except OSError:
        log.warning("Failed to remove mask file %s", abs_path)


class MasksFeaturesRepository:
    def __init__(
        self,
        conn: sqlite3.Connection,
        workspace_id_fn: Callable[[], int],
        *,
        masks_dir: str | None,
    ) -> None:
        self.conn = conn
        self.workspace_id_fn = workspace_id_fn
        # The realpath of the masks directory; file deletes stay inside it.
        self.masks_dir = masks_dir

    def remove_file(self, path: str | None) -> None:
        """Delete a mask file, only inside the masks directory."""
        safe_remove_mask_file(self.masks_dir, path)

    def record_segmentation_miss(
        self, photo_id: int, detection_id: int, variant: str, generation: str | None,
    ) -> None:
        """Save a negative answer separately from the last successful mask."""
        self.conn.execute(
            f"""UPDATE photos AS p SET segmentation_miss = json_object(
                    'detection_id', md.id, 'variant', ?,
                    'inputs', {SEGMENTATION_INPUTS_SQL}, 'generation', ?)
                FROM detections md
                WHERE p.id = ? AND md.photo_id = p.id AND md.id = ?""",
            (variant, generation, photo_id, detection_id),
        )

    def clear_segmentation_miss(self, photo_id: int) -> None:
        """Drop a saved negative answer once the active mask is confirmed current."""
        self.conn.execute(
            "UPDATE photos SET segmentation_miss = NULL "
            "WHERE id = ? AND segmentation_miss IS NOT NULL",
            (photo_id,),
        )

    def segmentation_miss(
        self, photo_id: int, detection_id: int, variant: str | None,
    ) -> dict[str, Any] | None:
        """Return a matching answer using catalog data alone, even offline."""
        row = self.conn.execute(
            f"""SELECT p.segmentation_miss FROM photos p
                WHERE p.id = ? AND {CURRENT_SEGMENTATION_MISS_SQL}
                  AND json_extract(p.segmentation_miss, '$.detection_id') = ?
                  AND json_extract(p.segmentation_miss, '$.variant') = ?""",
            (photo_id, detection_id, variant or "sam2-small"),
        ).fetchone()
        return json.loads(row[0]) if row else None

    def retire_prompt_masks(self, photo_id: int, detector_model: str, box: Mapping[str, float]) -> None:
        """Retire the changed prompt while preserving other regions and immutable files."""
        self.conn.execute("""DELETE FROM photo_masks WHERE photo_id=? AND detector_model=?
            AND prompt_x=? AND prompt_y=? AND prompt_w=? AND prompt_h=?""",
            (photo_id, detector_model, *(box[k] for k in "xywh")))

    def drop_cache_entry(
        self, photo_id: int, variant: str, path: str | None,
    ) -> bool:
        """Invalidate a cached mask: drop its row, its projection, and the file.

        A best-effort unlink alone is not enough. ``remove_file`` logs
        and returns without raising when the masks dir is unresolved,
        the stored path is outside it, or ``os.remove`` fails, so the
        row still points at the corrupt PNG and the next run's
        ``os.path.isfile`` check reuses it. Deleting the row makes the
        next pass see a clean cache miss and regenerate the mask from
        scratch regardless of whether the file actually left disk.

        The DELETE pins the row to the supplied ``path`` so that a
        concurrent writer that has already published a replacement
        generation (mask files use unique generation paths) is not
        discarded: when the caller measured an older generation that
        has since been superseded, the DELETE matches nothing and we
        return ``False`` without unlinking the fresh file or clearing
        the projection. The caller uses that to skip counting a
        spurious invalidation.

        When the delete matches, also clear the denormalized projection
        on ``photos`` if it still names this exact (variant, path); a
        later activation of another variant or another generation of
        the same variant stays untouched. The unlink runs only after
        the row and projection are gone, so the file is not removed
        while something still references it. No commit — the caller
        owns it.
        """
        cur = self.conn.execute(
            "DELETE FROM photo_masks WHERE photo_id=? AND variant=? AND path=?",
            (photo_id, variant, path),
        )
        if cur.rowcount <= 0:
            return False
        # Clear the eye projection too: ``eye_kp_fingerprint`` is the only
        # thing that makes ``list_photos_for_eye_keypoint_stage`` skip a
        # photo, and the stored fingerprint describes the dropped mask. If
        # the pipeline's current fingerprint version happens to match it,
        # the regenerated mask would never be fed to the eye stage and
        # ``eye_x``/``eye_y``/``eye_conf``/``eye_tenengrad`` would stay
        # pinned to the discarded generation.
        self.conn.execute(
            "UPDATE photos SET mask_path=NULL, active_mask_variant=NULL, "
            "subject_size=NULL, subject_tenengrad=NULL, bg_tenengrad=NULL, "
            "crop_complete=NULL, quality_input_recipe=NULL, "
            "subject_clip_high=NULL, subject_clip_low=NULL, "
            "subject_y_median=NULL, bg_separation=NULL, phash_crop=NULL, "
            "noise_estimate=NULL, subject_detail=NULL, subject_detail_px=NULL, "
            "eye_x=NULL, eye_y=NULL, eye_conf=NULL, eye_tenengrad=NULL, "
            "eye_kp_fingerprint=NULL "
            "WHERE id=? AND active_mask_variant=? AND mask_path=?",
            (photo_id, variant, path),
        )
        self.remove_file(path)
        return True

    @property
    def workspace_id(self) -> int:
        """The active workspace id, resolved at each read (raises if none)."""
        return self.workspace_id_fn()

    # -- mask rows -----------------------------------------------------------

    def get_mask(self, photo_id: int, variant: str) -> dict[str, Any] | None:
        """The ``photo_masks`` row for ``(photo_id, variant)`` as a dict, or None."""
        row = self.conn.execute(
            "SELECT * FROM photo_masks WHERE photo_id=? AND variant=?",
            (photo_id, variant),
        ).fetchone()
        return dict(row) if row else None

    def active_measurements(self, photo_ids: Sequence[int]) -> dict[int, dict[str, Any]]:
        """Read the current mask measurements for all photos in one comparison."""
        result = {}
        for batch in chunked(photo_ids):
            placeholders = ",".join("?" for _ in batch)
            rows = self.conn.execute(
                f"""SELECT pm.* FROM photos p JOIN photo_masks pm
                    ON pm.photo_id=p.id AND pm.variant=p.active_mask_variant AND pm.path=p.mask_path
                    WHERE p.id IN ({placeholders})""", batch,
            )
            result.update((row["photo_id"], dict(row)) for row in rows)
        return result

    def list_masks_for_photo(self, photo_id: int) -> list[dict[str, Any]]:
        """Every ``photo_masks`` row of one photo as dicts, newest first."""
        rows = self.conn.execute(
            "SELECT * FROM photo_masks WHERE photo_id=? ORDER BY created_at DESC",
            (photo_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def active_variant(self, photo_id: int) -> str | None:
        """The photo's ``active_mask_variant``, or None (unset or unknown id)."""
        row = self.conn.execute(
            "SELECT active_mask_variant FROM photos WHERE id=?", (photo_id,)
        ).fetchone()
        return row["active_mask_variant"] if row else None

    def photo_mask_path(self, photo_id: int) -> str | None:
        """The photo's denormalized ``mask_path``, or None (unset or unknown id)."""
        row = self.conn.execute(
            "SELECT mask_path FROM photos WHERE id = ?", (photo_id,)
        ).fetchone()
        return row["mask_path"] if row else None

    def active_prompt_detection(
        self, photo_id: int, *, include_mask_path: bool = False, include_eye_source: bool = False,
    ) -> sqlite3.Row | None:
        """The exact detection that authored the active, denormalized mask.

        A validated contextual rescue may activate a below-floor prompt. Do
        not lower the normal floor or substitute an arbitrary weak box: match
        the active variant, path, detector model and all prompt coordinates.
        The media caller has already checked workspace visibility. Include
        ``active_mask_path`` to capture the mask and its owner in one read.
        """
        mask_column = ", p.mask_path AS active_mask_path" if include_mask_path else ""
        if include_eye_source:
            # Freeze the exact prompt, photo keypoint and source together.
            mask_column += (", pm.variant, pm.path, pm.prompt_x, pm.prompt_y, pm.prompt_w, pm.prompt_h,"
                            " p.eye_x, p.eye_y, p.eye_conf, p.eye_kp_fingerprint")
        matches = self.conn.execute(
            f"""SELECT d.*{mask_column} FROM photos p
               JOIN photo_masks pm ON pm.photo_id = p.id
                AND pm.variant = p.active_mask_variant AND pm.path = p.mask_path
               JOIN detections d ON d.photo_id = p.id
                AND d.detector_model = pm.detector_model
                AND d.box_x = pm.prompt_x AND d.box_y = pm.prompt_y
                AND d.box_w = pm.prompt_w AND d.box_h = pm.prompt_h
               WHERE p.id = ? AND d.category = 'animal'
                 AND d.detector_model != 'full-image'
               LIMIT 2""",
            (photo_id,),
        ).fetchall()
        return matches[0] if len(matches) == 1 else None

    def photo_mask_state(self, photo_id: int) -> sqlite3.Row | None:
        """Row (``active_mask_variant``, ``dino_embedding_variant``,
        ``quality_input_recipe``) of the photo's mask-derived state, or None.

        A cached mask is only current when the photo row still names its
        variant and the embedding variant, with no recipe-rendered quality
        input in the way.
        """
        return self.conn.execute(
            "SELECT active_mask_variant, "
            "dino_embedding_variant, quality_input_recipe FROM photos "
            "WHERE id = ?",
            (photo_id,),
        ).fetchone()

    def set_active_variant(
        self, photo_id: int, variant: str, min_conf: float, *,
        weak_rescue_min_conf: float | None = None, allow_set_aside: bool = False,
    ) -> None:
        """Activate ``variant`` for ``photo_id`` against the ``min_conf`` floor.

        ``min_conf`` is the active workspace's ``detector_confidence``,
        resolved by the façade. A mask a migration set aside is refused
        unless ``allow_set_aside``, which only ``reactivate_set_aside`` passes.
        """
        # Resolve the effective primary detection the same way both
        # mask-extraction paths do: the top-ordered non-full-image
        # detection above the workspace's current detector_confidence
        # floor. ``photo_subject_state.detection_id`` can lag when the
        # floor changes (workspace override, or another workspace
        # sharing this photo runs with a different floor), so checking
        # the mask's prompt against the cached state would reject a
        # mask that extraction just produced from the current primary.
        from repositories.subject_order import primary_order_sql
        detector_filter = ""
        if weak_rescue_min_conf is not None:
            # Only the pipeline's validated contextual rescue may lower the
            # floor. Bulk activation has no such context and rejects by default.
            # A reviewer's region stays a candidate, as in extraction.
            min_conf = weak_rescue_min_conf
            detector_filter = "AND detector_model IN ('megadetector-v6', 'reviewer-selected') "
        row = self.conn.execute(
            f"SELECT pm.*, d.detector_model AS primary_model, "
            f"d.box_x AS primary_x, d.box_y AS primary_y, "
            f"d.box_w AS primary_w, d.box_h AS primary_h "
            f"FROM photo_masks pm LEFT JOIN detections d ON d.id=("
            f"SELECT id FROM detections WHERE photo_id=pm.photo_id "
            f"AND {retained_region_sql()} AND detector_model!='full-image' "
            f"AND category='animal' {detector_filter} "
            f"ORDER BY {primary_order_sql()} LIMIT 1) "
            f"WHERE pm.photo_id=? AND pm.variant=?",
            (min_conf, photo_id, variant),
        ).fetchone()
        if row is None:
            raise ValueError(
                f"No photo_masks row for photo {photo_id} variant {variant!r}"
            )
        if row["set_aside_by"] is not None and not allow_set_aside:
            raise ValueError(SET_ASIDE_MASK_MSG)
        if row["primary_model"] is not None:
            # A primary detection sits above the workspace's current floor:
            # it must match the mask exactly, otherwise the mask represents
            # a different subject.
            if (row["detector_model"] != row["primary_model"]
                    or any(row["prompt_" + k] != row["primary_" + k] for k in "xywh")):
                raise ValueError("This mask belongs to another subject; run mask extraction for the primary subject")
        else:
            # Preserve pre-detection migration rows, but never reactivate an
            # orphan or a below-floor detection without explicit rescue context.
            has_detection_context = self.conn.execute(
                "SELECT 1 WHERE EXISTS (SELECT 1 FROM detections WHERE photo_id=? "
                "AND detector_model!='full-image') OR EXISTS (SELECT 1 FROM detector_runs "
                "WHERE photo_id=? AND detector_model!='full-image')",
                (photo_id, photo_id),
            ).fetchone()
            if has_detection_context:
                raise ValueError("This mask belongs to another subject; run mask extraction for the primary subject")
        self.conn.execute(
            "UPDATE photos SET segmentation_miss=NULL, mask_path=?, active_mask_variant=?, "
            "subject_size=?, subject_tenengrad=?, bg_tenengrad=?, "
            "crop_complete=?, quality_input_recipe=?, subject_clip_high=?, subject_clip_low=?, "
            "subject_y_median=?, bg_separation=?, phash_crop=?, noise_estimate=?, "
            "subject_detail=?, subject_detail_px=? WHERE id=?",
            (row["path"], variant, row["subject_size"],
             row["subject_tenengrad"], row["bg_tenengrad"],
             row["crop_complete"], row["quality_input_recipe"],
             row["subject_clip_high"], row["subject_clip_low"], row["subject_y_median"],
             row["bg_separation"], row["phash_crop"], row["noise_estimate"],
             row["subject_detail"], row["subject_detail_px"], photo_id),
        )

    def reactivate_set_aside(
        self, photo_id: int, variant: str, min_conf: float, *,
        weak_rescue_min_conf: float | None = None,
    ) -> bool:
        """Put a mask a migration set aside back in use; True when it is active again.

        The caller has proven the mask as it proves any cached one: its
        prompt and detector are the primary subject's, its file is on disk
        and it lies in today's decoded frame. Only a mask that was the
        photo's active one comes back, with the subject embedding the photo
        held beside it, and only while the photo has no active mask and its
        embedding variant is still the one that embedding was made with.
        Otherwise the row stays set aside and the stage makes the mask
        again, which replaces it. Does not commit.
        """
        row = self.conn.execute(
            "SELECT pm.set_aside_embedding FROM photo_masks pm JOIN photos p ON p.id=pm.photo_id "
            "WHERE pm.photo_id=? AND pm.variant=? AND pm.set_aside_by IS NOT NULL "
            "AND pm.set_aside_active=1 AND p.mask_path IS NULL AND p.active_mask_variant IS NULL "
            "AND p.dino_embedding_variant IS pm.set_aside_embedding_variant",
            (photo_id, variant),
        ).fetchone()
        if row is None:
            return False
        try:
            self.set_active_variant(
                photo_id, variant, min_conf,
                weak_rescue_min_conf=weak_rescue_min_conf, allow_set_aside=True,
            )
        except ValueError:
            # The floor this resolves the primary at names another subject.
            return False
        self.conn.execute(
            f"UPDATE photo_masks SET {_SET_ASIDE_CLEARED} WHERE photo_id=? AND variant=?",
            (photo_id, variant),
        )
        self.conn.execute(
            "UPDATE photos SET dino_subject_embedding=? WHERE id=?",
            (row["set_aside_embedding"], photo_id),
        )
        return True

    def count_set_aside(self) -> list[dict[str, Any]]:
        """Masks migrations set aside that nothing has proven or replaced yet.

        One entry per migration and reason, catalog-wide: ``set_aside_by``,
        ``set_aside_reason``, ``masks`` and how many of them were ``active``.
        """
        return [dict(row) for row in self.conn.execute(
            "SELECT set_aside_by, set_aside_reason, COUNT(*) AS masks, "
            "COALESCE(SUM(set_aside_active), 0) AS active FROM photo_masks "
            "WHERE set_aside_by IS NOT NULL GROUP BY set_aside_by, set_aside_reason "
            "ORDER BY set_aside_by"
        )]

    def set_subject_detail(
        self, photo_id: int, variant: str, subject_detail: float, subject_detail_px: float | None,
        *, expected_path: str,
    ) -> None:
        """Record a later detail measurement on an existing mask row.

        The mask stage measures cached masks that predate the measurement
        without rerunning SAM. The photos row follows only while the
        variant is the photo's active one, so the denormalized columns
        never describe another variant's mask. Match the measured file so a
        concurrent eviction or replacement leaves the new state untouched. Does not commit.
        """
        updated = self.conn.execute(
            "UPDATE photo_masks SET subject_detail=?, subject_detail_px=? WHERE photo_id=? AND variant=? AND path=?",
            (subject_detail, subject_detail_px, photo_id, variant, expected_path),
        )
        if updated.rowcount == 0:
            raise ValueError("Cached mask changed during detail measurement; retry mask extraction")
        self.conn.execute(
            "UPDATE photos SET subject_detail=?, subject_detail_px=? "
            "WHERE id=? AND active_mask_variant=?",
            (subject_detail, subject_detail_px, photo_id, variant),
        )

    # -- storage cleanup -----------------------------------------------------

    def delete_for_variant(self, variant: str) -> int:
        """Delete all photo_masks rows + files for a variant (no commit).

        Refuses (``ValueError``) if the variant is active for any photo
        (caller must switch active first). Files go through ``remove_file``,
        the façade's contained delete. Returns the number of rows deleted.
        """
        active_count = self.conn.execute(
            "SELECT COUNT(*) FROM photos WHERE active_mask_variant=?",
            (variant,),
        ).fetchone()[0]
        if active_count > 0:
            raise ValueError(
                f"Variant {variant!r} is active for {active_count} photo(s); "
                "switch active variant before deleting"
            )
        rows = self.conn.execute(
            "SELECT path FROM photo_masks WHERE variant=?", (variant,),
        ).fetchall()
        for r in rows:
            self.remove_file(r["path"])
        self.conn.execute("DELETE FROM photo_masks WHERE variant=?", (variant,))
        return len(rows)

    def delete_inactive(self) -> int:
        """Delete all photo_masks rows + files except the active variant
        per photo (no commit). Returns the number of rows deleted.

        Photos whose ``active_mask_variant IS NULL`` are skipped entirely
        (we never delete the only mask we know about). The user must
        promote a variant to active first via the pipeline page; the
        sentinel migration variant ``'unknown'`` is set as active for
        legacy photos, so this is only the partial-state case where a
        prior pipeline run wrote ``photo_masks`` but crashed before
        ``set_active_mask_variant`` ran.
        """
        rows = self.conn.execute(
            "SELECT pm.photo_id, pm.variant, pm.path FROM photo_masks pm "
            "JOIN photos p ON p.id = pm.photo_id "
            "WHERE p.active_mask_variant IS NOT NULL "
            "  AND p.active_mask_variant != pm.variant"
        ).fetchall()
        for r in rows:
            self.remove_file(r["path"])
            self.conn.execute(
                "DELETE FROM photo_masks WHERE photo_id=? AND variant=?",
                (r["photo_id"], r["variant"]),
            )
        return len(rows)

    @staticmethod
    def _stale_query(detector_confidence: float | None) -> tuple[str, tuple[float, ...]]:
        from repositories.subject_order import primary_order_sql
        if detector_confidence is None:
            conf_pred = ""
            params = ()
        else:
            conf_pred = f" AND {retained_region_sql('d2')}"
            params = (detector_confidence,)
        return (
            f"""
            SELECT pm.photo_id, pm.variant, pm.path,
                   pm.detector_model, pm.prompt_x, pm.prompt_y,
                   pm.prompt_w, pm.prompt_h
              FROM photo_masks pm
             WHERE NOT EXISTS (
                SELECT 1 FROM photos p
                 WHERE p.id = pm.photo_id AND p.active_mask_variant = pm.variant
             )
               AND NOT EXISTS (
                SELECT 1 FROM detections d
                 WHERE d.id = (
                       SELECT d2.id
                         FROM detections d2
                        WHERE d2.photo_id = pm.photo_id
                          AND d2.detector_model != 'full-image'
                          {conf_pred}
                        ORDER BY {primary_order_sql("d2")}
                        LIMIT 1
                   )
                   AND d.detector_model = pm.detector_model
                   AND d.box_x = pm.prompt_x
                   AND d.box_y = pm.prompt_y
                   AND d.box_w = pm.prompt_w
                   AND d.box_h = pm.prompt_h
             )
            """,
            params,
        )

    def find_stale(self, detector_confidence: float | None = None) -> list[dict[str, Any]]:
        """Return stale masks eligible for cleanup, excluding the active variant per photo.

        Selection uses the same primary-subject ordering as extraction
        (``repositories.subject_order.primary_order_sql``). When supplied, ``detector_confidence`` hides
        boxes below the workspace floor before selection. A mask matching a
        secondary or now-hidden detection is stale even if its row remains
        cached for later reuse.
        """
        sql, params = self._stale_query(detector_confidence)
        return [dict(row) for row in self.conn.execute(sql, params)]

    def count_stale(self, detector_confidence: float | None = None) -> int:
        sql, params = self._stale_query(detector_confidence)
        return self.conn.execute(f"SELECT COUNT(*) FROM ({sql})", params).fetchone()[0]

    def delete_stale(self, stale: Iterable[dict[str, Any]]) -> int:
        """Remove rows + files for the ``stale`` masks (a ``find_stale``
        result), skipping active variants (no commit). Returns the count."""
        deleted = 0
        for s in stale:
            is_active = self.conn.execute(
                "SELECT 1 FROM photos WHERE id=? AND active_mask_variant=?",
                (s["photo_id"], s["variant"]),
            ).fetchone()
            if is_active:
                continue
            self.remove_file(s["path"])
            self.conn.execute(
                "DELETE FROM photo_masks WHERE photo_id=? AND variant=?",
                (s["photo_id"], s["variant"]),
            )
            deleted += 1
        return deleted

    # -- coverage and summaries ----------------------------------------------

    def variant_coverage(self) -> list[dict[str, Any]]:
        """Per-variant photo coverage in the **active workspace**.

        photo_masks rows are global (a single mask file is shared across
        workspaces), but the pipeline page wants workspace-scoped numbers
        so a user with a small workspace doesn't see counts dominated by
        photos they can't see. For each variant present in photo_masks,
        return the count of distinct workspace photos that have a row for
        that variant, plus the count of those that also have it active.

        Returns: list of dicts {variant, count, active_count} ordered by
        variant name. Variants with zero workspace photos are omitted.
        """
        ws = self.workspace_id
        rows = self.conn.execute(
            """
            SELECT pm.variant,
                   COUNT(DISTINCT pm.photo_id) AS count,
                   SUM(CASE WHEN p.active_mask_variant = pm.variant
                            THEN 1 ELSE 0 END) AS active_count
              FROM photo_masks pm
              JOIN photos p ON p.id = pm.photo_id
              JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
             WHERE wf.workspace_id = ?
             GROUP BY pm.variant
             ORDER BY pm.variant
            """,
            (ws,),
        ).fetchall()
        return [
            {"variant": r["variant"],
             "count": r["count"] or 0,
             "active_count": r["active_count"] or 0}
            for r in rows
        ]

    def sam_variant_rerun_warning(
        self,
        sam2_variant: str,
        min_conf: float,
        scope_sql: str,
        scope_params: Sequence[Any],
        selected_max_ratio: float = 0.25,
        alternate_min_ratio: float = 0.80,
    ) -> dict[str, Any] | None:
        """Warn when selected SAM coverage is poor but another variant is high.

        ``min_conf`` is the detector floor and ``scope_sql`` /
        ``scope_params`` the photo-scope clause, both resolved by the façade.
        """
        ws = self.workspace_id
        target_row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT p.id) AS n
                  FROM photos p
                  JOIN photo_workspace_visibility wf
                    ON wf.photo_id = p.id AND wf.workspace_id = ?
                  JOIN detections d
                    ON d.photo_id = p.id
                   AND d.detector_model != 'full-image'
                   AND {retained_region_sql('d')}
                 WHERE 1=1{scope_sql}""",
            (ws, min_conf, *scope_params),
        ).fetchone()
        target_count = target_row["n"] or 0
        if target_count == 0:
            return None

        coverage_rows = self.conn.execute(
            f"""SELECT pm.variant, COUNT(DISTINCT pm.photo_id) AS count
                  FROM photo_masks pm
                  JOIN photos p ON p.id = pm.photo_id
                  JOIN photo_workspace_visibility wf
                    ON wf.photo_id = p.id AND wf.workspace_id = ?
                  JOIN detections d
                    ON d.photo_id = p.id
                   AND d.detector_model != 'full-image'
                   AND {retained_region_sql('d')}
                 WHERE pm.variant != 'unknown'
                   AND pm.path IS NOT NULL
                   AND pm.path != ''
                   AND p.mask_path IS NOT NULL{scope_sql}
                 GROUP BY pm.variant""",
            (ws, min_conf, *scope_params),
        ).fetchall()
        counts = {r["variant"]: r["count"] or 0 for r in coverage_rows}
        selected_count = counts.get(sam2_variant, 0)
        selected_ratio = selected_count / target_count
        if selected_ratio > selected_max_ratio:
            return None

        alternates = [
            (variant, count, count / target_count)
            for variant, count in counts.items()
            if variant != sam2_variant
        ]
        if not alternates:
            return None
        alt_variant, alt_count, alt_ratio = max(
            alternates, key=lambda item: (item[2], item[1], item[0])
        )
        if alt_ratio < alternate_min_ratio:
            return None

        return {
            "code": "sam_variant_rerun",
            "selected_variant": sam2_variant,
            "selected_count": selected_count,
            "selected_ratio": selected_ratio,
            "alternate_variant": alt_variant,
            "alternate_count": alt_count,
            "alternate_ratio": alt_ratio,
            "target_count": target_count,
            "message": (
                f"{sam2_variant} has masks for {selected_count} of "
                f"{target_count} target photos, while {alt_variant} already "
                f"has masks for {alt_count}. Starting will rerun SAM for the "
                f"selected variant."
            ),
        }

    def variants_summary(self) -> list[dict[str, Any]]:
        """Per-variant summary: count, total bytes (best-effort, sums
        on-disk file sizes), and active_count.

        Returns: list of dicts ordered by variant name.
        """
        rows = self.conn.execute(
            """
            SELECT pm.variant,
                   COUNT(*) AS count,
                   SUM(CASE WHEN p.active_mask_variant = pm.variant
                            THEN 1 ELSE 0 END) AS active_count
              FROM photo_masks pm
              JOIN photos p ON p.id = pm.photo_id
             GROUP BY pm.variant
             ORDER BY pm.variant
            """
        ).fetchall()
        out = []
        for r in rows:
            paths = self.conn.execute(
                "SELECT path FROM photo_masks WHERE variant=?", (r["variant"],),
            )
            total = 0
            for pr in paths:
                try:
                    if pr["path"]:
                        info = os.stat(pr["path"])
                        if stat.S_ISREG(info.st_mode):
                            total += info.st_size
                except OSError:
                    pass
            out.append({
                "variant": r["variant"],
                "count": r["count"],
                "active_count": r["active_count"],
                "bytes": total,
            })
        return out

    def workspace_photo_ids_with_variant(self, variant: str) -> list[int]:
        """Ids of the active workspace's photos that have a ``variant`` mask row."""
        rows = self.conn.execute(
            """
            SELECT pm.photo_id
              FROM photo_masks pm
              JOIN photos p ON p.id = pm.photo_id
              JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
             WHERE wf.workspace_id = ? AND pm.variant = ?
            """,
            (self.workspace_id, variant),
        ).fetchall()
        return [r["photo_id"] for r in rows]

    def pipeline_feature_row(self, photo_id: int) -> sqlite3.Row | None:
        """One photo's pipeline-feature columns (any workspace), or None.

        ``id``, ``filename``, ``timestamp``, ``width``, ``height``,
        ``mask_path``, the subject/background sharpness and exposure
        features, ``phash_crop`` and ``subject_size``.
        """
        return self.conn.execute(
            """SELECT id, filename, timestamp, width, height,
                      mask_path, subject_tenengrad, bg_tenengrad,
                      crop_complete, bg_separation,
                      subject_clip_high, subject_clip_low, subject_y_median,
                      phash_crop, subject_size
               FROM photos WHERE id = ?""",
            (photo_id,),
        ).fetchone()

    # -- writers -------------------------------------------------------------

    def upsert_mask(
        self, photo_id: int, variant: str, path: str,
        detector_model: str | None,
        prompt: Sequence[float | None],
        quality: MaskQuality | None = None,
    ) -> None:
        """Insert or replace a mask row for (photo_id, variant).

        ``prompt`` is the ``(x, y, w, h)`` box SAM was prompted with and
        ``quality`` the subject measurements (all NULL when None). Does not
        commit: the caller's per-photo unit of work persists it with the
        rest of the photo's subject analysis.
        """
        prompt_x, prompt_y, prompt_w, prompt_h = prompt
        q = MaskQuality() if quality is None else quality
        self.conn.execute(
            """
            INSERT INTO photo_masks (
                photo_id, variant, path, created_at,
                detector_model, prompt_x, prompt_y, prompt_w, prompt_h,
                subject_size, subject_tenengrad, bg_tenengrad, crop_complete, quality_input_recipe,
                subject_clip_high, subject_clip_low, subject_y_median, bg_separation, phash_crop, noise_estimate,
                subject_detail, subject_detail_px, comparison_inputs
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(photo_id, variant) DO UPDATE SET
                path=excluded.path,
                created_at=excluded.created_at,
                detector_model=excluded.detector_model,
                prompt_x=excluded.prompt_x,
                prompt_y=excluded.prompt_y,
                prompt_w=excluded.prompt_w,
                prompt_h=excluded.prompt_h,
                subject_size=excluded.subject_size,
                subject_tenengrad=excluded.subject_tenengrad,
                bg_tenengrad=excluded.bg_tenengrad,
                crop_complete=excluded.crop_complete,
                quality_input_recipe=excluded.quality_input_recipe,
                subject_clip_high=excluded.subject_clip_high,
                subject_clip_low=excluded.subject_clip_low,
                subject_y_median=excluded.subject_y_median,
                bg_separation=excluded.bg_separation,
                phash_crop=excluded.phash_crop,
                noise_estimate=excluded.noise_estimate,
                subject_detail=excluded.subject_detail,
                subject_detail_px=excluded.subject_detail_px,
                comparison_inputs=excluded.comparison_inputs,
                set_aside_by=NULL, set_aside_reason=NULL, set_aside_active=0,
                set_aside_embedding=NULL, set_aside_embedding_variant=NULL
            """,
            (photo_id, variant, path, int(time.time()),
             detector_model, prompt_x, prompt_y, prompt_w, prompt_h,
             q.subject_size, q.subject_tenengrad, q.bg_tenengrad, q.crop_complete, q.quality_input_recipe,
             q.subject_clip_high, q.subject_clip_low, q.subject_y_median, q.bg_separation, q.phash_crop,
             q.noise_estimate, q.subject_detail, q.subject_detail_px, q.comparison_inputs),
        )

    def save_subject_raw_analysis(self, detection_id: int, report: dict[str, Any]) -> None:
        """Keep original and corrected measurements together for each detection."""
        self.conn.execute(
            "INSERT INTO subject_raw_analysis(detection_id, recipe, report_json, created_at) "
            "VALUES (?, ?, ?, ?) ON CONFLICT(detection_id) DO UPDATE SET "
            "recipe=excluded.recipe, report_json=excluded.report_json, created_at=excluded.created_at",
            (detection_id, report["recipe"], json.dumps(report, allow_nan=False), int(time.time())),
        )

    def update_pipeline_features(
        self, photo_id: int, features: PipelineFeatures,
    ) -> None:
        """Write ``features``' set columns to the photo's row.

        Only the columns the patch sets are updated (an explicit None
        clears one). Does not commit.
        """
        updates = features.columns()
        if not updates:
            return
        set_clause = ", ".join(f"{k}=?" for k in updates)
        values = list(updates.values()) + [photo_id]
        self.conn.execute(
            f"UPDATE photos SET {set_clause} WHERE id=?", values
        )

    # -- stage selectors -----------------------------------------------------

    def workspace_mask_candidate_detections(self, min_conf: float) -> list[sqlite3.Row]:
        """Every real detection of the active workspace's photos, primary first.

        Rows (``id``, ``folder_id``, ``filename``, ``detector_model``, the
        box and ``detector_confidence``) for each non-``full-image``
        detection at or above ``min_conf``, ordered by photo id and then
        ``repositories.subject_order.primary_order_sql`` so a photo's first row is its primary.
        Unlike ``photos_missing_masks`` it keeps photos that already have a
        mask; the Extract Masks job decides per photo whether one is current.
        """
        from repositories.subject_order import primary_order_sql
        return self.conn.execute(
            f"""SELECT p.id, p.folder_id, p.filename, p.width, p.height,
                      d.detector_model,
                      d.box_x, d.box_y, d.box_w, d.box_h,
                      d.detector_confidence
                 FROM photos p
                 JOIN photo_workspace_visibility wf
                      ON wf.photo_id = p.id
                 JOIN detections d ON d.photo_id = p.id
                WHERE wf.workspace_id = ?
                  AND d.detector_model != 'full-image'
                  AND {retained_region_sql('d')}
                ORDER BY p.id, {primary_order_sql("d")}""",
            (self.workspace_id, min_conf),
        ).fetchall()

    def photos_missing_masks(self, folder_ids: Sequence[int] | None, min_conf: float) -> list[dict[str, Any]]:
        """Photos in the active workspace with detections but no mask yet.

        ``min_conf`` is the workspace detector floor, resolved by the façade.
        """
        from repositories.subject_order import primary_order_sql
        ws_id = self.workspace_id
        if folder_ids:
            # Detections are global post-refactor, so folder filtering alone
            # leaks photos from folders that belong to other workspaces if
            # the caller happens to pass foreign folder ids. Explicitly
            # JOIN workspace_folders to keep this helper workspace-scoped.
            placeholders = ",".join("?" * len(folder_ids))
            rows = self.conn.execute(
                f"""SELECT p.id, p.folder_id, p.filename,
                           d.box_x, d.box_y, d.box_w, d.box_h,
                           d.detector_confidence
                    FROM photos p
                    JOIN photo_workspace_visibility wf
                      ON wf.photo_id = p.id AND wf.workspace_id = ?
                    JOIN detections d ON d.photo_id = p.id
                    WHERE p.folder_id IN ({placeholders})
                      AND p.mask_path IS NULL
                      AND {retained_region_sql('d')}
                    ORDER BY p.id, {primary_order_sql("d")}""",
                [ws_id, *folder_ids, min_conf],
            ).fetchall()
        else:
            rows = self.conn.execute(
                f"""SELECT p.id, p.folder_id, p.filename,
                          d.box_x, d.box_y, d.box_w, d.box_h,
                          d.detector_confidence
                   FROM photos p
                   JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                   JOIN detections d ON d.photo_id = p.id
                   WHERE wf.workspace_id = ?
                     AND p.mask_path IS NULL
                     AND {retained_region_sql('d')}
                   ORDER BY p.id, {primary_order_sql("d")}""",
                (ws_id, min_conf),
            ).fetchall()

        # Deduplicate to one row per photo (selected primary first)
        import json as _json
        seen = set()
        result = []
        for r in rows:
            if r["id"] in seen:
                continue
            seen.add(r["id"])
            result.append({
                "id": r["id"],
                "folder_id": r["folder_id"],
                "filename": r["filename"],
                "detection_box": _json.dumps({
                    "x": r["box_x"], "y": r["box_y"],
                    "w": r["box_w"], "h": r["box_h"],
                }),
                "detection_conf": r["detector_confidence"],
            })
        return result

    def list_photos_for_eye_keypoint_stage(
        self, min_conf: float, extra_where: str, scope_params: Sequence[Any], *,
        eye_kp_fingerprint_version: str, rescue: bool = True,
    ) -> list[dict[str, Any]]:
        """Photos in the active workspace eligible for the eye-keypoint stage.

        ``min_conf`` (detector floor), ``extra_where`` / ``scope_params``
        (photo scope), ``eye_kp_fingerprint_version`` (the pipeline's
        current keypoint fingerprint) and ``rescue`` (weak-detection rescue
        is on, so a rescued frame's subject counts) are resolved by the façade.
        """
        from repositories.subject_order import measured_subject_sql, primary_order_sql
        ws_id = self.workspace_id
        # Resolve the effective primary the same way mask extraction and
        # ``set_active_mask_variant`` do: the top-ordered non-full-image
        # detection above the workspace's current detector_confidence.
        # ``photo_subject_state.detection_id`` can lag when the floor
        # changes (workspace override, or a peer workspace sharing this
        # photo runs with a different floor), so joining against the
        # cached state would exclude every detection — the stored
        # subject fails the confidence join while the current above-
        # floor primary fails the state-ID check — and the photo would
        # never advance to the eye stage until analysis or selection
        # happened to refresh the cache.
        params = (
            ws_id, min_conf, min_conf, eye_kp_fingerprint_version,
            *scope_params,
        )
        # ``set_active_mask_variant`` refuses to activate a mask whose stored
        # prompt no longer matches the primary detection. The eye stage does
        # not extract masks — it consumes ``photos.mask_path`` directly — so
        # filter stale masks here too: the active mask row must have been
        # generated from the currently-selected primary (same detector_model
        # AND same prompt_x/y/w/h). Without this predicate, after a
        # ``detector_confidence`` change the eye stage would run keypoint
        # inference over a mask cropped from the previous primary and stamp
        # the fingerprint on a wrong-subject result. The full Process
        # pipeline regenerates stale masks first, so this only matters for
        # the standalone eye stage where mask extraction is skipped.
        rows = self.conn.execute(
            f"""SELECT p.id, p.folder_id, p.filename, p.width, p.height,
                      p.mask_path,
                      d.id AS detection_id, d.box_x, d.box_y, d.box_w, d.box_h,
                      d.detector_confidence,
                      pr.confidence AS species_conf,
                      pr.taxonomy_class,
                      pr.scientific_name,
                      pr.species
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
                    ORDER BY {primary_order_sql("d2")}
                    LIMIT 1
                 )
                 AND (p.eye_kp_fingerprint IS NULL
                      OR p.eye_kp_fingerprint != ?){extra_where}
                 AND pr.labels_fingerprint = (
                    SELECT pr2.labels_fingerprint FROM predictions pr2
                    WHERE pr2.detection_id = pr.detection_id
                      AND pr2.classifier_model = pr.classifier_model
                    ORDER BY pr2.created_at DESC, pr2.id DESC
                    LIMIT 1
                 )
               ORDER BY p.id,
                        CASE
                            WHEN pr.taxonomy_class IS NOT NULL
                              OR pr.scientific_name IS NOT NULL THEN 0
                            ELSE 1
                        END,
                        d.detector_confidence DESC,
                        pr.confidence DESC""",
            params,
        ).fetchall()

        return _first_eye_stage_row_per_photo(rows)

    # -- embeddings ----------------------------------------------------------

    def update_embeddings(
        self, photo_id: int, dino_subject_embedding: bytes | None = None,
        dino_global_embedding: bytes | None = None,
        variant: str | None = None,
    ) -> None:
        """Store DINOv2 embedding BLOBs (and their variant) on the photo row.

        ``variant`` names the DINOv2 variant that produced the embeddings
        (e.g. "vit-b14"), so the pipeline can detect stale embeddings after a
        variant switch and drop them instead of feeding mismatched-dim vectors
        to cosine similarity. Does not commit.
        """
        self.conn.execute(
            "UPDATE photos SET dino_subject_embedding=?, dino_global_embedding=?, "
            "dino_embedding_variant=? WHERE id=?",
            (dino_subject_embedding, dino_global_embedding, variant, photo_id),
        )

    def get_embedding(self, photo_id: int, model: str, variant: str = '') -> bytes | None:
        """Return the embedding blob for (photo_id, model, variant), or None."""
        row = self.conn.execute(
            "SELECT embedding FROM photo_embeddings "
            "WHERE photo_id = ? AND model = ? AND variant = ?",
            (photo_id, model, variant),
        ).fetchone()
        return row["embedding"] if row else None

    def upsert_embedding(self, photo_id: int, model: str, embedding_bytes: bytes, variant: str = '') -> None:
        """Store an embedding blob for (photo_id, model, variant) (no commit)."""
        self.conn.execute(
            """INSERT INTO photo_embeddings (photo_id, model, variant, embedding)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(photo_id, model, variant)
               DO UPDATE SET embedding = excluded.embedding,
                             created_at = datetime('now')""",
            (photo_id, model, variant, embedding_bytes),
        )

    def clear_detection_embeddings(self, photo_id: int, detection_id: int) -> None:
        """Retire a replaced crop and its unprovenanced photo-level projections.

        Caller owns the transaction. Other detections' vectors and unrelated
        models remain available; the default vector has no source-detection key.
        """
        variant = f"det:{detection_id}"
        # Classification mirrors the last crop's bytes into the default variant.
        # A different vector in that slot came from another input.
        self.conn.execute("""DELETE FROM photo_embeddings AS projection
            WHERE photo_id=? AND variant='' AND EXISTS (
                SELECT 1 FROM photo_embeddings AS crop
                WHERE crop.photo_id=projection.photo_id AND crop.model=projection.model
                  AND crop.variant=? AND crop.embedding=projection.embedding)""", (photo_id, variant))
        self.conn.execute("DELETE FROM photo_embeddings WHERE photo_id=? AND variant=?", (photo_id, variant))

    def photos_with_embedding(
        self, model: str, variant: str = '', photo_ids: Sequence[int] | None = None,
        include_offline_folders: bool = False,
    ) -> list[tuple[int, bytes]]:
        """Return (photo_id, embedding_blob) pairs in the active workspace
        with a stored embedding for ``(model, variant)``.

        Pass ``photo_ids`` to restrict the result to a subset.
        """
        return list(self.iter_embeddings(model, variant, photo_ids, include_offline_folders))

    def iter_embeddings(
        self, model: str, variant: str = '', photo_ids: Sequence[int] | None = None,
        include_offline_folders: bool = False,
    ) -> Iterator[tuple[int, bytes]]:
        """Stream scoped vectors without rebuilding workspace membership for every chunk."""
        ws = self.workspace_id
        folder_join = "JOIN folders f ON f.id = p.folder_id"
        if not include_offline_folders:
            folder_join += " AND f.status IN ('ok', 'partial')"
        sql = (
            "SELECT pe.photo_id, pe.embedding FROM photo_embeddings pe "
            "JOIN photos p ON p.id = pe.photo_id "
            f"{folder_join} "
        )
        if photo_ids is None:
            rows = self.conn.execute(
                sql + "JOIN photo_workspace_visibility wf ON wf.photo_id = p.id AND wf.workspace_id = ? "
                "WHERE pe.model = ? AND pe.variant = ?",
                (ws, model, variant),
            )
            for row in rows:
                yield row["photo_id"], row["embedding"]
            return

        visible = photo_visible_in_workspace_sql("p.id")
        for ids in chunked(photo_ids):
            placeholders = ",".join("?" * len(ids))
            rows = self.conn.execute(
                sql + f"WHERE pe.model = ? AND pe.variant = ? AND pe.photo_id IN ({placeholders}) AND {visible}",
                [model, variant, *ids, ws, ws],
            )
            for row in rows:
                yield row["photo_id"], row["embedding"]
