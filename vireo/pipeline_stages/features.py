"""Features stages for the streaming photo pipeline."""

from __future__ import annotations

import contextvars
import logging
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Protocol, TypedDict

import analysis_moves
import numpy as np
from config import config_value
from detection_id import COMPANION_FRAME_RUNTIME, UnverifiedReviewerBox, detection_prompt_runtime, require_original_box
from pipeline_locks import (
    acquire_photo_mask,
)
from pipeline_stages.context import PipelineRun
from pipeline_stages.outcomes import PhotoIssues, StageOutcomes
from primary_comparison import measurement_inputs
from repositories.masks_features import MaskQuality, PipelineFeatures
from resource_ledger import (
    ResourceWaitCancelled,
    bind_resource_cancel_check,
)
from services import detection_store, subject_masks

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from db import Database
    from PIL import Image
    from pipeline_stages.stage_types import (
        FilterExcluded,
        PhotoRecord,
        SourceOfflineReason,
        SourceOfflineState,
        StillOfflineFolderIds,
    )

log = logging.getLogger(__name__)


class _MaskFileFactory(Protocol):
    """``pipeline_job._StagedMaskFile``: stages a new mask generation."""

    def create(
        self, mask: np.ndarray, masks_dir: str, photo_id: int, variant: str,
        save_mask: Callable[[np.ndarray, str, int, str], str],
        previous_path: str | None = ...,
    ) -> _MaskFileStage: ...


class _ExtractMasksEarlyExit(Protocol):
    """``pipeline_job._extract_masks_early_exit``.

    Returns the stage status, the runner step status, extra step fields and
    the stage's result payload.
    """

    def __call__(
        self, reason_key: str, subthreshold: int, preflight_unreadable: int,
        preflight_masked: int, offline_latched: bool, outage_error: str | None = ...,
    ) -> tuple[str, str, dict[str, Any], dict[str, Any]]: ...


class _PreflightMaskOutcomes(Protocol):
    """``pipeline_job._preflight_mask_outcomes``: ``(already_masked, at_risk)`` ids."""

    def __call__(
        self, thread_db: Database, dropped_photos: list[sqlite3.Row],
        sam2_variant: str | None, dinov2_variant: str | None,
        detector_confidence: float, rescue_floors: dict[int, float] | None = ...,
        raw_subject_analysis: bool = ...,
    ) -> tuple[set[int], set[int]]: ...


class _MaskEntry(TypedDict):
    """One worklist photo and the primary detection that prompts its mask."""

    photo: sqlite3.Row
    detection_id: int
    det_box: dict[str, float]
    detector_model: str
    # The detection's normalized ``(x, y, w, h)`` box, stored as provenance.
    prompt: tuple[float, ...]


def extract_masks_stage(
    run: PipelineRun,
    *,
    _StagedMaskFile: _MaskFileFactory,
    _extract_masks_early_exit: _ExtractMasksEarlyExit,
    _filter_excluded: FilterExcluded,
    _preflight_mask_outcomes: _PreflightMaskOutcomes,
    _rollback_failed_mask_photo: Callable[[Database, int], None],
    _source_offline_reason: SourceOfflineReason,
    _still_offline_folder_ids_of: StillOfflineFolderIds,
    source_offline_state: SourceOfflineState,
) -> None:
    """Run SAM2 mask extraction + DINOv2 embeddings after classify."""
    if run.params.skip_extract_masks or run.abort.is_set() or not run.collection_id:
        run.stages["extract_masks"]["status"] = "skipped"
        run.runner.update_step(run.job["id"], "extract_masks", status="completed",
                           summary="Skipped")
        run.result["stages"]["extract_masks"] = {
            "reason": "disabled" if run.params.skip_extract_masks else "not_started",
        }
        return

    run.stages["extract_masks"]["status"] = "running"
    run.runner.update_step(run.job["id"], "extract_masks", status="running")
    run.update_stages(run.runner, run.job["id"], run.stages)

    masks = _MaskPass(
        run,
        staged_mask_file=_StagedMaskFile,
        extract_masks_early_exit=_extract_masks_early_exit,
        filter_excluded=_filter_excluded,
        preflight_mask_outcomes=_preflight_mask_outcomes,
        rollback_failed_mask_photo=_rollback_failed_mask_photo,
        source_offline_reason=_source_offline_reason,
        still_offline_folder_ids_of=_still_offline_folder_ids_of,
        source_offline_state=source_offline_state,
    )
    try:
        masks.setup()
        masks.drop_offline_folders()
        masks.map_primary_detections()
        masks.open_worklist()
        if masks.exit_without_mask_candidates():
            return
        with run.verification.stage(masks.verification):
            masks.extract_all()
        if run.control.should_abort(run.abort):
            masks.finish_cancelled()
        else:
            masks.finalize()
    except ResourceWaitCancelled:
        # A cancelled resource wait is a cooperative stage cancel,
        # not a mask-processing failure. Mirror the normal abort
        # finalizer above because this exception exits the per-photo
        # loop before that branch is reached.
        run.abort.set()
        masks.finish_cancelled()
    except Exception as e:  # broad: stage boundary; any failure is recorded as this stage's fatal error
        run.errors.append(f"[extract_masks] Fatal: {e}")
        log.exception("Extract masks stage failed")
        run.stages["extract_masks"]["status"] = "failed"
        run.runner.update_step(run.job["id"], "extract_masks", status="failed", error=str(e))
        masks.outcomes.stage_error = f"{type(e).__name__}: {e}"[:1000]
    finally:
        masks.close()
        result = run.result["stages"].setdefault("extract_masks", {})
        result["outcomes"] = masks.outcomes.as_dict()
        result["verification"] = masks.verification
        result["failures"] = masks.failures
        result["repair_frames"] = {
            str(item["photo_id"]): item["source_generation"] for item in masks.failures
            if item["reason"] == "automatic_frame_failure"
        }
        result["reused"] = sum(masks.outcomes.counts.get(k, 0) for k in ("cached", "cached_offline"))
        result["rebuilt"] = masks.outcomes.counts.get("completed", 0)

    run.update_stages(run.runner, run.job["id"], run.stages)


def _row_folder_id(row: PhotoRecord) -> int | None:
    # sqlite.Row raises IndexError on missing columns; a
    # test-shape dict raises KeyError. Both mean "no
    # folder to probe" for this row — leave it in place
    # rather than treating it as offline.
    try:
        fid = row["folder_id"]
    except (KeyError, IndexError):
        return None
    return fid


# How ``_MaskPass._extract_photo`` tells the photo loop to move on:
# ``_NEXT_PHOTO`` advances to the next index without the per-photo
# progress update, ``_STOP`` ends the loop. ``None`` falls through to the
# progress update.
_NEXT_PHOTO = "next"
_STOP = "stop"
# The per-photo phases whose time the stage result reports, in
# the order a photo goes through them.
_MASK_PHASES = ("decode", "segment", "analyze", "detail", "embed", "store")


# The outcome recorded for a photo whose SAM mask has no pixels.
EMPTY_MASK_OUTCOME = "sam_empty_mask"


def _empty_masks(count: int) -> str:
    """'N with no subject found by segmentation', for the step summary."""
    return f"{count} with no subject found by segmentation"


def _unmeasured_detail(count: int) -> str:
    """'N cached masks still lack a subject detail measurement', singular aware."""
    noun, verb = ("mask", "lacks") if count == 1 else ("masks", "lack")
    return f"{count} cached {noun} still {verb} a subject detail measurement"


def _unscored_rescues(count: int) -> str:
    """'N rescued weak detections still lack a quality score', singular aware."""
    noun, verb = ("detection", "lacks") if count == 1 else ("detections", "lack")
    return f"{count} rescued weak {noun} still {verb} a quality score"


def _unscored_rescue_error(count: int) -> str:
    """The run error for rescued boxes whose source could not be read for a score."""
    return (
        f"[extract_masks] {_unscored_rescues(count)} because the source could not be read; "
        "run Process again when it is reachable."
    )


def _invalidated_cache(count: int) -> str:
    """Describe masks that cannot be reused for source detail."""
    noun, verb = ("mask PNG", "was") if count == 1 else ("mask PNGs", "were")
    return f"{count} cached {noun} {verb} unreadable or could not be aligned to the source"


class _MaskFileStage(Protocol):
    """The staged mask generation ``pipeline_job._StagedMaskFile`` publishes.

    Stages receive the class by injection, so this names the part of its
    surface the mask pass relies on.
    """

    final_path: str

    def install(self) -> None: ...

    def restore(self) -> None: ...

    def finish(self) -> None: ...


def _primary_detection_entry(p: sqlite3.Row, primary: sqlite3.Row) -> _MaskEntry:
    """The worklist entry for a photo's selected primary detection."""
    return {
        "photo": p,
        "detection_id": primary["id"],
        "det_box": {
            "x": primary["box_x"],
            "y": primary["box_y"],
            "w": primary["box_w"],
            "h": primary["box_h"],
        },
        "detector_model": primary["detector_model"],
        # Stored prompt provenance: full-precision bbox
        # tuple. detections.box_* are normalized REAL
        # values in [0, 1], so int()-truncating would
        # collapse every prompt to (0, 0, 0, 0) and the
        # cache/staleness check would never invalidate
        # on bbox change. SQLite's column type affinity
        # accepts REAL into the INTEGER-declared
        # columns and stores them verbatim.
        "prompt": (
            primary["box_x"],
            primary["box_y"],
            primary["box_w"],
            primary["box_h"],
        ),
    }


def _mask_subject_size(mask: np.ndarray) -> float | None:
    # Mask-derived subject_size: fraction of frame
    # covered by the boolean mask. Replaces the
    # detection-bbox approximation classify uses.
    total_pixels = float(mask.size)
    if total_pixels > 0:
        return float(
            np.count_nonzero(mask) / total_pixels
        )
    return None


@dataclass
class _MaskPhoto:
    """One worklist photo: its source paths and in-flight mask generation."""

    entry: _MaskEntry
    photo: sqlite3.Row
    det_box: dict[str, float]
    photo_id: int
    folder_path: str
    image_path: str
    # The photo's stored ``photo_masks`` row for this SAM variant, if any.
    existing: dict[str, Any] | None = None
    comparison_inputs: str | None = None
    mask_file_stage: _MaskFileStage | None = None
    detector_runtime: str | None = None
    frame_id: str | None = None


_OFFLINE = "Source offline. Reconnect the drive or network folder and run Process again."
_RESCUE = "Could not score the subject box. Check the original and run Process again."
_DETAIL = "Could not measure subject detail. Check the original and run Process again."
_CACHE = "The cached mask was unreadable or misaligned. Run Process again to rebuild it."
_COMPANION = (
    "The saved subject box may be from a differently cropped JPEG. "
    "Reclassify the RAW or draw the subject on the original, then extract features again."
)


class _MaskPass:
    """State shared across one extract_masks stage run."""

    def __init__(
        self,
        run: PipelineRun,
        *,
        staged_mask_file: _MaskFileFactory,
        extract_masks_early_exit: _ExtractMasksEarlyExit,
        filter_excluded: FilterExcluded,
        preflight_mask_outcomes: _PreflightMaskOutcomes,
        rollback_failed_mask_photo: Callable[[Database, int], None],
        source_offline_reason: SourceOfflineReason,
        still_offline_folder_ids_of: StillOfflineFolderIds,
        source_offline_state: SourceOfflineState,
    ) -> None:
        self.run = run
        self.outcomes = StageOutcomes()
        self.issues = PhotoIssues()
        self.verification = {"reads": 0, "bytes": 0}
        self.failures: list[dict[str, Any]] = []
        self.staged_mask_file = staged_mask_file
        self.extract_masks_early_exit = extract_masks_early_exit
        self.filter_excluded = filter_excluded
        self.preflight_mask_outcomes = preflight_mask_outcomes
        self.rollback_failed_mask_photo = rollback_failed_mask_photo
        self.source_offline_reason = source_offline_reason
        self.still_offline_folder_ids_of = still_offline_folder_ids_of
        self.source_offline_state = source_offline_state

        # Latched by the source-offline branch when the mask stage owns
        # the outage (fully-cached classify + offline masks folder). The
        # finalizer below preserves ``failed`` when this is set: without
        # it, ``em_failed`` is zero (offline photos are pre-filtered from
        # the worklist), and the finalizer flips the stage back to
        # ``completed`` — silently masking the outage. The end-of-run
        # rollup reads only stage ``status`` values, so the job
        # would complete "successfully" with the missing masks folded
        # away in ``errors``.
        self.em_offline_latched = False
        # Photos the pre-flight probe removed from the worklist because
        # their folder was already unreachable. They never reach the
        # per-photo loop, so without carrying the count forward every
        # counter reads zero on a stage that simultaneously reports
        # unreachable photos — which the Extract card renders as
        # "No photos needed masks".
        self.em_preflight_unreadable = 0
        # Dropped photos that already carried a usable mask. They are a
        # successful outcome — the online cache-hit path counts exactly
        # this state as ``masked`` — so they belong in the counters
        # instead of vanishing from the stage's coverage entirely.
        self.em_preflight_masked = 0
        # Dropped weak-rescued photos that keep a usable mask but whose
        # subject box has no quality score. The loop scores such a box from
        # the source, so these stay pending and fail the stage like the
        # ones the loop could not read.
        self.em_preflight_unscored = 0
        # The pre-flight outage message, kept so an early exit can put it
        # on the failed step instead of a benign "no detections" summary.
        self.em_offline_preflight_error = None
        # Seconds spent in each phase of the per-photo work, published on
        # the stage result so a slow run shows where its time went. The
        # analysis overlaps the embedding, so the phases can sum to more
        # than the stage's wall time.
        self.phase_seconds: dict[str, float] = dict.fromkeys(_MASK_PHASES, 0.0)
        # Runs each photo's quality analysis beside its DINOv2 embedding;
        # created on the first photo that needs both.
        self._analysis_pool: ThreadPoolExecutor | None = None

    def close(self) -> None:
        if self._analysis_pool is not None:
            self._analysis_pool.shutdown(wait=True)
            self._analysis_pool = None

    @contextmanager
    def _timed(self, phase: str) -> Iterator[None]:
        start = time.perf_counter()
        try:
            yield
        finally:
            self.phase_seconds[phase] += time.perf_counter() - start

    def _phase_seconds_result(self) -> dict[str, float]:
        return {phase: round(secs, 1) for phase, secs in self.phase_seconds.items()}

    # -- setup -------------------------------------------------------

    def setup(self) -> None:
        import config as cfg
        from dino_embed import embed, embed_batch, embedding_to_blob
        from masking import (
            crop_completeness,
            crop_subject,
            generate_mask,
            render_proxy,
            require_aligned_detector_prompt,
            require_original_reviewer_frame,
            save_mask,
        )
        from quality import (
            MASK_CACHE_INVALID,
            compute_all_quality_features,
            frame_size,
            measure_cached_subject_detail,
            measure_subject_detail,
        )

        self.embed = embed
        self.embed_batch = embed_batch
        self.embedding_to_blob = embedding_to_blob
        self.crop_completeness = crop_completeness
        self.crop_subject = crop_subject
        self.generate_mask = generate_mask
        self.render_proxy = render_proxy
        self.require_aligned_detector_prompt = require_aligned_detector_prompt
        self.require_original_reviewer_frame = require_original_reviewer_frame
        self.save_mask = save_mask
        self.compute_all_quality_features = compute_all_quality_features
        self.measure_subject_detail = measure_subject_detail
        self.measure_cached_subject_detail = measure_cached_subject_detail
        self.mask_cache_invalid = MASK_CACHE_INVALID
        self.frame_size = frame_size

        self.thread_db = self.run.database_factory(self.run.db_path)
        self.thread_db.verify_catalog_key(self.run.workspace_id)

        self.effective_cfg = self.thread_db.get_effective_config(cfg.load())
        self.pipeline_cfg = self.effective_cfg.get("pipeline", {})
        self.sam2_variant = self.pipeline_cfg.get("sam2_variant")
        self.dinov2_variant = self.pipeline_cfg.get("dinov2_variant")
        self.proxy_longest_edge = self.pipeline_cfg.get("proxy_longest_edge")
        self.raw_session = None
        if self.run.params.raw_subject_analysis:
            from raw_analysis import RawAnalysisSession

            self.raw_session = RawAnalysisSession(
                max_size=self.proxy_longest_edge or 1536,
                sam2_variant=self.sam2_variant or "sam2-small",
            )

        self.masks_dir = os.path.join(os.path.dirname(self.run.db_path), "masks")
        os.makedirs(self.masks_dir, exist_ok=True)

        self.photos = self.filter_excluded(
            self.thread_db.collections.get_photos(self.run.collection_id, per_page=999999),
        )

        # The mask loop applies a strict detection-confidence floor to
        # ordinary photos and a per-photo rescue floor with an MDv6/animal
        # filter to contextually rescued frames (``weak_detection_
        # confidence`` for ordinary weak runs, the near-zero candidate
        # floor for full-image dropout rescues). The pre-flight offline
        # probe below has to know the *precise* rescue set and each
        # frame's floor — a plain "look this low" candidacy floor
        # over-counts unrelated sub-threshold photos as at-risk,
        # inflating the outage report.
        # Compute them on the pre-filter ``photos`` list so the
        # eligibility set covers photos we're about to drop, and mirror
        # the loop's anchor-species gate exactly.
        self.detector_confidence = config_value(self.effective_cfg, "detector_confidence")
        self.weak_rescue_enabled = self.pipeline_cfg.get(
            "weak_detection_rescue_enabled", True,
        )
        self.weak_detection_confidence = config_value(self.pipeline_cfg, "weak_detection_confidence", section="pipeline")
        self.rescue_floor_by_photo = self._find_rescue_floors()
        self.outcomes.settings = {
            "detector_confidence": self.detector_confidence,
            "weak_detection_confidence": self.weak_detection_confidence,
            "weak_rescue_enabled": self.weak_rescue_enabled,
            "sam2_variant": self.sam2_variant,
            "dinov2_variant": self.dinov2_variant,
            "proxy_longest_edge": self.proxy_longest_edge,
            "raw_subject_analysis": self.run.params.raw_subject_analysis,
        }

    def _find_rescue_floors(self) -> dict[int, float]:
        """Map each rescued frame to the MegaDetector floor its subject box clears.

        Ordinary weak-box runs keep ``weak_detection_confidence``. Full-image
        dropout rescues (a merely positive box on a bracketed frame,
        corroborated by whole-image classification) use the near-zero
        candidate floor; at the weak floor the mask loop never opens them and
        the frame stays "segmentation incomplete" after a clean Full run.
        Only frames that pass grouping's matching-species anchor gate are
        included; candidate runs with conflicting or unclassified anchors
        remain ordinary sub-threshold detections throughout.
        """
        from pipeline import find_mask_rescue_floors

        return find_mask_rescue_floors(self.thread_db, self.photos, self.effective_cfg)

    def drop_offline_folders(self) -> None:
        """Drop photos whose folder is offline.

        Otherwise every one of them would render_proxy to None and the
        stage would report "N skipped", hiding the missing folder behind a
        mask-extraction failure count. Classify leaves ``abort`` clear on a
        folder-scoped outage so healthy folders keep processing; this
        filter keeps the missing folder's photos out.

        Always probes the worklist's folders rather than trusting
        ``source_skipped_photo_ids``: a fully-cached classify (only masks
        missing, e.g. after a SAM variant change) opens no images, so that
        set stays empty even when every file is on an unreachable share,
        and the run could finish "successfully" with no masks made.

        Filters by FOLDER, not photo id, because cached classify results
        never add their photos to that set. Re-probing per folder also lets
        a folder that dropped for spec A and came back before this stage
        rejoin.
        """
        worklist_folder_ids = {
            fid for fid in (_row_folder_id(p) for p in self.photos)
            if fid is not None
        }
        still_offline_folder_ids = self.still_offline_folder_ids_of(
            self.thread_db, worklist_folder_ids,
        )
        if not still_offline_folder_ids:
            return
        kept, dropped = [], []
        for p in self.photos:
            if _row_folder_id(p) in still_offline_folder_ids:
                dropped.append(p)
            else:
                kept.append(p)
        self.photos = kept
        dropped_ids = {p["id"] for p in dropped}
        already_masked_ids, at_risk_dropped_ids = (
            self._dropped_mask_outcomes(dropped)
        )
        for photo in dropped:
            photo_id = photo["id"]
            if photo_id not in at_risk_dropped_ids:
                continue
            self.issues.record("source_offline", _OFFLINE, photo_id, photo["filename"])
            self.outcomes.record(photo_id, "source_offline")
            self.failures.append({"photo_id": photo_id, "reason": "source_offline"})
        for photo_id in already_masked_ids:
            self.outcomes.record(photo_id, "cached_offline")
        self.em_preflight_unreadable = len(at_risk_dropped_ids)
        self.em_preflight_masked = len(already_masked_ids)
        self.em_preflight_unscored = self._dropped_unscored_rescues(dropped, already_masked_ids)
        if self.issues.count:
            self._publish_issues()
        # Publish so eye_keypoints (later downstream) sees
        # the same offline set without having to re-probe
        # every folder from scratch.
        prior_skipped = (
            self.source_offline_state.get("skipped_photo_ids")
            or set()
        )
        self.source_offline_state["skipped_photo_ids"] = (
            set(prior_skipped) | dropped_ids
        )
        already_flagged_classify = any(
            e.startswith("[classify] Fatal:") for e in self.run.errors
        )
        if at_risk_dropped_ids and not already_flagged_classify:
            # Latch the outage immediately so the finalizer
            # doesn't flip the stage back to ``completed``
            # (offline photos were removed above, so
            # ``em_failed`` is zero at the bottom of the loop
            # regardless).
            # The Fatal error string itself is built below
            # once ``total`` (the kept mask-candidate count) is
            # known, so its denominator matches the stage
            # result's ``total`` instead of the whole
            # collection worklist.
            self.run.stages["extract_masks"]["status"] = "failed"
            self.em_offline_latched = True
        log.log(
            logging.ERROR if self.issues.count else logging.WARNING,
            "Extract-masks: dropped %d photo(s) from %d "
            "offline folder(s); source not reachable.",
            len(dropped_ids), len(still_offline_folder_ids),
        )

    def _dropped_unscored_rescues(self, dropped: list[sqlite3.Row], already_masked_ids: set[int]) -> int:
        """Count offline-dropped rescued photos whose kept mask's subject box has no quality score.

        ``_score_rescued_box`` would measure that box from the source. The
        source is unreachable, so the photo keeps its mask and the score
        stays pending for the next run.
        """
        repair = self.run.params.repair
        count = 0
        for p in dropped:
            if p["id"] not in already_masked_ids or p["id"] not in self.rescue_floor_by_photo:
                continue
            if repair and str(p["id"]) in repair.skipped:
                continue
            dets = self._qualifying_detections(p)
            if dets and self.thread_db.subjects.analysis(dets[0]["id"]) is None:
                self.issues.record("rescue_unscored", _RESCUE, p["id"], p["filename"])
                count += 1
        return count

    def _dropped_mask_outcomes(self, dropped: list[sqlite3.Row]) -> tuple[set[int], set[int]]:
        """Split offline-dropped photos into already-masked and at-risk ids."""
        # The unreadable count exists to explain `no_subject_mask`
        # rejections in Process Review. A dropped photo that
        # already carries an active mask for the configured
        # variant won't be rejected for that, so counting it
        # overstates the damage from an outage that never harmed
        # it.
        # Photos that will be rejected as `no_subject_mask`
        # because of this outage — i.e. the dropped ones that
        # don't already have a mask. The already-masked ones need
        # no source read and are at no risk, so they drive neither
        # the count nor the failure latch below: latching on them
        # would fail the stage and demand a reconnect that would
        # change nothing.
        return self.preflight_mask_outcomes(
            self.thread_db, dropped, self.sam2_variant, self.dinov2_variant,
            self.detector_confidence,
            raw_subject_analysis=self.run.params.raw_subject_analysis,
            rescue_floors=self.rescue_floor_by_photo,
        )

    def map_primary_detections(self) -> None:
        """Build a map of photo_id -> selected primary detection.

        Built from the detections table. Only photos with detections and
        without masks need processing.

        Skip synthetic full-image detections (detector_model='full-image').
        Those rows exist only to give classify predictions a non-NULL FK
        anchor for photos where MegaDetector found no animals — they are
        not real subject boxes and should not drive mask extraction or
        count toward the photos_with_detections safeguard below (which
        surfaces the "weights missing / no detections" diagnostic).
        Note: we intentionally do NOT short-circuit when the photo
        already has *some* mask in the photos table — that legacy
        check ignored which SAM variant produced the mask, so a
        config change to a different variant would never re-run.
        The per-photo cache check happens inside the loop below
        against photo_masks(photo_id, sam2_variant).

        Track sub-threshold-only photos separately so the silent-
        completion guard can distinguish "no detection rows at all"
        from "rows exist but every confidence is below
        detector_confidence" — the user's remediation differs
        (download weights vs lower the threshold).

        ``detector_confidence`` / ``weak_rescue_enabled`` /
        ``rescue_floor_by_photo`` are
        captured above (before the pre-flight offline probe) so
        ``_preflight_mask_outcomes`` can apply the same weak-rescue
        eligibility the loop uses.  Reusing them here keeps that
        single-sourced.
        """
        thread_db = self.thread_db
        photo_det_map = {}
        self.photos_with_detections = 0
        self.photos_subthreshold_only = 0
        for p in self.photos:
            dets = self._qualifying_detections(p)
            if dets:
                self.photos_with_detections += 1
                primary = dets[0]  # selected primary first
                photo_det_map[p["id"]] = _primary_detection_entry(p, primary)
            else:
                # No qualifying detection — but check whether sub-
                # threshold rows exist so the silent-completion guard
                # can distinguish "weights never ran" from "threshold
                # too high". This counter only matters for photos
                # that haven't been masked yet (an already-masked
                # photo isn't in the "what got skipped silently"
                # diagnostic regardless of threshold).
                raw_dets = [
                    d for d in detection_store.get_detections(thread_db, p["id"], min_conf=0)
                    if d["detector_model"] != "full-image"
                ]
                self.outcomes.record(
                    p["id"], "no_qualifying_detection" if raw_dets else self._empty_detector_reason(p["id"]),
                )
                if raw_dets:
                    has_mask = thread_db.masks_features.photo_mask_path(p["id"])
                    if not has_mask:
                        self.photos_subthreshold_only += 1

        self.photos_to_process = [
            photo_det_map[pid] for pid in photo_det_map
        ]

    def _empty_detector_reason(self, photo_id: int) -> str:
        count = self.thread_db.model_runs.detector_run_box_count(photo_id, "megadetector-v6")
        if count == 0:
            return "detector_completed_zero_boxes"
        if count is not None:
            return "detector_persistence_incomplete"
        return "no_detection_evidence"

    def _qualifying_detections(self, p: sqlite3.Row) -> list[sqlite3.Row]:
        """The detections that may drive this photo's mask, primary first."""
        thread_db = self.thread_db
        # Pass the captured detector_confidence explicitly so the
        # floor matches effective_cfg (and the standalone
        # /api/jobs/extract-masks path), not whatever cfg.load()
        # would re-read from disk inside get_detections. With the
        # legacy `mask_path IS NULL` prefilter gone, sub-threshold-
        # only photos would otherwise enter SAM extraction on
        # variant cache misses.
        #
        # Contextually rescued photos get their rescue floor plus the
        # same MDv6/animal constraints that classify_stage and
        # load_photo_features apply, so mask extraction picks up the
        # same bracketed frame those two stages already opted in to.
        # A reviewer's region stays a candidate: the lowered floor is for
        # the detector's boxes, and the reviewer's choice still leads.
        rescue_floor = self.rescue_floor_by_photo.get(p["id"])
        if rescue_floor is not None:
            return detection_store.get_rescue_detections(
                thread_db, p["id"], rescue_floor, "megadetector-v6",
            )
        return [
            d for d in detection_store.get_detections(
                thread_db, p["id"], min_conf=self.detector_confidence,
            )
            if d["detector_model"] != "full-image"
        ]

    def open_worklist(self) -> None:
        self.folders = {f["id"]: f["path"] for f in self.thread_db.folders.tree()}
        self.total = len(self.photos_to_process)
        # Now that ``total`` is known, build the preflight outage
        # message. The denominator has to be the mask-candidate
        # total (loop total + preflight-dropped mask candidates),
        # matching the stage result's ``total``. ``total_before`` —
        # the whole collection worklist — would produce "1 of 100
        # photos unreachable" beside a result showing ``total: 1``.
        if self.em_preflight_unreadable > 0:
            self.em_offline_preflight_error = (
                f"[extract_masks] Fatal: "
                f"{self.em_preflight_unreadable} of "
                f"{self.total + self.em_preflight_unreadable + self.em_preflight_masked} "
                f"photos offline. "
                f"Reconnect their folder(s) and run "
                f"Process again to extract the rest."
            )
            # Latch was set above only when this stage owns the
            # outage (classify didn't already emit a Fatal), so
            # this gate mirrors the previous append-in-preflight
            # condition and avoids a duplicate Fatal entry.
            if self.em_offline_latched:
                self.run.errors.append(self.em_offline_preflight_error)
        self.masked = 0
        self.skipped = 0
        # Photos for which SAM returned a mask without pixels. Only the
        # outcome is saved. Counted apart from ``skipped`` so
        # the result says how many photos ended this way.
        self.empty_masks = 0
        self.em_failed = 0
        # Cached masks that lacked a subject detail measurement and got
        # one this run, and those whose source could not be read for it.
        # The latter stay masked (the cached branch needs no source for
        # the mask) but their measurement stays pending, so they are
        # reported apart from ``em_unreadable``. The fresh-mask path
        # also credits a failed detail re-read here so finalize does
        # not quietly complete the stage with planned work pending.
        self.detail_measured = 0
        self.detail_unreadable = 0
        # Weak-rescued subject boxes that had no quality score and got one
        # this run, and those whose source could not be read for it. The
        # latter keep their mask work and stay pending for the next run;
        # they start with the ones the offline pre-flight dropped.
        self.rescue_scored = 0
        self.rescue_unscored = self.em_preflight_unscored
        # Masks a schema migration set aside that this run proved against
        # the original and put back in use without SAM. They count as
        # masked; the tally says how many came back this way.
        self.set_aside_reused = 0
        # Cached mask PNGs that could not be decoded this run. We drop
        # both the stale file and its ``photo_masks`` row so the next
        # run misses the cache check and rebuilds the mask, and surface
        # the regeneration in the stage error message. Dropping the row
        # is what keeps the loop broken when the unlink itself is
        # refused (unresolved masks dir, stored path outside it, or an
        # ``os.remove`` failure): the cache check only consults the row
        # plus ``os.path.isfile``.
        self.mask_cache_invalidated = 0
        # Photos whose source file could not be read. Kept out of
        # ``skipped`` because the two mean opposite things to the
        # user: a skip is "SAM found no subject in this frame" (a
        # real answer about the photo), while an unreadable source
        # is "we never got to look at it". Both leave the photo
        # unmasked, and scoring hard-rejects every unmasked photo
        # with ``no_subject_mask`` — so folding them together let a
        # dropped share present as a clean "N masked, M skipped"
        # completion while two-thirds of the library silently became
        # rejects in Process Review.
        self.em_unreadable = 0
        # Folders proven unreachable by a failed read during this
        # loop. Every later photo under them is counted unreadable
        # without reissuing a read: on a dead SMB/NFS share each
        # attempt is an instant EIO, so re-probing hundreds of
        # photos only slows the give-up down.
        self.em_offline_folder_ids: set = set()
        # Unreadable photos attributable to a latched source outage,
        # tracked apart from the total so the reconnect message can't
        # claim credit for a corrupt file in a healthy folder — or for
        # photos behind a *different* dead source.
        self.em_offline_unreadable = 0
        self.em_offline_reasons: list = []
        self.start_time = time.time()

    # -- early exits -------------------------------------------------

    def exit_without_mask_candidates(self) -> bool:
        """Explain an empty worklist on the step; True when the stage is done."""
        # If the input collection has photos but none carry detections,
        # surface a clear status instead of silently completing with
        # masked=0 — otherwise the pipeline rejects every photo with
        # no_subject_mask without explaining why masks were never made.
        # Distinguish two cases:
        #   (a) weights missing → actionable remediation
        #   (b) weights present → legitimate outcome (empty scenes,
        #       strict confidence threshold, non-wildlife photos)
        # Only fire this diagnostic when classify actually ran in this
        # invocation.  If classify was skipped (skip_classify=True, no
        # models available, abort, etc.) zero detections is expected and
        # appending an extract_masks error would be factually incorrect.
        classify_ran = self.run.stages["classify"]["status"] not in ("skipped", "pending")
        if self.photos_with_detections == 0 and len(self.photos) > 0 and classify_ran:
            weights_present = False
            try:
                from detector import MEGADETECTOR_ONNX_PATH
                weights_present = os.path.isfile(MEGADETECTOR_ONNX_PATH)
            except ImportError:
                weights_present = False

            if self.photos_subthreshold_only > 0:
                reason, summary = self._subthreshold_reason()
            elif weights_present:
                reason = (
                    f"No detections produced for {len(self.photos)} photo(s). MegaDetector ran but "
                    "found no animals meeting the confidence threshold. Vireo will "
                    "reject every photo with `no_subject_mask`. Lower `detector_confidence` "
                    "in settings or rerun classify with a different threshold if detections "
                    "were expected."
                )
                summary = "Skipped — MegaDetector produced no detections"
            else:
                reason = (
                    f"No detections available for {len(self.photos)} photo(s). MegaDetector "
                    "weights are not downloaded, so the classify stage ran on full images "
                    "and stored no detections. Without detections the mask extraction stage "
                    "has nothing to process, and Vireo will reject every photo with "
                    "`no_subject_mask`. Download MegaDetector V6 from Settings → Identification "
                    "→ Manage models and restart processing."
                )
                summary = "Skipped — MegaDetector weights not downloaded"

            if self.photos_subthreshold_only > 0:
                em_reason = "all_subthreshold"
            elif weights_present:
                em_reason = "no_detections"
            else:
                em_reason = "weights_missing"
            self._exit_early(em_reason, reason, summary)
            return True

        # Mixed-state guard: photos_with_detections > 0 (some photos have
        # qualifying detections — already masked from a prior run) but
        # there are also unmasked photos whose only detections are below
        # the threshold. Without this branch the stage completes silently
        # with "0 masked, 0 skipped" and the user has no way to discover
        # why the unmasked photos were never processed. Production hit
        # this when 4166 of 5054 photos were already masked and the
        # remaining 727 had only sub-threshold detections.
        if self.total == 0 and self.photos_subthreshold_only > 0 and classify_ran:
            reason, summary = self._subthreshold_reason()
            self._exit_early("all_subthreshold", reason, summary)
            return True
        return False

    def _subthreshold_reason(self) -> tuple[str, str]:
        reason = (
            f"{self.photos_subthreshold_only} photo(s) have detections but every "
            f"detection is below the current detector_confidence threshold "
            f"({self.detector_confidence}). Vireo will reject these photos "
            "with `no_subject_mask`. Lower `detector_confidence` in Settings "
            "to extract masks for them."
        )
        summary = (
            f"Skipped — {self.photos_subthreshold_only} photo(s) below "
            f"detector_confidence threshold ({self.detector_confidence})"
        )
        return reason, summary

    def _exit_early(self, em_reason: str, reason: str, summary: str) -> None:
        run = self.run
        log.warning("Mask extraction: %s", reason)
        exit_status, exit_step_status, exit_step_extra, exit_payload = (
            self.extract_masks_early_exit(
                em_reason, self.photos_subthreshold_only,
                self.em_preflight_unreadable, self.em_preflight_masked,
                self.em_offline_latched, self.em_offline_preflight_error,
            )
        )
        # No detection qualified for a mask (empty scenes, or everything
        # below detector_confidence): the stage skipped and the reason says
        # what to change, but the run did not fail. Missing MegaDetector
        # weights, or an exit the pre-flight outage already failed, stay
        # errors: the run could not do what it was asked.
        if exit_status != "failed" and em_reason in (
            "no_detections", "all_subthreshold",
        ):
            run.note(f"[extract_masks] {reason}")
        else:
            run.errors.append(f"[extract_masks] {reason}")
        if self.em_preflight_unscored:
            # The exit reason describes the reachable photos. The dropped
            # rescued photos still owe a score, so the stage does not end
            # as a benign skip.
            unscored = _unscored_rescue_error(self.em_preflight_unscored)
            run.errors.append(unscored)
            exit_status = exit_step_status = "failed"
            exit_step_extra = exit_step_extra or {
                "error": unscored, "error_count": self.em_preflight_unscored,
            }
            exit_payload["rescue_unscored"] = self.em_preflight_unscored
        run.stages["extract_masks"]["status"] = exit_status
        run.runner.update_step(
            run.job["id"], "extract_masks", status=exit_step_status,
            summary=summary, **exit_step_extra,
        )
        run.result["stages"]["extract_masks"] = exit_payload
        run.update_stages(run.runner, run.job["id"], run.stages)

    # -- photo loop --------------------------------------------------

    def _dl_progress(self, phase: str, current: int, total_steps: int) -> None:
        self.run.emit_progress(
            self.run.runner, self.run.job["id"], self.run.stages, "extract_masks", phase,
        )

    def _ensure_weights(self) -> None:
        if self._weights_ensured:
            return
        self.ensure_sam2_weights(
            variant=self.sam2_variant, progress_callback=self._dl_progress,
        )
        self.ensure_dinov2_weights(
            variant=self.dinov2_variant, progress_callback=self._dl_progress,
        )
        self._weights_ensured = True

    def _defer_weight_download(self) -> None:
        # Auto-download SAM2 + DINOv2 weights on first pipeline run.
        # Mirrors the MegaDetector auto-download pattern (commit 90cd0f9):
        # without this, first-time users hit 1 FileNotFoundError per
        # photo instead of either getting the weights automatically
        # or seeing one actionable message.
        #
        # The download is deferred until the loop hits the first true
        # cache miss. With per-variant photo_masks, the worklist now
        # includes every photo with a detection (cache hits are
        # filtered inside the loop, not by a `mask_path IS NULL`
        # prefilter), so gating on ``total > 0`` would force a
        # multi-hundred-MB download even on a fully-cached rerun in
        # an offline / fresh-checkout environment. ``_ensure_weights``
        # is idempotent and a no-op on second invocation.
        from dino_embed import ensure_dinov2_weights
        from masking import ensure_sam2_weights

        self.ensure_dinov2_weights = ensure_dinov2_weights
        self.ensure_sam2_weights = ensure_sam2_weights
        self._weights_ensured = False

    def _mask_photo(self, entry: _MaskEntry) -> _MaskPhoto:
        photo = entry["photo"]
        det_box = entry["det_box"]
        photo_id = photo["id"]
        folder_path = self.folders.get(photo["folder_id"], "")
        return _MaskPhoto(
            entry=entry,
            photo=photo,
            det_box=det_box,
            photo_id=photo_id,
            folder_path=folder_path,
            image_path=os.path.join(folder_path, photo["filename"]),
        )

    def _publish_issues(self) -> None:
        self.run.runner.update_step(
            self.run.job["id"], "extract_masks", error_count=self.issues.count,
            photo_issues=self.issues.snapshot(),
        )

    def _record_failure(self, item: _MaskPhoto, error: Exception) -> None:
        details = analysis_moves.failure_details(error)
        self.failures.append({"photo_id": item.photo_id, **details})
        cause = details["reason"]
        message = f"Mask extraction failed. Example from {item.photo['filename']}: {type(error).__name__}: {error}"
        outcome = "failed"
        if isinstance(error, UnverifiedReviewerBox):
            cause = outcome = "reviewer_box_needs_confirmation"
            message = "Confirm the subject box in Audit → Subject evidence and run Process again."
        elif item.detector_runtime == COMPANION_FRAME_RUNTIME:
            cause = "companion_box"
            message = _COMPANION
        self.outcomes.record(item.photo_id, outcome, error)
        self.issues.record(cause, message, item.photo_id, item.photo["filename"])
        self._publish_issues()
        log.error("Mask extraction failed for photo %s (%s): %s",
                  item.photo_id, item.photo["filename"], error, exc_info=True)

    def _record_unreadable(self, item: _MaskPhoto, *, offline: bool) -> None:
        cause = "source_offline" if offline else "unreadable"
        message = _OFFLINE if offline else "Could not read the original. Check the file and run Process again."
        self.outcomes.record(item.photo_id, cause)
        self.failures.append({"photo_id": item.photo_id, "reason": cause})
        self._record_issue(item, cause, message)

    def _record_issue(self, item: _MaskPhoto, cause: str, message: str) -> None:
        self.issues.record(cause, message, item.photo_id, item.photo["filename"])
        self._publish_issues()
        if item.photo["folder_id"] not in self.em_offline_folder_ids or self.issues.groups[cause]["count"] == 1:
            log.error("Feature extraction issue for photo %s (%s): %s", item.photo_id, item.photo["filename"], message)

    def _report_photo_progress(self, i: int) -> None:
        run = self.run
        self.processed = i + 1
        run.stages["extract_masks"]["count"] = self.processed
        run.stages["extract_masks"]["total"] = self.total
        # What the time estimate knows the eye stage must redo.
        run.stages["extract_masks"]["rebuilt"] = self.outcomes.counts.get("completed", 0)
        needs_confirmation = self.outcomes.counts.get("reviewer_box_needs_confirmation", 0)
        summary = {"summary": f"{needs_confirmation} reviewer boxes to confirm in Audit → Subject Evidence"} if needs_confirmation else {}
        run.runner.update_step(run.job["id"], "extract_masks", **summary,
                           progress={"current": self.processed, "total": self.total},
                           error_count=self.issues.count)
        run.emit_progress(
            run.runner, run.job["id"], run.stages, "extract_masks",
            "Extracting features (SAM2 + DINOv2)",
            rate=round(self.processed / max(time.time() - self.start_time, 0.01) * 60, 1),
        )

    def extract_all(self) -> None:
        run = self.run
        self._defer_weight_download()

        self.processed = 0
        # ``while`` (not ``for``) so a pause that arrives mid-photo
        # can unwind the per-photo mask lock and retry the SAME
        # index after resume without holding the lock across the
        # entire pause. See the pause-unwind branch of the
        # ``except ResourceWaitCancelled`` handler below.
        i = 0
        while i < len(self.photos_to_process):
            entry = self.photos_to_process[i]
            if run.control.should_abort(run.abort):
                break

            item = self._mask_photo(entry)

            try:
                self._score_rescued_box(item)
                # Per-photo serialisation. Two pipelines whose
                # collections overlap can both reach this photo.
                # Without this lock:
                #
                #   - Same variant: both write the same
                #     ``masks/{photo_id}.{variant}.png`` file and
                #     can corrupt each other's bytes mid-write.
                #   - Different variants (e.g. two workspaces
                #     sharing folders but configured with sam2-small
                #     vs sam2-large): the per-variant mask files
                #     don't collide, BUT both runs denormalise into
                #     the same ``photos`` row via
                #     ``set_active_mask_variant`` and
                #     ``masks_features.update_embeddings``. Their writes can
                #     interleave, leaving photos.active_mask_variant
                #     pointing at one variant while photos.dino_*
                #     embeddings were cropped from the other's mask.
                #     regroup reads these denormalised columns, so
                #     the corruption would silently flow into
                #     grouping.
                #
                # Keyed by photo_id alone — not (photo_id, variant) —
                # so the cross-variant collision in (2) is covered.
                # Workspace isn't part of the key because photos are
                # global in Vireo.
                #
                # ``bind_resource_cancel_check(_pause_or_cancel_pending)``
                # swaps the outer parking pause probe for a
                # non-parking one for the duration of this lock:
                # a pause requested while the SAM/DINOv2 inference
                # lease is contended raises ``ResourceWaitCancelled``
                # here instead of parking beneath the photo lock.
                # An unrelated unpaused pipeline reaching the same
                # photo would otherwise block for the entire pause.
                with bind_resource_cancel_check(
                    run.control.pause_or_cancel_pending,
                ), acquire_photo_mask(item.photo_id), self._verified_original(item):
                    outcome = self._extract_photo(i, item)
                if outcome == _STOP:
                    break
                if outcome == _NEXT_PHOTO:
                    i += 1
                    continue
            except ResourceWaitCancelled:
                # The bound non-parking probe raised this because a
                # pause OR cancellation is pending. The per-photo
                # mask lock has already been released by exiting
                # the ``with`` above. If cancellation is what fired,
                # propagate to end the stage; otherwise park at a
                # safe outer boundary (no locks held) and retry the
                # same photo after resume — do NOT advance ``i``.
                if run.control.cancellation_requested():
                    raise
                run.control.pause_checkpoint()
                if run.control.cancellation_requested():
                    raise
                continue
            except Exception as error:  # broad: per-photo boundary; one photo's failure is counted and the batch continues
                self._record_failure(item, error)
                self.em_failed += 1
                # A failed write can leave this connection inside a
                # stale WAL snapshot. Without a rollback, every later
                # photo fails immediately with the same ``database is
                # locked`` error even after the competing writer has
                # moved on.
                try:
                    self.rollback_failed_mask_photo(self.thread_db, item.photo_id)
                finally:
                    if item.mask_file_stage is not None:
                        item.mask_file_stage.restore()

            self._report_photo_progress(i)
            i += 1

    def _score_rescued_box(self, item: _MaskPhoto) -> None:
        """Measure a weak-rescued frame's subject box, which detection left unmeasured.

        Detection measures the boxes at the detector floor before any frame
        is rescued, so a rescued frame's box has no quality score for
        ``sync_primary`` to put on the photo. Only that box is measured: a
        measurement of the frame's other weak boxes would let the "clearly
        sharper region" rule move the subject off the box the rescue
        validated. Runs before the photo's mask lock, which ``analyze_photo``
        takes itself. A source that cannot be read leaves the box unmeasured
        and pending for the next run, and the photo's mask work goes on.
        """
        floor = self.rescue_floor_by_photo.get(item.photo_id)
        repair = self.run.params.repair
        if floor is None or (repair and str(item.photo_id) in repair.skipped):
            return
        detection_id = item.entry["detection_id"]
        if self.thread_db.subjects.analysis(detection_id) is not None:
            return
        if item.photo["folder_id"] in self.em_offline_folder_ids:
            self.rescue_unscored += 1
            self._record_issue(item, "rescue_unscored", _RESCUE)
            return
        from subjects import analyze_photo

        try:
            measured = analyze_photo(
                self.thread_db, item.photo_id, item.image_path, min_conf=floor,
                detector_model="megadetector-v6", detection_id=detection_id,
                checkpoint=self._verification_checkpoint,
            )
        except (ValueError, OSError):
            self.thread_db.rollback()
            log.warning(
                "Rescued subject box of photo %s could not be measured", item.photo_id, exc_info=True,
            )
            measured = 0
        if measured:
            self.rescue_scored += 1
        else:
            self.rescue_unscored += 1
            self._record_issue(item, "rescue_unscored", _RESCUE)

    def _verified_original(self, item: _MaskPhoto) -> Any:
        return analysis_moves.reading(
            self.thread_db, item.photo_id, item.image_path, verify=True,
            checkpoint=self._verification_checkpoint, stats=self.verification,
        )

    def _verification_checkpoint(self) -> None:
        if self.run.control.pause_or_cancel_pending():
            raise ResourceWaitCancelled("Verification interrupted")

    def _extract_photo(self, i: int, item: _MaskPhoto) -> str | None:
        """Mask one photo under its lock; say how the loop moves on."""
        run = self.run
        if run.params.repair and str(item.photo_id) in run.params.repair.skipped:
            return _NEXT_PHOTO
        current = self._sync_primary_subject(item.photo_id)
        if not current:
            # Candidate selection can include people/vehicles, or become stale
            # while waiting for the photo lock. SAM did not run in this branch.
            self.outcomes.record(item.photo_id, "no_retained_animal")
            self.skipped += 1
            return _NEXT_PHOTO
        selected = current[0]
        item.entry["detection_id"] = selected["id"]
        item.detector_runtime = detection_prompt_runtime(selected)
        item.det_box = {k: selected["box_" + k] for k in "xywh"}
        item.entry["detector_model"] = selected["detector_model"]
        item.entry["prompt"] = tuple(selected["box_" + k] for k in "xywh")
        require_original_box(item.detector_runtime)
        if self._reuse_segmentation(item):
            self.processed = i + 1
            return _NEXT_PHOTO

        # Check the offline latch after the local mask cache so an unreachable
        # source still counts as masked when its cached result is usable.
        if item.photo["folder_id"] in self.em_offline_folder_ids:
            self.em_unreadable += 1
            self.em_offline_unreadable += 1
            self._record_unreadable(item, offline=True)
            self._report_photo_progress(i)
            return _NEXT_PHOTO

        # First true cache miss: ensure SAM2 + DINOv2 weights
        # are present before render_proxy/generate_mask runs.
        # No-op on subsequent iterations.
        self._ensure_weights()

        with self._timed("decode"):
            proxy = self.render_proxy(item.image_path, longest_edge=self.proxy_longest_edge)
        if proxy is None:
            # The source didn't load. Ask how far the
            # problem reaches before deciding whether to
            # keep going: one corrupt RAW is this photo's
            # failure, but a share that dropped mid-run
            # will fail every remaining read the same way.
            self._count_unreadable_source(item)
            self._record_unreadable(item, offline=item.photo["folder_id"] in self.em_offline_folder_ids)
            self._report_photo_progress(i)
            return _NEXT_PHOTO
        if run.control.should_abort_without_pause(run.abort):
            return _STOP

        # GPU serialisation lives inside masking.generate_mask
        # (around the encoder/decoder session.run calls). Holding
        # the semaphore here, through SAM weight load + image
        # preprocessing + prompt-coord math, would block other
        # pipelines' GPU work for CPU-only phases.
        mask = self._generate_aligned_mask(item, proxy)
        if run.control.should_abort_without_pause(run.abort):
            return _STOP
        if mask is None or not self._has_subject(item, mask):
            subject_masks.record_segmentation_miss(
                self.thread_db, item.photo_id, self.sam2_variant, item.entry, item.detector_runtime, proxy,
            )
            self.processed = i + 1
            return _NEXT_PHOTO

        completeness, features, analysis_report, embeddings = (
            self._analyze_and_embed(item, proxy, mask)
        )
        if run.control.should_abort_without_pause(run.abort):
            return _STOP

        with self._timed("store"):
            self._store_mask(item, mask, completeness, features, analysis_report, embeddings)
        self.outcomes.record(item.photo_id, "completed")
        self.masked += 1
        return None

    def _sync_primary_subject(self, photo_id: int) -> list[dict[str, Any]]:
        """Resolve both state and extraction against the same candidate set,
        including MDv6-only weak rescue. Synchronizing under the lock clears
        old eye/DINO results when the effective primary changed.
        """
        from subjects import retained, sync_primary
        rescue_floor = self.rescue_floor_by_photo.get(photo_id)
        subject_floor = self.detector_confidence if rescue_floor is None else rescue_floor
        subject_detector = None if rescue_floor is None else "megadetector-v6"
        sync_primary(
            self.thread_db, photo_id, min_conf=subject_floor,
            detector_model=subject_detector,
        )
        self.thread_db.commit_with_retry()
        return retained(
            self.thread_db, photo_id, min_conf=subject_floor,
            detector_model=subject_detector,
        )

    def _reuse_segmentation(self, item: _MaskPhoto) -> bool:
        """Account for a current answer before opening the source or loading models."""
        if not self.run.params.repair and subject_masks.reuse_segmentation_miss(
            self.thread_db, item.photo_id, item.entry["detection_id"], self.sam2_variant, item.image_path,
        ):
            self.outcomes.record(item.photo_id, "cached_no_subject")
            self.skipped += 1
            return True
        if self._reuse_cached_mask(item):
            invalidated = False
            if item.existing is not None and item.existing["subject_detail"] is None:
                invalidated = self._measure_cached_detail(item)
            # A dropped cache row means the photo now has no mask; the
            # next run regenerates it, so do not count it as masked.
            tag = "cache_invalidated" if invalidated else "cached"
            self.outcomes.record(item.photo_id, tag)
            if not invalidated:
                # Another variant's no-subject answer no longer describes
                # the active mask; left in place it keeps the photo unranked.
                self.thread_db.masks_features.clear_segmentation_miss(item.photo_id)
                self.thread_db.commit_with_retry()
                self.masked += 1
                if item.existing is not None and item.existing.get("set_aside_by") is not None:
                    self.set_aside_reused += 1
            return True
        return False

    def _reuse_cached_mask(self, item: _MaskPhoto) -> bool:
        """Re-activate an unchanged cached mask instead of rerunning SAM.

        Cache hit: a row already exists for (photo, variant) AND its stored
        prompt + detector still match the current primary detection AND the
        file is on disk. In that case the SAM result is unchanged, so we
        only re-activate the mask (cheap denormalize) and skip the heavy
        SAM + DINOv2 work.
        """
        entry = item.entry
        item.existing = existing = self.thread_db.masks_features.get_mask(
            item.photo_id, self.sam2_variant,
        )
        # A stored mask without pixels is not a result to reuse: SAM runs
        # again, and an upgrade's set-aside copy of one is never reactivated.
        if existing is None or existing.get("subject_size") == 0:
            return False
        from masking import cached_mask_frame_matches

        frame = self.require_original_reviewer_frame(
            item.image_path, item.detector_runtime,
            detector_model=item.entry.get("detector_model"), verify_mask_frame=True,
        )
        cached_prompt = (
            existing["prompt_x"], existing["prompt_y"],
            existing["prompt_w"], existing["prompt_h"],
        )
        if not (existing["detector_model"]
                == entry["detector_model"]
                and cached_prompt == entry["prompt"]
                and existing["path"]
                and os.path.isfile(existing["path"])
                and cached_mask_frame_matches(existing["path"], frame)):
            return False
        if existing.get("set_aside_by") is not None:
            # Only reactivate when the full cache-hit state check below
            # would pass — reactivation commits the mask back into
            # active use, so a regeneration failure must never leave a
            # migration-distrusted mask active with a stale embedding
            # or recipe-rendered quality input.
            if (self.run.params.raw_subject_analysis
                    or existing.get("set_aside_embedding_variant") != self.dinov2_variant):
                return False
            pre_state = self.thread_db.masks_features.photo_mask_state(item.photo_id)
            if pre_state is None or pre_state["quality_input_recipe"] is not None:
                return False
            if not self._reactivate_set_aside(item):
                return False
        # The cheap skip (re-activate only) is correct
        # ONLY when the photos row is already fully
        # consistent for this variant. set_active_mask_
        # variant denormalises this variant's mask
        # features, but it does NOT touch the
        # dino_* embeddings — those still describe
        # whatever mask was active when they were last
        # computed. If the row is currently active on a
        # different SAM variant (e.g. two workspaces
        # share a folder but use sam2-small vs -large),
        # re-activating would leave the denormalised
        # mask features describing this variant while
        # the subject embedding was cropped from the
        # other variant's mask. regroup reads both off
        # the photos row, so it would mix them. Only
        # skip when active_mask_variant AND
        # dino_embedding_variant already match; else
        # fall through to the full recompute, which
        # writes set_active_mask_variant +
        # masks_features.update_embeddings together.
        # Subject switching (subjects.sync_primary)
        # clears both active_mask_variant AND
        # dino_subject_embedding atomically inside
        # ``db.subjects.clear_primary_features``, so an
        # active_mask_variant that still equals
        # sam2_variant is enough to prove the
        # denormalised subject state is fresh —
        # a subject A→B→A round-trip would have
        # nulled the variant here before the
        # embedding could go stale.
        state = self.thread_db.masks_features.photo_mask_state(item.photo_id)
        return bool(
            state is not None
            and not self.run.params.raw_subject_analysis
            and state["quality_input_recipe"] is None
            and state["active_mask_variant"]
            == self.sam2_variant
            and state["dino_embedding_variant"]
            == self.dinov2_variant
        )

    def _reactivate_set_aside(self, item: _MaskPhoto) -> bool:
        """Put a mask an upgrade set aside back in use, now that this run has proven it.

        False when the mask was not the photo's active one or its embedding
        no longer fits; SAM then makes the mask again and replaces the row.
        """
        thread_db = self.thread_db
        reactivated = thread_db.masks_features.reactivate_set_aside(
            item.photo_id, self.sam2_variant, self.detector_confidence,
            weak_rescue_min_conf=self.rescue_floor_by_photo.get(item.photo_id),
        )
        if reactivated:
            thread_db.commit_with_retry()
        return reactivated

    def _count_unreadable_source(self, item: _MaskPhoto) -> None:
        self.em_unreadable += 1
        if self._latch_offline_folder(item):
            self.em_offline_unreadable += 1

    def _latch_offline_folder(self, item: _MaskPhoto) -> bool:
        """Probe the source; on an outage record the reason and latch the folder.

        Returns True when the probe confirmed the source went offline.
        The reason feeds the fatal end-of-stage message; omitting it
        produces a malformed "photos unreachable — ." line that names no
        source to reconnect. Latch the folder, not the run: a
        mount-scoped outage proves the photos on that volume are gone,
        but a collection can span several volumes and the local disk —
        writing off everything still unprocessed would skip masks we
        could have made and file those photos under an outage that
        never touched them. Other folders cost one failed read each
        to discover, which is nothing next to a wrongly abandoned run.
        """
        offline = self.source_offline_reason(
            item.folder_path, item.image_path,
        )
        if offline is None:
            return False
        _scope, reason = offline
        if reason not in self.em_offline_reasons:
            self.em_offline_reasons.append(reason)
        self.em_offline_folder_ids.add(item.photo["folder_id"])
        return True

    def _generate_aligned_mask(self, item: _MaskPhoto, proxy: Image.Image) -> np.ndarray | None:
        """The SAM mask for the photo's prompt; None (counted) when SAM made none."""
        with self._timed("segment"):
            item.frame_id = getattr(proxy, "info", {}).get("vireo_subject_frame_id")
            self.require_aligned_detector_prompt(proxy, item.detector_runtime, detector_model=item.entry.get("detector_model"))
            mask = self.generate_mask(proxy, item.det_box, variant=self.sam2_variant)
            item.comparison_inputs = measurement_inputs(proxy, item.entry["detection_id"], item.detector_runtime, getattr(proxy, "info", {}).get("vireo_sam_generation"))
        if mask is None:
            self.outcomes.record(item.photo_id, "sam_no_mask")
            self.skipped += 1
        return mask

    def _has_subject(self, item: _MaskPhoto, mask: np.ndarray) -> bool:
        """Whether the mask has any pixels; an empty one is counted and not stored.

        SAM answered, and the answer is that the detected region holds no
        subject. Storing that mask would give the photo zero-valued quality
        measurements that read as a finished analysis, so nothing is
        measured or embedded. A mask row the photo already has is
        left as it is.
        """
        if np.any(mask):
            return True
        self.outcomes.record(item.photo_id, EMPTY_MASK_OUTCOME)
        self.empty_masks += 1
        return False

    def _analyze_and_embed(
        self, item: _MaskPhoto, proxy: Image.Image, mask: np.ndarray,
    ) -> tuple[float, dict[str, Any], dict[str, Any] | None, tuple[bytes | None, bytes]]:
        """Run the quality analysis and the DINOv2 embedding side by side.

        Both read only the proxy and the mask, so neither result changes.
        The embedding is an ONNX call that releases the GIL; the analysis is
        mostly single-threaded numpy and scipy. Overlapping them hides the
        analysis: about 0.3 s of the 4.5 s each photo took with sam2-large
        on an M3 Max (docs/investigations/subject-feature-extraction-throughput.md).
        The pool has one thread, so at most one analysis runs at a time, and
        this waits for it before returning or raising, so none outlives the
        photo's lock. The copied context carries the job's bound cancel probes
        into the analysis thread.
        """
        if self._analysis_pool is None:
            self._analysis_pool = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="vireo-mask-analysis",
            )
        analysis = self._analysis_pool.submit(
            contextvars.copy_context().run, self._timed_analysis, item, proxy, mask,
        )
        try:
            with self._timed("embed"):
                embeddings = self._dino_embeddings(proxy, mask)
        finally:
            wait([analysis])
        return (*analysis.result(), embeddings)

    def _timed_analysis(
        self, item: _MaskPhoto, proxy: Image.Image, mask: np.ndarray,
    ) -> tuple[float, dict[str, Any], dict[str, Any] | None]:
        with self._timed("analyze"):
            return self._analyze_subject(item, proxy, mask)

    def _analyze_subject(
        self, item: _MaskPhoto, proxy: Image.Image, mask: np.ndarray,
    ) -> tuple[float, dict[str, Any], dict[str, Any] | None]:
        completeness = self.crop_completeness(mask)
        features = self.compute_all_quality_features(proxy, mask)
        features["quality_input_recipe"] = None
        analysis_report = None
        if self.raw_session is not None:
            from raw_analysis import (
                RECIPE,
                analyze_subject,
                resize_linear,
                scoring_features,
            )

            linear = self.raw_session.load(item.image_path)
            if (linear is not None and abs(
                linear.shape[1] / linear.shape[0] - proxy.width / proxy.height
            ) <= 0.02):
                corrected, analysis_report = analyze_subject(
                    resize_linear(linear, proxy.size), mask,
                )
                corrected.close()
                analysis_report.update(self.raw_session.source_metadata())
                features = scoring_features(analysis_report)
                features["quality_input_recipe"] = RECIPE
        features.update(self._measure_detail(item, mask))
        return completeness, features, analysis_report

    def _measure_detail(self, item: _MaskPhoto, mask: np.ndarray) -> dict[str, Any]:
        """Subject detail for a freshly made mask (``quality.measure_subject_detail``).

        A source that cannot be re-read for it leaves the measurement
        unmade, which the next run treats as pending work. Empty results
        (the source went unreachable between the proxy decode and the
        measurement's own read of it) also credit ``detail_unreadable`` so finalize
        does not report "completed" with planned work left behind.
        """
        with self._timed("detail"):
            proof = {"expected_frame_id": item.frame_id} if item.frame_id is not None else {}
            measured = self.measure_subject_detail(
                mask, source_path=item.image_path, frame_size=self.frame_size(item.photo),
                **proof,
            )
        if not measured:
            self.detail_unreadable += 1
            self._record_issue(item, "detail_unreadable", _DETAIL)
            self._latch_offline_folder(item)
        return measured

    def _measure_cached_detail(self, item: _MaskPhoto) -> bool:
        """Measure subject detail for a cached mask that predates it, without SAM.

        The cached branch never needs the source for the mask itself, so a
        source that cannot be read keeps the photo masked and credits
        ``detail_unreadable``; the measurement stays NULL and pending for
        the next run. A mask PNG that fails to decode is a different
        failure: the cache is lost, so the file AND its row are dropped
        and the next run regenerates the mask from scratch. Dropping the
        row (not just the file) is what breaks the loop when the unlink
        itself is refused, since the cache check only consults the row
        and ``os.path.isfile``.

        Returns True when the cache row was actually dropped. The caller
        uses this to skip cache-hit and masked accounting for a photo
        that now has no mask on disk.
        """
        existing = item.existing
        if existing is None:
            return False
        if item.photo["folder_id"] in self.em_offline_folder_ids:
            self.detail_unreadable += 1
            self._record_issue(item, "detail_unreadable", _DETAIL)
            return False
        with self._timed("detail"):
            from detection_id import prompt_frame_id

            frame_id = prompt_frame_id(item.detector_runtime)
            proof = {"expected_frame_id": frame_id} if frame_id is not None else {}
            measured = self.measure_cached_subject_detail(
                existing["path"], item.image_path, self.frame_size(item.photo),
                **proof,
            )
        if measured is self.mask_cache_invalid:
            dropped = self.thread_db.masks_features.drop_cache_entry(
                item.photo_id, self.sam2_variant, existing["path"],
            )
            self.thread_db.commit_with_retry()
            if dropped:
                self.mask_cache_invalidated += 1
                self._record_issue(item, "mask_cache_invalidated", _CACHE)
            return dropped
        if measured is None:
            self.detail_unreadable += 1
            self._record_issue(item, "detail_unreadable", _DETAIL)
            self._latch_offline_folder(item)
            return False
        if not isinstance(measured, dict):
            return False
        self.thread_db.masks_features.set_subject_detail(
            item.photo_id, self.sam2_variant, measured["subject_detail"], measured["subject_detail_px"],
            expected_path=existing["path"],
        )
        subject_masks.require_current_prompt(
            self.thread_db, item.entry["detection_id"], item.detector_runtime, item.entry["prompt"],
        )
        self.thread_db.commit_with_retry()
        self.detail_measured += 1
        return False

    def _store_mask(
        self, item: _MaskPhoto, mask: np.ndarray, completeness: float,
        features: dict[str, Any], analysis_report: dict[str, Any] | None,
        embeddings: tuple[bytes | None, bytes],
    ) -> None:
        thread_db = self.thread_db
        entry = item.entry
        photo_id = item.photo_id
        # Per-mask features (move from photos row into
        # photo_masks; set_active_mask_variant denormalizes
        # them back into photos for downstream readers).
        mask_subject_tenengrad = features.pop(
            "subject_tenengrad", None,
        )
        mask_bg_tenengrad = features.pop("bg_tenengrad", None)
        mask_subject_size = _mask_subject_size(mask)

        subj_emb_blob, global_emb_blob = embeddings

        item.mask_file_stage = self.staged_mask_file.create(
            mask,
            self.masks_dir,
            photo_id,
            self.sam2_variant,
            partial(self.save_mask, frame_id=item.frame_id) if item.frame_id else self.save_mask,
            previous_path=(
                item.existing["path"] if item.existing else None
            ),
        )
        mask_path = item.mask_file_stage.final_path
        analysis_moves.validate(thread_db, photo_id)
        thread_db.masks_features.upsert_mask(
            photo_id=photo_id,
            variant=self.sam2_variant,
            path=mask_path,
            detector_model=entry["detector_model"],
            prompt=entry["prompt"],
            quality=MaskQuality(
                comparison_inputs=item.comparison_inputs,
                subject_size=mask_subject_size,
                subject_tenengrad=mask_subject_tenengrad,
                bg_tenengrad=mask_bg_tenengrad,
                crop_complete=completeness,
                quality_input_recipe=features.pop("quality_input_recipe", None),
                subject_clip_high=features.pop("subject_clip_high", None),
                subject_clip_low=features.pop("subject_clip_low", None),
                subject_y_median=features.pop("subject_y_median", None),
                bg_separation=features.pop("bg_separation", None),
                phash_crop=features.pop("phash_crop", None),
                noise_estimate=features.pop("noise_estimate", None),
                subject_detail=features.pop("subject_detail", None),
                subject_detail_px=features.pop("subject_detail_px", None),
            ),
        )
        subject_masks.require_current_prompt(
            thread_db, entry["detection_id"], item.detector_runtime, entry["prompt"],
        )
        subject_masks.set_active_mask_variant(
            thread_db, photo_id, self.sam2_variant,
            weak_rescue_min_conf=self.rescue_floor_by_photo.get(photo_id),
        )
        # Remaining (non-mask) per-photo features still land
        # on the photos row.  mask_path / crop_complete /
        # subject_tenengrad / bg_tenengrad now flow via
        # set_active_mask_variant above, so they are
        # intentionally NOT passed here.
        if features:
            thread_db.masks_features.update_pipeline_features(
                photo_id, PipelineFeatures(**features),
            )
        if analysis_report is not None:
            thread_db.masks_features.save_subject_raw_analysis(
                entry["detection_id"], analysis_report,
            )
        thread_db.masks_features.update_embeddings(
            photo_id,
            dino_subject_embedding=subj_emb_blob,
            dino_global_embedding=global_emb_blob,
            variant=self.dinov2_variant,
        )
        # Publish a new immutable PNG, then atomically move
        # the mask row, active denormalized fields, quality
        # features, and embeddings to that generation. The
        # predecessor remains readable until the commit;
        # finish removes it only after the database points
        # at the new path.
        analysis_moves.validate(thread_db, photo_id, mapping_only=True)
        item.mask_file_stage.install()
        thread_db.commit_with_retry()
        item.mask_file_stage.finish()
        item.mask_file_stage = None

    def _dino_embeddings(self, proxy: Image.Image, mask: np.ndarray) -> tuple[bytes | None, bytes]:
        """Return the (subject, global) DINOv2 embedding blobs for a mask."""
        # GPU serialisation lives inside dino_embed.embed /
        # embed_batch (around the session.run call), so the
        # semaphore is not held through per-image
        # resize/normalize preprocessing.
        subject_crop = self.crop_subject(proxy, mask, margin=0.15)
        if subject_crop is not None:
            embs = self.embed_batch(
                [subject_crop, proxy], variant=self.dinov2_variant,
            )
            subj_emb_blob = self.embedding_to_blob(embs[0])
            global_emb_blob = self.embedding_to_blob(embs[1])
        else:
            subj_emb_blob = None
            global_emb_blob = self.embedding_to_blob(
                self.embed(proxy, variant=self.dinov2_variant),
            )
        return subj_emb_blob, global_emb_blob

    # -- rollup ------------------------------------------------------

    def finish_cancelled(self) -> None:
        """Distinguish a user cancel from a clean completion: pin a
        "Cancelled" summary on the final step update so the job tree
        doesn't report a half-done stage as if it ran to term, as the
        classify-cancel path does.

        A cache invalidation or an unmeasured detail recorded before the
        cancel reached this branch is kept on the stage result and in
        the step's ``error_count``, matching ``finalize``. Without that,
        a cancel that arrives after ``_measure_cached_detail`` has
        dropped a mask leaves the Jobs row zero-warning next to photos
        that now have no mask on disk, and the next run has no rebuild
        warning to show.
        """
        run = self.run
        run.stages["extract_masks"]["status"] = "completed"
        progress = {"current": self.processed, "total": self.total}
        em_summary = (
            f"Cancelled ({self.processed} of {self.total} processed)"
            if self.total else "Cancelled"
        )
        run.runner.update_step(
            run.job["id"], "extract_masks", status="completed",
            progress=progress,
            summary=em_summary,
            # Warnings on the Jobs page render off the step's
            # ``error_count`` — the mid-loop updates and the
            # normal finalizer both include unreadable counts and
            # the cache/detail counters, so the cancel branch has
            # to as well or a cancel that arrives after a source
            # dropped (or a cached mask was invalidated) shows a
            # zero-warning row alongside a result that records
            # positive ``unreadable`` / ``mask_cache_invalidated``.
            error_count=(
                self.em_failed + self.em_unreadable
                + self.em_preflight_unreadable
                + self.detail_unreadable
                + self.rescue_unscored
                + self.mask_cache_invalidated
            ),
        )
        if self.mask_cache_invalidated > 0:
            # The cache rows AND files for these photos were dropped
            # before the cancel reached this branch, so the next
            # Process run will rebuild them. Surface that the same way
            # ``finalize`` does — ``_build_rollups`` is the shared text
            # — so the user sees why those photos lost their mask.
            run.errors.append(
                f"[extract_masks] "
                f"{_invalidated_cache(self.mask_cache_invalidated)} "
                f"and will be rebuilt on the next Process run."
            )
        run.result["stages"]["extract_masks"] = {
            "masked": self.masked + self.em_preflight_masked,
            "skipped": self.skipped, "empty_masks": self.empty_masks, "failed": self.em_failed,
            "unreadable": self.em_unreadable + self.em_preflight_unreadable,
            # Preflight-inclusive, matching the normal finalizer:
            # the loop total alone can't cover photos that never
            # reached the loop.
            "total": (
                self.total + self.em_preflight_unreadable
                + self.em_preflight_masked
            ),
            "detail_measured": self.detail_measured,
            "detail_unreadable": self.detail_unreadable,
            "rescue_scored": self.rescue_scored,
            "rescue_unscored": self.rescue_unscored,
            "set_aside_reused": self.set_aside_reused,
            "mask_cache_invalidated": self.mask_cache_invalidated,
            "cancelled": True,
            "phase_seconds": self._phase_seconds_result(),
        }

    def _summary(self, masked: int, unreadable: int, failed: int) -> str:
        """The step summary: every outcome with a count, in a fixed order."""
        parts = [f"{masked} masked", f"{self.skipped} skipped"]
        if self.empty_masks:
            parts.append(_empty_masks(self.empty_masks))
        if unreadable:
            parts.append(f"{unreadable} unreadable")
        if failed:
            parts.append(f"{failed} failed")
        if self.detail_measured:
            parts.append(f"{self.detail_measured} detail measured")
        if self.detail_unreadable:
            parts.append(f"{self.detail_unreadable} detail unmeasured")
        if self.rescue_scored:
            parts.append(f"{self.rescue_scored} rescued weak detections scored")
        if self.rescue_unscored:
            parts.append(f"{self.rescue_unscored} rescued weak detections unscored")
        if self.set_aside_reused:
            parts.append(f"{self.set_aside_reused} reused after an upgrade set them aside")
        if self.mask_cache_invalidated:
            parts.append(f"{self.mask_cache_invalidated} mask cache dropped")
        if self.photos_subthreshold_only > 0:
            parts.append(
                f"{self.photos_subthreshold_only} below detector_confidence "
                f"({self.detector_confidence})"
            )
        return ", ".join(parts)

    def _build_rollups(
        self, *, em_failed: int, em_other_unreadable: int,
        em_offline_unreadable: int, em_total_candidates: int,
    ) -> tuple[str | None, list[str]]:
        """The fatal + secondary error lines this stage emits."""
        # Source outages own the headline: "reconnect this volume" is
        # the actionable message, and its Fatal prefix keeps the
        # end-of-run summary from picking a lesser warning. Each cause
        # reports only the photos it actually explains — a corrupt file
        # in a healthy folder is not recovered by reconnecting a drive.
        fatal = None
        if em_offline_unreadable > 0:
            fatal = (
                f"[extract_masks] Fatal: {em_offline_unreadable} "
                f"of {em_total_candidates} photos offline — "
                f"{'; '.join(self.em_offline_reasons)}. Reconnect the "
                f"source and run Process again; until then these "
                f"photos have no mask and Review rejects "
                f"them as `no_subject_mask`."
            )
        secondary: list[str] = []
        if em_other_unreadable > 0:
            secondary.append(
                f"[extract_masks] {em_other_unreadable} of "
                f"{em_total_candidates} photos could not be read, "
                f"so they have no mask and Review rejects "
                f"them as `no_subject_mask`."
            )
        needs_confirmation = self.outcomes.counts.get("reviewer_box_needs_confirmation", 0)
        if needs_confirmation:
            secondary.append(f"[extract_masks] {needs_confirmation} reviewer boxes need confirmation. "
                             "Open Audit → Subject evidence to find the photos, confirm their boxes, and run Process again.")
        companion = self.issues.groups.get("companion_box", {}).get("count", 0)
        if companion:
            secondary.append(f"[extract_masks] {companion} of {em_total_candidates} photos need new subject boxes. {_COMPANION}")
        if em_failed > needs_confirmation + companion:
            secondary.append(
                f"[extract_masks] {em_failed - needs_confirmation - companion} of {em_total_candidates} photos "
                f"failed mask extraction"
            )
        if self.detail_unreadable > 0:
            secondary.append(
                f"[extract_masks] {_unmeasured_detail(self.detail_unreadable)} "
                f"because the source could not be read; run Process again "
                f"when it is reachable."
            )
        if self.rescue_unscored > 0:
            secondary.append(_unscored_rescue_error(self.rescue_unscored))
        if self.mask_cache_invalidated > 0:
            secondary.append(
                f"[extract_masks] "
                f"{_invalidated_cache(self.mask_cache_invalidated)} "
                f"and will be rebuilt on the next Process run."
            )
        return fatal, secondary

    def finalize(self) -> None:
        run = self.run
        em_failed = self.em_failed
        em_unreadable = self.em_unreadable
        em_offline_unreadable = self.em_offline_unreadable
        photos_subthreshold_only = self.photos_subthreshold_only
        # Reported count spans both the photos this loop failed to
        # read and the ones the pre-flight dropped; the rollup
        # messages below stay keyed on the in-loop count because
        # the pre-flight branch already appended its own error.
        em_unreadable_all = em_unreadable + self.em_preflight_unreadable
        # ``total`` counts only what reached the loop, so it can't
        # be the denominator once pre-flight drops are folded into
        # the outcome counts — that publishes impossible tallies
        # like "3 unreadable of 0" and breaks any consumer deriving
        # coverage from them. Progress reporting
        # keeps using the loop-scoped ``total``.
        em_masked_all = self.masked + self.em_preflight_masked
        em_total_candidates = (
            self.total + self.em_preflight_unreadable + self.em_preflight_masked
        )
        final_status = (
            "failed"
            if em_failed > 0 or em_unreadable_all > 0
            or self.detail_unreadable > 0
            or self.rescue_unscored > 0
            or self.mask_cache_invalidated > 0
            or self.em_offline_latched
            else "completed"
        )
        run.stages["extract_masks"]["status"] = final_status
        em_fatal_msg, em_secondary_rollups = self._build_rollups(
            em_failed=em_failed,
            em_other_unreadable=em_unreadable - em_offline_unreadable,
            em_offline_unreadable=em_offline_unreadable,
            em_total_candidates=em_total_candidates,
        )
        # Emit the actionable Fatal last so any collapse-by-stage
        # consumer that keeps whichever entry appeared last for
        # each stage still sees the reconnect instruction rather
        # than the generic "failed mask extraction" rollup.
        # The Extract card and
        # top-level banner already prefer Fatal explicitly; this
        # protects other listeners (job event streams, exports)
        # from the same silent-last-wins collapse.
        run.errors.extend(em_secondary_rollups)
        if em_fatal_msg:
            run.errors.append(em_fatal_msg)
        em_rollup = em_fatal_msg or (
            em_secondary_rollups[0]
            if em_secondary_rollups else None
        )
        run.runner.update_step(run.job["id"], "extract_masks", status=final_status,
                           summary=self._summary(em_masked_all, em_unreadable_all, em_failed),
                           error_count=(em_failed + em_unreadable_all
                                        + self.detail_unreadable
                                        + self.rescue_unscored
                                        + self.mask_cache_invalidated),
                           error=em_rollup)
        run.result["stages"]["extract_masks"] = {
            "masked": em_masked_all, "skipped": self.skipped,
            "empty_masks": self.empty_masks,
            "failed": em_failed,
            "unreadable": em_unreadable_all,
            "total": em_total_candidates,
            "subthreshold": photos_subthreshold_only,
            "detail_measured": self.detail_measured,
            "detail_unreadable": self.detail_unreadable,
            "rescue_scored": self.rescue_scored,
            "rescue_unscored": self.rescue_unscored,
            "set_aside_reused": self.set_aside_reused,
            "mask_cache_invalidated": self.mask_cache_invalidated,
            "phase_seconds": self._phase_seconds_result(),
        }


def eye_keypoints_stage(
    run: PipelineRun,
    *,
    _still_offline_folder_ids_of: StillOfflineFolderIds,
    source_offline_state: SourceOfflineState,
) -> None:
    """Run per-photo eye keypoint detection between mask extraction and scoring.

    No-op when the stage is disabled by config, when no SuperAnimal
    weights are on disk (users opt-in via the pipeline models card),
    or when no eligible photos remain. Per-photo failures are logged
    and do not abort the stage.
    """
    if (
        run.params.skip_eye_keypoints
        or run.params.skip_extract_masks
        or run.abort.is_set()
        or not run.collection_id
    ):
        run.stages["eye_keypoints"]["status"] = "skipped"
        run.runner.update_step(
            run.job["id"], "eye_keypoints", status="completed", summary="Skipped",
        )
        return

    run.stages["eye_keypoints"]["status"] = "running"
    run.runner.update_step(run.job["id"], "eye_keypoints", status="running")
    run.update_stages(run.runner, run.job["id"], run.stages)

    eyes = _EyeKeypointPass(
        run,
        still_offline_folder_ids_of=_still_offline_folder_ids_of,
        source_offline_state=source_offline_state,
    )
    try:
        eyes.setup()
        if eyes.exit_on_preflight_skip():
            return
        eyes.load_worklist()
        eyes.drop_offline_folders()
        eyes.start_counting()
        if eyes.exit_without_weights():
            return
        eyes.detect()
        eyes.finalize()
        eyes.report_measurements()
    except ResourceWaitCancelled:
        # ``detect_eye_keypoints_stage`` catches ``ResourceWaitCancelled``
        # per-photo in ``pipeline.py``, so the per-photo inference path
        # never reaches this outer handler. It is defense-in-depth: a
        # cancel raised elsewhere inside this ``try`` (e.g. a cache-lock
        # guard reached before the download loop) would otherwise be
        # caught below as ``Exception`` and recorded as "[eye_keypoints]
        # Fatal", inflating the failure count for a cooperative cancel.
        # Mirrors the ``extract_masks`` cancel handler so the summary
        # lines up with the other stages' cancel outcomes.
        run.abort.set()
        eyes.finish_cancelled()
    except Exception as e:  # broad: stage boundary; any failure is recorded as this stage's fatal error
        run.errors.append(f"[eye_keypoints] Fatal: {e}")
        log.exception("Eye keypoints stage failed")
        run.stages["eye_keypoints"]["status"] = "failed"
        run.runner.update_step(
            run.job["id"], "eye_keypoints", status="failed", error=str(e),
        )

    run.update_stages(run.runner, run.job["id"], run.stages)


class _EyeKeypointPass:
    """State shared across one eye_keypoints stage run."""

    def __init__(
        self,
        run: PipelineRun,
        *,
        still_offline_folder_ids_of: StillOfflineFolderIds,
        source_offline_state: SourceOfflineState,
    ) -> None:
        self.run = run
        self.still_offline_folder_ids_of = still_offline_folder_ids_of
        self.source_offline_state = source_offline_state

    # -- setup -------------------------------------------------------

    def setup(self) -> None:
        import config as cfg
        from pipeline import (
            _resolve_collection_photo_ids,
            detect_eye_keypoints_stage,
            eye_keypoint_stage_preflight,
        )

        self.resolve_collection_photo_ids = _resolve_collection_photo_ids
        self.detect_eye_keypoints_stage = detect_eye_keypoints_stage
        self.eye_keypoint_stage_preflight = eye_keypoint_stage_preflight

        self.thread_db = self.run.database_factory(self.run.db_path)
        self.thread_db.verify_catalog_key(self.run.workspace_id)
        effective_cfg = self.thread_db.get_effective_config(cfg.load())
        self.pipeline_cfg = dict(effective_cfg.get("pipeline", {}))

        # Apply the per-run eye-detect override only when the caller
        # sent an explicit signal. ``skip_eye_keypoints=False`` alone
        # is not proof of opt-in: ``the "Full" saved process`` sets it
        # to False as a base default, so an after-import ``full``
        # chain would otherwise force ``eye_detect_enabled=True``
        # against a workspace whose Settings default is False (the
        # new default) — triggering SuperAnimal downloads and eye-
        # based scoring by default. ``eye_detect_override`` is the
        # explicit signal the Process page sends alongside its
        # checkbox state; strategy expansion leaves it None, so a
        # chained ``full`` run respects the user's Settings value.
        if self.run.params.eye_detect_override is not None:
            self.pipeline_cfg["eye_detect_enabled"] = self.run.params.eye_detect_override

    def exit_on_preflight_skip(self) -> bool:
        """Mirror the stage-level preflight so a no-op run doesn't pay the
        O(N) eligibility join cost or report a misleading
        "0 of N processed" summary on large libraries.

        True when the stage is done.
        """
        run = self.run
        skip_reason = self.eye_keypoint_stage_preflight(self.pipeline_cfg)
        if skip_reason is None:
            return False
        run.stages["eye_keypoints"]["status"] = "skipped"
        run.runner.update_step(
            run.job["id"], "eye_keypoints",
            status="completed", summary=f"Skipped — {skip_reason}",
        )
        run.result["stages"]["eye_keypoints"] = {
            "processed": 0, "total": 0, "skipped": skip_reason,
        }
        run.update_stages(run.runner, run.job["id"], run.stages)
        return True

    # -- worklist ----------------------------------------------------

    def load_worklist(self) -> None:
        params = self.run.params
        self.eye_exclude_ids: set[int] = set(params.exclude_photo_ids or ())
        self.eye_outcomes: dict[int, str] = {}
        for failure in self.run.result["stages"].get("extract_masks", {}).get("failures", []):
            self.eye_exclude_ids.add(failure["photo_id"])
            self.eye_outcomes[failure["photo_id"]] = failure["reason"]
        if params.repair:
            self.eye_exclude_ids.update(map(int, params.repair.skipped))
        collection_photo_ids = (
            self.resolve_collection_photo_ids(self.thread_db, self.run.collection_id)
            if self.run.collection_id is not None else None
        )
        # Honor preview-deselection so the eye stage matches the set of
        # photos extract/regroup will act on. Without this the stage
        # mutates eye_* for unchecked photos and those values are locked
        # in by the eye_tenengrad IS NULL idempotency guard on reruns.
        if self.eye_exclude_ids and collection_photo_ids is not None:
            collection_photo_ids = {
                pid for pid in collection_photo_ids
                if pid not in self.eye_exclude_ids
            }
        from services.stage_counts import count_eye_keypoint_eligible
        self.eligible = count_eye_keypoint_eligible(self.thread_db, collection_photo_ids)
        self.photos = subject_masks.list_photos_for_eye_keypoint_stage(
            self.thread_db, photo_ids=collection_photo_ids,
        )
        self.pending = len(self.photos)
        # Defensive second filter: when collection_photo_ids is None
        # (whole-workspace path) the DB query above returned every
        # eligible row, so excluded IDs would otherwise still influence
        # the download planner below and trigger weights for variants no
        # included photo routes to.
        if self.eye_exclude_ids:
            self.photos = [
                p for p in self.photos
                if p["id"] not in self.eye_exclude_ids
            ]

    def drop_offline_folders(self) -> None:
        """Drop photos whose folder is offline.

        eye_keypoints also opens the source image (via the pipeline
        detect_eye_keypoints_stage → keypoint runners), so without this it
        would walk every unreachable photo and record them as eye-detection
        failures. Same rules as ``extract_masks``: always probe the
        worklist's folders (a cached classify or eye-only rerun reads no
        images, so ``source_skipped_photo_ids`` can be empty), filter by
        folder rather than photo id, and let a recovered folder rejoin.
        """
        worklist_folder_ids = {
            fid for fid in (
                _row_folder_id(p) for p in self.photos
            ) if fid is not None
        }
        still_offline_folder_ids = self.still_offline_folder_ids_of(
            self.thread_db, worklist_folder_ids,
        )
        if not still_offline_folder_ids:
            return
        dropped_ids = {
            p["id"] for p in self.photos
            if _row_folder_id(p) in still_offline_folder_ids
        }
        self.photos = [
            p for p in self.photos
            if _row_folder_id(p) not in still_offline_folder_ids
        ]
        # The stage-level call at the bottom re-resolves
        # photos from ``collection_id`` and filters via
        # ``exclude_photo_ids`` — the local filter above
        # only drives the weight-download planner and
        # ``total``. Merge the offline IDs into the stage's
        # exclusion set so the actual keypoint runners
        # don't reopen the dead source.
        self.eye_exclude_ids.update(dropped_ids)
        self.eye_outcomes.update(dict.fromkeys(dropped_ids, "source_offline"))
        # Publish for anyone downstream that may probe
        # ``source_offline_state`` later.
        prior_skipped = (
            self.source_offline_state.get("skipped_photo_ids")
            or set()
        )
        self.source_offline_state["skipped_photo_ids"] = (
            set(prior_skipped) | dropped_ids
        )
        if dropped_ids:
            log.warning(
                "Eye-keypoints: dropped %d photo(s) from "
                "%d offline folder(s); source not "
                "reachable.",
                len(dropped_ids),
                len(still_offline_folder_ids),
            )

    def start_counting(self) -> None:
        self.total = len(self.photos)
        self.start_time = time.time()
        self.processed = 0
        self.failed = 0

    def _progress(self, phase: str, current: int, total_steps: int) -> None:
        run = self.run
        self.processed = current
        run.stages["eye_keypoints"]["count"] = current
        run.stages["eye_keypoints"]["total"] = total_steps
        run.runner.update_step(
            run.job["id"], "eye_keypoints",
            progress={"current": current, "total": total_steps},
        )
        run.emit_progress(
            run.runner, run.job["id"], run.stages, "eye_keypoints", phase,
            rate=round(
                current / max(time.time() - self.start_time, 0.01) * 60, 1
            ),
        )

    # -- weights -----------------------------------------------------

    def exit_without_weights(self) -> bool:
        """Auto-download SuperAnimal weights on first pipeline run.

        Mirrors the SAM2/DINOv2 auto-download pattern in extract_masks
        (commit 90cd0f9): without this, every photo silently skips on
        a fresh install. Only fetch variants the per-photo router
        would actually pick — a collection of out-of-scope classes
        (fish/reptiles/invertebrates) shouldn't pay the bandwidth
        cost for weights that will never be used.

        True when a cancelled or failed download finished the stage.
        """
        if self.total <= 0:
            return False
        import keypoints as kp
        from pipeline import _resolve_keypoint_model

        needed_models = self._needed_models(_resolve_keypoint_model)

        # Preserve a stable order (quadruped, bird) for tests and
        # log readability when both variants are needed. Re-check
        # abort between models so a cancel that arrives after the
        # first weights download can short-circuit the second
        # multi-hundred-MB fetch instead of forcing the user to
        # wait through it.
        #
        # Eye Keypoints is an optional stage: a transient HF /
        # network failure must degrade to a skipped stage, not a
        # hard pipeline failure. Without this guard the RuntimeError
        # raised by ensure_keypoint_weights bubbles to the outer
        # except, marks the stage 'failed', and tanks the whole
        # run for a first-run/offline user who never opted into
        # eye keypoints in the first place.
        try:
            for kp_model in (
                "superanimal-quadruped", "superanimal-bird",
            ):
                if self.run.control.should_abort(self.run.abort):
                    break
                if kp_model in needed_models:
                    kp.ensure_keypoint_weights(
                        kp_model, progress_callback=self._dl_progress,
                    )
        except ResourceWaitCancelled:
            self._finish_download_cancelled()
            return True
        except Exception as dl_err:
            # broad: weight downloads fail in many network/HF ways.
            # Degrade an optional-stage weight-download failure to a
            # skipped stage; _skip_failed_download logs and records it.
            self._skip_failed_download(dl_err)
            return True
        return False

    def _needed_models(self, resolve_keypoint_model: Callable[[Database, dict[str, Any]], str | None]) -> list[str]:
        # Mirror Gate 1 in _process_photo_for_eye: rows whose
        # classifier confidence is below eye_classifier_conf_gate
        # get skipped at run time, so they shouldn't influence
        # which variants get downloaded — otherwise an all-low-
        # confidence collection still pays the bandwidth cost
        # for weights no photo can reach.
        conf_gate = config_value(self.pipeline_cfg, "eye_classifier_conf_gate", section="pipeline")
        needed_models = []
        for row in self.photos:
            if (row.get("species_conf") or 0.0) < conf_gate:
                continue
            model_name = resolve_keypoint_model(self.thread_db, row)
            if model_name and model_name not in needed_models:
                needed_models.append(model_name)
        return needed_models

    def _dl_progress(self, phase: str, current: int, total_steps: int) -> None:
        """A separate download-progress callback, so a cancel during/just
        after weight download doesn't leak the download counter into
        ``processed`` (which would surface as e.g. "Cancelled (1 of N
        processed)" before any photo has actually been touched).
        """
        self.run.emit_progress(
            self.run.runner, self.run.job["id"], self.run.stages, "eye_keypoints", phase,
        )

    def _finish_download_cancelled(self) -> None:
        """A cancel or pause that fires while another thread holds the
        per-model download lock surfaces as ResourceWaitCancelled from
        ``acquire_session_cache_lock`` — that is a cooperative cancel, not
        a download failure. Finalize the stage as cancelled the same way
        the extract_masks path handles its own ResourceWaitCancelled (line
        ~7293) so the job tree does not report "failed to download
        keypoint weights" for what was actually a user cancel.
        """
        run = self.run
        run.abort.set()
        run.stages["eye_keypoints"]["status"] = "completed"
        run.runner.update_step(
            run.job["id"], "eye_keypoints",
            status="completed",
            summary="Cancelled",
        )
        run.result["stages"]["eye_keypoints"] = {
            "processed": 0, "total": self.total,
            "cancelled": True,
        }
        run.update_stages(run.runner, run.job["id"], run.stages)

    def _skip_failed_download(self, dl_err: Exception) -> None:
        run = self.run
        log.warning(
            "Eye keypoints stage skipped — weight download "
            "failed: %s", dl_err, exc_info=dl_err,
        )
        # An optional stage that skipped: shown to the user, not a failure.
        run.note(f"[eye_keypoints] {dl_err}")
        run.stages["eye_keypoints"]["status"] = "skipped"
        run.runner.update_step(
            run.job["id"], "eye_keypoints",
            status="completed",
            summary=(
                f"Skipped — failed to download keypoint "
                f"weights: {dl_err}"
            ),
        )
        run.result["stages"]["eye_keypoints"] = {
            "processed": 0, "total": self.total,
            "skipped": "weight_download_failed",
        }
        run.update_stages(run.runner, run.job["id"], run.stages)

    # -- detection and rollup ----------------------------------------

    def detect(self) -> None:
        run = self.run
        # Photos whose detection raised; ``processed`` counts them as visited.
        self.failed = self.detect_eye_keypoints_stage(
            self.thread_db, config=self.pipeline_cfg, progress_callback=self._progress,
            collection_id=run.collection_id,
            exclude_photo_ids=self.eye_exclude_ids, outcomes=self.eye_outcomes,
            abort_check=lambda: run.control.should_abort(run.abort),
        ) or 0

    def report_measurements(self) -> None:
        result = self.run.result["stages"]["eye_keypoints"]
        result["reused"] = max(0, self.eligible - self.pending)
        result["rebuilt"] = sum(value in ("measured", "no_trusted_eye") for value in self.eye_outcomes.values())
        result["outcomes"] = self.eye_outcomes
        result.setdefault("failed", self.failed)

    def finalize(self) -> None:
        run = self.run
        run.stages["eye_keypoints"]["status"] = "completed"
        if run.control.should_abort(run.abort):
            # Match the classify- and extract_masks-cancel summaries so
            # the job tree distinguishes a user cancel from a clean
            # finish that happened to process the same count.
            self._report_cancelled()
            return
        if self.failed:
            self._report_failed_photos()
            return
        summary = (
            f"{self.processed} of {self.total} photos processed"
            if self.total else "No eligible photos"
        )
        run.runner.update_step(
            run.job["id"], "eye_keypoints",
            status="completed", summary=summary,
        )
        run.result["stages"]["eye_keypoints"] = {
            "processed": self.processed, "total": self.total,
        }

    def _report_failed_photos(self) -> None:
        """Fail the stage when detection raised on some photos.

        Those photos keep no eye measurement, so "N of N processed" alone
        would claim eye focus was measured where it was not.
        """
        run = self.run
        done = self.processed - self.failed
        message = (
            f"[eye_keypoints] {self.failed} of {self.total} photos failed eye "
            f"detection and have no eye-focus measurement. Run Process again "
            f"to retry them; the log has each photo's error."
        )
        run.errors.append(message)
        run.stages["eye_keypoints"]["status"] = "failed"
        run.runner.update_step(
            run.job["id"], "eye_keypoints", status="failed",
            summary=f"{done} of {self.total} photos processed, {self.failed} failed",
            error=message, error_count=self.failed,
        )
        run.result["stages"]["eye_keypoints"] = {
            "processed": done, "total": self.total, "failed": self.failed,
        }

    def finish_cancelled(self) -> None:
        self.run.stages["eye_keypoints"]["status"] = "completed"
        self._report_cancelled()

    def _report_cancelled(self) -> None:
        run = self.run
        summary = (
            f"Cancelled ({self.processed} of {self.total} processed)"
            if self.total else "Cancelled"
        )
        run.runner.update_step(
            run.job["id"], "eye_keypoints",
            status="completed", summary=summary,
        )
        run.result["stages"]["eye_keypoints"] = {
            "processed": self.processed, "total": self.total,
            "cancelled": True,
        }
