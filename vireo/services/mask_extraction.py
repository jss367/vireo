"""Standalone SAM2/DINOv2 mask extraction, independent of HTTP request handling.

The caller supplies a runner and a worker-thread database factory already bound
to the launching workspace. Settings are captured before the job is queued;
models load lazily when it runs. Photo locks and staged-file rollback retain the
same publication boundary as Process mask extraction.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from functools import partial
from types import SimpleNamespace
from typing import TYPE_CHECKING

from detection_id import detection_prompt_runtime, require_original_box
from primary_comparison import measurement_inputs
from repositories.masks_features import MaskQuality, PipelineFeatures
from services import detection_store, subject_masks
from source_volumes import SourceOffline, SourceVolumes

if TYPE_CHECKING:
    from sqlite3 import Row
    from threading import Lock

    import numpy as np
    from db import Database
    from jobs import JobRunner
    from pipeline_job import _StagedMaskFile
    from services.service_types import JobDict, JsonDict

log = logging.getLogger(__name__)
# How many photos with an empty SAM mask the job result names; the count
# covers all of them.
EMPTY_MASK_SAMPLE_LIMIT = 20


@dataclass(frozen=True)
class MaskExtractionOptions:
    """Effective library settings captured when the extraction is requested."""

    collection_id: int | None
    sam2_variant: str
    dinov2_variant: str
    proxy_longest_edge: int
    min_detector_conf: float


def extract_masks(
    job: JobDict, db_path: str, *, runner: JobRunner,
    open_db: Callable[[], Database], options: MaskExtractionOptions,
) -> JsonDict:
    """Run mask extraction using the caller's catalog-bound worker database.

    ``open_db`` runs on the worker thread. This service closes the returned
    connection on success, cancellation or failure. No Flask context is needed.
    """
    with closing(open_db()) as db:
        return _MaskExtractionRun(job, db_path, runner=runner, db=db, options=options).run()


def _import_mask_extraction_deps() -> SimpleNamespace:
    """Import the SAM2 / DINOv2 / quality stack when the job starts."""
    import numpy as np
    from dino_embed import embed, embed_batch, embedding_to_blob
    from masking import (
        PromptFrameError,
        crop_completeness,
        crop_subject,
        generate_mask,
        render_proxy,
        require_aligned_detector_prompt,
        require_original_reviewer_frame,
        save_mask,
    )
    from pipeline_job import (
        _rollback_failed_mask_photo,
        _StagedMaskFile,
    )
    from pipeline_locks import acquire_photo_mask
    from quality import (
        MASK_CACHE_INVALID,
        compute_all_quality_features,
        frame_size,
        measure_cached_subject_detail,
        measure_subject_detail,
    )
    from resource_ledger import ResourceWaitCancelled
    from subjects import sync_primary

    return SimpleNamespace(
        PromptFrameError=PromptFrameError,
        np=np,
        embed=embed,
        embed_batch=embed_batch,
        embedding_to_blob=embedding_to_blob,
        crop_completeness=crop_completeness,
        crop_subject=crop_subject,
        generate_mask=generate_mask,
        render_proxy=render_proxy,
        require_aligned_detector_prompt=require_aligned_detector_prompt,
        require_original_reviewer_frame=require_original_reviewer_frame,
        save_mask=save_mask,
        rollback_failed_mask_photo=_rollback_failed_mask_photo,
        StagedMaskFile=_StagedMaskFile,
        acquire_photo_mask=acquire_photo_mask,
        compute_all_quality_features=compute_all_quality_features,
        frame_size=frame_size,
        measure_subject_detail=measure_subject_detail,
        measure_cached_subject_detail=measure_cached_subject_detail,
        mask_cache_invalid=MASK_CACHE_INVALID,
        ResourceWaitCancelled=ResourceWaitCancelled,
        sync_primary=sync_primary,
    )


def _mask_candidate(photo: Row, det: Row) -> JsonDict:
    """The per-photo record the extract-masks loop works from."""
    # The collection path's rows carry no dimensions; the detail measurement
    # then reports the subject's size in decoded rather than native pixels.
    try:
        width, height = photo["width"], photo["height"]
    except IndexError:
        width = height = None
    return {
        "id": photo["id"],
        "folder_id": photo["folder_id"],
        "filename": photo["filename"],
        "width": width,
        "height": height,
        "detector_model": det["detector_model"],
        "detection_box": json.dumps({
            "x": det["box_x"], "y": det["box_y"],
            "w": det["box_w"], "h": det["box_h"],
        }),
        "detection_conf": det["detector_confidence"],
        # Full-precision REAL prompt — see pipeline_job
        # for the rationale; int() would truncate the
        # normalized [0,1] bbox to (0,0,0,0) and break
        # cache invalidation on bbox change.
        "prompt": (
            det["box_x"], det["box_y"],
            det["box_w"], det["box_h"],
        ),
    }


@dataclass
class _MaskPhoto:
    """One photo's pass through the extract-masks loop."""

    index: int
    photo: JsonDict
    photo_id: int
    image_path: str
    existing: JsonDict | None = None
    comparison_inputs: str | None = None
    mask_file_stage: _StagedMaskFile | None = None


class _MaskExtractionRun:
    """The ``/api/jobs/extract-masks`` work function and its run-wide state."""

    def __init__(
        self, job: JobDict, db_path: str, *, runner: JobRunner,
        db: Database, options: MaskExtractionOptions,
    ) -> None:
        self.runner = runner
        self.volumes = SourceVolumes(runner, job)
        self.thread_db = db
        self.job = job
        self.verification = {"reads": 0, "bytes": 0}
        self.db_path = db_path
        self.collection_id = options.collection_id
        self.sam2_variant = options.sam2_variant
        self.dinov2_variant = options.dinov2_variant
        self.proxy_longest_edge = options.proxy_longest_edge
        self.min_detector_conf = options.min_detector_conf

    def run(self) -> JsonDict:
        self.deps = _import_mask_extraction_deps()
        runner = self.runner
        job = self.job

        self.masks_dir = os.path.join(os.path.dirname(self.db_path), "masks")
        os.makedirs(self.masks_dir, exist_ok=True)

        # Get photos that have a real (non full-image) detection. The
        # legacy `mask_path IS NULL` gate would silently skip every
        # photo whose stored mask was made by a *different* SAM
        # variant — leaving photo_masks empty for the configured
        # variant. The per-photo cache check inside the loop below
        # against photo_masks(photo_id, sam2_variant) handles
        # "already cached for this variant" correctly.
        if self.collection_id:
            photos = self._collection_candidates()
        else:
            photos = self._workspace_candidates()

        folders = self.thread_db.folders.paths_by_id({p["folder_id"] for p in photos})
        self.total = len(photos)
        self._reset_counts()
        job["_start_time"] = time.time()

        for i, photo in enumerate(photos):
            if runner.is_cancelled(job["id"]):
                break
            photo_id = photo["id"]
            folder_path = folders.get(photo["folder_id"], "")
            image_path = os.path.join(folder_path, photo["filename"])

            processed = self.volumes.retry(self._extract_one, i, photo, image_path)
            if processed is None:
                break
            if not processed:
                continue
            self._push_progress(
                i,
                photo["filename"]
                # ``photo`` may be a ``sqlite3.Row``, whose ``in``
                # tests values, not column names: keep ``.keys()``.
                if hasattr(photo, "__getitem__") and "filename" in photo.keys()  # noqa: SIM118
                else str(photo_id),
            )

        return self._result()

    def _extract_one(self, i: int, photo: JsonDict, image_path: str) -> bool | None:
        """Only park after releasing the photo lock and any verification snapshot."""
        deps = self.deps
        photo_id = photo["id"]
        self.volumes.check(os.path.dirname(image_path))
        photo_mask_lock = self._acquire_photo_mask_lock(photo_id)
        if photo_mask_lock is None:
            return None
        item = _MaskPhoto(i, photo, photo_id, image_path)
        try:
            return self._extract_verified_photo(item)
        except SourceOffline:
            raise
        except deps.ResourceWaitCancelled:
            # Job cancelled while waiting for the CPU inference
            # lease. Bail out of the loop immediately instead of
            # marking every remaining photo as a mask failure
            # (which would then reopen the source, preprocess it,
            # and hit the same cancellation on the next iteration).
            log.info(
                "extract-masks cancelled while waiting for inference resources",
            )
            return None
        except Exception as error:  # broad: per-photo boundary; the failure is counted and listed in the job errors
            self.failed += 1
            log.warning(
                "Mask extraction failed for photo %s", photo_id, exc_info=True
            )
            self.job["errors"].append(
                f"Photo {photo_id}: {error if isinstance(error, deps.PromptFrameError) else 'mask extraction failed'}"
            )
            try:
                deps.rollback_failed_mask_photo(self.thread_db, photo_id)
            finally:
                if item.mask_file_stage is not None:
                    item.mask_file_stage.restore()
        finally:
            photo_mask_lock.release()
        return True

    def _reset_counts(self) -> None:
        """Zero the per-photo outcome counters the job result reports."""
        self.masked = 0
        self.skipped = 0
        # Photos for which SAM returned a mask without pixels. Only the
        # outcome is saved. Counted apart from ``skipped`` so
        # the result says how many photos ended this way.
        self.empty_masks = 0
        # The first of those photos, so the job result can name them.
        self.empty_mask_photo_ids: list[int] = []
        self.failed = 0
        # A source file that never opened is not the same as "SAM found
        # no subject here", even though both leave the photo unmasked.
        # Only the second is an answer about the photo; the first means
        # we never looked. Folding them together would let a dropped share
        # finish this job green while every unmasked photo went on to be
        # hard-rejected in Process Review as `no_subject_mask`. Mirrors
        # extract_masks_stage in pipeline_job.
        self.unreadable = 0
        # Masks measured for subject detail this run, and those whose
        # source could not be read for it (still masked, measurement
        # pending). Both the cached and the fresh-mask path credit
        # ``detail_unreadable`` so the job result does not claim
        # completion with planned work pending.
        self.detail_measured = 0
        # Masks an upgrade set aside that this run proved and reused without SAM.
        self.set_aside_reused = 0
        self.detail_unreadable = 0
        # Cached mask PNGs that failed to decode this run: see
        # ``_measure_cached_detail`` for how the drop is done and why
        # dropping the row is what breaks the loop.
        self.mask_cache_invalidated = 0

    def _extract_verified_photo(self, item: _MaskPhoto) -> bool:
        from analysis_moves import reading
        with reading(self.thread_db, item.photo_id, item.image_path, verify=True,
                     checkpoint=self._verify_checkpoint, stats=self.verification):
            return self._extract_locked_photo(item)

    def _verify_checkpoint(self) -> None:
        if self.runner.is_cancelled(self.job["id"]):
            raise self.deps.ResourceWaitCancelled("Cancelled while checking the original")

    def _collection_candidates(self) -> list[JsonDict]:
        thread_db = self.thread_db
        coll_photos = thread_db.collections.get_photos(
            self.collection_id, per_page=999999
        )
        photos = []
        for p in coll_photos:
            dets = [
                d for d in detection_store.get_detections(
                    thread_db, p["id"], min_conf=self.min_detector_conf,
                )
                if d["detector_model"] != "full-image"
            ]
            if dets:
                photos.append(_mask_candidate(p, dets[0]))
        return photos

    def _workspace_candidates(self) -> list[JsonDict]:
        """All library photos with at least one real (non full-image) detection.

        One query keeps this one round-trip to SQLite per workspace; the
        per-photo cache check inside the loop handles "skip when already
        masked for this variant".
        """
        rows = self.thread_db.masks_features.workspace_mask_candidate_detections(
            self.min_detector_conf,
        )
        seen = set()
        photos = []
        for r in rows:
            if r["id"] in seen:
                continue
            seen.add(r["id"])
            photos.append(_mask_candidate(r, r))
        return photos

    def _acquire_photo_mask_lock(self, photo_id: int) -> Lock | None:
        """Take the photo's mask lock, or return None once the job is cancelled.

        Share the same photo-wide critical section as Process jobs.
        This standalone route writes the deterministic predecessor
        filename, so serializing its full cache-check/write sequence
        lets Process safely reclaim that predecessor after commit.
        """
        runner = self.runner
        job_id = self.job["id"]
        photo_mask_lock = self.deps.acquire_photo_mask(photo_id)
        while not runner.is_cancelled(job_id):
            if not photo_mask_lock.acquire(timeout=0.1):
                continue
            # A pause can arrive during acquisition. Release before
            # parking so another Process job can use this photo.
            if (runner.pause_requested(job_id)
                    or runner.cancellation_requested(job_id)):
                photo_mask_lock.release()
                continue
            return photo_mask_lock
        return None

    def _extract_locked_photo(self, item: _MaskPhoto) -> bool:
        """Mask one photo under its lock.

        Returns False when the photo is finished without the loop's
        trailing progress event (skipped, unreadable, or a cache hit,
        which pushes its own).
        """
        deps = self.deps
        photo = item.photo
        if not self._refresh_primary(item):
            self.skipped += 1
            return False
        require_original_box(photo.get("detector_runtime"))
        if subject_masks.reuse_segmentation_miss(
            self.thread_db, item.photo_id, photo["detection_id"], self.sam2_variant, item.image_path,
        ):
            self.skipped += 1
            return False
        if self._reuse_cached_mask(item):
            return False

        # Load working-resolution proxy
        proxy = deps.render_proxy(
            item.image_path, longest_edge=self.proxy_longest_edge,
        )
        if proxy is None:
            self.volumes.check(os.path.dirname(item.image_path), refresh=True)
            self.unreadable += 1
            return False

        # Parse detection box
        det_box = photo["detection_box"]
        if isinstance(det_box, str):
            det_box = json.loads(det_box)

        # Generate mask via SAM2
        deps.require_aligned_detector_prompt(proxy, photo.get("detector_runtime"), detector_model=photo.get("detector_model"))
        mask = deps.generate_mask(proxy, det_box, variant=self.sam2_variant)
        item.comparison_inputs = measurement_inputs(proxy, photo["detection_id"], photo["detector_runtime"], getattr(proxy, "info", {}).get("vireo_sam_generation"))
        self._verify_checkpoint()
        if mask is None or not deps.np.any(mask):
            subject_masks.record_segmentation_miss(
                self.thread_db, item.photo_id, self.sam2_variant, photo, photo["detector_runtime"], proxy,
            )
            if mask is None:
                self.skipped += 1
                return False
            # SAM answered that the detected region holds no subject. No
            # measurement or embedding is taken. Existing masks stay intact.
            self.empty_masks += 1
            if len(self.empty_mask_photo_ids) < EMPTY_MASK_SAMPLE_LIMIT:
                self.empty_mask_photo_ids.append(item.photo_id)
            return False

        # Compute crop completeness + all quality features, plus the
        # fixed-scale subject detail (comparable across encounters)
        completeness = deps.crop_completeness(mask)
        features = deps.compute_all_quality_features(proxy, mask)
        frame_id = getattr(proxy, "info", {}).get("vireo_subject_frame_id")
        proof = {"expected_frame_id": frame_id} if frame_id is not None else {}
        detail = deps.measure_subject_detail(
            mask, source_path=item.image_path, frame_size=deps.frame_size(photo),
            **proof,
        )
        if detail:
            features.update(detail)
        else:
            # Source went unreadable between the proxy decode and the
            # measurement's own read of it: the mask is stored but its detail
            # measurement stays pending, counted so the final job status
            # does not claim completion with planned work left behind.
            self.detail_unreadable += 1

        subj_emb_blob, global_emb_blob = self._embed(proxy, mask)
        self._store_mask(
            item, mask, completeness, features, subj_emb_blob, global_emb_blob, frame_id,
        )
        self.masked += 1
        return True

    def _refresh_primary(self, item: _MaskPhoto) -> bool:
        """Re-read the primary detection; False when the photo has none now."""
        thread_db = self.thread_db
        photo_id = item.photo_id
        photo = item.photo
        # Sync the primary before deciding whether a cached
        # mask still applies. A workspace confidence-floor
        # change (or another workspace sharing this photo
        # writing photo_subject_state with a different floor)
        # can promote a new primary since this job was queued;
        # sync_primary clears mask_path, active_mask_variant,
        # dino_subject_embedding, and eye_*/eye_kp_fingerprint
        # when the primary detection actually changed, so the
        # subsequent eye stage recomputes for the newly
        # published subject instead of retaining the previous
        # subject's eye focus.
        self.deps.sync_primary(
            thread_db, photo_id, min_conf=self.min_detector_conf,
        )
        thread_db.commit_with_retry()
        # A user can change primary after this job was queued.
        current = [d for d in detection_store.get_detections(thread_db, photo_id, min_conf=self.min_detector_conf)
                   if d["detector_model"] != "full-image"]
        if not current:
            return False
        selected = current[0]
        photo["detection_id"] = selected["id"]
        photo["detector_runtime"] = detection_prompt_runtime(dict(selected))
        photo["detector_model"] = selected["detector_model"]
        photo["prompt"] = tuple(selected["box_" + k] for k in "xywh")
        photo["detection_box"] = {k: selected["box_" + k] for k in "xywh"}
        return True

    def _reuse_cached_mask(self, item: _MaskPhoto) -> bool:
        """Count a still-valid cached mask as masked; True on a cache hit.

        Cache hit: photo_masks already has a row for
        (photo, configured variant) AND its stored prompt
        + detector still match the current primary
        detection AND the file is on disk AND the photos row
        is already fully consistent for this (sam, dino)
        pair. A subject A→B→A round-trip clears
        dino_subject_embedding via sync_primary while the
        matching photo_masks row for A remains cached; a
        bare cache-hit shortcut would then re-activate the
        mask and skip DINO, leaving dino_subject_embedding
        null even though the job reported the photo
        processed. Mirror the Process pipeline's
        active_mask_variant/dino_embedding_variant guard.
        """
        thread_db = self.thread_db
        photo = item.photo
        existing = item.existing = thread_db.masks_features.get_mask(
            item.photo_id, self.sam2_variant,
        )
        # A stored mask without pixels is not a result to reuse: SAM runs
        # again, and an upgrade's set-aside copy of one is never reactivated.
        if existing is None or existing.get("subject_size") == 0:
            return False
        from masking import cached_mask_frame_matches

        frame = self.deps.require_original_reviewer_frame(
            item.image_path, photo.get("detector_runtime"),
            detector_model=photo.get("detector_model"), verify_mask_frame=True,
        )
        cached_prompt = (
            existing["prompt_x"], existing["prompt_y"],
            existing["prompt_w"], existing["prompt_h"],
        )
        if not (existing["detector_model"]
                == photo["detector_model"]
                and cached_prompt == photo["prompt"]
                and existing["path"]
                and os.path.isfile(existing["path"])
                and cached_mask_frame_matches(existing["path"], frame)):
            return False
        was_set_aside = existing.get("set_aside_by") is not None
        if was_set_aside:
            # An upgrade set this mask aside; the checks above are the proof
            # it needs. Only reactivate when the full cache-hit state check
            # below would pass — reactivation commits the mask back into
            # active use, so a regeneration failure must never leave a
            # migration-distrusted mask active with a stale embedding or
            # recipe-rendered quality input. One that was not the photo's
            # active mask, whose stored embedding no longer matches the
            # configured DINO variant, or whose photo has a recipe-rendered
            # quality input stays set aside, and SAM replaces it below.
            if existing.get("set_aside_embedding_variant") != self.dinov2_variant:
                return False
            pre_state = thread_db.masks_features.photo_mask_state(item.photo_id)
            if pre_state is None or pre_state["quality_input_recipe"] is not None:
                return False
            if not thread_db.masks_features.reactivate_set_aside(
                item.photo_id, self.sam2_variant, self.min_detector_conf,
            ):
                return False
            thread_db.commit_with_retry()
        state = thread_db.masks_features.photo_mask_state(item.photo_id)
        if (state is not None
                and state["active_mask_variant"]
                == self.sam2_variant
                and state["dino_embedding_variant"]
                == self.dinov2_variant
                and state["quality_input_recipe"] is None):
            invalidated = False
            if existing["subject_detail"] is None:
                invalidated = self._measure_cached_detail(item)
            # When the cached PNG was unreadable, the row and its
            # projection have been dropped, so the photo no longer has
            # a mask. Counting it as masked here would overstate what
            # the run produced; ``mask_cache_invalidated`` already
            # surfaces the drop and flips ``ok`` to False.
            if not invalidated:
                # Another variant's no-subject answer no longer describes
                # the active mask; left in place it keeps the photo unranked.
                thread_db.masks_features.clear_segmentation_miss(item.photo_id)
                thread_db.commit_with_retry()
                self.masked += 1
                if was_set_aside:
                    self.set_aside_reused += 1
            self._push_progress(item.index, photo["filename"])
            return True
        # Denormalised subject state is stale: fall
        # through to the full recompute below, which
        # writes set_active_mask_variant +
        # masks_features.update_embeddings atomically.
        return False

    def _measure_cached_detail(self, item: _MaskPhoto) -> bool:
        """Measure subject detail for a cached mask that predates it, without SAM.

        The mask stays valid when its source cannot be read; only the
        measurement stays pending, counted apart so the result says so.
        A mask PNG that fails to decode is a different failure: the cache
        is lost, so the file AND its row are dropped so the next Extract
        regenerates the mask instead of looping on the same decode error.
        Dropping the row (not just the file) is what breaks the loop when
        the unlink itself is refused, since the cache check only consults
        the row and ``os.path.isfile``.

        Returns True when the cache row was actually dropped. The caller
        uses this to skip masked accounting for a photo that now has no
        mask on disk.
        """
        existing = item.existing
        if existing is None:
            return False
        from detection_id import prompt_frame_id

        frame_id = prompt_frame_id(item.photo.get("detector_runtime"))
        proof = {"expected_frame_id": frame_id} if frame_id is not None else {}
        measured = self.deps.measure_cached_subject_detail(
            existing["path"], item.image_path, self.deps.frame_size(item.photo),
            **proof,
        )
        if measured is self.deps.mask_cache_invalid:
            dropped = self.thread_db.masks_features.drop_cache_entry(
                item.photo_id, self.sam2_variant, existing["path"],
            )
            self.thread_db.commit_with_retry()
            if dropped:
                self.mask_cache_invalidated += 1
            return dropped
        if measured is None:
            self.detail_unreadable += 1
            return False
        if not isinstance(measured, dict):
            return False
        self.thread_db.masks_features.set_subject_detail(
            item.photo_id, self.sam2_variant, measured["subject_detail"], measured["subject_detail_px"],
            expected_path=existing["path"],
        )
        subject_masks.require_current_prompt(
            self.thread_db, item.photo["detection_id"], item.photo["detector_runtime"], item.photo["prompt"],
        )
        self.thread_db.commit_with_retry()
        self.detail_measured += 1
        return False

    def _embed(self, proxy: np.ndarray, mask: np.ndarray) -> tuple[bytes | None, bytes]:
        """Return the (subject, global) DINOv2 embedding blobs.

        Compute DINOv2 embeddings — one batched call when both
        subject and global are needed, since DINOv2 is CPU-only
        for external-data ONNX exports and per-call overhead is
        the bottleneck.
        """
        deps = self.deps
        subject_crop = deps.crop_subject(proxy, mask, margin=0.15)
        if subject_crop is not None:
            embs = deps.embed_batch(
                [subject_crop, proxy], variant=self.dinov2_variant,
            )
            subj_emb_blob = deps.embedding_to_blob(embs[0])
            global_emb_blob = deps.embedding_to_blob(embs[1])
        else:
            subj_emb_blob = None
            global_emb_blob = deps.embedding_to_blob(
                deps.embed(proxy, variant=self.dinov2_variant),
            )
        return subj_emb_blob, global_emb_blob

    def _store_mask(
        self, item: _MaskPhoto, mask: np.ndarray, completeness: float, features: JsonDict, subj_emb_blob: bytes | None,
        global_emb_blob: bytes, frame_id: str | None,
    ) -> None:
        """Stage the mask file, write its rows in one commit, then publish it."""
        deps = self.deps
        thread_db = self.thread_db
        photo_id = item.photo_id
        photo = item.photo
        existing = item.existing
        item.mask_file_stage = stage = deps.StagedMaskFile.create(
            mask,
            self.masks_dir,
            photo_id,
            self.sam2_variant,
            partial(deps.save_mask, frame_id=frame_id) if frame_id else deps.save_mask,
            previous_path=(
                existing["path"] if existing else None
            ),
        )
        mask_path = stage.final_path

        # Per-mask features: pop them out of `features` so
        # they land on the photo_masks row and not on the
        # photos row directly. set_active_mask_variant
        # denormalizes them back into photos for downstream
        # readers.
        mask_subject_tenengrad = features.pop(
            "subject_tenengrad", None,
        )
        mask_bg_tenengrad = features.pop("bg_tenengrad", None)
        # Mask-derived subject_size: fraction of frame
        # covered by the boolean mask.
        total_pixels = float(mask.size)
        if total_pixels > 0:
            mask_subject_size = float(
                deps.np.count_nonzero(mask) / total_pixels
            )
        else:
            mask_subject_size = None

        from analysis_moves import validate
        validate(thread_db, photo_id)
        thread_db.masks_features.upsert_mask(
            photo_id=photo_id,
            variant=self.sam2_variant,
            path=mask_path,
            detector_model=photo["detector_model"],
            prompt=photo["prompt"],
            quality=MaskQuality(
                comparison_inputs=item.comparison_inputs,
                subject_size=mask_subject_size,
                subject_tenengrad=mask_subject_tenengrad,
                bg_tenengrad=mask_bg_tenengrad,
                crop_complete=completeness,
                quality_input_recipe=None,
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
            thread_db, photo["detection_id"], photo["detector_runtime"], photo["prompt"],
        )
        subject_masks.set_active_mask_variant(
            thread_db, photo_id, self.sam2_variant,
        )
        # Remaining (non-mask) per-photo features still land
        # on the photos row. mask_path / crop_complete /
        # subject_tenengrad / bg_tenengrad / subject_size
        # flow via set_active_mask_variant above and are
        # intentionally NOT passed here.
        if features:
            thread_db.masks_features.update_pipeline_features(
                photo_id, PipelineFeatures(**features),
            )
        thread_db.masks_features.update_embeddings(
            photo_id,
            dino_subject_embedding=subj_emb_blob,
            dino_global_embedding=global_emb_blob,
            variant=self.dinov2_variant,
        )
        validate(thread_db, photo_id, mapping_only=True)
        stage.install()
        thread_db.commit_with_retry()
        stage.finish()
        item.mask_file_stage = None

    def _push_progress(self, i: int, current_file: str) -> None:
        job = self.job
        self.runner.push_event(
            job["id"],
            "progress",
            {
                "current": i + 1,
                "total": self.total,
                "current_file": current_file,
                "rate": round(
                    (i + 1)
                    / max(time.time() - job["_start_time"], 0.01),
                    1,
                ),
                "phase": "Extracting features (SAM2 + DINOv2)",
            },
        )

    def _result(self) -> JsonDict:
        # Opt into JobRunner's ok/errors convention when photos went
        # unmasked. Styling the card honestly isn't enough: the Jobs
        # page, job history, API clients and the completion event all
        # read the job status, and "completed" there tells the user their
        # library was processed when some of it was never opened.
        unreadable, failed, total = self.unreadable, self.failed, self.total
        job_errors = []
        if unreadable:
            job_errors.append(
                f"{unreadable} of {total} photos could not be read, so "
                f"they have no mask and Review rejects them as "
                f"`no_subject_mask`. Reconnect the source and run Extract "
                f"again."
            )
        if failed:
            job_errors.append(
                f"{failed} of {total} photos failed mask extraction"
            )
        if self.detail_unreadable:
            noun, verb = ("mask", "lacks") if self.detail_unreadable == 1 else ("masks", "lack")
            job_errors.append(
                f"{self.detail_unreadable} cached {noun} still {verb} a "
                f"subject detail measurement because the source could not be "
                f"read; run Extract again when it is reachable."
            )
        if self.mask_cache_invalidated:
            noun, verb = (("mask PNG", "was") if self.mask_cache_invalidated == 1
                          else ("mask PNGs", "were"))
            job_errors.append(
                f"{self.mask_cache_invalidated} cached {noun} {verb} "
                f"unreadable or could not be aligned to the source and will be rebuilt on the next Extract run."
            )
        return {"masked": self.masked, "skipped": self.skipped,
                "empty_masks": self.empty_masks,
                "empty_mask_photo_ids": self.empty_mask_photo_ids,
                **({"verification": self.verification} if self.verification["reads"] else {}),
                "failed": failed, "unreadable": unreadable, "total": total,
                "detail_measured": self.detail_measured,
                "set_aside_reused": self.set_aside_reused,
                "detail_unreadable": self.detail_unreadable,
                "mask_cache_invalidated": self.mask_cache_invalidated,
                "ok": not job_errors, "errors": job_errors}
