"""``_ClassifyJobRun``: the state and phases of one classify job."""

from __future__ import annotations

import contextlib
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import detection_summary
from classify_job import candidate_checker
from classify_job.cache_coverage import _all_photos_cache_satisfied
from classify_job.cached_only import _finalize_cached_only, _finalize_remaining_steps, _finalize_summary
from classify_job.classify_pass import (
    ClassifierModel,
    _classify_photos,
    _classify_summary_parts,
    _publish_classifier_runs_for_raw_results,
)
from classify_job.common import (
    ClassificationCancelled,
    Classifier,
    TimmClassifier,
    UnusableLabelsError,
    _load_job_taxonomy,
    log,
    taxonomy_step_summary,
    taxonomy_step_warning,
    with_taxonomy_notice,
)
from classify_job.detection import DetectionHandoff, _detect_subjects, _resync_primary_subjects
from classify_job.label_loading import _load_labels, _record_labels_fingerprint, _reuse_saved_label_embeddings
from classify_job.label_source import _sources_from_metas, describe_label_source
from classify_job.run_helpers import _CachePeek, _empty_classify_result, _rearm_label_desc_heal
from classify_job.store_predictions import _store_grouped_predictions
from config import config_value
from faint_regions import INAT21_ID
from models import get_active_model, get_models
from retained_regions import clears_floor
from services import detection_store

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from classify_job.candidate_checker import StandIn, StandInReport
    from classify_job.classify_types import AnyClassifier, ModelSpec, PhotoRecord
    from classify_job.common import ClassifyParams
    from db import Database
    from jobs import JobRunner
    from services.service_types import JobDict, JsonDict


@dataclass(frozen=True)
class _ClassifierTarget:
    """One classifier to take from the shared cache: the model and its label set."""

    spec: ModelSpec
    labels: list[str] | None
    use_tol: bool
    # Receives label-embedding progress while the classifier is built.
    embedding_progress: Callable[[int, int], None]


class _ClassifyJobRun:
    """Run-wide state for one ``run_classify_job`` call.

    Each phase method reads what earlier phases left on the instance:
    the filtered photo list, the resolved model, the label set and its
    fingerprints, the classifier, and the detection results.
    """

    def __init__(
        self, job: JobDict, runner: JobRunner, db: Database, params: ClassifyParams,
        vireo_dir: str | None, computation_cache_dir: str | None,
    ) -> None:
        self.job = job
        self.runner = runner
        self.db = db
        self.params = params
        self.vireo_dir = vireo_dir
        self.computation_cache_dir = computation_cache_dir
        self.classifier_cache_handle = None
        self.finish_cleared_only = False
        # The detect phase's photo-id sets for the classify phase. Held here,
        # never on ``job``: the runner publishes the job dict to /api/jobs.
        self.detect_handoff = DetectionHandoff()
        # Person/vehicle regions ``keep_recognized_candidates`` could not
        # read or score; reported with the classify pass's failures.
        self.unread_candidates = 0
        self.faint_notice: str | None = None
        # What the run did about the person/vehicle check when its own
        # classifier cannot run it (``_check_with_stand_in``); else None.
        self.stand_in_report: StandInReport | None = None
        # Filled once detection has run and found a blank frame.
        self.blank_frame_counts: dict[str, int] = {}

    def _progress(self, current: int, total: int, current_file: str, phase: str, **extra: object) -> None:
        self.runner.push_event(
            self.job["id"],
            "progress",
            {
                "current": current,
                "total": total,
                "current_file": current_file,
                "rate": 0,
                "phase": phase,
                **extra,
            },
        )

    def cancelled_before_start(self, step_ids: Iterable[str]) -> dict[str, int]:
        """Close the not-yet-run steps and report a run that stored nothing."""
        _finalize_remaining_steps(
            self.runner, self.job["id"], step_ids,
            status="cancelled", summary="Cancelled before start",
        )
        return _empty_classify_result(self.total)

    # -- Phase 1: photos -----------------------------------------------

    def load_photos(self) -> None:
        """Phase 1: Get photos from collection.

        Runs before model resolution so that a collection fully filtered
        out by the subject-skip gate short-circuits without ever attempting
        to load (or fail to load) a classifier model. Otherwise users with
        no model downloaded would see "No model available" for jobs that
        have zero work to do.
        """
        job, runner, thread_db = self.job, self.runner, self.db
        runner.update_step(job["id"], "load_photos", status="running")
        self._progress(
            0, 0, "Loading collection photos...", "Step 1/5: Loading photos",
        )
        photos = thread_db.collections.get_photos(
            self.params.collection_id, per_page=999999,
        )

        photo_ids = [p["id"] for p in photos]
        pre_count = len(photos)
        kept_raw = getattr(
            getattr(thread_db, "photos", None),
            "filter_out_wildlife_excluded",
            lambda ids: ids,
        )(photo_ids)
        if not isinstance(kept_raw, list | tuple | set):
            kept_raw = photo_ids
        kept_ids = set(kept_raw)
        photos = [p for p in photos if p["id"] in kept_ids]
        skipped_wildlife = pre_count - len(photos)
        if skipped_wildlife:
            log.info(
                "Skipping %d photo(s) marked not wildlife",
                skipped_wildlife,
            )
            self._progress(
                0, len(photos),
                f"Skipped {skipped_wildlife} photo(s) marked not wildlife",
                "Step 1/5: Loading photos",
                skipped_wildlife_excluded=skipped_wildlife,
            )

        # Skip photos already tagged with a 'subject' keyword (per workspace
        # config). reclassify=True bypasses so users can verify existing tags.
        if not self.params.reclassify:
            subject_types = thread_db.get_subject_types()
            if subject_types:
                pre_count = len(photos)
                kept_ids = set(thread_db.photo_keywords.filter_out_subject_tagged(
                    [p["id"] for p in photos], subject_types,
                ))
                photos = [p for p in photos if p["id"] in kept_ids]
                skipped_subject = pre_count - len(photos)
                if skipped_subject:
                    log.info(
                        "Skipping %d photo(s) with subject keywords (types=%s)",
                        skipped_subject, sorted(subject_types),
                    )
                    self._progress(
                        0, len(photos),
                        f"Skipped {skipped_subject} already-identified "
                        f"photo(s)",
                        "Step 1/5: Loading photos",
                        skipped_subject=skipped_subject,
                    )

        self.photos = photos
        self.total = len(photos)
        job["progress"]["total"] = self.total
        runner.update_step(
            job["id"], "load_photos", status="completed",
            summary=f"{self.total} photos",
        )

    def finish_without_photos(self) -> dict[str, int]:
        """Skip every later step when filtering left no photos."""
        log.info(
            "Classify job: no photos to process after filtering; "
            "skipping model resolution and detection",
        )
        self._progress(
            0, 0, "No photos to classify", "Step 1/5: Loading photos",
        )
        _finalize_remaining_steps(
            self.runner, self.job["id"],
            ["load_taxonomy", "load_model", "detect", "classify",
             "finalize"],
            status="completed", summary="Skipped (no photos to classify)",
        )
        return _empty_classify_result(0)

    def apply_local_computation_cache(self) -> None:
        """Apply the local computation cache before model resolution.

        Photos may have been cataloged after a bundle import. Apply any
        matching stored objects before model resolution so their raw
        results participate in the ordinary database cache gates.
        """
        self._reuse_cache(
            self._apply_stored_results, "Could not apply local computation cache",
        )

    def _reuse_cache(self, work: Callable[[], None], failure: str) -> None:
        """Run one computation-cache step, logging ``failure`` if it raises."""
        try:
            work()
        except Exception:  # broad: cache reuse is an optimization; on any failure classify computes the results itself
            log.warning(failure, exc_info=True)

    def _apply_stored_results(self) -> None:
        from computation_cache import ArtifactStore, materialize_local_store

        cache_store = (
            ArtifactStore(self.computation_cache_dir)
            if self.computation_cache_dir else None
        )
        reused = (
            materialize_local_store(self.db, store=cache_store)
            if not self.params.reclassify else {}
        )
        if reused.get("detector_runs_applied") or reused.get(
            "classifier_runs_applied"
        ):
            log.info(
                "Portable cache applied %d detector and %d classifier runs",
                reused.get("detector_runs_applied", 0),
                reused.get("classifier_runs_applied", 0),
            )

    # -- cached-only shortcut ------------------------------------------

    def peek_cache_constraints(self) -> _CachePeek:
        """Resolve what cached results must match to stand in for this run."""
        peek = _CachePeek()
        self._peek_requested_classifier(peek)

        # An unknown model_id must never fall through to the cache
        # shortcut. Without this, ``desired_classifier_model`` stays
        # ``None`` and ``_all_photos_cache_satisfied`` accepts runs from
        # any classifier, silently reporting success for a request that
        # would otherwise raise "not found or not downloaded" below.
        if peek.model_id_missing:
            raise RuntimeError(
                f"Model '{self.params.model_id}' not found or not downloaded."
            )
        self._peek_labels(peek)
        self._peek_model_identity(peek)

        import config as cfg

        cache_effective_cfg = self.db.get_effective_config(cfg.load())
        peek.detector_confidence = config_value(cache_effective_cfg, "detector_confidence")
        # Peek the local taxonomy identity so the expected classifier
        # runtimes computed inside ``_all_photos_cache_satisfied`` include
        # the taxonomy axis. Otherwise the check would compute expected
        # runtimes with "no-tax" while installed classifier_runs carry
        # the real taxonomy digest — the cached-only shortcut would then
        # never fire on installs that use taxonomy. ``load_local_taxonomy``
        # is cached, so the actual load in Phase 2 below is free.
        from computation_cache import (
            local_taxonomy_identity as _peek_tax_identity,
        )

        peek.taxonomy_identity = _peek_tax_identity()

        _rearm_label_desc_heal(peek.peek_model)
        return peek

    def _peek_requested_classifier(self, peek: _CachePeek) -> None:
        """Resolve the requested classifier, downloaded or not."""
        params = self.params
        try:
            if params.model_id:
                peek.peek_model = next(
                    (m for m in get_models() if m["id"] == params.model_id),
                    None,
                )
                if peek.peek_model:
                    # Preserve the explicitly requested model identity
                    # even when the weights aren't downloaded yet.
                    # Otherwise ``_all_photos_cache_satisfied`` would
                    # treat any classifier's cached runs as valid for
                    # this explicit request and silently return
                    # wrong-model results on a fresh install.
                    peek.desired_classifier_model = (
                        params.model_name or peek.peek_model.get("name")
                    )
                else:
                    peek.model_id_missing = True
            elif params.model_name:
                peek.desired_classifier_model = params.model_name
                peek.peek_model = next(
                    (
                        m for m in get_models()
                        if m.get("name") == params.model_name
                    ),
                    None,
                )
            else:
                peek.peek_model = get_active_model()
                if peek.peek_model:
                    peek.desired_classifier_model = (
                        params.model_name or peek.peek_model.get("name")
                    )
        except Exception:  # broad: the model lookup reads config and model dirs; the explicit request is preserved so the guard below decides
            # A raising get_models() here left both peek and constraints
            # unresolved. Clearing ``model_id_missing`` or
            # ``desired_classifier_model`` unconditionally would let
            # ``_all_photos_cache_satisfied`` silently accept cached
            # runs from a classifier the caller did not select. Preserve
            # the explicit request so either the guard below propagates
            # the lookup failure or the cache filter still rejects
            # wrong-model runs.
            log.warning(
                "Could not resolve the requested classifier before the cache check",
                exc_info=True,
            )
            peek.peek_model = None
            if params.model_id:
                peek.desired_classifier_model = None
                peek.model_id_missing = True
            elif params.model_name:
                peek.desired_classifier_model = params.model_name
                peek.model_id_missing = False
            else:
                peek.desired_classifier_model = None
                peek.model_id_missing = False

    def _peek_labels(self, peek: _CachePeek) -> None:
        """Compute labels_fingerprint from the user-selected label sources.

        Done so a cache built from a DIFFERENT label set does not silently
        pass as satisfied.  Uses the same _load_labels path that later
        produces the authoritative fingerprint, but tolerates failure
        (missing weights on a fresh install, TOL path unavailable) — in
        that case desired_labels_fingerprint stays None and the check falls
        back to model-only filtering.
        """
        peek_model = peek.peek_model
        try:
            from labels_fingerprint import (
                compute_fingerprint,
                compute_full_fingerprint,
            )

            peek.peek_labels, peek.peek_use_tol, peek.peek_label_metas = (
                _load_labels(
                    model_type=(peek_model or {}).get("model_type", "bioclip"),
                    model_str=(peek_model or {}).get("model_str", ""),
                    labels_file=self.params.labels_file,
                    labels_files=self.params.labels_files,
                    db=self.db,
                    model_dir=(peek_model or {}).get("weights_path"),
                )
            )
            peek.peek_succeeded = True
            peek.desired_labels_fingerprint = compute_fingerprint(
                peek.peek_labels,
            )
            fp_full_peek = compute_full_fingerprint(peek.peek_labels)
            if isinstance(fp_full_peek, str) and len(fp_full_peek) == 64:
                peek.desired_labels_fingerprint_full = fp_full_peek
        except UnusableLabelsError:
            # Same reasoning as the model_id_missing raise above: without
            # this, the cache-only shortcut would accept runs from any
            # previous label space and finish "successfully" for a
            # selection the authoritative load below rejects.
            raise
        except Exception:  # broad: label loading raises undocumented errors; cache reuse falls back to model-only filtering
            log.warning(
                "Could not load labels before the cache check; "
                "cache reuse falls back to model-only filtering",
                exc_info=True,
            )
            peek.desired_labels_fingerprint = None

    def _peek_model_identity(self, peek: _CachePeek) -> None:
        """Resolve the installed classifier's portable identity.

        Done so the cache check can filter classifier_runs by
        runtime_fingerprint. Without this, a stale run (weights or preprocessing changed under
        the same classifier_model, unchanged label fingerprint) still
        satisfies the coverage join and the caller shortcuts to
        ``_finalize_cached_only`` on wrong-runtime results. ``None`` on a
        fresh install (undownloaded weights, missing revision file), where
        the cache check runs without the runtime filter.
        """
        peek_model = peek.peek_model
        try:
            from computation_cache import classifier_model_identity
            from computation_cache import fingerprint as identity_fingerprint

            if peek_model and peek_model.get("weights_path"):
                peek.desired_model_identity = classifier_model_identity(
                    peek_model,
                )
            if (
                peek.desired_labels_fingerprint_full is None
                and peek.peek_use_tol
                and peek.desired_model_identity
            ):
                # Tree-of-Life mode uses a synthetic labels_full that
                # does not require ``peek_labels`` to be non-empty.
                # Mirrors the fp_full fallback later in the job.
                peek.desired_labels_fingerprint_full = identity_fingerprint({
                    "label_space": "tree-of-life",
                    "model": peek.desired_model_identity,
                })
        except (OSError, ValueError):
            peek.desired_model_identity = None

    def cache_satisfied(self, peek: _CachePeek) -> bool:
        # ``peek_cache_constraints`` fills ``detector_confidence`` and
        # ``taxonomy_identity`` on every peek it returns.
        if (peek.peek_model and peek.peek_model.get("id") == INAT21_ID
                and peek.peek_model.get("downloaded") and peek.desired_classifier_model):
            import config as cfg
            from labels_fingerprint import TOL_SENTINEL

            pipeline = self.db.get_effective_config(cfg.load()).get("pipeline", {})
            if pipeline.get("check_faint_regions", True) and self.db.candidate_subjects.faint_regions(
                (p["id"] for p in self.photos), cast("float", peek.detector_confidence),
                examiner=(peek.desired_classifier_model, TOL_SENTINEL),
            ):
                # An existing whole-frame prediction does not answer a crop check.
                return False
        cached = _all_photos_cache_satisfied(
            self.db, [p["id"] for p in self.photos],
            classifier_model=peek.desired_classifier_model,
            labels_fingerprint=peek.desired_labels_fingerprint,
            detector_confidence=cast("float", peek.detector_confidence),
            model_identity=peek.desired_model_identity,
            labels_fingerprint_full=peek.desired_labels_fingerprint_full,
            taxonomy_identity=cast("str", peek.taxonomy_identity),
        )
        return cached and not self._pending_whole_frame_check(peek)

    def _pending_whole_frame_check(self, peek: _CachePeek) -> bool:
        """Animal predictions do not cover a person or vehicle awaiting a crop check."""
        model = peek.peek_model
        if not model or not model.get("downloaded"):
            return False
        floor = cast("float", peek.detector_confidence)
        ids = self.db.candidate_subjects.whole_frame_photo_ids((p["id"] for p in self.photos), floor)
        if not ids:
            return False
        name, fingerprint = peek.desired_classifier_model, peek.desired_labels_fingerprint
        if model.get("model_type") == "timm":
            borrowed, _ = candidate_checker.select_stand_in(
                [model], self.db, labels_file=self.params.labels_file, labels_files=self.params.labels_files,
            )
            if borrowed is None:
                return False
            name, fingerprint = borrowed.name, borrowed.labels_fingerprint
        return bool(name and fingerprint and self.db.candidate_subjects.pending(ids, floor, name, fingerprint))

    def finalize_cached_only(self, peek: _CachePeek) -> JsonDict:
        from classify_job.candidate_subjects import with_person_vehicle_only

        result = _finalize_cached_only(
            self.db, self.runner, self.job, self.params, self.photos,
            classifier_model=peek.desired_classifier_model,
            labels_fingerprint=peek.desired_labels_fingerprint,
            peek_model=peek.peek_model,
            peek_labels=peek.peek_labels,
            peek_use_tol=peek.peek_use_tol,
            peek_label_metas=peek.peek_label_metas,
            peek_succeeded=peek.peek_succeeded,
            detector_confidence=cast("float", peek.detector_confidence),
        )
        # A cached-only run loads no classifier, so no region was examined.
        return with_person_vehicle_only(
            result, self.db, [p["id"] for p in self.photos],
            cast("float", peek.detector_confidence),
            model_name=peek.desired_classifier_model,
            model_type=peek.peek_model.get("model_type") if peek.peek_model else None,
            ran=False,
        )

    # -- Phases 2-4: model, taxonomy, labels, classifier ---------------

    def resolve_model(self) -> None:
        """Resolve model (deferred until we know there is work to do)."""
        params = self.params
        if params.model_id:
            all_models = get_models()
            active_model = next(
                (m for m in all_models if m["id"] == params.model_id and m["downloaded"]),
                None,
            )
            if not active_model:
                raise RuntimeError(
                    f"Model '{params.model_id}' not found or not downloaded."
                )
        else:
            active_model = get_active_model()
        if not active_model:
            raise RuntimeError("No model available. Download one in Settings.")

        self.active_model = active_model
        self.model_str = active_model["model_str"]
        self.weights_path = active_model["weights_path"]
        self.effective_name = active_model["name"]
        self.model_type = active_model.get("model_type", "bioclip")
        self.model_name = params.model_name or self.effective_name

        self.folders = {f["id"]: f["path"] for f in self.db.folders.tree()}

    def load_taxonomy_and_labels(self) -> None:
        """Phase 2: Load taxonomy. Phase 3: Load labels and fingerprint them."""
        job, runner, thread_db = self.job, self.runner, self.db
        runner.update_step(job["id"], "load_taxonomy", status="running")
        self._progress(
            0, self.total, "Loading taxonomy...", "Step 2/5: Loading taxonomy",
        )
        tax = self.tax = _load_job_taxonomy(job)

        # Phase 3: Load labels (uses model_type/model_str from above)
        labels, use_tol, label_metas = _load_labels(
            model_type=self.model_type,
            model_str=self.model_str,
            labels_file=self.params.labels_file,
            labels_files=self.params.labels_files,
            db=thread_db,
            model_dir=self.weights_path,
        )
        self.labels, self.use_tol, self.label_metas = labels, use_tol, label_metas
        # Compute a content-addressable fingerprint for the active label set.
        # Kept in scope so downstream classifier_runs writes can record the
        # exact (classifier_model, labels_fingerprint) that produced a result.
        from labels_fingerprint import compute_fingerprint, compute_full_fingerprint
        fp = self.fp = compute_fingerprint(labels)
        fp_full = compute_full_fingerprint(labels)
        if len(fp_full) != 64:
            fp_full = None
        try:
            from computation_cache import classifier_model_identity, fingerprint

            classifier_identity = classifier_model_identity(self.active_model)
            if fp_full is None and use_tol and classifier_identity:
                fp_full = fingerprint({
                    "label_space": "tree-of-life",
                    "model": classifier_identity,
                })
        except (OSError, ValueError):
            classifier_identity = None
        self.fp_full = fp_full
        self.classifier_identity = classifier_identity
        # Derive the fingerprint's source paths from the metadata
        # ``_load_labels`` actually consumed, not by re-resolving from
        # ``params`` a second time. If a configured labels_file was deleted
        # after the classifier initialized, the fresh resolve would name
        # the stale path while ``labels`` came from the library fallback.
        label_sources = _sources_from_metas(label_metas)
        _record_labels_fingerprint(
            thread_db, fp, labels, sources=label_sources,
            full_fingerprint=fp_full,
        )
        job["_labels_fingerprint_full"] = fp_full
        job["_classifier_model_identity"] = classifier_identity
        from computation_cache import taxonomy_identity as _taxonomy_identity
        job["_taxonomy_identity"] = _taxonomy_identity(tax)

        tax_summary = taxonomy_step_summary(job, tax)
        labels_summary = f"{len(labels)} labels" if labels else ("Tree of Life" if use_tol else "no labels")
        runner.update_step(
            job["id"], "load_taxonomy", status="completed",
            summary=f"{tax_summary}, {labels_summary}",
            **taxonomy_step_warning(job),
        )

        log.info(
            "Classifying %d photos with '%s' (%s)",
            self.total, self.effective_name, self.model_str,
        )

    def _factory_cancel_check(self) -> bool:
        """Pure-cancel probe for the classifier factory.

        The factory runs under ``ModelCache._Entry.load_lock``; parking
        there on pause would strand every concurrent unpaused sibling that
        acquires the same cache key until Resume (they poll the load_lock
        at ``model_cache.py:198`` without their own pause boundary). Using
        the non-parking probe lets construction continue through a pause
        request — the lock releases as soon as the factory returns, then
        the outer classify loop honors the pause at the next boundary.
        Cancel still aborts immediately.
        """
        probe = getattr(self.runner, "cancellation_requested", None)
        if probe is not None:
            return probe(self.job["id"])
        return self.runner.is_cancelled(self.job["id"])

    def _factory_pause_check(self) -> bool:
        """Non-parking pause probe for the same factory.

        When it reports a pause, the classifier checkpoints the label
        embeddings finished so far and raises ``ClassifierLoadPaused``
        instead of parking under ``load_lock``; the retry loop in
        ``load_classifier`` parks at this job's own boundary and re-enters
        construction on Resume.
        """
        probe = getattr(self.runner, "pause_requested", None)
        return bool(probe is not None and probe(self.job["id"]))

    def _emb_progress(self, current: int, emb_total: int) -> None:
        self.runner.update_step(
            self.job["id"], "load_model",
            progress={"current": current, "total": emb_total},
        )
        self._progress(
            current, emb_total,
            f"Computing label embeddings ({current}/{emb_total})...",
            "Step 3/5: Computing embeddings",
        )

    def _cancel_model_load(self) -> dict[str, int]:
        self.runner.update_step(
            self.job["id"], "load_model",
            status="cancelled", summary="Cancelled",
        )
        return self.cancelled_before_start(["detect", "classify", "finalize"])

    def _main_target(self) -> _ClassifierTarget:
        """The run's own classifier, with the labels phase 3 loaded for it."""
        return _ClassifierTarget(
            self.active_model, self.labels, self.use_tol, self._emb_progress,
        )

    def _classifier_factory(
        self, _factory_cancel_check: Callable[[], bool], target: _ClassifierTarget,
    ) -> Callable[[], AnyClassifier]:
        """The ``factory`` ``acquire_cached_classifier`` builds on a cache miss."""
        spec, labels, use_tol = target.spec, target.labels, target.use_tol
        model_str, weights_path = spec["model_str"], spec["weights_path"]
        tax, thread_db = self.tax, self.db
        if spec.get("model_type", "bioclip") == "timm":
            def _construct_classifier() -> AnyClassifier:
                if _factory_cancel_check():
                    raise ClassificationCancelled("classification cancelled")
                return TimmClassifier(model_str, taxonomy=tax)
        else:
            def _construct_classifier() -> AnyClassifier:
                if _factory_cancel_check():
                    raise ClassificationCancelled("classification cancelled")
                if not use_tol:
                    _reuse_saved_label_embeddings(thread_db, model_str, weights_path, labels, _factory_cancel_check)
                return Classifier(
                    labels=None if use_tol else labels,
                    model_str=model_str,
                    pretrained_str=weights_path,
                    embedding_progress_callback=target.embedding_progress,
                    cancel_check=_factory_cancel_check,
                    pause_check=self._factory_pause_check,
                )
        return _construct_classifier

    def _acquire_classifier(self, target: _ClassifierTarget) -> tuple[Any, AnyClassifier]:
        """Take ``target``'s classifier from the shared cache, building it on a miss.

        Returns the cache handle and the classifier. Raises
        ``ClassificationCancelled`` or ``ResourceWaitCancelled`` when a
        cancel lands before the classifier is ready.
        """
        from classifier import ClassifierLoadPaused
        from classifier_cache import acquire_cached_classifier
        from computation_cache import taxonomy_identity

        spec = target.spec
        model_type = spec.get("model_type", "bioclip")
        _factory_cancel_check = self._factory_cancel_check
        _construct_classifier = self._classifier_factory(_factory_cancel_check, target)
        while True:
            try:
                handle = acquire_cached_classifier(
                    model_type=model_type,
                    model_str=spec["model_str"],
                    weights_path=spec["weights_path"],
                    labels=None if target.use_tol else target.labels,
                    factory=_construct_classifier,
                    files=spec.get("files"),
                    # Optional-artifact presence must flip the
                    # fingerprint too. timm declares
                    # label_descriptions.json as optional and
                    # TimmClassifier reads it to translate to common
                    # names, so after a Repair downloads it we must
                    # not reuse the pre-repair classifier still
                    # emitting scientific names. bioclip-2.5's ToL
                    # artifacts are declared the same way.
                    optional_files=spec.get("optional_files"),
                    taxonomy_fingerprint=(
                        taxonomy_identity(self.tax)
                        if model_type == "timm" else None
                    ),
                    cancel_check=_factory_cancel_check,
                )
                return handle, cast("AnyClassifier", handle.__enter__())
            except ClassifierLoadPaused:
                # The factory stepped out of the shared load lock with
                # its label embeddings checkpointed. Park here, where
                # no lock is held, then construct again: the resumed
                # computation continues from the checkpoint. A Cancel
                # during the pause surfaces on the retry through the
                # factory's own cancel probe.
                log.info(
                    "Classifier load paused; parking until Resume",
                )
                self.runner.is_cancelled(self.job["id"])
                continue

    def load_classifier(self) -> dict[str, int] | None:
        """Phase 4: Initialize classifier.

        Returns the job result when a cancel lands before the classifier
        is ready, else ``None``.

        The reclassify purge (destructive clears of detections +
        predictions + cascaded review state) is deferred until AFTER the
        classifier initializes. Running it before model load means any
        weight-load failure leaves affected photos with no predictions AND
        no detections AND no replacement results — shared-folder
        workspaces lose their cached state too. Deferring preserves the
        cache on setup failure; users see a clean error and their
        workspace is unchanged.
        """
        job, runner = self.job, self.runner
        model_type, use_tol = self.model_type, self.use_tol
        effective_name = self.effective_name
        runner.update_step(job["id"], "load_model", status="running")
        if model_type == "timm":
            phase_msg = f"Loading {effective_name} timm model..."
        elif use_tol:
            phase_msg = f"Loading {effective_name} Tree of Life classifier..."
        else:
            phase_msg = f"Loading {effective_name} model and computing label embeddings..."

        self._progress(0, self.total, phase_msg, "Step 3/5: Loading model")

        if model_type == "timm" and runner.is_cancelled(job["id"]):
            return self._cancel_model_load()

        from resource_ledger import ResourceWaitCancelled

        try:
            self.classifier_cache_handle, self.clf = self._acquire_classifier(
                self._main_target(),
            )
        except (ClassificationCancelled, ResourceWaitCancelled):
            # Two cancellation shapes reach here: ``ClassificationCancelled``
            # from ``ModelCache``'s waiter-local cancel probe, and
            # ``ResourceWaitCancelled`` from the ONNX construction lease
            # inside ``create_session`` (``onnx_runtime.py:337``) when
            # the job-bound resource cancel probe fires mid-load. Both
            # mean the same thing to this job: cancel arrived before
            # inference could start. Finalize the step tree the same
            # way so JobRunner does not persist ``load_model`` as still
            # running with the later steps stuck at ``pending``.
            return self._cancel_model_load()
        return None

    def record_loaded_classifier(self) -> None:
        """Close the load step and stamp what the classifier actually read."""
        from classify_job.run_helpers import _missing_common_names_notice

        job, runner, clf = self.job, self.runner, self.clf
        # A timm model without its common-name file still classifies
        # validly, so this is a notice (a completed step's warning on the
        # Jobs page, and ``common_names_notice`` in the result), not a
        # failure.
        notice = _missing_common_names_notice(clf, self.effective_name)
        if notice:
            job["_common_names_notice"] = notice
        runner.update_step(
            job["id"], "load_model", status="completed",
            summary=self.effective_name,
            **({"error": notice} if notice else {}),
        )

        # Name the label space on the classify step: "Classify species" alone
        # doesn't say whether these photos are being matched against the
        # active regional lists, the full Tree of Life, or a timm model's
        # fixed head — and that decides what the predictions can even be.
        # Pass ``label_metas`` — the metadata ``_load_labels`` actually
        # consumed — so the displayed name matches ``labels`` even if the
        # on-disk sources shifted between here and rendering.
        label_source_text = describe_label_source(
            self.params, self.db,
            labels=self.labels,
            use_tol=self.use_tol,
            model_type=self.model_type,
            class_count=getattr(clf, "label_space_size", None),
            label_metas=self.label_metas,
        )
        if label_source_text:
            runner.update_step(
                job["id"], "classify", label_source=label_source_text,
            )

        # Restamp the portable model identity with the
        # label_descriptions.json this classifier actually consumed.
        # ``classifier_model_identity`` above probed the disk before the
        # classifier was built, and TimmClassifier's background heal
        # publishes that file during normal operation — so the probe can
        # disagree with what the instance read in either direction. Runs
        # published below must carry the mapping that produced their
        # species names; otherwise a pre-heal run is recorded under the
        # post-heal identity and every later cache check accepts it,
        # skipping the reclassify that replaces raw binomials.
        from computation_cache import with_consumed_label_descriptions
        self.classifier_identity = with_consumed_label_descriptions(
            self.classifier_identity, clf,
        )
        job["_classifier_model_identity"] = self.classifier_identity

    # -- Phase 5: detection --------------------------------------------

    def detect_subjects(self) -> dict[str, int] | None:
        """Phase 5: Detect subjects.

        Returns the job result when a cancel ends the run here, else
        ``None``.
        """
        job, runner, params = self.job, self.runner, self.params
        runner.update_step(job["id"], "detect", status="running")
        self.detection_map, self.detected = _detect_subjects(
            photos=self.photos,
            folders=self.folders,
            runner=runner,
            job=job,
            reclassify=params.reclassify,
            db=self.db,
            vireo_dir=self.vireo_dir,
            handoff=self.detect_handoff,
        )
        detection_map, detected = self.detection_map, self.detected
        self._count_blank_frames()
        cancelled_after_detect = (
            runner.is_cancelled(job["id"])
            or bool(job.get("_detect_cancelled"))
        )
        # In reclassify mode, ``_detect_subjects`` rewrote each processed
        # photo's detections, and any box the new run no longer produces
        # took its predictions with it. Bailing out here would leave those
        # photos with fresh detections but no predictions until a manual
        # rerun. Fall through to classify just that subset so cancel
        # preserves the rebuild work already in flight. The unprocessed
        # tail is dropped — its old state was never touched, so dropping
        # it keeps the cached predictions intact.
        #
        # The processed subset comes from ``detect_handoff.processed_ids``,
        # which is the union of (a) photos with at least one detection and
        # (b) empty-scene photos that recorded a detector_runs row but
        # added nothing to ``detection_map``. Using ``detection_map``
        # alone would miss case (b), stranding empty-scene reclassified
        # photos with cleared predictions and no replacement. Test fakes
        # for ``_detect_subjects`` that don't record it leave it ``None``,
        # which falls back to ``detection_map.keys()``.
        self.finish_cleared_only = False
        if not cancelled_after_detect:
            runner.update_step(
                job["id"], "detect", status="completed",
                summary=self._detect_summary(detected),
            )
            return None
        runner.update_step(
            job["id"], "detect", status="cancelled",
            summary=f"Cancelled (animal found in {detection_summary.photos_phrase(detected)} so far)",
        )
        processed_ids = self.detect_handoff.processed_ids
        if processed_ids is None:
            processed_ids = set(detection_map.keys())
        else:
            processed_ids = set(processed_ids) | set(detection_map.keys())
        processed_ids -= self.detect_handoff.reused_ids
        if params.reclassify and processed_ids:
            processed = [p for p in self.photos if p["id"] in processed_ids]
            if processed:
                self.finish_cleared_only = True
                self.photos = processed
                self.total = len(processed)
                job["progress"]["total"] = self.total
                # The count describes the photos the run still reports on.
                self._count_blank_frames()
                return None
        _finalize_remaining_steps(
            runner, job["id"], ["classify", "finalize"],
            status="cancelled", summary="Cancelled",
        )
        return {**_empty_classify_result(self.total, detected=detected), **self.blank_frame_counts}

    def _count_blank_frames(self) -> None:
        """Count the blank frames among this run's photos once detection ran.

        Read from the catalog, so a frame an earlier run recognized counts
        too: this run skips it as well. The result carries the count only
        when it is above zero.
        """
        blank = len(self.db.model_runs.blank_frame_ids(p["id"] for p in self.photos))
        self.blank_frame_counts = {"blank_frames": blank} if blank else {}

    def _detect_summary(self, detected: int) -> str:
        """What the finished detect step found, counted in photos.

        ``detected`` is the number of photos with a classifier candidate: a
        MegaDetector animal region at or above the library's detector
        confidence. The job does not record which of the other photos the
        detector could not read, so they get no sentence of their own.
        """
        if not self.detect_handoff.detection_ran:
            # The errors list says why; "found in 0 of N" would read as the
            # detector's answer.
            return "Detection did not run"
        sentences = detection_summary.group_sentences(
            {
                detection_summary.WITH_ANIMAL: detected,
                "person_or_vehicle_only": len(self.detect_handoff.non_animal_ids),
                "blank_frames": self.blank_frame_counts.get("blank_frames", 0),
            },
            self.total,
        )
        return ". ".join(sentences)

    def reapply_local_computation_cache(self) -> None:
        """Reapply the local computation cache now that detection has run.

        Classification artifacts whose detector dependency was absent at
        the pre-detection materialize call get a second chance to land
        here, so a bundle containing only classifications still populates
        predictions instead of being silently dropped.

        We ALSO pre-create synthetic full-image detector rows for every
        empty-scene photo before this reapply.  The classify loop below
        creates those rows lazily per-photo, so without pre-creating
        them here a cached full_image classification artifact has no
        anchor to attach to at reapply time — the classify loop then
        runs the classifier itself (or, on a fresh machine, fails with
        "No model available") even though the answer is already sitting
        in the local store.
        """
        self._reuse_cache(
            self._reapply_stored_results,
            "Could not reapply local computation cache after detect",
        )

    def _reapply_stored_results(self) -> None:
        from computation_cache import (
            full_image_runtime_fingerprint,
            materialize_local_store,
            megadetector_runtime_fingerprint,
            source_input,
        )

        try:
            local_runtime = megadetector_runtime_fingerprint()
        except (OSError, ValueError):
            local_runtime = None
        known_runtimes = {full_image_runtime_fingerprint()}
        if local_runtime:
            known_runtimes.add(local_runtime)

        full_runtime = full_image_runtime_fingerprint()
        self._anchor_empty_scene_photos(full_runtime, source_input)

        known_classifier_runtimes = self._known_classifier_runtimes(
            local_runtime, full_runtime,
        )

        from computation_cache import ArtifactStore

        reapply_store = (
            ArtifactStore(self.computation_cache_dir)
            if self.computation_cache_dir else None
        )
        reapplied = materialize_local_store(
            self.db,
            store=reapply_store,
            known_runtimes=known_runtimes,
            known_classifier_runtimes=(
                known_classifier_runtimes or None
            ),
        )
        if reapplied.get("classifier_runs_applied"):
            log.info(
                "Portable cache added %d classifier runs after detect",
                reapplied["classifier_runs_applied"],
            )

    def _anchor_empty_scene_photos(
        self, full_runtime: str, source_input: Callable[[str, str], tuple[dict[str, Any], str]],
    ) -> None:
        """Pre-create full-image anchors for empty-scene photos.

        For photos that already carry a legacy full-image detection
        (upgraded catalogs where the detection predates the
        portable-runtime columns), also promote the ``detector_runs`` row
        to the current portable runtime.  Without the promotion,
        materialize's classifier gate would defer any imported full-image
        classification because the stored runtime fingerprint doesn't
        match ``full_runtime`` — and the classify loop would fall back to
        real inference (or fail with "No model available" on a fresh
        machine).
        """
        thread_db = self.db
        # A blank frame is never classified, so it gets no anchor.
        blank_ids = thread_db.model_runs.blank_frame_ids(p["id"] for p in self.photos)
        empty_scene_ids = [
            photo["id"] for photo in self.photos
            if not self.detection_map.get(photo["id"])
            and photo["id"] not in blank_ids
        ]
        # Import CacheFormatError locally so a NULL / non-canonical
        # file_hash escapes into full_input=None instead of the
        # outer except Exception (which would abandon reapply).
        from computation_cache import CacheFormatError
        for photo_id in empty_scene_ids:
            identity = thread_db.model_runs.detector_source_identity(photo_id)
            full_input = None
            if identity is not None and not identity["companion_path"]:
                try:
                    _block, full_input = source_input(
                        identity["file_hash"],
                        "vireo-detector-source-v1",
                    )
                except (ValueError, CacheFormatError):
                    full_input = None
            self._store_full_image_detection(
                thread_db, photo_id, full_runtime, full_input,
            )

    @staticmethod
    def _store_full_image_detection(
        thread_db: Database, photo_id: int, full_runtime: str, full_input: str | None,
    ) -> None:
        """Write one photo's full-image detection and its detector run.

        Batch boundary: both land in one unit of work, so a failure between
        them cannot leave a detection row without its ``detector_runs`` row
        (which the runtime-aware reuse gates would read as never detected).
        """
        with thread_db.transaction():
            _ClassifyJobRun._write_full_image_detection(
                thread_db, photo_id, full_runtime, full_input,
            )

    @staticmethod
    def _write_full_image_detection(
        thread_db: Database, photo_id: int, full_runtime: str, full_input: str | None,
    ) -> None:
        existing_full = detection_store.get_detections(
            thread_db, photo_id, detector_model="full-image", min_conf=0,
        )
        if not existing_full:
            thread_db.detections.save(
                photo_id,
                [{
                    "box": {"x": 0, "y": 0, "w": 1, "h": 1},
                    "confidence": 0,
                    "category": "animal",
                }],
                detector_model="full-image",
                runtime_fingerprint=full_runtime,
            )
        else:
            # Promote a legacy full-image detection row so its
            # ``runtime_fingerprint`` matches the run we're
            # about to record.  ``exportable_artifacts`` reads
            # the detector runtime from ``detections`` — if we
            # leave the row at ``'legacy'`` an export skips
            # the attached classifier run and emits an empty
            # full-image detection artifact for this photo.
            thread_db.detections.promote_full_image_runtime(
                photo_id, full_runtime,
            )
        existing_runtime = thread_db.model_runs.detector_runtime_fingerprint(
            photo_id, "full-image",
        )
        if (
            existing_runtime is None
            or existing_runtime != full_runtime
        ):
            thread_db.model_runs.record_detector_run(
                photo_id, "full-image", box_count=1,
                runtime_fingerprint=full_runtime,
                input_fingerprint=full_input,
            )

    def _known_classifier_runtimes(self, local_runtime: str | None, full_runtime: str) -> set[str]:
        """Compute the classifier runtimes this job would produce.

        Done so cached classifications from other machines that match are
        accepted at reapply time. Without this the classifier-runtime
        quarantine would drop them even though this install just proved
        it can reproduce the exact same runtime.
        """
        known_classifier_runtimes = set()
        job_tax_identity = self.job.get("_taxonomy_identity", "no-tax")
        if self.fp_full and self.classifier_identity:
            try:
                from computation_cache import (
                    classifier_runtime_fingerprint,
                )

                for det_runtime in (local_runtime, full_runtime):
                    if not det_runtime:
                        continue
                    crt = classifier_runtime_fingerprint(
                        self.classifier_identity, self.fp_full, det_runtime,
                        taxonomy_identity=job_tax_identity,
                    )
                    if crt:
                        known_classifier_runtimes.add(crt)
            except Exception:  # broad: without fingerprints the reapply runs unfiltered, which is still correct
                log.warning(
                    "Could not compute classifier runtime fingerprints; "
                    "reapplying without a classifier filter",
                    exc_info=True,
                )
                known_classifier_runtimes = set()
        return known_classifier_runtimes

    def keep_recognized_candidates(self) -> dict[str, int] | None:
        """Check person/vehicle candidates first, then any remaining faint animal boxes."""
        import config as cfg

        effective = self.db.get_effective_config(cfg.load())
        floor = config_value(effective, "detector_confidence")
        whole = self.db.candidate_subjects.whole_frame_photo_ids((p["id"] for p in self.photos), floor)
        result = self._check_person_vehicle(whole, floor)
        if result is not None or self.runner.is_cancelled(self.job["id"]):
            return result
        if (self.model_type == "timm" and self.active_model.get("id") == INAT21_ID
                and effective.get("pipeline", {}).get("check_faint_regions", True)):
            self._check_faint_regions(whole, floor)
        return None

    def _merge_kept_regions(self, ids: Iterable[int], floor: float) -> None:
        """A keep adds a target even when a cached frame is already a target."""
        from classify_job.candidate_subjects import kept_regions

        for pid, regions in kept_regions(self.db, ids).items():
            kept = {r["id"]: r for r in regions if clears_floor(r, floor)}
            if kept:
                targets = self.detection_map.setdefault(pid, [])
                for i, target in enumerate(targets):
                    if target.get("id") in kept:
                        targets[i] = kept.pop(target["id"])
                targets.extend(kept.values())
                self.detect_handoff.non_animal_ids.discard(pid)

    def _check_faint_regions(self, whole: set[int], floor: float) -> None:
        from classify_job.candidate_subjects import examine_candidates
        from classify_job.classify_pass import _prepare_image

        photos = [p for p in self.photos if p["id"] in whole or not self.detection_map.get(p["id"])]
        outcome = examine_candidates(
            self.db, photos, ClassifierModel(self.clf, self.model_type, self.model_name, self.fp),
            min_conf=floor,
            prepare_crop=lambda photo, region: _prepare_image(photo, self.folders, region, self.vireo_dir)[0],
            should_stop=lambda: self.runner.is_cancelled(self.job["id"]),
            recheck=bool(self.params.reclassify), faint=True,
        )
        if outcome.examined or outcome.unread:
            self.faint_notice = outcome.faint_summary()
        self._merge_kept_regions(outcome.kept_photo_ids, floor)

    def _check_person_vehicle(self, whole: set[int], min_conf: float) -> dict[str, int] | None:
        """Ask the selected or borrowed examiner about skipped and whole-frame photos."""
        scope = self.detect_handoff.non_animal_ids | whole
        cancelled = self.runner.is_cancelled(self.job["id"])
        borrows = self.model_type == "timm"
        if not scope or cancelled:
            if borrows:
                self._close_check_step(
                    "Skipped (cancelled)" if cancelled
                    else "No person or vehicle regions to check",
                )
            return None
        from classify_job.candidate_subjects import examine_candidates
        from classify_job.classify_pass import _prepare_image

        photos = [p for p in self.photos if p["id"] in scope]
        result = None
        if borrows:
            result = self._check_with_stand_in(photos, min_conf)
        else:
            outcome = examine_candidates(
                self.db, photos,
                ClassifierModel(
                    clf=self.clf, model_type=self.model_type,
                    model_name=self.model_name, labels_fingerprint=self.fp,
                ),
                min_conf=min_conf,
                prepare_crop=lambda photo, region: _prepare_image(
                    photo, self.folders, region, self.vireo_dir,
                )[0],
                should_stop=lambda: self.runner.is_cancelled(self.job["id"]),
                recheck=bool(self.params.reclassify),
            )
            # A failed read leaves the region pending even when another
            # region from this photo can still be classified.
            self.unread_candidates = outcome.unread
        self._merge_kept_regions(scope, min_conf)
        return result

    def _close_check_step(self, summary: str, **fields: object) -> None:
        """Finish the stand-in check's step; a run without that step ignores this."""
        self.runner.update_step(
            self.job["id"], candidate_checker.CHECK_STEP_ID,
            **{"status": "completed", "summary": summary, **fields},
        )

    def close_unreached_check_step(self) -> None:
        """Close the stand-in check's step when the run ended before reaching it.

        A cached-only run, a cancel or an empty scope returns before the
        check; a step left pending would spin on the Jobs page forever.
        """
        for step in self.job.get("steps") or ():
            if step["id"] != candidate_checker.CHECK_STEP_ID:
                continue
            if step["status"] == "pending":
                self._close_check_step("Skipped: the run ended before this check")
            elif step["status"] == "running":
                self._close_check_step("The run ended during this check", status="failed")

    def stand_in_step_defs(self) -> list[dict[str, str]]:
        """The stand-in check's step, when this run may borrow a model for it.

        Decided before the model is resolved, from the model the run would
        use: only a timm classifier borrows, and only when an embedding
        model is installed.
        """
        try:
            models = get_models()
            selected = (
                next((m for m in models if m["id"] == self.params.model_id and m["downloaded"]), None)
                if self.params.model_id else get_active_model()
            )
        except (OSError, ValueError):
            # ``resolve_model`` reports an unreadable model registry.
            return []
        if not selected or not candidate_checker.stand_in_candidates([selected], models):
            return []
        return [{
            "id": candidate_checker.CHECK_STEP_ID,
            "label": candidate_checker.CHECK_STEP_LABEL,
        }]

    def _check_with_stand_in(
        self, photos: list[PhotoRecord], min_conf: float,
    ) -> dict[str, int] | None:
        """Run the person/vehicle check with a borrowed embedding model.

        ``classify_job.candidate_checker`` chooses the model. It loads only
        when a region waits for its answer. The run's own classifier is
        handed back to the shared cache first and taken again afterwards, so
        the job holds one classifier at a time. Returns the job result when
        a cancel lands before the run's classifier is back, else ``None``.
        """
        stand_in, report = candidate_checker.select_stand_in(
            [self.active_model], self.db,
            labels_file=self.params.labels_file,
            labels_files=self.params.labels_files,
        )
        self.stand_in_report = report
        if stand_in is None:
            self._close_check_step(report.step_summary())
            return None
        recheck = bool(self.params.reclassify)
        if not self.db.candidate_subjects.pending(
            [p["id"] for p in photos], min_conf,
            stand_in.name, stand_in.labels_fingerprint, recheck=recheck,
        ):
            self._close_check_step(report.step_summary())
            return None
        self.runner.update_step(
            self.job["id"], candidate_checker.CHECK_STEP_ID, status="running",
            label=f"Check person/vehicle regions with {stand_in.name}",
        )
        self._progress(
            0, len(photos),
            f"Loading {stand_in.name} to check person/vehicle regions...",
            "Checking person/vehicle regions",
        )
        self._examine_with_stand_in(stand_in, photos, min_conf, recheck)
        return self._take_back_classifier()

    def _examine_with_stand_in(
        self, stand_in: StandIn, photos: list[PhotoRecord], min_conf: float, recheck: bool,
    ) -> None:
        """Load ``stand_in``, let it examine ``photos``' regions, and hand it back."""
        from classify_job.candidate_subjects import examine_candidates
        from classify_job.classify_pass import _prepare_image
        from resource_ledger import ResourceWaitCancelled

        report = cast("StandInReport", self.stand_in_report)
        if self.classifier_cache_handle is not None:
            self.classifier_cache_handle.release()
            self.classifier_cache_handle = None
        # The cache can free the run's classifier only once nothing here
        # holds it; ``_take_back_classifier`` loads it again.
        self.clf = None
        self._record_stand_in_labels(stand_in)
        step_id = candidate_checker.CHECK_STEP_ID
        target = _ClassifierTarget(
            stand_in.spec, stand_in.labels, stand_in.use_tol,
            lambda current, total: self.runner.update_step(
                self.job["id"], step_id, progress={"current": current, "total": total},
            ),
        )
        from onnx_runtime import installed_files_only

        try:
            # The user did not select this model: it loads from the files
            # on disk or not at all, with no repair download.
            with installed_files_only():
                handle, clf = self._acquire_classifier(target)
        except (ClassificationCancelled, ResourceWaitCancelled):
            self._close_check_step("Skipped (cancelled)")
            return
        except Exception as err:  # broad: model loaders raise undocumented errors; a stand-in that fails to load only skips the check
            log.warning("Stand-in %s failed to load", stand_in.name, exc_info=True)
            report.problem = f"{stand_in.name} failed to load"
            report.remedy = "Use Verify all models in Settings › Models, then run Classify again."
            self._close_check_step(
                f"Failed to load {stand_in.name}: {err}", status="failed", error=str(err),
            )
            return
        try:
            outcome = examine_candidates(
                self.db, photos,
                ClassifierModel(
                    clf=clf, model_type=stand_in.spec.get("model_type", "bioclip"),
                    model_name=stand_in.name,
                    labels_fingerprint=stand_in.labels_fingerprint,
                ),
                min_conf=min_conf,
                prepare_crop=lambda photo, region: _prepare_image(
                    photo, self.folders, region, self.vireo_dir,
                )[0],
                should_stop=lambda: self.runner.is_cancelled(self.job["id"]),
                recheck=recheck,
            )
        finally:
            handle.release()
        report.examined = outcome.examined
        report.kept = len(outcome.kept_photo_ids)
        report.unread = self.unread_candidates = outcome.unread
        self._close_check_step(
            report.stopped_summary() if self.runner.is_cancelled(self.job["id"])
            else report.step_summary(),
        )

    def _record_stand_in_labels(self, stand_in: StandIn) -> None:
        """Record the label set the stand-in answers under, as phase 3 does for the run's own."""
        from labels_fingerprint import compute_full_fingerprint

        full = compute_full_fingerprint(stand_in.labels)
        _record_labels_fingerprint(
            self.db, stand_in.labels_fingerprint, stand_in.labels,
            sources=_sources_from_metas(list(stand_in.label_metas)),
            full_fingerprint=full if len(full) == 64 else None,
        )

    def _take_back_classifier(self) -> dict[str, int] | None:
        """Take the run's own classifier from the shared cache again.

        Returns the job result when a cancel lands first, else ``None``.
        """
        from resource_ledger import ResourceWaitCancelled

        try:
            self.classifier_cache_handle, self.clf = self._acquire_classifier(
                self._main_target(),
            )
        except (ClassificationCancelled, ResourceWaitCancelled):
            return self.cancelled_before_start(["classify", "finalize"])
        # The cache may have rebuilt the classifier, which then read the
        # ``label_descriptions.json`` on disk now; runs carry what it read.
        from computation_cache import with_consumed_label_descriptions

        self.classifier_identity = with_consumed_label_descriptions(
            self.classifier_identity, self.clf,
        )
        self.job["_classifier_model_identity"] = self.classifier_identity
        return None

    # -- Phases 6-7: classification and storage ------------------------

    def classify_photos(self) -> None:
        """Phase 6: Classify each photo.

        The per-detection classifier_runs gate inside _classify_photos
        skips already-done detections and still surfaces their cached
        predictions into raw_results, so a photo-level short-circuit is
        both unnecessary and actively harmful (it hides newly-surfaced
        detections after the user lowers detector_confidence).
        """
        job, runner, thread_db = self.job, self.runner, self.db

        job["_start_time"] = time.time()  # reset rate timer for classification phase

        import config as cfg
        effective_cfg = thread_db.get_effective_config(cfg.load())
        top_k = config_value(effective_cfg, "top_k_predictions")

        runner.update_step(job["id"], "classify", status="running")
        # ``finish_cleared_only`` runs after Cancel deliberately: detection
        # already cascaded away the old predictions, so this pass rebuilds
        # them to avoid leaving the processed subset empty. The bound
        # cancellation probe is already True here, and CPU inference now
        # consults it, so leaving the binding in place would make every
        # ``_flush_batch`` raise ``ResourceWaitCancelled`` and drop the
        # replacement predictions. Suspend the binding for this preservation
        # pass so inference completes; the JobRunner still owns any hard
        # shutdown signal via the runner-side deadline.
        from resource_ledger import bind_resource_cancel_check
        cancel_binding = (
            bind_resource_cancel_check(None)
            if self.finish_cleared_only
            else contextlib.nullcontext()
        )
        with cancel_binding:
            raw_results, failed, skipped_existing = _classify_photos(
                photos=self.photos,
                folders=self.folders,
                detection_map=self.detection_map,
                model=ClassifierModel(
                    clf=self.clf,
                    model_type=self.model_type,
                    model_name=self.model_name,
                    labels_fingerprint=self.fp,
                    top_k=top_k,
                ),
                runner=runner,
                job=job,
                db=thread_db,
                vireo_dir=self.vireo_dir,
                reclassify=self.params.reclassify,
                finish_cleared_only=self.finish_cleared_only,
                non_animal_ids=self.detect_handoff.non_animal_ids,
            )
        self.raw_results = raw_results
        self.failed = failed + self.unread_candidates
        self.skipped_existing = skipped_existing
        parts = _classify_summary_parts(raw_results, skipped_existing, self.failed)
        cancelled_mid_classify = (
            runner.is_cancelled(job["id"])
            or bool(job.get("_classify_cancelled"))
        )
        if cancelled_mid_classify:
            # Fall through to finalize: raw_results holds real classifications
            # for the photos completed before the cancel — storing them
            # preserves that work (and matches the per-detection cache, which
            # is already committed).
            if self.finish_cleared_only:
                summary = (
                    "Cancelled mid-detect — finished "
                    + ", ".join(parts)
                    + " for already-cleared photos"
                )
            else:
                summary = "Cancelled (" + ", ".join(parts) + ")"
            runner.update_step(
                job["id"], "classify", status="cancelled",
                summary=summary,
            )
        else:
            runner.update_step(
                job["id"], "classify", status="completed",
                summary=", ".join(parts),
            )

    def store_predictions(self) -> JsonDict:
        """Phase 7: Group and store predictions, then build the job result."""
        job, runner, thread_db = self.job, self.runner, self.db
        total, raw_results = self.total, self.raw_results
        runner.update_step(job["id"], "finalize", status="running")
        self._progress(
            total, total, "Grouping bursts and computing consensus...",
            "Finalizing results",
        )

        group_result = _store_grouped_predictions(
            raw_results=raw_results,
            job_id=job["id"],
            model_name=self.model_name,
            grouping_window=self.params.grouping_window,
            similarity_threshold=self.params.similarity_threshold,
            tax=self.tax,
            db=thread_db,
            labels_fingerprint=self.fp,
        )
        # promote_and_publish reads persisted predictions written by
        # _store_grouped_predictions above; running it inside
        # _record_batch_classifier_runs would no-op because those rows
        # don't exist yet, leaving fresh classifier_runs stranded on
        # runtime_fingerprint = 'legacy' and out of bundle exports.
        # Reconstruct the configured ArtifactStore from the path stashed
        # by ``run_classify_job`` so the classifier artifacts land in the
        # same cache the status / export paths use, matching
        # ``publish_detection_artifact``'s behavior above.
        from computation_cache import ArtifactStore
        _publish_cache_dir = job.get("_computation_cache_dir")
        _publish_store = (
            ArtifactStore(_publish_cache_dir) if _publish_cache_dir else None
        )
        _publish_classifier_runs_for_raw_results(
            thread_db, raw_results, self.model_name, self.fp,
            labels_fingerprint_full=job.get("_labels_fingerprint_full"),
            model_identity=job.get("_classifier_model_identity"),
            taxonomy_identity=job.get("_taxonomy_identity", "no-tax"),
            store=_publish_store,
        )
        _resync_primary_subjects(thread_db, self.photos)
        runner.update_step(
            job["id"], "finalize", status="completed",
            summary=_finalize_summary(group_result),
        )

        log.info(
            "Classification complete: %d photos processed, %d predictions stored, "
            "%d already classified, %d already labeled, %d failed",
            total,
            group_result["predictions_stored"],
            self.skipped_existing,
            group_result["already_labeled"],
            self.failed,
        )

        return self._with_person_vehicle_only(with_taxonomy_notice(self.job, {
            **({"faint_notice": self.faint_notice} if self.faint_notice else {}),
            "total": total,
            # Photos this run classified afresh; cached ones are
            # ``already_classified``. One photo can carry several results.
            "classified": len({
                r["photo"]["id"] for r in raw_results if not r.get("_existing")
            }),
            "predictions_stored": group_result["predictions_stored"],
            "burst_groups": group_result["burst_groups"],
            "already_classified": self.skipped_existing,
            "already_labeled": group_result["already_labeled"],
            "detected": self.detected,
            "failed": self.failed,
            **self.blank_frame_counts,
        }))

    def _with_person_vehicle_only(self, result: JsonDict) -> JsonDict:
        """Report the photos left without a subject: only people or vehicles were found."""
        import config as cfg
        from classify_job.candidate_subjects import with_person_vehicle_only

        return with_person_vehicle_only(
            result, self.db, [p["id"] for p in self.photos],
            config_value(self.db.get_effective_config(cfg.load()), "detector_confidence"),
            model_name=self.model_name, model_type=self.model_type, ran=True,
            stand_in=self.stand_in_report,
        )
