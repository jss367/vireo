"""Per-stage pipeline plan for the Pipeline page UI.

Given the current UI selections (collection, models, labels, variants, skip
flags, exclude IDs), return per-stage state + summary so the page renders
accurate "Will run / Will skip / Already done" pills.

This module is the truth source for the user's transparency contract
documented in CORE_PHILOSOPHY.md ("Show the user what's happening / No
black boxes"). The plan must match what the actual pipeline job would do
for the same inputs — pills/summaries derive from the same gates the
stages use, never from coarser proxies like "any prior data exists".
"""

import logging
import math
import os
import platform
import subprocess
from dataclasses import dataclass, field
from functools import cache

from config import config_value
from services import detection_store, pipeline_scope, stage_counts, subject_masks, workspace_config, workspace_folders

log = logging.getLogger(__name__)


@dataclass
class PipelinePlanParams:
    collection_id: int | None = None
    # Explicit photo-id scope. The Process page's folder scope resolves
    # folder_ids to their workspace subtrees' photos at the API layer
    # (mirroring /api/jobs/pipeline) and passes the ids here so every
    # per-stage real-status query runs over exactly the photos a
    # folder-scoped run would process — never whole-workspace proxies.
    photo_ids: list | None = None
    exclude_photo_ids: list = field(default_factory=list)
    skip_classify: bool = False
    raw_subject_analysis: bool = False
    skip_extract_masks: bool = False
    skip_eye_keypoints: bool = False
    skip_regroup: bool = False
    # Per-run override for the config-gated eye-detect setting. Mirrors
    # ``PipelineParams.eye_detect_override``: None defers to the library-
    # effective ``pipeline.eye_detect_enabled``; a bool wins in both
    # directions. The Process page sends this alongside the Eye Keypoints
    # checkbox state so the plan pill is honest — without it, an opt-in
    # against a default-off workspace would still show
    # "Will skip — Disabled in config" even though the actual job would run.
    eye_detect_override: bool | None = None
    model_ids: list = field(default_factory=list)
    labels_files: list = field(default_factory=list)
    reclassify: bool = False
    # Absolute file paths for an "import" / "new_images" run — i.e. the
    # files the user is about to ingest into the library.
    # compute_plan splits these into already-known photo_ids (used as the
    # per-stage scope, so the existing real-status queries apply) and a
    # count of genuinely new files. New files are treated as fresh work
    # for every per-photo stage, which is the only honest answer when
    # the next pipeline run *will* process them — replacing the old
    # behavior of describing the whole library's state, which
    # made an import into a non-empty workspace render as "Already done".
    #
    # ``None`` = field not provided (whole-library scope, the existing
    # behaviour for non-import modes). ``[]`` = import mode with every
    # preview file deselected — a genuine no-op run, which must NOT fall
    # back to whole-library scope (that would re-introduce the very
    # misleading "Already done" pills this code exists to prevent).
    source_paths: list | None = None
    # Paths in ``source_paths`` that the import job will skip via the
    # ``file_hash`` global-dedup gate (copy mode + ``skip_duplicates=True``).
    # ``ingest()`` dedupes by hash, not by source path: a file whose hash
    # already exists at *some* path in the photos table is skipped, even
    # though the source path itself is unknown. Without this list, those
    # files would land in ``new_count`` (their source path doesn't match
    # any photo row), inflating Scan/Classify/Extract estimates for a run
    # that will actually skip them. The frontend already pre-computes
    # hash duplicates via /api/import/check-duplicates and passes the
    # matched source paths back — we use that result instead of re-hashing
    # at plan time, since hashing thousands of files synchronously inside
    # a plan request would block the UI on every settings change.
    hash_duplicate_paths: list | None = None
    # True when the import run stages files on local disk first (copy mode
    # with the "Use local disk while processing" toggle on). This changes
    # what the post-ingest scan walks — the local staging root instead of
    # the real destination — which is why _import_without_new_files() is
    # only safe to assert in this mode (see its docstring).
    local_processing: bool = False
    # Optional API override for the preview tier. Normal pipeline runs leave
    # this unset so the previews substage uses the effective library
    # preview_max_size setting. Explicit 0 means "serve originals"; the
    # previews substage no-ops.
    preview_max_size: int | None = None
    # Distinguishes the identify preset's species-only review path from a
    # generic ``skip_regroup=True`` run. When ``"species"`` the Group stage
    # is NOT skipped — the run enters ``regroup_stage``'s species branch and
    # writes species-review results to ``pipeline_results_ws*.json``. The
    # plan must reflect that work honestly instead of the "Disabled" pill
    # ``skip_regroup=True`` normally implies. Populated by
    # /api/pipeline/plan from the ``strategy`` (or explicit ``review_mode``)
    # in the request body — the same expansion ``/api/jobs/pipeline`` runs.
    review_mode: str | None = None


def _plural(n, s="s"):
    return s if n != 1 else ""


def _classify_would_run_after_auto_skip(params):
    """Mirror ``services.pipeline_launch.apply_no_model_auto_skip`` at plan time.

    ``/api/jobs/pipeline`` flips ``skip_classify`` (and by the same rule
    ``skip_regroup``) to True when the caller didn't already disable
    classify AND no downloaded/active model is available. The plan must
    apply the same degradation before promising downstream work — in
    particular the identify preset's species-review branch of
    ``_regroup_plan``, which returns ``will-run`` solely from
    ``review_mode="species"`` and would otherwise advertise
    "Will prepare species review" for a job that will only show the
    no-model warning and skip regroup.

    Returns True when classify would actually run at job time.
    """
    if params.skip_classify:
        return False
    from models import get_active_model, get_models

    requested_ids = list(params.model_ids or [])
    if requested_ids:
        by_id = {m["id"]: m for m in get_models()}
        return all(
            by_id.get(mid, {}).get("downloaded") for mid in requested_ids
        )
    return get_active_model() is not None


def _resolve_models(model_ids):
    """Resolve UI model_ids to the (id, name, model_str, model_type) entries
    written into classifier_runs. Unknown ids are dropped — the plan reflects
    what the classify job would actually run, and the job ignores them.
    """
    from models import get_active_model, get_models

    if not model_ids:
        active = get_active_model()
        model_ids = [active["id"]] if active else []

    by_id = {m["id"]: m for m in get_models()}
    out = []
    for mid in model_ids:
        m = by_id.get(mid)
        if not m:
            continue
        out.append({
            "id": mid,
            "name": m.get("name") or mid,
            "model_str": m.get("model_str") or "",
            "model_type": m.get("model_type", "bioclip"),
            "downloaded": m.get("downloaded", False),
            # Needed by the label-free ToL check downstream so the planner
            # doesn't return a fingerprint that promises label-free
            # coverage for a model whose ToL artifacts aren't installed.
            "weights_path": m.get("weights_path"),
        })
    return out


def run_models(db, params):
    """The models a run would classify with, and the species-list fingerprint of each.

    Returns ``_resolve_models``'s entries and ``{model_id: fingerprint}``, empty
    when Classify would not run: it is off, or the app skips it for want of a
    model.
    """
    if not _classify_would_run_after_auto_skip(params):
        return [], {}
    models = _resolve_models(params.model_ids)
    labels = _resolve_labels_for_models(models, params.labels_files, db)
    return models, {model_id: entry["fingerprint"] for model_id, entry in labels.items()}


def _label_read_error(active_sets, err):
    """Name the species list(s) a failed read covered, with the error."""
    names = [
        (ls.get("name") or "").strip()
        or os.path.basename(ls.get("labels_file") or "")
        for ls in active_sets
        if os.path.exists(ls.get("labels_file") or "")
    ] or [os.path.basename(ls.get("labels_file") or "") for ls in active_sets]
    quoted = ", ".join(f'"{n}"' for n in names if n)
    noun = "species list" if len(names) == 1 else "species lists"
    detail = str(err) or type(err).__name__
    return f"Vireo could not read the {noun} {quoted} ({detail})"


def _resolve_labels_for_models(models, labels_files, db):
    """Per-model: resolve the labels list and its content fingerprint.

    Mirrors classify_job._load_labels' resolution order so the plan keys
    classifier_runs lookups by the *same* (model_name, fingerprint) pair the
    job would write. Returns: model_id -> {fingerprint, n, blocked?}.
    """
    from labels import get_active_labels, get_saved_labels, load_merged_labels
    from labels_fingerprint import TOL_SENTINEL, compute_fingerprint

    saved_by_file = {s["labels_file"]: s for s in get_saved_labels()}

    selected = False
    read_error = None

    def _load(active_sets):
        nonlocal selected, read_error
        # A selection naming only deleted files falls back rather than
        # blocking — same rule as classify_job._any_present.
        selected = any(
            os.path.exists(ls.get("labels_file", "")) for ls in active_sets
        )
        try:
            return load_merged_labels(active_sets) if active_sets else []
        except Exception as e:  # broad: label files raise a wide set; the plan names the failure and blocks Classify
            log.warning("plan: failed to load labels %s: %s", active_sets, e, exc_info=True)
            read_error = _label_read_error(active_sets, e)
            return []

    if labels_files:
        active_sets = [
            saved_by_file.get(p, {"labels_file": p}) for p in labels_files
        ]
        labels = _load(active_sets)
    else:
        ws_labels = workspace_config.classification_labels(db)
        if ws_labels is not None:
            active_sets = [
                saved_by_file.get(p, {"labels_file": p}) for p in ws_labels
            ]
            labels = _load(active_sets)
        else:
            labels = _load(get_active_labels())

    from models import tree_of_life_ready

    # A selected list that classifies nothing is not the same as no list at
    # all: classify_job refuses that run rather than falling back to Tree of
    # Life, so the plan must not promise all-species coverage the job will
    # not deliver. True whether the prompts were dropped as ambiguous or the
    # file holds none — the job refuses both.
    unusable = bool(selected and not labels)

    out = {}
    for m in models:
        if m["model_type"] == "timm":
            # timm models have an intrinsic, fixed class head. The runtime
            # computes the same sentinel by calling compute_fingerprint(None),
            # and the inventory page keys intrinsic timm coverage this way too.
            out[m["id"]] = {"fingerprint": TOL_SENTINEL, "n": 0}
        elif read_error:
            # classify_job._load_labels fails on the same read, so the
            # model is blocked; the plan says why instead of "no labels".
            out[m["id"]] = {
                "fingerprint": None, "n": 0, "blocked": True,
                "label_read_error": read_error,
            }
        elif unusable:
            out[m["id"]] = {"fingerprint": None, "n": 0, "blocked": True}
        elif not labels:
            # tree_of_life_ready (not just supports_tree_of_life) so a
            # model whose ToL artifacts are declared optional and were
            # skipped at download time is treated as blocked in
            # label-free mode instead of returning a plan the pipeline
            # will crash executing.
            if tree_of_life_ready(m["model_str"], m.get("weights_path")):
                out[m["id"]] = {"fingerprint": TOL_SENTINEL, "n": 0}
            else:
                out[m["id"]] = {"fingerprint": None, "n": 0, "blocked": True}
        else:
            out[m["id"]] = {
                "fingerprint": compute_fingerprint(labels),
                "n": len(labels),
            }
    return out


def _import_without_new_files(params, photo_ids, new_count):
    """True when import mode is active but the run brings no per-photo work.

    Every selected file is already imported (``new_count == 0``, typically
    via the hash/metadata duplicate gate) and none of the known copies fall
    into scope at the selected paths (``photo_ids`` empty — the copies live
    at other, already-cataloged paths). The per-photo stages will all
    execute over an empty set, so their "Will run" summaries must say the
    run imports 0 new photos instead of implying work is coming.

    Only asserted for local-processing imports. In plain copy mode the
    claim isn't airtight: when ingest copies nothing (everything
    deduplicated), the post-ingest scan runs with ``restrict=None`` over
    the REAL destination tree, and ``scanner.scan`` fires the photo
    callback for existing cataloged rows there — so downstream
    library-scoped stages (classify/extract/regroup) can still find
    real work among previously-unprocessed destination photos. With
    local processing on, the post-ingest scan targets the local staging
    root instead, which stays empty when every file deduplicates (ingest
    creates the staging dir but copies nothing into it), so "nothing
    to …" is genuinely true. Copy mode keeps the forward-looking
    summaries and lets Group see upstream will-run.
    """
    return (
        params.local_processing
        and params.source_paths is not None
        and new_count == 0
        and not photo_ids
    )


def _classify_plan(
    db, params, photo_ids, new_count=0, detector_confidence=0,
    pipeline_cfg=None,
):
    if params.skip_classify:
        return _classify_skip_result("Disabled — stage will be skipped"), frozenset()

    models = _resolve_models(params.model_ids)
    if not models:
        return _classify_skip_result(
            "No models selected — stage will be skipped",
        ), frozenset()

    label_resolution = _resolve_labels_for_models(models, params.labels_files, db)

    plan = _ClassifyPlan(
        db, params, photo_ids, new_count, detector_confidence,
        pipeline_cfg or {}, models, label_resolution,
        _stand_in_checker(models, params.labels_files, db),
    )
    plan.resolve_scope()
    plan.count_targets()

    # Every selected model is blocked on missing labels and can't run
    # label-free (Tree of Life). The classify stage cannot do any work for
    # ANY scope — including a fresh import with no detections cached yet, so
    # this must run BEFORE the total_dets == 0 early-return below. Surface a
    # distinct "blocked" state (not "will-run") so the UI can gate Start and
    # point the user at Settings > Labels, rather than letting the job crash
    # mid-pipeline at classify_job._load_labels (which is exactly the
    # fresh-install failure this guards against).
    if plan.unblocked_count == 0:
        return plan.name_label_read_error(plan.all_models_blocked_result()), frozenset()

    plan.count_stale()

    if plan.classifiable_units == 0:
        result = plan.name_label_read_error(plan.no_targets_result())
    else:
        plan.count_pending()
        if plan.blocked:
            return plan.name_label_read_error(plan.some_models_blocked_result()), frozenset()
        result = plan.nothing_pending_result() if plan.pending_total == 0 else plan.will_classify_result()

    if result["state"] == "blocked":
        return result, frozenset()

    if photo_ids is not None and params.source_paths is None:
        # The Process ETA includes the detector pre-pass even if all previously
        # discovered targets already have classifications.
        missing = set(plan.scope_ids)
        if not params.reclassify:
            missing.difference_update(plan.current_detector_photo_ids)
        result["detail"]["detector_pending"] = len(db.photos.filter_out_wildlife_excluded(missing))
    result, redetected = plan.with_redetection(result)
    return plan.with_faint_check(plan.with_candidate_check(result)), redetected


def _stand_in_checker(models, labels_files, db):
    """The model a run of ``models`` borrows for the person/vehicle check.

    ``(model, labels_fingerprint)``, or None when a selected model runs the
    check itself or no installed embedding model can use the run's species
    list. Follows ``classify_job.candidate_checker``, which the run obeys:
    the installed built-in embedding models newest first, taking the first
    whose labels resolve.
    """
    from classify_job import candidate_checker

    candidates = candidate_checker.stand_in_candidates(models)
    if not candidates:
        return None
    resolution = _resolve_labels_for_models(candidates, labels_files, db)
    for model in candidates:
        info = resolution[model["id"]]
        if not info.get("blocked"):
            return model, info["fingerprint"]
    return None


def _classify_skip_result(summary):
    """The "will-skip" plan for a classify stage that won't start."""
    return {
        "state": "will-skip",
        "summary": summary,
        "detail": {
            "pending": 0, "eligible": 0,
            "stale": 0, "fingerprint_outdated": False,
        },
    }


def _detector_runtime():
    """The installed MegaDetector runtime the detect stage compares runs to, or None."""
    try:
        from computation_cache import megadetector_runtime_fingerprint

        return megadetector_runtime_fingerprint()
    except (OSError, ValueError):
        return None


def _redetect_reason(count):
    """Why detection runs again on ``count`` photos that were already detected."""
    return (
        f"the camera focus point, the file or the detector changed since "
        f"{'it was' if count == 1 else 'they were'} detected"
    )


class _ClassifyPlan:
    """Scope, target counts and per-model tallies for one classify plan."""

    def __init__(
        self, db, params, photo_ids, new_count, detector_confidence,
        pipeline_cfg, models, label_resolution, stand_in=None,
    ):
        self.db = db
        self.params = params
        self.photo_ids = photo_ids
        self.new_count = new_count
        self.detector_confidence = detector_confidence
        self.pipeline_cfg = pipeline_cfg
        self.models = models
        self.label_resolution = label_resolution
        # ``_stand_in_checker``'s answer: the model borrowed for the
        # person/vehicle check and its label set, or None.
        self.stand_in = stand_in

    # -- scope and targets -------------------------------------------

    def resolve_scope(self):
        """Resolve the photo scope, current detector runs and weak rescues."""
        db = self.db
        pipeline_cfg = self.pipeline_cfg
        self.scope_ids = (
            list(db.photos.get_ids())
            if self.photo_ids is None else list(self.photo_ids)
        )
        self.detector_runtime = _detector_runtime()
        self.current_detector_photo_ids = db.model_runs.get_detector_run_photo_ids(
            "megadetector-v6",
            runtime_fingerprint=self.detector_runtime,
        )
        self._count_redetection()
        self._count_frame_checks()
        # A photo detected again gets new targets, so the ones it has now are
        # neither work to do nor work done.
        self.target_ids = self.photo_ids
        if self.redetect_ids:
            self.target_ids = [pid for pid in self.scope_ids if pid not in self.redetect_ids]
        self.contextual_weak_ids = set()
        self.weak_detection_confidence = config_value(pipeline_cfg, "weak_detection_confidence", section="pipeline")
        if (
            pipeline_cfg.get("weak_detection_rescue_enabled", True)
            and self.weak_detection_confidence < self.detector_confidence
        ):
            from weak_detections import contextual_weak_photo_ids

            scoped_photos = db.photos.get_by_ids(self.scope_ids)
            raw_mdv6_detections = detection_store.get_detections_for_photos(
                db, self.scope_ids,
                min_conf=self.weak_detection_confidence,
                detector_model="megadetector-v6",
            )
            self.contextual_weak_ids = contextual_weak_photo_ids(
                scoped_photos.values(),
                raw_mdv6_detections,
                detector_confidence=self.detector_confidence,
                weak_confidence=self.weak_detection_confidence,
                max_gap=config_value(pipeline_cfg, "burst_time_gap", section="pipeline"),
            ) - self.redetect_ids

    def count_targets(self):
        """Count the classifiable units and the runnable models' pairs."""
        db = self.db
        det_counts = stage_counts.count_real_detections_in_scope(
            db, self.target_ids, min_conf=self.detector_confidence,
        )
        weak_det_counts = stage_counts.count_primary_detections_in_scope(
            db, self.contextual_weak_ids, min_conf=self.weak_detection_confidence,
        )
        self.total_dets = (
            det_counts["total_dets"] + weak_det_counts["total_dets"]
        )
        self.photos_with_dets = (
            det_counts["photos_with_dets"]
            + weak_det_counts["photos_with_dets"]
        )
        # ``detector_confidence`` mirrors the pipeline's runtime fallback gate
        # so photos whose only MegaDetector rows are below the classification
        # floor are counted as fallback candidates. Without it the plan would
        # ignore noise-only photos even though classify_stage sends them
        # through the full-image fallback.
        self.fallback_photo_ids = (
            set(self.scope_ids) - self.contextual_weak_ids - self.redetect_ids
        ) & self.current_detector_photo_ids
        self.full_image_fallbacks = stage_counts.count_full_image_fallback_photos(
            db, self.fallback_photo_ids, min_conf=self.detector_confidence,
        )
        self.unblocked_count = sum(
            1 for m in self.models
            if not self.label_resolution[m["id"]].get("blocked")
        )
        self.check_scope = db.photos.filter_out_wildlife_excluded(sorted(self.fallback_photo_ids))
        self._count_candidate_regions()
        self.classifiable_units = (
            self.total_dets + self.full_image_fallbacks + self.candidate_regions
        )
        self.eligible = self.classifiable_units * self.unblocked_count

    def _count_candidate_regions(self):
        """Count person/vehicle regions classification examines as possible animals.

        On a photo without a localized animal or with a stronger focus match, each runnable embedding model
        examines the strongest person/vehicle region once per label set
        before it picks targets (``classify_job.candidate_subjects``). A
        region one of them keeps becomes an ordinary animal target for every
        model that runs after it, a timm model included. So a region is a
        target for every runnable model, pending for an embedding model
        until that model has examined it, and pending for any other model
        while some embedding model still has to.

        A run of timm models alone borrows an embedding model for the check
        (``self.stand_in``), which then counts as the one examiner.
        """
        examining = [
            m for m in self.models
            if m.get("model_type") != "timm"
            and not self.label_resolution[m["id"]].get("blocked")
        ]
        self.candidate_regions = 0
        self.pending_candidates = {}
        self.unsettled_candidates = set()
        self.stand_in_pending = set()
        if not examining and self.stand_in is not None:
            model, fingerprint = self.stand_in
            self.stand_in_pending = stage_counts.candidate_subject_ids(
                self.db, self.check_scope, self.detector_confidence,
                classifier_model=model["name"], labels_fingerprint=fingerprint,
            )
            self.unsettled_candidates = set(self.stand_in_pending)
        if not examining and self.stand_in is None:
            return
        self.candidate_regions = len(stage_counts.candidate_subject_ids(
            self.db, self.check_scope, self.detector_confidence,
        ))
        for m in examining:
            pending = stage_counts.candidate_subject_ids(
                self.db, self.check_scope, self.detector_confidence,
                classifier_model=m["name"],
                labels_fingerprint=self.label_resolution[m["id"]]["fingerprint"],
            )
            self.pending_candidates[m["id"]] = pending
            self.unsettled_candidates |= pending

    def _count_over_targets(
        self, count_dets, count_primary, count_full_image, model_name, fp,
    ):
        """Sum one model's count over detections, weak rescues and fallbacks."""
        n = count_dets(
            self.db,
            classifier_model=model_name,
            labels_fingerprint=fp,
            photo_ids=self.target_ids,
            min_conf=self.detector_confidence,
        )
        n += count_primary(
            self.db,
            classifier_model=model_name,
            labels_fingerprint=fp,
            photo_ids=self.contextual_weak_ids,
            min_conf=self.weak_detection_confidence,
        )
        n += count_full_image(
            self.db,
            classifier_model=model_name,
            labels_fingerprint=fp,
            photo_ids=self.fallback_photo_ids,
            min_conf=self.detector_confidence,
        )
        return n

    # -- per-model tallies -------------------------------------------

    def count_stale(self):
        """Count cached classifications made under a different label set."""
        params = self.params
        self.stale_total = 0
        if self.classifiable_units > 0 and not (params.reclassify or params.raw_subject_analysis):
            for m in self.models:
                info = self.label_resolution[m["id"]]
                if info.get("blocked"):
                    continue
                self.stale_total += self._count_over_targets(
                    stage_counts.count_classify_stale,
                    stage_counts.count_primary_classify_stale,
                    stage_counts.count_full_image_classify_stale,
                    m["name"], info["fingerprint"],
                )
        # Reclassify is a user override, not a settings-change signal.
        self.fingerprint_outdated = self.stale_total > 0 and not (params.reclassify or params.raw_subject_analysis)
        self.fingerprint_reason = (
            "label_set_changed" if self.fingerprint_outdated else None
        )

    def count_pending(self):
        """Count each runnable model's pending pairs; collect blocked models."""
        params = self.params
        self.blocked = []
        self.pending_per_model = {}
        self.pending_total = 0
        for m in self.models:
            info = self.label_resolution[m["id"]]
            if info.get("blocked"):
                self.blocked.append(m["name"])
                continue
            if params.reclassify or params.raw_subject_analysis:
                pending = self.classifiable_units
            else:
                pending = self._count_over_targets(
                    stage_counts.count_classify_pending_pairs,
                    stage_counts.count_primary_classify_pending_pairs,
                    stage_counts.count_full_image_classify_pending_pairs,
                    m["name"], info["fingerprint"],
                )
                pending += len(self.pending_candidates.get(
                    m["id"], self.unsettled_candidates,
                ))
            if pending:
                self.pending_per_model[m["name"]] = pending
                self.pending_total += pending

    # -- results -----------------------------------------------------

    def _count_redetection(self):
        """Find the detected photos the detect stage will run on again.

        ``redetect_count`` photos have prior detector output the stage cannot reuse.
        ``redetect_unconfirmed`` more have one it reuses only if the detector
        that made it is the one this run installs: with no detector installed
        the stage downloads one as soon as any photo needs detecting, and
        then keeps only the runs of that detector, legacy runs and reviewed
        runs. ``redetect_ids`` holds both. A Re-classify detects everything
        again and says so itself, and the stage never detects a photo marked
        not wildlife.
        """
        self.redetect_count = 0
        self.redetect_unconfirmed = 0
        self.redetect_ids = set()
        if self.params.reclassify or self.params.raw_subject_analysis:
            return
        model_runs = self.db.model_runs
        scope = set(self.db.photos.filter_out_wildlife_excluded(self.scope_ids))
        runtimes = model_runs.detector_run_runtimes("megadetector-v6", scope)
        missing_runs = self.db.detections.photo_ids_with_detections(scope - runtimes.keys(), "megadetector-v6")
        self.has_missing_runs = bool(missing_runs)
        self.redetect_ids = (runtimes.keys() - self.current_detector_photo_ids) | missing_runs
        self.redetect_count = len(self.redetect_ids)
        needs_detector = self.new_count > 0 or bool(scope - self.current_detector_photo_ids)
        if self.detector_runtime is not None or not needs_detector:
            return
        bound_to_detector = {
            pid for pid, runtime in runtimes.items()
            if runtime != "legacy" and pid not in self.redetect_ids
        }
        unconfirmed = bound_to_detector - model_runs.pinned_detector_photo_ids(
            bound_to_detector, "megadetector-v6",
        )
        self.redetect_unconfirmed = len(unconfirmed)
        self.redetect_ids |= unconfirmed

    def _count_frame_checks(self):
        """Count the detected photos the detect stage still checks for a blank frame.

        A reused detector run that found nothing and carries no blank-frame
        check (``blank_frame.py``) gets one: the stage decodes the photo once,
        without the model. A photo detected again is checked by that
        detection, so it is not counted here.
        """
        self.frame_check_count = 0
        if self.params.reclassify:
            return
        reused = (set(self.scope_ids) & self.current_detector_photo_ids) - self.redetect_ids
        unchecked = self.db.model_runs.unchecked_empty_frame_ids(reused)
        self.frame_check_count = len(self.db.photos.filter_out_wildlife_excluded(sorted(unchecked)))

    def name_frame_checks(self, result):
        """Say that the detect stage checks photos with no detection for blank frames.

        The checks decode each of those photos, so a plan that called the
        stage done would describe a run that does less than this one. Each
        check is one unit of ``pending`` and
        ``eligible``; ``detail.blank_frame_checks`` is how many there are.
        """
        count = self.frame_check_count
        detail = result["detail"]
        detail["blank_frame_checks"] = count
        if not count:
            return result
        photos = f"{count} photo{_plural(count)}"
        if result["state"] == "done-prior":
            result["state"] = "will-run"
            result["summary"] = (
                f"Will check {photos} with no detection for blank frames ({result['summary']})"
            )
        else:
            result["summary"] += f" + {photos} with no detection to check for blank frames"
        detail["pending"] = detail.get("pending", 0) + count
        detail["eligible"] = detail.get("eligible", 0) + count
        return result

    def with_redetection(self, result):
        """``result`` naming the photos detected again, and those photos for Extract.

        The photos reach Extract only when Classify will run on them.
        """
        result = self.name_frame_checks(self.name_redetection(result))
        if self.params.reclassify and result["state"] == "will-run":
            return result, frozenset(self.db.photos.filter_out_wildlife_excluded(self.scope_ids))
        return result, frozenset(self.redetect_ids if result["state"] == "will-run" else ())

    def name_redetection(self, result):
        """Say that detection runs again on photos that were already detected.

        Their classifications and masks are remade from the new detection, so
        a plan that counted them as done would describe a run that does more.
        Their present targets are left out of every other count, so each is
        one unit of ``pending`` and ``eligible``, as a new photo is.
        ``detail.redetect`` is the photos known to be detected again and
        ``detail.redetect_max`` the most there can be.
        """
        most = len(self.redetect_ids)
        detail = result["detail"]
        detail["redetect"] = self.redetect_count
        detail["redetect_max"] = most
        if not most:
            return result
        photos = f"{'up to ' if self.redetect_unconfirmed else ''}{most} photo{_plural(most)}"
        reason = (
            "the catalog lacks a reusable detector record for earlier detections"
            if self.has_missing_runs else _redetect_reason(most)
        )
        if self.redetect_unconfirmed:
            reason += (
                ". MegaDetector is not installed, and the version this run "
                "downloads decides how many earlier detections it reuses"
            )
        again = f"Will detect {photos} again and classify what it finds, because {reason}"
        every_other_photo_is_detected = (
            set(self.scope_ids) - self.redetect_ids <= self.current_detector_photo_ids
        )
        if result["state"] == "done-prior":
            result["state"] = "will-run"
            result["summary"] = f"{again} ({result['summary']})"
        elif self.classifiable_units == 0 and self.new_count == 0 and every_other_photo_is_detected:
            result["summary"] = again
        else:
            result["summary"] += f" + {photos} to detect again, because {reason}"
        detail["pending"] = detail.get("pending", 0) + most
        detail["eligible"] = detail.get("eligible", 0) + most
        return result

    def with_faint_check(self, result):
        """Count the extra iNat21 checks even when whole-frame results are cached."""
        from faint_regions import INAT21_ID

        if not self.pipeline_cfg.get("check_faint_regions", True):
            return result
        model = next((m for m in self.models if m["id"] == INAT21_ID), None)
        examiner = None
        if model and not (self.params.reclassify or self.params.raw_subject_analysis):
            examiner = (model["name"], self.label_resolution[model["id"]]["fingerprint"])
        scope = self.check_scope
        count = len(self.db.candidate_subjects.faint_regions(
            scope, self.detector_confidence, examiner=examiner,
        ))
        if not count:
            return result
        detail = result["detail"]
        if model is None:
            result["summary"] += ". Faint regions will not be checked without iNat21."
            return result
        counts = self.db.detections.subject_group_counts(scope, self.detector_confidence)
        no_subject = counts["nothing_detected"] + counts["person_or_vehicle_only"]
        detail["faint_regions"] = count
        detail["without_subject"] = no_subject
        detail["pending"] = detail.get("pending", 0) + count
        detail["eligible"] = detail.get("eligible", 0) + count
        per_model = detail.setdefault("per_model", {})
        per_model[model["name"]] = per_model.get(model["name"], 0) + count
        message = f"iNat21 will check the strongest faint region on {count:,} photo{_plural(count)}."
        if no_subject:
            message += f" {no_subject:,} photo{_plural(no_subject)} without a subject."
        if result["state"] == "done-prior":
            result["state"] = "will-run"
            result["summary"] = message
        else:
            result["summary"] += ". " + message
        return result

    def with_candidate_check(self, result):
        """Say that the run loads a second model for the person/vehicle check.

        A run of timm models alone borrows an installed embedding model to
        examine photos where the detector found only a person or vehicle.
        ``detail.candidate_check`` names it with the photos known to be
        waiting; ``after_detection`` is true when detection still has
        photos to read, so more can turn up than the plan can count.
        Nothing is said when the model has nothing to examine: the run does
        not load it then.
        """
        if "detail" not in result:
            return result
        recheck = self.params.reclassify or self.params.raw_subject_analysis
        photos = self.candidate_regions if recheck else len(self.unsettled_candidates)
        if self.stand_in is None:
            if photos and result["state"] == "will-run":
                result["summary"] += f". Will check person or vehicle regions on {photos:,} photo{_plural(photos)}"
            return result
        name = self.stand_in[0]["name"]
        detecting = bool(
            self.params.reclassify
            or self.new_count
            or self.redetect_ids
            or set(self.scope_ids) - self.current_detector_photo_ids
        )
        result["detail"]["candidate_check"] = {
            "model": name, "photos": photos, "after_detection": detecting,
        }
        if result["state"] != "will-run":
            return result
        if photos:
            result["summary"] += (
                f". Will load {name} first to check person or vehicle regions on {photos} photo{_plural(photos)}"
            )
        elif detecting:
            result["summary"] += (
                f". Will load {name} if detection finds a person or vehicle region to check"
            )
        return result

    def name_label_read_error(self, result):
        """Say a blocked Classify could not read its species list.

        The other blocked summaries tell the user to download a list, which
        is wrong when the list they picked is on disk but unreadable.
        """
        if result.get("state") != "blocked":
            return result
        error = next(
            (info["label_read_error"] for info in self.label_resolution.values()
             if info.get("label_read_error")),
            None,
        )
        if not error:
            return result
        result["summary"] = (
            f"Blocked — {error}. Fix the file or pick another list in "
            "Settings › Labels, or turn Classify off."
        )
        result["detail"]["label_read_error"] = error
        return result

    def all_models_blocked_result(self):
        blocked_all = [m["name"] for m in self.models]
        return {
            "state": "blocked",
            "summary": (
                "Blocked — download a species list (Settings › Labels) "
                f"for: {', '.join(blocked_all)}"
            ),
            "detail": {
                "blocked_models": blocked_all,
                "pending": 0,
                "eligible": 0,
                "stale": 0,
                "fingerprint_outdated": False,
            },
        }

    def no_targets_result(self):
        """Plan for a scope with no classifiable targets cached yet."""
        models = self.models
        new_count = self.new_count
        # Mixed shape with no detections cached yet: some selected models
        # can run (label-free, or have labels) and others are blocked on
        # missing labels. The earlier unblocked_count==0 guard doesn't fire
        # here because at least one model is runnable, but classify_job
        # iterates every selected model and the blocked ones will fail at
        # _load_labels once MegaDetector creates detections. Emit "blocked"
        # (gates Start) instead of "will-run" with no blocked_models, so
        # the user fixes labels or deselects the blocked model before
        # launching — same failure this PR is meant to prevent.
        blocked_now = [
            m["name"] for m in models
            if self.label_resolution[m["id"]].get("blocked")
        ]
        if blocked_now:
            return {
                "state": "blocked",
                "summary": (
                    f"Blocked — {len(blocked_now)} model"
                    f"{_plural(len(blocked_now))} need labels: "
                    f"{', '.join(blocked_now)}"
                ),
                "detail": {
                    "blocked_models": blocked_now,
                    "total_dets": 0,
                    "photos_with_dets": 0,
                    "full_image_fallbacks": 0,
                    "models": [m["name"] for m in models],
                    "pending": 0,
                    "eligible": 0,
                    "new_photos": new_count,
                    "stale": self.stale_total,
                    "fingerprint_outdated": self.fingerprint_outdated,
                    "fingerprint_reason": self.fingerprint_reason,
                },
            }
        if (
            self.scope_ids
            and set(self.scope_ids).issubset(self.current_detector_photo_ids)
            and new_count == 0
        ):
            return {
                "state": "done-prior",
                "summary": "Nothing to classify — no animal targets found",
                "detail": {
                    "total_dets": 0,
                    "photos_with_dets": 0,
                    "full_image_fallbacks": 0,
                    "models": [m["name"] for m in models],
                    "pending": 0,
                    "eligible": 0,
                    "new_photos": 0,
                    "stale": self.stale_total,
                    "fingerprint_outdated": self.fingerprint_outdated,
                    "fingerprint_reason": self.fingerprint_reason,
                },
            }
        import_no_new = _import_without_new_files(
            self.params, self.photo_ids, new_count,
        )
        if new_count > 0:
            summary = (
                f"Will run — {new_count} new photo{_plural(new_count)} "
                f"to detect & classify (MegaDetector runs first)"
            )
        elif import_no_new:
            # All-duplicates import: MegaDetector will get 0 photos, so
            # "will run first" would falsely promise detection work.
            summary = (
                "Will run — 0 new photos to import, nothing to "
                "detect or classify"
            )
        else:
            summary = (
                "Will run — no detections cached yet "
                "(MegaDetector will run first)"
            )
        return {
            "state": "will-run",
            "summary": summary,
            "detail": {
                "total_dets": 0,
                "photos_with_dets": 0,
                "full_image_fallbacks": 0,
                "models": [m["name"] for m in models],
                "pending": new_count,
                "eligible": new_count,
                "new_photos": new_count,
                "stale": self.stale_total,
                "fingerprint_outdated": self.fingerprint_outdated,
                "fingerprint_reason": self.fingerprint_reason,
                "import_no_new": import_no_new,
            },
        }

    def some_models_blocked_result(self):
        """Plan when any selected model is blocked on missing labels.

        Any selected model that's blocked on missing labels prevents
        launching the stage: pipeline_job.classify_stage iterates every
        selected resolved spec, and the blocked model fails at
        classify_job._load_labels. Emit "blocked" (gates Start) whether or
        not the other unblocked models have pending work — returning
        "will-run" in the mixed pending case left Start enabled and let the
        missing-labels failure through on launch. The user fixes labels or
        deselects the blocked model before the rest can run. eligible=0
        (not eligible>0 with pending=0, which would render "Resume (0
        left)" against a stage that's actually blocked).
        """
        blocked = self.blocked
        return {
            "state": "blocked",
            "summary": (
                f"Blocked — {len(blocked)} model{_plural(len(blocked))} "
                f"need labels: {', '.join(blocked)}"
            ),
            "detail": {
                "blocked_models": blocked,
                "pending": 0,
                "eligible": 0,
                "stale": self.stale_total,
                "fingerprint_outdated": self.fingerprint_outdated,
                "fingerprint_reason": self.fingerprint_reason,
            },
        }

    def nothing_pending_result(self):
        """Plan when every existing target is already classified."""
        models = self.models
        new_count = self.new_count
        classifiable_units = self.classifiable_units
        if new_count > 0:
            # Existing scope is fully classified, but the import will pull
            # in N new photos that need detector + classify. Honest answer
            # is "will run", not "Already done".
            return {
                "state": "will-run",
                "summary": (
                    f"Will run on {new_count} new "
                    f"photo{_plural(new_count)} "
                    f"({classifiable_units} existing target"
                    f"{_plural(classifiable_units)} already classified)"
                ),
                "detail": {
                    "total_dets": self.total_dets,
                    "photos_with_dets": self.photos_with_dets,
                    "full_image_fallbacks": self.full_image_fallbacks,
                    "models": [m["name"] for m in models],
                    "pending": new_count,
                    "eligible": self.eligible + new_count,
                    "new_photos": new_count,
                    "stale": self.stale_total,
                    "fingerprint_outdated": self.fingerprint_outdated,
                    "fingerprint_reason": self.fingerprint_reason,
                },
            }
        return {
            "state": "done-prior",
            "summary": (
                f"Already classified — {classifiable_units} "
                f"target{_plural(classifiable_units)} across "
                f"{len(models)} model{_plural(len(models))}"
            ),
            "detail": {
                "total_dets": self.total_dets,
                "photos_with_dets": self.photos_with_dets,
                "full_image_fallbacks": self.full_image_fallbacks,
                "models": [m["name"] for m in models],
                "pending": 0,
                "eligible": self.eligible,
                "stale": self.stale_total,
                "fingerprint_outdated": self.fingerprint_outdated,
                "fingerprint_reason": self.fingerprint_reason,
            },
        }

    def will_classify_result(self):
        """Plan when existing targets still have pending pairs."""
        params = self.params
        new_count = self.new_count
        pending_total = self.pending_total
        classifiable_units = self.classifiable_units
        if params.reclassify or params.raw_subject_analysis:
            summary = (
                f"Re-classify — {pending_total} "
                f"target-model pair{_plural(pending_total)} "
                f"({classifiable_units} target{_plural(classifiable_units)} × "
                f"{len(self.models)} model{_plural(len(self.models))})"
            )
        else:
            breakdown = ", ".join(
                f"{n} for {name}" for name, n in self.pending_per_model.items()
            )
            if self.fingerprint_outdated:
                summary = (
                    f"Current label set differs from cached classifications — "
                    f"will classify {pending_total} "
                    f"pair{_plural(pending_total)} ({breakdown})"
                )
            else:
                summary = (
                    f"Will classify {pending_total} new "
                    f"pair{_plural(pending_total)} ({breakdown})"
                )
        if new_count > 0:
            # Mixed scope: some existing detections still to classify *and*
            # N new photos coming in (each will get its own detections + class).
            summary += (
                f" + {new_count} new photo{_plural(new_count)} "
                f"to detect & classify"
            )
        detail = {
            "pending_pairs": pending_total,
            "per_model": self.pending_per_model,
            "total_dets": self.total_dets,
            "photos_with_dets": self.photos_with_dets,
            "full_image_fallbacks": self.full_image_fallbacks,
            "pending": pending_total + new_count,
            "eligible": self.eligible + new_count,
            "stale": self.stale_total,
            "fingerprint_outdated": self.fingerprint_outdated,
            "fingerprint_reason": self.fingerprint_reason,
        }
        if new_count > 0:
            detail["new_photos"] = new_count
        return {"state": "will-run", "summary": summary, "detail": detail}


def _extract_no_eligible_plan(params, photo_ids, new_count):
    """Extract plan when no photo in scope has detections to mask yet."""
    # Without imports: classify hasn't run yet, no photos eligible —
    # the pill renders "Will run" with no count, which is honest.
    # With imports: bound the count by new_count so the pill says
    # "Will run (N)" reflecting at least N about-to-be-imported photos.
    # (Some new photos may turn out to have no detections, so this is
    # an upper bound on extract work, not an exact promise.)
    if new_count > 0:
        return {
            "state": "will-run",
            "summary": (
                f"Will run after classify produces detections "
                f"(up to {new_count} new "
                f"photo{_plural(new_count)} pending)"
            ),
            "detail": {
                "eligible": new_count, "pending": new_count,
                "new_photos": new_count,
                "stale": 0, "fingerprint_outdated": False,
            },
        }
    import_no_new = _import_without_new_files(params, photo_ids, new_count)
    if import_no_new:
        # All-duplicates import: classify has 0 photos to produce
        # detections from, so nothing will ever become eligible here.
        summary = "Will run — 0 new photos to import, nothing to extract"
    else:
        summary = (
            "Will run after classify produces detections "
            "(no eligible photos yet)"
        )
    return {
        "state": "will-run",
        "summary": summary,
        "detail": {"eligible": 0, "pending": 0,
                   "stale": 0, "fingerprint_outdated": False,
                   "import_no_new": import_no_new},
    }


def _set_aside_note(set_aside):
    """What the stage does with masks an upgrade set aside, or ""."""
    if not set_aside:
        return ""
    if set_aside == 1:
        return (
            ". 1 of them has a mask an upgrade set aside: it is checked against "
            "the original and reused without SAM if it still matches"
        )
    return (
        f". {set_aside} of them have a mask an upgrade set aside: each is checked "
        "against the original and reused without SAM if it still matches"
    )


def _extract_summary(work, detail_pending, new_count, eligible, set_aside=0, score_pending=0, companion=0):
    """The Extract pill's text: masks to make, and kept masks to measure or score."""
    kept = []
    if detail_pending:
        kept.append(f"measure subject detail for {detail_pending} cached mask{_plural(detail_pending)}")
    if score_pending:
        kept.append(f"score {score_pending} rescued weak detection{_plural(score_pending)}")
    measure = "".join(f" and {clause}" for clause in kept)
    note = _set_aside_note(set_aside)
    action = "Will attempt mask extraction" if companion else "Will extract masks"
    if new_count > 0:
        # Up-to-N new imports will need masks once classify produces
        # detections for them. Treat them as eligible+pending so the pill
        # reflects the run's full work, not just the existing-scope stragglers.
        return (
            f"{action} for {work} existing + up to "
            f"{new_count} new photo{_plural(new_count)}{measure} "
            f"({eligible + new_count} eligible){note}"
        )
    if work == 0 and not kept:
        return f"Will check {eligible} eligible photo{_plural(eligible)}"
    if work == 0:
        return f"Will {' and '.join(kept)} ({eligible} eligible)"
    return (
        f"{action} for {work} "
        f"photo{_plural(work)}{measure} ({eligible} eligible){note}"
    )


def _extract_plan_around_redetection(db, params, photo_ids, effective_cfg, new_count, redetect_ids):
    """The Extract plan, counting each photo Classify detects again once.

    A mask belongs to the detection it was prompted with, so such a photo
    gets a new mask whether its present one is missing, stale or complete.
    It is planned as that one mask and left out of the other counts.
    """
    if not redetect_ids:
        return _extract_plan(db, params, photo_ids, effective_cfg, new_count)
    scope = db.photos.get_ids() if photo_ids is None else photo_ids
    kept = [pid for pid in scope if pid not in redetect_ids]
    return _name_redetected_masks(
        _extract_plan(db, params, kept, effective_cfg, new_count), len(redetect_ids),
    )


def _name_redetected_masks(extract, count):
    """Add to an Extract plan the masks of ``count`` photos Classify detects again."""
    if extract["state"] not in ("will-run", "done-prior"):
        return extract
    detail = extract.setdefault("detail", {})
    detail["redetect"] = count
    if "eligible" not in detail:
        # A recompute of the whole scope already covers them.
        return extract
    photos = f"up to {count} photo{_plural(count)} that Classify detects again"
    if detail["eligible"] == 0:
        extract["summary"] = f"Will make masks for {photos}"
        detail.pop("import_no_new", None)
    elif extract["state"] == "done-prior":
        extract["summary"] = f"Will make masks for {photos} ({extract['summary']})"
    else:
        extract["summary"] += f" + {photos}"
    extract["state"] = "will-run"
    detail["eligible"] += count
    detail["pending"] = detail.get("pending", 0) + count
    return extract


def _warn_companion_boxes(plan, count):
    if count:
        plan.setdefault("detail", {})["companion_boxes"] = count
        plan["summary"] += (
            f". Cannot use the subject boxes on {count:,} photo{_plural(count)} "
            "because they may come from differently cropped JPEGs. "
            "Reclassify the RAW files or draw the subjects on the originals."
        )
    return plan


def _extract_plan(db, params, photo_ids, effective_cfg, new_count=0):
    pipeline_cfg = effective_cfg.get("pipeline", {})
    if params.skip_extract_masks:
        return {
            "state": "will-skip",
            "summary": "Disabled — stage will be skipped",
        }
    sam2_variant = pipeline_cfg.get("sam2_variant")
    scope_sql, scope_params = stage_counts.staged_scope_clause(db, photo_ids)
    recompute = params.raw_subject_analysis or db.stats.has_quality_input_recipe(scope_sql, scope_params)
    from pipeline import find_mask_rescue_floors

    rescue_floors = {}
    if pipeline_cfg.get("weak_detection_rescue_enabled", True):
        photos = db.stats.mask_rescue_photos(scope_sql, scope_params)
        rescue_floors = find_mask_rescue_floors(db, photos, effective_cfg)
    min_conf = config_value(effective_cfg, "detector_confidence")
    counts = stage_counts.count_photos_pending_masks(
        db, photo_ids, min_conf=min_conf, sam2_variant=sam2_variant,
        rescue_floors=rescue_floors,
    )
    companion = counts.get("companion_boxes", 0)
    if recompute:
        summary = ("Recompute quality with per-subject RAW exposure analysis" if params.raw_subject_analysis
                   else "Recompute quality without RAW exposure correction")
        return _warn_companion_boxes({"state": "will-run", "summary": summary}, companion)
    eligible = counts["eligible"]
    pending = counts["pending"]
    stale = stage_counts.count_extract_stale(
        db, sam2_variant, photo_ids, detector_confidence=min_conf, rescue_floors=rescue_floors,
    )
    # Cached masks made before subject detail existed: kept, but measured.
    detail_pending = stage_counts.count_mask_detail_pending(
        db, sam2_variant, photo_ids, detector_confidence=min_conf, rescue_floors=rescue_floors,
    )
    # Kept masks of weak-rescued frames whose subject box has no quality score.
    score_pending = stage_counts.count_rescue_unscored(
        db, sam2_variant, photo_ids, rescue_floors=rescue_floors,
    )
    sam_warning = subject_masks.sam_variant_rerun_warning(db, sam2_variant, photo_ids)
    if eligible == 0:
        return _extract_no_eligible_plan(params, photo_ids, new_count)
    if not companion and pending == 0 and stale == 0 and detail_pending == 0 and score_pending == 0 and new_count == 0:
        return {
            "state": "done-prior",
            "summary": (
                f"Segmentation complete for all {eligible} eligible "
                f"photo{_plural(eligible)}"
            ),
            "detail": {"eligible": eligible, "pending": 0, "stale": 0,
                       "detail_pending": 0, "score_pending": 0, "fingerprint_outdated": False},
        }
    # Stale masks (stored prompt no longer matches current detection) are
    # work the stage will redo, just like photos with no mask at all.
    # Roll them into ``pending`` so the UI's pill text ("N to redo") and
    # progress bar (`(eligible - pending) / eligible`) reflect the actual
    # work — otherwise stale-only states render as "0 to redo" + 100% bar.
    # The two sets are disjoint by construction: pending includes missing or
    # incomplete selected-variant rows, while ``count_extract_stale`` requires
    # a complete active row. Without those gates, interrupted rows would land
    # in both buckets and inflate work past eligible.
    work = pending + stale
    # Pending photos whose mask an upgrade set aside: checked, and reused
    # without SAM where the mask still matches the original.
    set_aside = stage_counts.count_set_aside_masks(
        db, sam2_variant, photo_ids, detector_confidence=min_conf, rescue_floors=rescue_floors,
    )
    summary = _extract_summary(work, detail_pending, new_count, eligible, set_aside, score_pending, companion)
    if stale:
        summary += (f". {stale:,} stored mask{_plural(stale)} no longer "
                    f"match{'es' if stale == 1 else ''} the selected subject.")
    detail = {
        "eligible": eligible + new_count,
        "pending": work + detail_pending + score_pending + new_count,
        "stale": stale,
        "detail_pending": detail_pending,
        "score_pending": score_pending,
        "set_aside": set_aside,
        "fingerprint_outdated": stale > 0,
    }
    if sam_warning:
        detail["sam_variant_warning"] = sam_warning
    if new_count > 0:
        detail["new_photos"] = new_count
    return _warn_companion_boxes({"state": "will-run", "summary": summary, "detail": detail}, companion)


def _eye_keypoints_no_eligible_plan(params, photo_ids, new_count, stale):
    """Eye-keypoint plan when no photo in scope is eligible yet."""
    if new_count > 0:
        return {
            "state": "will-run",
            "summary": (
                f"Will run after upstream produces masks + species "
                f"predictions (up to {new_count} new "
                f"photo{_plural(new_count)} pending)"
            ),
            "detail": {
                "eligible": new_count,
                "pending": new_count,
                "new_photos": new_count,
                "stale": stale,
                "fingerprint_outdated": stale > 0,
            },
        }
    import_no_new = _import_without_new_files(params, photo_ids, new_count)
    if import_no_new:
        # All-duplicates import: upstream stages run over 0 photos, so
        # no masks or predictions are coming for this stage to consume.
        summary = "Will run — 0 new photos to import, nothing to process"
    else:
        summary = (
            "Will run after upstream produces masks + species "
            "predictions (no eligible photos yet)"
        )
    return {
        "state": "will-run",
        "summary": summary,
        "detail": {
            "eligible": 0,
            "pending": 0,
            "stale": stale,
            "fingerprint_outdated": stale > 0,
            "import_no_new": import_no_new,
        },
    }


def _eye_keypoints_plan(db, params, photo_ids, pipeline_cfg, new_count=0):
    if params.skip_eye_keypoints or params.skip_extract_masks:
        return {
            "state": "will-skip",
            "summary": "Disabled — stage will be skipped",
        }
    from pipeline import eye_keypoint_stage_preflight

    # Mirror ``pipeline_job``'s per-run override so the plan pill matches
    # what the job would do: without this, a Process-page opt-in against
    # a default-off workspace would still render "Will skip — Disabled in
    # config" here even though the actual run would toggle the config on
    # and execute the stage.
    if params.eye_detect_override is not None:
        pipeline_cfg = {
            **pipeline_cfg,
            "eye_detect_enabled": params.eye_detect_override,
        }
    skip_reason = eye_keypoint_stage_preflight(pipeline_cfg)
    if skip_reason is not None:
        return {
            "state": "will-skip",
            "summary": f"Will skip — {skip_reason}",
        }

    pending = len(subject_masks.list_photos_for_eye_keypoint_stage(db, photo_ids=photo_ids))
    eligible = stage_counts.count_eye_keypoint_eligible(db, photo_ids)
    stale = stage_counts.count_eye_keypoint_stale(db, photo_ids)
    processed = max(eligible - pending, 0)

    if eligible == 0:
        return _eye_keypoints_no_eligible_plan(
            params, photo_ids, new_count, stale,
        )
    if pending == 0 and new_count == 0:
        return {
            "state": "done-prior",
            "summary": (
                f"Eye keypoints present for all {eligible} eligible "
                f"photo{_plural(eligible)}"
            ),
            "detail": {
                "eligible": eligible,
                "pending": 0,
                "processed": processed,
                "stale": stale,
                "fingerprint_outdated": stale > 0,
            },
        }
    if new_count > 0:
        summary = (
            f"Will run on {pending} existing + up to {new_count} new "
            f"photo{_plural(new_count)} "
            f"({processed} of {eligible} already processed)"
        )
    else:
        summary = (
            f"Will run on {pending} photo{_plural(pending)} "
            f"({processed} of {eligible} already processed)"
        )
    detail = {
        "eligible": eligible + new_count,
        "pending": pending + new_count,
        "processed": processed,
        "stale": stale,
        "fingerprint_outdated": stale > 0,
    }
    if new_count > 0:
        detail["new_photos"] = new_count
    return {
        "state": "will-run",
        "summary": summary,
        "detail": detail,
    }


def _plan_preview_size(params, effective_cfg):
    """Preview size the run would use: API override, else library config."""
    raw_size = params.preview_max_size
    if raw_size is None:
        raw_size = config_value(effective_cfg, "preview_max_size")
    try:
        return int(raw_size or 0)
    except (TypeError, ValueError):
        return 1920


def _previews_empty_scope_plan(params, photo_ids, new_count, preview_size,
                               previews_skipped):
    """Previews plan when the scope holds no photos and none are incoming."""
    # Empty scope. The stages will run (the loop is just empty), but
    # there's nothing to count. Be honest about that — and when the
    # emptiness comes from an all-duplicates import, say so outright:
    # "no photos in scope yet" reads as "photos are coming", but this
    # run will import 0 new photos.
    import_no_new = _import_without_new_files(params, photo_ids, new_count)
    if import_no_new:
        summary = (
            "Will run — 0 new photos to import, nothing to process"
            if not previews_skipped
            else "Will run for thumbnails — 0 new photos to import, "
                 "nothing to process (previews skipped: serves "
                 "originals at full resolution)"
        )
    else:
        summary = (
            "Will run — no photos in scope yet"
            if not previews_skipped
            else "Will run for thumbnails — no photos in scope (previews "
                 "skipped: serves originals at full resolution)"
        )
    return {
        "state": "will-run",
        "summary": summary,
        "detail": {
            "eligible": 0,
            "pending": 0,
            "thumb_pending": 0,
            "preview_pending": 0,
            "preview_size": preview_size,
            "previews_skipped": previews_skipped,
            "new_photos": 0,
            "import_no_new": import_no_new,
        },
    }


def _previews_done_prior_plan(eligible, preview_size, previews_skipped):
    """Previews plan when every photo in scope has its thumbnail and preview."""
    if previews_skipped:
        summary = (
            f"Thumbnails cached for all {eligible} "
            f"photo{_plural(eligible)} (previews skipped: serves "
            f"originals at full resolution)"
        )
    else:
        summary = (
            f"All {eligible} photo{_plural(eligible)} have cached "
            f"thumbnails and {preview_size}px previews"
        )
    return {
        "state": "done-prior",
        "summary": summary,
        "detail": {
            "eligible": eligible,
            "pending": 0,
            "thumb_pending": 0,
            "preview_pending": 0,
            "preview_size": preview_size,
            "previews_skipped": previews_skipped,
            "new_photos": 0,
        },
    }


def _previews_will_run_summary(eligible, thumb_pending, preview_pending,
                              preview_size, previews_skipped, new_count):
    """Summary listing the thumbnails and previews the run will generate."""
    parts = []
    if thumb_pending > 0:
        parts.append(f"{thumb_pending} thumbnail{_plural(thumb_pending)}")
    if preview_pending > 0:
        parts.append(
            f"{preview_pending} {preview_size}px "
            f"preview{_plural(preview_pending)}"
        )
    if new_count > 0:
        # Imports add work for both substages: each new photo needs a
        # thumbnail (always) and a preview (unless skipped). Phrase as a
        # single addendum so we don't double-count "+ N new" twice.
        if previews_skipped:
            parts.append(
                f"up to {new_count} new photo{_plural(new_count)} "
                f"to thumbnail"
            )
        else:
            parts.append(
                f"up to {new_count} new photo{_plural(new_count)} "
                f"(thumbnail + preview each)"
            )

    if not parts:
        # Nothing pending in scope but we got here because new_count==0
        # was false above? Shouldn't happen — guard so a logic gap can't
        # render an empty pill summary.
        summary = (
            f"Will run — {eligible} photo{_plural(eligible)} in scope"
        )
    else:
        summary = "Will generate " + ", ".join(parts)
        if previews_skipped:
            # Make the no-op-previews case visible in the summary too. The
            # detail flag is enough for tests, but a user reading just the
            # pill+summary should also see why no previews are listed.
            summary += " (previews skipped: serves originals)"
    return summary


def _previews_plan(db, params, photo_ids, new_count, effective_cfg):
    """Combined plan entry for the Thumbnails & Previews card.

    The card aggregates two pipeline substages (thumbnails + previews) so
    one plan entry has to answer for both. The accurate signal needs the
    active preview size (a 1280px library policy is genuinely "Already
    done" while the same library at 3840px isn't), so the planner consults
    an explicit ``preview_max_size`` API override when present, otherwise
    the effective library config.

    States:
      - ``will-skip``: only when both substages no-op. Today that's
        impossible — thumbnails always runs — so we never emit this.
        ``preview_max_size=0`` skips just the previews substage; the
        thumbnails substage still has work to consider.
      - ``done-prior``: all eligible photos have a cached thumbnail and
        (if applicable) a preview at the configured size, no imports
        coming in.
      - ``will-run``: everything else, with a count of pending work.
    """
    thumb = stage_counts.count_photos_missing_thumb(db, photo_ids)
    eligible = thumb["eligible"]
    thumb_pending = thumb["pending"]

    preview_size = _plan_preview_size(params, effective_cfg)

    # preview_max_size=0 means "serve originals" — the previews substage
    # explicitly skips in pipeline_job.py:1192-1201, so don't count it
    # as work and don't surface a "X previews to generate" number.
    if preview_size == 0:
        previews_skipped = True
        preview_pending = 0
    else:
        previews_skipped = False
        prev = stage_counts.count_photos_missing_preview(db, preview_size, photo_ids)
        preview_pending = prev["pending"]

    if eligible == 0 and new_count == 0:
        return _previews_empty_scope_plan(
            params, photo_ids, new_count, preview_size, previews_skipped,
        )

    if (
        thumb_pending == 0
        and preview_pending == 0
        and new_count == 0
    ):
        return _previews_done_prior_plan(
            eligible, preview_size, previews_skipped,
        )

    summary = _previews_will_run_summary(
        eligible, thumb_pending, preview_pending, preview_size,
        previews_skipped, new_count,
    )

    thumb_pending_total = thumb_pending + new_count
    preview_pending_total = (
        preview_pending + new_count if not previews_skipped else 0
    )
    # Photo-level "pending" for the pill: a photo missing only a thumb and
    # a different photo missing only a preview each count once toward "next
    # run will touch N photos." ``max(thumb_pending, preview_pending)``
    # undercounts whenever the two missing-sets aren't strict subsets of
    # each other (e.g. one photo just had its preview evicted but kept its
    # thumb, another only ever had a thumb generated). Use the SQL union
    # for the existing-scope contribution; new imports always need both
    # substages, so they add 1 photo each regardless of substage split.
    if previews_skipped:
        existing_pending = thumb_pending
    else:
        union = stage_counts.count_photos_missing_thumb_or_preview(
            db, preview_size, photo_ids,
        )
        existing_pending = union["pending"]
    photos_pending = existing_pending + new_count
    return {
        "state": "will-run",
        "summary": summary,
        "detail": {
            "eligible": eligible + new_count,
            "pending": photos_pending,
            "thumb_pending": thumb_pending_total,
            "preview_pending": preview_pending_total,
            "preview_size": preview_size,
            "previews_skipped": previews_skipped,
            "new_photos": new_count,
        },
    }


def _regroup_skip_flag_plan(params, import_no_new):
    """Group plan when ``skip_regroup`` is set (species review or skip)."""
    # The identify preset sets ``skip_regroup=True`` but flags
    # ``review_mode="species"``, and ``regroup_stage`` (pipeline_job.py)
    # then runs the species-review pipeline and overwrites
    # ``pipeline_results_ws*.json`` with review-only output. The stage is
    # NOT actually skipped — reporting "Disabled" would lie about the
    # work the next press performs (and would let the user think the
    # existing full-Group cache survives, when in reality identify wipes
    # ``last_group_fingerprint`` and rewrites the cache).
    #
    # But ``regroup_stage``'s species branch requires classify to
    # produce/have produced species predictions, and
    # ``/api/jobs/pipeline`` auto-flips ``skip_classify=True`` (and
    # ``skip_regroup=True``) when no downloaded/active model is
    # available. Without the same gate here, the plan promises
    # "Will prepare species review" on installs with no model where
    # the job will only surface the no-model warning and skip
    # regroup.
    if (
        params.review_mode == "species"
        and not params.skip_classify
        and not import_no_new
        and _classify_would_run_after_auto_skip(params)
    ):
        return {
            "state": "will-run",
            "summary": (
                "Will prepare species review — no grouping/scoring"
            ),
            "detail": {"review_mode": "species"},
        }
    return {
        "state": "will-skip",
        "summary": "Disabled — stage will be skipped",
    }


def _regroup_cached_plan(db, params, ws_id, effective_cfg):
    """Group plan when a results cache exists and nothing upstream runs."""
    # Cache exists and nothing upstream needs to run, but check whether
    # the library's last_group_fingerprint matches the fingerprint that
    # would be produced by a fresh run with current settings. Mismatch =>
    # encounter/burst params have changed since the cache was written, so
    # the cache is stale even though it's there.
    from pipeline import compute_group_fingerprint
    current_fp = compute_group_fingerprint(effective_cfg)
    row = db.catalog_settings.get(ws_id)
    last_fp = row["last_group_fingerprint"] if row else None
    if last_fp is None:
        # Cache file exists but no fingerprint stamp. Two paths land
        # here: (1) a partial regroup wrote subset output to the
        # cache and invalidated the stamp; (2) pre-Phase-1 DBs that
        # cached results before fingerprint stamping existed.
        # Either way the cache no longer represents a fresh
        # full-workspace grouping, so report will-run.
        return {
            "state": "will-run",
            "summary": "Will re-group — cached grouping is partial or untracked",
            "detail": {
                "cache_exists": True,
                "upstream_will_run": False,
                "fingerprint_invalidated": True,
            },
        }
    if last_fp != current_fp:
        return {
            "state": "will-run",
            "summary": "Will re-group — settings changed since last run",
            "detail": {
                "cache_exists": True,
                "upstream_will_run": False,
                "fingerprint_outdated": True,
            },
        }
    # A per-run ``eye_detect_override`` that differs from the
    # workspace's own effective ``eye_detect_enabled`` will cause
    # regroup_stage to rescore with different eye behavior than the
    # cached results. ``compute_group_fingerprint`` reads only
    # encounter/burst keys — not ``eye_detect_enabled`` — so the
    # fingerprint check above cannot see the mismatch. Without this
    # signal, a default-off workspace with an existing default-off
    # grouping cache would still show Group as ``done-prior`` after
    # the Process-page Eye Keypoints checkbox toggles the override,
    # even though the job would actually rescore with eye focus on.
    # Mirror the freshness-stamp check in ``regroup_stage`` and
    # surface will-run when the per-run intent disagrees with
    # Settings.
    workspace_eye_setting = bool(
        (effective_cfg or {}).get("pipeline", {}).get(
            "eye_detect_enabled", False,
        )
    )
    if (
        params.eye_detect_override is not None
        and bool(params.eye_detect_override) != workspace_eye_setting
    ):
        return {
            "state": "will-run",
            "summary": (
                "Will re-group — eye focus setting differs for this run"
            ),
            "detail": {
                "cache_exists": True,
                "upstream_will_run": False,
                "eye_override_differs": True,
            },
        }
    return {
        "state": "done-prior",
        "summary": "Grouping cached from prior run",
        "detail": {"cache_exists": True, "upstream_will_run": False},
    }


def _regroup_plan(db, params, db_path, ws_id, upstream_will_run, effective_cfg,
                  import_no_new=False, photo_ids=None):
    # The job leaves the latest review untouched when the resolved selection
    # is empty, including when exclusions removed every selected photo.
    # Imports can collect destination photos absent from the preview scope;
    # their no-work case is handled separately by import_no_new below.
    if photo_ids is not None and not photo_ids and params.source_paths is None:
        return {
            "state": "will-skip",
            "summary": "Will skip — no photos in scope to group",
            "detail": {"photo_count": 0},
        }
    if params.skip_regroup:
        return _regroup_skip_flag_plan(params, import_no_new)
    cache_path = os.path.join(
        os.path.dirname(db_path), f"pipeline_results_ws{ws_id}.json",
    )
    cache_exists = os.path.exists(cache_path)
    if import_no_new:
        # All-duplicates local-processing import: ingest copies nothing into
        # the staging root, the post-ingest scan collects 0 photos, so the
        # job never creates a collection (collection_stage returns on
        # `if not collected_photo_ids`) and regroup_stage skips on
        # `not collection_id` (pipeline_job.py). The cache/fingerprint
        # checks below would promise a Group run the job cannot perform —
        # say the truth instead.
        return {
            "state": "will-skip",
            "summary": "Will skip — 0 new photos to import, nothing to group",
            "detail": {
                "cache_exists": cache_exists,
                "upstream_will_run": False,
                "import_no_new": True,
            },
        }
    if params.collection_id is not None or params.photo_ids is not None or params.exclude_photo_ids:
        return {
            "state": "will-run",
            "summary": "Will re-group selected photos and replace the latest review",
            "detail": {"cache_exists": cache_exists, "scoped": True},
        }
    if upstream_will_run:
        return {
            "state": "will-run",
            "summary": "Will re-group — upstream stages have new work to do",
            "detail": {"cache_exists": cache_exists, "upstream_will_run": True},
        }
    if cache_exists:
        return _regroup_cached_plan(db, params, ws_id, effective_cfg)
    return {
        "state": "will-run",
        "summary": "Will run — no cached grouping yet",
        "detail": {"cache_exists": False, "upstream_will_run": False},
    }


def _empty_import_plan():
    """Per-stage plan when import mode is active but every preview file is
    deselected.

    The per-photo stages (Classify/Extract/EyeKeypoints/Group) are genuine
    no-ops because they only operate on imported photos and the import
    set is empty. Their pill must read as "no work because you've selected
    nothing", not status derived from the library.

    Scan, however, is NOT a guaranteed no-op even with an empty selection:
    in scan-in-place mode the scanner still walks ``params.sources`` and
    only honors per-file deselection via ``skip_paths`` (so unpreviewed
    siblings still get scanned), and in copy mode the scanner walks the
    destination tree when no files were copied. Reporting "will-skip" for
    Scan would lie about substantial directory walking + hashing work the
    next run actually performs — exactly the misleading-pill failure
    CORE_PHILOSOPHY.md prohibits. So Scan reads as "will-run" with a
    summary that names the gap between selection and runtime behavior.
    """
    no_op = {
        "state": "will-skip",
        "summary": "No files selected — nothing to do",
        "detail": {"pending": 0, "eligible": 0},
    }
    return {
        "stages": {
            "Scan": {
                "state": "will-run",
                "summary": (
                    "Will scan source folder(s) — selection only filters "
                    "which files import"
                ),
                "detail": {
                    "eligible": 0, "pending": 0,
                    "new_photos": 0, "already_known": 0,
                },
            },
            "Previews": dict(no_op),
            "Classify": dict(no_op),
            "Extract": dict(no_op),
            "EyeKeypoints": dict(no_op),
            "Group": dict(no_op),
        },
        "scope": {
            "collection_id": None,
            "photo_count": 0,
            "new_count": 0,
            "known_count": 0,
        },
    }


def _scan_all_known_summary(total, hash_dup_count, unlinked_folder_count):
    """Scan summary when every file is known but the scan still links folders."""
    if hash_dup_count > 0 and unlinked_folder_count > 0:
        return (
            f"All {total} file{_plural(total)} already imported "
            f"({hash_dup_count} hash-duplicate"
            f"{_plural(hash_dup_count)}) — scan will link "
            f"{unlinked_folder_count} source "
            f"folder{_plural(unlinked_folder_count)} and walk the "
            f"import destination for any duplicate folders"
        )
    if hash_dup_count > 0:
        return (
            f"All {total} file{_plural(total)} already imported "
            f"({hash_dup_count} hash-duplicate"
            f"{_plural(hash_dup_count)}) — scan will walk the "
            f"import destination to link any duplicate folders to "
            "the library"
        )
    return (
        f"All {total} file{_plural(total)} already imported "
        f"elsewhere — scan will link {unlinked_folder_count} "
        f"folder{_plural(unlinked_folder_count)} to the library"
    )


def _scan_plan(params, new_count, known_count, unlinked_folder_count,
               hash_dup_count=0):
    """Plan entry for Scan & Import — only emitted in import / new-images modes.

    Honest answer for the user's "what will this run do" question: how many
    files will it actually ingest (creating photo rows), how many were
    already in Vireo from a prior import (no-op for those), and — when
    every file is already known — whether the scan would still mutate the
    library by linking previously-unseen folders to it.

    ``unlinked_folder_count`` is the count of distinct parent directories
    of the import set whose folder rows are not yet linked to the
    library. ``scanner.scan`` calls ``_ensure_folder`` (which auto-links
    via ``add_folder``) for every walked directory, so a non-zero value
    means scan is *not* a no-op even when ``new_count == 0`` — it will
    insert ``workspace_folders`` rows. Reporting "Already done" in that
    case would lie about user-visible state changes (the photos becoming
    visible in the library), violating CORE_PHILOSOPHY.md's
    transparency rule.

    ``hash_dup_count`` covers a copy-mode-only failure mode: even when
    ``unlinked_folder_count == 0`` for the source paths (because we
    excluded hash-dup parents from that calculation — ingest will skip
    those source files, so source folders aren't walked), the post-ingest
    scan in ``run_pipeline_job`` walks the *destination* folders that hold
    the existing copies (and walks the entire destination root if those
    copies live elsewhere). That can still link destination folders to the
    library and surface previously-unseen photos here. So we
    cannot claim "done-prior" when hash dups are in play, even if every
    other signal points to a no-op — the plan must report will-run with a
    summary that names the destination-side work the user is about to
    trigger.
    """
    total = new_count + known_count
    if new_count == 0 and unlinked_folder_count == 0 and hash_dup_count == 0:
        return {
            "state": "done-prior",
            "summary": (
                f"All {total} file{_plural(total)} already imported — "
                f"scan will be a no-op"
            ),
            "detail": {
                "eligible": total, "pending": 0,
                "new_photos": 0, "already_known": known_count,
                "unlinked_folders": 0,
                "hash_duplicates": 0,
            },
        }
    if new_count == 0:
        # All source files already known globally. Two reasons this still
        # isn't a no-op, either of which is enough to flip to will-run:
        #   - unlinked_folder_count > 0: source folder(s) not yet attached
        #     to the library, scan will link them via add_folder.
        #   - hash_dup_count > 0: copy-mode hash dedup. ingest skips the
        #     source file but the post-ingest scan walks destination
        #     folders (or the destination root) to attach any duplicate
        #     destination folders here.
        summary = _scan_all_known_summary(
            total, hash_dup_count, unlinked_folder_count,
        )
        return {
            "state": "will-run",
            "summary": summary,
            "detail": {
                "eligible": total,
                "pending": 0,
                "new_photos": 0,
                "already_known": known_count,
                "unlinked_folders": unlinked_folder_count,
                "hash_duplicates": hash_dup_count,
            },
        }
    if known_count == 0:
        summary = (
            f"Will import {new_count} new file{_plural(new_count)}"
        )
    else:
        summary = (
            f"Will import {new_count} new "
            f"file{_plural(new_count)} ({known_count} already known)"
        )
    return {
        "state": "will-run",
        "summary": summary,
        "detail": {
            "eligible": total,
            "pending": new_count,
            "new_photos": new_count,
            "already_known": known_count,
            "unlinked_folders": unlinked_folder_count,
            "hash_duplicates": hash_dup_count,
        },
    }


def _import_scope(db, params):
    """Split an import / new-images file set into scope and new work.

    Returns ``(photo_ids, new_count, known_count, unlinked_folder_count,
    hash_dup_count)`` for a non-empty ``params.source_paths``.
    """
    # Import / new-images mode. Split the file set into already-known
    # photo_ids (used as scope for real-status queries) and a count
    # of genuinely new files (fed into each stage as fresh work).
    # Deduplicate first: overlapping source roots (or a re-added folder
    # in the preview) can land the same path in source_paths twice,
    # and counting the duplicate as "new" would inflate Scan/Classify/
    # Extract estimates and could flip Scan from "done-prior" to
    # "will-run" misleadingly. dict.fromkeys preserves order so the
    # downstream queries see paths in the user's preview order.
    unique_paths = list(dict.fromkeys(params.source_paths))
    unique_path_set = set(unique_paths)
    known = db.photos.by_paths(unique_paths)
    photo_ids = set(known.values())
    known_at_path_set = set(known.keys())
    # Hash-dedup gate (copy-mode imports with skip_duplicates=True).
    # A file flagged here exists in the global photos table at a
    # different path; ingest() will skip the copy, so the next run
    # creates no new photo row for it and never touches the existing
    # one (the post-import scan walks only the destination tree).
    # Count it as "already known", not new. Defensive intersections:
    #   - ``& unique_path_set`` ignores stale cache entries (the
    #     frontend's ``_duplicateResults`` survives source-folder edits
    #     until the next check completes; a path no longer in the
    #     selection must not influence counts).
    #   - subtract ``known_at_path_set`` so a file that's both an
    #     exact-path match and a hash match isn't double-counted in
    #     ``known_count``.
    hash_dup_paths = (
        set(params.hash_duplicate_paths or [])
        & unique_path_set
    ) - known_at_path_set
    known_count = len(known) + len(hash_dup_paths)
    new_count = len(unique_paths) - known_count
    hash_dup_count = len(hash_dup_paths)
    # photos_by_paths is global — a path is "known" even when the
    # photo's folder belongs to a different workspace. scanner.scan
    # would still attach those folders to the library via
    # add_folder/_ensure_folder, so a "done-prior" Scan claim would
    # be false in that case. Count parent dirs not yet linked here.
    # Hash-dup paths are excluded: ingest skips those files, so their
    # parent dirs aren't walked in copy mode and we mustn't claim
    # scan would link them.
    unlinked_folder_count = workspace_folders.workspace_unlinked_folder_count(
        db, {os.path.dirname(p) for p in unique_paths if p not in hash_dup_paths}
    )
    return (
        photo_ids, new_count, known_count, unlinked_folder_count,
        hash_dup_count,
    )


def _dependent_plans(db, params, photo_ids, effective_cfg, pipeline_cfg, new_count, redetect_ids):
    extract = _extract_plan_around_redetection(
        db, params, photo_ids, effective_cfg, new_count, redetect_ids,
    )
    if not redetect_ids:
        eye = _eye_keypoints_plan(db, params, photo_ids, pipeline_cfg, new_count)
        for stage in (extract, eye):
            if stage["state"] == "done-prior":
                stage["summary"] += ". Reuse assumes unchanged originals."
        return extract, eye
    scope = db.photos.get_ids() if photo_ids is None else photo_ids
    kept = [pid for pid in scope if pid not in redetect_ids]
    eye = _eye_keypoints_plan(db, params, kept, pipeline_cfg, new_count)
    masks, eyes = db.moves_merge.measurements_at_risk(redetect_ids)
    count = len(redetect_ids)
    if eye["state"] in ("will-run", "done-prior") and not params.skip_extract_masks:
        eye["state"] = "will-run"
        detail = eye.setdefault("detail", {})
        detail["pending"] = detail.get("pending", 0) + count
        detail["eligible"] = detail.get("eligible", 0) + count
        eye["summary"] = f"May measure eyes on up to {count} redetected photos" + (
            f". Other photos: {eye['summary']}" if kept or new_count else "")
    for stage, existing, label in ((extract, masks, "masks"), (eye, eyes, "eye measurements")):
        stage.setdefault("detail", {}).update(redetect=count, at_risk=existing)
        if existing and (params.reclassify or stage is eye or stage["state"] == "will-skip"):
            disabled = stage["state"] == "will-skip" or (stage is eye and params.skip_extract_masks)
            consequence = " without replacement" if disabled else ". Rebuilding depends on the new detections"
            stage["summary"] += f". Redetection may clear {label} on {existing} photo{_plural(existing)}{consequence}."
    return extract, eye


def _stage_plans(db, params, db_path, ws_id, photo_ids, new_count,
                 effective_cfg, pipeline_cfg):
    """Per-photo stage plans (Previews through Group) for a resolved scope."""
    classify, redetect_ids = _classify_plan(
        db, params, photo_ids, new_count,
        detector_confidence=config_value(effective_cfg, "detector_confidence"),
        pipeline_cfg=pipeline_cfg,
    )
    extract, eye = _dependent_plans(
        db, params, photo_ids, effective_cfg, pipeline_cfg, new_count, redetect_ids,
    )
    previews = _previews_plan(db, params, photo_ids, new_count, effective_cfg)
    # An all-duplicates import leaves every upstream stage "will-run" over
    # an empty photo set — that is not new work, and letting it force the
    # Group stage into "upstream stages have new work to do" would be a
    # false claim. It also means the job never builds a collection, so
    # regroup_stage itself will skip — _regroup_plan reports "Will skip"
    # instead of falling through to its cache/fingerprint check.
    import_no_new = _import_without_new_files(params, photo_ids, new_count)
    upstream_will_run = (
        not import_no_new
        and any(s["state"] == "will-run" for s in (classify, extract, eye))
    )
    regroup = _regroup_plan(
        db, params, db_path, ws_id, upstream_will_run, effective_cfg,
        import_no_new=import_no_new, photo_ids=photo_ids,
    )

    return {
        "Previews": previews,
        "Classify": classify,
        "LocationChecks": _location_checks_plan(
            db, photo_ids, effective_cfg, import_no_new,
            classify_will_run=classify["state"] == "will-run" or bool(new_count),
        ),
        "Extract": extract,
        "EyeKeypoints": eye,
        "Group": regroup,
        "SuggestEdits": _suggest_edits_plan(
            db, params, import_no_new,
            ranking_will_change=upstream_will_run or regroup["state"] == "will-run" or bool(new_count),
        ),
    }


def _location_checks_plan(db, photo_ids, effective_cfg, import_no_new, *, classify_will_run):
    """What the run's location-check stage does: nearby-species lists from iNaturalist.

    Reads the catalog only. The stage reads the predictions stored when it
    runs, so a run that classifies first gets the count for the predictions
    stored now, worded as such.
    """
    from repositories.location_picks import PICKS_SETTING
    from services import species_locations

    if not species_locations.checks_enabled(effective_cfg):
        return species_locations.plan_entry(None, classify_will_run=classify_will_run)
    if import_no_new:
        return {"state": "will-skip", "summary": "No new photos to check"}
    scope = db.photos.get_ids() if photo_ids is None else photo_ids
    return species_locations.plan_entry(
        species_locations.survey(db, scope), classify_will_run=classify_will_run,
        picks=bool(config_value(effective_cfg, PICKS_SETTING)),
    )


def _suggest_edits_plan(db, params, import_no_new, *, ranking_will_change):
    """What the run's last stage does: suggested edits for the top photos.

    The photos are known only once the run has ranked them. So the count is
    given only for a collection whose ranking this run leaves alone;
    otherwise the plan says which photos will be considered, with no number.
    """
    from services import edit_suggestions

    per_species = edit_suggestions.suggestions_per_species(db)
    if per_species <= 0:
        return {
            "state": "will-skip",
            "summary": "Off: Suggested edits per species is 0 in Settings",
        }
    if import_no_new:
        return {"state": "will-skip", "summary": "No new photos to rank"}
    top = "top photo" if per_species == 1 else f"top {per_species} photos"
    if ranking_will_change or params.collection_id is None:
        return {
            "state": "will-run",
            "summary": (
                f"Will suggest edits for the {top} of each species, your picks and your "
                "highlights, after this run ranks them. Photos that have a suggestion or "
                "an edit are left alone."
            ),
            "detail": {"per_species": per_species},
        }
    pending = len(edit_suggestions.process_targets(
        db, params.collection_id, None, params.exclude_photo_ids,
    ))
    if not pending:
        return {
            "state": "done-prior",
            "summary": (
                f"The {top} of each species, your picks and your highlights "
                "each have a suggestion, an edit or your decision"
            ),
            "detail": {"per_species": per_species, "pending": 0},
        }
    return {
        "state": "will-run",
        "summary": f"Will suggest edits for {pending} photo{_plural(pending)}",
        "detail": {"per_species": per_species, "pending": pending},
    }


@cache
def _has_process_timing_baseline():
    if platform.system() != "Darwin":
        return False
    try:
        brand = subprocess.check_output(
            ["/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"],
            text=True, timeout=1,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return brand.strip() == "Apple M3 Max"


def _process_time_hint(stages, photo_count, params, pipeline_cfg):
    """Approximate active processing time, excluding queue and download waits."""
    detector_pending = stages["Classify"].get("detail", {}).get("detector_pending", 0)
    if not photo_count or not (detector_pending or any(s["state"] == "will-run" for s in stages.values())):
        return None

    # Per-item seconds from docs/investigations/subject-feature-extraction-throughput.md.
    # On a first run, downstream counts are unknown until detection finishes.
    def pending(stage, uncounted=0):
        entry = stages[stage]
        return entry.get("detail", {}).get("pending", uncounted) if entry["state"] == "will-run" else 0

    models = max(1, len(params.model_ids))
    known_pairs = pending("Classify")
    future_pairs = detector_pending * models
    # Reclassification replaces prior detections across the entire scope.
    classify_units = max(known_pairs, future_pairs) if params.reclassify else known_pairs + future_pairs
    seconds = pending("Previews") * 0.23 + classify_units * 0.65 + detector_pending * 0.40
    extract_time_uncertain = False
    for stage, rate in (("Extract", 4.53), ("EyeKeypoints", 0.11)):
        if stages[stage]["state"] in {"will-run", "done-prior"}:
            units = min(photo_count, pending(stage, photo_count) + detector_pending)
            seconds += units * rate
            if stage == "Extract" and units:
                extract_time_uncertain = (
                    pipeline_cfg.get("sam2_variant") != "sam2-large"
                    or pipeline_cfg.get("dinov2_variant") != "vit-b14"
                    or pipeline_cfg.get("proxy_longest_edge") != 2048
                )

    group = stages.get("Group", {})
    group_time_uncertain = False
    if group.get("state") == "will-run":
        # The reference Full run grouped 2,549 photos in nine seconds.
        # A single sample is too little to time a predominantly grouping
        # run or a species-review run, which follows a different path.
        group_seconds = photo_count * 9 / 2549
        species_review = group.get("detail", {}).get("review_mode") == "species"
        group_time_uncertain = group_seconds >= seconds or species_review
        seconds += group_seconds

    quality_recompute = stages["Extract"]["state"] == "will-run" and "detail" not in stages["Extract"]
    if (seconds <= 0 or group_time_uncertain or extract_time_uncertain or quality_recompute
            or params.raw_subject_analysis or not _has_process_timing_baseline()):
        return ("Processing this selection may take several hours." if seconds >= 3600
                else "Processing time depends on this computer and the selected stages.")
    # Round outward. These are planning ranges, not statistical error bars.
    low = max(1, math.floor(seconds * 0.7 / 60))
    high = max(low + 1, math.ceil(seconds * 1.7 / 60))
    if low >= 60:
        return f"Estimated processing time on this Mac: {low // 60}–{math.ceil(high / 60)} hours."
    if high <= 2:
        return "Estimated processing time on this Mac: a few minutes."
    return f"Estimated processing time on this Mac: {low}–{high} minutes."


def compute_plan(db, params, db_path):
    """Compute the full per-stage plan for the library.

    Scope resolution:
      - ``collection_id`` set: scope is the collection's photo set.
      - ``source_paths`` set (import / new-images mode): scope is the
        already-known photos at those paths; truly new files (not yet in
        the photos table) are counted separately and treated as fresh
        work for every per-photo stage. A Scan plan entry describes the
        new-vs-known split so the user can see what Scan will actually do.
      - neither: whole-library scope (existing behavior).

    Returns:
        {
            "stages": {
                "Scan": {state, summary, detail?},   # only in import mode
                "Previews": {state, summary, detail?},
                "Classify": {state, summary, detail?},
                "Extract": ...,
                "EyeKeypoints": ...,
                "Group": ...,
            },
            "scope": {
                "collection_id": int | None,
                "photo_count": int | None,
                "new_count": int,           # 0 unless source_paths set
                "known_count": int,         # 0 unless source_paths set
                "missing_folder_count": int,       # photos left out: their folder is marked missing
                "missing_folder_note": str | None,  # the sentence the page shows for them
            },
        }
    """
    import config as cfg

    effective_cfg = db.get_effective_config(cfg.load())
    pipeline_cfg = effective_cfg.get("pipeline", {})
    ws_id = db.catalog_key

    photo_ids = None
    new_count = 0
    known_count = 0
    unlinked_folder_count = 0
    hash_dup_count = 0
    if params.photo_ids is not None:
        # Folder scope (Process page): ids were resolved from the folder
        # subtrees at the API layer.
        photo_ids = list(params.photo_ids)
    elif params.collection_id is not None:
        from pipeline import _resolve_collection_photo_ids
        photo_ids = _resolve_collection_photo_ids(db, params.collection_id)
    elif params.source_paths is not None:
        if not params.source_paths:
            # Import / new-images mode with every preview file deselected.
            # Per-photo stages are genuine no-ops, but Scan still walks —
            # see _empty_import_plan() for the honesty rationale.
            return _empty_import_plan()
        (
            photo_ids, new_count, known_count, unlinked_folder_count,
            hash_dup_count,
        ) = _import_scope(db, params)

    # Exclusions apply in EVERY mode — the running job filters excluded ids
    # in every stage, so a plan that only honored them for collections
    # overstated the pending counts (the proxy drift this module forbids).
    # Whole-library scope materializes the id set first so the same
    # subtraction works; stats.scope_clause stages large sets in a temp table.
    if params.exclude_photo_ids:
        excl = set(params.exclude_photo_ids)
        if photo_ids is None:
            photo_ids = set(db.photos.get_ids())
        photo_ids = {pid for pid in photo_ids if pid not in excl}

    photo_ids, missing_folders = _without_missing_folder_photos(db, params, photo_ids)

    stages = _stage_plans(
        db, params, db_path, ws_id, photo_ids, new_count, effective_cfg,
        pipeline_cfg,
    )
    if params.source_paths is not None:
        stages["Scan"] = _scan_plan(
            params, new_count, known_count, unlinked_folder_count,
            hash_dup_count,
        )

    from analysis_moves import estimate
    return {
        "stages": stages,
        "verification": estimate(db, photo_ids if photo_ids is not None else db.photos.get_ids()),
        "time_hint": _process_time_hint(stages, len(photo_ids), params, pipeline_cfg)
        if photo_ids is not None and params.source_paths is None else None,
        "scope": _plan_scope(params, photo_ids, new_count, known_count, missing_folders),
    }


def _plan_scope(params, photo_ids, new_count, known_count, missing_folders):
    """The ``scope`` entry of the plan."""
    return {
        "collection_id": params.collection_id,
        "photo_count": len(photo_ids) if photo_ids is not None else None,
        "new_count": new_count,
        "known_count": known_count,
        "missing_folder_count": sum(len(ids) for ids in missing_folders.values()),
        "missing_folder_note": pipeline_scope.missing_folder_note(
            missing_folders, processed=len(photo_ids or ()), finished=False,
        ),
    }


def _without_missing_folder_photos(db, params, photo_ids):
    """``(photo_ids, missing)``: the scope the stages will read, and what they leave out.

    The job reads its photos through ``collections.get_photos``, which leaves
    out a photo whose folder is marked missing. A folder or photo scope names
    those photos anyway, so they come out of ``photo_ids`` here; a collection
    scope never had them. ``missing`` maps each such folder's path to its
    photo ids.
    """
    excluded = set(params.exclude_photo_ids or ())
    if params.photo_ids is not None:
        missing = pipeline_scope.missing_folder_photos(db, photo_ids, excluded)
        skipped = {pid for ids in missing.values() for pid in ids}
        if skipped:
            photo_ids = type(photo_ids)(pid for pid in photo_ids if pid not in skipped)
        return photo_ids, missing
    if params.collection_id is not None:
        return photo_ids, pipeline_scope.collection_missing_folder_photos(db, params.collection_id, excluded)
    return photo_ids, {}
