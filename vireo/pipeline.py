"""Pipeline orchestration — ties stages 2-6 together.

Loads photo features from the database, runs encounter segmentation,
burst clustering, quality scoring, MMR selection, and triage.

Entry points:
  - run_grouping(db, config) → encounters with bursts (stages 2-3)
  - run_triage(encounters, config) → labeled photos (stages 4-6)
  - run_full_pipeline(db, config) → everything in one call
"""

import json
import logging
import math
import os
import tempfile
import time
from collections import defaultdict
from contextlib import suppress

import numpy as np
from catalog_stamps import EYE_KP_FINGERPRINT_VERSION
from config import config_value
from file_replace import replace_file
from repositories.masks_features import PipelineFeatures
from retained_regions import clears_floor
from services import dashboard_stats, detection_store, stage_counts, subject_masks

log = logging.getLogger(__name__)


def _results_cache_path(cache_dir, workspace_id):
    return os.path.join(cache_dir, f"pipeline_results_ws{workspace_id}.json")


def _atomic_json_dump(data, path):
    """Write JSON via same-directory temp file, then atomically replace."""
    cache_dir = os.path.dirname(path) or "."
    os.makedirs(cache_dir, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        prefix=f".{os.path.basename(path)}.",
        suffix=".tmp",
        dir=cache_dir,
        text=True,
    )
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(data, f)
        replace_file(tmp_path, path)
    except Exception:  # broad: remove the temp file on any failure, then re-raise
        with suppress(OSError):
            os.unlink(tmp_path)
        raise


def _quarantine_corrupt_cache(path, exc):
    backup = f"{path}.corrupt-{int(time.time())}"
    n = 1
    while os.path.exists(backup):
        n += 1
        backup = f"{path}.corrupt-{int(time.time())}-{n}"
    try:
        replace_file(path, backup)
    except OSError:
        log.warning(
            "Review cache at %s is invalid JSON and could not be moved aside: %s",
            path,
            exc,
        )
        return None
    log.warning(
        "Review cache at %s is invalid JSON; moved corrupt file to %s: %s",
        path,
        backup,
        exc,
    )
    return backup


def _load_results_json(path, *, quarantine=True):
    if not os.path.exists(path):
        return None
    try:
        with open(path) as f:
            return json.load(f)
    except json.JSONDecodeError as exc:
        if not quarantine:
            raise
        _quarantine_corrupt_cache(path, exc)
        return None

# Columns needed from photos table for pipeline stages 2-6
def _embedding_usable(stored_variant, expected_variant, emb_bytes):
    """Decide whether a stored embedding blob can be used under expected_variant.

    - No configured variant → accept whatever is stored (back-compat for tests).
    - stored_variant matches expected → accept.
    - stored_variant is NULL (pre-migration) → accept only when the blob's
      byte-length matches the expected variant's dim × 4 (float32).
    - Otherwise drop. Feeding mismatched-dim vectors to cosine sim raises
      "shapes not aligned" in encounters.sim_embedding.
    """
    if expected_variant is None:
        return True
    if stored_variant == expected_variant:
        return True
    if stored_variant is None:
        try:
            from dino_embed import get_embedding_dim
            expected_dim = get_embedding_dim(expected_variant)
        except (ImportError, ValueError):
            # Unknown variant (ValueError): nothing can match its width.
            return False
        return emb_bytes is not None and (len(emb_bytes) // 4) == expected_dim
    return False


def _resolve_collection_photo_ids(db, collection_id):
    """Resolve a collection to a set of photo IDs using the collection rules engine.

    Uses get_collection_photos with a large page size to get all matching photos,
    then extracts just the IDs.

    Args:
        db: Database instance for the catalog
        collection_id: collection ID to resolve

    Returns:
        set of photo IDs (empty set if collection not found or has no photos)
    """
    rows = db.collections.get_photos(collection_id, page=1, per_page=1_000_000)
    return {r["id"] for r in rows} if rows else set()


def collection_covers_workspace(db, workspace_id, collection_id,
                                *, snapshot_photo_ids=None):
    """True when a grouping scoped to ``collection_id`` covers every photo in
    ``workspace_id`` (``collection_id=None`` always does, unless
    ``snapshot_photo_ids`` is given).

    Callers that write ``pipeline_results_ws*.json`` use this to decide
    whether the library's ``last_group_fingerprint`` may be stamped: a
    subset run replaces the whole cache, so a stamp left in place would make
    the pipeline page report Group as done for a cache that is partial.

    ``snapshot_photo_ids`` — when provided, coverage is measured against
    that exact set of grouped photo IDs (the snapshot ``load_photo_features``
    actually returned) rather than re-resolving ``collection_id`` after
    ``save_results``. This closes a race where the collection expanded (a
    smart-collection rule newly matches a photo whose rating just crossed
    the threshold) or a library photo was added between load and save:
    the re-resolve path would report full-workspace coverage and stamp the
    fingerprint for a cache that in fact excluded the newly-eligible photo.
    """
    if snapshot_photo_ids is not None:
        covered_ids = set(snapshot_photo_ids)
    elif collection_id is None:
        return True
    else:
        covered_ids = _resolve_collection_photo_ids(db, collection_id)
    ws_photo_ids = db.pipeline_features.workspace_photo_ids(workspace_id)
    return ws_photo_ids.issubset(covered_ids)


def edge_rescue_runs(db, photo_ids, effective_cfg, *, rescue_sequences=None):
    """Candidate rescue runs that reach outside ``photo_ids``.

    A weak frame is rescued by the strong frames on both sides of it in its
    folder. A scope that ends inside such a run (a burst whose first frame is
    the weak one) must still read those neighbors, or the frame is "no
    qualifying subject" in the small request and a rescued subject in the
    request that covers its folder. Returns the runs holding both a scoped and
    an unscoped photo; detections are read only for the camera sequences the
    scope cuts through.
    """
    from weak_detections import (
        FULL_IMAGE_RESCUE_WEAK_FLOOR,
        partly_scoped_sequences,
        rescue_candidate_runs,
        rescue_scope_photo_ids,
    )
    pipeline_cfg = effective_cfg.get("pipeline", {})
    scope = set(photo_ids)
    if not (pipeline_cfg.get("weak_detection_rescue_enabled", True) and scope):
        return []
    max_gap = config_value(pipeline_cfg, "burst_time_gap", section="pipeline")
    if rescue_sequences is None:
        with db.transaction(join=True):
            db.pipeline_features.stage_scope_photo_ids(sorted(scope))
        rows = partly_scoped_sequences(
            db.pipeline_features.selected_folder_context(db.catalog_key),
            scope, max_gap=max_gap,
        )
    else:
        rows = rescue_sequences.partial(scope)
    if not rows:
        return []
    weak_confidence = config_value(pipeline_cfg, "weak_detection_confidence", section="pipeline")
    detections = detection_store.get_detections_for_photos(
        db, [row["id"] for row in rows],
        min_conf=min(weak_confidence, FULL_IMAGE_RESCUE_WEAK_FLOOR),
        detector_model="megadetector-v6",
    )
    edge_runs = []
    for run in rescue_candidate_runs(
        rows, detections,
        detector_confidence=config_value(effective_cfg, "detector_confidence"),
        weak_confidence=weak_confidence, max_gap=max_gap,
    ):
        members = rescue_scope_photo_ids([run])
        if members & scope and members - scope:
            edge_runs.append(run)
    return edge_runs


def find_mask_rescue_floors(db, photos, effective_cfg):
    """Validated mask-rescue floors for exactly the run's photos and settings.

    Load features only for candidate runs and their anchors. Both the Process
    plan and mask extraction use this matching-species rescue decision. A run
    whose anchor lies outside ``photos`` still counts (``edge_rescue_runs``):
    the feature loader reads that anchor, so the frame is masked by the run
    that covers it instead of staying "missing subject mask" afterwards.
    """
    pipeline_cfg = effective_cfg.get("pipeline", {})
    weak_confidence = config_value(pipeline_cfg, "weak_detection_confidence", section="pipeline")
    if not (pipeline_cfg.get("weak_detection_rescue_enabled", True) and photos):
        return {}
    from neighbor_search import MODEL as NEIGHBOR_MODEL
    from weak_detections import (
        FULL_IMAGE_RESCUE_WEAK_FLOOR,
        rescue_candidate_runs,
        rescue_floor,
        rescue_scope_photo_ids,
    )

    photo_ids = [p["id"] for p in photos]
    detector_confidence = config_value(effective_cfg, "detector_confidence")
    raw_mdv6_dets = detection_store.get_detections_for_photos(
        db, photo_ids,
        min_conf=min(weak_confidence, FULL_IMAGE_RESCUE_WEAK_FLOOR),
        detector_model="megadetector-v6",
    )
    weak_scope_ids = rescue_scope_photo_ids(rescue_candidate_runs(
        photos, raw_mdv6_dets,
        detector_confidence=detector_confidence,
        weak_confidence=weak_confidence,
        max_gap=config_value(pipeline_cfg, "burst_time_gap", section="pipeline"),
    ))
    weak_scope_ids |= (
        rescue_scope_photo_ids(edge_rescue_runs(db, photo_ids, effective_cfg))
        & set(photo_ids)
    )
    if not weak_scope_ids:
        return {}
    weak_features = load_photo_features(
        db, config=effective_cfg, photo_ids=weak_scope_ids, effective_config=effective_cfg,
    )
    # A targeted search may have found an ordinary, stronger box. As in
    # classification, that box supersedes the weak one, so the photo gets
    # no floor and mask extraction keeps the recovered subject.
    recovered = detection_store.get_detections_for_photos(
        db, weak_scope_ids, min_conf=detector_confidence, detector_model=NEIGHBOR_MODEL,
    )
    return {
        feature["id"]: rescue_floor(feature, weak_confidence)
        for feature in weak_features
        if feature.get("subject_uncertain") and feature["id"] not in recovered
    }


def load_photo_features(db, collection_id=None, config=None,
                        labels_fingerprint=None, photo_ids=None, *,
                        effective_config=None, mask_isfile=os.path.isfile, rescue_sequences=None):
    """Load all pipeline-relevant features for library photos from the database.

    Returns a list of photo dicts ready for the pipeline stages, with:
    - Numpy arrays for embeddings
    - Species top-5 from predictions
    - All quality feature columns

    Args:
        db: Database instance for the catalog
        collection_id: optional collection ID to scope results
        config: optional dict with settings (e.g. top_k_predictions)
        labels_fingerprint: optional — when set, only predictions produced
            under this label set are considered. When ``None`` (default),
            each (detection, classifier_model) surfaces rows from its most
            recent fingerprint only — otherwise a photo with cached
            predictions from multiple label sets would leak stale species
            into the top-k.
        photo_ids: optional iterable of photo IDs to scope results. When used
            with collection_id, the returned rows are the intersection.
        rescue_sequences: optional camera sequences indexed from the same
            workspace-visible folder for repeated burst comparisons.
        effective_config: optional already-resolved configuration. Offline
            evaluation uses this to avoid reading mutable user configuration.

    Returns:
        list of photo dicts
    """
    from subject_readiness import attach_flag_confirmations

    ws_id = db.catalog_key

    # Resolve optional scopes to a single ID set.
    scoped_photo_ids = _resolve_feature_scope(db, collection_id, photo_ids)
    if scoped_photo_ids is not None and not scoped_photo_ids:
        return []

    load = _FeatureLoad(db, ws_id, config, labels_fingerprint, mask_isfile)
    load.resolve_thresholds(effective_config)
    load.load_rows(scoped_photo_ids, rescue_sequences)
    load.find_weak_runs()
    load.widen_detection_floor()
    load.load_subjects()
    load.load_predictions()
    load.load_primary_detections()
    load.load_subject_evidence()
    load.load_confirmed_species()
    load.rescue_weak_runs()
    load.load_analysis_provenance()
    photos = load.build_photos()
    photos = load.requested(load.attach_non_subject_regions(load.apply_encounter_continuity(photos)))
    attach_flag_confirmations(photos, db.photo_review.culling_flag_states([p["id"] for p in photos]))

    log.info("Loaded %d photos with extracted features", len(photos))
    if load.variant_mismatches:
        log.warning(
            "Dropped %d stale subject embeddings that don't match configured "
            "DINOv2 variant %s; those photos will need re-embedding for "
            "grouping to use their embeddings",
            load.variant_mismatches,
            load.expected_variant,
        )
    return photos


def _resolve_feature_scope(db, collection_id, photo_ids):
    """Intersect the optional collection and photo-ID scopes.

    Returns ``None`` when neither scope is given, an empty set when the
    scope matches nothing (the caller returns no photos), and otherwise the
    set of in-scope photo IDs.
    """
    scoped_photo_ids = None
    if collection_id is not None:
        scoped_photo_ids = _resolve_collection_photo_ids(db, collection_id)
        if not scoped_photo_ids:
            return set()
    if photo_ids is not None:
        requested_ids = {
            int(pid)
            for pid in photo_ids
            if isinstance(pid, int) and not isinstance(pid, bool)
        }
        if not requested_ids:
            return set()
        scoped_photo_ids = (
            requested_ids if scoped_photo_ids is None
            else scoped_photo_ids & requested_ids
        )
        if not scoped_photo_ids:
            return set()
    return scoped_photo_ids


def _stamped_without_focus_area(run):
    """Whether a detector run row is stamped on the photo's source without its focus area."""
    from cache_identity import detector_input, is_sha256

    if not run or not run.get("focus_area") or run.get("companion_path"):
        return False
    source_hash = run.get("file_hash")
    return is_sha256(source_hash) and run.get("input_fingerprint") == detector_input(source_hash, None)[1]


class _FeatureLoad:
    """Run-wide state for one ``load_photo_features`` call.

    Each phase reads what the earlier phases left on the instance, so the
    phases must run in the order ``load_photo_features`` calls them.
    """

    def __init__(self, db, ws_id, config, labels_fingerprint, mask_isfile=os.path.isfile):
        self.mask_isfile = mask_isfile
        self.db = db
        self.ws_id = ws_id
        self.config = config
        self.labels_fingerprint = labels_fingerprint
        self.scoped = False
        self.weak_floor = None
        self.expected_variant = None
        self.variant_mismatches = 0

    def load_rows(self, scoped_photo_ids, rescue_sequences):
        """Read the scope's photos plus the neighbors their rescue reads.

        ``requested`` drops those neighbors again once every decision that
        needs them has been made.
        """
        features = self.db.pipeline_features
        scoped = scoped_photo_ids is not None
        self.requested_ids = None
        if scoped:
            from weak_detections import rescue_scope_photo_ids

            context = rescue_scope_photo_ids(
                edge_rescue_runs(self.db, scoped_photo_ids, self.effective_cfg, rescue_sequences=rescue_sequences),
            ) - set(scoped_photo_ids)
            if context:
                self.requested_ids = set(scoped_photo_ids)
            # Stage the scope in a connection-local temp table instead of inline
            # placeholders — a large collection exceeds SQLite's bound-parameter
            # cap (999 on legacy builds), and this scope is applied to the
            # subject and prediction queries too. Joined: the staging must not
            # leave a transaction open across the reads below.
            with self.db.transaction(join=True):
                features.stage_scope_photo_ids(sorted(set(scoped_photo_ids) | context))
        self.rows = features.feature_rows(self.ws_id, scoped=scoped)
        self.scoped = scoped
        self.photo_ids_for_dets = [row["id"] for row in self.rows]

    def requested(self, photos):
        """The photos the caller asked for, without the rescue neighbors."""
        if self.requested_ids is None:
            return photos
        return [photo for photo in photos if photo["id"] in self.requested_ids]

    def resolve_thresholds(self, effective_config):
        """Resolve the effective library detector_confidence threshold once.

        The detections table is global (no workspace_id); threshold filtering
        happens at read time against the library's effective config.
        """
        if effective_config is None:
            import config as cfg
            effective_cfg = self.db.get_effective_config(cfg.load())
        else:
            effective_cfg = effective_config
        self.effective_cfg = effective_cfg
        self.min_conf = config_value(effective_cfg, "detector_confidence")
        self.pipeline_cfg = effective_cfg.get("pipeline", {})
        self.weak_rescue_enabled = self.pipeline_cfg.get(
            "weak_detection_rescue_enabled", True,
        )
        self.weak_confidence = config_value(self.pipeline_cfg, "weak_detection_confidence", section="pipeline")

    def find_weak_runs(self):
        """Find only low-confidence runs bracketed by normal-confidence animal
        detections.

        The classifier uses this same pure selector, so reruns and
        regroup-only passes agree about which frames are eligible for rescue.
        """
        self.weak_runs = []
        self.weak_candidate_ids = set()
        self.raw_mdv6_dets = {}
        if self.weak_rescue_enabled and self.weak_confidence < self.min_conf:
            from weak_detections import contextual_weak_runs

            self.raw_mdv6_dets = detection_store.get_detections_for_photos(
                self.db, self.photo_ids_for_dets,
                min_conf=self.weak_confidence,
                detector_model="megadetector-v6",
            )
            self.weak_runs = contextual_weak_runs(
                [dict(row) for row in self.rows],
                self.raw_mdv6_dets,
                detector_confidence=self.min_conf,
                weak_confidence=self.weak_confidence,
                max_gap=config_value(self.pipeline_cfg, "burst_time_gap", section="pipeline"),
            )
            self.weak_candidate_ids = {
                photo_id
                for run in self.weak_runs
                for photo_id in run["photo_ids"]
            }

    def widen_detection_floor(self):
        """Keep the normal confidence predicate index-friendly for the rest of
        a potentially large workspace.

        Only the small, preselected candidate set gets the lower floor in the
        subject and prediction queries below.
        """
        self.weak_floor = None
        if self.weak_candidate_ids:
            with self.db.transaction(join=True):
                self.db.pipeline_features.stage_weak_detection_photo_ids(
                    self.weak_candidate_ids,
                )
            self.weak_floor = self.weak_confidence

    def _below_floor(self, photo_id, det):
        """True when a detection-backed row misses the library threshold
        and is not a contextual weak candidate."""
        if clears_floor(det, self.min_conf):
            return False
        return not (
            photo_id in self.weak_candidate_ids
            and det["detector_model"] == "megadetector-v6"
        )

    def load_subjects(self):
        """Preserve every qualifying animal detection as a first-class subject,
        including detections that do not have a species prediction yet.

        The latter is important review information: a second box must not
        disappear merely because classification failed or has not run for
        that detection.
        """
        subject_det_rows = self.db.pipeline_features.subject_detection_rows(
            self.ws_id, min_conf=self.min_conf, weak_confidence=self.weak_floor,
            scoped=self.scoped,
        )
        subjects_by_photo = self.subjects_by_photo = defaultdict(list)
        subjects_by_detection = self.subjects_by_detection = {}
        for det in subject_det_rows:
            if self._below_floor(det["photo_id"], det):
                continue
            subject = {
                "detection_id": det["detection_id"],
                "box": {
                    "x": det["box_x"],
                    "y": det["box_y"],
                    "w": det["box_w"],
                    "h": det["box_h"],
                },
                "detection_confidence": det["detector_confidence"],
                "kept_subject": bool(det["kept_subject"]),
                "category": det["category"],
                "detector_model": det["detector_model"],
                "is_primary": not subjects_by_photo[det["photo_id"]],
                "suggested_crop": json.loads(det["suggested_crop"]) if det["suggested_crop"] else None,
                "quality_score": det["subject_quality_score"],
                "exposure_ev": det["exposure_ev"],
                "predictions": [],
            }
            subjects_by_photo[det["photo_id"]].append(subject)
            subjects_by_detection[det["detection_id"]] = subject

    def _query_predictions(self, *, full_image_only=False, continuity_only=False):
        """Load species predictions (top-5 per photo, ordered by confidence).

        Predictions reference detections (not photos directly), so JOIN
        through the detections table to get photo_id. Only surface predictions
        whose backing detection passes the library threshold — lowering the
        threshold in library config should surface more predictions without
        rewriting any rows.
        Keep name/confidence/model in the first three tuple positions and
        append the identity key for grouping and serialized review evidence.

        Fingerprint filter: a detection + classifier_model can have
        predictions from multiple label sets (fingerprints) when the user
        rotates labels. If the caller pinned a specific fingerprint, use it;
        otherwise pick the most recent one per (detection, model) so stale
        species from an old label set don't leak into the top-k.
        """
        return self.db.pipeline_features.prediction_rows(
            self.ws_id, min_conf=self.min_conf, weak_confidence=self.weak_floor,
            scoped=self.scoped, labels_fingerprint=self.labels_fingerprint,
            full_image_only=full_image_only, continuity_only=continuity_only,
        )

    def load_predictions(self):
        pred_rows = self._query_predictions()

        # Group predictions by photo_id, keep top K
        top_k = config_value(self.config, "top_k_predictions")
        from species_identity import SpeciesResolver
        species_resolver = SpeciesResolver(db=self.db)
        species_by_photo = self.species_by_photo = defaultdict(list)
        # Each model's leading species on the photo, from every row rather than
        # the top K: grouping counts how many models agree on a species, and
        # the top K can hide an agreeing second model.
        top_species_by_model = self.top_species_by_model = defaultdict(dict)
        for pr in pred_rows:
            pid = pr["photo_id"]
            if self._below_floor(pid, pr):
                continue
            identity = species_resolver.prediction(pr)
            species = identity.display_name
            top_species_by_model[pid].setdefault(pr["model"], identity.key)
            if len(species_by_photo[pid]) < top_k:
                species_by_photo[pid].append((species, pr["confidence"], pr["model"], identity.key))
            subject = self.subjects_by_detection.get(pr["detection_id"])
            if subject is not None and len(subject["predictions"]) < top_k:
                subject["predictions"].append(
                    (species, pr["confidence"], pr["model"], identity.key)
                )

    def apply_encounter_continuity(self, photos):
        """Read extra cached evidence only for short candidate windows.

        The same workspace and latest/pinned label-fingerprint predicates used
        by ordinary loading apply here, including to below-threshold boxes.
        This never writes classifier results or confirmed species keywords.
        """
        from encounter_continuity import apply_encounter_continuity, evidence_photo_ids
        from species_identity import SpeciesResolver

        config = {**self.effective_cfg, "top_k_predictions": config_value(self.config, "top_k_predictions")}
        ids = evidence_photo_ids(photos, config)
        if not ids:
            return photos
        evidence = {pid: [dict(d) for d in detections] for pid, detections in
                    detection_store.get_detections_for_photos(self.db, sorted(ids), min_conf=0.).items()}
        by_detection = {}
        for detections in evidence.values():
            for d in detections:
                d["predictions"] = []
                by_detection[d["id"]] = d
        with self.db.transaction(join=True):
            self.db.pipeline_features.stage_continuity_detection_ids(sorted(by_detection))
        resolver = SpeciesResolver(db=self.db)
        for pr in self._query_predictions(continuity_only=True):
            identity = resolver.prediction(pr)
            by_detection[pr["detection_id"]]["predictions"].append(
                (identity.display_name, pr["confidence"], pr["model"], identity.key)
            )
        return apply_encounter_continuity(photos, evidence, config)

    def attach_non_subject_regions(self, photos):
        """Give the displaced-subject check the regions it compares.

        A frame whose subject is in another place than in the frames around
        it is marked only when its own detector run stored a region where
        they have theirs that is not an animal subject: the detector often
        has the animal there as a "person" or below the confidence floor.
        Read for the few candidate frames only, so the other photos carry no
        region list.
        """
        from mask_consistency import NON_SUBJECT_REGIONS_FIELD, displaced_subject_candidates

        candidates = displaced_subject_candidates(photos)
        if not candidates:
            return photos
        ids = [photo["id"] for photo in candidates]
        stored = detection_store.get_detections_for_photos(
            self.db, ids, min_conf=0., detector_model="megadetector-v6",
        )
        retained = detection_store.get_detections_for_photos(self.db, ids, min_conf=self.min_conf)
        for photo in candidates:
            subjects = {region["id"] for region in retained.get(photo["id"], [])
                        if region["category"] == "animal"}
            photo[NON_SUBJECT_REGIONS_FIELD] = [
                {key: region[key] for key in ("x", "y", "w", "h", "category", "confidence")}
                for region in stored.get(photo["id"], []) if region["id"] not in subjects
            ]
        return photos

    def load_primary_detections(self):
        """Load the selected primary detection per photo via the global
        read-time helper.

        This replaces the old photos.detection_box / photos.detection_conf
        columns; the helper applies the same threshold resolved above.
        """
        dets_by_photo = detection_store.get_detections_for_photos(
            self.db, self.photo_ids_for_dets, min_conf=self.min_conf,
        )
        primary_det_by_photo = self.primary_det_by_photo = {}
        for pid, dets in dets_by_photo.items():
            if not dets:
                continue
            top = dets[0]  # helper returns the selected primary first
            primary_det_by_photo[pid] = {
                "x": top["x"],
                "y": top["y"],
                "w": top["w"],
                "h": top["h"],
                "detection_conf": top["confidence"],
                "detector_model": top["detector_model"],
            }

    def load_subject_evidence(self):
        # Photos the detector has actually been run on. Gates
        # subject_absent below — a photo with no detector_runs row hasn't been
        # evaluated yet (e.g. first-time regroup with skip_classify=True, or
        # photos imported after the last classify run). Treating those as
        # "subject_absent" would conflate "unknown" with "detector confirmed
        # empty" and create false asymmetric cuts in compute_s_enc.
        self.detected_photo_ids = self.db.model_runs.get_detector_run_photo_ids(
            "megadetector-v6", photo_ids=self.photo_ids_for_dets,
        )

        # Photos with at least one MDV6 detection passing the library
        # threshold — i.e. affirmative subject evidence. Computed against
        # `megadetector-v6` only so synthetic `full-image` fallback rows
        # (written at confidence 0 by classify_job when MDV6 is empty) can't
        # mask MDV6's empty-scene verdict. `primary_det_by_photo` above
        # serves det_box/det_conf for downstream scoring and intentionally
        # accepts any detector model; the subject_absent / subject_present
        # signals must be tighter to stay in lockstep with `detected_photo_ids`.
        mdv6_dets = detection_store.get_detections_for_photos(
            self.db, self.photo_ids_for_dets, min_conf=self.min_conf,
            detector_model="megadetector-v6",
        )
        self.mdv6_passing_photo_ids = {
            pid for pid, dets in mdv6_dets.items() if dets
        }

    def load_analysis_provenance(self):
        """Resolve saved stage artifacts against the library's selected inputs."""
        self.analysis_rows = defaultdict(dict)
        for row in self.db.pipeline_features.analysis_provenance_rows(self.ws_id, scoped=self.scoped):
            self.analysis_rows[row["id"]][row["run_model"]] = dict(row)
        # Only a run stamped without the focus area can be current through its
        # review, so only those photos are looked up.
        self.reviewed_run_ids = self.db.model_runs.pinned_detector_photo_ids(
            [pid for pid, rows in self.analysis_rows.items()
             if _stamped_without_focus_area(rows.get("megadetector-v6"))],
            "megadetector-v6",
        )

    def _analysis_provenance(self, row):
        """Build evidence, without inventing failure or no-subject verdicts."""
        pid = row["id"]
        subjects = self.subjects_by_photo.get(pid) or []
        primary = ({**subjects[0]["box"], "detector_model": subjects[0]["detector_model"]}
                   if subjects else self.primary_det_by_photo.get(pid)
                   if pid in self.rescued_weak_ids else None)
        model = primary["detector_model"] if primary else "megadetector-v6"
        rows = self.analysis_rows.get(pid, {})
        evidence = rows.get(model) or next(iter(rows.values()), {})
        has_run = model in rows
        detection = {"status": "complete" if has_run or primary else "not_run"}
        if has_run and evidence.get("input_fingerprint"):
            from cache_identity import detector_run_is_current
            source_hash = evidence.get("file_hash")
            if (isinstance(source_hash, str) and len(source_hash) == 64
                    and all(c in "0123456789abcdef" for c in source_hash)
                    and not evidence.get("companion_path")):
                detection["current"] = detector_run_is_current(
                    evidence["input_fingerprint"], source_hash, model, evidence.get("focus_area"),
                    reviewed=model == "megadetector-v6" and pid in self.reviewed_run_ids,
                )
            else:
                # A stamped run whose current input cannot be verified is
                # unavailable for automatic decisions, not a negative verdict.
                detection["current"] = False
        detection["no_qualifying_subject"] = has_run and not primary and pid not in self.rescued_weak_ids
        # Detection found a frame with no picture in it. A region the user
        # drew on it is a subject all the same.
        if detection["no_qualifying_subject"] and (rows.get("megadetector-v6") or {}).get("blank_frame"):
            detection["blank_frame"] = True
        segmentation = {"status": "incomplete"}
        expected_variant = self.pipeline_cfg.get("sam2_variant")
        miss = evidence.get("segmentation_miss")
        if miss and primary:
            answer = json.loads(miss)
            detection_id = subjects[0]["detection_id"] if subjects else self.raw_mdv6_dets[pid][0]["id"]
            if answer["detection_id"] == detection_id and answer["variant"] == (expected_variant or "sam2-small"):
                return {"detection": detection,
                        "segmentation": {"status": "complete", "current": True, "no_subject": True}}
        if row["mask_path"] and primary:
            current = (
                evidence.get("stored_mask_path") == row["mask_path"]
                and evidence.get("mask_model") == model
                and all(evidence.get("prompt_" + key) == primary[key] for key in "xywh")
                and (not expected_variant or evidence.get("active_mask_variant") == expected_variant)
                and self.mask_isfile(row["mask_path"])
            )
            segmentation = {"status": "complete", "current": current}
            # A current mask with no pixels: segmentation found no subject,
            # which readiness reports as ``empty_subject_mask``.
            if current and evidence.get("mask_subject_size") == 0:
                segmentation["empty_mask"] = True
        # No-subject verdicts need no segmentation; the readiness policy keeps
        # them in REVIEW independently of missing mask measurements.
        if detection["no_qualifying_subject"]:
            segmentation = {}
        return {"detection": detection, "segmentation": segmentation}

    def load_confirmed_species(self):
        """Load user-confirmed species keywords, canonicalizing hierarchy
        leaves to the same-taxon root's stored spelling.

        Without this collapse a photo carrying only the repaired ``verdin``
        hierarchy leaf and a sibling still on the canonical ``Verdin`` root
        read as different confirmed species; serialize_pipeline_results then
        sees a mixed confirmed_set and marks an already-confirmed encounter or
        burst as unconfirmed, so already-reviewed groups reappear for review
        even though every photo carries the same taxon.
        ``get_species_keywords_for_photos`` applies the rank filter
        ``(is_species = 1 OR type = 'taxonomy')`` and
        ``(t.rank = 'species' OR t.rank IS NULL)``, deduplicates by
        ``taxon_id``, and maps hierarchy leaves to
        the canonical root spelling — so life-list, highlights, and the
        encounter confirmation flag all key off the same string. For photos
        with multiple species tags we keep the alphabetically-first entry so
        the choice stays deterministic across runs.
        """
        self.confirmed_identities = self.db.photo_species.get_species_for_photos(
            self.photo_ids_for_dets, include_identities=True,
        )
        species_names_by_photo = {pid: [entry["name"] for entry in entries] for pid, entries in self.confirmed_identities.items()}
        self.confirmed_by_photo = {
            pid: names[0]
            for pid, names in species_names_by_photo.items()
            if names
        }
        # Every confirmed species per photo (a photo can carry two subjects);
        # ``confirmed_species`` above stays the primary for legacy consumers.
        self.confirmed_list_by_photo = {
            pid: list(names)
            for pid, names in species_names_by_photo.items()
            if names
        }

    def rescue_weak_runs(self):
        self._match_weak_run_anchors()
        self._drop_unrescued_weak_candidates()
        self._rescue_full_image_runs()
        self._use_raw_boxes_for_rescued()

    def _rescue_full_image_runs(self):
        """Recover a corroborated brief dropout without lowering the global floor.

        Full-image classifications stay separate until sequence eligibility is
        established. They are never detector subjects or synthetic crop boxes.
        The existing rescue switch controls both contextual paths.
        """
        if not self.weak_rescue_enabled:
            return
        from species_identity import SpeciesResolver
        from weak_detections import matching_full_image_runs

        resolver = SpeciesResolver(db=self.db)
        fallback = defaultdict(list)
        top_k = config_value(self.config, "top_k_predictions")
        for pr in self._query_predictions(full_image_only=True):
            pid = pr['photo_id']
            if pid not in self.detected_photo_ids or pid in self.mdv6_passing_photo_ids:
                continue
            if len(fallback[pid]) >= top_k:
                continue
            identity = resolver.prediction(pr)
            fallback[pid].append((identity.display_name, pr['confidence'], pr['model'], identity.key))
        if not fallback:
            return
        # Fetch the lower-confidence real boxes only for photos with fallback
        # results. Ordinary workspace queries keep their index-friendly floor.
        raw = dict(self.raw_mdv6_dets)
        if not raw:
            # Ordinary weak rescue does not load boxes when its floor is at
            # or above the detector threshold. Full-image rescue still needs
            # the normal-confidence anchors in that configuration.
            raw = detection_store.get_detections_for_photos(
                self.db, self.photo_ids_for_dets, min_conf=self.min_conf,
                detector_model='megadetector-v6',
            )
        from weak_detections import FULL_IMAGE_RESCUE_WEAK_FLOOR

        lower_boxes = detection_store.get_detections_for_photos(
            self.db, list(fallback), min_conf=FULL_IMAGE_RESCUE_WEAK_FLOOR,
            detector_model='megadetector-v6',
        )
        # Keep the catalog's primary order (the photo's subject first), the
        # one mask extraction and mask activation resolve at this floor. A
        # second ranking by confidence here names a different subject when the
        # focus point or the burst prefers a weaker box, and then the frame's
        # own mask reads as stale and a retry cannot activate a new one.
        raw.update({pid: [d for d in dets if d['category'] == 'animal']
                    for pid, dets in lower_boxes.items()})
        for run in matching_full_image_runs(
            self.rows, raw, self.species_by_photo, fallback,
            detector_confidence=self.min_conf,
            max_gap=config_value(self.pipeline_cfg, "burst_time_gap", section="pipeline"),
            config=self.pipeline_cfg,
        ):
            for pid in run['photo_ids']:
                self.species_by_photo[pid] = fallback[pid]
                self.rescued_weak_ids.add(pid)
                self.weak_context_by_photo[pid] = {k: v for k, v in run.items() if k != 'photo_ids'}
                self.raw_mdv6_dets[pid] = raw[pid]

    def _match_weak_run_anchors(self):
        """Classification is intentionally more permissive than grouping: it
        may evaluate every bracketed weak run, but grouping promotes the run
        to an uncertain (rather than absent) subject state only when the two
        strong anchors independently identify the same species.

        This prevents a burst spanning a real subject change from being glued
        together by time alone.
        """
        self.rescued_weak_ids = set()
        self.weak_context_by_photo = {}
        if self.weak_runs:
            from weak_detections import matching_anchor_species

            species_floor = config_value(self.effective_cfg, "classification_threshold")
            for run in self.weak_runs:
                context = matching_anchor_species(
                    run,
                    self.species_by_photo,
                    confirmed_by_photo=self.confirmed_by_photo,
                    min_confidence=species_floor,
                )
                if context is None:
                    continue
                for photo_id in run["photo_ids"]:
                    self.rescued_weak_ids.add(photo_id)
                    self.weak_context_by_photo[photo_id] = context

    def _drop_unrescued_weak_candidates(self):
        """Weak predictions/boxes are visible downstream only after the
        matching-species gate succeeds.

        Keep non-rescued candidates equivalent to the long-standing
        normal-threshold behavior.
        """
        subjects_by_photo = self.subjects_by_photo
        for photo_id in self.weak_candidate_ids - self.rescued_weak_ids:
            self.species_by_photo.pop(photo_id, None)
            kept_subjects = [
                subject for subject in subjects_by_photo.get(photo_id, [])
                if clears_floor(subject, self.min_conf)
            ]
            if kept_subjects:
                subjects_by_photo[photo_id] = kept_subjects
            else:
                subjects_by_photo.pop(photo_id, None)

    def _use_raw_boxes_for_rescued(self):
        """Rescued photos use their best raw MDV6 box for display and
        downstream classification context.

        Ordinary photos continue to use the normal threshold map above.
        """
        for photo_id in self.rescued_weak_ids:
            raw = self.raw_mdv6_dets.get(photo_id) or []
            if raw:
                top = raw[0]
                self.primary_det_by_photo[photo_id] = {
                    "x": top["x"], "y": top["y"],
                    "w": top["w"], "h": top["h"],
                    "detection_conf": top["confidence"],
                    "detector_model": top["detector_model"],
                }

    def build_photos(self):
        # Only accept embeddings written with the currently configured DINOv2
        # variant. Without this check, switching variants leaves stale embeddings
        # of the old dim in place and the regroup stage crashes with
        # "shapes (1024,) and (768,) not aligned" in encounters.sim_embedding.
        self.expected_variant = (self.config or {}).get("pipeline", {}).get("dinov2_variant")
        self.variant_mismatches = 0
        return [self._photo_features(row) for row in self.rows]

    def _embeddings(self, row):
        """Return ``(subject_embedding, global_embedding)`` for one row,
        counting a dropped subject embedding as a variant mismatch."""
        stored_variant = row["dino_embedding_variant"]
        expected_variant = self.expected_variant

        subj_bytes = row["dino_subject_embedding"]
        subj_emb = None
        if subj_bytes and _embedding_usable(stored_variant, expected_variant, subj_bytes):
            subj_emb = np.frombuffer(subj_bytes, dtype=np.float32)
        elif subj_bytes:
            self.variant_mismatches += 1

        glob_bytes = row["dino_global_embedding"]
        global_emb = None
        if glob_bytes and _embedding_usable(stored_variant, expected_variant, glob_bytes):
            global_emb = np.frombuffer(glob_bytes, dtype=np.float32)
        return subj_emb, global_emb

    def _subject_state(self, pid):
        """Return ``(subject_absent, subject_present, subject_uncertain)``.

        Four states encoded as three booleans (mutually exclusive: at
        most one is True at a time):

          subject_absent=True   detector ran AND found no qualifying or
                                contextually rescued detection
          subject_present=True  detector ran AND has a passing detection
          subject_uncertain=True detector found a weaker box in a short run
                                bracketed by matching-species anchors
          both False            detector hasn't run yet — state is
                                "unknown" (compute_s_enc treats the same
                                way as cached-feature absence: drop and
                                renormalize, no penalty)

        Both queries are filtered to `megadetector-v6` so synthetic
        `full-image` rows alone cannot establish subject presence. A fallback
        corroborated by the short-sequence rescue above is explicitly uncertain. Read at
        regroup time because regroup runs BEFORE the miss stage —
        photos.miss_no_subject would lag by one run.
        """
        subject_uncertain = pid in self.rescued_weak_ids
        subject_absent = (
            pid in self.detected_photo_ids
            and pid not in self.mdv6_passing_photo_ids
            and not subject_uncertain
        )
        subject_present = pid in self.mdv6_passing_photo_ids
        return subject_absent, subject_present, subject_uncertain

    def _photo_features(self, row):
        pid = row["id"]

        subj_emb, global_emb = self._embeddings(row)

        det = self.primary_det_by_photo.get(pid)
        det_box = None
        det_conf = None
        if det:
            det_box = {"x": det["x"], "y": det["y"],
                       "w": det["w"], "h": det["h"]}
            det_conf = det["detection_conf"]

        subject_absent, subject_present, subject_uncertain = (
            self._subject_state(pid)
        )

        return {
            "id": pid,
            "folder_id": row["folder_id"],
            "filename": row["filename"],
            "timestamp": row["timestamp"],
            "width": row["width"],
            "height": row["height"],
            "latitude": row["latitude"],
            "longitude": row["longitude"],
            "detection_box": det_box,
            "detection_conf": det_conf,
            "subject_size": row["subject_size"],
            "mask_path": row["mask_path"],
            "subject_tenengrad": row["subject_tenengrad"],
            "bg_tenengrad": row["bg_tenengrad"],
            "crop_complete": row["crop_complete"],
            "bg_separation": row["bg_separation"],
            "subject_clip_high": row["subject_clip_high"],
            "subject_clip_low": row["subject_clip_low"],
            "subject_y_median": row["subject_y_median"],
            "phash": row["phash"],
            "phash_crop": row["phash_crop"],
            "dino_subject_embedding": subj_emb,
            "dino_global_embedding": global_emb,
            "species_top5": self.species_by_photo.get(pid, []),
            "top_species_by_model": dict(self.top_species_by_model.get(pid, {})),
            "confirmed_species_identities": self.confirmed_identities.get(pid, []),
            "subjects": self.subjects_by_photo.get(pid, []),
            "analysis_provenance": self._analysis_provenance(row),
            "confirmed_species": self.confirmed_by_photo.get(pid),
            "confirmed_species_list": self.confirmed_list_by_photo.get(pid, []),
            "subject_absent": subject_absent,
            "subject_present": subject_present,
            "subject_uncertain": subject_uncertain,
            "weak_detection_context": self.weak_context_by_photo.get(pid),
            "focal_length": row["focal_length"],
            "burst_id": row["burst_id"],
            "noise_estimate": row["noise_estimate"],
            "subject_detail": row["subject_detail"],
            "subject_detail_px": row["subject_detail_px"],
            "flag": row["flag"],
            "rating": row["rating"],
            "eye_x": row["eye_x"],
            "eye_y": row["eye_y"],
            "eye_conf": row["eye_conf"],
            "eye_tenengrad": row["eye_tenengrad"],
        }


def run_grouping(photos, config=None, emit_trace=False):
    """Run encounter segmentation + burst clustering (Stages 2-3).

    Args:
        photos: list of photo dicts from load_photo_features()
        config: optional dict with pipeline thresholds
        emit_trace: if True, attach per-cut-point trace to each encounter dict

    Returns:
        list of encounter dicts, each with 'bursts' key
    """
    from bursts import segment_bursts_for_encounters
    from encounters import segment_encounters

    encounters = segment_encounters(photos, config=config, emit_trace=emit_trace)
    encounters = segment_bursts_for_encounters(encounters, config=config)

    total_bursts = sum(e.get("burst_count", 0) for e in encounters)
    log.info(
        "Grouping: %d encounters, %d bursts from %d photos",
        len(encounters),
        total_bursts,
        len(photos),
    )
    return encounters


def run_triage(encounters, config=None):
    """Run scoring + MMR selection + triage (Stages 4-6).

    Args:
        encounters: list of encounter dicts from run_grouping()
        config: optional dict with scoring/selection thresholds

    Returns:
        (encounters, all_photos) — encounters modified in place,
        all_photos is a flat list of every photo with labels
    """
    from scoring import score_encounter
    from selection import triage_encounters

    for enc in encounters:
        score_encounter(enc, config=config)

    encounters, all_photos = triage_encounters(encounters, config=config)
    return encounters, all_photos


def run_full_pipeline(photos, config=None, emit_trace=False):
    """Run the full pipeline: grouping → scoring → triage (Stages 2-6).

    Args:
        photos: list of photo dicts from load_photo_features()
        config: optional dict with all pipeline thresholds
        emit_trace: if True, attach per-cut-point trace to each encounter dict

    Returns:
        dict with:
            encounters: list of encounter dicts
            photos: flat list of all photos with labels
            summary: dict with counts
    """
    encounters = run_grouping(photos, config=config, emit_trace=emit_trace)
    encounters, all_photos = run_triage(encounters, config=config)

    summary = _make_summary(encounters, all_photos)
    log.info(
        "Processing complete: %d photos → %d KEEP, %d REVIEW, %d REJECT",
        summary["total_photos"],
        summary["keep_count"],
        summary["review_count"],
        summary["reject_count"],
    )

    return {
        "encounters": encounters,
        "photos": all_photos,
        "summary": summary,
    }


def run_species_review_pipeline(photos, config=None, emit_trace=False):
    """Build review results from species predictions without quality triage.

    This is the default user-facing processing path: it keeps encounter/burst
    grouping and species consensus available for Pipeline Review, but does not
    run or imply the experimental quality/culling stack.
    """
    encounters = run_grouping(photos, config=config, emit_trace=emit_trace)
    all_photos = []

    for enc in encounters:
        bursts = enc.get("bursts") or []
        if bursts:
            for burst in bursts:
                for photo in burst:
                    photo["label"] = "REVIEW"
                    photo["reject_reasons"] = []
                    all_photos.append(photo)
        else:
            for photo in enc.get("photos", []):
                photo["label"] = "REVIEW"
                photo["reject_reasons"] = []
                all_photos.append(photo)

    summary = _make_summary(encounters, all_photos)
    log.info(
        "Species review complete: %d photos → %d REVIEW",
        summary["total_photos"],
        summary["review_count"],
    )

    return {
        "review_mode": "species",
        "encounters": encounters,
        "photos": all_photos,
        "summary": summary,
    }


def run_selected_batch_review(photos, config=None):
    """Build normal pipeline-review results for one temporary photo batch.

    Browse's "Review Burst" handoff uses this to keep selected-photo review on
    the same serialized result contract as the regular Pipeline Review page,
    without writing an ad-hoc cache or reimplementing review data in JavaScript.
    """
    from encounters import encounter_species_label
    from scoring import score_encounter

    photos = list(photos or [])
    if photos:
        timestamps = [p.get("timestamp") for p in photos if p.get("timestamp")]
        time_range = [min(timestamps), max(timestamps)] if timestamps else [None, None]
    else:
        time_range = [None, None]

    species = encounter_species_label(photos)
    encounter = {
        "photos": photos,
        "bursts": [photos],
        "photo_count": len(photos),
        "burst_count": 1 if photos else 0,
        "time_range": time_range,
        "species": species,
    }

    if photos:
        score_encounter(encounter, config=config)
        encounters, all_photos = run_triage([encounter], config=config)
    else:
        encounters, all_photos = [], []

    summary = _make_summary(encounters, all_photos)
    return {
        "encounters": encounters,
        "photos": all_photos,
        "summary": summary,
    }


def _clear_derived_scores(photos):
    """Remove derived scoring/triage fields so photos can be re-scored."""
    derived_keys = [
        "focus_score", "exposure_score", "composition_score",
        "area_score", "noise_score", "quality_composite", "comparable_quality",
        "reject_reasons", "label", "rarity_protected",
        "analysis_status", "analysis_reasons", "selection_eligible", "eye_focus_score", "focus_evidence",
        "subject_mask_outlier", "subject_displaced",
    ]
    for p in photos:
        for k in derived_keys:
            p.pop(k, None)


def _make_summary(encounters, all_photos):
    """Build summary stats dict from triage results."""
    confirmation_counts = _count_raw_confirmation_units(encounters)
    return {
        "total_photos": len(all_photos),
        "encounter_count": len(encounters),
        "burst_count": sum(e.get("burst_count", 0) for e in encounters),
        "keep_count": sum(1 for p in all_photos if p.get("label") == "KEEP"),
        "review_count": sum(1 for p in all_photos if p.get("label") == "REVIEW"),
        "reject_count": sum(1 for p in all_photos if p.get("label") == "REJECT"),
        "rarity_protected": sum(
            1 for p in all_photos if p.get("rarity_protected")
        ),
        **confirmation_counts,
    }


def _confirmed_species_entries(photo):
    """Keep every identity represented by a confirmed display name."""
    from keyword_normalization import keyword_match_key
    from pipeline_results import photo_confirmed_species_list

    identities = defaultdict(list)
    for entry in photo.get("confirmed_species_identities") or []:
        if entry["key"] not in identities[entry["name"]]:
            identities[entry["name"]].append(entry["key"])
    entries = []
    seen = set()
    for name in photo_confirmed_species_list(photo):
        if name not in identities:
            entries.append((name, "name:" + keyword_match_key(name)))
        elif name not in seen:
            entries.extend((name, key) for key in identities[name])
        seen.add(name)
    return entries


def _photo_species_keysets(photos):
    """Per-photo identity sets of confirmed species (empty set = unconfirmed)."""
    return [frozenset(key for _, key in _confirmed_species_entries(photo)) for photo in photos]


def _shared_confirmed_species(photos):
    """Shared confirmed identities, retaining the first tagged photo's names."""
    tagged = [entries for photo in photos if (entries := _confirmed_species_entries(photo))]
    if not tagged:
        return []
    common = set.intersection(*({key for _, key in entries} for entries in tagged))
    return [name for name, key in tagged[0] if key in common]


def _ordered_shared_species(shared: list[str], preferred_order: list[str], *, has_identities: bool) -> list[str]:
    """Place preferred names first without dropping same-name identities."""
    from keyword_normalization import keyword_match_key
    from pipeline_results import species_key_set

    if not has_identities:
        # Keep the legacy name-only normalization, including duplicate names.
        shared_keys = species_key_set(shared)
        first = [name for name in preferred_order if name and species_key_set([name]) <= shared_keys]
        first_keys = species_key_set(first)
        return first + [name for name in shared if not species_key_set([name]) <= first_keys]
    remaining = list(shared)
    first = []
    for name in preferred_order:
        if not name:
            continue
        match = next((i for i, current in enumerate(remaining)
                      if keyword_match_key(current) == keyword_match_key(name)), None)
        if match is not None:
            first.append(name)
            remaining.pop(match)
    return first + remaining


def derive_burst_override(photos, preferred_order=None):
    """Burst ``species_override`` implied by its frames' confirmed species.

    The rule :func:`serialize_results` applies on regroup, shared with the
    undo/redo refresh and the encounter-scoped confirm so a burst's cached
    set never contradicts its frames: every frame tagged and sharing a
    species → a confirmed override for the shared set; every frame tagged
    but nothing shared, or every frame untagged → the explicit-empty
    sentinel (so the burst does not inherit the encounter's baseline and
    re-advertise a species its frames no longer carry); otherwise ``None``
    (inherit the encounter).

    ``preferred_order`` (a species list) puts those names first in the
    shared list, so the entry the user just confirmed stays the primary.
    """
    from pipeline_results import (
        build_species_override,
        empty_species_override,
        photo_confirmed_species_list,
    )

    if not photos:
        return None
    if _photos_uniformly_confirmed(photos):
        shared = _shared_confirmed_species(photos)
        if preferred_order:
            shared = _ordered_shared_species(
                shared, preferred_order, has_identities=any(p.get("confirmed_species_identities") for p in photos),
            )
        return build_species_override(shared)
    if all(photo_confirmed_species_list(p) for p in photos):
        return empty_species_override()
    if all(not photo_confirmed_species_list(p) for p in photos):
        return empty_species_override()
    return None


def _photos_uniformly_confirmed(photos):
    """True when every photo is tagged and they all share a species.

    A burst is confirmed as the species every frame carries. A frame that
    also carries an extra subject ([Wigeon, Teal] beside [Teal]) does not
    make the burst unconfirmed — the user confirmed Teal on all of it, and
    the extra shows up in that frame's own list and rapid review's
    "Mixed species" chip. Requiring identical sets would flip such bursts
    back to unconfirmed on the next regroup, right after an explicit
    confirm, and would count every stray legacy tag as review work.
    """
    keysets = _photo_species_keysets(photos)
    return bool(photos) and all(keysets) and bool(
        _shared_confirmed_species(photos)
    )


def _count_raw_confirmation_units(encounters):
    """Count confirmed/unconfirmed review units in raw encounter structures.

    The review page hides confirmed items at the burst level when bursts are
    present, otherwise at the encounter level. Mirror that unit here so the
    summary bar matches the user's review workload.
    """
    confirmed = 0
    unconfirmed = 0
    for enc in encounters:
        bursts = enc.get("bursts") or []
        if bursts:
            for burst in bursts:
                if _photos_uniformly_confirmed(burst):
                    confirmed += 1
                else:
                    unconfirmed += 1
        elif _photos_uniformly_confirmed(enc.get("photos", [])):
            confirmed += 1
        else:
            unconfirmed += 1
    return {
        "confirmed_count": confirmed,
        "unconfirmed_count": unconfirmed,
    }


def _serialized_burst_confirmed(enc, burst):
    ovr = burst.get("species_override") if isinstance(burst, dict) else None
    if ovr:
        return bool(ovr.get("confirmed"))
    return bool(enc.get("species_confirmed"))


def _count_serialized_confirmation_units(encounters):
    """Count confirmed/unconfirmed review units in cached JSON results."""
    confirmed = 0
    unconfirmed = 0
    for enc in encounters:
        bursts = enc.get("bursts") or []
        if bursts:
            for burst in bursts:
                if _serialized_burst_confirmed(enc, burst):
                    confirmed += 1
                else:
                    unconfirmed += 1
        elif enc.get("species_confirmed"):
            confirmed += 1
        else:
            unconfirmed += 1
    return {
        "confirmed_count": confirmed,
        "unconfirmed_count": unconfirmed,
    }


def refresh_serialized_summary(results):
    """Recompute cached summary counts in place and return the summary."""
    photos = results.get("photos", []) or []
    encounters = results.get("encounters", []) or []
    summary = results.setdefault("summary", {})
    summary["total_photos"] = len(photos)
    summary["encounter_count"] = len(encounters)
    summary["burst_count"] = sum(e.get("burst_count", 0) for e in encounters)
    summary["keep_count"] = sum(1 for p in photos if p.get("label") == "KEEP")
    summary["review_count"] = sum(1 for p in photos if p.get("label") == "REVIEW")
    summary["reject_count"] = sum(1 for p in photos if p.get("label") == "REJECT")
    summary["rarity_protected"] = sum(1 for p in photos if p.get("rarity_protected"))
    summary.update(_count_serialized_confirmation_units(encounters))
    return summary


def reflow(encounters, config=None):
    """Re-run only stages 4-6 (scoring + selection + triage) on existing grouping.

    This is the fast path for threshold tuning — no model inference, no regrouping,
    just re-score and re-triage from cached features. Runs in milliseconds.

    Args:
        encounters: list of encounter dicts (with 'photos' and 'bursts' intact)
        config: dict with scoring/selection threshold overrides

    Returns:
        dict with encounters, photos, summary (same format as run_full_pipeline)
    """
    # Clear old derived scores so they're recomputed fresh
    for enc in encounters:
        _clear_derived_scores(enc.get("photos", []))
        for burst in enc.get("bursts", []):
            if isinstance(burst, list):
                _clear_derived_scores(burst)

    encounters, all_photos = run_triage(encounters, config=config)

    summary = _make_summary(encounters, all_photos)
    log.info(
        "Reflow: %d KEEP, %d REVIEW, %d REJECT",
        summary["keep_count"],
        summary["review_count"],
        summary["reject_count"],
    )

    return {
        "encounters": encounters,
        "photos": all_photos,
        "summary": summary,
    }


def _build_species_predictions(photos):
    """Build per-model species prediction breakdown from a list of photo dicts.

    Returns a list of dicts sorted by total count descending, each with:
        species, count, avg_confidence, models: [{model, confidence, photo_count}]
    """
    from species_identity import species_entry_key
    model_data = defaultdict(lambda: defaultdict(lambda: {"confs": [], "count": 0}))
    display_names = {}
    identity_keys = set()
    for p in photos:
        for entry in (p.get("species_top5") or []):
            sp_name = species_entry_key(entry)
            display_names[sp_name] = entry[0]
            if len(entry) > 3:
                identity_keys.add(sp_name)
            sp_conf = entry[1]
            sp_model = entry[2] if len(entry) > 2 else "unknown"
            model_data[sp_name][sp_model]["confs"].append(sp_conf)
            model_data[sp_name][sp_model]["count"] += 1

    result = []
    for sp_name in sorted(model_data, key=lambda s: sum(
        d["count"] for d in model_data[s].values()
    ), reverse=True):
        models = []
        total_count = 0
        total_conf_sum = 0.0
        total_conf_count = 0
        for model_name, data in sorted(model_data[sp_name].items()):
            avg_conf = sum(data["confs"]) / len(data["confs"])
            models.append({
                "model": model_name,
                "confidence": round(avg_conf, 4),
                "photo_count": data["count"],
            })
            total_count += data["count"]
            total_conf_sum += sum(data["confs"])
            total_conf_count += len(data["confs"])
        result.append({
            "species": display_names[sp_name],
            **({"species_key": sp_name} if sp_name in identity_keys else {}),
            "count": total_count,
            "avg_confidence": round(total_conf_sum / total_conf_count, 4) if total_conf_count else 0,
            "models": models,
        })
    return result


def _prior_empty_burst_photo_ids(prior_results):
    """Return the photo ids the prior cache recorded in explicit-empty bursts.

    A regrouped burst whose photos are all untagged in the DB AND
    every one of them was in an explicit-empty burst before keeps the
    sentinel; anything else is an ordinary unconfirmed burst.
    """
    prior_empty_photo_ids = set()
    if isinstance(prior_results, dict):
        for prior_enc in prior_results.get("encounters", []) or []:
            for prior_burst in prior_enc.get("bursts") or []:
                ovr = prior_burst.get("species_override")
                if (
                    isinstance(ovr, dict)
                    and isinstance(ovr.get("species_list"), list)
                    and not ovr["species_list"]
                    and not ovr.get("confirmed")
                ):
                    prior_empty_photo_ids.update(
                        prior_burst.get("photo_ids") or []
                    )
    return prior_empty_photo_ids


def _clean_serialized_photo(p):
    """Strip non-serializable fields from a photo dict."""
    cleaned = {}
    for k, v in p.items():
        if isinstance(v, np.ndarray):
            continue  # skip embedding arrays
        if isinstance(v, np.floating | np.integer):
            cleaned[k] = float(v)
        else:
            cleaned[k] = v
    return cleaned


def _most_frequent_confirmed_species(photo_species):
    """Return the most frequent non-empty species in ``photo_species``.

    Ties are broken by first appearance in photo order, so the pick is
    deterministic. Returns None when no entry is set.
    """
    counts = defaultdict(int)
    first_index = {}
    for idx, s in enumerate(photo_species):
        if s:
            counts[s] += 1
            first_index.setdefault(s, idx)
    if not counts:
        return None
    return max(
        counts,
        key=lambda s: (counts[s], -first_index[s]),
    )


def _encounter_confirmed_species(photos_list):
    """Return ``(confirmed_species, confirmed_species_list, species_confirmed)``
    for a serialized encounter built from ``photos_list``.
    """
    # An encounter is confirmed only when every photo shares the same
    # confirmed_species. Threshold-slider regrouping can merge a confirmed
    # encounter with an unconfirmed (or differently-confirmed) neighbor;
    # in that case the merged encounter must stay visible for review
    # rather than inheriting the confirmed flag from an arbitrary photo.
    # confirmed_species is still surfaced as the dominant prior species so
    # the /api/encounters/species endpoint can find the keyword to untag
    # when the user re-confirms.
    photo_species = [p.get("confirmed_species") for p in photos_list]
    if _photos_uniformly_confirmed(photos_list):
        # Every photo is tagged and they share at least one species:
        # confirmed as the shared set (one or several), with the first
        # entry as the legacy single-valued primary.
        enc_confirmed_list = _shared_confirmed_species(photos_list)
        enc_confirmed = enc_confirmed_list[0]
        species_confirmed_flag = True
    else:
        # Mixed/partial encounter. Prefer the species every tagged photo
        # shares (a frame tagged [Wigeon, Teal] beside one tagged [Teal]
        # is a Teal encounter with an extra subject on one frame, not a
        # Wigeon one): that is the honest baseline for the confirm
        # endpoint's previous_species and for rapid review's apply diff,
        # and it keeps a flag-only apply from re-tagging the second
        # frame with a species it never had. Only when the tagged photos
        # share nothing does the most-frequent primary decide.
        enc_confirmed = None
        enc_confirmed_list = _shared_confirmed_species(photos_list)
        if enc_confirmed_list:
            enc_confirmed = enc_confirmed_list[0]
        confirmed_set = {s for s in photo_species if s}
        # Tie-break the fallback by first appearance in photo order. Set
        # iteration order is not stable across processes, so iterating
        # confirmed_set directly would feed /api/encounters/species an
        # arbitrary previous_species and untag an unpredictable keyword
        # on re-confirm.
        if enc_confirmed is None and confirmed_set:
            enc_confirmed = _most_frequent_confirmed_species(photo_species)
            enc_confirmed_list = [enc_confirmed]
        species_confirmed_flag = False
    return enc_confirmed, enc_confirmed_list, species_confirmed_flag


def _burst_species_override(burst, burst_ids, prior_empty_photo_ids):
    """Derive a serialized burst's ``species_override`` from its photos."""
    from pipeline_results import (
        build_species_override,
        empty_species_override,
        photo_confirmed_species_list,
    )

    if _photos_uniformly_confirmed(burst):
        return build_species_override(
            _shared_confirmed_species(burst),
        )
    elif burst and all(
        photo_confirmed_species_list(p) for p in burst
    ):
        # Every frame tagged, nothing shared: the burst's own
        # set is empty. The sentinel keeps it from inheriting
        # the encounter's baseline (see the refresh helper).
        return empty_species_override()
    elif (
        prior_empty_photo_ids
        and burst_ids
        and all(
            not photo_confirmed_species_list(p) for p in burst
        )
        and all(pid in prior_empty_photo_ids for pid in burst_ids)
    ):
        # All photos are untagged AND every one of them was in
        # an explicit-empty burst before this regroup — keep the
        # sentinel so the burst does not inherit the encounter's
        # species and get its removed tag re-applied on the next
        # rapid/classic review apply.
        return empty_species_override()
    return None


def _serialize_encounter(enc, prior_empty_photo_ids):
    """Serialize one encounter (and its bursts) for :func:`serialize_results`."""
    photos_list = enc.get("photos", [])
    enc_confirmed, enc_confirmed_list, species_confirmed_flag = (
        _encounter_confirmed_species(photos_list)
    )

    species_votes = _build_species_predictions(photos_list)

    s_enc = {
        "species": enc.get("species"),
        "confirmed_species": enc_confirmed,
        "confirmed_species_list": enc_confirmed_list,
        "species_predictions": species_votes,
        "species_confirmed": species_confirmed_flag,
        "photo_count": enc.get("photo_count"),
        "burst_count": enc.get("burst_count"),
        "time_range": enc.get("time_range"),
        "photo_ids": [p["id"] for p in photos_list],
        # Count photos with no EXIF timestamp (scan I/O errors / unreadable
        # files). The review page badges encounters where this is non-zero
        # so the user knows the group was assembled by file order, not time.
        "missing_timestamp_count": sum(
            1 for p in photos_list if not p.get("timestamp")
        ),
    }
    # Surface per-cut-point trace when run_full_pipeline was invoked with
    # emit_trace=True (e.g. from /api/pipeline/regroup-live so the
    # pipeline-review sidebar can show how each encounter was formed).
    if enc.get("visual_neighbor_photo_ids"):
        s_enc["visual_neighbor_photo_ids"] = enc["visual_neighbor_photo_ids"]
    if "trace" in enc:
        s_enc["trace"] = enc["trace"]
    if "focus_cohorts" in enc:
        s_enc["focus_cohorts"] = enc["focus_cohorts"]
    if "bursts" in enc:
        s_enc["bursts"] = []
        for burst in enc["bursts"]:
            burst_ids = [p["id"] for p in burst]
            # Derive species_override from per-photo confirmations so that
            # burst-confirmed indicators survive a regroup. Leaving it None
            # would wipe per-burst confirmation state every time a slider
            # moved even though the underlying tags persist.
            burst_override = _burst_species_override(
                burst, burst_ids, prior_empty_photo_ids,
            )
            s_enc["bursts"].append({
                "photo_ids": burst_ids,
                "species_predictions": _build_species_predictions(burst),
                "species_override": burst_override,
            })
    return s_enc


def serialize_results(results, prior_results=None):
    """Serialize pipeline results to a JSON-safe dict.

    Strips numpy arrays and non-serializable objects so results
    can be saved to disk or returned via API.

    Args:
        results: dict from run_full_pipeline()
        prior_results: previously-serialized cache, which preserves the
            explicit-empty burst sentinel across regroups. When a burst had
            its last species removed, the endpoint records
            ``empty_species_override()`` so the untagged photos do not
            inherit the encounter's species. A regroup that rebuilds bursts
            from DB photos alone cannot tell that "no tags" from an
            explicit clear apart from "never touched" — pass the prior
            cache so those photos keep the sentinel.

    Returns:
        JSON-serializable dict
    """
    # Photo ids the prior cache recorded as belonging to an explicit-empty
    # burst; a regrouped burst made only of them keeps the sentinel.
    prior_empty_photo_ids = _prior_empty_burst_photo_ids(prior_results)

    serialized_encounters = []
    for enc in results["encounters"]:
        serialized_encounters.append(
            _serialize_encounter(enc, prior_empty_photo_ids)
        )

    out = {
        "encounters": serialized_encounters,
        "photos": [_clean_serialized_photo(p) for p in results["photos"]],
        "summary": results["summary"],
    }
    if results.get("review_mode"):
        out["review_mode"] = results["review_mode"]
    # miss_computed_at is attached by pipeline_job's miss_stage and
    # consumed by pipeline_review's "Review misses" shortcut to gate
    # on actual recomputation in this run. Pass it through when the
    # caller has injected it into results (reflow/regroup-live read
    # it from the cache so the shortcut stays visible after a tweak).
    if results.get("miss_computed_at"):
        out["miss_computed_at"] = results["miss_computed_at"]
    return out


def save_results(results, cache_dir, workspace_id, preserve_miss_marker=True):
    """Save serialized pipeline results to a JSON cache file.

    Args:
        results: dict from run_full_pipeline()
        cache_dir: directory containing the database (e.g. ~/.vireo/)
        workspace_id: catalog key
        preserve_miss_marker: when True (default) and the new results
            lack ``miss_computed_at``, carry the previous cache's marker
            forward. Set False for pipelines that produce a
            semantically-fresh cache the prior miss stage cannot describe
            (e.g. the identify/species-only path), so Pipeline Review
            doesn't surface stale misses from an earlier full run.

    Returns:
        path to the saved JSON file
    """
    path = _results_cache_path(cache_dir, workspace_id)
    # Load the prior cache once: serialize_results uses it to preserve the
    # explicit-empty burst sentinel across regroups, and the miss-marker
    # carry-forward below reads the same file.
    existing = _load_results_json(path) if os.path.exists(path) else None
    serialized = serialize_results(results, prior_results=existing)
    # Preserve miss_computed_at across reflow/regroup-live saves: it's
    # written by pipeline_job's miss_stage and gates the review UI's
    # "Review misses" shortcut on whether misses were recomputed in
    # this pipeline run. reflow/regroup-live don't touch miss flags,
    # so overwriting this marker with a fresh save would make the
    # shortcut hide itself after every threshold tweak.
    if (
        preserve_miss_marker
        and "miss_computed_at" not in serialized
        and existing
        and existing.get("miss_computed_at")
    ):
        serialized["miss_computed_at"] = existing["miss_computed_at"]
    _atomic_json_dump(serialized, path)
    log.info("Processing results saved to %s", path)
    return path


def attach_species_identities(data, resolver):
    """Give review comparisons a stable key while retaining editable keyword text."""
    names = set()
    source_keys = defaultdict(set)
    if resolver.db is not None:
        by_photo = resolver.db.photo_species.get_species_for_photos(
            [p["id"] for p in data.get("photos", [])], include_identities=True,
        )
        for photo in data.get("photos", []):
            photo["confirmed_species_identities"] = by_photo.get(photo["id"], [])

    def collect(container):
        for field in ("confirmed_species",):
            if container.get(field):
                names.add(container[field])
        names.update(container.get("confirmed_species_list") or [])
        for entry in container.get("species_top5") or []:
            if entry:
                names.add(entry[0])
                if len(entry) > 3:
                    source_keys[entry[0]].add(entry[3])
        for entry in container.get("species_predictions") or []:
            if entry.get("species"):
                names.add(entry["species"])

    for photo in data.get("photos", []):
        collect(photo)
    for enc in data.get("encounters", []):
        collect(enc)
        if enc.get("species"):
            names.add(enc["species"][0])
        for burst in enc.get("bursts", []):
            # Legacy caches store a burst as a raw photo-id array with no
            # species fields of its own; its photos are already collected
            # above, so there is nothing more to read from it.
            if not isinstance(burst, dict):
                continue
            collect(burst)
            override = burst.get("species_override") or {}
            if override.get("species"):
                names.add(override["species"])
            names.update(override.get("species_list") or [])
    source_identities = {
        name: {"key": next(iter(keys)), "display_name": name}
        for name, keys in source_keys.items() if len(keys) == 1
    }
    data["species_identities"] = {
        name: source_identities.get(name) or {"key": resolver.resolve(name).key, "display_name": resolver.resolve(name).display_name}
        for name in names if name
    }


def normalize_cached_species(data, resolver):
    """Refresh derived names on read, without rewriting confirmed keywords."""
    from encounters import encounter_species_label

    photo_map = {p["id"]: p for p in data.get("photos", [])}
    changed = False
    for photo in photo_map.values():
        containers = [photo, *photo.get("subjects", [])]
        for container in containers:
            field = "species_top5" if container is photo else "predictions"
            entries = container.get(field) or []
            normalized = []
            for entry in entries:
                # A serialized key is primary evidence; never re-infer its
                # taxon from the display label during a cache read.
                key = entry[3] if len(entry) > 3 else ""
                if key.startswith("taxon:"):
                    tid = int(key.split(":", 1)[1])
                    raw_name = entry[0].removesuffix(f" (taxon {tid})")
                    identity = resolver.resolve(raw_name, source={"taxon_id": tid})
                    name = identity.display_name if identity.scientific_name else entry[0]
                elif key.startswith("scientific:"):
                    identity = resolver.resolve(entry[0], scientific_name=key.split(":", 1)[1])
                    # Comparison keys are case-folded, not display spellings.
                    name = identity.display_name if identity.taxon_id is not None else entry[0]
                else:
                    name = resolver.resolve(entry[0]).display_name
                changed |= name != entry[0]
                normalized.append([name, *entry[1:]])
            if entries:
                container[field] = normalized
    if not changed:
        return
    for enc in data.get("encounters", []):
        photos = [photo_map[pid] for pid in enc.get("photo_ids", []) if pid in photo_map]
        if photos:
            enc["species"] = list(encounter_species_label(photos))
            enc["species_predictions"] = _build_species_predictions(photos)
        for burst in enc.get("bursts", []):
            # Legacy raw photo-id arrays carry no per-burst predictions or
            # override to refresh.
            if not isinstance(burst, dict):
                continue
            burst_photos = [photo_map[pid] for pid in burst.get("photo_ids", []) if pid in photo_map]
            if burst_photos:
                burst["species_predictions"] = _build_species_predictions(burst_photos)
            override = burst.get("species_override")
            if (override and not override.get("confirmed") and override.get("species")
                    and "species_list" not in override):
                override["species"] = resolver.resolve(override["species"]).display_name
    data["species_names_refreshed"] = True


def load_results(cache_dir, workspace_id, db=None, *, prune_missing=False, persist_refresh=True,
                 effective_config=None, mask_isfile=os.path.isfile):
    """Load pipeline results from a JSON cache file.

    Args:
        cache_dir: directory containing the database
        workspace_id: catalog key
        prune_missing: reconcile the snapshot against library membership
        persist_refresh: save routine rescoring for subsequent raw readers.
            Cull projects it in memory. Queued repairs always persist.
        effective_config: settings already resolved by the caller for this read
        mask_isfile: allow a response cache to track mask availability checks

    Returns:
        dict or None if no cache exists
    """
    if db is not None:
        if db.catalog_key != workspace_id:
            raise ValueError("Saved review does not match the library")
        from pipeline_locks import acquire_workspace_regroup
        from services.review_refresh import refresh_pending
        from services.saved_review import refresh_saved_suggestions
        # Structural edits use this same lock: do not overwrite a detach or
        # confirmation that lands while current evidence is being loaded.
        with acquire_workspace_regroup(workspace_id):
            data = load_results_raw(cache_dir, workspace_id)
            if prune_missing and data is not None and prune_missing_photos(cache_dir, workspace_id, db, data=data):
                data = load_results_raw(cache_dir, workspace_id)
            consumed = refresh_pending(db, data, cache_dir, effective_config, full_review=True)
            if data is not None and not consumed:
                previous = json.dumps(data, sort_keys=True) if persist_refresh else None
                refresh_saved_suggestions(db, data, effective_config=effective_config, mask_isfile=mask_isfile)
                if persist_refresh and json.dumps(data, sort_keys=True) != previous:
                    save_results_raw(data, cache_dir, workspace_id)
    else:
        data = load_results_raw(cache_dir, workspace_id)
    if data is None:
        return None
    if db is not None:
        from species_identity import SpeciesResolver
        resolver = SpeciesResolver(db=db)
        normalize_cached_species(data, resolver)
        attach_species_identities(data, resolver)
    refresh_serialized_summary(data)
    return data


def prune_missing_photos(cache_dir, workspace_id, db, *, data=None):
    """Self-heal pass: drop cached photo IDs no longer visible in the library.

    The pipeline review page renders a card per cached photo and requests
    ``/thumbnails/<id>.jpg`` for each. When a photo was deleted before
    ``prune_results`` was wired into ``catalog_deletion.delete_photos`` (commit 5ad83fa),
    the cache file kept its ID, the page rendered an orphan card, and the
    thumbnail route correctly 404'd because the photo row is gone. Reading
    the cache should therefore reconcile against the DB and quietly drop
    IDs that are no longer present, so an old cache converges to clean
    state on the next read.

    Presence is scoped to the library via ``workspace_folders``:
    a photo whose folder has been unlinked from the library is treated
    the same as a hard-deleted row. Otherwise unlinking a folder leaves
    orphan cards behind and ``/thumbnails/<id>.jpg`` regen still fails
    because thumbnail source resolution itself is library-scoped.

    The ``IN (...)`` lookup is chunked to stay under SQLite's default
    bound-parameter cap (``SQLITE_LIMIT_VARIABLE_NUMBER``, typically 999):
    a library cache with more entries than that would otherwise raise
    ``OperationalError: too many SQL variables`` and turn a recoverable
    stale-cache state into a hard 500 on ``GET /api/pipeline/results``.

    Returns True if the cache was rewritten, False otherwise.
    """
    if data is None:
        data = load_results_raw(cache_dir, workspace_id)
    if data is None:
        return False
    cached_ids = [p.get("id") for p in data.get("photos", []) if p.get("id") is not None]
    if not cached_ids:
        return False
    present = db.pipeline_features.present_workspace_photo_ids(workspace_id, cached_ids)
    missing = [pid for pid in cached_ids if pid not in present]
    if not missing:
        return False
    log.info(
        "Review cache for catalog %s references %d deleted photo(s); pruning",
        workspace_id, len(missing),
    )
    return prune_results(cache_dir, workspace_id, missing)


def prune_results(cache_dir, workspace_id, deleted_ids):
    """Remove deleted photo IDs from the cached pipeline results in place.

    Strips the IDs from the top-level photos list, every encounter's
    photo_ids, and every burst's photo_ids. Encounters and bursts that
    end up empty are dropped. photo_count, burst_count, and the
    top-level summary are recomputed from survivors so the review page
    reflects the current state.

    Returns True if the cache was rewritten, False if nothing changed
    (no cache file, empty input, or no overlap with the cache).
    """
    if not deleted_ids:
        return False
    path = _results_cache_path(cache_dir, workspace_id)
    data = _load_results_json(path)
    if data is None:
        return False

    deleted = set(deleted_ids)
    cached_ids = {p.get("id") for p in data.get("photos", [])}
    if cached_ids.isdisjoint(deleted):
        return False

    data["photos"] = [p for p in data.get("photos", []) if p.get("id") not in deleted]

    # Timestamp lookup over survivors, so missing_timestamp_count can be
    # recomputed per encounter after deletions (the ⚠ badge would otherwise
    # show the pre-deletion count).
    timestamp_by_id = {p.get("id"): p.get("timestamp") for p in data["photos"]}

    pruned_encounters = []
    for enc in data.get("encounters", []):
        original_ids = enc.get("photo_ids", [])
        enc["photo_ids"] = [pid for pid in original_ids if pid not in deleted]
        if len(enc["photo_ids"]) != len(original_ids):
            enc.pop("trace", None)
            enc.pop("visual_neighbor_photo_ids", None)
        if "bursts" in enc:
            kept_bursts = []
            for burst in enc["bursts"]:
                ids = burst.get("photo_ids", []) if isinstance(burst, dict) else burst
                surviving = [pid for pid in ids if pid not in deleted]
                if surviving:
                    kept_bursts.append({**burst, "photo_ids": surviving} if isinstance(burst, dict) else surviving)
            enc["bursts"] = kept_bursts
            enc["burst_count"] = len(kept_bursts)
        if not enc["photo_ids"]:
            continue
        enc["photo_count"] = len(enc["photo_ids"])
        # Only recompute when the field is present, so pruning a cache written
        # before this field existed doesn't synthesize one.
        if "missing_timestamp_count" in enc:
            enc["missing_timestamp_count"] = sum(
                1 for pid in enc["photo_ids"] if not timestamp_by_id.get(pid)
            )
        pruned_encounters.append(enc)
    data["encounters"] = pruned_encounters

    refresh_serialized_summary(data)

    _atomic_json_dump(data, path)
    log.info(
        "Review cache pruned at %s: removed %d photo(s)",
        path,
        len(cached_ids & deleted),
    )
    return True


def load_results_raw(cache_dir, workspace_id, *, quarantine=True):
    """Load raw (already serialized) pipeline results JSON dict.

    Unlike load_results, this returns the dict exactly as stored on disk,
    for in-place mutation by structural edits (detach, species confirm).
    """
    path = _results_cache_path(cache_dir, workspace_id)
    return _load_results_json(path, quarantine=quarantine)


def _refresh_encounter_confirmed_species(enc, enc_photos):
    """Recompute a cached encounter's confirmed-species fields in place
    from its photos' fresh ``confirmed_species`` / ``confirmed_species_list``.
    """
    if _photos_uniformly_confirmed(enc_photos):
        enc_confirmed_list = _shared_confirmed_species(enc_photos)
        enc["confirmed_species"] = enc_confirmed_list[0] if enc_confirmed_list else None
        enc["confirmed_species_list"] = enc_confirmed_list
        enc["species_confirmed"] = bool(enc_confirmed_list)
    else:
        enc_confirmed_list = _shared_confirmed_species(enc_photos)
        if enc_confirmed_list:
            enc["confirmed_species"] = enc_confirmed_list[0]
            enc["confirmed_species_list"] = enc_confirmed_list
        else:
            # Fall back to the most-frequent primary, tie-broken by first
            # appearance so the pick is deterministic (matches
            # serialize_results).
            photo_species = [p.get("confirmed_species") for p in enc_photos]
            top = _most_frequent_confirmed_species(photo_species)
            if top is not None:
                enc["confirmed_species"] = top
                enc["confirmed_species_list"] = [top]
            else:
                enc["confirmed_species"] = None
                enc["confirmed_species_list"] = []
        enc["species_confirmed"] = False


def refresh_cache_species_for_photos(
    cache_dir, workspace_id, species_by_photo, photos_only=False, *, identities_by_photo=None,
):
    """Rewrite the on-disk pipeline cache so its per-photo, per-burst, and
    per-encounter species fields match ``species_by_photo`` — a
    ``{photo_id: [name, ...]}`` mapping as returned by
    ``db.photo_species.get_species_for_photos``.

    Called after undo / redo of a species-affecting edit (``keyword_add``,
    ``keyword_remove``, ``species_replace``, ``prediction_accept``): the DB
    tags flip back to what they were, but the pipeline cache still reflects
    the confirm/remove that the edit route wrote in-place. Without this,
    reloading Process / Rapid Review shows a stale confirmed set even
    though the keyword is once again attached (or gone).

    An affected burst's ``species_override`` is rebuilt from its fresh
    photo species, mirroring what :func:`serialize_results` would produce:
    every photo confirmed as the same set → a confirmed override; every
    photo empty → the explicit-empty sentinel (so the burst does not
    silently re-inherit the encounter's confirmed species); non-uniform →
    ``None`` (inherit encounter). Encounters recompute their
    ``confirmed_species`` / ``confirmed_species_list`` /
    ``species_confirmed`` the same way.

    Returns True when the cache changed on disk, False otherwise (no
    cache, no overlap with the affected ids, or already in sync).
    """

    if not species_by_photo:
        return False
    path = _results_cache_path(cache_dir, workspace_id)
    data = _load_results_json(path)
    if data is None:
        return False

    affected = set(species_by_photo)
    cached_ids = {p.get("id") for p in data.get("photos", [])}
    touched_ids = cached_ids & affected
    if not touched_ids:
        return False

    for p in data.get("photos", []):
        if p.get("id") not in touched_ids:
            continue
        names = [n for n in (species_by_photo.get(p["id"]) or []) if n]
        p["confirmed_species"] = names[0] if names else None
        p["confirmed_species_list"] = list(names)
        if identities_by_photo is not None:
            p["confirmed_species_identities"] = list(identities_by_photo.get(p["id"]) or [])

    photos_by_id = {p.get("id"): p for p in data.get("photos", [])}
    for enc in data.get("encounters", []) if not photos_only else []:
        enc_photo_ids = enc.get("photo_ids") or []
        if not any(pid in touched_ids for pid in enc_photo_ids):
            continue
        enc_photos = [
            photos_by_id[pid] for pid in enc_photo_ids if pid in photos_by_id
        ]
        for burst in enc.get("bursts") or []:
            b_ids = burst.get("photo_ids") or []
            if not any(pid in touched_ids for pid in b_ids):
                continue
            b_photos = [
                photos_by_id[pid] for pid in b_ids if pid in photos_by_id
            ]
            if not b_photos:
                continue
            burst["species_override"] = derive_burst_override(b_photos)
        _refresh_encounter_confirmed_species(enc, enc_photos)

    refresh_serialized_summary(data)
    _atomic_json_dump(data, path)
    log.info(
        "Review cache species refreshed at %s: %d photo(s)",
        path,
        len(touched_ids),
    )
    return True


#: The per-photo cache fields that follow from the photo's retained
#: detections and their predictions. ``refresh_cache_predictions_for_photos``
#: rewrites exactly these from a fresh feature load.
_PHOTO_EVIDENCE_FIELDS = (
    "species_top5", "top_species_by_model", "subjects", "detection_box", "detection_conf",
    "subject_absent", "subject_present", "subject_uncertain",
    "weak_detection_context", "analysis_provenance", "non_subject_regions",
)
_PHOTO_CONTINUITY_FIELDS = ("grouping_species_top5", "isolated_species_context")


def refresh_cache_predictions_for_photos(db, cache_dir, workspace_id, photo_ids):
    """Rewrite the cached evidence of ``photo_ids`` from the catalog, in place.

    A subject verdict changes which of a photo's regions are retained, and
    with them the species evidence Process Review and Rapid Review read
    from the on-disk cache: the photo's ``species_top5`` and ``subjects``,
    its primary box, and the species label and vote breakdown of the
    encounter and burst it sits in. Reload those photos' features the way a
    regroup would and put only their fields back, so the rest of the cache
    (grouping, scores, confirmed species, review decisions) is untouched and
    no species is applied to any other frame.

    An unconfirmed burst candidate is re-derived from the burst's remaining
    evidence; a confirmed override is the user's and stays.

    Returns True when the cache changed on disk, False otherwise (no cache,
    or none of the photos are in it).
    """
    from encounters import encounter_species_label
    from pipeline_results import candidate_species_override

    path = _results_cache_path(cache_dir, workspace_id)
    data = _load_results_json(path)
    if data is None:
        return False
    photos_by_id = {p.get("id"): p for p in data.get("photos", [])}
    touched = [pid for pid in dict.fromkeys(photo_ids) if pid in photos_by_id]
    if not touched:
        return False
    fresh = {p["id"]: _clean_serialized_photo(p)
             for p in load_photo_features(db, photo_ids=touched)}
    for pid in touched:
        cached = photos_by_id[pid]
        source = fresh.get(pid)
        if source is None:
            # The photo left the library since the cache was written; its
            # evidence is no longer readable, which the review pages show
            # as a photo without subjects.
            source = {"species_top5": [], "top_species_by_model": {}, "subjects": [], "detection_box": None,
                      "detection_conf": None, "subject_absent": False,
                      "subject_present": False, "subject_uncertain": True,
                      "weak_detection_context": None, "analysis_provenance": None}
        for key in _PHOTO_EVIDENCE_FIELDS:
            cached[key] = source.get(key)
        for key in _PHOTO_CONTINUITY_FIELDS:
            if key in source:
                cached[key] = source[key]
            else:
                cached.pop(key, None)
    touched_set = set(touched)
    for enc in data.get("encounters", []):
        enc_ids = enc.get("photo_ids") or []
        if not any(pid in touched_set for pid in enc_ids):
            continue
        enc_photos = [photos_by_id[pid] for pid in enc_ids if pid in photos_by_id]
        enc["species"] = list(encounter_species_label(enc_photos))
        enc["species_predictions"] = _build_species_predictions(enc_photos)
        for burst in enc.get("bursts") or []:
            if not isinstance(burst, dict):
                continue
            burst_ids = burst.get("photo_ids") or []
            if not any(pid in touched_set for pid in burst_ids):
                continue
            burst_photos = [photos_by_id[pid] for pid in burst_ids if pid in photos_by_id]
            burst["species_predictions"] = _build_species_predictions(burst_photos)
            override = burst.get("species_override")
            if override and not override.get("confirmed") and "species_list" not in override:
                burst["species_override"] = candidate_species_override(
                    encounter_species_label(burst_photos)
                )
    refresh_serialized_summary(data)
    _atomic_json_dump(data, path)
    log.info("Review cache evidence refreshed at %s: %d photo(s)", path, len(touched))
    return True


def _count_stage_targets(db):
    """Return detection-aware target counts for review readiness.

    Masks, DINO embeddings, and species predictions are only expected for
    photos with a real detector box above the library threshold. Photos where
    the detector found no qualifying subject can still appear in review as
    subject-absent rejects, but rerunning mask/embedding/species stages will not
    fill those rows.
    """
    import config as cfg

    ws = db.catalog_key
    min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    detected = db.pipeline_features.count_detected_photos(ws, min_conf)

    return {"detected": detected}


def _count_usable_embeddings(db, expected_variant, detected_only=False):
    """Count library photos whose stored DINO embedding is usable under
    ``expected_variant`` — i.e. the same rule ``load_photo_features`` applies
    via :func:`_embedding_usable`. Without ``expected_variant`` we accept any
    non-null embedding (back-compat for callers that don't know the variant).
    """
    ws = db.catalog_key
    detection_min_conf = None
    if detected_only:
        import config as cfg
        detection_min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    features = db.pipeline_features

    if expected_variant is None:
        return features.count_subject_embeddings(
            ws, detection_min_conf=detection_min_conf,
        )

    try:
        from dino_embed import get_embedding_dim
        expected_bytes = get_embedding_dim(expected_variant) * 4
    except (ImportError, ValueError):
        # Unknown variant — only the exact-match branch can pass.
        return features.count_subject_embeddings(
            ws, detection_min_conf=detection_min_conf, variant=expected_variant,
        )

    return features.count_subject_embeddings(
        ws, detection_min_conf=detection_min_conf, variant=expected_variant,
        legacy_bytes=expected_bytes,
    )


def _count_eye_keypoint_attempts(db):
    """Count photos already evaluated by the current eye-keypoint model.

    Legacy successful rows may have ``eye_x`` but no fingerprint, so count
    those as attempted for review-readiness back-compat. New runs stamp the
    fingerprint even when no trusted eye is found.
    """
    import config as cfg

    ws = db.catalog_key
    min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    return db.pipeline_features.count_eye_keypoint_attempts(
        ws, min_conf, EYE_KP_FINGERPRINT_VERSION, rescue=stage_counts.weak_rescue_enabled(db),
    )


def _eye_keypoint_readiness_counts(db, total):
    """Return ``(eye_detect_enabled, eye_target, eye_attempts)`` for
    :func:`compute_review_readiness`.
    """
    import config as cfg

    # Use the *attemptable* count, not the loose mask+detection+prediction
    # eligible count: photos the stage skips at a pre-model gate
    # (out-of-scope taxonomy, classifier confidence below
    # eye_classifier_conf_gate) intentionally don't get an
    # eye_kp_fingerprint stamped, so they would otherwise sit in the gap
    # between target and attempts forever and trip the "computed without
    # eye keypoints" banner after every run. Mirrors the variant-aware
    # treatment of usable_embeddings in compute_review_readiness.
    # eye_classifier_conf_gate lives under the nested "pipeline" sub-dict
    # of the config (see config.DEFAULTS and the settings API round-trip
    # test), so reading it off the top level always returns the default
    # 0.5 even when the user has explicitly raised or lowered it in
    # settings — a silent bug that would re-introduce the same banner
    # lying this PR set out to fix. Mirrors how pipeline_job.py:3064-3066
    # reads the same key off the pipeline sub-dict before invoking the
    # eye stage.
    pipeline_cfg = db.get_effective_config(cfg.load()).get("pipeline", {})
    eye_conf_gate = config_value(pipeline_cfg, "eye_classifier_conf_gate", section="pipeline")
    eye_detect_enabled = bool(pipeline_cfg.get("eye_detect_enabled", False))
    eye_target = (
        stage_counts.count_eye_keypoint_attemptable(db, eye_conf_gate) if total else 0
    )
    eye_attempts = _count_eye_keypoint_attempts(db) if eye_target else 0
    return eye_detect_enabled, eye_target, eye_attempts


def compute_review_readiness(db, mask_threshold=0.25, dinov2_variant=None):
    """Classify whether the pipeline review page can render meaningful results.

    The Group stage of the pipeline is purely computational and reads
    features already cached in the DB. A "ready" workspace has the
    grouping cache already on disk; a "computable" workspace has enough
    features that calling /api/pipeline/regroup-live would produce a
    useful triage view; an "insufficient" workspace has too few masks
    for the result to be anything but a wall of REJECTs.

    Args:
        db: Database for the catalog
        mask_threshold: minimum fraction of photos that must have masks
            for the result to be computable (default 25%)
        dinov2_variant: currently configured DINOv2 variant name (e.g.
            ``"vit-b14"``). When set, embedding coverage is computed using
            the same variant-compatibility rule as ``load_photo_features``
            — embeddings stored under a mismatched variant don't count.
            Without this, after a user switches DINO variants stale
            embeddings would be reported as complete and the review page
            would silently render with no usable embeddings.

    Returns:
        {
            "state": "ready" | "computable" | "insufficient" | "empty",
            "total_photos": int,
            "with_masks": int,
            "with_sharpness": int,
            "with_embeddings": int,
            "with_eye_keypoints": int,
            "with_predictions": int,
            "eye_detect_enabled": bool,      # whether the optional eye stage is on
            "masks_required": int,           # fewest masked photos Review can rank (absent when empty)
            "missing_required": list[str],   # stages that block computation
            "enhancing_missing": list[str],  # stages that would improve quality
        }
    """
    cov = dashboard_stats.get_coverage_stats(db)
    total = cov["total"]
    targets = _count_stage_targets(db) if total else {
        "detected": 0,
    }
    detected_target = targets["detected"]
    # Once real detector output exists, masks/embeddings/species are expected
    # only for detector-backed subject photos. Before detection has produced
    # any eligible subject rows, fall back to total so first-run or legacy
    # partially-masked workspaces still surface incomplete feature coverage.
    feature_target = detected_target or total
    embedding_detected_only = detected_target > 0
    usable_embeddings = _count_usable_embeddings(
        db, dinov2_variant, detected_only=embedding_detected_only,
    )
    eye_detect_enabled, eye_target, eye_attempts = (
        _eye_keypoint_readiness_counts(db, total)
    )
    out = {
        "state": "empty",
        "total_photos": total,
        "with_masks": cov["mask"],
        "mask_target_photos": feature_target,
        "with_sharpness": cov["subject_sharpness"],
        "with_embeddings": usable_embeddings,
        "embedding_target_photos": feature_target,
        "with_eye_keypoints": cov["eye"],
        "with_eye_keypoint_attempts": eye_attempts,
        "eye_keypoint_target_photos": eye_target,
        # The eye stage is optional. The page says "Off" instead of a count
        # of photos nobody asked it to measure.
        "eye_detect_enabled": eye_detect_enabled,
        "with_predictions": cov["classified"],
        "prediction_target_photos": feature_target,
        "missing_required": [],
        "enhancing_missing": [],
    }
    if total == 0:
        return out

    _classify_review_readiness(
        out, cov,
        feature_target=feature_target,
        mask_threshold=mask_threshold,
        usable_embeddings=usable_embeddings,
        eye_detect_enabled=eye_detect_enabled,
        eye_attempts=eye_attempts,
        eye_target=eye_target,
    )
    return out


def _classify_review_readiness(
    out, cov, *, feature_target, mask_threshold, usable_embeddings,
    eye_detect_enabled, eye_attempts, eye_target,
):
    """Fill ``out``'s ``state``, ``missing_required`` and
    ``enhancing_missing`` for a non-empty workspace (see
    :func:`compute_review_readiness`).
    """
    # Required: enough photos have masks (otherwise pipeline rejects all).
    # Use ceiling so the gate honors the documented minimum fraction — e.g.
    # 1 mask out of 5 (20%) must classify as insufficient against a 25%
    # threshold, not slip through because int() floored 1.25 down to 1.
    required_masks = max(1, math.ceil(feature_target * mask_threshold))
    out["masks_required"] = required_masks
    if cov["mask"] < required_masks:
        out["state"] = "insufficient"
        out["missing_required"].append("masks")
        # Still surface enhancing_missing so the diagnostic is complete
    else:
        out["state"] = "computable"

    # Enhancing: per-stage gaps that would improve quality if filled
    if cov["mask"] < feature_target and "masks" not in out["missing_required"]:
        out["enhancing_missing"].append("masks_partial")
    if usable_embeddings < feature_target:
        out["enhancing_missing"].append("embeddings")
    # Only surface an eye-keypoint gap when the library has eye detection
    # turned on. Eye detection is off by default, and an eye-disabled
    # workspace's Process flow deliberately skips the stage, so warning that
    # results were "computed without eye keypoints and should re-run" would
    # tell the user their run is degraded because of a feature they chose
    # not to use — the exact kind of misleading readiness signal
    # CORE_PHILOSOPHY.md's "no black boxes" rule forbids.
    if eye_detect_enabled and eye_attempts < eye_target:
        out["enhancing_missing"].append("eye_keypoints")
    if cov["classified"] < feature_target:
        out["enhancing_missing"].append("species_predictions")


def rebuild_species_predictions(results, photo_ids):
    """Rebuild species_predictions for a subset of photos from cached results.

    Looks up the given photo_ids in results["photos"], extracts their
    species_top5 data, and returns a species_predictions list in the same
    format as serialize_results produces.

    Args:
        results: cached pipeline results dict (with "photos" list)
        photo_ids: list of photo IDs to include

    Returns:
        list of species prediction dicts
    """
    id_set = set(photo_ids)
    subset = [p for p in results.get("photos", []) if p.get("id") in id_set]
    return _build_species_predictions(subset)


def save_results_raw(results, cache_dir, workspace_id):
    """Save an already-serialized results dict back to the JSON cache."""
    refresh_serialized_summary(results)
    path = _results_cache_path(cache_dir, workspace_id)
    _atomic_json_dump(results, path)
    return path


# ---------------------------------------------------------------------------
# Eye-focus keypoint detection stage
# ---------------------------------------------------------------------------
#
# Runs between masking and scoring. For each photo with a subject mask and
# an in-scope (Aves or Mammalia) species classification, route to the
# appropriate ONNX keypoint model, run top-down keypoint detection, apply a
# three-gate trust policy, and persist raw (eye_x, eye_y, eye_conf,
# eye_tenengrad). Scoring picks these up downstream; the normalized
# eye_focus_score is computed ephemerally at scoring time.
#
# Gates:
#   1. Classifier confidence >= C AND species in {Aves, Mammalia}.
#   2. ONNX weights for the routed model present on disk (no auto-download
#      from the stage — weights are user-opt-in via the pipeline page).
#   3. Finite eye keypoint score >= T (raw model units, not probability).
#   4. Eye keypoint falls inside the subject mask.


_EYE_KEYPOINT_MODEL_FOR_CLASS = {
    "Aves": "superanimal-bird",
    "Mammalia": "superanimal-quadruped",
}


def compute_group_fingerprint(config):
    """Stable hash of the effective params that drive encounter + burst
    grouping in the library.

    Workspaces store the fingerprint observed at the last completed
    grouping run; the pipeline page treats != current as "Outdated".

    Mirrors the merge that ``segment_encounters`` and
    ``segment_bursts_for_encounters`` do at runtime: pipeline-level
    overrides under ``config["pipeline"]`` shadow ``encounters.DEFAULTS``
    and ``bursts.DEFAULTS`` for any matching key. Only keys present in
    those DEFAULTS dicts contribute to the hash, so unrelated pipeline
    settings (detector confidence, classifier model, etc.) don't bump
    the fingerprint. A feature-loading revision also invalidates results
    produced before contextual full-image rescue was available.
    """
    import hashlib
    import json

    import bursts
    import encounters

    pipeline_overrides = (config or {}).get("pipeline") or {}

    def _effective(defaults):
        return {k: pipeline_overrides.get(k, v) for k, v in defaults.items()}

    payload = {
        "encounters": _effective(encounters.DEFAULTS),
        "bursts": _effective(bursts.DEFAULTS),
        "contextual_full_image_rescue_version": 3,
        "animal_parts_version": 1,
    }
    from species_identity import resolution_identity
    payload["species_resolution"] = resolution_identity()
    blob = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha1(blob).hexdigest()[:16]


def eye_keypoint_stage_preflight(config):
    """Return a short skip reason if the eye-keypoint stage cannot do work.

    Returns None when the stage should run. Shared between
    detect_eye_keypoints_stage and the pipeline job so the job can avoid the
    O(N) eligibility join when the stage is going to short-circuit anyway.

    SuperAnimal weights are auto-downloaded by the pipeline job at stage
    start (mirroring SAM2/DINOv2), so a missing-weights state is no longer
    a preflight skip — only the explicit config flag is.
    """
    if not config.get("eye_detect_enabled", False):
        return "Disabled in config"
    return None


def _resolve_keypoint_model(db, photo_row):
    """Route a photo to a keypoint model name, or None if out of scope.

    Primary path: use ``taxonomy_class`` stored on the prediction — set by
    classifiers that resolve full iNat lineage. Fallback: look up the
    scientific name in the local taxa table and walk the parent chain with
    classify_to_keypoint_group.
    """
    tax_class = photo_row.get("taxonomy_class")
    if tax_class in _EYE_KEYPOINT_MODEL_FOR_CLASS:
        return _EYE_KEYPOINT_MODEL_FOR_CLASS[tax_class]
    # Fallback: species name -> taxa.inat_id -> classify_to_keypoint_group.
    name = photo_row.get("scientific_name") or photo_row.get("species")
    if not name:
        return None
    from taxonomy import classify_to_keypoint_group
    row = db.pipeline_features.taxon_by_name(name)
    if row is None:
        return None
    group = classify_to_keypoint_group(db, row[0] if not hasattr(row, "keys") else row["inat_id"])
    return _EYE_KEYPOINT_MODEL_FOR_CLASS.get(group)


def _load_mask_array(mask_path):
    """Load a saved SAM2 mask PNG as a boolean (H, W) array."""
    from PIL import Image
    mask_img = Image.open(mask_path).convert("L")
    return np.array(mask_img) > 127


def _mark_eye_attempted_without_eye(db, photo_id):
    """Stamp the eye-keypoint fingerprint with no trusted eye recorded."""
    # Stamp the current eye-keypoint fingerprint only after the model
    # has actually run and produced no trustworthy eye. Pre-model gates
    # (Gate 1: classifier confidence, taxonomy routing, missing weights,
    # missing image, etc.) depend on runtime settings or external state
    # the user can change, so stamping there would permanently filter
    # the photo out of future runs even after the user lowers the gate
    # or adds the missing model — a functional regression. Those photos
    # remain on the to-do list and are cheaply re-skipped on each run.
    with db.transaction():
        db.masks_features.update_pipeline_features(
            photo_id,
            PipelineFeatures(
                eye_x=None,
                eye_y=None,
                eye_conf=None,
                eye_tenengrad=None,
                eye_kp_fingerprint=EYE_KP_FINGERPRINT_VERSION,
            ),
        )


def _current_primary_mask_for_eye(db, row, iw, ih):
    """Return the photo's current subject mask at (ih, iw), or None.

    Must be called while holding ``acquire_photo_mask(row["id"])``. Returns
    None when ``row``'s detection is no longer the effective primary or the
    photo has no active mask.
    """
    # Resolve the effective primary the same way
    # ``list_photos_for_eye_keypoint_stage`` and both mask-extraction
    # paths do: the top-ordered non-full-image detection above the
    # library's current detector_confidence floor.
    # ``photo_subject_state.detection_id`` can lag when the floor
    # changes between runs, so joining against the
    # cached state would compare ``row`` against a stale subject and
    # skip persisting eye_kp_fingerprint — the photo would then repeat
    # the expensive keypoint inference on every run until another
    # operation refreshed the state.
    import config as cfg
    min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    selected = db.pipeline_features.effective_primary_box(
        row["id"], min_conf, rescue=stage_counts.weak_rescue_enabled(db),
    )
    # ``selected is None`` when a concurrent reclassify removed every
    # detection, or a workspace raised its confidence floor above all of
    # them, between the worklist build and this lock. Persisting an
    # eye_kp_fingerprint against ``row`` in that state would strand the
    # photo with results attributed to a subject that is no longer the
    # effective primary.
    if selected is None or selected["id"] != row["detection_id"]:
        return None
    mask_path = db.masks_features.photo_mask_path(row["id"])
    if not mask_path:
        return None
    mask = _load_mask_array(mask_path)

    # Resize mask to image dims if needed (masks are typically saved at
    # proxy resolution and must be compared to full-image keypoint coords).
    if mask.shape != (ih, iw):
        from PIL import Image as _PIL
        mask_img = _PIL.fromarray(mask.astype(np.uint8) * 255).resize(
            (iw, ih), _PIL.NEAREST
        )
        mask = np.array(mask_img) > 127
    return mask


def _eye_candidates_in_mask(kps, mask, T):
    """Return finite eye keypoints passing the raw-score and mask gates.

    ``T`` uses the decoder's raw model units. Scores above one are valid;
    NaN/inf scores or coordinates must never reach focus measurement/storage.
    """
    return _keypoints_in_mask(kps, mask, T, {"left_eye", "right_eye"})


def _keypoints_in_mask(kps, mask, threshold, names):
    candidates = []
    for k_point in kps:
        if k_point["name"] not in names:
            continue
        if not np.isfinite([k_point["conf"], k_point["x"], k_point["y"]]).all():
            continue
        if k_point["conf"] < threshold:
            continue
        if not (0 <= k_point["x"] < mask.shape[1] and 0 <= k_point["y"] < mask.shape[0]):
            continue
        mx, my = int(k_point["x"]), int(k_point["y"])
        if not mask[my, mx]:
            continue
        candidates.append(k_point)
    return candidates


def _best_eye_by_tenengrad(image, eye_candidates, bbox, k_window):
    """Return ``(best_eye, best_score)`` by windowed tenengrad."""
    from quality import compute_eye_tenengrad

    best = None
    best_score = -1.0
    for eye in eye_candidates:
        score = compute_eye_tenengrad(
            image, (eye["x"], eye["y"]), bbox, k=k_window
        )
        if score > best_score:
            best_score = score
            best = eye
    return best, best_score


def _process_photo_for_eye(db, row, folders, *, C, T, k_window):
    """Run the four-gate policy on a single photo row.

    Persists (eye_x, eye_y, eye_conf, eye_tenengrad) when every gate passes,
    otherwise returns without writing. Called per-photo from the stage loop;
    exceptions bubble up so the stage can log and continue.
    """
    import os

    import keypoints as kp
    from image_loader import load_image
    from pipeline_locks import acquire_photo_mask

    # Gate 1: classifier confidence + species in scope.
    if (row.get("species_conf") or 0.0) < C:
        return "below_confidence"
    model_name = _resolve_keypoint_model(db, row)
    if model_name is None:
        return "no_applicable_model"

    # Gate 2: weights present on disk. The pipeline job auto-downloads both
    # SuperAnimal variants at stage start (mirroring SAM2/DINOv2), so this
    # check is defensive — a partial download (e.g. config.json missing) is
    # the only case where it should still trip.
    onnx_path = os.path.join(kp.MODELS_DIR, model_name, "model.onnx")
    config_path = os.path.join(kp.MODELS_DIR, model_name, "config.json")
    if not (os.path.isfile(onnx_path) and os.path.isfile(config_path)):
        return "missing_weights"

    folder_path = folders.get(row["folder_id"], "")
    image_path = os.path.join(folder_path, row["filename"])
    if not os.path.isfile(image_path):
        return "source_unavailable"
    # Use image_loader (same path as detector/masking/sharpness) so RAW
    # inputs decode and EXIF-rotated JPEGs are transposed to match the
    # frame bbox and mask were authored in. max_size=1024 matches the
    # sharpness stage so tenengrad operators are applied at the same
    # pixel scale across the cohort.
    image = load_image(image_path, max_size=1024)
    if image is None:
        return "unreadable"
    image = image.convert("RGB")

    # Normalized 0-1 box → pixel bbox in image coords.
    iw, ih = image.size
    bbox = (
        int(round(row["box_x"] * iw)),
        int(round(row["box_y"] * ih)),
        int(round((row["box_x"] + row["box_w"]) * iw)),
        int(round((row["box_y"] + row["box_h"]) * ih)),
    )
    if bbox[2] <= bbox[0] or bbox[3] <= bbox[1]:
        return "invalid_box"

    kps = kp.detect_keypoints(image, bbox, model_name)

    # The stage worklist can outlive a concurrent mask regeneration and still
    # carry its predecessor path. Re-read and fully load the current active
    # mask under the same photo lock writers hold through predecessor cleanup.
    with acquire_photo_mask(row["id"]):
        mask = _current_primary_mask_for_eye(db, row, iw, ih)
        if mask is None:
            return "subject_changed"

        # Gate 3 + 4: eye keypoint conf >= T AND inside the subject mask.
        eye_candidates = _eye_candidates_in_mask(kps, mask, T)

        if not eye_candidates:
            _mark_eye_attempted_without_eye(db, row["id"])
            return "no_trusted_eye"

        # Pick the eye with the highest windowed tenengrad — "best" eye wins.
        best, best_score = _best_eye_by_tenengrad(
            image, eye_candidates, bbox, k_window,
        )

        # Persist eye coords normalized to 0-1 against the loaded (oriented)
        # image dims. Two reasons: (a) EXIF-rotated JPEGs would otherwise
        # need the oriented dims stored separately for the lightbox to map
        # pixel coords back to a percentage — photos.width/height come from
        # the un-oriented sensor tag so the math goes wrong on orientation
        # 6/8; (b) this matches the detection-box storage convention
        # (box_x/box_y are also normalized 0-1).
        with db.transaction():
            db.masks_features.update_pipeline_features(
                row["id"],
                PipelineFeatures(
                    eye_x=best["x"] / float(iw),
                    eye_y=best["y"] / float(ih),
                    eye_conf=best["conf"],
                    eye_tenengrad=best_score,
                    eye_kp_fingerprint=EYE_KP_FINGERPRINT_VERSION,
                ),
            )
    return "measured"


def _eye_keypoint_stage_photos(db, collection_id, exclude_photo_ids):
    """Return the eye-keypoint stage worklist scoped to ``collection_id``
    and minus ``exclude_photo_ids`` (empty when nothing is in scope).
    """
    exclude_set = set(exclude_photo_ids) if exclude_photo_ids else None

    photo_ids = None
    if collection_id is not None:
        photo_ids = _resolve_collection_photo_ids(db, collection_id)
        if not photo_ids:
            return []
    if exclude_set and photo_ids is not None:
        photo_ids = {pid for pid in photo_ids if pid not in exclude_set}
        if not photo_ids:
            return []
    photos = subject_masks.list_photos_for_eye_keypoint_stage(db, photo_ids=photo_ids)
    if exclude_set and photo_ids is None:
        photos = [p for p in photos if p["id"] not in exclude_set]
    return photos


def detect_eye_keypoints_stage(
    db, config, progress_callback=None,
    collection_id=None, exclude_photo_ids=None,
    abort_check=None, outcomes=None,
):
    """Pipeline stage: detect eye keypoints and persist raw tenengrad.

    For each eligible photo (see subject_masks.list_photos_for_eye_keypoint_stage),
    run the routed keypoint model, apply the four-gate trust policy, and
    persist (eye_x, eye_y, eye_conf, eye_tenengrad) for gated-through photos.
    Per-photo exceptions are logged and do not abort the stage.

    Args:
        db: Database for the catalog.
        config: dict of tunables. Reads:
            - eye_detect_enabled (bool, default False)
            - eye_classifier_conf_gate (float, default 0.5)
            - eye_detection_conf_gate (float, default 0.5)
            - eye_window_k (float, default 0.08)
        progress_callback: optional callable(phase, current, total).
        collection_id: optional collection ID to scope processing to. When
            provided, only photos in that collection are considered — matches
            the scoping that extract/regroup stages already apply so a run
            started for one collection doesn't mutate eye fields elsewhere.
        exclude_photo_ids: optional iterable of photo IDs to exclude. Mirrors
            the preview-deselection filter that extract/regroup honor, so
            photos the user unchecked don't get eye_* values locked in (the
            stage is idempotent via eye_tenengrad IS NULL, so leaking writes
            here would survive future reruns).
        abort_check: optional zero-arg callable returning True when the
            run should stop. Polled once per photo; without it a user
            cancel during a long stage is swallowed until the loop exits
            naturally.

    Returns the number of photos whose detection raised. Each is logged with
    its traceback and keeps no eye measurement, so a later run retries it.
    """
    skip_reason = eye_keypoint_stage_preflight(config)
    if skip_reason is not None:
        log.info("Eye-keypoint stage skipped: %s", skip_reason)
        return 0

    C = config_value(config, "eye_classifier_conf_gate", section="pipeline")
    T = config_value(config, "eye_detection_conf_gate", section="pipeline")
    k_window = config_value(config, "eye_window_k", section="pipeline")

    photos = _eye_keypoint_stage_photos(db, collection_id, exclude_photo_ids)
    if not photos:
        return 0
    folders = {f["id"]: f["path"] for f in db.folders.tree()}
    total = len(photos)

    from resource_ledger import ResourceWaitCancelled

    aborted = False
    failed = 0
    for i, row in enumerate(photos):
        if abort_check is not None and abort_check():
            aborted = True
            break
        try:
            outcome = _process_photo_for_eye(
                db, row, folders, C=C, T=T, k_window=k_window,
            )
            if outcomes is not None:
                outcomes[row["id"]] = outcome or "not_measured"
        except ResourceWaitCancelled:
            # The bound resource cancel probe fired while
            # ``_process_photo_for_eye`` was waiting for its CPU lease
            # (or its cache-lock guard). That is a cooperative
            # cancellation, not a per-photo failure: inference never ran
            # for this photo. Catching it as an ordinary exception below
            # would inflate ``processed`` by one (line ~1949-1950) and
            # — on the last photo — trigger the synthetic 100% emit
            # before the outer loop's ``abort_check()`` for the next
            # iteration observes the cancel. Treat it the same way an
            # explicit ``abort_check`` hit would: mark aborted and
            # unwind so the outer ``pipeline_job`` cancel-summary path
            # takes over with an accurate processed count.
            aborted = True
            break
        except Exception:  # broad: per-photo boundary; keypoint inference raises undocumented errors
            failed += 1
            if outcomes is not None:
                outcomes[row["id"]] = "inference_failed"
            log.warning(
                "Eye keypoint detection failed for photo %s", row["id"],
                exc_info=True,
            )
        # Emit AFTER processing so `current` reflects actual processed count
        # — pipeline_job's cancel summary reads this and would lie otherwise.
        if progress_callback:
            progress_callback("Eye keypoints", i + 1, total)

    # Skip the synthetic 100% emit on abort: it would poison the wrapper's
    # `processed["count"]` to `total` and surface "Cancelled (N of N processed)".
    if progress_callback and not aborted:
        progress_callback("Eye keypoints", total, total)
    return failed
