"""Portable, content-addressed detector and classifier result cache.

The format is deliberately data-only.  It never carries SQLite ids, paths,
workspace state, or executable content.  Bundles are validated in full before
objects are published to the local store.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import math
import os
import shutil
import stat
import tempfile
import threading
import zipfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

from app_paths import default_path
from cache_identity import (
    CacheFormatError,
    canonical_bytes,
    catalog_detector_input,
    detector_input,
    fingerprint,
)
from cache_identity import (
    is_sha256 as _is_sha256,
)
from cache_identity import (
    normalize_json as _normalize_json,
)
from cache_identity import (
    source_input as source_input,
)
from file_replace import replace_file
from services import detection_store
from services.retained_cache import guarded_reader, reader_guard

log = logging.getLogger(__name__)

ARTIFACT_SCHEMA = 1
BUNDLE_FORMAT = 1

MAX_OBJECTS = 10_000
MAX_OBJECT_BYTES = 8 * 1024 * 1024
MAX_BUNDLE_BYTES = 512 * 1024 * 1024
MAX_MANIFEST_BYTES = 2 * 1024 * 1024
MAX_COMPRESSION_RATIO = 200

_SQLITE_INT64_MAX = (1 << 63) - 1

_ARTIFACT_TYPES = frozenset({"detection", "classification"})
_FILE_DIGEST_CACHE = {}
# Serializes the read-merge-replace of trust.json: two bundle imports that
# merge concurrently would otherwise each write back only their own runtimes.
_TRUST_WRITE_LOCK = threading.Lock()


def artifact_digest(artifact):
    return fingerprint(artifact)


def runtime_fingerprint(descriptor):
    """Hash a caller-supplied immutable model/runtime descriptor."""
    return fingerprint({
        "artifact_schema": ARTIFACT_SCHEMA,
        "runtime": descriptor,
    })


def sha256_file(path):
    """Hash a model file once per unchanged (path, size, mtime) process state."""
    stat_result = os.stat(path)
    abspath = os.path.abspath(path)
    key = (abspath, stat_result.st_size, stat_result.st_mtime_ns)
    cached = _FILE_DIGEST_CACHE.get(key)
    if cached is not None:
        return cached
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    value = digest.hexdigest()
    # Evict stale entries for THIS path only. Clearing the whole cache
    # here would force every custom-model sidecar to be re-read on each
    # cache check, defeating the point of the cache for multi-file
    # models whose identity hashes each ONNX file in turn.
    for stale in [k for k in _FILE_DIGEST_CACHE if k[0] == abspath and k != key]:
        _FILE_DIGEST_CACHE.pop(stale, None)
    _FILE_DIGEST_CACHE[key] = value
    return value


def megadetector_runtime_fingerprint(weights_path=None):
    """Resolve the exact installed MegaDetector runtime without loading ONNX."""
    import clipped_subjects
    from detector import (
        BROAD_FRAME_AREA,
        CLASS_NAMES,
        FOCUS_CROP_FRACTIONS,
        FOCUS_EDGE_MARGIN,
        FOCUS_SHADOW_CROP_FRACTION,
        INPUT_SIZE,
        MEGADETECTOR_ONNX_PATH,
        RAW_CONF_FLOOR,
        TILED_CROP_FRACTION,
        TILED_EDGE_MARGIN,
        TILED_FALLBACK_TRIGGER_CONFIDENCE,
        TILED_MAX_ADDITIONS_PER_CATEGORY,
        TILED_NMS_IOU,
        TILED_SOURCE_MAX_SIZE,
    )

    weights_path = weights_path or MEGADETECTOR_ONNX_PATH
    if not os.path.isfile(weights_path):
        return None
    return runtime_fingerprint({
        "type": "detection",
        "model": "megadetector-v6",
        "weights_sha256": sha256_file(weights_path),
        "input_recipes": ["vireo-detector-source-v1", "vireo-detector-focus-v2"],
        "preprocess": {
            "version": 12,
            "raw_decode": "aligned-camera-rendered-bound-frame-v2",
            "input_size": INPUT_SIZE,
            "resize": "Pillow.BILINEAR-letterbox",
            "padding": 114,
            "focus_crop_fractions": list(FOCUS_CROP_FRACTIONS),
            "focus_edge_margin": FOCUS_EDGE_MARGIN,
            "focus_shadow_crop_fraction": FOCUS_SHADOW_CROP_FRACTION,
            "tiled_fallback": {
                "trigger_confidence": TILED_FALLBACK_TRIGGER_CONFIDENCE,
                "broad_frame_area": BROAD_FRAME_AREA,
                "crop_fraction": TILED_CROP_FRACTION,
                "source_max_size": TILED_SOURCE_MAX_SIZE,
                "grid": "edge-center-edge",
                "fine_grid": "input-size-two-strong-views-v1",
                "internal_edge_margin": TILED_EDGE_MARGIN,
            },
        },
        "postprocess": {
            "version": 2,
            "nms_iou": 0.45,
            "raw_confidence_floor": RAW_CONF_FLOOR,
            "categories": [[key, CLASS_NAMES[key]] for key in sorted(CLASS_NAMES)],
            "tiled_nms_iou": TILED_NMS_IOU,
            "tiled_max_additions_per_category": TILED_MAX_ADDITIONS_PER_CATEGORY,
            "clipped_subjects": {
                "version": 1,
                "seed_confidence": clipped_subjects.SEED_CONFIDENCE,
                "seed_coverage": clipped_subjects.SEED_COVERAGE,
                "edge_tolerance": clipped_subjects.EDGE_TOLERANCE,
                "cut_edge_slack": clipped_subjects.CUT_EDGE_SLACK,
                "max_subject_area": clipped_subjects.MAX_SUBJECT_AREA,
                "support_iou": clipped_subjects.SUPPORT_IOU,
                "refine_growth": clipped_subjects.REFINE_GROWTH,
                "refine_padding": clipped_subjects.REFINE_PADDING,
                "max_refined_seeds": clipped_subjects.MAX_REFINED_SEEDS,
            },
        },
        "comparison_policy": "provider-tolerance-experimental-v1",
    })


def full_image_runtime_fingerprint():
    """Identity for Vireo's synthetic whole-photo classifier subject."""
    return runtime_fingerprint({
        "type": "detection",
        "model": "full-image",
        "input_recipe": "vireo-detector-source-v1",
        "pipeline": "synthetic-full-image-v1",
        "comparison_policy": "exact-v1",
    })


LABEL_DESCRIPTIONS_FILE = "label_descriptions.json"
LABEL_DESCRIPTIONS_IDENTITY_KEY = "label_descriptions_identity"
NO_LABEL_DESCRIPTIONS = "no-label-descriptions"


def label_descriptions_identity(descs):
    """Portable content identity for a consumed label-descriptions mapping.

    ``None`` (absent, or present but unusable) collapses to
    ``"no-label-descriptions"`` — the classifier ran without the mapping
    either way. A parsed mapping hashes to the SHA-256 of its canonical
    JSON, so a mapping that gains entries produces a different identity.

    Hashed from the parsed content, not the file bytes, because the heal
    has two sources that produce the same mapping in different encodings:
    ``label_descriptions.json`` as published in the ONNX repo, and the
    copy ``ensure_timm_label_descriptions`` derives from the upstream
    timm ``config.json`` with ``json.dump``. Two installs that healed
    from different sources hold semantically identical mappings and must
    agree, or every cross-install artifact would look stale.
    """
    if not isinstance(descs, dict):
        return NO_LABEL_DESCRIPTIONS
    return fingerprint({"label_descriptions": descs})


def _declares_label_descriptions(active_model):
    return LABEL_DESCRIPTIONS_FILE in (
        (active_model.get("optional_files") or []) if
        isinstance(active_model, dict) else []
    )


def local_label_descriptions_identity(active_model):
    """Identity of the label-descriptions artifact installed right now.

    The disk-probe counterpart to reading the identity off a constructed
    classifier (see ``with_consumed_label_descriptions``). Used by the
    cache-check and quarantine paths, which ask "would a run made on
    this install today produce that runtime?" — and a run made today
    would read whatever is on disk today.
    """
    if not _declares_label_descriptions(active_model):
        return NO_LABEL_DESCRIPTIONS
    weights_path = active_model.get("weights_path")
    if not weights_path:
        return NO_LABEL_DESCRIPTIONS
    try:
        from models import read_label_descriptions

        descs, _signature = read_label_descriptions(
            os.path.join(weights_path, LABEL_DESCRIPTIONS_FILE),
        )
    except Exception:  # broad: a missing or malformed descriptions file reads as no descriptions
        log.debug("Could not read label descriptions under %s", weights_path, exc_info=True)
        return NO_LABEL_DESCRIPTIONS
    return label_descriptions_identity(descs)


def with_consumed_label_descriptions(identity, classifier):
    """Restamp ``identity`` with the mapping ``classifier`` actually read.

    ``classifier_model_identity`` probes the disk, but TimmClassifier
    spawns a background ``label_descriptions.json`` heal that publishes
    the file *during normal operation* — it can land between that probe
    and the classifier's own read, or between the read and the moment a
    run is published. A run must be stamped with the mapping that
    produced its species names: stamp a pre-heal run with the post-heal
    identity and every later cache check treats it as an exact match, so
    the reclassify that replaces raw binomials with common names never
    runs.

    Classifiers that expose no ``label_descriptions_identity`` (bioclip,
    test doubles) leave the probed value alone.
    """
    if not isinstance(identity, dict):
        return identity
    if LABEL_DESCRIPTIONS_IDENTITY_KEY not in identity:
        return identity
    consumed = getattr(classifier, "label_descriptions_identity", None)
    if not isinstance(consumed, str) or not consumed:
        return identity
    if consumed == identity[LABEL_DESCRIPTIONS_IDENTITY_KEY]:
        return identity
    restamped = dict(identity)
    restamped[LABEL_DESCRIPTIONS_IDENTITY_KEY] = consumed
    return restamped


def classifier_model_identity(active_model):
    """Resolve immutable classifier files without including local paths.

    Declared *optional* files are covered too, but only through
    ``LABEL_DESCRIPTIONS_IDENTITY_KEY``: timm's
    ``label_descriptions.json`` is what turns a raw class id into the
    common name stored on a prediction, so a run made before it landed
    is semantically different output from a run made after — even though
    every required file, the pinned revision and the label set are
    identical. Keying only on required files would let a pre-heal run
    compare equal to a post-heal one, so the cache would accept it and the
    scientific names would stay on screen until a forced reclassify.
    """
    if not isinstance(active_model, dict):
        return None
    weights_path = active_model.get("weights_path")
    if not weights_path:
        return None
    declared = list(active_model.get("files") or [])
    revision_path = os.path.join(weights_path, ".hf_revision")
    revision = None
    try:
        with open(revision_path, encoding="utf-8") as handle:
            revision = handle.read().strip()
    except OSError:
        pass
    identity = {
        "id": active_model.get("id"),
        "model_str": active_model.get("model_str"),
        "model_type": active_model.get("model_type", "bioclip"),
        "declared_files": sorted(declared),
    }
    # Added before every return below, including the pinned-revision
    # short-circuit: the revision pins the *required* artifacts, and
    # label_descriptions.json is fetched separately (Repair, or the
    # classifier's background heal), so a pinned install's identity is
    # not complete without it.
    if _declares_label_descriptions(active_model):
        identity[LABEL_DESCRIPTIONS_IDENTITY_KEY] = (
            local_label_descriptions_identity(active_model)
        )
    if revision:
        identity["immutable_upstream_revision"] = revision
        return identity

    # Known Hugging Face installs without a pinned revision pre-date portable
    # identity. Hashing multi-gigabyte external-data files on startup would
    # make classification appear hung; keep those runs local until Repair or
    # a fresh download writes .hf_revision. Custom models have no upstream
    # revision, so exact file hashes are their intended identity.
    if declared and active_model.get("source") != "custom":
        return None

    paths = []
    if declared and os.path.isdir(weights_path):
        paths = [(name, os.path.join(weights_path, name)) for name in sorted(declared)]
    elif os.path.isdir(weights_path):
        paths = [
            (name, os.path.join(weights_path, name))
            for name in sorted(os.listdir(weights_path))
            if not name.startswith(".")
            and os.path.isfile(os.path.join(weights_path, name))
        ]
    elif os.path.isfile(weights_path):
        paths = [("weights", weights_path)]
    if not paths or any(not os.path.isfile(path) for _name, path in paths):
        return None
    identity["file_sha256"] = [
        [name, sha256_file(path)] for name, path in paths
    ]
    return identity


def taxonomy_identity(tax):
    """Portable identity for the taxonomy backing a classifier's outputs.

    Included in ``classifier_runtime_fingerprint`` so a classifier run
    produced with one taxonomy revision is not conflated with a run
    produced against a different revision on another installation. The
    Timm classifier consults taxonomy to resolve common names (when the
    model's ``label_descriptions.json`` doesn't cover a class) and to
    build the ``taxonomy`` hierarchy stored on every prediction, both of
    which land in the published artifact — so two taxonomies produce
    semantically distinct output for the same raw class id. Mirrors
    ``pipeline_job._taxonomy_fingerprint`` in intent, but returns a
    portable content identity rather than a session-local stat tuple.

    ``None`` → ``"no-tax"``. A loaded ``Taxonomy`` returns the SHA-256 of
    its backing file. Missing or unreadable paths fall back to
    ``"no-tax"`` — the taxonomy was unavailable, so the run was made
    without enrichment.
    """
    if tax is None:
        return "no-tax"
    path = getattr(tax, "_path", None)
    if not isinstance(path, str) or not path:
        return "no-tax"
    try:
        return sha256_file(path)
    except OSError:
        return "no-tax"


def local_taxonomy_identity():
    """Peek the local taxonomy identity without keeping the parse alive.

    Callers that need to compute an expected classifier runtime BEFORE
    the pipeline has loaded ``tax`` (the standalone Classify cache-check
    at the peek stage, the built-in ``_is_recognized_classifier_runtime``
    fallback in ``materialize_artifacts``) use this instead of loading a
    fresh ``Taxonomy`` twice. ``load_local_taxonomy`` returns a shared
    cached instance so the follow-up load in the classify flow is free.
    """
    try:
        from taxonomy import load_local_taxonomy
    except ImportError:
        return "no-tax"
    try:
        tax = load_local_taxonomy()
    except Exception:  # broad: taxonomy parsing raises undocumented errors; the identity reads as no taxonomy
        log.debug("Could not load the local taxonomy for its identity", exc_info=True)
        return "no-tax"
    return taxonomy_identity(tax)


def local_synonyms_identity():
    """Identity of the packaged scientific-name synonym map, or a sentinel.

    Folded into every classifier runtime fingerprint (see
    ``classifier_runtime_fingerprint``). Read from the local install and
    not passed in by callers, for the same reason the taxonomy axis only
    ever accepts the *local* identity: an artifact enriched against a
    different synonym map is a semantic mismatch, and a caller that
    forgot to thread the value through would silently reopen the stale
    match this exists to close.
    """
    try:
        from taxonomy import scientific_synonyms_identity
    except ImportError:
        return "no-synonyms"
    try:
        return scientific_synonyms_identity()
    except Exception:  # broad: a missing or malformed synonym map reads as no synonyms
        log.debug("Could not read the scientific-name synonym map identity", exc_info=True)
        return "no-synonyms"


def classifier_runtime_fingerprint(
    model_identity, labels_fingerprint_full, detector_runtime,
    taxonomy_identity="no-tax",
):
    from species_identity import resolution_identity
    if (
        not isinstance(model_identity, dict)
        or not _is_sha256(labels_fingerprint_full)
        or not _is_sha256(detector_runtime)
    ):
        return None
    if not isinstance(taxonomy_identity, str) or not taxonomy_identity:
        return None
    return runtime_fingerprint({
        "type": "classification",
        "model": model_identity,
        "labels_fingerprint": labels_fingerprint_full,
        "detector_runtime_fingerprint": detector_runtime,
        "input_recipe": "vireo-classifier-crops-v1",
        "preprocess": "model-config-owned-v1",
        # Output enrichment covers everything that turns a raw class id
        # into the species/hierarchy stored on a prediction: taxonomy.json
        # AND the packaged scientific-name synonym map that resolves
        # outdated binomials before that lookup. Omitting the synonym map
        # would let a run recorded before the map shipped compare equal to
        # one made after it, so the cache would skip the reclassify that
        # replaces raw binomials with current names.
        "output_enrichment": {
            "species_resolution": resolution_identity(),
            "taxonomy_identity": taxonomy_identity,
            "scientific_synonyms_identity": local_synonyms_identity(),
        },
        "comparison_policy": "provider-tolerance-experimental-v1",
    })


def classifier_runtime_for_detection(
    db, detection_id, model_identity, labels_fingerprint_full,
    taxonomy_identity="no-tax",
):
    row = db.computation_cache.detection_runtime(detection_id)
    if row is None:
        return None
    return classifier_runtime_fingerprint(
        model_identity,
        labels_fingerprint_full,
        row["runtime_fingerprint"],
        taxonomy_identity=taxonomy_identity,
    )


def publish_detection_artifact(
    photo_sha256,
    detector_model,
    runtime,
    detections,
    store=None,
    *, focus=None,
):
    """Publish one newly committed detector result when identity is complete."""
    if not _is_sha256(photo_sha256) or not _is_sha256(runtime):
        return None
    input_block, input_fp = detector_input(photo_sha256, focus)
    subjects = [{
        "key": f"d{index}",
        "kind": "box",
        "box": detection["box"],
        "confidence": detection["confidence"],
        "category": detection.get("category", "animal"),
    } for index, detection in enumerate(detections)]
    artifact = {
        "artifact_schema": ARTIFACT_SCHEMA,
        "type": "detection",
        "detector_model": detector_model,
        "photo_sha256": photo_sha256,
        "runtime_fingerprint": runtime,
        "input_fingerprint": input_fp,
        "input": input_block,
        "completed": True,
        "subjects": subjects,
    }
    digest, _created = (store or ArtifactStore()).put(artifact)
    return digest


def _match_summary_row(db, detection_id, classifier_model, labels_fingerprint):
    """The portable half of one ``classifier_match_scores`` row, or None.

    None when the run predates match-strength recording or was materialized
    from an older artifact. Callers omit the key entirely in that case, which
    is what keeps "never measured" distinguishable from "measured as zero" on
    the far side of the cache.

    ``run_at`` is deliberately not carried: it is local bookkeeping, and
    including a wall-clock timestamp would change the content-addressed digest
    of an otherwise identical run.
    """
    row = db.computation_cache.match_summary(
        detection_id, classifier_model, labels_fingerprint,
    )
    if row is None or row["max_match_score"] is None:
        return None
    match = {"max_match_score": row["max_match_score"]}
    for field in ("match_margin", "top_species", "label_count", "score_kind",
                  "background_score", "background_prompt"):
        if row[field] is not None:
            match[field] = row[field]
    return match


def _promotable_detection_row(db, detection_id, source_is_original):
    """The detection row for a publishable run, or None when it stays local."""
    # Classification records the actual decoded source at image-preparation
    # time. A later quota eviction can clear ``working_copy_path`` before
    # this delayed promotion runs; never let that mutable row turn rendition-
    # backed inference into an artifact advertised as original-backed.
    if source_is_original is False:
        return None
    row = db.computation_cache.promotable_detection(detection_id)
    # Working-copy-backed photos also stay local-only: ``_prepare_image``
    # feeds the extracted working-copy JPEG (a specific rendition/recipe
    # of the original) to the classifier when ``vireo_dir`` is set, but
    # the v1 input identity carries only ``p.file_hash``. Publishing the
    # result would advertise it as computed from the original bytes, so
    # a destination that decodes the original — or that has a different
    # working copy — would materialize predictions made on foreign pixels.
    if (
        row is None
        or row["companion_path"]
        or (source_is_original is None and row["working_copy_path"])
        or not _is_sha256(row["file_hash"])
        or not _is_sha256(row["runtime_fingerprint"])
    ):
        return None
    return row


def _subject_for_detection(key, detection, db=None, detection_id=None):
    """A portable subject (box or full image) for one detection row."""
    kind = "full_image" if detection["detector_model"] == "full-image" else "box"
    subject = {"key": key, "kind": kind}
    if kind == "box":
        subject["box"] = {
            "x": detection["box_x"], "y": detection["box_y"],
            "w": detection["box_w"], "h": detection["box_h"],
        }
        subject["category"] = detection["category"] or "animal"
    if db is not None and detection_id is not None:
        check = db.candidate_subjects.evidence([detection_id]).get(detection_id)
        if check is not None and check["promoted"]:
            subject["candidate_subject"] = {
                k: check[k] for k in ("detector_category", "classifier_model",
                    "labels_fingerprint", "top_species", "max_match_score",
                    "background_score", "background_prompt", "faint_score", "faint_class")
            }
    return subject


def _record_portable_run_identity(
    db, detection_id, classifier_model, labels_fingerprint,
    labels_fingerprint_full, classifier_runtime, input_fp,
):
    """Stamp the run's portable identity on its catalog rows and commit."""
    try:
        db.computation_cache.stamp_portable_run_identity(
            detection_id, classifier_model, labels_fingerprint,
            labels_fingerprint_full, classifier_runtime, input_fp,
        )
        db.commit()
    except Exception:
        db.rollback()
        raise


def promote_and_publish_classifier_run(
    db,
    detection_id,
    classifier_model,
    labels_fingerprint,
    labels_fingerprint_full,
    model_identity,
    store=None,
    taxonomy_identity="no-tax",
    source_is_original=None,
):
    """Attach portable identity to one fresh run and publish its raw output."""
    if not _is_sha256(labels_fingerprint_full):
        return None
    row = _promotable_detection_row(db, detection_id, source_is_original)
    if row is None:
        return None
    classifier_runtime = classifier_runtime_fingerprint(
        model_identity, labels_fingerprint_full, row["runtime_fingerprint"],
        taxonomy_identity=taxonomy_identity,
    )
    if classifier_runtime is None:
        return None
    subject = _subject_for_detection("d0", row, db, detection_id)
    input_block, input_fp = classification_input(
        row["file_hash"], row["runtime_fingerprint"], [subject],
    )
    predictions = db.computation_cache.run_predictions(
        detection_id, classifier_model, labels_fingerprint,
    )
    # The run-level summary: best raw score over the WHOLE label list, which
    # no per-candidate row can reconstruct because the labels that lost never
    # became prediction rows. Without it a cache-materialized detection is
    # permanently blank — ``classifier_runs`` gates re-classification, so it
    # would never be recomputed — and the calibration script loses exactly the
    # rows it derives a threshold from.
    #
    # Computed BEFORE the empty-predictions bail-out on purpose. A completed
    # run whose every label fell under the confidence floor produces no
    # prediction rows at all, and that run is the single most informative
    # thing this feature records: "nothing in your list fits this image". If
    # a zero-candidate run were unpublishable, the verdict would survive
    # locally and vanish on export — losing the one case the feature exists
    # for. A run with neither predictions nor a summary carries no output
    # whatsoever and is still not worth an artifact.
    match = _match_summary_row(
        db, detection_id, classifier_model, labels_fingerprint,
    )
    if not predictions and match is None:
        return None
    candidates = []
    for prediction in predictions:
        candidates.append(_prediction_candidate(prediction))
    subject["candidates"] = candidates
    if match is not None:
        subject["match"] = match
    label_meta = db.computation_cache.labels_metadata(labels_fingerprint)
    artifact = {
        "artifact_schema": ARTIFACT_SCHEMA,
        "type": "classification",
        "classifier_model": classifier_model,
        "input_recipe": model_identity.get("raw_subject_analysis"),
        "detector_model": row["detector_model"],
        "photo_sha256": row["file_hash"],
        "runtime_fingerprint": classifier_runtime,
        "detector_runtime_fingerprint": row["runtime_fingerprint"],
        "input_fingerprint": input_fp,
        "input": input_block,
        "labels": {
            "fingerprint": labels_fingerprint_full,
            "short_fingerprint": labels_fingerprint,
            "display_name": label_meta["display_name"] if label_meta else None,
            "count": label_meta["label_count"] if label_meta else None,
        },
        "output_enrichment": {"taxonomy_identity": taxonomy_identity},
        "completed": True,
        "subjects": [subject],
    }
    _record_portable_run_identity(
        db, detection_id, classifier_model, labels_fingerprint,
        labels_fingerprint_full, classifier_runtime, input_fp,
    )
    digest, _created = (store or ArtifactStore()).put(artifact)
    return digest


def classification_input(
    photo_sha256, detector_runtime_fingerprint, subjects,
    recipe="vireo-classifier-crops-v1",
):
    if not _is_sha256(photo_sha256):
        raise CacheFormatError("photo_sha256 must be a lowercase SHA-256")
    if not _is_sha256(detector_runtime_fingerprint):
        raise CacheFormatError("detector runtime must be a SHA-256")
    subject_inputs = []
    for subject in subjects:
        entry = {"key": subject["key"], "kind": subject["kind"]}
        if subject["kind"] == "box":
            entry["box"] = subject["box"]
        subject_inputs.append(entry)
    block = {
        "recipe": recipe,
        "source_sha256": photo_sha256,
        "detector_runtime_fingerprint": detector_runtime_fingerprint,
        "subjects": subject_inputs,
    }
    return block, fingerprint(block)


def _finite_unit_interval(value, label):
    # Range-check the raw value before ``math.isfinite`` sees it. JSON allows
    # unbounded integer literals (e.g. ``10 ** 1000``), which overflow when
    # coerced to a C double inside ``isfinite`` and raise ``OverflowError``
    # instead of returning ``False``. That escapes the import route as a
    # 500. Rejecting the range up front keeps the failure inside
    # ``CacheFormatError`` for every JSON-representable numeric.
    if isinstance(value, int):
        if not 0 <= value <= 1:
            raise CacheFormatError(f"{label} must be finite and in [0, 1]")
        return
    try:
        finite = math.isfinite(value)
    except (OverflowError, ValueError) as exc:
        raise CacheFormatError(f"{label} must be finite and in [0, 1]") from exc
    if not finite or not 0 <= value <= 1:
        raise CacheFormatError(f"{label} must be finite and in [0, 1]")


def _validate_box(box):
    if not isinstance(box, dict) or set(box) != {"x", "y", "w", "h"}:
        raise CacheFormatError("box must contain exactly x, y, w, and h")
    for key in ("x", "y", "w", "h"):
        value = box[key]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise CacheFormatError(f"box.{key} must be numeric")
        _finite_unit_interval(value, f"box.{key}")
    if box["w"] <= 0 or box["h"] <= 0:
        raise CacheFormatError("box width and height must be positive")
    if box["x"] + box["w"] > 1.000001 or box["y"] + box["h"] > 1.000001:
        raise CacheFormatError("box must fit inside normalized image bounds")


def _validate_confidence(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CacheFormatError("confidence must be numeric")
    _finite_unit_interval(value, "confidence")


_TAXONOMY_SCALAR_FIELDS = frozenset({
    "scientific_name", "kingdom", "phylum", "class", "order", "family", "genus",
})


def _validate_candidate_taxonomy(taxonomy):
    # A candidate may omit taxonomy entirely.  When present it must be a JSON
    # object whose recognized fields are optional strings — materialization
    # binds these directly to SQLite text columns, so a list or nested object
    # here would surface as an uncaught ``TypeError`` mid-write and leave the
    # bundle half-applied.  Reject the whole artifact up front instead.
    if taxonomy is None:
        return
    if not isinstance(taxonomy, dict):
        raise CacheFormatError("candidate taxonomy must be an object")
    tid = taxonomy.get("taxon_id")
    if tid is not None and (type(tid) is not int or not 0 < tid <= _SQLITE_INT64_MAX):
        raise CacheFormatError("candidate taxonomy taxon_id must be a positive integer")
    for field in _TAXONOMY_SCALAR_FIELDS:
        if field not in taxonomy:
            continue
        value = taxonomy[field]
        if value is None:
            continue
        if not isinstance(value, str) or len(value) > 500:
            raise CacheFormatError(
                f"candidate taxonomy field {field!r} must be a string"
            )


_MATCH_SCALAR_FIELDS = ("max_match_score", "match_margin", "background_score")


def _validate_match_number(value, label):
    """A raw match score is unbounded on both sides — a logit can be negative
    and is routinely well above 1 — so it cannot reuse ``_validate_confidence``.
    Only finiteness and numeric type are checkable; the scale is named by
    ``score_kind`` and owned by the model that produced it.
    """
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CacheFormatError(f"{label} must be numeric")
    try:
        finite = math.isfinite(value)
    except (OverflowError, ValueError) as exc:
        raise CacheFormatError(f"{label} must be finite") from exc
    if not finite:
        raise CacheFormatError(f"{label} must be finite")


def _validate_subject_match(match):
    """Validate the optional run-level match summary on a classification subject.

    Optional throughout, and absent must stay distinguishable from zero all the
    way down: an artifact written before this block existed materializes with no
    ``classifier_match_scores`` row at all, which reads as "not recorded". A
    zero would read as "matched nothing", which is a measurement nobody took.
    """
    if match is None:
        return
    if not isinstance(match, dict):
        raise CacheFormatError("subject match must be an object")
    for field in _MATCH_SCALAR_FIELDS:
        _validate_match_number(match.get(field), f"match.{field}")
    for field in ("top_species", "background_prompt"):
        text = match.get(field)
        if text is not None and (not isinstance(text, str) or len(text) > 500):
            raise CacheFormatError(f"match.{field} must be a string")
    score_kind = match.get("score_kind")
    if score_kind is not None and (
        not isinstance(score_kind, str) or len(score_kind) > 32
    ):
        raise CacheFormatError("match.score_kind must be a short string")
    label_count = match.get("label_count")
    if label_count is not None and (
        isinstance(label_count, bool)
        or not isinstance(label_count, int)
        or label_count < 0
        or label_count > _SQLITE_INT64_MAX
    ):
        raise CacheFormatError(
            "match.label_count must be a non-negative integer within SQLite's "
            "64-bit range"
        )


def _has_measured_match(subject):
    """Whether a classification subject carries a real run-level match score.

    "Real" means a numeric ``max_match_score``: the shape check in
    ``_validate_subject_match`` accepts a ``match`` block with every field
    absent, and an empty block is exactly as contentless as no block at all.
    """
    match = subject.get("match")
    return isinstance(match, dict) and isinstance(
        match.get("max_match_score"), (int, float)
    ) and not isinstance(match.get("max_match_score"), bool)


def _validate_envelope(artifact):
    """Check the fields every artifact carries, whatever its type."""
    required = {
        "artifact_schema", "type", "photo_sha256", "runtime_fingerprint",
        "input_fingerprint", "input", "completed", "subjects",
    }
    missing = required - set(artifact)
    if missing:
        raise CacheFormatError(f"artifact missing fields: {', '.join(sorted(missing))}")
    if artifact["artifact_schema"] != ARTIFACT_SCHEMA:
        raise CacheFormatError(
            f"unsupported artifact schema {artifact['artifact_schema']!r}"
        )
    if artifact["type"] not in _ARTIFACT_TYPES:
        raise CacheFormatError(f"unsupported artifact type {artifact['type']!r}")
    for field in ("photo_sha256", "runtime_fingerprint", "input_fingerprint"):
        if not _is_sha256(artifact[field]):
            raise CacheFormatError(f"{field} must be a lowercase SHA-256")
    if artifact["completed"] is not True:
        raise CacheFormatError("only completed computation may be cached")
    if not isinstance(artifact["input"], dict):
        raise CacheFormatError("input must be an object")
    if fingerprint(artifact["input"]) != artifact["input_fingerprint"]:
        raise CacheFormatError("input_fingerprint does not match input block")
    if not isinstance(artifact["subjects"], list):
        raise CacheFormatError("subjects must be a list")


def _validate_box_subject(subject):
    """Check a box subject's geometry and optional category."""
    _validate_box(subject.get("box"))
    check = subject.get("candidate_subject")
    if check is not None:
        if not isinstance(check, dict):
            raise CacheFormatError("invalid candidate subject detector category")
        if check.get("detector_category") == "animal":
            from faint_regions import recognizes_faint_animal
            _validate_confidence(check.get("faint_score"))
            if not recognizes_faint_animal(check.get("faint_class"), check["faint_score"]):
                raise CacheFormatError("invalid faint region evidence")
        elif check.get("detector_category") not in ("person", "vehicle") or check.get("faint_score") is not None:
            raise CacheFormatError("invalid candidate subject detector category")
        if check["detector_category"] != subject.get("category"):
            raise CacheFormatError("candidate subject category differs from detector category")
        for field in ("classifier_model", "labels_fingerprint"):
            if not isinstance(check.get(field), str) or not check[field] or len(check[field]) > 256:
                raise CacheFormatError("invalid candidate subject classifier identity")
        _validate_subject_match(check)

    # Category is optional on classification box subjects
    # (materialize falls back to "animal") but MUST be a bounded
    # string when supplied.  ``compute_detection_id`` feeds it to
    # ``positive_int_hash``, which calls ``len()`` on each part —
    # a bool/int/None would raise ``TypeError`` mid-materialization
    # after the bundle object has already been published, leaving
    # an unmaterialized entry behind and returning 500 to the
    # import route.  Detection artifacts still require the field
    # to be present (checked further below).
    if "category" in subject:
        category = subject["category"]
        if (
            not isinstance(category, str)
            or not category
            or len(category) > 80
        ):
            raise CacheFormatError(
                "subject category must be a non-empty string"
            )


def _validate_classification_subject(subject):
    """Check a classification subject's candidates and match summary."""
    candidates = subject.get("candidates")
    if not isinstance(candidates, list):
        raise CacheFormatError(
            "classification subject needs at least one candidate"
        )
    # An empty candidate list is allowed ONLY when the subject also
    # carries a measured run-level ``match`` block.
    #
    # The bare empty list stays rejected because a completed
    # classification subject with no predictions still writes a
    # classifier_runs marker on materialize, which
    # _all_photos_cache_satisfied counts as covered: a bundle of
    # contentless subjects could short-circuit an entire Classify job
    # and leave the photos permanently unclassified until a forced
    # reclassify.
    #
    # A ``match`` block is what distinguishes the real thing from
    # that. A run whose every label fell under the confidence floor
    # produces no prediction rows but does produce a maximum raw score
    # over the full list, and "nothing in this list matched" is the
    # verdict this whole feature exists to record. Requiring the
    # measurement means an empty subject has to carry evidence that
    # inference actually happened, rather than asserting coverage it
    # never earned.
    if not candidates and not _has_measured_match(subject):
        raise CacheFormatError(
            "classification subject needs at least one candidate or a "
            "measured match summary"
        )
    for candidate in candidates:
        if not isinstance(candidate, dict):
            raise CacheFormatError("classification candidate must be an object")
        species = candidate.get("species")
        if not isinstance(species, str) or not species or len(species) > 500:
            raise CacheFormatError("candidate species must be a non-empty string")
        _validate_confidence(candidate.get("confidence"))
        _validate_candidate_taxonomy(candidate.get("taxonomy"))
        _validate_match_number(
            candidate.get("match_score"), "candidate match_score",
        )
    _validate_subject_match(subject.get("match"))


def _validate_subject(artifact_type, subject, seen_keys):
    """Check one subject; ``seen_keys`` collects keys already used."""
    if not isinstance(subject, dict):
        raise CacheFormatError("subject must be an object")
    key = subject.get("key")
    kind = subject.get("kind")
    if not isinstance(key, str) or not key or len(key) > 80:
        raise CacheFormatError("subject key must be a short non-empty string")
    if key in seen_keys:
        raise CacheFormatError(f"duplicate subject key {key!r}")
    seen_keys.add(key)
    if kind not in {"box", "full_image"}:
        raise CacheFormatError(f"unsupported subject kind {kind!r}")
    if kind == "box":
        _validate_box_subject(subject)
    elif "box" in subject:
        raise CacheFormatError("full_image subject must not contain a box")

    if artifact_type == "detection":
        if kind != "box":
            raise CacheFormatError("detection artifacts contain only boxes")
        _validate_confidence(subject.get("confidence"))
        if not isinstance(subject.get("category"), str):
            raise CacheFormatError("detection category must be a string")
    else:
        _validate_classification_subject(subject)


def _validate_labels_metadata(labels):
    """Check a classification artifact's ``labels`` block (already a dict)."""
    full_fp = labels.get("fingerprint")
    if not _is_sha256(full_fp):
        raise CacheFormatError("labels.fingerprint must be a full SHA-256")
    short = labels.get("short_fingerprint")
    if not isinstance(short, str) or not short or len(short) > 64:
        raise CacheFormatError("labels.short_fingerprint is invalid")
    # short_fingerprint is a cache key for classifier_runs — normal jobs
    # derive it from the first 12 characters of the full digest.  An
    # arbitrary short key would let a crafted bundle claim an unrelated
    # historical row (e.g. a legacy row with full_fingerprint IS NULL)
    # and replace its unreviewed predictions under a foreign label set.
    #
    # Tree-of-Life mode is the documented exception: compute_fingerprint([])
    # returns the "tol" sentinel as the classifier_runs short key, while
    # classify_job synthesizes a portable 64-char labels.fingerprint from
    # the classifier identity.  The sentinel is a well-known constant, not
    # attacker-controlled, and cannot impersonate a legacy row (whose short
    # key is "legacy"), so exempt it from the digest-prefix check.
    from labels_fingerprint import TOL_SENTINEL

    if short != TOL_SENTINEL and short != full_fp[:12]:
        raise CacheFormatError(
            "labels.short_fingerprint must be the first 12 chars of labels.fingerprint"
        )
    # Optional scalar metadata is bound directly to SQLite text/int
    # columns by materialize_artifacts.  A list or dict here would
    # surface as an uncaught binding error mid-write and leave the
    # supposedly-validated object in the local store, so validate
    # its shape up-front alongside the fingerprints.
    display_name = labels.get("display_name")
    if display_name is not None and (
        not isinstance(display_name, str) or len(display_name) > 500
    ):
        raise CacheFormatError(
            "labels.display_name must be a string of at most 500 chars"
        )
    label_count = labels.get("count")
    # SQLite integer columns are signed 64-bit; a bundle carrying an
    # arbitrarily large JSON int (e.g. 10**100) would pass a naive
    # non-negativity check and only fail with OverflowError when
    # materialize_artifacts binds the value.  By that point the bundle
    # object has already been published, leaving an unmaterialized
    # entry behind.  Reject out-of-range values up-front instead.
    if label_count is not None and (
        isinstance(label_count, bool)
        or not isinstance(label_count, int)
        or label_count < 0
        or label_count > _SQLITE_INT64_MAX
    ):
        raise CacheFormatError(
            "labels.count must be a non-negative integer within SQLite's 64-bit range"
        )


def _validate_classification_metadata(artifact):
    """Check the classification-only fields and the input block they imply."""
    if not isinstance(artifact.get("classifier_model"), str):
        raise CacheFormatError("classification artifact needs classifier_model")
    if not isinstance(artifact.get("detector_model"), str):
        raise CacheFormatError("classification artifact needs detector_model")
    labels = artifact.get("labels")
    if not isinstance(labels, dict):
        raise CacheFormatError("classification artifact needs labels metadata")
    _validate_labels_metadata(labels)
    detector_runtime = artifact.get("detector_runtime_fingerprint")
    if not _is_sha256(detector_runtime):
        raise CacheFormatError(
            "classification artifact needs detector_runtime_fingerprint"
        )
    enrichment = artifact.get("output_enrichment")
    if enrichment is not None:
        if not isinstance(enrichment, dict):
            raise CacheFormatError(
                "output_enrichment must be an object when present"
            )
        tax_id = enrichment.get("taxonomy_identity")
        if not isinstance(tax_id, str) or not tax_id or len(tax_id) > 128:
            raise CacheFormatError(
                "output_enrichment.taxonomy_identity must be a bounded string"
            )
    if artifact["input"].get("source_sha256") != artifact["photo_sha256"]:
        raise CacheFormatError("classification input source does not match photo")
    if (
        artifact["input"].get("detector_runtime_fingerprint")
        != detector_runtime
    ):
        raise CacheFormatError("classification input detector runtime mismatch")
    expected_input, _expected_fp = classification_input(
        artifact["photo_sha256"], detector_runtime, artifact["subjects"],
    )
    if artifact["input"] != expected_input:
        raise CacheFormatError("classification input does not match subjects")


def _validate_detection_metadata(artifact):
    """Check the detection-only fields and the input block they imply."""
    if not isinstance(artifact.get("detector_model"), str):
        raise CacheFormatError("detection artifact needs detector_model")
    sources = artifact["input"].get("sources")
    if not isinstance(sources, list) or not any(
        isinstance(source, dict)
        and source.get("role") == "original"
        and source.get("sha256") == artifact["photo_sha256"]
        for source in sources
    ):
        raise CacheFormatError("detection input source does not match photo")
    focus = artifact["input"].get("focus_area")
    if focus is not None:
        if artifact["detector_model"] != "megadetector-v6" or not isinstance(focus, list) or len(focus) != 4:
            raise CacheFormatError("invalid detector focus area")
        for coordinate in focus:
            if type(coordinate) not in (int, float):
                raise CacheFormatError("invalid detector focus coordinate")
            _finite_unit_interval(coordinate, "focus coordinate")
    expected_input, _expected_fp = detector_input(artifact["photo_sha256"], focus)
    if artifact["input"] != expected_input:
        raise CacheFormatError("unsupported detection input recipe")


def validate_artifact(artifact):
    """Validate one artifact and return its normalized data-only form."""
    artifact = _normalize_json(artifact)
    if not isinstance(artifact, dict):
        raise CacheFormatError("artifact must be an object")
    _validate_envelope(artifact)

    seen_keys = set()
    for subject in artifact["subjects"]:
        _validate_subject(artifact["type"], subject, seen_keys)

    if artifact["type"] == "classification":
        _validate_classification_metadata(artifact)
    else:
        _validate_detection_metadata(artifact)
    return artifact


class ArtifactStore:
    def __init__(self, root=None):
        self.root = Path(os.path.expanduser(os.fspath(root or default_path("computation_cache"))))

    def object_path(self, artifact, digest=None):
        artifact = validate_artifact(artifact)
        digest = digest or artifact_digest(artifact)
        if not _is_sha256(digest):
            raise CacheFormatError("artifact digest must be a SHA-256")
        return (
            self.root / "objects" / artifact["photo_sha256"][:2]
            / artifact["photo_sha256"] / artifact["type"]
            / artifact["runtime_fingerprint"] / artifact["input_fingerprint"]
            / f"{digest}.json"
        )

    @guarded_reader("computation")
    def put(self, artifact):
        artifact = validate_artifact(artifact)
        body = canonical_bytes(artifact)
        if len(body) > MAX_OBJECT_BYTES:
            raise CacheFormatError("artifact exceeds maximum object size")
        digest = hashlib.sha256(body).hexdigest()
        destination = self.object_path(artifact, digest)
        if destination.exists():
            if destination.read_bytes() != body:
                raise CacheFormatError("content-addressed object collision")
            return digest, False
        destination.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_name = tempfile.mkstemp(
            prefix=".incoming-", suffix=".json", dir=destination.parent,
        )
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(body)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(temp_name, destination)
                created = True
            except FileExistsError:
                created = False
            except OSError:
                # os.link raises EXDEV, EPERM, or ENOSYS on filesystems
                # without hard-link support (exFAT, network mounts, some
                # Windows volumes). Objects are content-addressed, so
                # replacing an existing file with identical bytes is
                # safe; fall back to os.replace to keep bundle import
                # and result publication working on those volumes.
                replace_file(temp_name, destination)
                created = True
            if not created and destination.read_bytes() != body:
                raise CacheFormatError("content-addressed object collision")
        finally:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temp_name)
        return digest, created

    def iter_artifacts(self):
        objects = self.root / "objects"
        if not objects.exists():
            return
        for path in sorted(objects.rglob("*.json")):
            try:
                with reader_guard("computation"):
                    body = path.read_bytes()
                artifact = validate_artifact(json.loads(body))
                digest = artifact_digest(artifact)
                if path.name == f"{digest}.json":
                    yield digest, artifact
            except (OSError, ValueError, json.JSONDecodeError):
                continue

    def stats(self):
        count = 0
        total = 0
        objects = self.root / "objects"
        if not objects.exists():
            return {"object_count": 0, "total_bytes": 0}
        for path in objects.rglob("*.json"):
            try:
                total += path.stat().st_size
                count += 1
            except OSError:
                continue
        return {"object_count": count, "total_bytes": total}

    @property
    def trust_path(self):
        return self.root / "trust.json"

    def trusted_runtimes(self):
        """Return (detector, classifier) runtime fingerprints trusted by this store.

        Populated by ``record_trusted_runtimes`` when the user imports a
        bundle. Later ``materialize_local_store`` calls read this file so
        bundles imported before their matching photos landed still plant
        once the photos are cataloged — the import-time whitelist was
        one-shot per HTTP request and could not reach the later reapply.
        """
        path = self.trust_path
        try:
            body = path.read_bytes()
        except FileNotFoundError:
            return set(), set()
        except OSError:
            return set(), set()
        try:
            data = json.loads(body)
        except (ValueError, json.JSONDecodeError):
            return set(), set()
        if not isinstance(data, dict):
            return set(), set()
        detector = {
            value for value in (data.get("detector_runtimes") or [])
            if _is_sha256(value)
        }
        classifier = {
            value for value in (data.get("classifier_runtimes") or [])
            if _is_sha256(value)
        }
        return detector, classifier

    def record_trusted_runtimes(
        self, detector_runtimes=None, classifier_runtimes=None,
    ):
        """Merge runtime fingerprints into the persisted trust set.

        An explicit bundle import is a trust action for the runtimes the
        user chose to accept. Persisting them lets subsequent
        ``materialize_local_store`` calls plant matching artifacts whose
        photos hadn't been cataloged at import time.
        """
        detector = {
            value for value in (detector_runtimes or ())
            if _is_sha256(value)
        }
        classifier = {
            value for value in (classifier_runtimes or ())
            if _is_sha256(value)
        }
        if not detector and not classifier:
            return
        with _TRUST_WRITE_LOCK:
            self._merge_trusted_runtimes(detector, classifier)

    def _merge_trusted_runtimes(self, detector, classifier):
        existing_det, existing_clf = self.trusted_runtimes()
        merged_det = sorted(existing_det | detector)
        merged_clf = sorted(existing_clf | classifier)
        if (
            set(merged_det) == existing_det
            and set(merged_clf) == existing_clf
        ):
            return
        payload = {
            "detector_runtimes": merged_det,
            "classifier_runtimes": merged_clf,
        }
        self.root.mkdir(parents=True, exist_ok=True)
        body = canonical_bytes(payload)
        fd, temp_name = tempfile.mkstemp(
            prefix=".trust-", suffix=".json", dir=self.root,
        )
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(body)
                handle.flush()
                os.fsync(handle.fileno())
            replace_file(temp_name, self.trust_path)
        finally:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temp_name)


def write_bundle(destination, artifacts, device_label=None, *, progress=None):
    """Atomically write a validated `.vireo-cache` ZIP bundle."""
    destination = Path(destination)
    objects = {}
    for index, artifact in enumerate(artifacts):
        if progress:
            progress("Validating results", index, len(artifacts))
        normalized = validate_artifact(artifact)
        body = canonical_bytes(normalized)
        if len(body) > MAX_OBJECT_BYTES:
            raise CacheFormatError("artifact exceeds maximum object size")
        objects.setdefault(hashlib.sha256(body).hexdigest(), body)
    if len(objects) > MAX_OBJECTS:
        raise CacheFormatError("bundle has too many objects")
    total = sum(map(len, objects.values()))
    if total > MAX_BUNDLE_BYTES:
        raise CacheFormatError("bundle exceeds maximum uncompressed size")
    manifest = {
        "format": "vireo-computation-cache",
        "format_version": BUNDLE_FORMAT,
        "created_at": datetime.now(UTC).isoformat(),
        "device_label": device_label if device_label else None,
        "object_count": len(objects),
        "uncompressed_bytes": total,
        "objects": [
            {"digest": digest, "size": len(body)}
            for digest, body in sorted(objects.items())
        ],
    }
    manifest_body = canonical_bytes(manifest)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent,
    )
    os.close(fd)
    try:
        with zipfile.ZipFile(
            temp_name, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6,
        ) as archive:
            archive.writestr("manifest.json", manifest_body)
            for index, (digest, body) in enumerate(sorted(objects.items())):
                if progress:
                    progress("Writing results", index, len(objects))
                archive.writestr(f"objects/{digest}.json", body)
            if progress:
                progress("Writing results", len(objects), len(objects))
        replace_file(temp_name, destination)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temp_name)
    return manifest


def _safe_zip_members(archive):
    infos = archive.infolist()
    if len(infos) > MAX_OBJECTS + 1:
        raise CacheFormatError("bundle has too many ZIP members")
    total = 0
    names = set()
    for info in infos:
        path = PurePosixPath(info.filename)
        if (
            not info.filename
            or info.filename in names
            or path.is_absolute()
            or ".." in path.parts
            or "\\" in info.filename
        ):
            raise CacheFormatError("bundle contains an unsafe ZIP path")
        names.add(info.filename)
        mode = info.external_attr >> 16
        if mode and stat.S_ISLNK(mode):
            raise CacheFormatError("bundle may not contain symbolic links")
        if info.is_dir():
            raise CacheFormatError("bundle may not contain directory entries")
        if info.file_size > MAX_OBJECT_BYTES and info.filename != "manifest.json":
            raise CacheFormatError("bundle object exceeds maximum size")
        if info.filename == "manifest.json" and info.file_size > MAX_MANIFEST_BYTES:
            raise CacheFormatError("bundle manifest exceeds maximum size")
        if info.compress_size == 0 and info.file_size:
            raise CacheFormatError("bundle member has an invalid compression ratio")
        if info.compress_size and info.file_size / info.compress_size > MAX_COMPRESSION_RATIO:
            raise CacheFormatError("bundle member exceeds compression-ratio limit")
        total += info.file_size
        if total > MAX_BUNDLE_BYTES + MAX_MANIFEST_BYTES:
            raise CacheFormatError("bundle exceeds maximum uncompressed size")
    return {info.filename: info for info in infos}


def read_bundle(source, on_artifact=None, *, progress=None):
    """Validate an entire bundle without extracting it.

    When ``on_artifact`` is provided, each validated artifact is passed to
    it and immediately released so peak memory stays bounded regardless of
    the bundle's declared size (a valid bundle near ``MAX_BUNDLE_BYTES``
    can inflate into several gigabytes of Python objects if every parsed
    artifact is retained).  In that streaming mode the returned artifact
    list is empty.  Callers that only need to summarize a small test
    bundle can still call this without a callback and get the full list
    for convenience.
    """
    try:
        archive = zipfile.ZipFile(source, "r")
    except (OSError, zipfile.BadZipFile) as exc:
        raise CacheFormatError(f"invalid cache bundle: {exc}") from exc
    with archive:
        members = _safe_zip_members(archive)
        if "manifest.json" not in members:
            raise CacheFormatError("bundle has no manifest.json")
        manifest_info = members["manifest.json"]
        manifest_cap = MAX_MANIFEST_BYTES + 1
        try:
            with archive.open(manifest_info, "r") as handle:
                manifest_bytes = handle.read(manifest_cap)
        except (OSError, zipfile.BadZipFile) as exc:
            raise CacheFormatError("bundle manifest is not readable") from exc
        if len(manifest_bytes) > MAX_MANIFEST_BYTES:
            raise CacheFormatError("bundle manifest exceeds maximum size")
        try:
            manifest = json.loads(manifest_bytes)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CacheFormatError("bundle manifest is not valid JSON") from exc
        if not isinstance(manifest, dict):
            raise CacheFormatError("bundle manifest must be an object")
        if (
            manifest.get("format") != "vireo-computation-cache"
            or manifest.get("format_version") != BUNDLE_FORMAT
        ):
            raise CacheFormatError("unsupported cache bundle format")
        declarations = manifest.get("objects")
        if not isinstance(declarations, list):
            raise CacheFormatError("bundle manifest objects must be a list")
        if manifest.get("object_count") != len(declarations):
            raise CacheFormatError("bundle object count does not match manifest")

        expected_names = {"manifest.json"}
        artifacts = []
        declared_total = 0
        seen = set()
        for index, declaration in enumerate(declarations):
            if progress:
                progress("Validating results", index, len(declarations))
            if not isinstance(declaration, dict):
                raise CacheFormatError("invalid object declaration")
            digest = declaration.get("digest")
            size = declaration.get("size")
            if not _is_sha256(digest) or digest in seen:
                raise CacheFormatError("invalid or duplicate object digest")
            if isinstance(size, bool) or not isinstance(size, int) or size < 0:
                raise CacheFormatError("invalid object size")
            seen.add(digest)
            name = f"objects/{digest}.json"
            expected_names.add(name)
            info = members.get(name)
            if info is None or info.file_size != size:
                raise CacheFormatError("bundle object size does not match manifest")
            # Stream the member with a hard byte cap instead of
            # ``archive.read(info)``: the ZIP central-directory
            # ``file_size`` is attacker-controlled, so a member declaring
            # ``file_size = size`` could still expand into gigabytes and
            # exhaust memory before the size/CRC checks fire. Reading
            # one byte past the cap lets us reject the member without
            # ever allocating the full uncompressed stream.
            cap = max(size, 0) + 1
            with archive.open(info, "r") as handle:
                body = handle.read(cap)
            if len(body) != size or hashlib.sha256(body).hexdigest() != digest:
                raise CacheFormatError("bundle object digest mismatch")
            try:
                artifact = validate_artifact(json.loads(body))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise CacheFormatError("bundle object is not valid JSON") from exc
            if canonical_bytes(artifact) != body:
                raise CacheFormatError("bundle object JSON is not canonical")
            declared_total += size
            if on_artifact is None:
                artifacts.append(artifact)
            else:
                on_artifact(artifact)
                # Drop the parsed body/dict before the next iteration so
                # the loop's memory ceiling is the largest single artifact
                # rather than the sum of every one in the bundle.
                del artifact, body
        if set(members) != expected_names:
            raise CacheFormatError("bundle contains undeclared members")
        if manifest.get("uncompressed_bytes") != declared_total:
            raise CacheFormatError("bundle byte total does not match manifest")
        return manifest, artifacts


def import_bundle(source, store, *, progress=None, before_commit=None):
    """Validate the whole bundle, then immutably publish its objects.

    Validation is all-or-nothing: each artifact is spooled to a
    temporary directory as it validates, and objects are committed to
    the store only after ``read_bundle`` has verified every artifact
    body and every manifest-level check (declared members and total
    ``uncompressed_bytes``).  A malformed later object or a wrong
    manifest total therefore leaves the store untouched instead of
    persisting the earlier objects that had already parsed cleanly.
    Peak memory stays bounded to a single artifact — the spool lives
    on disk, not in the parsed-artifact list.  The returned artifact
    list is intentionally empty in this streaming mode — callers that
    need to plant these artifacts on a database should read them back
    from ``store`` (e.g. via ``materialize_local_store``) after import.
    """
    added = 0
    existing = 0
    detector_runtimes = set()
    classifier_runtimes = set()

    spool = tempfile.mkdtemp(prefix="vireo-import-spool-")
    try:
        # (digest, spool_path, artifact_type, runtime_fingerprint)
        staged = []

        def _stage(artifact):
            body = canonical_bytes(artifact)
            digest = hashlib.sha256(body).hexdigest()
            path = os.path.join(spool, f"{digest}.json")
            with open(path, "wb") as handle:
                handle.write(body)
            staged.append((
                digest,
                path,
                artifact.get("type"),
                artifact.get("runtime_fingerprint"),
            ))

        manifest, _artifacts = read_bundle(source, on_artifact=_stage, progress=progress)
        if before_commit:
            before_commit()
        for _digest, path, artifact_type, runtime in staged:
            if progress:
                progress("Saving results", added + existing, len(staged))
            with open(path, "rb") as handle:
                body = handle.read()
            artifact = validate_artifact(json.loads(body))
            _committed, created = store.put(artifact)
            if created:
                added += 1
            else:
                existing += 1
            if artifact_type == "detection":
                detector_runtimes.add(runtime)
            elif artifact_type == "classification":
                classifier_runtimes.add(runtime)
    finally:
        shutil.rmtree(spool, ignore_errors=True)

    return {
        "manifest": manifest,
        "artifacts": [],
        "added": added,
        "already_present": existing,
        "detector_runtimes": detector_runtimes,
        "classifier_runtimes": classifier_runtimes,
    }


def _export_detection_artifacts(db, detection_rows, artifacts, summary):
    """Append a portable artifact per fully identified detector run."""
    for row in detection_rows:
        if not _is_sha256(row["file_hash"]):
            summary["skipped_missing_hash"] += 1
            continue
        if not _is_sha256(row["runtime_fingerprint"]):
            summary["skipped_legacy"] += 1
            continue
        input_block, expected_input = catalog_detector_input(
            row["file_hash"], row["detector_model"], row["focus_area"],
        )
        if row["input_fingerprint"] != expected_input:
            summary["skipped_incompatible_input"] += 1
            continue
        detections = db.computation_cache.run_detection_boxes(
            row["photo_id"], row["detector_model"], row["runtime_fingerprint"],
        )
        subjects = [{
            "key": f"d{index}",
            "kind": "box",
            "box": {
                "x": det["box_x"], "y": det["box_y"],
                "w": det["box_w"], "h": det["box_h"],
            },
            "confidence": det["detector_confidence"],
            "category": det["category"] or "animal",
        } for index, det in enumerate(detections)]
        artifacts.append({
            "artifact_schema": ARTIFACT_SCHEMA,
            "type": "detection",
            "detector_model": row["detector_model"],
            "photo_sha256": row["file_hash"],
            "runtime_fingerprint": row["runtime_fingerprint"],
            "input_fingerprint": expected_input,
            "input": input_block,
            "completed": True,
            "subjects": subjects,
        })
        summary["detector_runs"] += 1


def _prediction_candidate(prediction):
    """Return the portable candidate for one stored prediction row."""
    candidate = {
        "species": prediction["species"],
        "confidence": prediction["confidence"],
    }
    # Omitted rather than serialized as null when absent: an artifact
    # published from rows written before the column existed must
    # materialize as "not recorded", and a key that is simply not there
    # cannot be mistaken for a measured zero.
    if prediction["match_score"] is not None:
        candidate["match_score"] = prediction["match_score"]
    taxonomy = {
        "taxon_id": prediction["source_taxon_id"],
        "scientific_name": prediction["scientific_name"],
        "kingdom": prediction["taxonomy_kingdom"],
        "phylum": prediction["taxonomy_phylum"],
        "class": prediction["taxonomy_class"],
        "order": prediction["taxonomy_order"],
        "family": prediction["taxonomy_family"],
        "genus": prediction["taxonomy_genus"],
    }
    taxonomy = {key: value for key, value in taxonomy.items() if value}
    if taxonomy:
        candidate["taxonomy"] = taxonomy
    return candidate


def _classification_subjects(db, row):
    """Return the portable subjects for one classifier run row."""
    classified = db.computation_cache.classified_detections(row)
    subjects = []
    for index, detection in enumerate(classified):
        subject = _subject_for_detection(f"d{index}", detection, db, detection["id"])
        predictions = db.computation_cache.run_predictions(
            detection["id"], row["classifier_model"], row["labels_fingerprint"],
        )
        candidates = []
        for prediction in predictions:
            candidates.append(_prediction_candidate(prediction))
        subject["candidates"] = candidates
        match = _match_summary_row(
            db, detection["id"], row["classifier_model"],
            row["labels_fingerprint"],
        )
        if match is not None:
            subject["match"] = match
        subjects.append(subject)
    return subjects


def _export_classification_artifacts(db, artifacts, summary):
    """Append a portable artifact per fully identified classifier run."""
    classifier_rows = db.computation_cache.portable_classifier_runs()
    for row in classifier_rows:
        if not _is_sha256(row["file_hash"]):
            summary["skipped_missing_hash"] += 1
            continue
        if (
            not _is_sha256(row["runtime_fingerprint"])
            or not _is_sha256(row["detector_runtime"])
            or not _is_sha256(row["labels_fingerprint_full"])
        ):
            summary["skipped_legacy"] += 1
            continue
        subjects = _classification_subjects(db, row)
        input_block, expected_input = classification_input(
            row["file_hash"], row["detector_runtime"], subjects,
        )
        if row["input_fingerprint"] != expected_input:
            summary["skipped_incompatible_input"] += 1
            continue
        label_meta = db.computation_cache.labels_metadata(
            row["labels_fingerprint"],
        )
        artifacts.append({
            "artifact_schema": ARTIFACT_SCHEMA,
            "type": "classification",
            "classifier_model": row["classifier_model"],
            # Without it the importer records NULL, which reads as a
            # standard crops run even for raw-rendition predictions.
            "input_recipe": row["input_recipe"],
            "detector_model": row["detector_model"],
            "photo_sha256": row["file_hash"],
            "runtime_fingerprint": row["runtime_fingerprint"],
            "detector_runtime_fingerprint": row["detector_runtime"],
            "input_fingerprint": expected_input,
            "input": input_block,
            "labels": {
                "fingerprint": row["labels_fingerprint_full"],
                "short_fingerprint": row["labels_fingerprint"],
                "display_name": label_meta["display_name"] if label_meta else None,
                "count": label_meta["label_count"] if label_meta else None,
            },
            "completed": True,
            "subjects": subjects,
        })
        summary["classifier_runs"] += 1


def exportable_artifacts(db, artifact_types=None):
    """Synthesize portable artifacts from fully identified database runs.

    Legacy rows and rows whose stored input identity cannot be reconstructed
    are intentionally skipped.  This lets the store be introduced without
    pretending pre-migration inference had a stronger identity than it did.
    """
    artifact_types = set(artifact_types or _ARTIFACT_TYPES)
    unknown = artifact_types - _ARTIFACT_TYPES
    if unknown:
        raise CacheFormatError(f"unknown artifact types: {sorted(unknown)!r}")
    # Classification subjects are keyed to detector-owned boxes. Keep the
    # export dependency-closed so a destination can materialize the imported
    # classifier runs without first reproducing detection locally.
    if "classification" in artifact_types:
        artifact_types.add("detection")
    artifacts = []
    summary = {
        "detector_runs": 0,
        "classifier_runs": 0,
        "skipped_legacy": 0,
        "skipped_missing_hash": 0,
        "skipped_incompatible_input": 0,
    }

    detection_rows = db.computation_cache.portable_detector_runs()
    if "detection" in artifact_types:
        _export_detection_artifacts(db, detection_rows, artifacts, summary)

    if "classification" in artifact_types:
        _export_classification_artifacts(db, artifacts, summary)
    return artifacts, summary


def exportable_run_counts(db):
    """Cheap Settings-page counts without synthesizing every payload."""
    detector = db.computation_cache.exportable_detector_counts()
    classifier = db.computation_cache.exportable_classifier_counts()
    return {
        "detector_runs": detector["portable"] or 0,
        "classifier_runs": classifier["portable"] or 0,
        "skipped_legacy": (detector["legacy"] or 0) + (classifier["legacy"] or 0),
        "skipped_missing_hash": (
            (detector["missing_hash"] or 0)
            + (classifier["missing_hash"] or 0)
        ),
        "skipped_incompatible_input": 0,
    }


def _is_recognized_detector_runtime(detector_model, runtime, extra=None):
    """True when this Vireo install can identify the artifact's runtime.

    A bundle produced by a newer or foreign runtime carries a well-formed
    fingerprint that this catalog cannot describe or reproduce.  Installing
    such rows would let matching classification artifacts surface too, so
    materialization skips them until the local install recognizes the
    runtime (e.g. matching MegaDetector weights are downloaded).  The
    artifact itself remains in the object store and a later
    ``materialize_local_store`` picks it up once the runtime is known.

    ``extra`` may hold additional trusted runtime fingerprints — callers
    that already validated a runtime through some other channel (tests
    seeding fixtures, an install-time weight registry) pass them here so
    the built-in local check does not have to grow special cases.
    """
    if not _is_sha256(runtime):
        return False
    if extra and runtime in extra:
        return True
    if detector_model == "full-image":
        return runtime == full_image_runtime_fingerprint()
    if detector_model == "megadetector-v6":
        try:
            local = megadetector_runtime_fingerprint()
        except (ImportError, OSError, ValueError):
            # ImportError also fires when the `detector` module is not
            # installed on this instance — quarantine, don't propagate.
            return False
        return local is not None and runtime == local
    return False


def _local_classifier_runtimes(classifier_model, cache):
    """Yield locally-derivable classifier runtimes with matching model name.

    A classifier runtime encodes ``(model_identity, labels_fingerprint,
    detector_runtime)``.  Bundle artifacts carry the derived hash rather
    than the ingredients, so recognition asks: for this ``classifier_model``
    name, does any installed classifier produce the same hash for the
    same labels + detector runtime?  This helper returns just the model
    identities so the caller can plug in the artifact's own labels /
    detector runtime before comparing.

    ``cache`` is a mutable dict scoped to one materialize call — we hash
    each classifier only once regardless of how many artifacts reference
    it.
    """
    if classifier_model in cache:
        return cache[classifier_model]
    identities = []
    try:
        from models import get_models
    except ImportError:
        cache[classifier_model] = identities
        return identities
    try:
        installed = get_models()
    except Exception:  # broad: model discovery reads config and model dirs; without it identities stay unmatched
        log.warning("Could not list installed models to match classifier identities", exc_info=True)
        cache[classifier_model] = identities
        return identities
    for model in installed:
        if not model.get("downloaded"):
            continue
        if model.get("name") != classifier_model:
            continue
        try:
            identity = classifier_model_identity(model)
        except (OSError, ValueError):
            identity = None
        if identity is not None:
            identities.append(identity)
    cache[classifier_model] = identities
    return identities


def _is_recognized_classifier_runtime(
    classifier_model,
    labels_fingerprint_full,
    detector_runtime,
    classifier_runtime,
    identity_cache,
    extra=None,
):
    """True when this install can reproduce the artifact's classifier runtime.

    A classification artifact carries only the derived
    ``runtime_fingerprint``.  To trust it, this install must be able to
    recreate that hash from its own installed classifier for the same
    labels + detector runtime.  A newer, foreign, or renamed classifier
    fails this test and its predictions are quarantined in the object
    store until a matching classifier lands.  Callers that already
    validated a runtime through some other channel (tests seeding
    fixtures, an active classify job that just resolved its own runtime)
    pass it via ``extra`` so the built-in check does not have to grow
    special cases.
    """
    if not _is_sha256(classifier_runtime):
        return False
    if extra and classifier_runtime in extra:
        return True
    if (
        not _is_sha256(labels_fingerprint_full)
        or not _is_sha256(detector_runtime)
    ):
        return False
    # Peek the local taxonomy identity: an install with taxonomy loaded
    # produces classifier runs whose runtime_fingerprint bakes in that
    # taxonomy's content hash. Without this, imports from another install
    # with matching model/labels/detector but different (or no) taxonomy
    # would be treated as unknown runtimes even though this install would
    # reproduce the hash exactly. Only the *local* identity is accepted:
    # an artifact whose taxonomy_identity does not match this install is
    # a semantic mismatch (different species/hierarchy enrichment) and
    # must stay quarantined until re-classified against the local
    # taxonomy — same policy the model/labels/detector-runtime dimensions
    # already enforce.
    tax_id = local_taxonomy_identity()
    for identity in _local_classifier_runtimes(
        classifier_model, identity_cache,
    ):
        expected = classifier_runtime_fingerprint(
            identity, labels_fingerprint_full, detector_runtime,
            taxonomy_identity=tax_id,
        )
        if expected == classifier_runtime:
            return True
    return False


def _backfill_classification_enrichment(
    db, detection_id, classifier_model, labels_short, subject,
):
    """Fill in match-strength enrichment missing from an already-materialized run.

    Called from the ``already_materialized`` short-circuit below: the incoming
    artifact matches the DB's existing (photo, model, labels, runtime, input)
    identity, so the predictions and classifier_runs marker are already
    there. But that identity does NOT include the enrichment fields — a
    pre-feature artifact and an enriched one for the same run share every
    identity component, and the ``_classification_enrichment_rank`` preference
    only wins the tiebreaker *within a single materialize call*. When the
    unenriched artifact was applied by an earlier import and the enriched
    version arrives later, the short-circuit fires; without this backfill
    it would drop the enrichment, permanently locking "not recorded" in
    behind the ``classifier_runs`` gate.

    Never overwrites values already recorded — a real measurement wins over a
    later import every time. Returns True when any row was actually filled in
    so the caller can distinguish "matched but nothing to do" from "matched
    and backfilled" for reporting.
    """
    from keyword_normalization import normalize_keyword_display

    filled = False
    for candidate in subject.get("candidates", ()):
        raw_score = candidate.get("match_score")
        if raw_score is None:
            continue
        species = normalize_keyword_display(candidate.get("species", ""))
        if not species:
            continue
        if db.computation_cache.fill_missing_match_score(
            raw_score, detection_id, classifier_model, labels_short, species,
        ):
            filled = True
    match = subject.get("match")
    if match and match.get("max_match_score") is not None:
        if not db.model_runs.has_classifier_match_score(
            detection_id, classifier_model, labels_short,
        ):
            db.computation_cache.insert_match_summary(
                detection_id, classifier_model, labels_short, match,
            )
            filled = True
        elif match.get("background_score") is not None and (
            # Summary row exists but predates the background fields; fill
            # in only the NULL background columns so a background-like
            # region is no longer unknown behind the already_materialized
            # short-circuit. The main score columns are never overwritten:
            # the local measurement remains authoritative (see
            # test_backfill_never_overwrites_existing_match_scores).
            db.computation_cache.fill_missing_background_match(
                detection_id, classifier_model, labels_short,
                match["background_score"], match.get("background_prompt"),
            )
        ):
            filled = True
    return filled


def _dedup_by_lookup_identity(items, key_fn, prefer=None):
    """Keep one artifact per lookup identity, chosen by content.

    Break same-lookup-identity ties by lexicographically lowest
    ``artifact_digest`` before any per-runtime dedup below runs.  Without
    this, when a bundle declares divergent artifacts for the same
    ``(photo_sha256, runtime_fingerprint, input_fingerprint)`` (e.g. the
    same detector run's subjects rewritten with different rounding), the
    downstream stable sort at end of this block preserves manifest order
    and different installs would surface different boxes/species solely
    because of manifest ordering.  Digest is canonical-bytes-derived so
    the winner is content-defined and identical across installs.

    A caller-supplied ``prefer`` returns a *rank* (lower wins) — any
    orderable value, so classification can hand back a tuple that tiers
    "missing match block" above "missing background fields within the
    match block" — that jumps ahead of the digest tiebreaker.
    Classification uses it to prefer artifacts carrying a ``match``
    block over pre-feature artifacts for the same lookup identity, and
    to prefer a match block carrying background fields over one that
    predates them. Adding either block only changes the digest, so
    without a preference the enriched artifact loses roughly half the
    time and the "not recorded" state gets permanently locked in
    behind the ``classifier_runs`` gate.
    """
    best = {}
    for item in items:
        key = key_fn(item)
        rank = prefer(item) if prefer is not None else 0
        digest = artifact_digest(item)
        prior = best.get(key)
        if prior is None or (rank, digest) < (prior[0], prior[1]):
            best[key] = (rank, digest, item)
    return [entry[2] for entry in best.values()]


def _classification_enrichment_rank(artifact):
    """Rank by missing enrichment, strongest first (lower wins).

    A two-step tuple: how many subjects lack a ``match`` block at all,
    then how many carry one that still predates the background fields.
    A missing block weighs more than a block missing only its background
    columns, so a partially-enriched artifact never beats a complete one.

    Without the second step a pre-background ``match`` and a post-change
    ``match`` share identical rank 0 (both have ``"match"``), and the
    digest tiebreaker can hand the win to the older artifact. The
    ``already_materialized`` short-circuit then skips the enrichment
    backfill's main-score insert, leaving ``background_score`` NULL and
    letting background-like regions keep opening Highlights buckets.

    The counts are also what ``materialize_artifacts`` uses to detect
    interrupted enrichment passes — an older artifact carrying a match
    block for one subject while a later complete artifact carries blocks
    for every subject would otherwise tie on a boolean "has at least
    one" tiebreaker and fall back to the digest sort.
    """
    subjects = artifact.get("subjects", ())
    # A ``match`` key with a non-dict value (e.g. ``null``, which
    # ``_validate_subject_match`` accepts as "not recorded") counts the
    # same as a missing key: the background-score check below would index
    # into ``None`` otherwise. A dict with no ``background_score`` is
    # still a pre-enrichment block and counts under ``no_background``.
    no_match = sum(
        1 for subject in subjects if not isinstance(subject.get("match"), dict)
    )
    no_background = sum(
        1 for subject in subjects
        if isinstance(subject.get("match"), dict)
        and "background_score" not in subject["match"]
    )
    return (no_match, no_background)


def _dedup_artifacts(normalized):
    """Split validated artifacts by type and dedup each by lookup identity."""
    detection_items = [a for a in normalized if a["type"] == "detection"]
    classification_items = [a for a in normalized if a["type"] == "classification"]
    detection_items = _dedup_by_lookup_identity(
        detection_items,
        lambda a: (
            a["photo_sha256"], a["detector_model"],
            a["runtime_fingerprint"], a["input_fingerprint"],
        ),
    )
    classification_items = _dedup_by_lookup_identity(
        classification_items,
        lambda a: (
            a["photo_sha256"], a["classifier_model"], a["detector_model"],
            a["labels"]["fingerprint"],
            a["detector_runtime_fingerprint"],
            a["runtime_fingerprint"], a["input_fingerprint"],
        ),
        prefer=_classification_enrichment_rank,
    )
    return detection_items, classification_items


class _ArtifactMaterialization:
    """One ``materialize_artifacts`` call: its trust context, tallies and cache.

    ``identity_cache`` is shared by the runtime choice and the recognition
    gate so each classifier identity is resolved once per call.
    """

    def __init__(self, db, known_runtimes, known_classifier_runtimes):
        self.db = db
        self.known_runtimes = known_runtimes
        self.known_classifier_runtimes = known_classifier_runtimes
        self.identity_cache = {}
        self.result = {
            "matched_photos": 0,
            "detector_runs_applied": 0,
            "classifier_runs_applied": 0,
            "already_materialized": 0,
            "enrichment_backfilled": 0,
            "stored_unmatched": 0,
            "pinned_older_runtime": 0,
            "label_collisions": 0,
            "unknown_runtime": 0,
            "unknown_classifier_runtime": 0,
            "classifier_deferred_pending_detection": 0,
        }
        self.matched_photo_ids = set()

    def _classifier_runtime_recognized(self, artifact):
        return _is_recognized_classifier_runtime(
            artifact["classifier_model"],
            artifact["labels"]["fingerprint"],
            artifact["detector_runtime_fingerprint"],
            artifact["runtime_fingerprint"],
            self.identity_cache,
            extra=self.known_classifier_runtimes,
        )

    def choose_detections(self, detection_items):
        """Collapse detection artifacts to one per (photo, detector_model).

        Trusted detection artifacts for the same (photo, detector_model)
        can carry multiple runtime_fingerprints -- e.g. the local store
        was populated by successive imports from different weights.  Every
        ``materialize_local_store`` call would otherwise write each of
        them in turn, and each runtime change deletes the currently
        selected detections and cascades their unreviewed predictions.
        The result is churn on every reapply plus a settled winner of
        whichever runtime happens to sort last.  Collapse to one artifact
        per logical (photo, detector_model) run before the loop, preferring
        whichever runtime the catalog already has installed so routine
        cache reapplication is a no-op; ties fall back to a deterministic
        (runtime_fingerprint, artifact_digest) sort so repeated calls stay
        stable regardless of iteration order.
        """
        detection_by_key = {}
        for artifact in detection_items:
            key = (artifact["photo_sha256"], artifact["detector_model"], artifact["input_fingerprint"])
            detection_by_key.setdefault(key, []).append(artifact)
        chosen_detections = []
        for (photo_sha256, detector_model, _input), candidates in detection_by_key.items():
            if len(candidates) == 1:
                chosen_detections.append(candidates[0])
                continue
            existing = self.db.computation_cache.installed_detector_runtime(
                photo_sha256, detector_model,
            )
            existing_runtime = (
                existing["runtime_fingerprint"] if existing else None
            )
            match = next(
                (c for c in candidates
                 if c["runtime_fingerprint"] == existing_runtime),
                None,
            )
            chosen_detections.append(
                match if match is not None
                else min(
                    candidates,
                    key=lambda a: (a["runtime_fingerprint"], artifact_digest(a)),
                )
            )
        return chosen_detections

    def choose_classifications(self, classification_items):
        """Collapse classification artifacts to one per logical run.

        Classification artifacts churn the same way: every artifact for one
        (photo, classifier, detector, labels, detector runtime, input) run
        lands on the same ``classifier_runs`` row, so two trusted runtimes
        would each replace the other's unreviewed predictions on every call,
        settling on whichever sorts last. Collapse to one per logical run,
        preferring the runtime the catalog already has installed; otherwise
        the lowest (runtime_fingerprint, digest) among runtimes this install
        recognizes, so the choice is stable and not a quarantined artifact.

        ``input_fingerprint`` is part of the key so per-detection artifacts
        from one photo stay separate: ``promote_and_publish_classifier_run``
        publishes one artifact per detection, each with a different input
        (subject/box). Grouping without it would collapse every detection's
        classification to one, leaving the rest unclassified on every
        reapply.
        """
        classification_by_key = {}
        for artifact in classification_items:
            key = (
                artifact["photo_sha256"], artifact["classifier_model"],
                artifact["detector_model"], artifact["labels"]["fingerprint"],
                artifact["detector_runtime_fingerprint"],
                artifact["input_fingerprint"],
            )
            classification_by_key.setdefault(key, []).append(artifact)
        chosen_classifications = []
        for key, candidates in classification_by_key.items():
            if len(candidates) == 1:
                chosen_classifications.append(candidates[0])
                continue
            chosen_classifications.append(
                self._choose_classification(key, candidates)
            )
        return chosen_classifications

    def _choose_classification(self, key, candidates):
        (
            photo_sha256, classifier_model, detector_model,
            _labels, _det_rt, input_fingerprint,
        ) = key
        existing = self.db.computation_cache.installed_classifier_runtime(
            photo_sha256, classifier_model,
            candidates[0]["labels"]["short_fingerprint"],
            input_fingerprint, detector_model,
        )
        match = None
        if existing is not None:
            # Only prefer the existing-runtime match when this install
            # can actually reproduce it; a stale row (obsolete or
            # foreign runtime) that pins a candidate here would be
            # quarantined by the recognition gate below, and the
            # recognized competitors have already been discarded, so
            # repeated materialization would never install a usable
            # result.
            match = next(
                (c for c in candidates
                 if c["runtime_fingerprint"] == existing["runtime_fingerprint"]
                 and self._classifier_runtime_recognized(c)),
                None,
            )
        if match is None:
            recognized = [
                c for c in candidates
                if self._classifier_runtime_recognized(c)
            ]
            match = min(
                recognized or candidates,
                key=lambda a: (a["runtime_fingerprint"], artifact_digest(a)),
            )
        return match

    def matching_photos(self, artifact):
        """Catalog rows that the artifact's original-only identity describes.

        v1 artifacts carry only the original ``photo_sha256`` in their
        input identity. When a destination photo has a
        ``companion_path`` (RAW+JPEG), Vireo processes the companion
        rendition, whose pixels can differ from the original even though
        both photos share the RAW's ``file_hash``. Materializing the
        original-only artifact onto that row would install detections
        and classifications for the wrong rendition, silently replacing
        locally correct results. Until an artifact variant declares
        companion or working-copy identity, skip catalog rows backed by
        either alternate rendition.
        """
        photos = self.db.computation_cache.original_backed_photos(artifact["photo_sha256"])
        if artifact["type"] != "detection" or artifact["detector_model"] != "megadetector-v6":
            return photos
        return [p for p in photos if catalog_detector_input(
            artifact["photo_sha256"], artifact["detector_model"], p["focus_area"],
        )[1] == artifact["input_fingerprint"]]

    def apply_detection(self, artifact, photos):
        db = self.db
        result = self.result
        if not _is_recognized_detector_runtime(
            artifact["detector_model"], artifact["runtime_fingerprint"],
            extra=self.known_runtimes,
        ):
            # Quarantine: keep the object in the store but don't plant a
            # detector_runs row this install cannot describe.  A future
            # materialize call after weights install will recognize it.
            result["unknown_runtime"] += 1
            return
        detections = [{
            "box": subject["box"],
            "confidence": subject["confidence"],
            "category": subject["category"],
        } for subject in artifact["subjects"]]
        for photo in photos:
            photo_id = photo["id"]
            existing = db.computation_cache.detector_run_identity(
                photo_id, artifact["detector_model"],
            )
            if existing is not None and (
                existing["runtime_fingerprint"] == artifact["runtime_fingerprint"]
                and existing["input_fingerprint"] == artifact["input_fingerprint"]
            ):
                result["already_materialized"] += 1
                continue
            detection_store.write_detection_batch(
                db, photo_id,
                artifact["detector_model"],
                detections,
                runtime_fingerprint=artifact["runtime_fingerprint"],
                input_fingerprint=artifact["input_fingerprint"],
            )
            current = db.computation_cache.detector_run_identity(
                photo_id, artifact["detector_model"],
            )
            if (
                current is None
                or current["runtime_fingerprint"] != artifact["runtime_fingerprint"]
                or current["input_fingerprint"] != artifact["input_fingerprint"]
            ):
                result["pinned_older_runtime"] += 1
            else:
                result["detector_runs_applied"] += 1

    def apply_classification(self, artifact, photos):
        db = self.db
        result = self.result
        labels = artifact["labels"]
        collision = db.computation_cache.labels_fingerprint_collision(
            labels["short_fingerprint"], labels["fingerprint"],
        )
        if collision and labels["short_fingerprint"] != "tol":
            result["label_collisions"] += 1
            return

        # Quarantine classification artifacts whose classifier runtime
        # this install cannot reproduce.  The detector-runtime gate above
        # only proves this catalog can describe the source detections;
        # the classifier itself may still be a newer, foreign, or
        # renamed model whose predictions would silently surface as
        # authoritative results.  A future materialize call after the
        # matching classifier is installed will pick these up.
        if not self._classifier_runtime_recognized(artifact):
            result["unknown_classifier_runtime"] += 1
            return

        for photo in photos:
            photo_id = photo["id"]
            detector_runtime = db.model_runs.detector_runtime_fingerprint(
                photo_id, artifact["detector_model"],
            )
            if (
                detector_runtime is None
                or detector_runtime != artifact["detector_runtime_fingerprint"]
            ):
                # Detector dependency not yet available on this install.
                # A follow-up materialize call after detection runs (or
                # after the detector's own artifacts are recognized) will
                # pick these up.
                result["classifier_deferred_pending_detection"] += 1
                continue
            from detection_id import detection_id as compute_detection_id
            from keyword_normalization import normalize_keyword_display

            try:
                db.computation_cache.upsert_imported_labels_fingerprint(
                    labels["short_fingerprint"], labels["fingerprint"],
                    labels.get("display_name"), labels.get("count"),
                )
                applied_subjects = 0
                for subject in artifact["subjects"]:
                    if self._apply_classification_subject(
                        artifact, photo_id, subject,
                        compute_detection_id, normalize_keyword_display,
                    ):
                        applied_subjects += 1
                db.commit()
                result["classifier_runs_applied"] += applied_subjects
            except Exception:
                db.rollback()
                raise

    def _apply_classification_subject(
        self, artifact, photo_id, subject,
        compute_detection_id, normalize_keyword_display,
    ):
        """Install one subject's classification; True when a run was written."""
        db = self.db
        result = self.result
        labels = artifact["labels"]
        detection_id = self._subject_detection_id(
            artifact, photo_id, subject, compute_detection_id,
        )
        if detection_id is None:
            return False
        check = subject.get("candidate_subject")
        if check is not None:
            db.candidate_subjects.record(detection_id, check, promoted=True)
        prior = db.computation_cache.classifier_run_identity(
            detection_id, artifact["classifier_model"],
            labels["short_fingerprint"],
        )
        if prior is not None and (
            prior["runtime_fingerprint"] == artifact["runtime_fingerprint"]
            and prior["input_fingerprint"] == artifact["input_fingerprint"]
        ):
            # Same identity, but the artifact may carry match-
            # strength fields that were not part of the identity
            # and were dropped when the pre-feature version of
            # this same run was applied by an earlier import.
            # See ``_backfill_classification_enrichment``.
            if _backfill_classification_enrichment(
                db, detection_id,
                artifact["classifier_model"],
                labels["short_fingerprint"], subject,
            ):
                result["enrichment_backfilled"] += 1
            result["already_materialized"] += 1
            return False
        if db.computation_cache.manual_review_exists(
            detection_id, artifact["classifier_model"],
            labels["short_fingerprint"],
        ):
            result["pinned_older_runtime"] += 1
            return False
        self._replace_subject_classification(
            artifact, detection_id, subject, normalize_keyword_display,
        )
        return True

    def _subject_detection_id(
        self, artifact, photo_id, subject, compute_detection_id,
    ):
        db = self.db
        if subject["kind"] == "full_image":
            detection = db.computation_cache.full_image_detection(photo_id)
            detection_id = detection["id"] if detection else None
        else:
            box = subject["box"]
            detection_id = compute_detection_id(
                photo_id,
                artifact["detector_model"],
                (box["x"], box["y"], box["w"], box["h"]),
                subject.get("category", "animal"),
            )
            if not db.computation_cache.detection_exists(detection_id):
                detection_id = None
        return detection_id

    def _replace_subject_classification(
        self, artifact, detection_id, subject, normalize_keyword_display,
    ):
        db = self.db
        labels = artifact["labels"]
        # Predictions can predate classifier_runs. Replace all
        # unreviewed candidates before certifying this artifact.
        db.computation_cache.delete_run_predictions(
            detection_id, artifact["classifier_model"],
            labels["short_fingerprint"],
        )
        for candidate in subject["candidates"]:
            db.computation_cache.insert_imported_prediction(
                detection_id, artifact["classifier_model"],
                labels["short_fingerprint"], labels["fingerprint"],
                normalize_keyword_display(candidate["species"]), candidate,
            )
        self._replace_subject_match_score(artifact, detection_id, subject)
        db.computation_cache.upsert_imported_classifier_run(
            detection_id, artifact["classifier_model"],
            labels["short_fingerprint"], labels["fingerprint"],
            artifact["runtime_fingerprint"],
            artifact["input_fingerprint"],
            len(subject["candidates"]), artifact.get("input_recipe"),
        )

    def _replace_subject_match_score(self, artifact, detection_id, subject):
        """Replace the run-level match summary for one materialized subject."""
        db = self.db
        labels = artifact["labels"]
        # Written alongside the classifier_runs marker the caller
        # writes next, and
        # for the same reason it has to be written here at all:
        # that marker is the re-classification gate, so a
        # detection materialized from cache is never inferred
        # again and would otherwise report "match strength not
        # recorded" forever despite originating from real
        # inference. Omitted from the artifact => no row, which is
        # the honest state for a pre-feature bundle.
        #
        # Delete the existing summary as part of the replacement
        # BEFORE the conditional insert: materializing an older
        # artifact (no ``match`` block) over a catalog that
        # already carries a score for the same
        # (detection, model, fingerprint) would otherwise leave
        # the previous runtime's score attached to the fresh
        # prediction rows, contradicting the "not recorded" state
        # the missing block is meant to express.
        db.computation_cache.delete_match_summary(
            detection_id, artifact["classifier_model"],
            labels["short_fingerprint"],
        )
        match = subject.get("match")
        if match and match.get("max_match_score") is not None:
            db.computation_cache.insert_match_summary(
                detection_id, artifact["classifier_model"],
                labels["short_fingerprint"], match,
            )


def materialize_artifacts(
    db, artifacts, known_runtimes=None, known_classifier_runtimes=None,
):
    """Apply portable output to every matching non-rejected catalog row.

    Review rows are never inserted.  Existing matching materializations are
    left alone, so a later artifact cannot churn already-surfaced results.

    ``known_runtimes`` extends the built-in whitelist of DETECTOR runtimes
    this install recognizes.  ``known_classifier_runtimes`` does the same
    for classifier runtimes — callers with additional trust context (a
    classify job that just resolved its own runtime) pass them here so
    the built-in local check does not have to grow special cases.
    """
    normalized = [validate_artifact(artifact) for artifact in artifacts]
    detection_items, classification_items = _dedup_artifacts(normalized)
    run = _ArtifactMaterialization(
        db, known_runtimes, known_classifier_runtimes,
    )
    chosen_detections = run.choose_detections(detection_items)
    classification_items = run.choose_classifications(classification_items)
    # Sort each group by digest so classification order is also
    # content-defined instead of manifest-defined.
    chosen_detections.sort(key=artifact_digest)
    classification_items.sort(key=artifact_digest)
    normalized = chosen_detections + classification_items

    for artifact in normalized:
        photos = run.matching_photos(artifact)
        if not photos:
            run.result["stored_unmatched"] += 1
            continue
        run.matched_photo_ids.update(row["id"] for row in photos)

        if artifact["type"] == "detection":
            run.apply_detection(artifact, photos)
            continue
        run.apply_classification(artifact, photos)
    run.result["matched_photos"] = len(run.matched_photo_ids)
    return run.result


def materialize_local_store(
    db, store=None, known_runtimes=None, known_classifier_runtimes=None,
):
    """Apply stored objects that match the catalog's current photo hashes.

    Runtime fingerprints previously recorded via
    ``ArtifactStore.record_trusted_runtimes`` are unioned into the
    ``known_runtimes`` / ``known_classifier_runtimes`` sets so that
    artifacts whose photos were cataloged after their import bundle
    landed still plant on the next call — the import-time whitelist was
    scoped to one HTTP request and could not reach the later reapply.
    """
    store = store or ArtifactStore()
    persisted_det, persisted_clf = store.trusted_runtimes()
    if persisted_det:
        known_runtimes = set(known_runtimes or ()) | persisted_det
    if persisted_clf:
        known_classifier_runtimes = (
            set(known_classifier_runtimes or ()) | persisted_clf
        )
    artifacts = [artifact for _digest, artifact in (store.iter_artifacts() or ())]
    if not artifacts:
        return {
            "matched_photos": 0,
            "detector_runs_applied": 0,
            "classifier_runs_applied": 0,
        }
    return materialize_artifacts(
        db, artifacts,
        known_runtimes=known_runtimes,
        known_classifier_runtimes=known_classifier_runtimes,
    )
