"""Encounter segmentation for the culling pipeline (Stage 2).

Groups photos into encounters — contiguous runs of images of the same
subject in the same situation. Two-pass approach:
  Pass 1: Cut timeline into microsegments on adjacent-pair similarity
  Pass 2: Merge neighboring microsegments that are likely the same encounter

All thresholds are configurable with defaults from the pipeline design doc.
"""

import logging
import math
from collections import defaultdict
from datetime import datetime

import numpy as np
from species_identity import species_entry_key

log = logging.getLogger(__name__)

# Default thresholds (from design doc, subject to calibration)
DEFAULTS = {
    # S_enc weights
    "w_time": 0.35,
    "w_subj": 0.35,
    "w_global": 0.15,
    # Raised from the design-doc 0.10: at 0.10 a species mismatch barely dented
    # the score, so a lone bird got merged into a neighboring encounter of a
    # different species (and inherited its majority-vote label). A heavier
    # species vote lets a disjoint top-5 (sim_species == 0) resist the merge.
    "w_species": 0.40,
    "w_meta": 0.05,
    # Similarity parameters
    "tau_enc": 40.0,  # time constant for sim_time (seconds)
    # Pass 1 cut thresholds
    "hard_cut_time": 180.0,  # seconds
    "hard_cut_score": 0.42,
    "soft_cut_score": 0.52,
    # A confident classifier change is stronger evidence than the blended
    # similarity score: two clearly identified, different species should not
    # remain in one encounter merely because they were photographed seconds
    # apart against the same background. Confidence is averaged across the
    # models present on each photo; the winning species must also clear the
    # runner-up by the configured margin.
    "species_hard_cut_confidence": 0.80,
    "species_hard_cut_margin": 0.60,
    # A confident species change between frames this close together, on
    # heavily overlapping detection boxes, is the classifier disagreeing about
    # one bird, not a new subject: two animals do not swap places in a fraction
    # of a second. 0 disables the exception. Available subject and scene
    # embeddings must agree too.
    "flip_continuity_max_gap": 0.5,  # seconds
    "flip_continuity_min_iou": 0.5,
    "flip_continuity_min_similarity": 0.8,
    # With one matching confirmed identity and nearly identical frames,
    # tolerate a brief pause or a weak box corroborated by its neighbors.
    "confirmed_flip_max_gap": 1.0,
    "confirmed_flip_hash_distance": 4,
    # Close neighbors can corroborate a missing detection with image evidence.
    "undetected_max_gap": 2.0,
    "undetected_global_similarity": 0.85,
    "undetected_hash_distance": 19,
    # Pass 2 merge thresholds
    "merge_score": 0.62,
    "merge_max_gap": 60.0,  # seconds
    "merge_tau": 20.0,  # time constant for merge gap decay
    # Informational threshold included in grouping traces. Eligibility is
    # resolved before segmentation by pipeline.load_photo_features.
    "weak_detection_confidence": 0.12,
    # Included in the grouping fingerprint so toggling weak-detection rescue
    # in workspace settings invalidates cached results. load_photo_features
    # gates rescue on this flag — flipping it re-labels the bracketed frames
    # subject_uncertain vs subject_absent, which changes encounter membership
    # and burst scoring. Not consumed by encounter segmentation directly.
    "weak_detection_rescue_enabled": True,
}


_warned_dim_mismatch = False


def _cosine_sim(a, b):
    """Cosine similarity between two vectors, clamped to [0, 1]."""
    if a is None or b is None:
        return 0.0
    if a.shape != b.shape:
        # Stale DINOv2 embeddings from a previous variant can slip through
        # when pipeline.dinov2_variant isn't configured (load_photo_features
        # only filters when it is). Treat as "no similarity signal" instead
        # of crashing the grouping stage with "shapes not aligned".
        global _warned_dim_mismatch
        if not _warned_dim_mismatch:
            log.warning(
                "Embedding dim mismatch (%s vs %s) — stale DINOv2 embeddings "
                "present; re-embed affected photos or set "
                "pipeline.dinov2_variant in config to drop them cleanly",
                a.shape, b.shape,
            )
            _warned_dim_mismatch = True
        return 0.0
    norm_a = np.linalg.norm(a)
    norm_b = np.linalg.norm(b)
    if norm_a == 0 or norm_b == 0:
        return 0.0
    return max(0.0, float(np.dot(a, b) / (norm_a * norm_b)))


def _parse_timestamp(ts):
    """Parse a timestamp string to datetime. Returns None on failure."""
    if ts is None:
        return None
    if isinstance(ts, datetime):
        return ts
    try:
        return datetime.fromisoformat(ts)
    except (ValueError, TypeError):
        return None


def _time_delta_seconds(ts_a, ts_b):
    """Absolute time difference in seconds between two timestamps."""
    if ts_a is None or ts_b is None:
        return float("inf")
    return abs((ts_a - ts_b).total_seconds())


def _haversine_meters(lat1, lon1, lat2, lon2):
    """Haversine distance between two GPS coordinates in meters."""
    R = 6_371_000  # Earth radius in meters
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2) ** 2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


# -- Pairwise similarity components (Section 2.1) --


def sim_time(dt_seconds, tau=40.0):
    """Time similarity: exp(-|dt| / tau). Range [0, 1]."""
    if dt_seconds == float("inf"):
        return 0.0
    return math.exp(-abs(dt_seconds) / tau)


def sim_embedding(emb_a, emb_b):
    """Embedding similarity: max(0, cosine(a, b)). Range [0, 1]."""
    return _cosine_sim(emb_a, emb_b)


def _has_similarity_signal(photo):
    """True if a photo carries any signal the score cut can act on.

    Decides whether a pair of timestamp-less photos can be judged by
    similarity (screenshots/exports with embeddings) or is genuinely
    signal-less (unreadable files — no detection ran, so no embeddings or
    species) and must instead be grouped by file order.

    A detector verdict counts too: subject_absent/subject_present means
    detection ran. compute_s_enc turns an absent-vs-present pair into an
    active dissimilarity (score cut), so we must NOT force-group such a pair
    by file order.

    Metadata counts too: sim_meta always contributes to compute_s_enc, so a
    usable focal length (> 0) or a GPS fix (both latitude and longitude) lets
    the score cut distinguish two timestamp-less photos (e.g. imported images
    with stripped capture dates but retained lens/GPS data). Force-grouping
    those by file order would discard the signal sim_meta would have produced.

    Only rows where detection genuinely never ran (no embeddings, no species,
    no detector verdict) AND that carry no usable metadata (no focal length,
    no GPS) are signal-less.
    """
    fl = photo.get("focal_length")
    has_focal = fl is not None and fl > 0
    has_gps = photo.get("latitude") is not None and photo.get("longitude") is not None
    return (
        photo.get("dino_subject_embedding") is not None
        or photo.get("dino_global_embedding") is not None
        or bool(grouping_species_predictions(photo))
        or bool(photo.get("subject_absent"))
        or bool(photo.get("subject_present"))
        or bool(photo.get("subject_uncertain"))
        or has_focal
        or has_gps
    )




def sim_species(species_a, species_b):
    """Species similarity via Bhattacharyya coefficient on shared top-5 species.

    Args:
        species_a: list of (species_name, confidence[, model]) tuples
        species_b: list of (species_name, confidence[, model]) tuples

    Returns:
        float in [0, 1]
    """
    if not species_a or not species_b:
        return 0.0
    dict_a = {species_entry_key(s): s[1] for s in species_a}
    dict_b = {species_entry_key(s): s[1] for s in species_b}
    shared = set(dict_a.keys()) & set(dict_b.keys())
    if not shared:
        return 0.0
    return sum(math.sqrt(dict_a[s] * dict_b[s]) for s in shared)


def grouping_species_predictions(photo):
    """Grouping evidence, leaving per-photo classifier predictions intact."""
    return photo.get("grouping_species_top5", photo.get("species_top5"))


def _normalized_species_name(name):
    """Return a stable comparison key for classifier species labels."""
    return " ".join(str(name or "").strip().casefold().split())


def _confident_species_prediction(photo, config=None):
    """Return a trustworthy winning species for one photo, or ``None``.

    Classifier rows are grouped by model so repeated detections from one model
    cannot manufacture consensus. Support for a species is its mean confidence
    across all models represented on the photo, with zero support from a model
    that chose another species. This makes two disagreeing classifiers
    appropriately cautious while still allowing a single strongly decisive
    classifier to provide evidence when it is the only model available.

    An explicit detector ``subject_absent`` verdict vetoes the prediction. The
    pipeline normally filters such predictions before grouping, but honoring
    the verdict here protects regrouping from stale cached classifications.
    """
    if photo.get("subject_absent"):
        return None

    entries = grouping_species_predictions(photo) or []
    if not entries:
        return None

    cfg = {**DEFAULTS, **(config or {})}
    min_confidence = cfg["species_hard_cut_confidence"]
    min_margin = cfg["species_hard_cut_margin"]

    by_model = defaultdict(dict)
    display_names = {}
    for entry in entries:
        if not entry or len(entry) < 2:
            continue
        name = str(entry[0] or "").strip()
        key = _normalized_species_name(species_entry_key(entry))
        try:
            confidence = float(entry[1])
        except (TypeError, ValueError):
            continue
        if not key or not math.isfinite(confidence) or not 0.0 <= confidence <= 1.0:
            continue
        model = str(entry[2] or "unknown") if len(entry) >= 3 else "unknown"
        prior = by_model[model].get(key)
        if prior is None or confidence > prior:
            by_model[model][key] = confidence
            display_names[key] = name

    if not by_model:
        return None

    model_count = len(by_model)
    species_keys = {key for predictions in by_model.values() for key in predictions}
    support = {
        key: sum(predictions.get(key, 0.0) for predictions in by_model.values()) / model_count
        for key in species_keys
    }
    ranked = sorted(support, key=lambda key: (-support[key], key))
    winner = ranked[0]
    winner_support = support[winner]
    runner_up_support = support[ranked[1]] if len(ranked) > 1 else 0.0

    # Require a strict majority of the represented classifiers to rank the
    # same winner first. Two models must therefore agree; with a larger
    # ensemble, one dissenting model cannot veto an otherwise clear result.
    model_wins = 0
    for predictions in by_model.values():
        model_winner = min(
            predictions,
            key=lambda key: (-predictions[key], key),
        )
        if model_winner == winner:
            model_wins += 1
    if model_wins < math.floor(model_count / 2) + 1:
        return None
    if winner_support < min_confidence:
        return None
    if winner_support - runner_up_support < min_margin:
        return None

    return {
        "photo_id": photo.get("id"),
        "species": display_names[winner],
        "key": winner,
        "confidence": winner_support,
        "margin": winner_support - runner_up_support,
        "model_count": model_count,
    }


def _box_iou(box_a, box_b):
    """Intersection over union of two normalized ``{x, y, w, h}`` boxes."""
    try:
        ax, ay, aw, ah = (float(box_a[k]) for k in ("x", "y", "w", "h"))
        bx, by, bw, bh = (float(box_b[k]) for k in ("x", "y", "w", "h"))
    except (KeyError, TypeError, ValueError):
        return 0.0
    if not all(math.isfinite(v) for v in (ax, ay, aw, ah, bx, by, bw, bh)) or min(aw, ah, bw, bh) <= 0:
        return 0.0
    inter = max(0.0, min(ax + aw, bx + bw) - max(ax, bx)) * max(0.0, min(ay + ah, by + bh) - max(ay, by))
    return inter / (aw * ah + bw * bh - inter)


def _hash_distance(a, b, key):
    hashes = (a.get(key), b.get(key))
    if all(isinstance(h, str) and len(h) == 16 for h in hashes):
        try:
            return (int(hashes[0], 16) ^ int(hashes[1], 16)).bit_count()
        except ValueError:
            pass
    return None


def _single_confirmation(photo):
    entries = photo.get("confirmed_species_identities") or []
    return entries[0].get("key") if len(entries) == 1 else None


def _different_confirmations(a, b):
    left, right = _single_confirmation(a), _single_confirmation(b)
    return bool(left and right and left != right)


def _confirmed_visual_pair(a, b, dt, cfg):
    """A near-identical scene and one shared confirmation support a weak box.

    A scene hash alone cannot distinguish two animals on the same perch.
    Keep the ordinary overlap, model agreement and embedding vetoes too.
    """
    if dt > cfg["confirmed_flip_max_gap"]:
        return False
    if a.get("folder_id") is None or a["folder_id"] != b.get("folder_id"):
        return False
    if not all(p.get("subject_present") or p.get("subject_uncertain") for p in (a, b)):
        return False
    if not (a.get("subject_present") or b.get("subject_present")):
        return False
    identity = _single_confirmation(a)
    if not identity or identity != _single_confirmation(b):
        return False
    distance = _hash_distance(a, b, "phash")
    return distance is not None and distance <= cfg["confirmed_flip_hash_distance"]


def _same_subject_flip(photo_a, photo_b, cfg):
    """Whether one subject explains a disagreement between successive frames.

    A confirmed visual pair can bridge a longer pause or a weak detection.
    Missing timestamps or boxes always keep the species cut.
    """
    max_gap = cfg["flip_continuity_max_gap"]
    if not max_gap or max_gap <= 0 or _different_confirmations(photo_a, photo_b):
        return False
    dt = _time_delta_seconds(_parse_timestamp(photo_a.get("timestamp")), _parse_timestamp(photo_b.get("timestamp")))
    both_detected = photo_a.get("subject_present") and photo_b.get("subject_present")
    if (not both_detected or dt > max_gap) and not _confirmed_visual_pair(photo_a, photo_b, dt, cfg):
        return False
    if _box_iou(photo_a.get("detection_box"), photo_b.get("detection_box")) < cfg["flip_continuity_min_iou"]:
        return False
    for key in ("dino_subject_embedding", "dino_global_embedding"):
        emb_a, emb_b = photo_a.get(key), photo_b.get(key)
        if emb_a is None or emb_b is None:
            continue
        if getattr(emb_a, "shape", None) != getattr(emb_b, "shape", None):
            return False
        if sim_embedding(emb_a, emb_b) < cfg["flip_continuity_min_similarity"]:
            return False
    return True


def _confident_species_disagreement(photo_a, photo_b, config=None):
    """Return ``(predictions, same_subject)`` when two photos' confident species differ.

    ``same_subject`` is True when ``_same_subject_flip`` attributes the
    disagreement to one subject. A species that two or more classifier models
    agree on is independent evidence of a different animal, so a prediction
    with ``model_count`` above 1 on either side keeps the cut. Returns ``None``
    when the photos do not disagree.
    """
    pred_a = _confident_species_prediction(photo_a, config=config)
    pred_b = _confident_species_prediction(photo_b, config=config)
    if pred_a is None or pred_b is None or pred_a["key"] == pred_b["key"]:
        return None
    single_model = _agreeing_models(photo_a, pred_a) == 1 and _agreeing_models(photo_b, pred_b) == 1
    return (pred_a, pred_b), single_model and _same_subject_flip(photo_a, photo_b, {**DEFAULTS, **(config or {})})


def _agreeing_models(photo, prediction):
    """How many classifier models lead with ``prediction``'s species on ``photo``.

    Reads ``top_species_by_model`` (every model's leading species, from the
    feature loader) when present, since the top-K species list can hide an
    agreeing second model; otherwise the models visible in that list.
    """
    by_model = photo.get("top_species_by_model")
    if not by_model:
        return prediction["model_count"]
    return sum(1 for key in by_model.values() if _normalized_species_name(key) == prediction["key"])


def _confident_species_conflict(photo_a, photo_b, config=None):
    """Return the two confident predictions when adjacent photos conflict.

    A disagreement attributed to one subject is not a conflict, so no grouping
    pass cuts or refuses a merge on it.
    """
    disagreement = _confident_species_disagreement(photo_a, photo_b, config=config)
    if disagreement is None or disagreement[1]:
        return None
    return disagreement[0]


def sim_meta(photo_a, photo_b):
    """Metadata similarity (focal length + GPS).

    Args:
        photo_a, photo_b: dicts with optional keys 'focal_length', 'latitude', 'longitude'

    Returns:
        float in [0, 1]
    """
    has_gps_a = photo_a.get("latitude") is not None and photo_a.get("longitude") is not None
    has_gps_b = photo_b.get("latitude") is not None and photo_b.get("longitude") is not None
    both_gps = has_gps_a and has_gps_b

    fl_a = photo_a.get("focal_length")
    fl_b = photo_b.get("focal_length")

    # Focal length similarity
    sim_fl = 0.0
    if fl_a and fl_b and fl_a > 0 and fl_b > 0:
        sim_fl = math.exp(-abs(math.log(fl_a / fl_b)) / 0.15)

    if both_gps:
        dist = _haversine_meters(
            photo_a["latitude"], photo_a["longitude"],
            photo_b["latitude"], photo_b["longitude"],
        )
        sim_gps = math.exp(-dist / 30.0)
        return 0.4 * sim_fl + 0.6 * sim_gps
    else:
        return sim_fl


def compute_s_enc(photo_a, photo_b, config=None, return_components=False):
    """Compute the combined encounter similarity score S_enc(a, b).

    Args:
        photo_a, photo_b: dicts with keys:
            - timestamp: datetime or ISO string
            - dino_subject_embedding: numpy array or None
            - dino_global_embedding: numpy array or None
            - species_top5: list of (name, confidence[, model]) tuples or None
            - latitude, longitude: float or None
            - focal_length: float or None
            - burst_id: str or None (camera burst ID)
        config: optional dict overriding DEFAULTS
        return_components: when True, return (score, components_dict) where
            components_dict maps each signal name to {value, weight, used}.

    Returns:
        float — similarity score (higher = more likely same encounter), or
        (float, dict) when return_components is True.
    """
    cfg = {**DEFAULTS, **(config or {})}

    ts_a = _parse_timestamp(photo_a.get("timestamp"))
    ts_b = _parse_timestamp(photo_b.get("timestamp"))
    dt = _time_delta_seconds(ts_a, ts_b)

    # Detector-state encoding from load_photo_features (mutually exclusive,
    # so at most one is True per photo):
    #   subject_absent  = detector ran, no qualifying detection (real signal)
    #   subject_present   = detector ran, has a qualifying detection
    #   subject_uncertain = weaker detection in a short sequence bracketed by
    #                       matching-species strong detections
    #   all False         = detector hasn't run yet — STATE IS UNKNOWN
    #
    # Three cases drive the subj/species treatment:
    #   - asymmetric (one absent, one *present*): contribute active 0 with
    #     full weight. The detector's "no subject" verdict on one side
    #     against affirmative evidence on the other is real dissimilarity.
    #     Without this, meta=1.0 (same lens) renormalizes the score back
    #     up purely on time.
    #   - both absent: NEUTRAL — drop the signal. Holds even when stale
    #     embeddings/species are still cached on the photo rows from a
    #     prior run. Reading them would re-activate similarity and
    #     contradict the detector's verdict.
    #   - any other case (absent vs unknown, present vs unknown, both
    #     unknown, both present): fall through to standard cached-feature
    #     similarity. Notably, "absent vs unknown" must NOT trigger the
    #     asymmetric penalty — we have no evidence those photos differ.
    absent_a = bool(photo_a.get("subject_absent"))
    absent_b = bool(photo_b.get("subject_absent"))
    present_a = bool(photo_a.get("subject_present"))
    present_b = bool(photo_b.get("subject_present"))
    uncertain_a = bool(photo_a.get("subject_uncertain"))
    uncertain_b = bool(photo_b.get("subject_uncertain"))
    asymmetric_subject = (absent_a and present_b) or (absent_b and present_a)
    both_absent = absent_a and absent_b

    st = sim_time(dt, tau=cfg["tau_enc"])
    if asymmetric_subject or both_absent:
        ss = 0.0
        sp = 0.0
    else:
        ss = sim_embedding(photo_a.get("dino_subject_embedding"), photo_b.get("dino_subject_embedding"))
        sp = sim_species(grouping_species_predictions(photo_a), grouping_species_predictions(photo_b))
    sg = sim_embedding(photo_a.get("dino_global_embedding"), photo_b.get("dino_global_embedding"))
    sm = sim_meta(photo_a, photo_b)

    missing, absent, used = _s_enc_signal_flags(
        photo_a, photo_b, ts_a, ts_b, dt, absent_a, absent_b, uncertain_a, uncertain_b,
        asymmetric_subject, both_absent,
    )
    weight_keys = {
        "time": "w_time",
        "subj": "w_subj",
        "global": "w_global",
        "species": "w_species",
        "meta": "w_meta",
    }
    values = {"time": st, "subj": ss, "global": sg, "species": sp, "meta": sm}

    total_weight = sum(cfg[weight_keys[k]] for k, u in used.items() if u)
    if total_weight == 0:
        s_enc = 0.0
    else:
        s_enc = sum(cfg[weight_keys[k]] * values[k] for k, u in used.items() if u) / total_weight

    if not return_components:
        return s_enc

    components = _s_enc_components(
        values, cfg, weight_keys, used, missing, absent, uncertain_a, uncertain_b
    )
    return s_enc, components


def _s_enc_signal_flags(
    photo_a, photo_b, ts_a, ts_b, dt, absent_a, absent_b, uncertain_a, uncertain_b,
    asymmetric_subject, both_absent,
):
    """Return the ``(missing, absent, used)`` per-signal flags for S_enc."""
    # Per-component missing flags: which photo (if any) lacks the signal.
    # Used by the trace UI to surface "compute embeddings on photo B" hints
    # without conflating a missing signal with an explicitly-zeroed weight.
    has_subj_a = photo_a.get("dino_subject_embedding") is not None
    has_subj_b = photo_b.get("dino_subject_embedding") is not None
    has_global_a = photo_a.get("dino_global_embedding") is not None
    has_global_b = photo_b.get("dino_global_embedding") is not None
    has_species_a = bool(grouping_species_predictions(photo_a))
    has_species_b = bool(grouping_species_predictions(photo_b))
    has_time_a = ts_a is not None
    has_time_b = ts_b is not None

    # `missing` = "we don't know yet"; `absent` = "we ran the detector and
    # there was no animal." Trace consumers render these differently:
    # missing prompts "embed this photo", absent is itself the reason
    # the encounter cut.
    missing = {
        "time": (not has_time_a, not has_time_b),
        "subj": (
            not has_subj_a and not absent_a and not uncertain_a,
            not has_subj_b and not absent_b and not uncertain_b,
        ),
        "global": (not has_global_a, not has_global_b),
        "species": (
            not has_species_a and not absent_a and not uncertain_a,
            not has_species_b and not absent_b and not uncertain_b,
        ),
        "meta": (False, False),
    }
    absent = {
        "time": (False, False),
        "subj": (absent_a, absent_b),
        "global": (False, False),
        "species": (absent_a, absent_b),
        "meta": (False, False),
    }

    used = {
        "time": dt != float("inf"),
        # Asymmetric subject_absent ⇒ subj/species are USED (active 0).
        # Both-sides absent drops the signal — two subjectless frames carry
        # no evidence either way (and this overrides any stale cached
        # embeddings/species; see the absent-handling block in compute_s_enc).
        "subj": asymmetric_subject or (
            has_subj_a and has_subj_b and not both_absent
        ),
        "global": has_global_a and has_global_b,
        "species": asymmetric_subject or (
            has_species_a and has_species_b and not both_absent
        ),
        # Meta always contributes (even if 0)
        "meta": True,
    }
    return missing, absent, used


def _s_enc_components(values, cfg, weight_keys, used, missing, absent, uncertain_a, uncertain_b):
    """Build the per-signal ``{value, weight, used, ...}`` breakdown of S_enc."""
    return {
        k: {
            "value": float(values[k]),
            "weight": float(cfg[weight_keys[k]]),
            "used": bool(used[k]),
            "missing_a": bool(missing[k][0]),
            "missing_b": bool(missing[k][1]),
            "absent_a": bool(absent[k][0]),
            "absent_b": bool(absent[k][1]),
            "uncertain_a": bool(uncertain_a) if k in ("subj", "species") else False,
            "uncertain_b": bool(uncertain_b) if k in ("subj", "species") else False,
        }
        for k in values
    }


# -- Pass 1: Cut timeline into microsegments (Section 2.2) --


def cut_microsegments(photos, config=None, emit_trace=False, *, visual_join_ids=None):
    """Sort photos by timestamp and cut into microsegments.

    Args:
        photos: list of photo dicts (see compute_s_enc for required keys)
        config: optional dict overriding DEFAULTS
        emit_trace: when True, return (segments, trace) where each trace
            entry is {pair_index, score, dt_seconds, decision, components,
            thresholds}. Decisions: kept, cut_time, cut_score, cut_soft,
            cut_species, burst_id_kept.

    Returns:
        list of lists (each inner list is a microsegment of photo dicts), or
        (segments, trace) when emit_trace is True.
    """
    cfg = {**DEFAULTS, **(config or {})}

    if len(photos) <= 1:
        if emit_trace:
            return ([photos] if photos else []), []
        return [photos] if photos else []

    sorted_photos = _sort_for_timeline(photos)

    cuts = set()
    recent_scores = []  # sliding window for soft cut detection
    trace = [] if emit_trace else None

    last_non_absent = None
    for i in range(len(sorted_photos) - 1):
        if emit_trace:
            score, components = compute_s_enc(
                sorted_photos[i], sorted_photos[i + 1], config=cfg, return_components=True
            )
        else:
            score = compute_s_enc(sorted_photos[i], sorted_photos[i + 1], config=cfg)
            components = None

        ts_a = _parse_timestamp(sorted_photos[i].get("timestamp"))
        ts_b = _parse_timestamp(sorted_photos[i + 1].get("timestamp"))
        dt = _time_delta_seconds(ts_a, ts_b)

        # Compare the frames bracketing a run of missed detections at its
        # trailing edge. A close visual match cannot override a species cut.
        if not sorted_photos[i].get("subject_absent"):
            last_non_absent = sorted_photos[i]
        species_conflict = species_flip = None
        if last_non_absent is not None and not sorted_photos[i + 1].get("subject_absent"):
            disagreement = _confident_species_disagreement(last_non_absent, sorted_photos[i + 1], config=cfg)
            if disagreement is not None:
                predictions, same_subject = disagreement
                species_flip, species_conflict = (predictions, None) if same_subject else (None, predictions)
        decision, cut, recent_scores = _classify_pair(
            sorted_photos[i], sorted_photos[i + 1], ts_a, ts_b, dt, score,
            species_conflict, recent_scores, cfg, species_flip=species_flip,
        )
        if decision == "kept_visual_neighbor" and visual_join_ids is not None:
            visual_join_ids.update(p["id"] for p in sorted_photos[i:i + 2] if p.get("subject_absent") and "id" in p)
        if cut:
            cuts.add(i)
            last_non_absent = None

        if emit_trace:
            trace.append(_cut_trace_entry(
                i, sorted_photos[i], sorted_photos[i + 1], score, dt, decision,
                species_conflict, components, cfg, species_flip=species_flip,
            ))

    segments = _segments_from_cuts(sorted_photos, cuts)

    if emit_trace:
        return segments, trace
    return segments


def _sort_for_timeline(photos):
    """Return ``photos`` in timeline order, null-timestamp photos last."""
    # Sort by timestamp. Null-timestamp photos (scan I/O errors, unreadable
    # files) sort AFTER all timestamped photos — never datetime.min, which
    # would pile them at the top of the review timeline and read as "the whole
    # pipeline failed to group." Within the null group, order by
    # (folder_id, filename) so consecutive frames from one shoot stay adjacent
    # even without EXIF, letting _classify_pair's both-null branch keep them
    # together.
    return sorted(
        photos,
        key=lambda p: (
            (0, _parse_timestamp(p.get("timestamp")), 0, "")
            if _parse_timestamp(p.get("timestamp")) is not None
            else (1, datetime.min, p.get("folder_id") or 0, p.get("filename") or "")
        ),
    )


def _null_timestamp_pair_facts(photo_a, photo_b, ts_a, ts_b):
    """Return ``(both_null, folder_changed, signal_less)`` for adjacent photos."""
    both_null = ts_a is None and ts_b is None
    folder_a = photo_a.get("folder_id")
    folder_b = photo_b.get("folder_id")
    # A folder change between two null-timestamp photos is a hard cut.
    # The null sort key (1, datetime.min, folder_id, filename) places the
    # last null of one folder adjacent to the first null of the next, and
    # folder_id is NOT part of compute_s_enc — so without an explicit
    # boundary cut, two undated photos from DIFFERENT shoots could merge
    # whether they're unreadable (score ~0, force-grouped by file order)
    # or signalful (visually similar embeddings/species sliding under the
    # score cut). Treat distinct or missing folder_id as a boundary; only
    # same, non-null folders are "unchanged". (Missing folder_id shouldn't
    # happen in production scans — cutting there stays on the safe side.)
    folder_changed = folder_a is None or folder_a != folder_b
    # "Signal-less" = no timestamp AND no usable similarity signal on
    # either side (no embeddings, no species). Unreadable files are
    # signal-less; undated-but-readable photos (e.g. screenshots, which
    # still get embeddings) are NOT — they must be judged on the score
    # cut, not force-grouped by file order. Requires the same folder so
    # contiguous nulls only group within a single shoot.
    signal_less = (
        both_null
        and not folder_changed
        and not (
            _has_similarity_signal(photo_a)
            or _has_similarity_signal(photo_b)
        )
    )
    return both_null, folder_changed, signal_less


def _undetected_visual_neighbor(a, b, dt, cfg):
    return bool(a.get("subject_absent") or b.get("subject_absent")) and _visual_neighbor(a, b, dt, cfg)


def _visual_neighbor(a, b, dt, cfg):
    if dt > cfg["undetected_max_gap"] or _different_confirmations(a, b):
        return False
    ga, gb = a.get("dino_global_embedding"), b.get("dino_global_embedding")
    if ga is not None and gb is not None and ga.shape == gb.shape:
        return sim_embedding(ga, gb) >= cfg["undetected_global_similarity"]
    for key in ("phash", "phash_crop"):
        distance = _hash_distance(a, b, key)
        if distance is not None:
            return distance <= cfg["undetected_hash_distance"]
    return False


def _classify_pair(photo_a, photo_b, ts_a, ts_b, dt, score, species_conflict, recent_scores, cfg, species_flip=None):
    """Decide whether the timeline cuts between two adjacent photos.

    ``species_flip`` is a disagreement already attributed to one subject. It
    keeps the pair regardless of score, because the species signal in
    ``score`` still counts the flip as a mismatch.

    Returns ``(decision, cut, recent_scores)``; ``recent_scores`` is the
    soft-cut sliding window to carry into the next pair.
    """
    bid_a = photo_a.get("burst_id")
    bid_b = photo_b.get("burst_id")
    decision = None
    cut = False
    both_null, folder_changed, signal_less = _null_timestamp_pair_facts(photo_a, photo_b, ts_a, ts_b)

    if species_conflict is not None:
        # A camera burst id is not allowed to conceal a confidently
        # identified species change. Burst mode can span a subject switch,
        # and the classifier evidence is the more relevant encounter
        # boundary signal in that case.
        cut = True
        recent_scores = []
        decision = "cut_species"
    elif bid_a is not None and bid_b is not None and bid_a == bid_b:
        decision = "burst_id_kept"
        recent_scores.append(score)
        if len(recent_scores) > 3:
            recent_scores.pop(0)
    elif signal_less:
        # No time signal and no embeddings/species — every similarity
        # score is ~0, so the score cut would split the whole null run
        # into singletons. With no reliable basis to separate them, keep
        # contiguous nulls together by file order.
        decision = "kept_no_timestamp"
        recent_scores = []
    elif both_null and folder_changed:
        # Both null but across a folder boundary — hard cut, regardless of
        # similarity signal. dt is inf for both-null pairs, so the time cut
        # below never fires for them; folder_id isn't in compute_s_enc
        # either, so a signalful pair would otherwise slide under the score
        # cut and merge two separate shoots. Cut here to keep them apart.
        cut = True
        recent_scores = []
        decision = "cut_folder"
    elif not both_null and dt > cfg["hard_cut_time"]:
        # Time cut only applies when at least one side has a timestamp.
        # Asymmetric pairs (one null, one real) give dt=inf and cut here,
        # so the null cluster never absorbs a real photo. Both-null pairs
        # in the SAME folder that reached this point DO have a similarity
        # signal and fall through to the score cut below.
        cut = True
        recent_scores = []
        decision = "cut_time"
    elif _undetected_visual_neighbor(photo_a, photo_b, dt, cfg):
        decision = "kept_visual_neighbor"
        recent_scores = []
    elif species_flip is not None:
        decision = "kept_species_flip"
        recent_scores = []
    elif score < cfg["hard_cut_score"]:
        cut = True
        recent_scores = []
        decision = "cut_score"
    else:
        recent_scores.append(score)
        if len(recent_scores) > 3:
            recent_scores.pop(0)
        if len(recent_scores) >= 3:
            below = sum(1 for s in recent_scores if s < cfg["soft_cut_score"])
            if below >= 2:
                cut = True
                recent_scores = []
                decision = "cut_soft"
        if decision is None:
            if (
                photo_a.get("isolated_species_context")
                or photo_b.get("isolated_species_context")
            ):
                decision = "kept_species_continuity"
            elif (
                photo_a.get("subject_uncertain")
                or photo_b.get("subject_uncertain")
            ):
                decision = "kept_weak_detection"
            else:
                decision = "kept"
    return decision, cut, recent_scores


def _species_pair_trace(predictions):
    """Trace fields for two disagreeing confident predictions, or ``None``."""
    if predictions is None:
        return None
    # The species evidence can span missed frames within the scored timeline.
    a, b = predictions
    return {
        "photo_a_id": a["photo_id"],
        "photo_b_id": b["photo_id"],
        "photo_a_species": a["species"],
        "photo_a_confidence": a["confidence"],
        "photo_a_margin": a["margin"],
        "photo_b_species": b["species"],
        "photo_b_confidence": b["confidence"],
        "photo_b_margin": b["margin"],
    }


def _cut_trace_entry(i, photo_a, photo_b, score, dt, decision, species_conflict, components, cfg, *,
                     species_flip=None):
    """Build the trace entry describing the cut decision for pair ``i``.

    ``species_flip`` names a confident species disagreement that did not cut
    because both frames show one subject (``_same_subject_flip``).
    """
    return {
        "pair_index": i,
        "photo_a_id": photo_a.get("id"),
        "photo_b_id": photo_b.get("id"),
        "photo_a_filename": photo_a.get("filename"),
        "photo_b_filename": photo_b.get("filename"),
        "score": float(score),
        "dt_seconds": float(dt) if dt != float("inf") else None,
        "decision": decision,
        "species_conflict": _species_pair_trace(species_conflict),
        "species_flip": _species_pair_trace(species_flip),
        "components": components,
        "thresholds": {
            "hard_cut_time": cfg["hard_cut_time"],
            "hard_cut_score": cfg["hard_cut_score"],
            "soft_cut_score": cfg["soft_cut_score"],
            "species_hard_cut_confidence": cfg["species_hard_cut_confidence"],
            "species_hard_cut_margin": cfg["species_hard_cut_margin"],
            "flip_continuity_max_gap": cfg["flip_continuity_max_gap"],
            "confirmed_flip_max_gap": cfg["confirmed_flip_max_gap"],
            "confirmed_flip_hash_distance": cfg["confirmed_flip_hash_distance"],
            "weak_detection_confidence": cfg["weak_detection_confidence"],
        },
    }


def _segments_from_cuts(sorted_photos, cuts):
    """Split ``sorted_photos`` after each index in ``cuts``, dropping empties."""
    # Build segments from cut points
    segments = []
    start = 0
    for i in sorted(cuts):
        segments.append(sorted_photos[start: i + 1])
        start = i + 1
    segments.append(sorted_photos[start:])
    return [seg for seg in segments if seg]


# -- Pass 2: Merge neighboring microsegments (Section 2.3) --


def _segment_mean_embedding(segment, key):
    """Compute mean embedding for a segment.

    When a segment straddles a DINOv2 variant switch (stale rows left behind
    at a different dim), np.mean over a ragged list raises. Take the mean
    over the majority shape only — matches the dominant variant in the
    segment and ignores the minority outliers for merge scoring.
    """
    embeddings = [p[key] for p in segment if p.get(key) is not None]
    if not embeddings:
        return None
    shape_counts = defaultdict(int)
    for e in embeddings:
        shape_counts[e.shape] += 1
    majority_shape = max(shape_counts, key=shape_counts.get)
    matching = [e for e in embeddings if e.shape == majority_shape]
    return np.mean(matching, axis=0)


def _segment_mean_species(segment):
    """Aggregate species predictions across a segment.

    Returns list of (species, mean_confidence) sorted by confidence desc.
    """
    species_scores = defaultdict(list)
    for p in segment:
        for entry in (grouping_species_predictions(p) or []):
            species_scores[species_entry_key(entry)].append(entry[1])
    if not species_scores:
        return []
    return sorted(
        [(name, sum(confs) / len(confs)) for name, confs in species_scores.items()],
        key=lambda x: x[1],
        reverse=True,
    )


def _segment_timestamp(segment, which="last"):
    """Get the first or last timestamp from a segment."""
    for p in (segment if which == "first" else reversed(segment)):
        ts = _parse_timestamp(p.get("timestamp"))
        if ts is not None:
            return ts
    return None


def compute_s_seg(seg_a, seg_b, config=None):
    """Compute segment-level merge similarity S_seg(A, B).

    Args:
        seg_a, seg_b: lists of photo dicts (microsegments)
        config: optional dict overriding DEFAULTS

    Returns:
        float — segment merge score
    """
    cfg = {**DEFAULTS, **(config or {})}

    # 1. Mean of top-3 pairwise S_enc between tail(A) and head(B)
    tail_a = seg_a[-min(3, len(seg_a)):]
    head_b = seg_b[: min(3, len(seg_b))]
    pairwise_scores = []
    for pa in tail_a:
        for pb in head_b:
            pairwise_scores.append(compute_s_enc(pa, pb, config=cfg))
    pairwise_scores.sort(reverse=True)
    top3_mean = np.mean(pairwise_scores[: min(3, len(pairwise_scores))])

    # 2. Cosine of mean subject embeddings
    mean_emb_a = _segment_mean_embedding(seg_a, "dino_subject_embedding")
    mean_emb_b = _segment_mean_embedding(seg_b, "dino_subject_embedding")
    emb_sim = _cosine_sim(mean_emb_a, mean_emb_b)

    # 3. Species similarity of segment-level species
    species_a = _segment_mean_species(seg_a)
    species_b = _segment_mean_species(seg_b)
    sp_sim = sim_species(species_a, species_b)

    # 4. Time gap decay
    last_a = _segment_timestamp(seg_a, "last")
    first_b = _segment_timestamp(seg_b, "first")
    gap = _time_delta_seconds(last_a, first_b)
    gap_sim = math.exp(-gap / cfg["merge_tau"]) if gap != float("inf") else 0.0

    return 0.5 * top3_mean + 0.2 * emb_sim + 0.2 * sp_sim + 0.1 * gap_sim


def merge_microsegments(segments, config=None):
    """Merge neighboring microsegments that likely belong to the same encounter.

    Args:
        segments: list of microsegments (each a list of photo dicts)
        config: optional dict overriding DEFAULTS

    Returns:
        list of merged segments
    """
    merged, _ = _merge_microsegments_with_map(segments, config=config)
    return merged


def _matching_support_pairs(tail, head, cfg):
    if len(tail) != 2 or len(head) != 2:
        return False
    for a, b in zip(tail, head, strict=True):
        dt = _time_delta_seconds(_parse_timestamp(a.get("timestamp")), _parse_timestamp(b.get("timestamp")))
        if not _visual_neighbor(a, b, dt, cfg) or _confident_species_conflict(a, b, config=cfg) is not None:
            return False
    return True


def _supports_singleton_bridge(left, middle, right, cfg):
    if len(middle) != 1 or not middle[0].get("subject_absent"):
        return False
    tail, head = left[-2:], right[:2]
    if not all(p.get("subject_present") for p in (*tail, *head)):
        return False
    gap_limit = min(cfg["hard_cut_time"], cfg["merge_max_gap"], cfg["undetected_max_gap"])
    for a, b in ((tail[-1], middle[0]), (middle[0], head[0]), (tail[-1], head[0])):
        if _confident_species_conflict(a, b, config=cfg) is not None:
            return False
        gap = _time_delta_seconds(_parse_timestamp(a.get("timestamp")), _parse_timestamp(b.get("timestamp")))
        if gap > gap_limit:
            return False
    return _matching_support_pairs(tail, head, cfg)


def _visual_boundary_support(left, right, cfg):
    """Corroborate a missing-region boundary across one visually atypical frame.

    Require two distinct close matches in capture order. Compare the nearest
    two frames on each side, allowing one boundary frame to be skipped.
    """
    if not (left[-1].get("subject_absent") or right[0].get("subject_absent")):
        return []
    candidates = [(left[-2:], right[:2])]
    if left[-1].get("subject_absent"):
        candidates.append((left[-3:-1], right[:2]))
    if right[0].get("subject_absent"):
        candidates.append((left[-2:], right[1:3]))
    for tail, head in candidates:
        if _matching_support_pairs(tail, head, cfg):
            return [p for p in (*tail, *head, left[-1], right[0]) if p.get("subject_absent")]
    return []


def _merge_microsegments_with_map(segments, config=None, *, visual_join_ids=None):
    """Like merge_microsegments but also returns a per-merged-segment count
    of how many original microsegments were fused into it.

    Returns:
        (merged_segments, counts) where counts[i] is the number of original
        microsegments that ended up inside merged_segments[i].
    """
    cfg = {**DEFAULTS, **(config or {})}

    if len(segments) <= 1:
        return list(segments), [1] * len(segments)

    merged = [segments[0]]
    counts = [1]
    for seg in segments[1:]:
        # Pass 1 can cut on both sides of one missed detection. Only join
        # those three segments together when both flanks corroborate it.
        if len(merged) >= 2 and _supports_singleton_bridge(merged[-2], merged[-1], seg, cfg):
            singleton = merged.pop()
            if visual_join_ids is not None and "id" in singleton[0]:
                visual_join_ids.add(singleton[0]["id"])
            merged[-1] = merged[-1] + singleton + seg
            bridged_count = counts.pop() + 1
            counts[-1] += bridged_count
            continue
        last_a = _segment_timestamp(merged[-1], "last")
        first_b = _segment_timestamp(seg, "first")
        gap = _time_delta_seconds(last_a, first_b)

        did_merge = False
        # Never stitch back across the same trustworthy classifier conflict
        # that forced a pass-1 boundary. Without this guard, identical scene
        # embeddings and a short time gap can immediately undo cut_species.
        species_conflict = None
        first_non_absent = next((p for p in seg if not p.get("subject_absent")), None)
        if first_non_absent is not None:
            last_non_absent = next((p for p in reversed(merged[-1]) if not p.get("subject_absent")), None)
            if last_non_absent is not None:
                species_conflict = _confident_species_conflict(last_non_absent, first_non_absent, config=cfg)
        if species_conflict is None and gap <= cfg["merge_max_gap"]:
            s_seg = compute_s_seg(merged[-1], seg, config=cfg)
            visual_support = []
            if s_seg <= cfg["merge_score"] and gap <= min(cfg["hard_cut_time"], cfg["undetected_max_gap"]):
                visual_support = _visual_boundary_support(merged[-1], seg, cfg)
            if s_seg > cfg["merge_score"] or visual_support:
                if visual_join_ids is not None:
                    visual_join_ids.update(p["id"] for p in visual_support if "id" in p)
                # Merge: extend the last segment
                merged[-1] = merged[-1] + seg
                counts[-1] += 1
                did_merge = True

        if not did_merge:
            merged.append(seg)
            counts.append(1)

    return merged, counts


# -- Encounter-level species label (Section 2.4) --


def encounter_species_label(photos):
    """Aggregate per-photo species into an encounter-level label.

    Uses confidence-weighted majority vote across all photos' top-5 predictions.

    Args:
        photos: list of photo dicts with 'species_top5' key

    Returns:
        (species_name, confidence) or (None, 0.0) if no predictions
    """
    species_weights = defaultdict(float)
    display_names = {}
    for p in photos:
        for entry in (grouping_species_predictions(p) or []):
            key = species_entry_key(entry)
            species_weights[key] += entry[1]
            display_names[key] = entry[0]

    if not species_weights:
        return (None, 0.0)

    winner = max(species_weights, key=species_weights.get)
    # Normalize confidence: total weight / (number of photos * max possible per photo)
    n_photos = len([p for p in photos if grouping_species_predictions(p)])
    if n_photos == 0:
        return (display_names[winner], 0.0)
    avg_conf = species_weights[winner] / n_photos
    return (display_names[winner], round(avg_conf, 4))


# -- Full encounter segmentation pipeline --


def segment_encounters(photos, config=None, emit_trace=False):
    """Run the full two-pass encounter segmentation pipeline.

    Args:
        photos: list of photo dicts with all required features
        config: optional dict overriding DEFAULTS
        emit_trace: when True, attach a per-encounter `trace` field — a list
            of cut-point trace entries that fall inside that encounter (after
            potential microsegment fusion). Boundary entries between two
            microsegments that ended up in the same merged encounter are
            re-tagged with decision="merged_back".

    Returns:
        list of encounter dicts, each with:
            - photos: list of photo dicts in this encounter
            - species: (name, confidence) tuple
            - photo_count: int
            - time_range: (first_timestamp, last_timestamp) or (None, None)
            - trace: (only when emit_trace) list of trace dicts for the
              internal adjacent pairs of this encounter
    """
    visual_join_ids = set()
    # Pass 1: Cut into microsegments
    if emit_trace:
        microsegments, full_trace = cut_microsegments(
            photos, config=config, emit_trace=True, visual_join_ids=visual_join_ids
        )
    else:
        microsegments = cut_microsegments(photos, config=config, visual_join_ids=visual_join_ids)
        full_trace = None
    log.info("Pass 1: %d microsegments from %d photos", len(microsegments), len(photos))

    # Pass 2: Merge neighbors
    merged, merge_counts = _merge_microsegments_with_map(
        microsegments, config=config, visual_join_ids=visual_join_ids
    )
    log.info("Pass 2: %d encounters after merging", len(merged))

    # Build encounter objects
    encounters = []
    pair_cursor = 0  # index into full_trace
    micro_cursor = 0  # index into microsegments

    for enc_idx, seg in enumerate(merged):
        species = encounter_species_label(seg)
        first_ts = _segment_timestamp(seg, "first")
        last_ts = _segment_timestamp(seg, "last")
        enc = {
            "photos": seg,
            "species": species,
            "photo_count": len(seg),
            "time_range": (
                first_ts.isoformat() if first_ts else None,
                last_ts.isoformat() if last_ts else None,
            ),
        }
        enc["visual_neighbor_photo_ids"] = [p["id"] for p in seg if p.get("id") in visual_join_ids]
        if emit_trace:
            n_micros = merge_counts[enc_idx]
            enc_trace = []
            for k in range(n_micros):
                m = microsegments[micro_cursor]
                # Internal pairs of this microsegment (one fewer than its photo count)
                for _ in range(len(m) - 1):
                    enc_trace.append(full_trace[pair_cursor])
                    pair_cursor += 1
                micro_cursor += 1
                # Boundary pair after this microsegment
                if pair_cursor < len(full_trace):
                    if k < n_micros - 1:
                        # This boundary lives inside the same merged encounter:
                        # re-tag as merged_back (post-merge truth).
                        boundary = dict(full_trace[pair_cursor])
                        boundary["decision"] = "merged_back"
                        enc_trace.append(boundary)
                        pair_cursor += 1
                    else:
                        # Boundary belongs to the gap between encounters; skip.
                        pair_cursor += 1
            enc["trace"] = enc_trace
        encounters.append(enc)

    return encounters
