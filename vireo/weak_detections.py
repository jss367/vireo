"""Context-aware rescue for low-confidence animal detections.

MegaDetector confidence is intentionally conservative, but treating a box at
0.199 as definitive evidence that no subject exists creates a sharp grouping
cliff.  This module identifies only the safer case: a contiguous run of weak
animal detections, in one folder, bracketed by normal-confidence detections in
the same short camera sequence.

The classifier may evaluate every candidate run.  Encounter grouping applies
the stronger ``matching_anchor_species`` gate before treating the middle
frames as uncertain rather than absent.
"""

from __future__ import annotations

from datetime import datetime

from config import DEFAULTS
from retained_regions import clears_floor

# The settings' own defaults, for callers that do not pass the workspace's.
_DETECTOR_CONFIDENCE = DEFAULTS["detector_confidence"]
_WEAK_CONFIDENCE = DEFAULTS["pipeline"]["weak_detection_confidence"]
_BURST_TIME_GAP = DEFAULTS["pipeline"]["burst_time_gap"]

# Full-image dropout rescue (``matching_full_image_runs``) brackets frames whose
# best animal box is merely positive, within a short span. A tiny positive floor
# excludes zero-box detector runs; it is NOT a general detection threshold.
FULL_IMAGE_RESCUE_WEAK_FLOOR = 1e-6
FULL_IMAGE_RESCUE_MAX_GAP = 3.0


def _get(row, key, default=None):
    """Read from plain dicts and sqlite3.Row values."""
    if hasattr(row, "get"):
        return row.get(key, default)
    try:
        value = row[key]
    except (KeyError, IndexError, TypeError):
        return default
    return value


def _parse_timestamp(value):
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def _confidence(detection):
    value = _get(detection, "confidence")
    if value is None:
        value = _get(detection, "detector_confidence")
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _animal_boxes(detections):
    return [
        det for det in (detections or [])
        if _get(det, "category", "animal") == "animal"
        and _get(det, "detector_model") != "full-image"
    ]


def _max_animal_confidence(detections):
    return max((_confidence(det) for det in _animal_boxes(detections)), default=0.0)


def _has_retained_animal(detections, floor):
    """Whether a photo has an animal box retained at ``floor``.

    A kept box (``retained_regions``) counts whatever the detector scored
    it, so its photo is an anchor and never a weak frame to bridge.
    """
    return any(clears_floor(det, floor) for det in _animal_boxes(detections))


def contextual_weak_runs(
    photos,
    detections_by_photo,
    *,
    detector_confidence=_DETECTOR_CONFIDENCE,
    weak_confidence=_WEAK_CONFIDENCE,
    max_gap=_BURST_TIME_GAP,
):
    """Return weak runs bracketed by strong detections.

    Each result is a dict containing ``photo_ids``, ``left_photo_id``, and
    ``right_photo_id``.  A weak run is eligible only when every adjacent pair
    is within ``max_gap`` seconds and every photo is in the same folder.  A
    truly empty frame, a box below ``weak_confidence``, a folder boundary, or
    a long pause breaks the bridge.
    """
    if weak_confidence >= detector_confidence:
        return []

    photos_by_folder = {}
    for photo in photos or []:
        timestamp = _parse_timestamp(_get(photo, "timestamp"))
        folder_id = _get(photo, "folder_id")
        if timestamp is None or folder_id is None:
            continue
        photo_id = _get(photo, "id")
        detections = detections_by_photo.get(photo_id, [])
        confidence = _max_animal_confidence(detections)
        if _has_retained_animal(detections, detector_confidence):
            state = "strong"
        elif confidence >= weak_confidence:
            state = "weak"
        else:
            state = "none"
        photos_by_folder.setdefault(folder_id, []).append({
            "id": photo_id,
            "folder_id": folder_id,
            "timestamp": timestamp,
            "confidence": confidence,
            "state": state,
        })

    runs = []
    for ordered in photos_by_folder.values():
        # Analyze each folder independently. Different imports can contain
        # overlapping capture times; an unrelated photo from another folder
        # must not interrupt an otherwise valid camera sequence.
        ordered.sort(key=lambda item: (item["timestamp"], item["id"] or 0))
        index = 0
        while index < len(ordered):
            if ordered[index]["state"] != "weak":
                index += 1
                continue
            start = index
            while (
                index + 1 < len(ordered)
                and ordered[index + 1]["state"] == "weak"
            ):
                index += 1
            end = index
            left = ordered[start - 1] if start > 0 else None
            right = ordered[end + 1] if end + 1 < len(ordered) else None
            weak_items = ordered[start:end + 1]

            if (
                left is not None
                and right is not None
                and left["state"] == "strong"
                and right["state"] == "strong"
            ):
                sequence = [left, *weak_items, right]
                gaps_are_short = all(
                    0.0
                    <= (b["timestamp"] - a["timestamp"]).total_seconds()
                    <= max_gap
                    for a, b in zip(sequence, sequence[1:], strict=False)
                )
                if gaps_are_short:
                    runs.append({
                        "photo_ids": [item["id"] for item in weak_items],
                        "left_photo_id": left["id"],
                        "right_photo_id": right["id"],
                        "left_confidence": left["confidence"],
                        "right_confidence": right["confidence"],
                    })
            index += 1
    return runs


def contextual_weak_photo_ids(
    photos,
    detections_by_photo,
    *,
    detector_confidence=_DETECTOR_CONFIDENCE,
    weak_confidence=_WEAK_CONFIDENCE,
    max_gap=_BURST_TIME_GAP,
):
    """Return photo IDs selected for contextual weak-box classification."""
    return {
        photo_id
        for run in contextual_weak_runs(
            photos,
            detections_by_photo,
            detector_confidence=detector_confidence,
            weak_confidence=weak_confidence,
            max_gap=max_gap,
        )
        for photo_id in run["photo_ids"]
    }


def _normalized_species(name):
    return " ".join(str(name or "").strip().casefold().split())


def _anchor_species(photo_id, species_by_photo, confirmed_by_photo, min_confidence):
    confirmed = (confirmed_by_photo or {}).get(photo_id)
    if confirmed:
        return _normalized_species(confirmed), str(confirmed), 1.0

    best = None
    for entry in (species_by_photo or {}).get(photo_id, []):
        if not entry or len(entry) < 2:
            continue
        try:
            confidence = float(entry[1])
        except (TypeError, ValueError):
            continue
        if confidence < min_confidence:
            continue
        name = str(entry[0] or "").strip()
        key = _normalized_species(name)
        if key and (best is None or confidence > best[2]):
            best = (key, name, confidence)
    return best


def matching_anchor_species(
    run,
    species_by_photo,
    *,
    confirmed_by_photo=None,
    min_confidence=0.40,
):
    """Return shared anchor species metadata, or ``None`` when unsafe.

    Both strong anchor photos must independently identify the same species.
    A user-confirmed keyword is accepted as confidence 1.0; otherwise the
    best classifier result must meet ``min_confidence``.
    """
    left = _anchor_species(
        run["left_photo_id"], species_by_photo, confirmed_by_photo,
        min_confidence,
    )
    right = _anchor_species(
        run["right_photo_id"], species_by_photo, confirmed_by_photo,
        min_confidence,
    )
    if left is None or right is None or left[0] != right[0]:
        return None
    return {
        "species": left[1],
        "left_confidence": left[2],
        "right_confidence": right[2],
        "left_photo_id": run["left_photo_id"],
        "right_photo_id": run["right_photo_id"],
    }


def full_image_rescue_candidate_runs(
    photos, detections_by_photo, *,
    detector_confidence=_DETECTOR_CONFIDENCE, max_gap=_BURST_TIME_GAP,
):
    """The bracketed runs full-image rescue may consider, before its gates.

    Readers that need every photo a rescue decision depends on (the feature
    loader's selection context) use this same selector, so an anchor is never
    loaded for the pipeline but left out of a smaller readiness request.
    """
    return contextual_weak_runs(
        photos, detections_by_photo,
        detector_confidence=detector_confidence,
        weak_confidence=FULL_IMAGE_RESCUE_WEAK_FLOOR,
        max_gap=min(max_gap, FULL_IMAGE_RESCUE_MAX_GAP),
    )


def rescue_candidate_runs(
    photos, detections_by_photo, *,
    detector_confidence=_DETECTOR_CONFIDENCE, weak_confidence=_WEAK_CONFIDENCE,
    max_gap=_BURST_TIME_GAP,
):
    """Every bracketed run either contextual rescue may consider.

    Ordinary weak-box runs at ``weak_confidence`` plus the full-image dropout
    candidates, each run once (the near-zero candidate floor also finds the
    ordinary runs). ``detections_by_photo`` must be loaded at or below
    ``FULL_IMAGE_RESCUE_WEAK_FLOOR`` so the second kind can see its boxes.
    """
    runs = []
    seen = set()
    for run in (
        *contextual_weak_runs(
            photos, detections_by_photo, detector_confidence=detector_confidence,
            weak_confidence=weak_confidence, max_gap=max_gap,
        ),
        *full_image_rescue_candidate_runs(
            photos, detections_by_photo, detector_confidence=detector_confidence,
            max_gap=max_gap,
        ),
    ):
        key = (run["left_photo_id"], tuple(run["photo_ids"]), run["right_photo_id"])
        if key not in seen:
            seen.add(key)
            runs.append(run)
    return runs


def partly_scoped_sequences(photos, scope_ids, *, max_gap=_BURST_TIME_GAP):
    """The photos of every camera sequence ``scope_ids`` covers only in part.

    A sequence is one folder's photos in capture order with no pause longer
    than ``max_gap``; a rescue run and both of its anchors always lie inside
    one. A scope that holds whole sequences reads the same rescue decisions as
    the folder does, so only the sequences it cuts through are returned (in
    capture order within each folder), and photos without a timestamp, which
    no run can include, are left out.
    """
    return RescueSequences(photos, max_gap=max_gap).partial(scope_ids)


class RescueSequences:
    """Index visible camera sequences once when ranking many bursts from the same folder."""

    def __init__(self, photos, *, max_gap):
        self.sequences = list(_camera_sequences(photos, max_gap))
        self.by_photo = {
            photo["id"]: index
            for index, sequence in enumerate(self.sequences)
            for photo in sequence
        }

    def partial(self, scope_ids):
        scope = set(scope_ids)
        touched = {self.by_photo[pid] for pid in scope if pid in self.by_photo}
        return [
            photo
            for index in sorted(touched)
            if any(p["id"] not in scope for p in self.sequences[index])
            for photo in self.sequences[index]
        ]


def _camera_sequences(photos, max_gap):
    by_folder = {}
    for photo in photos or []:
        timestamp = _parse_timestamp(_get(photo, "timestamp"))
        folder_id = _get(photo, "folder_id")
        if timestamp is None or folder_id is None:
            continue
        by_folder.setdefault(folder_id, []).append((timestamp, _get(photo, "id") or 0, photo))

    for ordered in by_folder.values():
        ordered.sort(key=lambda item: item[:2])
        sequence = []
        for index, item in enumerate(ordered):
            sequence.append(item)
            following = ordered[index + 1] if index + 1 < len(ordered) else None
            if following is not None and (following[0] - item[0]).total_seconds() <= max_gap:
                continue
            if len(sequence) > 1:
                yield [photo for _, _, photo in sequence]
            sequence = []


def rescue_scope_photo_ids(runs):
    """Every photo a rescue decision over ``runs`` reads: middles and anchors."""
    return {
        photo_id
        for run in runs
        for photo_id in (run["left_photo_id"], *run["photo_ids"], run["right_photo_id"])
    }


def rescue_floor(feature, weak_confidence=_WEAK_CONFIDENCE):
    """The MegaDetector floor a rescued feature's subject box clears.

    Ordinary weak rescue keeps the workspace's weak floor. A full-image
    dropout rescue bracketed a merely positive box, so its subject lookups
    and mask activation use ``FULL_IMAGE_RESCUE_WEAK_FLOOR``; at the weak
    floor that box is invisible and the frame can never be segmented.
    """
    context = feature.get("weak_detection_context") or {}
    if context.get("evidence") == "full_image_sequence":
        return FULL_IMAGE_RESCUE_WEAK_FLOOR
    return weak_confidence


def matching_full_image_runs(
    photos, detections_by_photo, species_by_photo, fallback_by_photo, *,
    detector_confidence=_DETECTOR_CONFIDENCE, max_gap=FULL_IMAGE_RESCUE_MAX_GAP, config=None,
):
    """Bridge short detector dropouts corroborated by full-image classifiers.

    Unlike ordinary weak-box rescue, every middle frame must independently
    identify the anchors' species with the confident-species gate. Require a
    real positive-confidence animal box overlapping both anchor boxes, at most
    three middle frames, and at most three seconds from anchor to anchor. Each
    middle frame's boxes are listed subject first (the catalog's primary
    order); that first box is the one checked against the anchors. A
    full-image prediction alone cannot turn an empty scene into an encounter.
    Species keys (including source identities), not display names, must agree.
    No confirmed photo tags are used as evidence here.
    """
    from encounters import _confident_species_prediction

    def animal_boxes(pid):
        return [d for d in detections_by_photo.get(pid, [])
                if _get(d, "category", "animal") == "animal"
                and _get(d, "detector_model") != "full-image"]

    def anchor_box(pid):
        # The box that makes the frame an anchor. A kept box is retained
        # below a stronger box the floor drops, so the strongest box of the
        # frame is not always the retained one.
        return max((d for d in animal_boxes(pid) if clears_floor(d, detector_confidence)),
                   key=_confidence, default=None)

    def subject_box(pid):
        # The first listed box that clears the candidate floor is the one the
        # rescue hands on as the frame's subject, so it is the one that has to
        # continue the anchors' animal.
        return next((d for d in animal_boxes(pid)
                     if _confidence(d) >= FULL_IMAGE_RESCUE_WEAK_FLOOR), None)

    def overlap(a, b):
        if a is None or b is None:
            return 0.0
        try:
            ax, ay, aw, ah = (float(_get(a, k)) for k in ("x", "y", "w", "h"))
            bx, by, bw, bh = (float(_get(b, k)) for k in ("x", "y", "w", "h"))
        except (TypeError, ValueError):
            return 0.0
        intersection = max(0, min(ax+aw, bx+bw)-max(ax, bx)) * max(0, min(ay+ah, by+bh)-max(ay, by))
        union = aw*ah + bw*bh - intersection
        return intersection / union if union > 0 else 0.0

    by_id = {_get(p, 'id'): p for p in photos}
    matched = []
    # The candidate floor is not a detection threshold: the independent
    # classifier, geometry, short-span, and two-sided identity gates below
    # must all pass.
    for run in full_image_rescue_candidate_runs(photos, detections_by_photo,
                                                detector_confidence=detector_confidence,
                                                max_gap=max_gap):
        ids = run['photo_ids']
        if len(ids) > 3 or any(pid not in fallback_by_photo for pid in ids):
            continue
        left, right = run['left_photo_id'], run['right_photo_id']
        duration = (_parse_timestamp(_get(by_id[right], 'timestamp')) -
                    _parse_timestamp(_get(by_id[left], 'timestamp'))).total_seconds()
        if duration > min(max_gap, FULL_IMAGE_RESCUE_MAX_GAP):
            continue
        winners = [_confident_species_prediction({'species_top5': entries}, config=config)
                   for entries in [species_by_photo.get(left), species_by_photo.get(right),
                                   *(fallback_by_photo[pid] for pid in ids)]]
        if any(winner is None for winner in winners) or len({winner['key'] for winner in winners}) != 1:
            continue
        # Multiple qualifying subjects on an anchor make a whole-image label
        # insufficient to identify which subject continued through the gap.
        if any(sum(clears_floor(d, detector_confidence) and _get(d, 'category', 'animal') == 'animal'
                   for d in detections_by_photo.get(pid, [])) != 1 for pid in (left, right)):
            continue
        if any(overlap(subject_box(pid), anchor_box(anchor)) < 0.10 for pid in ids for anchor in (left, right)):
            continue
        matched.append({**run, 'species': winners[0]['species'], 'species_key': winners[0]['key'],
                        'evidence': 'full_image_sequence',
                        'left_confidence': winners[0]['confidence'], 'right_confidence': winners[1]['confidence']})
    return matched
