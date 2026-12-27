"""Find complementary views within a sighting. Suggestions never modify the catalog."""
from __future__ import annotations

import math
from typing import TYPE_CHECKING

import numpy as np
from config import config_value
from keyword_normalization import keyword_match_key
from services.detection_store import get_detections_for_photos

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict


def _features(frame: JsonDict) -> bool:
    blob = frame.pop("dino_subject_embedding")
    if not blob or len(blob) % 4 or not frame["phash_crop"]:
        return False
    vector = np.frombuffer(blob, dtype=np.float32)
    norm = np.linalg.norm(vector)
    if not np.isfinite(norm) or not norm:
        return False
    try:
        frame["hash"] = int(frame["phash_crop"], 16)
    except (TypeError, ValueError):
        return False
    frame["vector"] = vector / norm
    return True


def _similarity(a: JsonDict, b: JsonDict) -> float:
    if (a["dino_embedding_variant"] != b["dino_embedding_variant"]
            or a["vector"].shape != b["vector"].shape):
        return 0.
    return min(1., float(np.dot(a["vector"], b["vector"])))


def _plausible(lead: JsonDict, other: JsonDict, grouped: bool) -> bool:
    if lead["species"] and other["species"] and not lead["species"] & other["species"]:
        return False
    if lead["file_hash"] and lead["file_hash"] == other["file_hash"]:
        return False
    for key in ("latitude", "longitude"):
        if (lead[key] is not None and other[key] is not None and abs(lead[key] - other[key]) > .001):
            return False
    if not grouped and (abs(other["seconds"]) > 4 or lead["burst_id"] != other["burst_id"]):
        return False
    distance = math.dist(lead["center"], other["center"])
    if not grouped and distance > .26:
        return False
    # A turn can move the subject embedding considerably. Allow that when two
    # confirmed labels agree and the animal stayed in the same part of the frame.
    same_label = lead["confirmed"] and other["confirmed"] and distance < .12
    return _similarity(lead, other) >= (.68 if grouped or same_label else .81)


def _change(a: JsonDict, b: JsonDict) -> float:
    """Measure novelty in subject space, ignoring changes to the background or position."""
    similarity = _similarity(a, b)
    bits = (a["hash"] ^ b["hash"]).bit_count()
    if similarity > .974 or bits < 6 or (a["file_hash"] and a["file_hash"] == b["file_hash"]):
        return 0.
    # Framing changes can shift the crop hash even when the pose barely
    # changed. Demand stronger appearance evidence for similar silhouettes.
    if abs(math.log(a["aspect"] / b["aspect"])) < .22 and similarity > .86:
        return 0.
    return .7 * (1 - similarity) + .3 * min(.5, bits / 64)


def _rank(chosen: list[JsonDict], pool: list[JsonDict]) -> list[JsonDict]:
    result = []
    while pool and len(result) < 3 and len(chosen) < 20:
        for frame in pool:
            frame["change"] = min(_change(frame, selected) for selected in chosen)
        # Subsequent views need to add information beyond the strongest pair.
        minimum = .105 if len(chosen) == 1 else .205
        pool = [frame for frame in pool if frame["change"] >= minimum]
        if not pool:
            break
        best = max(pool, key=lambda f: (f["change"] + .24 * f["quality_score"],
                                       -abs(f["seconds"]), -f["id"]))
        reason = "Different subject detail"
        if best["aspect"] > 1.35 * chosen[0]["aspect"]:
            reason = "Wider subject profile"
        elif best["aspect"] < .74 * chosen[0]["aspect"]:
            reason = "Narrower subject profile"
        elif best["subject_size"] > 1.6 * chosen[0]["subject_size"]:
            reason = "Closer view"
        result.append(dict(photo_id=best["id"], reason=reason, filename=best["filename"],
                           seconds=round(best["seconds"], 1)))
        chosen.append(best)
        pool.remove(best)
    return result


def _encounter(cache_dir: str, catalog: int, candidates: set[int], pid: int) -> set[int] | None:
    from pipeline import load_results_raw

    try:
        data = load_results_raw(cache_dir, catalog, quarantine=False)
    except (OSError, ValueError):
        return set()
    if not data:
        return None
    occupied = set()
    for group in data.get("encounters", []):
        members = candidates.intersection(group["photo_ids"])
        if pid in members:
            return members
        occupied.update(members)
    candidates.difference_update(occupied)
    return None


def suggest(db: Database, cache_dir: str, ids: list[int], exclude: set[int], trip: JsonDict) -> list[JsonDict]:
    rows = db.inat.nearby_views(ids[0], db.catalog_key, trip)
    available = {r["id"] for r in rows if _features(r)}
    if not set(ids) <= available or available <= set(ids) | exclude:
        return []
    group = _encounter(cache_dir, db.catalog_key, available, ids[0])
    if group is not None:
        available.intersection_update(group)
    floor = config_value(db.effective_config(), "detector_confidence")
    detections = get_detections_for_photos(db, available, floor)
    labels = db.photo_species.get_species_for_photos(available)
    predictions = db.predictions.top_unrejected_by_photo(list(available))
    exclude.update(db.inat.get_submissions(available))
    frames = {}
    for row in rows:
        pid = row["id"]
        boxes = [box for box in detections.get(pid, []) if box["category"] == "animal"]
        if pid not in available or len(boxes) != 1 or not row["subject_size"]:
            continue
        box = boxes[0]
        if (box["h"] or 0) <= 0 or (box["w"] or 0) <= 0:
            continue
        names = labels.get(pid, [])
        if len(names) > 1:
            continue
        row["confirmed"] = bool(names)
        prediction = predictions.get(pid)
        if not names and prediction and prediction["confidence"] >= .8:
            names = [prediction["species"]]
        row["species"] = {keyword_match_key(name) for name in names}
        row["aspect"] = box["w"] / box["h"]
        row["center"] = (box["x"] + box["w"]/2, box["y"] + box["h"]/2)
        frames[pid] = row
    if not set(ids) <= frames.keys():
        return []
    chosen = [frames[pid] for pid in ids]
    pool = [frame for pid, frame in frames.items()
            if pid not in ids and pid not in exclude and (frame["quality_score"] or 0.) >= .4
            and (frame["crop_complete"] is None or frame["crop_complete"] >= .7)
            and _plausible(chosen[0], frame, group is not None)]
    return _rank(chosen, pool)
