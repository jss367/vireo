"""Short, reversible visual correspondences for a single saved burst."""

from __future__ import annotations

import hashlib
import io
import math
from collections import Counter
from datetime import datetime
from typing import TYPE_CHECKING

import cv2
import numpy as np
from clipped_subjects import iou
from detection_id import detection_prompt_runtime
from PIL import Image
from services.import_reviews import fingerprint
from services.subject_frames import render_subject_frame
from subject_tracking import raster, track

if TYPE_CHECKING:
    from collections.abc import Iterable

    from db import Database
    from services.service_types import JsonDict


RECIPE = "animal-tracks-1"
MAX_TRACK_FRAMES = 12


def _silhouette(png: bytes, box: JsonDict) -> str | None:
    with Image.open(io.BytesIO(png)) as mask:
        x, y, w, h = (box[k] for k in "xywh")
        crop = mask.crop((x * mask.width, y * mask.height, (x+w) * mask.width, (y+h) * mask.height))
        grid = np.asarray(crop.convert("L").resize((12, 12), Image.Resampling.BOX)) > 127
        return np.packbits(grid).tobytes().hex() if grid.any() else None


def _measure(db: Database, photo: JsonDict, region: JsonDict, image: Image.Image, cfg: JsonDict) -> JsonDict:
    from masking import require_aligned_detector_prompt
    from subject_ranking import SubjectComparison, comparison_analysis, resolve_subject

    pid, did = photo["id"], region["id"]
    selected, _ = resolve_subject(db, pid, SubjectComparison(subject_overrides={pid: did}))
    if not selected:
        raise ValueError("Conflicting selection")
    runtime = detection_prompt_runtime(selected)
    require_aligned_detector_prompt(image, runtime, detector_model=selected["detector_model"])
    generation, data, status = comparison_analysis(db, photo, selected, cfg)
    features = data["features"] if data else {}
    fields = ("subject_detail", "subject_y_median", "subject_tenengrad", "bg_tenengrad", "eye_tenengrad", "eye_x", "eye_y", "eye_conf",
              "eye_status", "eye_measurement_box", "crop_complete", "subject_size", "subject_clip_low", "subject_clip_high")
    eye_on_mask = None
    if data and features.get("eye_status") == "measured":
        from focus_crop import photo_eye_on_mask

        eye_on_mask = photo_eye_on_mask(features, selected, data["mask_png"], Image) is not None
    return {"eye_on_mask": eye_on_mask, "generation": generation, "analysis": status["status"], "runtime": fingerprint(runtime),
            "detector": fingerprint([selected["detector_model"], dict(selected).get("runtime_fingerprint")]),
            "mask_shape": _silhouette(data["mask_png"], region) if data else None,
            "values": {k: features.get(k) for k in fields}, "scale": {k: (features.get("analysis") or {}).get(k) for k in ("width", "height", "source")}}


def _read(db: Database, frame: JsonDict, photo: JsonDict, cfg: JsonDict) -> np.ndarray | None:
    if not frame["regions"]:
        return None
    try:
        image, identity = render_subject_frame(db, photo["id"], 640)
        with image:
            gray = raster(image)
            if "subject_check" in frame:
                from services.subject_inspection import reflection_candidate

                upper = reflection_candidate(gray, frame)
                if upper is not None:
                    frame["subject_check"]["reflection_peer"] = upper
            for region in frame["regions"]:
                try:
                    info = _measure(db, photo, region, image, cfg)
                except (ValueError, OSError):
                    continue
                info["version"] = fingerprint([RECIPE, identity, region, info, gray.shape,
                                               hashlib.sha256(gray.tobytes()).hexdigest()])
                region["visual"] = info
            return gray
    except (OSError, ValueError):
        return None


def _near(left: str | None, right: str | None) -> bool:
    try:
        if left and right:
            return 0 <= (datetime.fromisoformat(right) - datetime.fromisoformat(left)).total_seconds() <= .8
    except (TypeError, ValueError):
        pass
    return False


def _pan(a: np.ndarray, b: np.ndarray) -> tuple[float, float] | None:
    if a.shape != b.shape or min(a.shape) < 16:
        return None
    h, w = a.shape
    (x, y), strength = cv2.phaseCorrelate(a.astype("float32"), b.astype("float32"))
    if strength >= .35 and math.isfinite(x + y):
        return x / w, y / h
    return None


def _unique(prediction: JsonDict | None, regions: list[JsonDict]) -> JsonDict | None:
    if prediction is None:
        return None
    nearby = [r for r in regions if iou(prediction, r) > .15]
    if len(nearby) == 1 and iou(prediction, nearby[0]) >= .6 and nearby[0].get("visual"):
        return nearby[0]
    return None


def _match(
    pixels: np.ndarray, region: JsonDict, source: list[JsonDict],
    target: np.ndarray, candidates: list[JsonDict], pan: tuple[float, float] | None,
) -> JsonDict | None:
    match = _unique(track(pixels, target, region), candidates)
    if not match or _unique(track(target, pixels, match), source) is not region:
        return None
    if pan:
        dx, dy = (match[k] - region[k] - d for k, d in zip("xy", pan, strict=True))
        if math.hypot(dx, dy) > max(.08, region["w"], region["h"]):
            return None
    left, right = (r["visual"]["mask_shape"] for r in (region, match))
    if left and right:
        a, b = int(left, 16), int(right, 16)
        if (a & b).bit_count() < .6 * (a | b).bit_count():
            return None
    return match


def _crosses(a: JsonDict, b: JsonDict, c: JsonDict, d: JsonDict) -> bool:
    # Treat close approaches anywhere along the two paths as ambiguous.
    for t in (.25, .5, .75):
        left = {k: (1-t)*a[k] + t*b[k] for k in "xywh"}
        right = {k: (1-t)*c[k] + t*d[k] for k in "xywh"}
        if iou(left, right) > .1:
            return True
    return False


def _pairs(
    previous: JsonDict, current: JsonDict, a: np.ndarray, b: np.ndarray,
    active: dict[int, JsonDict],
) -> dict[int, JsonDict]:
    pan = _pan(a, b)
    proposed = []
    for src in previous["regions"]:
        chain = active.get(src["id"])
        if chain is None or len(chain["members"]) >= MAX_TRACK_FRAMES:
            continue
        dst = _match(a, src, previous["regions"], b, current["regions"], pan)
        if dst is None:
            continue
        ref, seed, pixels = chain["anchor"]
        if seed is not src and _match(pixels, seed, ref, b, current["regions"], _pan(pixels, b)) is not dst:
            continue
        proposed.append((src, dst))
    # A lost competitor can make a crossing look like one clean match.
    for src, dst in proposed:
        if any(r is not src and iou(dst, r) > .15 and all(r is not s for s, _ in proposed)
               for r in previous["regions"]):
            return {}
        if any(r is not dst and iou(src, r) > .15 and all(r is not d for _, d in proposed)
               for r in current["regions"]):
            return {}
    return {dst["id"]: active[src["id"]] for src, dst in proposed
            if all(src is other or (dst is not end and not _crosses(src, dst, other, end))
                   for other, end in proposed)}


def assemble(stream: Iterable[tuple[JsonDict, np.ndarray | None]]) -> JsonDict:
    """Never bridge an unavailable frame. Retain just the previous raster and active anchors."""
    tracks: list[JsonDict] = []
    active: dict[int, JsonDict] = {}
    previous: JsonDict = {}
    last = None
    stops: Counter[str] = Counter()
    for frame, pixels in stream:
        pairs = {}
        regions = frame["regions"]
        reason = "unverified_frame"
        if not regions:
            reason = "missing_subject"
        elif last is not None and pixels is not None:
            if _near(previous["timestamp"], frame["timestamp"]):
                pairs = _pairs(previous, frame, last, pixels, active)
                reason = "ambiguous_or_changed"
            else:
                reason = "capture_gap"
        if active and len(pairs) < len(active):
            stops[reason] += len(active) - len(pairs)
        active = {}
        for region in regions:
            item = {"photo_id": frame["id"], "detection_id": region["id"]}
            visual = region.get("visual")
            if not visual or pixels is None:
                stops["unverified_region"] += 1
                continue
            chain = pairs.get(region["id"])
            if chain is None:
                entry = {"members": [], "reference": item}
                tracks.append(entry)
                chain = {"members": entry["members"], "anchor": (regions, region, pixels)}
            chain["members"].append({**item, "version": visual["version"]})
            active[region["id"]] = chain
        previous, last = frame, pixels
    for entry in tracks:
        entry["key"] = fingerprint([RECIPE, entry["members"]])
    return {"recipe": RECIPE, "tracks": tracks, "stops": dict(stops),
            "links": sum(len(t["members"]) - 1 for t in tracks), "review_required": True}


def propose(db: Database, evidence: JsonDict, group: JsonDict) -> JsonDict:
    frames = evidence["frames"]
    rows = db.photos.review_rows(group["photo_ids"])
    cfg = db.effective_config()
    offline = set(group["offline_ids"])
    for frame in frames:
        frame["timestamp"] = rows[frame["id"]]["timestamp"]
    tracking = assemble((frame, None if frame["id"] in offline else _read(db, frame, rows[frame["id"]], cfg))
                        for frame in frames)
    checks = [f.get("subject_check") for f in frames]
    return {"tracking": tracking, "version": fingerprint([evidence["version"], tracking, checks])}
