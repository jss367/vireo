"""Photographic evidence for a proposed change of species representative.

Rank the finished images on the same scale. Keep the focus measurement on
the original: sharpening a preview must not manufacture a better eye.
"""

import logging
import math
import os
from contextlib import ExitStack

import cv2
import numpy as np
from export import load_export_image
from image_loader import RAW_DECODE_ALIGNED, capture_load_errors, load_image
from publication_quality import (
    REVIEW_EVIDENCE,
    Pose,
    localized,
    measure,
    native_focus,
    projected,
    projected_mask,
)
from resource_ledger import ResourceWaitCancelled

log = logging.getLogger(__name__)

# Earlier evidence can contain a fallback from a failed edit or virtual copy.
EVIDENCE_VERSION = 6

# Only compare independently measurable attributes. A missing landmark is
# neutral. Its absence does not establish that the animal is looking away.
MIN_GAIN = 0.065
WEIGHTS = dict(
    detail=0.10, resolution=0.09, exposure=0.11, background=0.14, framing=0.07,
    focus=0.17, face=0.04, pose=0.11, prominence=0.06, visibility=0.11,
)
REASONS = {
    "detail": "more detail at display size",
    "resolution": "more original pixels on the subject",
    "background": "less background clutter",
    "framing": "more room around the animal",
    "exposure": "better subject exposure",
    "focus": "a sharper eye in the original",
    "face": "more visible detail around the eye",
    "pose": "a clearer view of the head and bill",
    "visibility": "more of the body visible without obstruction",
    "prominence": "a more prominent subject in the original frame",
}


def personalized(examples):
    """A small, bounded pairwise logistic model fitted to this user's decisions.

    Each example is the feature difference (preferred minus declined). A
    prior toward the photographic weights keeps sparse feedback conservative.
    """
    weights = WEIGHTS.copy()
    for delta in examples[-200:]:
        gap = sum(weights[k] * delta.get(k, 0.0) for k in weights)
        step = 0.035 / (1 + math.exp(5 * gap))
        for key in weights:
            base = WEIGHTS[key]
            weights[key] = min(1.4 * base, max(0.6 * base, 0.98 * weights[key] + 0.02 * base + step * delta.get(key, 0.0)))
    total = sum(weights.values())
    return {k: v / total for k, v in weights.items()}


def score(features, weights):
    return sum(features.get(k, 0.5) * w for k, w in weights.items())


def explain(new, old, weights):
    gains = {k: (new.get(k, 0.5) - old.get(k, 0.5)) * weights[k] for k in weights}
    order = sorted(gains, key=gains.__getitem__, reverse=True)
    return (
        [REASONS[k] for k in order if gains[k] >= 0.01][:3],
        [REASONS[k] for k in reversed(order) if gains[k] <= -0.015][:2],
    )


def shared_weights(old, new, weights):
    """Missing measurements do not vote in a comparison or teach a preference."""
    shared = {k: w for k, w in weights.items() if k in old["features"] and k in new["features"]}
    if not (old.get("measured") and new.get("measured")):
        shared.pop("focus", None)
    if not (old.get("eye") and new.get("eye")):
        shared.pop("pose", None)
        shared.pop("face", None)
    return shared


def difference(preferred, other):
    return {
        k: preferred["features"][k] - other["features"][k]
        for k in shared_weights(preferred, other, WEIGHTS)
    }


def prominence(area):
    """Reward a readable subject in the source, saturating before a tight portrait."""
    return min(1.0, math.sqrt(max(0.0, area)) / 0.30)


def body_visibility(points, recipe, mask):
    """Estimate how much of a bird's torso is visible in the final composition.

    Sample lines to confidently detected body parts. A gap in the silhouette
    (e.g. a crossing branch) counts even if the model predicts the hidden
    landmark. Never infer an obstruction from a missing landmark alone.
    """
    eye = points.get("eye")
    torso = [points[k] for k in ("breast", "back", "belly", "upper_spine", "lower_spine") if k in points]
    if not eye or len(torso) < 2:
        return None
    ends = torso + [points[k] for k in ("tail_tip", "left_wing_tip", "right_wing_tip") if k in points]
    crop = (recipe or {}).get("crop") or dict(x=0, y=0, w=1, h=1)
    if mask is None and not (recipe or {}).get("crop"):
        return None
    visible = []
    for target in ends:
        for step in range(1, 11):
            x, y = (a + (b - a) * step / 10 for a, b in zip(eye, target, strict=True))
            inside = crop["x"] <= x < crop["x"] + crop["w"] and crop["y"] <= y < crop["y"] + crop["h"]
            if inside and mask is not None:
                inside = mask.getpixel((int(x * mask.width), int(y * mask.height))) > 127
            visible.append(inside)
    return sum(visible) / len(visible)


def _face(image, point, recipe, box):
    """Local contrast, light and a small bright reflection in the rendered eye region."""
    if not point:
        return 0.5
    crop = (recipe or {}).get("crop") or dict(x=0, y=0, w=1, h=1)
    x, y = (point[0] - crop["x"]) / crop["w"], (point[1] - crop["y"]) / crop["h"]
    if not 0 < x < 1 or not 0 < y < 1:
        return 0.0
    w, h = image.size
    r = max(3, round(0.018 * min(w * box["w"], h * box["h"])))
    u, v = round(x * w), round(y * h)
    with image.crop((max(0, u - r), max(0, v - r), min(w, u + r), min(h, v + r))) as patch:
        pixels = np.asarray(patch.convert("L"))
    light = min(1.0, float(pixels.mean()) / 55)
    contrast = min(1.0, float(pixels.std()) / 32)
    reflection = 0 < np.mean(pixels > 215) < 0.04
    return 0.45 * light + 0.47 * contrast + 0.08 * reflection


def eye_detail(original, eye, box):
    """Small native patch around the eye. Exclude distant high-contrast feather edges."""
    w, h = original.size
    u, v = round(w * eye[0]), round(h * eye[1])
    r = min(64, round(0.015 * min(box["w"] * w, box["h"] * h)))
    if r < 9:
        return None
    with original.crop((max(0, u - r), max(0, v - r), min(w, u + r), min(h, v + r))) as patch:
        gray = np.asarray(patch.convert("L"), dtype=np.float32)
    sharp = float(np.abs(cv2.Laplacian(cv2.GaussianBlur(gray, (0, 0), 1.0), cv2.CV_32F)).mean())
    return min(1.0, sharp / 2.0) * min(1.0, float(gray.std()) / 20)


def profile(pose, landmarks, box):
    """Look for a bill that extends beyond the breast in a profile view.

    Score partial overlap gently. An upright or front-facing bird can have
    a clear head without a long horizontal silhouette.
    """
    if pose != Pose.CLEAR_HEAD:
        return 0.5
    if "breast" not in landmarks or "bill" not in landmarks:
        return 1.0
    bill = landmarks["bill"][0]
    direction = (bill - landmarks["eye"][0]) / box["w"]
    if abs(direction) < 0.08:
        return 1.0
    clear = (bill - landmarks["breast"][0]) * math.copysign(1.0, direction) / box["w"]
    return 0.5 + 0.5 * min(1.0, max(0.0, clear / 0.25))


def distractions(box, animals):
    """How much of the frame competes with the main animal after cropping?"""
    largest = 0.0
    for other in animals:
        center = (other["x"] + other["w"] / 2, other["y"] + other["h"] / 2)
        if all(box[k] <= point <= box[k] + box[size] for k, size, point in zip("xy", "wh", center, strict=True)):
            continue
        largest = max(largest, other["w"] * other["h"])
    return min(1.0, largest / (box["w"] * box["h"]))


def exposure(median, clipping):
    return math.exp(-abs(median - 119) / 105 - 4 * clipping)


def catalog_evidence(photo) -> dict:
    """Cheap first pass on existing Process measurements. Never fabricate an eye or body."""
    features = {}
    if (area := photo.get("subject_size")) is not None:
        features["prominence"] = prominence(area)
    if (detail := photo.get("subject_detail")) is not None:
        features["detail"] = detail / (detail + 8000)
    if (light := photo.get("subject_y_median")) is not None:
        features["exposure"] = exposure(light, (photo.get("subject_clip_high") or 0) + (photo.get("subject_clip_low") or 0))
    if (crop := photo.get("crop_complete")) is not None:
        features["framing"] = crop
    return dict(id=photo["id"], features=features, usable=bool(features), pixels=0, stamp=photo["id"])


def catalog_comparison(photos, weights):
    """Compare eligible photos in the same tier without reading any files."""
    if len(photos) < 2:
        return None
    old = catalog_evidence(photos[0])
    if not old["usable"]:
        return None
    others = (catalog_evidence(p) for p in photos[1:])
    # Require several independent observations on both sides. Original or
    # rendered measurements take over during full-resolution comparison.
    measured = (item for item in others if len(item["features"].keys() & old["features"].keys()) >= 3)
    return decide_pair(old, measured, weights, ())


def subject_area(box, foreground, recipe):
    """Estimate source area actually occupied by the animal after cropping.

    Bounding rectangles include empty sky between wings. Scale by the
    retained foreground, capped at the original detection. An untrusted or
    missing mask cannot inflate the estimate.
    """
    area = box["w"] * box["h"]
    if foreground is None:
        return area
    crop = (recipe or {}).get("crop") or dict(w=1, h=1)
    visible = float(foreground.mean()) * crop["w"] * crop["h"]
    return min(area, visible)


def appearance(image, box, recipe, mask, eye, pixels, focus, pose):
    import detector

    region = projected(box, recipe)
    foreground = projected_mask(mask, recipe, image.size)
    look = measure(image, region, foreground=foreground)
    area = subject_area(box, foreground, recipe)
    # Strong silhouette edges are poor evidence of feather detail when
    # there are too few actual source pixels to support a display crop.
    span = math.sqrt(pixels * area / (box["w"] * box["h"])) if pixels else None
    edges = np.abs(np.diff(np.asarray(image.convert("L"), dtype=float), axis=1))
    x, y, w, h = (region[k] for k in "xywh")
    if foreground is None:
        foreground = np.zeros((image.size[1], image.size[0]), bool)
        foreground[
            max(0, int(y * image.size[1])) : int((y + h) * image.size[1]),
            max(0, int(x * image.size[0])) : int((x + w) * image.size[0]),
        ] = True
    outside = edges[~foreground[:, 1:]]
    clutter = float(outside.mean()) if outside.size else 7.0
    animals = detector.preview_animals(image, detector.TILED_FALLBACK_TRIGGER_CONFIDENCE)
    distraction = distractions(region, (d["box"] for d in animals))
    margin = min(x, y, 1 - x - w, 1 - y - h)
    features = dict(
        detail=look.detail / (look.detail + 8000) * (min(1.0, span / 800) if span is not None else 1.0),
        resolution=min(1.0, span / 1600) if span is not None else 0.5,
        exposure=exposure(look.median, look.clipping),
        background=(1 - 0.45 * distraction) / (1 + clutter / 6),
        framing=min(1.0, max(0.0, margin / 0.07)) * min(1.0, math.sqrt(w * h) / 0.32),
        focus=focus if focus is not None else 0.5,
        face=_face(image, eye, recipe, region),
        pose=pose,
        prominence=prominence(area),
    )
    return {k: round(float(v), 5) for k, v in features.items()}, bool(look.usable)


def render(db, media_dir, pid, recipe, size):
    photo = db.photos.get(pid, verify_workspace=True)
    if not photo or photo["flag"] == "rejected":
        raise ValueError("This photo is no longer available.")
    folder = db.folders.get(photo["folder_id"])
    if not folder:
        raise ValueError("The folder is offline.")
    return load_export_image(
        photo, media_dir, {folder["id"]: folder["path"]}, recipe=recipe, exif_data=photo["exif_data"], max_size=size
    )


def inspect_frame(run, candidate, taxon_class):
    """Use publication's nondestructive edit search and remeasure its winning render."""
    if not localized(candidate.box):
        return None
    version = run._version(candidate)
    if not version or not localized(candidate.box, version.recipe):
        return None
    box = candidate.box
    pose, focus, points = Pose.UNKNOWN, None, {}
    row = run.db.photos.review_rows([candidate.pid]).get(candidate.pid)
    if not row:
        return None
    source = candidate.source or os.path.join(row["folder_path"], row["filename"])
    with ExitStack() as stack:
        mask, _ = run._subject_mask(candidate, stack)
        original = load_image(source, max_size=None, raw_decode=RAW_DECODE_ALIGNED)
        if original is None:
            return None
        with original:
            _, pose = native_focus(original, box, taxon_class, run.pipeline, mask=mask, landmarks=points)
            pixels = original.size[0] * original.size[1] * box["w"] * box["h"]
            if points:
                focus = eye_detail(original, points["eye"], box)
        eye = points.get("eye")
        with render(run.db, run.media_dir, candidate.pid, version.recipe, 1200) as image:
            features, usable = appearance(
                image, box, version.recipe, mask, eye, pixels, focus, profile(pose, points, box)
            )
        if taxon_class == "Aves":
            visibility = body_visibility(points, version.recipe, mask)
            if visibility is not None:
                features["visibility"] = round(visibility, 5)
    return dict(
        pixels=round(pixels),
        id=candidate.pid,
        filename=candidate.photo["filename"],
        date=candidate.photo.get("timestamp"),
        features=features,
        measured=focus is not None,
        usable=usable,
        recipe=version.recipe,
        automatic=version.automatic,
        eye=eye,
        center=eye or [box["x"] + box["w"] / 2, box["y"] + box["h"] / 2],
    )


def assess(run, candidate, taxon_class, inspect=inspect_frame, *, volumes=None):
    pid = candidate.pid
    kind = f"{REVIEW_EVIDENCE}{EVIDENCE_VERSION}-{taxon_class}"
    cached = run.prepared.get(pid, kind)
    if cached and cached["box"] == candidate.box:
        return cached["evidence"]
    folder = candidate.photo.get("folder_path")
    if volumes:
        if not folder:
            # Highlights can supply a fallback candidate with only its photo ID.
            folder = run.db.photos.review_rows([pid]).get(pid, {}).get("folder_path")
        volumes.check(folder)
    before = len(run.review)
    try:
        with capture_load_errors() as errors:
            result = inspect(run, candidate, taxon_class)
    except InterruptedError, ResourceWaitCancelled:
        raise
    except (OSError, ValueError, RuntimeError) as exc:
        if volumes:
            volumes.check(folder, refresh=True)
        run.unreliable.add(pid)
        log.warning("Could not compare photo %d: %s", pid, exc)
        return None
    if errors and not result:
        run.unreliable.add(pid)
        if volumes:
            volumes.check(folder, refresh=True)
    # A fallback is useful now, but a later pass must retry its preparation.
    if result and len(run.review) == before and pid not in run.unreliable:
        run.prepared.put(pid, kind, {"box": candidate.box, "evidence": result})
    return result


def decide_pair(current, others, weights, declined, bursts=None) -> dict | None:
    """Abstain on a near tie or when the gain is just a score without an explanation."""
    bursts = bursts or {}
    ranked = []
    for new in others:
        if not new["usable"] or new["stamp"] in declined:
            continue
        # Compare only shared measurements. An undetected eye is not evidence
        # that the other subject is better focused.
        shared = shared_weights(current, new, weights)
        improvement = score(new["features"], shared) - score(current["features"], shared)
        if improvement >= MIN_GAIN:
            ranked.append((improvement, new, shared))
    if not ranked:
        return None
    # Keep a small choice of distinct moments. Among nearly equal frames
    # prefer one with room for a larger crop.
    choices = []
    while ranked and len(choices) < 3:
        best = max(item[0] for item in ranked)
        tied = [item for item in ranked if item[0] >= best - 0.01]
        _, new, shared = max(tied, key=lambda item: (item[1]["pixels"], item[0]))
        reasons, tradeoffs = explain(new["features"], current["features"], shared)
        if reasons:
            choices.append(dict(current=current, proposed=new, reasons=reasons, tradeoffs=tradeoffs))
        burst = bursts.get(new.get("id"))
        ranked = [
            item for item in ranked if item[1] is not new and (burst is None or bursts.get(item[1]["id"]) != burst)
        ]
    if not choices:
        return None
    return dict(choices[0], alternatives=choices[1:])
