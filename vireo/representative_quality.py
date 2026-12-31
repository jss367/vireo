"""Photographic evidence for a proposed change of species representative.

Rank the finished images on the same scale. Keep the focus measurement on
the original: sharpening a preview must not manufacture a better eye.
"""

import math
import os
from contextlib import ExitStack

import cv2
import numpy as np
from export import load_export_image
from image_loader import RAW_DECODE_ALIGNED, load_image
from publication_quality import Pose, localized, measure, native_focus, projected, projected_mask

# Only compare independently measurable attributes. A missing landmark is
# neutral. Its absence does not establish that the animal is looking away.
WEIGHTS = dict(
    detail=0.13, resolution=0.11, exposure=0.12, background=0.17, framing=0.09, focus=0.19, face=0.05, pose=0.14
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
}


def personalized(examples):
    """A small, bounded pairwise logistic model fitted to this user's decisions.

    Each example is the feature difference (preferred minus declined). A
    prior toward the photographic weights keeps sparse feedback conservative.
    """
    weights = WEIGHTS.copy()
    for delta in examples[-200:]:
        gap = sum(weights[k] * delta[k] for k in weights)
        step = 0.035 / (1 + math.exp(5 * gap))
        for key in weights:
            base = WEIGHTS[key]
            weights[key] = min(1.4 * base, max(0.6 * base, 0.98 * weights[key] + 0.02 * base + step * delta[key]))
    total = sum(weights.values())
    return {k: v / total for k, v in weights.items()}


def score(features, weights):
    return sum(features[k] * w for k, w in weights.items())


def explain(new, old, weights):
    gains = {k: (new[k] - old[k]) * weights[k] for k in weights}
    order = sorted(gains, key=gains.__getitem__, reverse=True)
    return (
        [REASONS[k] for k in order if gains[k] >= 0.01][:3],
        [REASONS[k] for k in reversed(order) if gains[k] <= -0.015][:2],
    )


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


def appearance(image, box, recipe, mask, eye, pixels, focus, pose):
    import detector

    region = projected(box, recipe)
    foreground = projected_mask(mask, recipe, image.size)
    look = measure(image, region, foreground=foreground)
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
        detail=look.detail / (look.detail + 8000),
        resolution=min(1.0, math.sqrt(pixels) / 1600) if pixels else 0.5,
        exposure=math.exp(-abs(look.median - 119) / 105 - 4 * look.clipping),
        background=(1 - 0.45 * distraction) / (1 + clutter / 6),
        framing=min(1.0, max(0.0, margin / 0.07)) * min(1.0, math.sqrt(w * h) / 0.32),
        focus=focus if focus is not None else 0.5,
        face=_face(image, eye, recipe, region),
        pose=pose,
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
