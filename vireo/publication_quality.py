"""Compare the subject as it appears in a publication-sized render.

These are relative photographic preferences. They never confirm an ID,
mark a keeper, or become Process measurements.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import IntEnum

import numpy as np
from quality import compute_exposure_stats, compute_subject_detail
from species_memberships import FRAME_SPANNING_EXTENT

FULL = dict(x=0., y=0., w=1., h=1.)
#: The start of every stored key that holds measurements of a photo's finished edit.
REVIEW_EVIDENCE = "representative-"


class Pose(IntEnum):
    UNKNOWN = 0
    EYE = 1
    CLEAR_HEAD = 2


def _has_geometry(recipe):
    return any((recipe or {}).get(key) for key in ("rotation", "flip", "straighten"))


def localized(box, recipe=None):
    """Can the source detection locate the animal in this rendering?"""
    return bool(box) and 0 < min(box["w"], box["h"]) < FRAME_SPANNING_EXTENT and not _has_geometry(recipe)


@dataclass(frozen=True)
class Appearance:
    score: float
    detail: float
    clipping: float
    visible: float
    median: float = 119
    frame_clipping: float = 0.
    identification_score: float | None = None
    #: The part of ``score`` earned by the subject's own brightness and clipping.
    light: float = 0.

    @property
    def framing_score(self):
        """The score without the subject's tones, which a crop cannot change.

        The preview of a small subject gets sharper as it grows, and that alone
        moves its measured brightness.
        """
        return self.score - self.light

    @property
    def usable(self):
        # Refuse obvious blank frames, clipped silhouettes and slivers.
        return self.score >= .32 and self.detail >= 40 and self.clipping < .65 and self.visible >= .85


def projected(box, recipe):
    """Map the original subject into a crop. Do not guess through geometry edits."""
    recipe = recipe or {}
    if not box or _has_geometry(recipe):
        return FULL
    crop = recipe.get("crop") or FULL
    return {axis: (box[axis] - crop[axis]) / crop[span] if axis != span else box[span] / crop[span]
            for axis, span in (("x", "w"), ("y", "h"), ("w", "w"), ("h", "h"))}


def framed_subject(box, recipe):
    """Use a saved crop as the subject when the detection covers the whole frame.

    A box that spans the frame in both directions says nothing about where
    the animal is, so projecting it into a crop reads as an animal mostly cut
    away. Whoever cropped the photo framed the animal, so the crop is the
    better evidence. Automatic crops never get this treatment: they were
    planned from that same uninformative box.
    """
    crop = (recipe or {}).get("crop")
    if box and crop and not localized(box) and not _has_geometry(recipe):
        # Meter the full crop without treating its bounds as a detection.
        return None
    return box


def projected_mask(mask, recipe, size):
    """Meter the same foreground in the uncropped and cropped renderings."""
    if mask is None:
        return None
    recipe = recipe or {}
    if _has_geometry(recipe):
        return None
    crop = recipe.get("crop") or FULL
    x, y, w, h = (crop[k] for k in "xywh")
    rect = (x * mask.width, y * mask.height, (x + w) * mask.width, (y + h) * mask.height)
    with mask.crop(rect) as portion, portion.resize(size) as resized:
        region = np.asarray(resized) > 127
    return region if region.any() else None


def measure(image, box, *, identification=False, foreground=None, source_localized=None):
    """Compare detail at a common subject scale, clipped tones, size and surroundings."""
    width, height = image.size
    x, y, w, h = (box[k] for k in "xywh")
    if not all(math.isfinite(v) for v in (x, y, w, h)) or min(w, h) <= 0:
        return Appearance(0, 0, 1, 0)
    left, top = max(0., x), max(0., y)
    right, bottom = min(1., x + w), min(1., y + h)
    if right <= left or bottom <= top:
        return Appearance(0, 0, 1, 0)
    visible = (right - left) * (bottom - top) / (w * h)
    region = np.zeros((height, width), dtype=bool)
    region[int(top * height):math.ceil(bottom * height), int(left * width):math.ceil(right * width)] = True
    if foreground is not None:
        region = foreground
    with image.convert("RGB") as rgb:
        exposure = compute_exposure_stats(rgb, region)
        detail = compute_subject_detail(rgb, region)["subject_detail"]
        with rgb.convert("L") as gray:
            pixels = np.asarray(gray, dtype=np.float32)
    clipping = exposure["subject_clip_high"] + exposure["subject_clip_low"]
    light = math.exp(-abs(exposure["subject_y_median"] - 119) / 105 - 4 * clipping)
    # Background edges (blades of grass, twigs) compete with the subject.
    edges = np.abs(np.diff(pixels, axis=1))
    background = edges[~region[:, 1:]]
    separation = 1 / (1 + float(background.mean()) / 7) if background.size else .5
    # A cropped subject can fill the render. Only an unlocalized source
    # needs neutral size and protection against rewarding background texture.
    if source_localized is None:
        source_localized = localized(box)
    size = min(1., math.sqrt(w * h) / .43) if source_localized else .5
    focus = detail / (detail + 9000)
    if not source_localized and foreground is None:
        focus = min(.5, focus)
    identification_score = .46 * focus + .26 * size + .25 * light + .03 * separation
    score = identification_score if identification else .36 * focus + .22 * size + .24 * light + .18 * separation
    light_share = (.25 if identification else .24) * light
    # Hitting a frame edge often means a clipped wing or tail.
    if box != FULL and min(x, y, 1 - x - w, 1 - y - h) < .01:
        score *= .78
        identification_score *= .78
        light_share *= .78
    frame_clipping = float(np.mean((pixels < 5) | (pixels > 250)))
    return Appearance(float(score * min(1., visible)), float(detail), clipping, visible,
                      exposure["subject_y_median"], frame_clipping, float(identification_score * min(1., visible)),
                      float(light_share * min(1., visible)))


def _inside_mask(mask, image, x, y):
    if mask is None:
        return True
    mx, my = int(x * mask.width / image.width), int(y * mask.height / image.height)
    return 0 <= mx < mask.width and 0 <= my < mask.height and mask.getpixel((mx, my)) > 127


def _bird_pose(eyes, bill, image, mask):
    """Prefer a readable profile or a face-on bird to a steeply lowered bill.

    Test the path from eye to bill against the animal mask when available.
    Missing landmarks give no extra credit and never disqualify a pose.
    """
    if not bill:
        return Pose.EYE
    for eye in eyes:
        dx, dy = bill["x"] - eye["x"], bill["y"] - eye["y"]
        if dy > abs(dx) and len(eyes) < 2:
            continue
        if (dx or dy) and all(_inside_mask(mask, image, eye["x"] + t * dx, eye["y"] + t * dy)
                              for t in (.25, .5, .75)):
            return Pose.CLEAR_HEAD
    return Pose.EYE


def native_focus(image, box, taxon_class, settings, *, mask=None, landmarks=None):
    """Measure focus and visible landmarks in one pass over the original."""
    import keypoints
    from config import config_value
    from quality import compute_eye_tenengrad

    x, y, w, h = (box[k] for k in "xywh")
    iw, ih = image.size
    bbox = round(x * iw), round(y * ih), round((x + w) * iw), round((y + h) * ih)
    if min(bbox[2] - bbox[0], bbox[3] - bbox[1]) < 32:
        return 0., Pose.UNKNOWN
    model = {"Aves": "superanimal-bird", "Mammalia": "superanimal-quadruped"}.get(taxon_class)
    if model and settings.get("eye_detect_enabled") and keypoints.weights_status(model) == "ready":
        gate = config_value(settings, "eye_detection_conf_gate", section="pipeline")
        fraction = config_value(settings, "eye_window_k", section="pipeline")
        # Keep confident body predictions outside the silhouette as evidence
        # of possible obstruction. Eye and bill checks still require the mask.
        detected = {p["name"]: p for p in keypoints.detect_keypoints(image, bbox, model)
                    if math.isfinite(p["conf"]) and p["conf"] >= gate
                    and bbox[0] <= p["x"] < bbox[2] and bbox[1] <= p["y"] < bbox[3]}
        points = {k: p for k, p in detected.items() if _inside_mask(mask, image, p["x"], p["y"])}
        eyes = [points[k] for k in ("left_eye", "right_eye") if k in points]
        if eyes:
            detail, index = max((compute_eye_tenengrad(image, (p["x"], p["y"]), bbox, k=fraction), i)
                                for i, p in enumerate(eyes))
            if landmarks is not None:
                for name, point in {**detected, "eye": eyes[index]}.items():
                    landmarks[name] = [float(point["x"] / iw), float(point["y"] / ih)]
            pose = _bird_pose(eyes, points.get("bill"), image, mask) if taxon_class == "Aves" else Pose.EYE
            return detail, pose
    # Ignore edges just outside the animal, where sharp foliage can win.
    center = np.zeros((100, 100), dtype=bool)
    center[12:88, 12:88] = True
    with image.crop(bbox) as subject:
        return compute_subject_detail(subject, center)["subject_detail"], Pose.UNKNOWN
