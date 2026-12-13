"""Crop rectangles that frame one subject box with padding at a chosen shape.

Pure geometry over the upright, unedited frame: subject boxes and recipe crops
are both fractions of it, so a rectangle from here is a valid recipe crop for
a recipe without rotation, flips or straightening. The frame's size must be
the display-oriented one (``render_source.recipe_source_dimensions``); sensor
axes would turn a portrait photo's shape on its side.
"""

import math

# Preferred shapes for automatic framing, before checking the available space.
AUTO_WIDE = (3.0, 2.0)
AUTO_TALL = (4.0, 5.0)
MAX_MARGIN = 5.0
#: The longest shape a crop can be asked for, either way round.
MAX_ASPECT = 100.0


def parse_aspect(raw):
    """``None`` for ``auto``, else ``(width, height)`` from ``"W:H"``."""
    text = str(raw or "auto").strip().lower()
    if text == "auto":
        return None
    try:
        width, height = (float(part) for part in text.split(":"))
    except ValueError:
        raise ValueError("aspect must be auto or W:H, such as 3:2") from None
    if not all(math.isfinite(v) and v > 0 for v in (width, height)):
        raise ValueError("aspect must be auto or W:H, such as 3:2")
    if not 1 / MAX_ASPECT <= width / height <= MAX_ASPECT:
        raise ValueError(f"aspect must be between 1:{MAX_ASPECT:g} and {MAX_ASPECT:g}:1")
    return width, height


def _span(start, length, total):
    """``(start, length)`` as six-place fractions that end inside the frame.

    Rounding each on its own can pass 1.0 when both land on a midpoint, and a
    recipe refuses a crop that does.
    """
    begin = min(round(start / total, 6), 1 - 1e-6)
    size = min(round(length / total, 6), round(1 - begin, 6))
    return begin, max(size, 1e-6)


def _clearance(box, crop):
    """Smallest gap from subject to crop, in the same units as margin."""
    return min(
        gap / box[size]
        for start, size in (("x", "w"), ("y", "h"))
        for gap in (box[start] - crop[start], crop[start] + crop[size] - box[start] - box[size])
    )


def frame_subject(box, frame, margin, aspect=None):
    """The crop around ``box`` padded by ``margin`` of its size on each side.

    ``box`` holds fractions ``x, y, w, h``; ``frame`` is the upright pixel
    size. The crop grows to the aspect ratio, shrinks to fit the frame when it
    must, and slides to stay inside it. Returns the crop, its pixel size, the
    subject's pixel size, and whether the frame left less than the requested
    padding on any side or cut the subject itself.
    """
    width, height = frame
    box_w, box_h = box["w"] * width, box["h"] * height
    if not all(math.isfinite(v) and v > 0 for v in (width, height, box_w, box_h)):
        raise ValueError("The subject box or the photo's size is unusable")
    if aspect is not None:
        return _frame_at_aspect(box, frame, margin, aspect)
    preferred, alternate = (AUTO_WIDE, AUTO_TALL) if box_w >= box_h else (AUTO_TALL, AUTO_WIDE)
    result = _frame_at_aspect(box, frame, margin, preferred)
    if not result["margin_reduced"] and not result["subject_cut"]:
        return result
    other = _frame_at_aspect(box, frame, margin, alternate)
    if result["subject_cut"]:
        # If neither print shape fits, keep the entire upright frame.
        return _frame_at_aspect(box, frame, margin, frame) if other["subject_cut"] else other
    if not other["subject_cut"] and _clearance(box, other["crop"]) > _clearance(box, result["crop"]) + 1e-5:
        return other
    return result


def _frame_at_aspect(box, frame, margin, aspect):
    width, height = frame
    box_w, box_h = box["w"] * width, box["h"] * height
    ratio_w, ratio_h = aspect
    ratio = ratio_w / ratio_h
    crop_w, crop_h = box_w * (1 + 2 * margin), box_h * (1 + 2 * margin)
    if crop_w / crop_h < ratio:
        crop_w = crop_h * ratio
    else:
        crop_h = crop_w / ratio
    shrink = min(1.0, width / crop_w, height / crop_h)
    crop_w, crop_h = crop_w * shrink, crop_h * shrink
    left = min(max((box["x"] + box["w"] / 2) * width - crop_w / 2, 0), width - crop_w)
    top = min(max((box["y"] + box["h"] / 2) * height - crop_h / 2, 0), height - crop_h)
    x, w = _span(left, crop_w, width)
    y, h = _span(top, crop_h, height)
    margin_w, margin_h = box_w * margin, box_h * margin
    box_left, box_top = box["x"] * width, box["y"] * height
    # How far the requested padding reaches past each side of the final crop.
    lost = max(left - (box_left - margin_w), top - (box_top - margin_h),
               box_left + box_w + margin_w - (left + crop_w), box_top + box_h + margin_h - (top + crop_h))
    # Sub-pixel slack, so rounding never reads as a cut subject.
    cut = crop_w < box_w - 1 or crop_h < box_h - 1
    return {
        "crop": {"x": x, "y": y, "w": w, "h": h},
        "aspect": f"{ratio_w:g}:{ratio_h:g}",
        "output_pixels": [round(crop_w), round(crop_h)],
        "subject_pixels": [round(box_w), round(box_h)],
        "margin_reduced": lost > 1,
        "subject_cut": cut,
    }


def nested_focus_candidate(primary, detections, focus):
    """Find a second interpretation of a large box for visual review only.

    A branch and a bird can both contain the camera focus point. A much
    tighter box on that point is worth showing even below the workspace
    floor. Never substitute it: it might cover just the head or a bystander.
    """
    from focus_point import FocusMatch

    if focus is None or primary["detector_model"] == "reviewer-selected":
        return None
    outer = {k: primary["box_" + k] for k in "xywh"}
    if focus.match(outer) != FocusMatch.CENTER:
        return None
    candidates = []
    for row in detections:
        if (row["detector_model"] != primary["detector_model"] or row["id"] == primary["id"]
                or row["frame_id"] != primary["frame_id"]):
            continue
        box = {k: row["box_" + k] for k in "xywh"}
        if focus.match(box) != FocusMatch.CENTER:
            continue
        if not all(outer[a] <= box[a] and box[a] + box[b] <= outer[a] + outer[b]
                   for a, b in (("x", "w"), ("y", "h"))):
            continue
        # Exclude near-duplicates and faint detector noise. These ratios
        # control a review hint only, never the detection or mask ranking.
        if (box["w"] * box["h"] <= outer["w"] * outer["h"] / 4
                and row["detector_confidence"] >= primary["detector_confidence"] / 4):
            candidates.append(row)
    return max(candidates, key=lambda d: d["detector_confidence"], default=None)
