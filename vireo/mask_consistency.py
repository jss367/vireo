"""Find subject masks far smaller than the same subject's masks in neighboring frames.

Segmentation sometimes returns a fragment of the animal: a patch on the head,
speckle along a branch, one wing. Every measurement of such a mask is present,
so readiness passes, and a fragment often measures sharper than a whole body,
so it leads its burst. Frames shot within a few seconds whose subject boxes
overlap show the same animal at about the same size, so their masks say how
large this one should be. Nothing here reads the mask file.
"""

import statistics
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from subject_readiness import MASK_OUTLIER_FIELD, _measured, subject_analysis_readiness

# Frames this close in time are the same pose at the same distance.
NEIGHBOR_SECONDS = 3.0
# The subject boxes must overlap this much for two frames to be compared.
MIN_BOX_IOU = 0.5
# One neighbor cannot say which of two masks is the wrong one.
MIN_NEIGHBORS = 2
# A mask is a fragment when more than half of its neighbors have a mask over
# four times its size. Between a quarter and a half the smaller mask is often
# the correct one (the neighbors took in a perch or the background), so those
# stay ranked.
OUTLIER_SIZE_RATIO = 0.25


def flag_small_masks(photos: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Mark the photos whose mask is a fragment and return them.

    A photo joins the comparison when its analysis is complete and it has a
    capture time, a subject box and a mask size. ``subject_mask_reviewed``
    photos (a reviewer accepted the mask) are never marked but still count as
    neighbors. Every mark from an earlier call is cleared first, so a photo
    that no longer has neighbors is ranked again.
    """
    for photo in photos:
        photo.pop(MASK_OUTLIER_FIELD, None)
    frames = sorted(
        (frame for frame in map(_frame, photos) if frame is not None),
        key=lambda frame: frame["when"],
    )
    flagged = []
    start = 0
    for index, frame in enumerate(frames):
        while frame["when"] - frames[start]["when"] > NEIGHBOR_SECONDS:
            start += 1
        if frame["photo"].get("subject_mask_reviewed"):
            continue
        sizes = []
        for other in range(start, len(frames)):
            neighbor = frames[other]
            if neighbor["when"] - frame["when"] > NEIGHBOR_SECONDS:
                break
            if other != index and _iou(frame["box"], neighbor["box"]) >= MIN_BOX_IOU:
                sizes.append(neighbor["size"])
        if len(sizes) < MIN_NEIGHBORS:
            continue
        # The lower median exceeds a size exactly when more than half of the
        # neighbors do, so with two neighbors both must be larger: one mask
        # that spilled into the background cannot unrank the frames around it.
        median = statistics.median_low(sizes)
        if median > 0 and frame["size"] < OUTLIER_SIZE_RATIO * median:
            flagged.append((frame, median, len(sizes)))
    # Marks are set only after every frame was compared: a marked photo stops
    # being ready, and its size must still count for its neighbors.
    for frame, median, count in flagged:
        frame["photo"][MASK_OUTLIER_FIELD] = {
            "subject_size": frame["size"],
            "neighbor_median": median,
            "neighbors": count,
            "message": _message(frame["size"] / median, count),
        }
    return [frame["photo"] for frame, _, _ in flagged]


def _frame(photo: dict[str, Any]) -> dict[str, Any] | None:
    if not subject_analysis_readiness(photo)["eligible"]:
        return None
    when = _seconds(photo.get("timestamp"))
    box = _box(photo.get("detection_box"))
    size = photo.get("subject_size")
    if when is None or box is None or not _measured(size) or size < 0:
        return None
    return {"photo": photo, "when": when, "box": box, "size": float(size)}


def _seconds(value: Any) -> float | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    # Catalog capture times carry no zone; reading every one as UTC keeps the
    # differences between them exact across a daylight-saving change.
    return (value.replace(tzinfo=None) - datetime(1970, 1, 1)).total_seconds()


def _box(value: Any) -> tuple[float, float, float, float] | None:
    if not isinstance(value, Mapping):
        return None
    sides = [value.get(key) for key in ("x", "y", "w", "h")]
    if not all(_measured(side) for side in sides) or sides[2] <= 0 or sides[3] <= 0:
        return None
    return (float(sides[0]), float(sides[1]), float(sides[2]), float(sides[3]))


def _iou(a: tuple[float, float, float, float], b: tuple[float, float, float, float]) -> float:
    width = min(a[0] + a[2], b[0] + b[2]) - max(a[0], b[0])
    height = min(a[1] + a[3], b[1] + b[3]) - max(a[1], b[1])
    if width <= 0 or height <= 0:
        return 0.0
    overlap = width * height
    return overlap / (a[2] * a[3] + b[2] * b[3] - overlap)


def _message(ratio: float, neighbors: int) -> str:
    percent = round(ratio * 100)
    share = f"{percent}%" if percent >= 1 else "under 1%"
    return (
        f"Not ranked: the subject mask is {share} the size of the masks in the "
        f"{neighbors} neighboring frames, so it probably covers only part of the animal."
    )
