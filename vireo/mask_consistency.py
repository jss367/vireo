"""Find frames whose subject disagrees with the same subject in neighboring frames.

Two checks, both made from the frames shot around a photo and neither reading
the mask file.

``flag_small_masks``: segmentation sometimes returns a fragment of the
animal: a patch on the head, speckle along a branch, one wing. Every
measurement of such a mask is present, so readiness passes, and a fragment
often measures sharper than a whole body, so it leads its burst. Frames shot
within a few seconds whose subject boxes overlap show the same animal at about
the same size, so their masks say how large this one should be.

``flag_displaced_subjects``: the detector sometimes scores a leaf, a patch of
lichen or a second animal above the animal the burst is of, or labels that
animal a person, and for one frame the subject is somewhere else. That frame's
measurements are complete and describe the wrong thing. It is marked only
when the frames just before and after it agree on a place its own subject
does not touch, more of the frames around it have the subject there than
where this frame has it, and the detector stored a region at that place in
this frame too that is not an animal subject: labeled a person or a vehicle,
or below the confidence floor. That region tells the frame from an animal
that moved, which leaves nothing behind. Where the place holds an animal
subject in this frame, the picture has two animals and this frame's subject
is the other one; the burst's ``multiple_subjects`` reason covers that.
"""

import statistics
from collections import ChainMap
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from subject_readiness import (
    MASK_OUTLIER_FIELD,
    SUBJECT_DISPLACED_FIELD,
    _measured,
    subject_analysis_readiness,
)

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
# The frames before and after a displaced subject are at most this far apart.
# At burst rates a perched or standing animal has not left its place between
# them, so a frame in between with its subject elsewhere did not follow it.
BRACKET_SECONDS = 0.5
# At least this many more of the frames within NEIGHBOR_SECONDS have the
# subject where the bracketing frames have it than where this frame has it.
# Without a majority the frames around it may be the wrong ones.
MIN_DISPLACED_MAJORITY = 2
#: The photo key holding the regions the detector stored for the frame that
#: are not animal subjects (``x``, ``y``, ``w``, ``h``, ``category``,
#: ``confidence``). The feature loader sets it on the photos
#: ``displaced_subject_candidates`` returns and on no others; a frame without
#: it is never marked.
NON_SUBJECT_REGIONS_FIELD = "non_subject_regions"
# Neither mark may hide a frame from the displaced-subject comparison: a
# fragment mask still says where the detector put the subject.
_UNMARKED = {MASK_OUTLIER_FIELD: None, SUBJECT_DISPLACED_FIELD: None}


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


def displaced_subject_candidates(photos: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The photos ``flag_displaced_subjects`` could mark, given their regions.

    A candidate's subject box shares no area with two frames around it that
    agree with each other. Any subset of ``photos`` has a subset of these
    candidates, so regions loaded for them cover every later comparison of
    fewer photos (one encounter, one burst).
    """
    frames = _ordered_frames(photos)
    return [frame["photo"] for index, frame in enumerate(frames) if _bracket(frames, index)]


def flag_displaced_subjects(photos: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Mark the photos whose subject is not where their neighbors' is and return them.

    Frames join the comparison as in ``flag_small_masks``, and a mask the
    reviewer accepted is never marked. Every mark from an earlier call is
    cleared first. Call it before ``flag_small_masks``: a marked photo's mask
    is of something else and must not size its neighbors' masks.
    """
    for photo in photos:
        photo.pop(SUBJECT_DISPLACED_FIELD, None)
    frames = _ordered_frames(photos)
    flagged = []
    for index, frame in enumerate(frames):
        photo = frame["photo"]
        regions = photo.get(NON_SUBJECT_REGIONS_FIELD)
        if not regions or photo.get("subject_mask_reviewed"):
            continue
        bracket = _bracket(frames, index)
        if bracket is None:
            continue
        twin = _region_at(regions, bracket)
        if twin is None:
            continue
        here, there = _votes(frames, index, bracket[0]["box"])
        if there - here >= MIN_DISPLACED_MAJORITY:
            flagged.append((photo, twin, here, there))
    for photo, twin, here, there in flagged:
        photo[SUBJECT_DISPLACED_FIELD] = {
            "neighbors": there,
            "agreeing": here,
            "neighbor_region": twin,
            "message": _displaced_message(there, twin),
        }
    return [photo for photo, _, _, _ in flagged]


def _ordered_frames(photos: list[dict[str, Any]]) -> list[dict[str, Any]]:
    frames = (_frame(ChainMap(_UNMARKED, photo)) for photo in photos)
    paired = [dict(frame, photo=photo) for frame, photo in zip(frames, photos, strict=True) if frame]
    return sorted(paired, key=lambda frame: (frame["when"], frame["photo"].get("id") or 0))


def _bracket(frames: list[dict[str, Any]], index: int) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """The nearest earlier and later frames that agree on a place this frame's box misses."""
    box = frames[index]["box"]
    for before in range(index - 1, -1, -1):
        earlier = frames[before]
        if frames[index]["when"] - earlier["when"] > BRACKET_SECONDS:
            break
        if _iou(box, earlier["box"]) > 0:
            continue
        for after in range(index + 1, len(frames)):
            later = frames[after]
            if later["when"] - earlier["when"] > BRACKET_SECONDS:
                break
            if _iou(box, later["box"]) == 0 and _iou(earlier["box"], later["box"]) >= MIN_BOX_IOU:
                return earlier, later
    return None


def _region_at(regions: Any, bracket: tuple[dict[str, Any], dict[str, Any]]) -> dict[str, Any] | None:
    """The frame's non-subject region lying where a bracketing frame has its subject."""
    best, best_overlap = None, MIN_BOX_IOU
    for region in regions if isinstance(regions, list) else ():
        box = _box(region)
        if box is None:
            continue
        overlap = max(_iou(box, neighbor["box"]) for neighbor in bracket)
        if overlap >= best_overlap:
            best, best_overlap = region, overlap
    if best is None:
        return None
    return {key: best.get(key) for key in ("x", "y", "w", "h", "category", "confidence")}


def _votes(frames: list[dict[str, Any]], index: int, there: tuple[float, float, float, float]) -> tuple[int, int]:
    """How many frames within NEIGHBOR_SECONDS have the subject here, and how many there."""
    frame = frames[index]
    here_count = there_count = 0
    for step in (-1, 1):
        other = index + step
        while 0 <= other < len(frames) and abs(frames[other]["when"] - frame["when"]) <= NEIGHBOR_SECONDS:
            neighbor = frames[other]["box"]
            if _iou(frame["box"], neighbor) >= MIN_BOX_IOU:
                here_count += 1
            elif _iou(there, neighbor) >= MIN_BOX_IOU:
                there_count += 1
            other += step
    return here_count, there_count


def _frame(photo: Mapping[str, Any]) -> dict[str, Any] | None:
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


def _displaced_message(neighbors: int, region: Mapping[str, Any]) -> str:
    category = region.get("category")
    found = (f"labeled that region a {category}" if category in ("person", "vehicle")
             else "found only a faint region there")
    return (
        f"Not ranked: the {neighbors} frames around this one have the subject in another "
        f"part of the picture. In this frame the detector {found}, so the measurements "
        "here probably describe something else."
    )
