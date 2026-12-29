"""What a suggested edit may trust about a photo's subject, and how it frames it.

A suggestion is fitted and framed on the animal Vireo located. Both go wrong
when that region is not the animal (a leaf the detector boxed, a branch), so
``decide_subject`` first says whether to trust it, and the suggestion meters
the whole frame and keeps the full frame when it does not. ``propose_crop``
then frames the trusted region, and gives the crop up when it would cut an
animal, leave too few pixels or barely change the photo. Every refusal comes
back as a sentence the review dialog shows.

Boxes and crops are fractions of the upright, unedited frame, as in
``subject_framing``. Pure: no database, config or I/O.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any

from focus_point import FocusArea, FocusMatch
from retained_regions import is_kept
from species_memberships import detector_covers_frame, subject_spans_frame
from species_presence import CO_SUBJECT_AREA_RATIO, FRAME_EDGE_MARGIN
from subject_framing import frame_subject

#: Bump when a rule here changes what is proposed for the same catalog
#: values, so stored proposals are computed again.
RULES_VERSION = 3

#: Padding around the framed region, as a fraction of its size on each side.
MARGIN = 0.35
#: Padding when the subject's mask reaches past its detector box: the box
#: missed part of the animal (a tail), so the mask may have missed more.
WIDE_MARGIN = 0.5
#: The same two paddings for a crop published without review.
PUBLICATION_MARGIN = 0.55
PUBLICATION_WIDE_MARGIN = 0.75
#: Padding a published crop needs on a side where it ends at the edge of the
#: photo: there is nothing more to show there, so the crop took nothing away.
EDGE_MARGIN = 0.2
#: Padding around another animal a published crop is widened to hold.
NEIGHBOR_MARGIN = 0.1
#: A detection this sure is an animal even when no classifier has read it.
SURE_REGION = 0.5
#: How far past the box, as a fraction of the frame, the mask must reach.
MASK_PAST_BOX = 0.002
#: A region covering this share of the frame leaves nothing to frame or to
#: meter apart from the frame itself.
NEAR_FULL_FRAME = 0.85
#: A crop keeping more of the frame than this barely changes the photo.
MAX_CROP_AREA = 0.9
#: The fewest pixels a suggested crop may leave on its long side.
MIN_CROP_LONG_EDGE = 2000

#: ISO above which a suggestion adds camera-mode noise reduction, and how much.
NOISE_REDUCTION_STEPS = ((6400, 40), (800, 30))

NOTE_NO_SUBJECT = "No subject located."
NOTE_UNCERTAIN = "Subject location uncertain, so the full frame was kept."
NOTE_FAR_FROM_FOCUS = (
    "The detected region is faint and away from the camera's focus point, so the full frame was kept."
)
NOTE_WRONG_ANIMAL = "Kept the full frame because the region may be the wrong animal."
NOTE_SEVERAL_SPECIES = "Kept the full frame because the photo has more than one species."
NOTE_FILLS_FRAME = "The detected region covers nearly the whole photo."
NOTE_NO_FIT = "Could not fit the detected region."
NOTE_ROOM = "Kept the full frame to leave room around the animals."
NOTE_SMALL = "Crop would leave fewer than 2,000 pixels on the long side."
NOTE_BARELY = "Framing would barely change."

Box = dict[str, float]


@dataclass(frozen=True)
class Evidence:
    """What the catalog says about a photo's subject.

    ``regions`` are the retained animal regions, the primary first, each with
    ``id`` and its box. ``primary_chosen`` is true when the reviewer picked
    the primary. ``background_like`` holds the ids of regions whose classifier
    run matched background as well as any species. ``far_from_focus`` is the
    primary's ``faint_and_off_focus``. The two classes are read only for a
    photo with exactly one species.
    """

    regions: tuple[dict[str, Any], ...] = ()
    primary_chosen: bool = False
    background_like: frozenset[int] = frozenset()
    nested_focus: bool = False
    far_from_focus: bool = False
    species_count: int = 0
    confirmed_class: str | None = None
    predicted_class: str | None = None


@dataclass(frozen=True)
class SubjectPlan:
    """The region a suggestion frames and whether it meters on it.

    ``box`` is None when the full frame is kept, with ``note`` saying why.
    ``single`` is true when the region is one trusted animal, the only case
    in which tone is metered on the subject.
    """

    box: Box | None = None
    single: bool = False
    note: str | None = None
    primary: dict[str, Any] | None = None


def box_of(region: dict[str, Any]) -> Box:
    return {key: float(region["box_" + key]) for key in "xywh"}


def faint_and_off_focus(region: dict[str, Any], focus: FocusArea | None) -> bool:
    """True when the detector was unsure of a region the camera did not focus near.

    A faint detection can be a blurred wall or a patch of leaves while the
    animal goes undetected. The photographer's focus point is the evidence
    against it: cropping to such a region can cut the real animal out of the
    photo. The classifier is no help, since it names a species for any patch.
    """
    return (
        focus is not None and (region.get("detector_confidence") or 0) < SURE_REGION
        and focus.match(box_of(region)) == FocusMatch.NONE
    )


def _area(box: Box) -> float:
    return box["w"] * box["h"]


def _touches_frame_edge(box: Box) -> bool:
    return (
        box["x"] <= FRAME_EDGE_MARGIN or box["y"] <= FRAME_EDGE_MARGIN
        or box["x"] + box["w"] >= 1.0 - FRAME_EDGE_MARGIN
        or box["y"] + box["h"] >= 1.0 - FRAME_EDGE_MARGIN
    )


def union(boxes: list[Box]) -> Box:
    left = min(box["x"] for box in boxes)
    top = min(box["y"] for box in boxes)
    right = max(box["x"] + box["w"] for box in boxes)
    bottom = max(box["y"] + box["h"] for box in boxes)
    return {"x": left, "y": top, "w": right - left, "h": bottom - top}


def _same_class(first: str | None, second: str | None) -> bool:
    return bool(first and second) and str(first).casefold() == str(second).casefold()


def suggestion_evidence(evidence: Evidence) -> Evidence:
    """Keep secondary scene detections out of the proposed framing.

    The primary still has to pass the usual trust checks. Protect explicit
    keeps, reviewer regions and any box that spans just one dimension.
    """
    regions = evidence.regions
    if len(regions) < 2 or subject_spans_frame(regions[0]):
        return evidence
    others = (r for r in regions[1:] if not detector_covers_frame(r) or is_kept(r))
    return replace(evidence, regions=(regions[0], *others))


def _co_subjects(evidence: Evidence) -> list[Box]:
    """The primary's box and every other animal sharing the photo with it.

    The same test ``species_presence`` applies to species, applied to
    regions: another animal at least ``CO_SUBJECT_AREA_RATIO`` of the
    primary's area, unless the frame cuts it off while the primary is whole.
    """
    primary = box_of(evidence.regions[0])
    group = [primary]
    floor = CO_SUBJECT_AREA_RATIO * _area(primary)
    primary_whole = not _touches_frame_edge(primary)
    for region in evidence.regions[1:]:
        box = box_of(region)
        if region["id"] in evidence.background_like or _area(box) < floor:
            continue
        if primary_whole and _touches_frame_edge(box):
            continue
        group.append(box)
    return group


def _wrong_animal(evidence: Evidence, publication: bool) -> bool:
    """True when the region may not be the photo's one confirmed species.

    A region no classifier gave a class has nothing against it. A suggestion
    still says so for the reviewer to judge; publication, which nobody
    reviews photo by photo, goes by how sure the detector is.
    """
    if evidence.species_count != 1 or _same_class(evidence.confirmed_class, evidence.predicted_class):
        return False
    sure = (evidence.regions[0].get("detector_confidence") or 0) >= SURE_REGION
    return not (publication and evidence.predicted_class is None and sure)


def decide_subject(evidence: Evidence, *, publication: bool = False) -> SubjectPlan:
    """Whether to trust the located subject, and the region to frame."""
    if not evidence.regions:
        return SubjectPlan(note=NOTE_NO_SUBJECT)
    primary = evidence.regions[0]
    if not evidence.primary_chosen:
        if primary["id"] in evidence.background_like or evidence.nested_focus:
            return SubjectPlan(note=NOTE_UNCERTAIN, primary=primary)
        if evidence.far_from_focus:
            return SubjectPlan(note=NOTE_FAR_FROM_FOCUS, primary=primary)
        if _wrong_animal(evidence, publication):
            return SubjectPlan(note=NOTE_WRONG_ANIMAL, primary=primary)
    if evidence.species_count > 1:
        return SubjectPlan(note=NOTE_SEVERAL_SPECIES, primary=primary)
    group = _co_subjects(evidence)
    box = union(group)
    if _area(box) >= NEAR_FULL_FRAME:
        return SubjectPlan(note=NOTE_FILLS_FRAME, primary=primary)
    return SubjectPlan(box=box, single=len(group) == 1, primary=primary)


def _reaches_past(inner: Box, outer: Box) -> bool:
    """True when ``inner`` extends beyond ``outer`` on any side."""
    return (
        inner["x"] < outer["x"] - MASK_PAST_BOX or inner["y"] < outer["y"] - MASK_PAST_BOX
        or inner["x"] + inner["w"] > outer["x"] + outer["w"] + MASK_PAST_BOX
        or inner["y"] + inner["h"] > outer["y"] + outer["h"] + MASK_PAST_BOX
    )


def _cuts_through(crop: Box, box: Box) -> bool:
    """True when a crop edge passes through ``box``: part inside, part outside."""
    overlap_w = min(crop["x"] + crop["w"], box["x"] + box["w"]) - max(crop["x"], box["x"])
    overlap_h = min(crop["y"] + crop["h"], box["y"] + box["h"]) - max(crop["y"], box["y"])
    if overlap_w <= 1e-6 or overlap_h <= 1e-6:
        return False
    return overlap_w < box["w"] - 1e-6 or overlap_h < box["h"] - 1e-6


def _has_room(box: Box, crop: Box, padding: float) -> bool:
    """Whether ``box`` keeps ``padding`` of its size on every side of ``crop``.

    A side where the crop ends with the photo needs only ``EDGE_MARGIN``.
    """
    for start, size in (("x", "w"), ("y", "h")):
        end = crop[start] + crop[size]
        gaps = ((box[start] - crop[start], crop[start] <= 1e-5),
                (end - box[start] - box[size], end >= 1 - 1e-5))
        if any(gap < (EDGE_MARGIN if at_edge else padding) * box[size] - 1e-5 for gap, at_edge in gaps):
            return False
    return True


def _padded(box: Box, margin: float) -> Box:
    """``box`` with ``margin`` of its size on each side, inside the photo."""
    left, top = max(0.0, box["x"] - margin * box["w"]), max(0.0, box["y"] - margin * box["h"])
    right = min(1.0, box["x"] + (1 + margin) * box["w"])
    bottom = min(1.0, box["y"] + (1 + margin) * box["h"])
    return {"x": left, "y": top, "w": right - left, "h": bottom - top}


def _publication_framing(
    box: Box, regions: tuple[dict[str, Any], ...], frame: tuple[int, int], padding: float,
) -> tuple[dict[str, Any] | None, str | None]:
    """The unattended crop around ``box``, or why the full frame is kept.

    It keeps the photo's own shape and extra room on both axes, because a tall
    detection can miss a long diagonal tail. A crop that would cut through
    another animal grows to hold that animal.
    """
    # Widen a tight proposal on a distant animal to retain enough source
    # pixels. At the original aspect, the larger fractional span determines
    # the crop's fraction on both axes.
    span = max(box["w"], box["h"])
    if span <= 0 or max(frame) <= 0:
        return None, NOTE_NO_FIT
    minimum = MIN_CROP_LONG_EDGE / max(frame)
    framing = frame_subject(box, frame, max(padding, (minimum / span - 1) / 2), aspect=frame)
    if framing["subject_cut"]:
        return None, NOTE_NO_FIT
    others = [box_of(region) for region in regions]
    for _ in others:
        cut = [other for other in others if _cuts_through(framing["crop"], other)]
        if not cut:
            break
        wider = union([framing["crop"], *(_padded(other, NEIGHBOR_MARGIN) for other in cut)])
        framing = frame_subject(wider, frame, 0, aspect=frame)
    if not _has_room(box, framing["crop"], padding):
        return None, NOTE_ROOM
    return framing, None


def propose_crop(
    plan: SubjectPlan, regions: tuple[dict[str, Any], ...], frame: tuple[int, int],
    mask_bounds: tuple[float, float, float, float] | None = None,
    *, publication: bool = False,
) -> tuple[dict[str, Any] | None, str | None]:
    """``(framing, None)`` for a crop worth suggesting, else ``(None, reason)``.

    ``framing`` is ``subject_framing.frame_subject``'s result. ``mask_bounds``
    is the trusted single subject's mask as ``(x0, y0, x1, y1)`` fractions,
    None when it has no usable mask. A plan without a box has already said
    why the full frame is kept, so it returns ``(None, None)``.
    """
    if plan.box is None:
        return None, None
    box, margin = plan.box, MARGIN
    if plan.single and mask_bounds is not None:
        x0, y0, x1, y1 = mask_bounds
        mask_box = {"x": x0, "y": y0, "w": x1 - x0, "h": y1 - y0}
        if _reaches_past(mask_box, box):
            box, margin = union([box, mask_box]), WIDE_MARGIN
    try:
        if publication:
            padding = PUBLICATION_WIDE_MARGIN if margin == WIDE_MARGIN else PUBLICATION_MARGIN
            framing, note = _publication_framing(box, regions, frame, padding)
            if framing is None:
                return None, note
        else:
            framing = frame_subject(box, frame, margin)
    except ValueError:
        return None, NOTE_NO_FIT
    if framing["subject_cut"]:
        return None, NOTE_NO_FIT
    crop = framing["crop"]
    if not publication and margin == WIDE_MARGIN and framing["margin_reduced"]:
        return None, NOTE_ROOM
    if any(_cuts_through(crop, box_of(region)) for region in regions):
        return None, NOTE_ROOM
    if max(framing["output_pixels"]) < MIN_CROP_LONG_EDGE:
        return None, NOTE_SMALL
    if _area(crop) > MAX_CROP_AREA:
        return None, NOTE_BARELY
    return framing, None


def noise_reduction_for(iso: float | None) -> int:
    """The camera-mode noise reduction amount for a photo's ISO, 0 for none."""
    if not iso:
        return 0
    return next((amount for above, amount in NOISE_REDUCTION_STEPS if iso > above), 0)


_MINUS = "\u2212"
_LABELS = (
    ("exposure", "Exposure"), ("highlights", "highlights"), ("shadows", "shadows"),
    ("contrast", "contrast"), ("whites", "whites"), ("blacks", "blacks"),
    ("vibrance", "vibrance"), ("saturation", "saturation"),
    ("dehaze", "dehaze"), ("defringe_purple", "purple defringe"),
    ("noise_reduction", "noise reduction"),
)


def describe_adjustments(adjustments: dict[str, Any]) -> str:
    """The settings as one line: ``Exposure −0.7 EV, highlights −70``."""
    parts = []
    for key, label in _LABELS:
        value = adjustments.get(key)
        if not value:
            continue
        if key == "exposure":
            text = f"{value:+.2f}".rstrip("0").rstrip(".") + " EV"
        elif key == "noise_reduction":
            text = f"{value:g}"
        else:
            text = f"{value:+g}"
        parts.append(f"{label} {text.replace('-', _MINUS)}")
    line = ", ".join(parts)
    return line[:1].upper() + line[1:]
