"""Whole-animal boxes for subjects larger than the detector's retry crops.

MegaDetector scores a perched bird close to the lens poorly as a whole:
backlit kiskadees and thrushes in full view come back at 0.00 to 0.20, often
labeled "person".  The focus crops and tiles in ``detector`` see the same bird
confidently (0.5 to 0.9), but only part of it: the crop is smaller than the
bird, so the box runs into the crop's edge, and the seam filter rightly drops a
box an internal crop edge cuts.  Every confident view of the bird is then lost.

This module pairs the two kinds of evidence.  A confident proposal cut by a
crop edge is a *seed*: it says an animal is there, and its uncut edges are
real edges of that animal.  An uncut proposal from any window, however weak,
is an *extent*: a box the detector drew around something whole.  An extent
that covers the seed, agrees with each uncut edge of the seed, and is supported
by the most windows becomes the animal's box, with the seed's category and
confidence.  An extent never creates a detection on its own, so a frame with
no confident proposal anywhere gains nothing.

Pure geometry on normalized ``{"x", "y", "w", "h"}`` boxes; no model or I/O.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

# The confidence at which a cut proposal counts as an animal being present.
SEED_CONFIDENCE = 0.50
# An extent must cover this share of the seed's area.
SEED_COVERAGE = 0.5
# An uncut seed edge is a real edge of the animal: the extent's edge must lie
# within this share of the seed's size of it.
EDGE_TOLERANCE = 0.25
# A cut edge only says the box reached the crop edge.  The detector often
# stretches such a box to the edge past the animal, so the extent may end
# inside the seed by up to this share of the seed's size, or anywhere beyond.
CUT_EDGE_SLACK = 0.5
# Boxes wider than this share of the frame are scenery, not a perched animal.
MAX_SUBJECT_AREA = 0.5
# Extents from different windows at this IoU count as the same outline.
SUPPORT_IOU = 0.6
# The second look around a seed: cut sides grow by this many seed sizes so the
# whole animal fits, uncut sides keep a margin of ``REFINE_PADDING`` sizes.
REFINE_GROWTH = 2.0
REFINE_PADDING = 0.25
MAX_REFINED_SEEDS = 3

Box = dict[str, float]
Detection = dict[str, Any]
Window = tuple[int, int, int, int]
_SIDES = ("left", "top", "right", "bottom")


@dataclass(frozen=True)
class Seed:
    """A confident proposal cut by a crop edge, mapped to the full frame."""

    detection: Detection
    cut: frozenset[str]


@dataclass(frozen=True)
class Extent:
    """An uncut proposal, with the window that produced it."""

    detection: Detection
    window: int


def cut_sides(box: Box, window: Window, width: int, height: int, margin: float) -> frozenset[str]:
    """Sides of a crop-relative ``box`` that an internal crop edge cuts.

    Edges of the crop that are also edges of the frame cut nothing.
    """
    left, top, right, bottom = window
    x1 = float(box["x"])
    y1 = float(box["y"])
    x2 = x1 + float(box["w"])
    y2 = y1 + float(box["h"])
    return frozenset(
        side for side, cut in (
            ("left", left > 0 and x1 <= margin),
            ("top", top > 0 and y1 <= margin),
            ("right", right < width and x2 >= 1.0 - margin),
            ("bottom", bottom < height and y2 >= 1.0 - margin),
        ) if cut
    )


def usable_seed(cut: frozenset[str]) -> bool:
    """Whether a cut box keeps enough real edges to place the animal.

    A box cut on all four sides is the whole crop and says nothing about
    where the animal is.  Two opposite cuts leave no real edge on that axis.
    Three cuts leave one real edge, which is the usual focus-crop view: the
    head and shoulders with the crop's sides and bottom cutting the body.
    """
    if not cut or len(cut) == 4:
        return False
    if len(cut) == 2:
        return not ({"left", "right"} <= cut or {"top", "bottom"} <= cut)
    return True


def _edges(box: Box) -> tuple[float, float, float, float]:
    return box["x"], box["y"], box["x"] + box["w"], box["y"] + box["h"]


def coverage(inner: Box, outer: Box) -> float:
    """Share of ``inner``'s area that ``outer`` covers."""
    ix1, iy1, ix2, iy2 = _edges(inner)
    ox1, oy1, ox2, oy2 = _edges(outer)
    overlap = max(0.0, min(ix2, ox2) - max(ix1, ox1)) * max(0.0, min(iy2, oy2) - max(iy1, oy1))
    area = (ix2 - ix1) * (iy2 - iy1)
    return overlap / area if area > 0 else 0.0


def iou(first: Box, second: Box) -> float:
    """Intersection over union of two boxes."""
    ax1, ay1, ax2, ay2 = _edges(first)
    bx1, by1, bx2, by2 = _edges(second)
    overlap = max(0.0, min(ax2, bx2) - max(ax1, bx1)) * max(0.0, min(ay2, by2) - max(ay1, by1))
    union = first["w"] * first["h"] + second["w"] * second["h"] - overlap
    return overlap / union if union > 0 else 0.0


def fits(seed: Seed, extent: Box) -> bool:
    """Whether ``extent`` can be the whole animal the seed saw part of."""
    seed_box = seed.detection["box"]
    if extent["w"] * extent["h"] > MAX_SUBJECT_AREA:
        return False
    if coverage(seed_box, extent) < SEED_COVERAGE:
        return False
    seed_edges = dict(zip(_SIDES, _edges(seed_box), strict=True))
    extent_edges = dict(zip(_SIDES, _edges(extent), strict=True))
    continues = False
    for side in _SIDES:
        size = seed_box["w"] if side in ("left", "right") else seed_box["h"]
        outward = -1.0 if side in ("left", "top") else 1.0
        reach = (extent_edges[side] - seed_edges[side]) * outward
        if side in seed.cut:
            if reach < -CUT_EDGE_SLACK * size:
                return False
            continues = continues or reach >= EDGE_TOLERANCE * size
        elif abs(reach) > EDGE_TOLERANCE * size:
            return False
    # The animal runs past the crop on at least one cut side; an extent that
    # stops at every cut edge is a part of it (the head alone), not the whole.
    return continues


def refine_window(seed: Seed, width: int, height: int) -> Window:
    """A pixel window around ``seed`` grown past its cut sides."""
    box = seed.detection["box"]
    x1, y1, x2, y2 = _edges(box)

    def grow(side: str) -> float:
        return REFINE_GROWTH if side in seed.cut else REFINE_PADDING

    left = max(0.0, x1 - grow("left") * box["w"])
    top = max(0.0, y1 - grow("top") * box["h"])
    right = min(1.0, x2 + grow("right") * box["w"])
    bottom = min(1.0, y2 + grow("bottom") * box["h"])
    window = (round(left * width), round(top * height), round(right * width), round(bottom * height))
    if window[2] <= window[0] or window[3] <= window[1]:
        return (0, 0, width, height)
    return window


def seeds_to_refine(seeds: Iterable[Seed]) -> list[Seed]:
    """The strongest seeds of distinct subjects, at most ``MAX_REFINED_SEEDS``."""
    chosen: list[Seed] = []
    for seed in sorted(seeds, key=lambda s: s.detection["confidence"], reverse=True):
        box = seed.detection["box"]
        if any(coverage(box, other.detection["box"]) >= SEED_COVERAGE for other in chosen):
            continue
        chosen.append(seed)
        if len(chosen) == MAX_REFINED_SEEDS:
            break
    return chosen


def whole_subjects(seeds: Sequence[Seed], extents: Sequence[Extent]) -> list[Detection]:
    """One full-frame detection per seed that an extent completes.

    Among the extents that fit, the outline the most windows drew wins, then
    the one the detector scored highest.  A single window's stray box (a head
    alone, a branch and bird together) rarely reappears in another window,
    while the animal's outline does.
    """
    def support(extent: Extent) -> int:
        box = extent.detection["box"]
        return len({
            other.window for other in extents
            if iou(box, other.detection["box"]) >= SUPPORT_IOU
        })

    found = []
    for seed in sorted(seeds, key=lambda s: s.detection["confidence"], reverse=True):
        candidates = [extent for extent in extents if fits(seed, extent.detection["box"])]
        if not candidates:
            continue
        best = max(candidates, key=lambda e: (support(e), e.detection["confidence"]))
        found.append({
            "box": dict(best.detection["box"]),
            "confidence": float(seed.detection["confidence"]),
            "category": seed.detection.get("category", "animal"),
        })
    return found
