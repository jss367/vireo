"""Use a short gap between two consistent sightings to aim a new detector crop."""

from __future__ import annotations

from typing import TYPE_CHECKING

from background_match import CONFIDENT_DETECTION
from focus_point import FocusArea
from retained_regions import clears_floor, detector_confidence, is_kept
from species_memberships import detector_covers_frame
from weak_detections import RescueSequences, _get, _parse_timestamp

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from classify_job.classify_types import DetectionDict, DetectionMap, PhotoRecord

MODEL = "megadetector-v6-neighbors"
BASE = "megadetector-v6"


def _anchor(regions: list[DetectionDict]) -> FocusArea | None:
    if len(regions) != 1:
        return None
    d = regions[0]
    if (d.get("detector_model") != BASE or d["category"] != "animal" or is_kept(d)
            or detector_confidence(d) < CONFIDENT_DETECTION):
        return None
    w, h = d["box_w"], d["box_h"]
    if not (min(w, h) > 0 and max(w, h) <= 0.4):
        return None
    return FocusArea(d["box_x"] + w / 2, d["box_y"] + h / 2, w, h)


def agrees(a: FocusArea, b: FocusArea) -> bool:
    """Both size and position must agree, even for a very small subject."""
    return all(
        max(s, t) <= 2 * min(s, t) and abs(x - y) <= max(.025, (s + t) / 2)
        for x, y, s, t in ((a.x, b.x, a.width, b.width), (a.y, b.y, a.height, b.height))
    )


def search_windows(
    photos: Sequence[PhotoRecord], detections: DetectionMap, floor: float, max_gap: float,
) -> Iterator[tuple[PhotoRecord, FocusArea]]:
    """Only bridge one to three missed frames. Never use a recovery as an anchor."""
    sequences = RescueSequences(photos, max_gap=min(max_gap, .5))
    for sequence in sequences.sequences:
        left = None
        start = 0
        for index, photo in enumerate(sequence):
            pid = photo["id"]
            regions = [
                d for d in detections.get(pid, []) if d.get("detector_model") != "full-image"
                and (is_kept(d) or (clears_floor(d, floor) and not detector_covers_frame(d)))
            ]
            if pid in detections and not regions:
                continue
            right = _anchor(regions)
            if left and right and 1 < index - start <= 4 and agrees(left, right):
                between = sequence[start:index + 1]
                seconds = (_parse_timestamp(photo["timestamp"]) - _parse_timestamp(between[0]["timestamp"])).total_seconds()
                if seconds <= 1 and len({_get(p, "camera_model") for p in between}) == 1:
                    for n, target in enumerate(between[1:-1], 1):
                        fraction = n / (index - start)
                        yield target, FocusArea(*(a + fraction * (b - a) for a, b in zip(left, right, strict=True)))
            start, left = index, right
