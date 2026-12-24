"""Advisory comparisons of the measured region with other animal detections.

Overlap measures persistence, never identity. In a pan or flock even a
persistent box can contain a different bird. Never replace a measurement.
"""
from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from clipped_subjects import iou

if TYPE_CHECKING:
    from services.service_types import JsonDict


def _near(a: JsonDict, b: JsonDict) -> bool:
    try:
        elapsed = datetime.fromisoformat(b["timestamp"]) - datetime.fromisoformat(a["timestamp"])
    except (KeyError, TypeError, ValueError):
        return False
    return 0 <= elapsed.total_seconds() <= .8


def _support(box: JsonDict, neighbors: list[JsonDict]) -> float:
    return min(max((iou(box, r) for r in f["regions"]), default=0.) for f in neighbors)


def inspect_subjects(frames: list[JsonDict]) -> list[JsonDict]:
    """One ordered encounter of upright, normalized animal boxes at the review floor."""
    checks = []
    for index, frame in enumerate(frames):
        owner = (frame.get("evidence_owner") or {}).get("detection_id")
        box = next((r for r in frame["regions"] if r["id"] == owner), None)
        warnings: list[str] = []
        alternatives = []
        check = {"photo_id": frame["id"], "measured_id": owner, "warnings": warnings,
                 "alternatives": alternatives, "support": None}
        checks.append(check)
        if not box:
            warnings.append("owner_unavailable")
            continue
        area = box["w"] * box["h"]
        if area > .85:
            warnings.append("nearly_full_frame")
        if area < .0001:
            warnings.append("tiny_region")
        if not 0 < index < len(frames) - 1:
            continue
        left, right = frames[index - 1], frames[index + 1]
        if not (_near(left, frame) and _near(frame, right) and left["regions"] and right["regions"]):
            continue
        support = _support(box, [left, right])
        check["support"] = round(support, 4)
        if support >= .25 and not warnings:
            continue
        for r in frame["regions"]:
            if r is box or r["w"] * r["h"] > .85 or r["w"] * r["h"] < .0001:
                continue
            overlap = _support(r, [left, right])
            if overlap >= .6 and overlap >= support + .3:
                alternatives.append({"detection_id": r["id"], "support": round(overlap, 4),
                                     "confidence": r.get("confidence")})
        alternatives.sort(key=lambda r: (r["support"], r["confidence"] or 0), reverse=True)
        if alternatives:
            warnings.append("stronger_continuity")
    return checks
