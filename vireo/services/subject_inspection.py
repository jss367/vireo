"""Read-only diagnostics for a quality group. Never change grouping, scores or detections."""
from __future__ import annotations

from typing import TYPE_CHECKING

import cv2
import numpy as np
from subject_checks import inspect_subjects

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict


def add_checks(db: Database, frames: list[JsonDict], groups: list[JsonDict], group: JsonDict,
               subjects: dict[int, list[JsonDict]]) -> None:
    """Borrow geometry only from the immediate scoped neighbors across burst boundaries."""
    index = group["number"] - 1
    ids = [f["id"] for f in frames]
    context = {}
    for delta in (-1, 1):
        if 0 <= index + delta < len(groups):
            other = groups[index + delta]
            if (other["encounter"] == group["encounter"] and not other["partial"]
                    and other["grouped"] and not other["offline_ids"]):
                context[delta] = other["photo_ids"][-1 if delta < 0 else 0]
    rows = db.photos.review_rows([*ids, *context.values()])
    extended = list(frames)
    for side, pid in context.items():
        extended.insert(0 if side < 0 else len(extended), {"id": pid, "regions": subjects.get(pid, [])})
    for f in extended:
        f["timestamp"] = rows[f["id"]]["timestamp"]
    checks = {c["photo_id"]: c for c in inspect_subjects(extended)}
    for frame in frames:
        check = checks[frame["id"]]
        frame["subject_check"] = check
        boxes = {r["id"]: r for r in frame["regions"]}
        box = boxes.get(check["measured_id"])
        if box:
            for candidate in check["alternatives"]:
                upper = boxes[candidate["detection_id"]]
                if (upper["x"] <= box["x"] + box["w"]/2 <= upper["x"] + upper["w"]
                        and upper["y"] + upper["h"] <= box["y"] + .1 * box["h"]
                        and box["y"] - upper["y"] < 2 * upper["h"]):
                    candidate["aligned_above"] = True
        if len(frame["regions"]) > 1:
            check["warnings"].append("multiple_animals")
        if frame.get("selection_eligible") is False and (frame.get("analysis") or {}).get("eligible"):
            check["warnings"].append("comparison_excluded")


def reflection_candidate(gray: np.ndarray, frame: JsonDict) -> int | None:
    """Look for a textured, vertically inverted patch inside a separate upper detection.

    Limit the search to the measured region and a short vertical strip. A match
    warrants a second look, never an assignment or a suppression.
    """
    owner = (frame.get("evidence_owner") or {}).get("detection_id")
    regions = frame["regions"]
    lower = next((r for r in regions if r["id"] == owner), None)
    if not lower or len(regions) < 2:
        return None
    height, width = gray.shape
    x, y = round(lower["x"]*width), round(lower["y"]*height)
    w, h = round(lower["w"]*width), round(lower["h"]*height)
    if min(w, h) < 12 or y < h or w > width/2:
        return None
    tile = gray[y:y+h, x:x+w]
    if tile.shape != (h, w) or tile.std() < 10:
        return None
    left = max(0, x-w//3)
    top = max(0, y-4*h)
    search = gray[top:y, left:x+w+w//3]
    mirrored = cv2.matchTemplate(search, cv2.flip(tile, 0), cv2.TM_CCOEFF_NORMED)
    _, score, _, (dx, dy) = cv2.minMaxLoc(mirrored)
    if score < .65:
        return None
    upright = cv2.matchTemplate(search, tile, cv2.TM_CCOEFF_NORMED)
    if score - float(upright.max()) < .12:
        return None
    cx, cy = (left + dx + w/2)/width, (top + dy + h/2)/height
    for box in regions:
        if (box is not lower and box["y"] + box["h"]/2 < lower["y"]
                and box["w"] * box["h"] < .5 and box["x"] <= cx <= box["x"] + box["w"]
                and box["y"] <= cy <= box["y"] + box["h"]):
            return box["id"]
    return None
