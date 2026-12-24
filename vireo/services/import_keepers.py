"""Rank inspection alternatives without collapsing a burst into a single winner."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

from scoring import exposure_score
from services.import_reviews import fingerprint
from subject_readiness import automatic_keep_assessment

if TYPE_CHECKING:
    from services.service_types import JsonDict


RECIPE = "inspection-order-2"


def _number(value: object) -> float:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else 0.


def _eye(frame: JsonDict, region: JsonDict) -> JsonDict | None:
    """Only an eye measured inside this verified animal can refine its focus assessment."""
    visual = region.get("visual") or {}
    v = visual.get("values", {})
    window = v.get("eye_measurement_box")
    if (visual.get("eye_on_mask") is False or not visual.get("generation") or v.get("eye_status") != "measured"
            or _number(v.get("eye_conf")) < .75 or not window or len(window) != 4):
        return None
    x, y, w, h = map(_number, window)
    ex, ey = _number(v.get("eye_x")), _number(v.get("eye_y"))
    if not (region["x"] <= x < ex < x+w <= region["x"] + region["w"]
            and region["y"] <= y < ey < y+h <= region["y"] + region["h"]):
        return None
    pixels = min(w * _number(frame.get("width")), h * _number(frame.get("height")))
    scale = visual.get("scale") or {}
    if (pixels < 24 or min(w*_number(scale.get("width")), h*_number(scale.get("height"))) < 8
            or scale.get("source") != "original"):
        return None
    eye = _number(v.get("eye_tenengrad"))
    background = _number(v.get("bg_tenengrad"))
    subject = _number(v.get("subject_tenengrad"))
    if min(eye, subject) <= 0 or v.get("bg_tenengrad") is None or eye < max(subject * .8, background):
        return None
    return {"native_window_px": int(pixels), "relative_detail": round(eye / subject, 3),
            "focus_url": (f"/photos/{frame['id']}/focus-crop?basis=head&anchor=eye&source=original"
                          f"&detection_id={region['id']}&analysis_key={visual['generation']}")}


def _box(frame: JsonDict) -> JsonDict:
    owner = frame.get("evidence_owner") or {}
    return next((r for r in frame.get("regions", []) if r["id"] == owner.get("detection_id")),
                owner.get("region") or {})


def _components(frame: JsonDict) -> JsonDict:
    focus = frame.get("focus_evidence") or {}
    subject = _number(focus.get("separation_measurement"))
    background = _number(focus.get("background_measurement"))
    area = _number(frame.get("subject_size"))
    box = _box(frame)
    eye = _eye(frame, box)
    return {"detail": math.log1p(max(0., _number(frame.get("subject_detail")))),
            "separation": subject / (subject+background) if subject+background > 0 else .5,
            "exposure": _number(frame.get("exposure")),
            "framing": _number(frame.get("crop_complete")),
            "size": min(1., math.sqrt(max(0., area) * 10)),
            "eye_support": min(1., eye["relative_detail"] / 2) if eye else 0.}


WEIGHTS = {"detail": .55, "separation": .15, "exposure": .1, "framing": .1, "size": .1, "eye_support": .04}


def features(frames: list[JsonDict]) -> dict[int, JsonDict]:
    """Normalize detail within this comparison. Never read flags, stars or reviewer labels."""
    result = {f["id"]: _components(f) for f in frames if f.get("selection_eligible") is True
              and _number(f.get("subject_detail")) > 0}
    if result:
        best = max(r["detail"] for r in result.values())
        for r in result.values():
            r["detail"] = math.exp(r["detail"] - best)
    return result


def _distance(a: JsonDict, b: JsonDict) -> float:
    x, y = _box(a), _box(b)
    if not x or not y:
        return 0.
    ax, ay = x["x"] + x["w"]/2, x["y"] + x["h"]/2
    bx, by = y["x"] + y["w"]/2, y["y"] + y["h"]/2
    shift = math.hypot(ax-bx, ay-by)
    aspect = abs(math.log(max(.001, x["w"]*y["h"]) / max(.001, x["h"]*y["w"])))
    left, right = ((r.get("visual") or {}).get("mask_shape") for r in (x, y))
    shape = 0.
    if left and right:
        i, j = int(left, 16), int(right, 16)
        shape = (i ^ j).bit_count() / max(1, (i | j).bit_count())
    return min(1., max(shift * 3, aspect, shape))


def rank(frames: list[JsonDict], *, weights: dict[str, float] | None = None, diversity: float = .18) -> list[JsonDict]:
    """Greedily surface complementary framing and silhouettes. Every frame remains available."""
    values = features(frames)
    weights = WEIGHTS if weights is None else weights
    base = {pid: sum(row[k]*w for k, w in weights.items()) for pid, row in values.items()}
    distance = dict.fromkeys(values, 0.)
    remaining = {f["id"]: f for f in frames if f["id"] in values}
    ordered = []
    while remaining:
        pid = max(remaining, key=lambda p: base[p] + diversity * distance[p])
        best = remaining.pop(pid)
        eye = _eye(best, _box(best))
        ordered.append({"photo_id": pid, "components": values[pid], "score": round(base[pid], 5),
                        "difference": round(distance[pid], 4), "eye": eye,
                        "basis": "subject_and_eye" if eye else "subject_detail"})
        if not diversity:
            continue
        for other, f in remaining.items():
            d = _distance(best, f)
            distance[other] = d if len(ordered) == 1 else min(distance[other], d)
    return ordered


def propose_keepers(frames: list[JsonDict], comparison: JsonDict) -> JsonDict:
    """The existing rank remains the control. No relative score establishes usability."""
    valid = []
    protected = []
    concerns = []
    gates = []
    for frame in frames:
        pid = frame["id"]
        gate = automatic_keep_assessment(frame)
        gates.append({"photo_id": pid, "assessment": gate})
        box = _box(frame)
        visual = box.get("visual") or {}
        if visual.get("eye_on_mask") is False:
            concerns.append({"photo_id": pid, "reason": "The eye could not be verified on the mask. Check the face."})
        if (not visual.get("generation") or not visual.get("mask_shape") or len(frame["regions"]) != 1
                or box is not frame["regions"][0] or not box.get("id")
                or frame.get("selection_eligible") is not True or frame.get("flag_confirmation_status") == "confirmed"
                or frame["flag"] not in ("none", None) or frame["rating"] or not frame["pending"]):
            protected.append(pid)
            continue
        values = visual["values"]
        # Do not mix a saved primary score with this detection's selected analysis.
        valid.append({**frame, "subject_detail": values["subject_detail"],
                      "focus_evidence": {"separation_measurement": values["subject_tenengrad"],
                                         "background_measurement": values["bg_tenengrad"]},
                      "exposure": exposure_score(values["subject_clip_high"], values["subject_clip_low"],
                                                 values["subject_y_median"]),
                      "crop_complete": values["crop_complete"], "subject_size": values["subject_size"]})
        if max(_number(values.get(k)) for k in ("subject_clip_high", "subject_clip_low")) > .5:
            concerns.append({"photo_id": pid, "reason": "More than half the subject is clipped. Inspect the original."})
    alternatives = rank(valid)
    ranked = {item["photo_id"] for item in alternatives}
    result = {"recipe": RECIPE, "control_id": comparison["ranked_candidate_id"],
              "alternatives": alternatives, "protected_ids": protected, "concerns": concerns,
              "unranked_ids": [f["id"] for f in frames if f["id"] not in ranked],
              "gates": gates, "review_required": True, "pick_ids": [], "reject_ids": []}
    return {**result, "version": fingerprint(result)}
