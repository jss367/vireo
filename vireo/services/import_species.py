"""Advisory, detection-level species sets. Combine frames without multiplying votes."""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

from services.import_reviews import fingerprint

if TYPE_CHECKING:
    from services.service_types import JsonDict


RECIPE = "species-sets-1"
SINGLE_MODEL_FLOOR = .85


def _direct(subject: JsonDict, region: JsonDict) -> JsonDict:
    """Use Review's filtered tops, model-specific reliability and geographic context."""
    candidates = [p for p in subject["predictions"] if p["candidate"] and not p["historical"]
                  and p["current_review_row"] and p["status"] != "rejected" and p["species_identity"]
                  and p["labels_fingerprint"] != "legacy" and p["matches_current_label_selection"] is not False]
    options = {p["species_identity"]["key"]: p["species_identity"] for p in candidates}
    models = sorted({p["classifier_model"] for p in candidates})
    consensus = next((p["evidence"]["consensus"] for p in candidates if p["evidence"].get("consensus")), {})
    sources = [{"model": p["classifier_model"], "prediction_id": p["prediction_id"],
                "key": p["species_identity"]["key"], "labels": p["labels_fingerprint"],
                "score": p["confidence"], "nearby": p["evidence"]["geography"]["state"],
                "history": consensus.get("calibration", {}).get(p["classifier_model"])} for p in candidates]
    result = {"detection_id": region["id"], "sources": sources, "options": list(options.values()),
              "identity": None, "basis": "unknown", "reason": "No usable prediction for this animal."}
    if not region.get("visual"):
        return {**result, "reason": "The current box could not be verified on the original."}
    if not candidates:
        return result
    if (len(options) != 1 or len(models) != len(candidates)
            or any(p["evidence"]["disagreement"] for p in candidates)):
        return {**result, "reason": "Competing identities need review.", "conflict": True}
    key, identity = next(iter(options.items()))
    if not key.startswith(("taxon:", "scientific:")) or identity.get("rank") not in (None, "species"):
        return {**result, "reason": "The label has no unique species identity."}
    if any(p["evidence"]["match"]["state"] == "unlisted" or p["confidence"] is None
           or not 0 <= p["confidence"] <= 1 for p in candidates):
        return {**result, "reason": "Weak match to the available label set."}
    if len(models) == 1:
        if candidates[0]["confidence"] < SINGLE_MODEL_FLOOR:
            return {**result, "reason": "Single-model evidence is weak.", "needs_support": True}
        basis, reason = "single_model", "One model only. Inspect this subject independently."
    elif consensus.get("state") == "suggestion" and consensus["key"] == key:
        basis, reason = "agreement", consensus["explanation"]
    else:
        return {**result, "reason": consensus.get("explanation", "Model support is inconclusive.")}
    return {**result, "basis": basis, "identity": identity, "reason": reason}


def _link(
    chain: JsonDict, regions: dict[int, JsonDict], frames: dict[int, JsonDict],
) -> JsonDict | None:
    """An anchor can support a weak matching guess, never an absent or conflicting one."""
    members = [regions[m["detection_id"]] for m in chain["members"]]
    if len(members) < 2:
        return None
    identities = {i["key"] for r in members for i in r["options"]}
    if len(identities) > 1 or any(r.get("conflict") for r in members):
        for region in members:
            region["conflict"] = True
        return {"track": chain["key"], "reason": "Identities differ along this track.",
                "photo_ids": [r["photo_id"] for r in members], "alternatives": sorted(identities)}
    if any(len(frames[r["photo_id"]]["regions"]) != 1 or frames[r["photo_id"]]["species_assignments"]
           for r in members):
        return None
    anchors = [r for r in members if r["basis"] == "agreement"]
    if not anchors:
        return None
    anchor = max(anchors, key=lambda r: r["reference_score"])
    for region in members:
        if region.get("needs_support") and anchor["reference_score"] > max(0, region["reference_score"]):
            region.update(identity=anchor["identity"], basis="track_support",
                          support={"photo_id": anchor["photo_id"], "detection_id": anchor["detection_id"],
                                   "track": chain["key"], "sources": anchor["sources"]},
                          reason="One weak matching suggestion supported by a clearer frame. Check continuity.")
    return None


def propose_species(frames: list[JsonDict], tracking: JsonDict) -> JsonDict:
    by_id = {f["id"]: f for f in frames}
    regions: dict[int, JsonDict] = {}
    by_frame: dict[int, list[JsonDict]] = defaultdict(list)
    for frame in frames:
        subjects = {s["detection_id"]: s for s in frame["species"]["subjects"]}
        for box in frame["regions"]:
            visual = box.get("visual") or {}
            region = _direct(subjects.get(box["id"], {"predictions": []}), box)
            detail = visual.get("values", {}).get("subject_tenengrad") or 0
            region.update(photo_id=frame["id"], reference_score=detail * box["w"] * box["h"])
            by_frame[frame["id"]].append(region)
            regions[box["id"]] = region
    conflicts = []
    for chain in tracking["tracks"]:
        conflict = _link(chain, regions, by_id)
        if conflict:
            conflicts.append(conflict)
    photos = []
    for pid, frame in by_id.items():
        rows = by_frame[pid]
        identities = {r["identity"]["key"]: r["identity"] for r in rows if r["identity"]}
        missing = [r["detection_id"] for r in rows if not r["identity"] or r.get("conflict")]
        unlocalized = [s["detection_id"] for s in frame["species"]["subjects"] if s["retained"]
                       and s["category"] == "animal" and not s["localized"]]
        complete = bool(rows) and not missing and not unlocalized
        photos.append({"photo_id": pid, "subjects": rows, "identities": list(identities.values()),
                       "all_subjects_supported": complete, "unresolved_ids": missing + unlocalized,
                       "existing_assignment": bool(frame["species_assignments"]), "review_required": True,
                       "single_animal_agreement": complete and len(rows) == 1 and rows[0]["basis"] == "agreement"
                       and not frame["species_assignments"] and frame["pending"]})
    return {"photos": photos, "conflicts": conflicts, "recipe": RECIPE,
            "version": fingerprint([RECIPE, photos, conflicts]),
            "unresolved": sum(not p["all_subjects_supported"] for p in photos)}


def evaluate(photos: list[JsonDict], truth: dict[int, set[str]]) -> JsonDict:
    """Compare frozen proposals with a separate, exact photo-to-taxon manifest."""
    if not photos or len(photos) != len(truth) or {p["photo_id"] for p in photos} != truth.keys():
        raise ValueError("Evaluation needs one reference set for every distinct photo")
    correct = missing = additions = exact = negative = complete = 0
    by_basis: dict[str, JsonDict] = {}
    for photo in photos:
        expected = truth[photo["photo_id"]]
        proposed = {i["key"] for i in photo["identities"]}
        correct += len(proposed & expected)
        additions += len(proposed - expected)
        missing += len(expected - proposed)
        negative += int(not expected and bool(proposed))
        complete += int(photo["all_subjects_supported"])
        exact += int(photo["all_subjects_supported"] and proposed == expected)
        for subject in photo["subjects"]:
            if not subject["identity"]:
                continue
            stats = by_basis.setdefault(subject["basis"], {"supported": 0, "absent_from_reference": 0})
            stats["supported"] += 1
            stats["absent_from_reference"] += int(subject["identity"]["key"] not in expected)
    return {"photos": len(photos), "exact_sets": exact, "coverage": complete / len(photos),
            "unresolved": len(photos) - complete, "missed": missing, "extra": additions,
            "precision": correct / (correct + additions) if correct + additions else None,
            "negative_photos_with_additions": negative, "by_basis": by_basis}
