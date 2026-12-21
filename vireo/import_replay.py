"""Offline scoring of a frozen species proposal against independent photo and animal labels."""

from __future__ import annotations

import argparse
import json
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING

from services.import_species import evaluate

if TYPE_CHECKING:
    from services.service_types import JsonDict


def _tracks(prediction: JsonDict, labels: list[JsonDict]) -> JsonDict:
    animals = {}
    owner = {}
    possible = set()
    previous = {}
    adjusted = 0
    for label in labels:
        current = {}
        for box in label["regions"]:
            did, animal = box["detection_id"], box["animal"]
            if did in animals or (animal and animal in current):
                raise ValueError("Give every detection and visible animal only once per frame")
            animals[did] = animal
            owner[did] = label["photo_id"]
            adjusted += int(box["repositioned"])
            if animal:
                current[animal] = did
                if animal in previous:
                    possible.add((previous[animal], did))
        previous = current
    linked = set()
    for track in prediction["tracks"]:
        members = track["members"]
        if any(owner.get(m["detection_id"]) != m["photo_id"] for m in members):
            raise ValueError("Every tracked detection needs a label in the correct frame")
        linked.update((a["detection_id"], b["detection_id"]) for a, b in pairwise(members))
    wrong_transfers = propagated = 0
    for photo in prediction["photos"]:
        for subject in photo["subjects"]:
            did = subject["detection_id"]
            if owner.get(did) != photo["photo_id"]:
                raise ValueError("Label each proposed region, including false detections")
            if subject["basis"] == "track_support":
                reference = subject["support"]["detection_id"]
                propagated += 1
                wrong_transfers += int(not animals[did] or animals[did] != animals[reference])
    return {"regions": len(animals), "repositioned": adjusted, "possible_links": len(possible),
            "correct_links": len(linked & possible), "wrong_links": len(linked - possible),
            "missed_links": len(possible - linked), "link_coverage": len(linked & possible)/len(possible) if possible else None,
            "transfers": propagated, "wrong_subject_transfers": wrong_transfers}


def _photo(photo: JsonDict, model: str | None = None, floor: float = 0.) -> JsonDict:
    subjects = []
    keys = set()
    for subject in photo["subjects"]:
        key = subject["identity"]
        if model is not None:
            choices = {s["key"] for s in subject["sources"] if s["model"] == model and
                       s["score"] is not None and floor <= s["score"] <= 1}
            key = next(iter(choices)) if len(choices) == 1 else None
        if key:
            keys.add(key)
        subjects.append({"identity": {"key": key} if key else None,
                         "basis": subject["basis"] if model is None else "single_model"})
    complete = photo["complete"] if model is None else (
        bool(subjects) and not photo["unlocalized"] and all(s["identity"] for s in subjects))
    return {"photo_id": photo["photo_id"], "all_subjects_supported": complete,
            "identities": [{"key": key} for key in keys], "subjects": subjects}


def compare(proposal: JsonDict, labels: list[JsonDict], model: str, floors: tuple[float, ...] = (0., .5, .85, .95)) -> JsonDict:
    """Use the same ordered photos and retained candidate evidence throughout."""
    if proposal["task"] != "species" or proposal["photo_ids"] != [r["photo_id"] for r in labels]:
        raise ValueError("Supply all reference frames in the proposal's capture order")
    prediction = proposal["prediction"]
    photos = prediction["photos"]
    truth = {label["photo_id"]: set(label["species"]) for label in labels}
    if not any(s["model"] == model for p in photos for r in p["subjects"] for s in r["sources"]):
        raise ValueError("The requested baseline model has no retained candidates")
    if any(not 0 <= floor <= 1 for floor in floors):
        raise ValueError("Confidence cutoffs must lie between zero and one")
    return {"blind": proposal["blind"], "tracking": _tracks(prediction, labels),
            "proposed": evaluate([_photo(p) for p in photos], truth), "model": model,
            "baseline": {str(floor): evaluate([_photo(p, model, floor) for p in photos], truth) for floor in floors}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("proposal", type=Path)
    parser.add_argument("labels", type=Path)
    parser.add_argument("model")
    args = parser.parse_args()
    print(json.dumps(compare(json.loads(args.proposal.read_text()), json.loads(args.labels.read_text()), args.model), indent=2))
