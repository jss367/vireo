"""Offline trend measurements. Emit aggregate scores only."""

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, "/src/vireo")

import keeper_replay
import subject_replay
import timm_classifier
from PIL import Image


def read(name):
    return json.loads((Path("/fixtures") / (name + ".json")).read_text())


def measure():
    groups = keeper_replay.evaluate(read("keepers"), budgets=(1, 3))
    checks = subject_replay.evaluate(read("encounters"), read("references"))
    labels = read("labels")
    if not labels or not groups["preferred_groups"] or not checks["labeled"]:
        raise ValueError("Empty comparison set")
    timm_classifier._MODELS_ROOT = "/models"
    model = timm_classifier.TimmClassifier("hf-hub:timm/eva02_large_patch14_clip_336.merged2b_ft_inat21")
    correct = top_five = 0
    start = time.monotonic()
    for name, expected in labels.items():
        with Image.open(Path("/fixtures") / name) as im:
            guesses = model.classify(im, threshold=0)
        species = [row["taxonomy"]["scientific_name"] for row in guesses[:5]]
        correct += expected == species[0]
        top_five += expected in species
    return {
        "species_examples": len(labels), "species_first": correct, "species_top_five": top_five,
        "inference_seconds": round(time.monotonic() - start, 2),
        "groups_with_picks": groups["preferred_groups"],
        "pick_first": groups["methods"]["weighted"]["1"]["groups_with_hit"],
        "pick_top_three": groups["methods"]["weighted"]["3"]["groups_with_hit"],
        "chosen_subjects": checks["labeled"], "subject_baseline_matches": checks["baseline_correct"],
        "subject_suggestion_matches": checks["if_first_used"],
        "subject_regressions": checks["regressions"],
    }


if __name__ == "__main__":
    print(json.dumps(measure(), indent=2))
