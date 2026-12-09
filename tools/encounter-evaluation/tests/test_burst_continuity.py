import json
from datetime import datetime, timedelta

import pytest

from encounter_eval.burst_continuity import candidates, label_identities, predict, remap


def test_common_name_answers_map_to_label_list_taxa(tmp_path):
    path = tmp_path / "labels.json"
    path.write_text(json.dumps({"label_identities": {
        "Palm Tanager": {"taxon_id": 10297, "scientific_name": "Thraupis palmarum", "rank": "species"},
        "Swallowtails": {"taxon_id": 47223, "scientific_name": "Papilionidae", "rank": "family"},
    }}))
    keys = label_identities([path])
    answers = {"1": {"taxa": ["name:palm tanager", "name:papilionidae"], "sources": ["manual"], "complete": False}}
    assert remap(answers, keys)["1"]["taxa"] == ["inat:10297", "name:papilionidae"]
    assert keys["name:thraupis palmarum"] == "inat:10297"


def test_candidates_start_with_the_unchanged_baseline():
    specs = candidates()
    assert specs[0] == {"id": "baseline", "flip": {"flip_continuity_max_gap": 0}}
    assert all(s["flip"]["flip_continuity_max_gap"] > 0 for s in specs[1:])
    assert len({s["id"] for s in specs}) == len(specs)


def _flip_pair():
    """Two frames 0.05 s apart on one box that a classifier names differently."""
    emb = [1.0, 0.0, 0.0]
    box = {"x": 0.40, "y": 0.30, "w": 0.10, "h": 0.20}
    photos = []
    for i, (name, offset) in enumerate((("Palm Tanager", 0.0), ("Golden-chevroned Tanager", 0.05)), start=1):
        photos.append({"id": i, "folder_id": 1, "filename": f"{i:03}.jpg",
                       "timestamp": (datetime(2026, 1, 1) + timedelta(seconds=offset)).isoformat(),
                       "evidence": [], "dino_subject_embedding": emb, "dino_global_embedding": emb,
                       "species_top5": [(name, 0.95, "classifier-a")],
                       "subject_present": True, "detection_box": {**box, "x": box["x"] + 0.01 * (i - 1)}})
    return photos


@pytest.mark.parametrize("grouping_config", [{}, {"flip_continuity_max_gap": 0.5, "flip_continuity_min_iou": 0.5}])
def test_baseline_keeps_the_species_cut_whatever_the_manifest_says(grouping_config):
    specs = {s["id"]: s for s in candidates()}
    manifest = {"grouping_config": grouping_config}
    assert len(predict(specs["baseline"], _flip_pair(), manifest)) == 2
    assert len(predict(specs["flip-0.5-0.5"], _flip_pair(), manifest)) == 1
