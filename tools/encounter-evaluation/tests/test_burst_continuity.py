import json

from encounter_eval.burst_continuity import candidates, label_identities, remap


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
    assert specs[0] == {"id": "baseline", "flip": None}
    assert all(s["flip"]["flip_continuity_max_gap"] > 0 for s in specs[1:])
    assert len({s["id"] for s in specs}) == len(specs)
