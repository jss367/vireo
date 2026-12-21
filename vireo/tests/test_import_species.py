"""Review requires a separate identity and independent evidence per animal."""

import pytest
from services.import_species import evaluate, propose_species


def prediction(key="taxon:1", model="A", score=.92, **extra):
    return dict(candidate=True, historical=False, current_review_row=True, status="pending",
                classifier_model=model, prediction_id=1 if model=="A" else 2,
                labels_fingerprint="tol", matches_current_label_selection=None, confidence=score,
                species_identity=dict(key=key, name="Bird", rank="species"),
                evidence=dict(geography={"state": "unknown"}, disagreement=False, match={"state": "ok"},
                              consensus=dict(state="suggestion", key=key, explanation="Agreement."))) | extra


def frame(pid, *subjects):
    regions = []
    rows = []
    for i, predictions in enumerate(subjects):
        did = pid * 10 + i
        rows.append(dict(predictions=predictions, detection_id=did, retained=True, localized=True, category="animal"))
        regions.append(dict(id=did, w=.3, h=.4, visual={"values": {"subject_tenengrad": pid}}))
    return dict(id=pid, regions=regions, species={"subjects": rows}, species_assignments=[], pending=True)


def propose(*photos):
    chain = dict(key="flock", members=[dict(detection_id=f["id"]*10) for f in photos if f["regions"]])
    return propose_species(list(photos), {"tracks": [chain]})


def test_context_requires_a_good_anchor_same_guess_no_crossing_or_mixed_scene():
    strong = [prediction(), prediction(model="B")]
    weak = [prediction(score=.4)]
    result = propose(frame(1, strong), frame(2, weak), frame(3, strong))
    first, middle, last = result["photos"]
    assert first["single_animal_agreement"] and last["single_animal_agreement"]
    assert not middle["single_animal_agreement"]
    subject, = middle["subjects"]
    assert subject["basis"] == "track_support" and subject["support"]["photo_id"] == 3
    assert propose(frame(1, strong), frame(2, weak))["unresolved"] == 1
    tie = frame(1, strong)
    tie["regions"][0]["visual"]["values"]["subject_tenengrad"] = 2
    assert propose(tie, frame(2, weak))["unresolved"] == 1
    mixed = propose(frame(1, strong), frame(2, weak, strong))
    assert mixed["unresolved"] == 1 and mixed["photos"][1]["unresolved_ids"] == [20]
    assert propose(*(frame(i, weak) for i in range(1, 41)))["unresolved"] == 40
    corrected = frame(2, weak)
    corrected["species_assignments"] = [{"species": "Duck"}]
    assert propose(frame(1, strong), corrected)["unresolved"] == 1


@pytest.mark.parametrize("invalid", [
    {"candidate": False}, {"historical": True}, {"status": "rejected"},
    {"current_review_row": False}, {"matches_current_label_selection": False},
    {"labels_fingerprint": "legacy"}, {"key": "name:robin"},
])
def test_bad_or_superseded_prediction_gets_no_support(invalid):
    result = propose(frame(1, [prediction(), prediction(model="B")]), frame(2, [prediction(**invalid)]))
    assert not result["photos"][1]["identities"]
    assert result["unresolved"] == (2 if "key" in invalid else 1)


def test_each_subject_and_conflict_survives_reconciliation():
    result = propose(frame(1, [prediction()]), frame(2, [prediction("taxon:2")]), frame(3, [prediction()]))
    assert len(result["conflicts"]) == 1 and result["unresolved"] == 3
    mixed = propose(frame(1, [prediction()], [prediction("taxon:2")]), frame(2))
    assert len(mixed["photos"][0]["identities"]) == 2
    assert mixed["unresolved"] == 1 and not mixed["photos"][0]["single_animal_agreement"]
    with pytest.raises(ValueError):
        evaluate(mixed["photos"], {1: set()})
    report = evaluate(mixed["photos"], {1: {"taxon:1","taxon:2"}, 2: {"taxon:1"}})
    assert (report["exact_sets"], report["missed"], report["precision"]) == (1, 1, 1)
    assert evaluate(mixed["photos"], {1: set(), 2: set()})["negative_photos_with_additions"] == 1
