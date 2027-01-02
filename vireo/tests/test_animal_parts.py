"""A swimming duck and a second detection of its head in DSC_6555."""

import pytest
import subjects
from classify_job.detection import _classifier_candidates, _DetectBatchRun
from pipeline_job import _cached_classify_detections
from repositories.model_runs import _fresh_candidate_detections
from repositories.prediction_review import AUTO_MATCH_REVIEW_MARKER
from services import detection_store, keyword_tagging
from species_memberships import photo_species_memberships

MODEL = "megadetector-v6"
FRAME = "f" * 64
BODY = (.37949, .29663, .16602, .12229)
HEAD = (.48466, .29884, .06077, .05594)


def _animal(coords, score, frame=FRAME):
    return {"box": dict(zip("xywh", coords, strict=True)), "category": "animal",
            "confidence": score, "frame_id": frame}


@pytest.fixture
def duck(app_and_db):
    app, db = app_and_db
    pid = db.conn.execute(
        "INSERT INTO photos (folder_id, filename, quality_score, flag) "
        "SELECT folder_id, 'DSC_6555.NEF', .8, 'flagged' FROM photos WHERE id=3"
    ).lastrowid
    raw = [_animal(BODY, .809), _animal(HEAD, .292)]
    body, head = detection_store.write_detection_batch(db, pid, MODEL, raw)
    # Continuity with an earlier head crop made this region primary.
    db.subjects.insert_focus_evidence([(head, 1, 0, 1), (body, 1, 0, 0)])
    for did, species, confidence in [(body, "Mallard", .82), (head, "Mexican Duck", .89)]:
        for model in ("BioCLIP", "iNat21"):
            db.predictions.add(did, species, confidence, model, labels_fingerprint="birds")
            db.model_runs.record_classifier_match_score(
                did, model, "birds", .48, top_species=species, score_kind="cosine",
            )
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Mallard", is_species=True))
    db.commit()
    return app.test_client(), db, pid, body, head


def test_stored_head_guess_is_inspectable_but_does_not_name_a_second_animal(duck, monkeypatch):
    client, db, pid, body, head = duck
    monkeypatch.setattr("services.species_review_evidence._label_selection", lambda db: {"fingerprint": "birds"})
    view = subjects.visible_payload(db, pid, coverage=True)
    assert view["primary_detection_id"] == body
    assert [d["id"] for d in view["subjects"]] == [body]
    assert view["probable_parts"] == [{"id": head, "part_of": body}]
    assert view["rejected"] == []
    assert "part of" in view["inspection"]["additional"][0]["inspection_reason"]
    assert [p["species"] for p in db.predictions.get_rows(photo_ids=[pid])] == ["Mallard", "Mallard"]
    row, = db.species_curation.get_highlights_candidates(None, photo_id=pid)
    assert {m.species for m in photo_species_memberships(row)} == {"Mallard"}
    assert [s["detection_id"] for s in row["subject_predictions"]] == [body]
    packet = client.post("/api/photos/species-evidence", json={"photo_ids": [pid]}).get_json()
    assert [c["species_identity"]["name"] for c in packet["candidate_selections"]] == ["Mallard"]
    detail = next(r for r in packet["photos"][0]["subjects"] if r["detection_id"] == head)
    assert not detail["retained"] and detail["part_of"] == body
    assert {p["species"] for p in detail["predictions"]} == {"Mexican Duck"}
    assert all(p["status"] == "pending" for p in detail["predictions"])
    inspector = client.get(f"/api/photos/{pid}/pipeline").get_json()
    assert [r["detection_id"] for r in inspector["regions"]] == [body]
    assert inspector["classification_diagnostics"]["raw_detection_count"] == 2
    assert inspector["classification_diagnostics"]["part_count"] == 1
    assert inspector["classification_diagnostics"]["hidden_detection_count"] == 0
    assert db.predictions.get_top_confidences([pid])[pid] == .82
    assert [r["part_of"] for r in inspector["match_scores"] if r["detection_id"] == head] == [body, body]


def test_fresh_classifier_preflight_and_reuse_agree_without_losing_detector_output(duck):
    _, db, pid, body, head = duck
    batch = _DetectBatchRun([], {}, {}, False, db, .2, set(), {})
    raw = [_animal(BODY, .809), _animal(HEAD, .292)]
    fresh = batch._detection_list({"id": pid}, raw, [body, head])
    assert {d["id"] for d in fresh} == {head, body}
    assert [d["id"] for d in _cached_classify_detections(fresh, .2)] == [body]
    assert [d["id"] for d in _fresh_candidate_detections(fresh, False, .2)] == [body]
    assert [d["id"] for d in _classifier_candidates({pid: fresh}, .2)[0][pid]] == [body]
    assert [d["id"] for d in detection_store.get_detections_for_photos(db, [pid])[pid]] == [body]
    assert {d["id"] for d in detection_store.get_detections(db, pid, 0, include_parts=True)} == {body, head}


def test_matching_a_photo_tag_automatically_does_not_create_an_independent_animal(duck):
    _, db, pid, body, head = duck
    db.predictions.add(head, "Mallard", .93, "third", category="match", status="accepted",
                       individual=AUTO_MATCH_REVIEW_MARKER)
    db.commit()
    assert db.detections.part_parents([pid]) == {head: body}


def test_classification_replaces_a_previously_projected_head_even_with_one_subject_left(duck):
    _, db, pid, body, head = duck
    db.subjects.set_primary_state(pid, head, .2)
    db.commit()
    assert [r["id"] for r in db.subjects.focus_candidates(pid)] == [body]
    subjects.resync_after_classification(db, [pid], .2)
    assert db.subjects.primary_state(pid)["detection_id"] == body


def test_manual_choice_undo_and_rejection_reconsider_the_pair(duck):
    client, db, pid, body, head = duck
    url = f"/api/photos/{pid}/primary-subject"
    response = client.put(url, json={"detection_id": head, "expected_primary_detection_id": body})
    assert response.status_code == 200
    assert response.json["primary_detection_id"] == head
    assert response.json["probable_parts"] == []
    assert client.post("/api/undo").status_code == 200
    assert subjects.payload(db, pid)["primary_detection_id"] == body
    db.detections.set_subject_verdict(body, "not_animal")
    db.commit()
    assert [r["id"] for r in subjects.retained(db, pid)] == [head]
    db.detections.set_subject_verdict(body, None)
    db.detections.set_subject_verdict(head, "not_animal")
    db.commit()
    assert client.put(url, json={"detection_id": head}).status_code == 400
    assert not subjects.payload(db, pid)["probable_parts"]


def test_threshold_and_invalid_parent_do_not_hide_the_wrong_subject(duck):
    client, db, pid, body, head = duck
    db.predictions.set_evidence_review(body, "invalid_subject")
    assert db.detections.part_parents([pid]) == {}
    db.predictions.set_evidence_review(body, "unreviewed")
    db.conn.execute("UPDATE detections SET detector_confidence=.1 WHERE id=?", (head,))
    db.commit()
    assert db.detections.part_parents([pid]) == {head: body}
    assert not subjects.payload(db, pid)["probable_parts"]
    assert client.put(f"/api/photos/{pid}/primary-subject", json={"detection_id": head}).status_code == 400
    diag = client.get(f"/api/photos/{pid}/pipeline").json["classification_diagnostics"]
    assert diag["part_count"] == 0 and diag["hidden_detection_count"] == 1


def test_centered_animal_with_left_facing_head_and_full_frame_noise(app_and_db):
    _, db = app_and_db
    body, head, _, _ = db.detections.save(3, [
        _animal((.4, .4, .2, .2), .81), _animal((.4, .4, .08, .08), .29),
        _animal((.001, .001, .99, .99), .61), _animal((.7, .1, .14, .15), .78),
    ], MODEL)
    assert db.detections.part_parents([3]) == {head: body}


@pytest.mark.parametrize("decision", ["valid", "accepted", "kept", "linked", "observation"])
def test_human_evidence_wins_over_geometry(duck, decision):
    _, db, pid, body, head = duck
    if decision == "valid":
        db.predictions.set_evidence_review(head, "subject_valid")
    elif decision == "accepted":
        db.predictions.add(head, "Mexican Duck", .89, "BioCLIP", labels_fingerprint="birds", status="accepted")
    elif decision == "kept":
        db.conn.execute("UPDATE detections SET kept_subject=1 WHERE id=?", (head,))
    elif decision == "linked":
        db.conn.execute("UPDATE photo_keywords SET species_provenance=json_object('detection_id',?) WHERE photo_id=?",
                        (head, pid))
    else:
        oid = db.subject_observations.create(pid, head + 1, FRAME, _animal(HEAD, .292)["box"])
        db.subject_observations.set_decision(pid, oid, {"status": "unknown", "keyword_id": None, "revision": "a", "details": {}})
    db.commit()
    assert {r["id"] for r in subjects.retained(db, pid)} == {body, head}


@pytest.mark.parametrize("boxes", [
    # Two overlapping Cinnamon Teal. The broad detection spans the pair.
    [_animal((.503, .501, .278, .188), .77), _animal((.602, .586, .178, .099), .30)],
    [_animal(BODY, .8), _animal((.43, .32, .06, .05), .3)],  # centered
    [_animal(BODY, .8), _animal((.50, .295, .06, .05), .3)],  # extends past the bird
    [_animal(BODY, .8), _animal((.52, .297, .025, .02), .3)],  # tiny
    [_animal((.01, .01, .96, .96), .95), _animal((.01, .01, .38, .42), .3)],
    [_animal((.02, .01, .17, .97), .95), _animal((.02, .01, .06, .42), .3)],  # frame-spanning strip
    # An ambiguous crop at a corner shared by two different possible parents.
    [_animal((.25, .25, .25, .25), .87), _animal((.4, .4, .25, .25), .82),
     _animal((.4, .4, .1, .1), .24)],
    [_animal(BODY, .81), _animal(HEAD, .56)],
    [_animal(BODY, .51), _animal(HEAD, .42)],
    [_animal(BODY, .81), _animal(HEAD, .29, "b" * 64)],
    [_animal(BODY, .81), _animal(HEAD, .29), _animal((.39, .33, .06, .05), .55)],
])
def test_inconclusive_or_crowded_boxes_stay_separate(app_and_db, boxes):
    _, db = app_and_db
    ids = db.detections.save(3, boxes, MODEL)
    assert {d["id"] for d in subjects.retained(db, 3)} == set(ids)
