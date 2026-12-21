"""Review suggestions use independent evidence and never accept a species."""
import json
from dataclasses import replace
from datetime import datetime, timedelta

import pytest
import species_consensus as sc
from services import species_consensus as service


def _examples():
    for i in range(40):
        yield dict(timestamp=(datetime(2026, 1, 1) + timedelta(minutes=i)).isoformat(),
                   photo_id=i, folder_id=1, camera_model="a", model="Bio", labels_fingerprint="v1",
                   scientific_name="Turdus migratorius", truth="Turdus migratorius" if i >= 20 else "Avis aliena",
                   confidence=.95, match_score=i / 100, score_kind="cosine", top_species="Robin", species="Robin")


def test_catalog_fit_includes_unlisted_misses_and_only_compares_matching_scales():
    rows = list(_examples())
    fit = sc.calibrate(rows)
    assert sc.reliability(rows[0], fit)["matches"] == 0
    assert sc.raw_match(dict(rows[0], match_score=None, max_match_score=.3)) == .3
    assert sc.raw_match(dict(rows[0], top_species="Other", max_match_score=.3)) is None
    assert sc.reliability(rows[-1], fit)["matches"] == 20
    assert sc.reliability(dict(rows[-1], score_kind="logit"), fit)["rate"] == .5
    assert sc.reliability(dict(rows[-1], top_species="Other"), fit)["rate"] == .5
    assert sc.reliability(dict(rows[-1], labels_fingerprint="other"), fit) is None
    assert sc.reliability(dict(rows[-1], model="other"), fit) is None
    assert not sc.calibrate(rows[:29])
    assert not sc.calibrate([rows[0]] * 50)
    assert sc.read_profiles(json.dumps(fit)) == fit
    for bad in ("[1]", "no", '{"a": {}}', '{"a":{"raw_split":3,"bins":{"0":[22,1]}}}'):
        assert sc.read_profiles(bad) == {}


def test_incomplete_calibration_cannot_win_a_disagreement_by_itself():
    strong = sc.Guess("a", "A", "first", {"matches": 98, "samples": 100, "rate": .98, "used_raw": False})
    unknown = sc.Guess("b", "B", "second", outside_inat=True)
    unsure = sc.combine([strong, unknown])
    assert unsure["state"] == "uncertain" and unsure["species"] is None
    assert "outside iNat21" in unsure["explanation"]
    assert sc.combine([strong, unknown], "b")["species"] == "B"
    assert sc.combine([strong, replace(unknown, key="a", name="A")])["species"] == "A"
    assert sc.combine([replace(strong, weak=True), replace(unknown, weak=True)], "b")["species"] is None
    peer = replace(strong, model="peer", key="b", name="B")
    assert sc.combine([strong, peer])["species"] is None
    assert sc.combine([replace(strong, geography="not_recorded_nearby"),
                       replace(peer, geography="recorded_nearby")])["species"] == "B"


def test_unknown_vocabulary_does_not_count_as_absence(tmp_path):
    row = dict(next(_examples()), key="a", weak=False)
    classes = service.inat_classes(tmp_path)
    assert not service.make_guess(row, {}, classes, "unknown").outside_inat
    (tmp_path / "class_names.json").write_text('["Avis aliena"]')
    assert service.make_guess(row, {}, service.inat_classes(tmp_path), "unknown").outside_inat


def _det(db, pid):
    return db.detections.save(pid, [{
        "box": {"x": .1, "y": .2, "w": .3, "h": .4},
        "confidence": .9, "category": "animal",
    }], detector_model="test-detector")[0]


def _predictions(db, did, species, second, score=.9):
    for model, name in [("BioCLIP-2.5", species), (sc.INAT, second)]:
        db.predictions.add(did, name, score, model, labels_fingerprint="tol",
                           taxonomy={"scientific_name": "Turdus migratorius" if name == "Robin" else "Avis aliena"})
    db.commit()


def _evidence(app, did):
    res = app.test_client().get("/api/predictions?evidence=1")
    assert res.status_code == 200
    rows = [r for r in res.get_json()["predictions"] if r["detection_id"] == did]
    assert len(rows) == 2 and all(r["status"] == "pending" for r in rows)
    return rows[0]["evidence"].get("consensus")


@pytest.mark.parametrize(("other", "strength", "answer"), [
    ("Robin", .91, "Robin"), ("Robin", .01, None), ("Other", .99, None),
])
def test_review_explains_agreement_and_abstains_on_low_support(app_and_db, other, strength, answer):
    app, db = app_and_db
    det = _det(db, db.photos.list_page()[0]["id"])
    _predictions(db, det, "Robin", other, strength)
    suggestion = _evidence(app, det)
    assert suggestion["review_required"] and suggestion["species"] == answer
    assert app.test_client().post(f"/api/detections/{det}/evidence-review", json={
        "decision": "not_enough_evidence", "observed_revision": 0,
        "observed_workspace_id": db.require_workspace_id(),
    }).status_code == 200
    assert _evidence(app, det) is None


def test_neighbors_must_bracket_the_same_subject(app_and_db):
    app, db = app_and_db
    ids = [p["id"] for p in db.photos.list_page()[:3]]
    db.conn.execute("UPDATE photos SET folder_id=(SELECT folder_id FROM photos WHERE id=?)", (ids[0],))
    dets = []
    for i, pid in enumerate(ids):
        db.conn.execute("UPDATE photos SET timestamp=?, camera_model='camera' WHERE id=?",
                        (f"2026-01-01T01:02:0{i}", pid))
        dets.append(_det(db, pid))
        _predictions(db, dets[-1], "Robin", "Other" if i == 1 else "Robin")
    assert db.predictions.adjacent_frames([ids[1]])[ids[1]] == (ids[0], ids[2])
    ev = _evidence(app, dets[1])
    assert ev["species"] == "Robin" and "adjacent" in ev["explanation"]
    db.conn.execute("UPDATE detections SET box_x=.65 WHERE id=?", (dets[0],))
    db.commit()
    assert _evidence(app, dets[1])["species"] is None


def test_training_requires_one_explicit_species_and_a_single_subject(app_and_db):
    _, db = app_and_db
    pid = db.photos.list_page()[0]["id"]
    det = _det(db, pid)
    _predictions(db, det, "Robin", "Other")
    conn = db.conn
    taxon = conn.execute("INSERT INTO taxa(name,rank) VALUES ('Turdus migratorius','species')").lastrowid
    kw = conn.execute("INSERT INTO keywords(name,is_species,taxon_id) VALUES ('Robin',1,?)", (taxon,)).lastrowid
    conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)", (pid, kw))
    assert not list(db.model_runs.reviewed_examples(.2))
    conn.execute("UPDATE photo_keywords SET source='manual' WHERE keyword_id=?", (kw,))
    assert len(list(db.model_runs.reviewed_examples(.2))) == 2
    db.detections.save(pid, [{"box": {"x": .6, "y": .2, "w": .3, "h": .4}, "confidence": .1,
                              "category": "animal"}], detector_model="other")
    assert not list(db.model_runs.reviewed_examples(.2))


def test_benchmark_holds_out_encounters_and_their_capture_days(tmp_path, monkeypatch):
    from pathlib import Path

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "scripts"))
    import benchmark_species_consensus as benchmark

    for ws, ids in [(1, [1, 2]), (2, [1, 3])]:
        (tmp_path / f"pipeline_results_ws{ws}.json").write_text(json.dumps({"encounters": [{"photo_ids": ids}]}))
    rows = [{"photo_id": i, "timestamp": f"2026-02-0{day}T12:00:00"}
            for i, day in enumerate([1, 1, 2, 2, 3], 1)]
    members, train = benchmark.holdout(tmp_path, {1}, rows)
    assert list(members) == [1]
    assert train == [rows[-1]]
    assert benchmark.encounter_metrics({1: [True] * 20, 2: [False]})["mean_agreement"] == .5
    metrics = benchmark.metrics([True, None, False, None])
    assert metrics["agreement_with_tags"] == metrics["coverage"] == .5
