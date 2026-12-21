"""Observe, explicitly assist, and apply a separately validated policy on synthetic data."""

from pathlib import Path

import pipeline
import pytest
from services import import_policy, import_review_queue
from services.import_reviews import fingerprint

BASE = "/api/review/imports"
PROPOSE = BASE + "/proposals"
APPLY = BASE + "/apply"


@pytest.fixture
def review(app_and_db):
    app, db = app_and_db
    ids = sorted(p["id"] for p in db.photos.list_page())
    cid = db.collections.add_import("Review", ids)
    db.commit()
    pipeline.save_results_raw({"encounters": [{"photo_ids": ids, "bursts": [ids]}]},
                              str(Path(db._db_path).parent), db.active_workspace_id)
    client = app.test_client()
    scope = {"expected_workspace_id": db.active_workspace_id, "run_key": "sample"}

    def post(path, expected=200, **params):
        response = client.post(path, json={**scope, **params})
        assert response.status_code == expected, response.data
        return response.get_json()

    def report():
        return client.get(BASE, query_string=scope).get_json()

    post(BASE, tasks=["quality", "species"], collection_ids=[cid])
    return client, db, ids, scope, post, report


def mode(review, action, value, status=200):
    *_, post, report = review
    policy = report()["review"]["policies"][action]
    return post(PROPOSE, status, operation="mode", action=action, mode=value,
                release=policy["release"], choice_id=policy["choice_id"])


def test_observe_blind_and_audit_reopens_without_approval(review):
    client, db, ids, scope, post, report = review
    key = client.get(BASE + "/queue", query_string={**scope, "task": "quality"}).json["groups"][0]["key"]
    params = dict(action="pick", group_key=key)
    before = report()
    plan = post(PROPOSE, operation="observe", **params)
    assert plan == post(PROPOSE, operation="observe", **params)
    assert "prediction" not in plan and "sample" not in plan
    assert report()["overall"] == before["overall"] and report()["revision"] == 0
    post(PROPOSE, 409, operation="preview", **params)
    assert client.get(BASE + "/queue", query_string={**scope, "task": "quality", "group_key": key,
                                                     "proposals": 1}).status_code == 409
    assert post(PROPOSE, operation="observe", action="reject", group_key=key)["blind"]
    post(PROPOSE, 409, operation="reveal", token=plan["token"])
    post(PROPOSE, 409, operation="observe", **params, expected_workspace_id=9999)
    post(PROPOSE, 400, operation="observe", **params, validated=True)
    post(APPLY, 409, token=plan["token"], mode="assist", actor="agent")
    mode(review, "reject", "automatic", 409)
    mode(review, "pick", "assist")
    post(BASE + "/activity", task="quality", actor="photographer", activity="decide",
         photo_ids=ids, expected_revision=0, request_id="judgment")
    frozen = post(PROPOSE, operation="reveal", token=plan["token"])
    assert frozen["changes"] == [] and frozen["prediction"]["recipe"]
    assert report()["review"]["proposals"][0]["sample"] == frozen["sample"]
    audit = dict(operation="audit", token=plan["token"], photo_id=frozen["sample"]["random"][0],
                 actor="agent", result="lost_keeper", expected_revision=1)
    assert post(PROPOSE, **audit)["reopened"]
    assert post(PROPOSE, **audit)["duplicate"]
    summary = report()
    assert summary["review"]["audit_failures"] == summary["review"]["audit_count"] == 1
    assert summary["review"]["policies"]["pick"]["paused"]
    assert not summary["review"]["policies"]["species"]["paused"]
    assert summary["by_task"]["quality"]["inspected"] == {"agent": 1, "photographer": len(ids)}
    assert summary["by_task"]["quality"]["outcomes"]["pending"] == 1
    mode(review, "pick", "assist", 409)


def test_validation_needs_independent_trials_and_coverage():
    def passes(n, k, e):
        return import_policy.Validation("held out", "v1", n, k, e, .95, .01, .5).passed()
    assert not passes(40, 40, 0)
    assert not passes(1000, 400, 0)
    assert not passes(1000, 900, 9)
    assert passes(1000, 900, 0)


@pytest.fixture
def proposal(review, monkeypatch):
    client, db, ids, scope, post, report = review
    db.conn.execute("DELETE FROM photo_keywords")
    db.conn.execute("INSERT INTO taxa (id,inat_id,name,common_name,rank) "
                    "VALUES (91001,999999,'Tyrannus melancholicus','Tropical Kingbird','species')")
    kid = db.keywords.add("Tropical Kingbird", is_species=True)
    db.conn.execute("UPDATE keywords SET taxon_id=91001,type='taxonomy' WHERE id=?", (kid,))
    identity = dict(name="Tropical Kingbird", rank="species", scientific_name="Tyrannus melancholicus",
                    taxon_id=999999, key="taxon:999999")
    frames, photos = [], []
    for pid in ids:
        did = db.conn.execute(
            "INSERT INTO detections(photo_id, detector_model, detector_confidence, category, box_x, box_y, box_w, box_h) "
            "VALUES (?, 'animal-detector', .95, 'animal', .1, .2, .4, .6)", (pid,)).lastrowid
        region = {"id": did, "visual": {"generation": "current", "detector": "test", "mask_shape": "ff"}}
        subject = {"detection_id": did, "identity": identity, "basis": "agreement",
                   "sources": [{"model": model, "labels": "labels"} for model in ("A", "B")]}
        frames.append(dict(id=pid, rating=0, flag="none", sidecar_pending=False,
                           species={"subjects": [subject]}, regions=[region]))
        photos.append(dict(photo_id=pid, single_animal_agreement=True, all_subjects_supported=True,
                           subjects=[subject], identities=[identity]))
    db.commit()
    packet = dict(group=dict(status="unstarted", photo_ids=ids, pending_ids=ids, offline_ids=[]),
                  evidence=dict(frames=frames, incomplete_ids=[]), recovery=dict(active_jobs=[]), revision=0,
                  proposals=dict(version="original", tracking=dict(stops={}, tracks=[], recipe="tracks"),
                                 species=dict(recipe="species", conflicts=[], photos=photos)))
    monkeypatch.setattr(import_review_queue, "queue", lambda *a, **kw: packet)
    profile = import_policy.profile(subject, region, fingerprint(db.effective_config().get("pipeline", {})))
    return packet, import_policy.Validation("independent", profile, 500, 450, 0, .95, .01, .5, automatic=True)


@pytest.mark.parametrize("selected", ["assist", "automatic"])
def test_guarded_batch_round_trip(review, proposal, monkeypatch, selected):
    client, db, ids, scope, post, report = review
    packet, validation = proposal
    params = dict(operation="preview", action="species", group_key="group")
    assert post(PROPOSE, **params)["changes"] == []
    monkeypatch.setattr(import_policy, "SPECIES_VALIDATION", validation)
    mode(review, "species", selected)
    packet["evidence"]["frames"][-1]["rating"] = 2
    preview = post(PROPOSE, **params)
    assert [c["photo_id"] for c in preview["changes"]] == ids[:-1]
    assert preview["review_ids"] == ids[-1:]
    body = dict(actor="agent", token=preview["token"], mode=selected)
    post(APPLY, 400, **body, changes=[])
    packet["proposals"]["version"] = "changed"
    post(APPLY, 409, **body)
    packet["proposals"]["version"] = "original"
    receipt = post(APPLY, **body)
    assert receipt["photo_ids"] == receipt["sidecar_pending_ids"] == ids[:-1]
    assert post(APPLY, **body)["duplicate"]
    assert report()["review"]["verified_writes"] == len(ids)-1
    task = report()["by_task"]["species"]
    assert task["vireo_handled"] == len(ids)-1 and task["inspected"]["agent"] == 0
    assert task["batch_approvals"] == int(selected == "assist")
    assert not db.species_provenance.assignments(ids[-1])
    assert db.species_provenance.assignments(ids[0])[0]["method"] == "model_proposed"
    assert client.post("/api/undo", json={"edit_id": receipt["undo"]["edit_id"]}).status_code == 200
    assert not db.species_provenance.assignments(ids[0])
    assert report()["review"]["changed"]["species"] == ids[:-1]
    assert post(APPLY, **body)["duplicate"]
    assert not db.species_provenance.assignments(ids[0])


def test_release_and_user_policy_are_both_required(review, proposal, monkeypatch):
    *_, post, report = review
    packet, validation = proposal
    monkeypatch.setattr(import_policy, "SPECIES_VALIDATION", validation)
    params = dict(operation="preview", action="species", group_key="group")
    assert not post(PROPOSE, **params)["changes"]
    mode(review, "species", "assist")
    ready = post(PROPOSE, **params)
    assert ready["changes"]
    mode(review, "species", "observe")
    post(APPLY, 409, actor="agent", mode="assist", token=ready["token"])
    mode(review, "species", "assist")
    post(APPLY, 409, actor="agent", mode="assist", token=ready["token"])
    packet["evidence"]["frames"][0]["regions"][0]["visual"]["detector"] = "changed"
    assert len(post(PROPOSE, **params)["changes"]) == len(ready["changes"]) - 1
    assert report()["revision"] == 0


def test_frozen_replay_counts_false_transfers_even_for_the_same_species():
    from import_replay import compare

    members = [{"photo_id": i, "detection_id": i*10} for i in (1, 2, 3)]
    labels = [{"photo_id": i, "species": ["taxon:1"] if i < 4 else [],
               "regions": [{"detection_id": i*10, "animal": animal, "repositioned": i == 3}]}
              for i, animal in enumerate(["a", "b", "b", None], 1)]
    photos = []
    for i in range(1, 5):
        subject = {"detection_id": i*10, "identity": "taxon:1", "basis": "agreement",
                   "sources": [{"key": "taxon:1", "model": "A", "score": .9 if i < 4 else .6}]}
        if i == 2:
            subject.update(basis="track_support", support=members[0])
        photos.append({"photo_id": i, "complete": True, "subjects": [subject], "unlocalized": []})
    proposal = {"task": "species", "blind": True, "photo_ids": [1, 2, 3, 4],
                "prediction": {"tracks": [{"members": members}], "photos": photos}}
    result = compare(proposal, labels, "A")
    assert result["tracking"]["wrong_links"] == result["tracking"]["correct_links"] == 1
    assert result["tracking"]["wrong_subject_transfers"] == result["tracking"]["repositioned"] == 1
    assert result["proposed"]["negative_photos_with_additions"] == 1
    assert result["baseline"]["0.85"]["precision"] == 1
    assert result["baseline"]["0.95"]["unresolved"] == 4
    with pytest.raises(ValueError):
        compare(proposal, labels[1:], "A")


def test_failed_verification_rolls_back_every_photo_and_receipt(review, proposal, monkeypatch):
    from web import import_batches

    client, db, ids, scope, post, report = review
    packet, validation = proposal
    monkeypatch.setattr(import_policy, "SPECIES_VALIDATION", validation)
    mode(review, "species", "assist")
    ready = post(PROPOSE, operation="preview", action="species", group_key="group")
    apply_assignments = import_batches.apply_assignments

    def incomplete(*args, **kwargs):
        result = apply_assignments(*args, **kwargs)
        result["changed_photo_ids"].pop()
        return result

    monkeypatch.setattr(import_batches, "apply_assignments", incomplete)
    post(APPLY, 409, actor="agent", mode="assist", token=ready["token"])
    assert all(not db.species_provenance.assignments(pid) for pid in ids)
    assert report()["review"]["verified_writes"] == 0
    assert report()["revision"] == 0


def test_unverified_clients_cannot_report_automatic_edits_or_enable_a_release(review, proposal, monkeypatch):
    client, db, ids, scope, post, report = review
    _, validation = proposal
    monkeypatch.setattr(import_policy, "SPECIES_VALIDATION", validation)
    policy = report()["review"]["policies"]["species"]
    response = client.post("/api/v1/review/imports/proposals", headers={"X-Vireo-Token": "test-token-123"},
                           json={**scope, "action": "species", "operation": "mode", "mode": "automatic",
                                 "release": policy["release"], "choice_id": policy["choice_id"]})
    assert response.status_code == 400
    post(BASE + "/activity", 400, actor="agent", task="species", photo_ids=ids, request_id="not-verified",
         activity="automate", expected_revision=0)
    assert report()["revision"] == 0
