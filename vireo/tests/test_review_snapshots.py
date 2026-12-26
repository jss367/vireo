"""Catalog review snapshots and conditional edits against a disposable library."""

from pathlib import Path

import pipeline
import pytest
from library_setup import unlink_library_folders
from pipeline_locks import acquire_workspace_regroup
from services.review_groups import grouping_jobs

TOKEN = {"X-Vireo-Token": "test-token-123"}
PHOTOS = "/api/v1/review/photos"
GROUPS = "/api/v1/review/groups"


@pytest.fixture()
def review(app_and_db):
    app, db = app_and_db
    ids = sorted(p["id"] for p in db.photos.list_page())
    collection = db.collections.add_import("Batch", ids[:2])
    db.commit()
    scope = {"expected_workspace_id": db.catalog_key, "collection_id": collection}
    return app.test_client(), db, ids, scope


def snapshot(client, db, ids):
    response = client.post(PHOTOS, headers=TOKEN, json={
        "expected_workspace_id": db.catalog_key, "photo_ids": ids, "include": ["subject", "quality"]})
    assert response.status_code == 200, response.data
    assert response.cache_control.no_store
    return response.get_json()


def guard(response, kind="flag"):
    keys = response["guards"][kind]
    return {"version": response["guards"]["version"], "workspace_id": response["workspace_id"],
            "photos": {str(p["id"]): {k: p[k] for k in keys} for p in response["photos"]}}


def save(db, ids, bursts):
    pipeline.save_results_raw({"encounters": [{"photo_ids": ids, "bursts": [{"photo_ids": b} for b in bursts]}]},
                              str(Path(db._db_path).parent), db.catalog_key)


def test_review_rows_skip_disk_enrichment_and_reservation(review, monkeypatch):
    client, db, ids, _ = review
    pid = ids[0]
    assert client.post(f"/api/photos/{pid}/flag", json={"flag": "rejected", "source": "me"}).status_code == 200
    detail = client.get(f"/api/photos/{pid}").get_json()
    panel = client.get(f"/api/photos/{pid}/subjects").get_json()
    monkeypatch.setattr(client.application._job_runner, "workspace_mutation", lambda *a, **k: pytest.fail("reservation"))
    monkeypatch.setattr("web.photos._attach_photo_file_fields", lambda *a: pytest.fail("disk read"))
    data = snapshot(client, db, [ids[2], 9999, pid])
    assert [p["id"] for p in data["photos"]] == [ids[2], pid]
    assert data["unavailable"] == [9999]
    row = data["photos"][1]
    for key in ("flag", "rating", "flag_note", "quality_score", "path", "location", "location_status", "species_assignments"):
        assert row[key] == detail[key]
    assert row["disk_status"] == "unchecked" and row["file_hash"] is None
    assert all(row["subject"][key] == panel[key] for key in ("primary_detection_id", "selection", "choice_unavailable"))
    assert client.post(PHOTOS, json={}).status_code == 401
    basic = client.post(PHOTOS, headers=TOKEN, json={
        "expected_workspace_id": db.catalog_key, "photo_ids": [pid]}).get_json()["photos"][0]
    assert "subject" not in basic and "quality_score" not in basic


@pytest.mark.parametrize("values", [{"photo_ids": ids} for ids in ([], [True], [0], [2**63], [1, 1], list(range(1, 202)))]
                         + [{"include": ["gps"]}, {"include": "subject"}, {"scope": 2}])
def test_invalid_selection(review, values):
    client, db, ids, _ = review
    assert client.post(PHOTOS, headers=TOKEN, json={
        "expected_workspace_id": db.catalog_key, "photo_ids": ids, **values}).status_code == 400


def test_scope_is_bound_to_catalog_key(review):
    client, db, ids, scope = review
    missing = client.post(PHOTOS, headers=TOKEN, json={"photo_ids": ids})
    assert missing.status_code == 400
    assert missing.get_json()["code"] == "invalid_workspace"
    assert "catalog key" in missing.get_json()["error"]
    wrong = db.catalog_key + 1
    assert client.post(PHOTOS, headers=TOKEN, json={"expected_workspace_id": wrong, "photo_ids": ids}).status_code == 409
    for extra, status in [({"expected_workspace_id": wrong}, 409), ({"collection_id": 99999}, 409),
                          ({"photo_ids": 1}, 400), ({"collection_id": 0}, 400)]:
        assert client.get(GROUPS, headers=TOKEN, query_string={**scope, **extra}).status_code == status
    visual = db.collections.add("Visual", "[]", visual_json='{"prompt":"birds"}')
    db.commit()
    assert client.get(GROUPS, headers=TOKEN, query_string={**scope, "collection_id": visual}).status_code == 400
    unlink_library_folders(db)
    response = client.post(PHOTOS, headers=TOKEN, json={"expected_workspace_id": db.catalog_key, "photo_ids": ids})
    assert response.get_json()["unavailable"] == ids
    assert response.get_json()["photos"] == []


def test_group_read_is_advisory_and_preserves_neighbors(review, monkeypatch):
    client, db, ids, scope = review
    a, b, c = ids
    save(db, [c, a, 9999], [[c, a, 9999]])
    monkeypatch.setattr(pipeline, "load_results", lambda *a, **k: pytest.fail("rescore"))
    with acquire_workspace_regroup(db.catalog_key):
        response = client.get(GROUPS, headers=TOKEN, query_string=scope)
    assert response.cache_control.no_store
    body = response.get_json()
    assert set(body["photo_ids"]) == {a, b}
    assert body["ungrouped"] == [b]
    assert body["encounters"][0]["photo_ids"] == [c, a]
    assert body["encounters"][0]["bursts"][0]["photo_ids"] == [c, a]
    assert body["jobs"] == []


def test_unavailable_groups_do_not_modify_saved_file(review):
    client, db, ids, scope = review
    path = Path(db._db_path).parent / f"pipeline_results_ws{db.catalog_key}.json"
    for content in [None, "{", '{"encounters":[{"photo_ids":[1]},{"photo_ids":[1]}]}',
                    '{"encounters":[{"photo_ids":[888]}]}']:
        if content:
            path.write_text(content)
        body = client.get(GROUPS, headers=TOKEN, query_string=scope).get_json()
        assert body["error"] == "Grouping unavailable" and body["reason"]
        assert (path.read_text() if path.exists() else None) == content


def test_pipeline_job_hints_include_identification_and_paused_jobs():
    def job(name, status="running", workspace=1, kind="pipeline", **config):
        return {"id": name, "type": kind, "workspace_id": workspace, "status": status, "config": config}

    jobs = [job("a", "paused", skip_regroup=True, review_mode="species"), job("b", "queued", kind="regroup"),
            job("c", "pausing"), job("d", "completed"), job("e", workspace=2), job("f", skip_regroup=True)]
    assert [j["id"] for j in grouping_jobs(jobs, 1)] == ["a", "b", "c"]


def test_guarded_write_rechecks_split_and_fails_fast_when_busy(review):
    client, db, ids, scope = review
    a, b, c = ids
    save(db, ids, [ids])
    enc = client.get(GROUPS, query_string=scope, headers=TOKEN).get_json()["encounters"][0]
    observed = guard(snapshot(client, db, [a, b]))
    observed.update(collection_id=scope["collection_id"], groups=[enc["digest"]])
    body = {"photo_ids": [a, b], "flag": "flagged", "observed_review": observed, "source": "reviewer"}
    with acquire_workspace_regroup(db.catalog_key):
        assert client.post("/api/batch/flag", json=body).get_json()["code"] == "grouping_busy"
    save(db, ids, [[a, b], [c]])
    response = client.post("/api/batch/flag", json=body)
    assert response.status_code == 409 and response.get_json()["code"] == "grouping_changed"
    assert db.edit_history.list_recent() == []
    save(db, ids, [ids])
    assert client.post("/api/batch/flag", json=body).get_json()["updated"] == 2
    assert len(db.edit_history.list_recent()) == 1
    assert client.post("/api/undo").status_code == 200
    assert db.photos.get(a)["flag"] == "none"


@pytest.mark.parametrize("change", ["rating", "subject", "flag_note", "membership"])
def test_stale_flag_evidence_never_partially_saves(review, change, monkeypatch):
    client, db, ids, scope = review
    a, b, c = ids
    targets = [a, c] if change == "membership" else [a, b]
    observed = guard(snapshot(client, db, targets))
    observed["collection_id"] = scope["collection_id"]
    if change == "rating":
        db.photo_review.set_rating(b, 4)
        db.commit()
    elif change == "subject":
        monkeypatch.setattr("web.review_snapshots.get_detections_for_photos", lambda db, ids: {
            b: [{"id": 4, "detector_model": "test", "category": "animal"}]})
    elif change == "flag_note":
        observed["photos"][str(b)]["flag_note"] = {"source": "previous"}
    response = client.post("/api/batch/flag", json={"photo_ids": targets, "flag": "flagged", "observed_review": observed})
    assert response.status_code == 409
    assert response.get_json()["photo_ids"] == [targets[-1]]
    assert db.photos.get(a)["flag"] == "none" and db.edit_history.list_recent() == []


def test_observed_flags_need_exact_targets(review):
    client, db, ids, _ = review
    body = {"flag": "flagged", "photo_ids": ids, "observed_flags": {str(pid): "none" for pid in ids}}
    assert client.post("/api/batch/flag", json={**body, "observed_flags": {}}).status_code == 400
    assert client.post("/api/batch/flag", json=body).status_code == 200
    assert client.post("/api/batch/flag", json=body).status_code == 409


def test_location_guard_checks_every_target_before_writing(review):
    client, db, ids, _ = review
    observed = guard(snapshot(client, db, ids), "location")
    body = {"photo_ids": ids, "name": "Lake", "observed_review": observed}
    assert client.post("/api/batch/location/text", json=body).status_code == 200
    assert client.post("/api/batch/location/text", json={**body, "name": "Park"}).status_code == 409
    state = snapshot(client, db, ids)
    assert all(p["location"]["name"] == "Lake" for p in state["photos"])
    observed = guard(snapshot(client, db, ids[:1]), "location")
    db.conn.execute("UPDATE photos SET latitude=2, longitude=3 WHERE id=?", (ids[0],))
    db.commit()
    response = client.post(f"/api/photos/{ids[0]}/location/text", json={"name": "Park", "observed_review": observed})
    assert response.status_code == 409 and len(db.edit_history.list_recent()) == 1


def test_guard_uses_the_selected_reviewer_revision_and_refuses_unavailable_choice(client_with_photo):
    from reviewer_helpers import confirmed_reviewer_box

    app, db, pid = client_with_photo
    client = app.test_client()
    chosen = confirmed_reviewer_box(db, pid, dict(x=.1, y=.2, w=.1, h=.2))
    before = snapshot(client, db, [pid])
    panel = client.get(f"/api/photos/{pid}/subjects").get_json()
    assert before["photos"][0]["subject"] == {
        "primary_detection_id": chosen, "revision": panel["subjects"][0]["revision"],
        "selection": "manual", "choice_unavailable": False}
    db.conn.execute("UPDATE detections SET box_x=.2 WHERE id=?", (chosen,))
    db.commit()
    url = f"/api/photos/{pid}/flag"
    assert client.post(url, json={"flag": "rejected", "observed_review": guard(before)}).status_code == 409
    db.detections.clear(pid)
    db.commit()
    after = snapshot(client, db, [pid])
    assert after["photos"][0]["subject"]["choice_unavailable"]
    assert client.post(url, json={"flag": "rejected", "observed_review": guard(after)}).status_code == 409
    assert db.photos.get(pid)["flag"] == "none"


def test_review_guard_rejects_partial_and_unknown_conditions(review):
    client, db, ids, scope = review
    pid = ids[0]
    observed = guard(snapshot(client, db, [pid]))
    for invalid in [None, {}, {**observed, "version": 2}, {**observed, "groups": []},
                    {**observed, "future_check": 23}, {**observed, "photos": {}}]:
        response = client.post(f"/api/photos/{pid}/flag", json={"flag": "flagged", "observed_review": invalid})
        assert response.status_code == 400
    assert db.edit_history.list_recent() == []
