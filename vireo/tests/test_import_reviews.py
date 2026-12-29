"""A review report counts judgments, not file reads, predictions or edits."""

import pytest
from services import import_reviews

TOKEN = {"X-Vireo-Token": "test-token-123"}
PATH = "/api/v1/review/imports"
ACTIVITY = PATH + "/activity"


@pytest.fixture
def batch(app_and_db):
    app, db = app_and_db
    ids = sorted(p["id"] for p in db.photos.list_page())
    collections = [db.collections.add_import("Original", ids[:2]),
                   db.collections.add_import("Retry", ids[1:])]
    db.commit()
    scope = dict(expected_workspace_id=db.catalog_key, run_key="run-1",
                 collection_ids=collections, tasks=["quality", "species"])
    return app.test_client(), db, ids, scope


def post(client, path, body, status=200):
    response = client.post(path, headers=TOKEN, json=body)
    assert response.status_code == status, response.data
    return response.get_json()


def summary(client, scope):
    response = client.get(PATH, headers=TOKEN, query_string={
        k: scope[k] for k in ("expected_workspace_id", "run_key")})
    assert response.status_code == 200, response.data
    assert response.cache_control.no_store
    return response.get_json()


def event(scope, ids, rev, activity="decide", task="quality", actor="agent"):
    return dict(expected_workspace_id=scope["expected_workspace_id"], run_key=scope["run_key"],
                request_id=f"batch-{rev}", photo_ids=ids, expected_revision=rev,
                task=task, actor=actor, activity=activity)


def test_review_start_unions_offline_recovery_and_freezes_scope(batch):
    client, db, ids, scope = batch
    db.conn.execute("UPDATE folders SET status='missing'")
    db.commit()
    result = post(client, PATH, scope)
    assert result["photo_count"] == 3 and result["revision"] == 0
    assert result["app_version"]
    db.collections.update(scope["collection_ids"][0], rules_json="[]")
    db.commit()
    assert post(client, PATH, {**scope, "tasks": ["species", "quality"]}) == result
    post(client, PATH, {**scope, "run_key": "new"}, 409)
    post(client, PATH, {**scope, "tasks": ["quality"]}, 409)
    before = summary(client, scope)
    assert before["by_task"]["quality"]["outcomes"]["pending"] == 3
    assert before["overall"]["completed"] == before["overall"]["vireo_handled"] == 0
    post(client, ACTIVITY, event(scope, ids, 0, "inspect"))
    assert summary(client, scope)["overall"]["agent_per_1000"] == 1000


def test_no_edit_review_and_handoff(batch):
    client, db, ids, scope = batch
    flags = [p["flag"] for p in db.photos.list_page()]
    post(client, PATH, scope)
    for rev, (subset, activity, task, actor) in enumerate([
        (ids[:1], "decide", "quality", "agent"),
        (ids[1:2], "defer", "quality", "agent"),
        (ids[:1], "audit", "quality", "agent"),
        (ids, "approve_batch", "species", "photographer"),
        (ids[1:2], "decide", "quality", "photographer"),
        (ids[2:], "approve_batch", "quality", "agent"),
        (ids[2:], "audit", "species", "agent"),
    ]):
        post(client, ACTIVITY, event(scope, subset, rev, activity, task, actor))
    report = summary(client, scope)
    assert report["revision"] == 7
    assert report["overall"] == dict(completed=3, vireo_handled=1, vireo_percent=33.33,
                                     inspected=dict(agent=3, photographer=1), agent_per_1000=1000)
    q = report["by_task"]["quality"]
    assert q["outcomes"] == dict(agent=1, photographer=1, approved=1, unresolved=0,
                                unknown=0, pending=0, deferred=0)
    assert q["report_counts"] == {"agent": 3, "photographer": 1}
    assert q["agent_per_1000"] == 666.7 and q["audit_inspections"] == 1
    assert report["by_task"]["species"]["vireo_handled"] == 3
    assert flags == [p["flag"] for p in db.photos.list_page()]
    post(client, ACTIVITY, event(scope, ids[2:], 7, "reopen"))
    assert summary(client, scope)["overall"]["completed"] == 2
    post(client, ACTIVITY, event(scope, ids[2:], 8, "decide", actor="photographer"))
    assert summary(client, scope)["overall"]["vireo_handled"] == 0


def test_retry_conflicts_and_cross_task_deduplication(batch):
    client, db, ids, scope = batch
    post(client, PATH, scope)
    first = event(scope, ids[:2], 0)
    post(client, ACTIVITY, first)
    post(client, ACTIVITY, event(scope, ids[1:2], 1, "unresolved", "species"))
    retry = post(client, ACTIVITY, {**first, "photo_ids": ids[:2][::-1]})
    assert retry == {"duplicate": True, "revision": 2, "recorded_revision": 1}
    post(client, ACTIVITY, {**first, "activity": "defer"}, 409)
    post(client, ACTIVITY, {**first, "request_id": "old"}, 409)
    post(client, ACTIVITY, event(scope, [ids[1], 99999], 2), 409)
    report = summary(client, scope)
    assert report["revision"] == 2
    assert report["overall"]["inspected"]["agent"] == 2
    assert report["overall"]["completed"] == 0
    assert report["by_task"]["species"]["outcomes"]["unresolved"] == 1
    assert report["by_task"]["quality"]["report_counts"]["agent"] == 2


def test_actor_dependencies_and_silent_clients(batch):
    client, db, ids, scope = batch
    post(client, PATH, scope)
    post(client, ACTIVITY, event(scope, ids[:1], 0, "inspect"))
    post(client, ACTIVITY, event(scope, ids[1:2], 1, "assist"))
    post(client, ACTIVITY, event(scope, ids[:2], 2, "approve_batch"))
    post(client, ACTIVITY, event(scope, ids[2:], 3, "unknown"))
    post(client, ACTIVITY, event(scope, ids[2:], 4, "approve_batch"))
    quality = summary(client, scope)["by_task"]["quality"]
    assert quality["inspected"]["agent"] == 1
    assert quality["outcomes"]["agent"] == 2
    assert quality["outcomes"]["unknown"] == 1
    assert quality["vireo_percent"] == 0


def test_report_cannot_cross_catalog_or_reused_photo_id(batch):
    client, db, ids, scope = batch
    assert client.post(PATH, json=scope).status_code == 401
    post(client, PATH, scope)
    post(client, ACTIVITY, event(scope, ids, 0, "decide"))
    db.conn.execute("DELETE FROM photos WHERE id=?", (ids[-1],))
    db.conn.execute("INSERT INTO photos(id,folder_id,filename,extension) SELECT ?,folder_id,'new.jpg','.jpg' "
                    "FROM photos LIMIT 1", (ids[-1],))
    db.commit()
    post(client, ACTIVITY, event(scope, ids[-1:], 1), 409)
    assert summary(client, scope)["overall"]["inspected"]["agent"] == 3
    wrong = {**scope, "expected_workspace_id": db.catalog_key + 1}
    post(client, ACTIVITY, event(wrong, ids, 1), 409)
    post(client, PATH, wrong, 409)
    assert client.get(PATH, headers=TOKEN, query_string={"expected_workspace_id": db.catalog_key + 1}).status_code == 409


def test_history_page_and_cursor(batch):
    client, db, ids, scope = batch
    assert b"No review reports yet" in client.get("/import/reviews").data
    assert b"/import/reviews" in client.get("/import").data
    for n in range(11):
        post(client, PATH, {**scope, "run_key": f"review-{n}"})
    query = {"expected_workspace_id": db.catalog_key}
    page = client.get(PATH, headers=TOKEN, query_string=query).json
    assert len(page["runs"]) == 10
    assert page["runs"][0]["run_key"] == "review-10"
    older = client.get(PATH, headers=TOKEN, query_string=dict(query, before=page["next_before"])).json
    assert [r["run_key"] for r in older["runs"]] == ["review-0"]
    assert older["next_before"] is None
    assert client.get(PATH, headers=TOKEN, query_string=dict(query, before="-1")).status_code == 400
    html = client.get("/import/reviews")
    assert b"/static/import-reviews.js" in html.data and html.cache_control.no_store
    history = client.get("/api/review/imports", query_string=query)
    assert history.json == page and history.cache_control.no_store


def test_one_hundred_photo_example_and_rollback(db, tmp_path):
    from services import workspace_folders
    folder = workspace_folders.add_folder(db, str(tmp_path), name="shoot")
    db.conn.executemany("INSERT INTO photos(folder_id,filename,extension) VALUES(?, ?, '.jpg')",
                        [(folder, f"{n}.jpg") for n in range(100)])
    ids = [r[0] for r in db.conn.execute("SELECT id FROM photos WHERE folder_id=?", (folder,))]
    cid = db.collections.add_import("Shoot", ids)
    db.commit()
    scope = dict(expected_workspace_id=db.catalog_key, run_key="example",
                 collection_ids=[cid], tasks=["quality"])
    with db.transaction(immediate=True):
        import_reviews.start(db, scope, "test", None)
        import_reviews.record(db, event(scope, ids[:8], 0))
        import_reviews.record(db, event(scope, ids, 1, "approve_batch"))
    with pytest.raises(RuntimeError), db.transaction(immediate=True):
        import_reviews.record(db, event(scope, ids[:2], 2, "audit"))
        raise RuntimeError("interrupted")
    report = import_reviews.scorecard(db, import_reviews.lookup(db, "example"))
    assert report["revision"] == 2
    assert report["overall"]["vireo_percent"] == 92
    assert report["overall"]["agent_per_1000"] == 80
    assert report["by_task"]["quality"]["batch_approvals"] == 1


def test_bad_inputs_leave_no_measurements(batch):
    client, db, ids, scope = batch
    for changes in ({"run_key": "../../wrong"}, {"tasks": []}, {"collection_ids": [True]},
                    {"collection_ids": [2**64]}, {"tasks": ["quality", "quality"]}, {"extra": True}):
        post(client, PATH, {**scope, **changes}, 400)
    post(client, PATH, scope)
    for changes in ({"actor": "vireo"}, {"task": []}, {"activity": "auto"}, {"photo_ids": [True]},
                    {"photo_ids": ids * 2}, {"photo_ids": []}, {"expected_revision": False}, {"prompt": "no"}):
        post(client, ACTIVITY, {**event(scope, ids, 0), **changes}, 400)
    assert summary(client, scope)["revision"] == 0


def test_approval_does_not_clear_outstanding_exceptions(batch):
    client, db, ids, scope = batch
    post(client, PATH, scope)
    for rev, activity in enumerate(("defer", "unresolved", "unknown")):
        post(client, ACTIVITY, event(scope, [ids[rev]], rev, activity))
    post(client, ACTIVITY, event(scope, ids, 3, "approve_batch"))
    report = summary(client, scope)["by_task"]["quality"]
    assert report["completed"] == 0
    assert report["outcomes"]["unresolved"] == report["outcomes"]["deferred"] == report["outcomes"]["unknown"] == 1
    post(client, ACTIVITY, event(scope, ids, 4, "decide"))
    assert summary(client, scope)["by_task"]["quality"]["completed"] == 3


def test_narrow_run_cannot_accept_other_tasks_or_visible_outsiders(batch):
    client, db, ids, scope = batch
    only = {**scope, "collection_ids": scope["collection_ids"][:1], "tasks": ["species"]}
    post(client, PATH, only)
    post(client, ACTIVITY, event(scope, ids[:1], 0), 400)
    post(client, ACTIVITY, event(scope, ids, 0, task="species"), 409)
    assert summary(client, scope)["revision"] == 0
    post(client, ACTIVITY, event(scope, ids[:2], 0, task="species"))
    result = summary(client, scope)
    assert result["overall"]["completed"] == result["photo_count"] == 2
    assert set(result["by_task"]) == {"species"}


def test_upgrade_adds_empty_review_history_without_inferring_decisions(tmp_path):
    import sqlite3

    import schema
    from db import Database

    catalog = str(tmp_path / "upgrade.db")
    db = Database(catalog)
    ws = db.catalog_key
    db.verify_catalog_key(ws)
    db.collections.add_import("Old import", [])
    db.commit()
    db.close()
    with sqlite3.connect(catalog) as conn:
        for table in ("checks", "events", "reports", "members"):
            conn.execute(f"DROP TABLE import_review_{table}")
        conn.execute("DROP TABLE import_reviews")
        conn.execute("PRAGMA user_version=75")
    schema.ensure_schema(catalog)
    db = Database(catalog)
    try:
        db.verify_catalog_key(ws)
        assert db.import_reviews.recent(100, 1) == []
        assert any(c["name"] == "Old import" for c in db.collections.list_all())
    finally:
        db.close()


QUEUE = PATH + "/queue"


def queue(client, scope, task="quality", *, status=200, **more):
    query = {k: scope[k] for k in ("expected_workspace_id", "run_key")}
    response = client.get(QUEUE, headers=TOKEN, query_string={**query, "task": task, **more})
    assert response.status_code == status, response.data
    if status == 200:
        assert response.cache_control.no_store
    return response.get_json()


def save_bursts(db, ids, bursts):
    from pathlib import Path

    import pipeline

    pipeline.save_results_raw({"encounters": [{"photo_ids": ids, "bursts": bursts}]},
                              str(Path(db._db_path).parent), db.catalog_key)


def add_subject(db, pid):
    db.conn.execute(
        "INSERT INTO detections(photo_id, detector_model, detector_confidence, category, box_x, box_y, box_w, box_h) "
        "VALUES (?, 'animal-detector', .95, 'animal', .1, .2, .4, .6)", (pid,))


def test_resume_whole_bursts_and_scope_changes(batch):
    client, db, ids, scope = batch
    a, b, c = ids
    save_bursts(db, ids, [[a, b], [c]])
    add_subject(db, b)
    add_subject(db, c)
    db.commit()
    post(client, PATH, scope)
    first = queue(client, scope, limit=1)
    assert first["counts"]["by_status"]["unstarted"] == 2
    assert first["counts"]["affected_frames"] == 2
    group, = first["groups"]
    assert group["missing_subject_ids"] == [a]
    assert "missing subjects" in group["next_action"]
    assert group["inspectable_subject_ids"] == [b]
    assert group["photo_ids"] == [a, b]
    assert queue(client, scope, cursor=first["next_cursor"])["groups"][0]["photo_ids"] == [c]
    assert queue(client, scope, show="blocked")["groups"] == [group]
    for task in ("quality", "species"):
        ready, = queue(client, scope, task, show="ready")["groups"]
        assert ready["photo_ids"] == [c]
        assert ready["next_action"] == ""
    queue(client, scope, "species", cursor=first["next_cursor"], status=409)
    queue(client, scope, show="all", cursor=first["next_cursor"], status=409)
    post(client, ACTIVITY, event(scope, [a, b], 0, "defer"))
    post(client, ACTIVITY, event(scope, [c], 1))
    queue(client, scope, group_key=group["key"], status=409)
    queue(client, scope, cursor=first["next_cursor"], status=409)
    resumed = queue(client, scope)
    assert resumed["counts"]["by_status"]["completed"] == 1
    assert resumed["counts"]["by_status"]["deferred"] == 1
    assert len(resumed["groups"]) == 1
    post(client, ACTIVITY, event(scope, [b], 2))
    group, = queue(client, scope)["groups"]
    assert group["pending_ids"] == [a] and group["photo_ids"] == [a, b]
    save_bursts(db, ids, [ids])
    queue(client, scope, group_key=group["key"], status=409)
    assert queue(client, scope)["groups"][0]["photo_ids"] == ids


def test_queue_never_includes_neighbors_or_reused_ids(batch):
    client, db, ids, scope = batch
    scope["collection_ids"] = scope["collection_ids"][1:]
    post(client, PATH, scope)
    save_bursts(db, ids, [ids])
    group, = queue(client, scope)["groups"]
    assert group["partial"] and group["photo_ids"] == ids[1:]
    assert queue(client, scope, show="ready")["groups"] == []
    assert queue(client, scope, group_key=group["key"])["evidence"]["comparison"]["ranked_candidate_id"] is None
    db.conn.execute("DELETE FROM photos WHERE id=?", (ids[-1],))
    db.conn.execute("INSERT INTO photos(id,folder_id,filename,extension) SELECT ?,folder_id,'new.jpg','.jpg' "
                    "FROM photos LIMIT 1", (ids[-1],))
    db.commit()
    result = queue(client, scope)
    assert result["unavailable"] == 1
    assert result["groups"][0]["photo_ids"] == ids[1:2]
    queue(client, scope, group_key=group["key"], status=409)
    queue(client, scope, expected_workspace_id=99999, status=409)
    assert client.get(QUEUE).status_code == 401


def test_queue_reports_corrections_and_pending_sidecars(batch):
    client, db, ids, scope = batch
    a, b, c = ids
    save_bursts(db, ids, [ids])
    post(client, PATH, scope)
    first = event(scope, ids, 0)
    post(client, ACTIVITY, first)
    post(client, ACTIVITY, event(scope, ids, 1, task="species"))
    assert not queue(client, scope)["groups"]
    db.conn.execute("UPDATE photos SET flag='picked' WHERE id=?", (a,))
    db.conn.execute("UPDATE photos SET latitude=42.12345,longitude=-50.54321 WHERE id=?", (b,))
    species = db.conn.execute("INSERT INTO keywords(name,is_species) VALUES('Kestrel',1)").lastrowid
    db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES(?,?)", (c, species))
    db.conn.execute("INSERT INTO pending_changes(photo_id,change_type,workspace_id) VALUES(?,'flag',?)",
                    (a, db.catalog_key))
    db.commit()
    post(client, ACTIVITY, first)
    post(client, ACTIVITY, event(scope, ids, 2, "approve_batch"))
    quality = queue(client, scope)
    changed, = quality["groups"]
    assert changed["changed"] == {str(a): ["quality"], str(b): ["location"]}
    assert changed["sidecar_pending_ids"] == [a]
    assert changed["status"] == "changed"
    assert "42.12345" not in str(quality)
    assert queue(client, scope, "species")["groups"][0]["changed"] == {str(b): ["location"], str(c): ["species"]}
    post(client, ACTIVITY, event(scope, [a, b], 3, actor="photographer"))
    assert queue(client, scope)["groups"] == []
    assert summary(client, scope)["by_task"]["quality"]["outcomes"]["photographer"] == 2


def test_location_baseline_follows_assigned_place_coordinates(batch):
    client, db, ids, scope = batch
    place = db.conn.execute("INSERT INTO keywords(name,type,latitude,longitude) "
                            "VALUES('Marsh','location',10.5,20.5)").lastrowid
    db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES(?,?)", (ids[0], place))
    db.commit()
    post(client, PATH, scope)
    rid = db.import_reviews.find(scope["run_key"])["id"]
    before = import_reviews.catalog(db, rid, ids[:1])[ids[0]]["location"]
    db.conn.execute("UPDATE keywords SET latitude=11.5,longitude=21.5 WHERE id=?", (place,))
    db.commit()
    assert import_reviews.catalog(db, rid, ids[:1])[ids[0]]["location"] != before


@pytest.mark.parametrize("task", ["quality", "species"])
def test_queue_evidence_read_only_and_retry_guards(batch, task):
    client, db, ids, scope = batch
    save_bursts(db, ids, [ids])
    add_subject(db, ids[1])
    db.commit()
    post(client, PATH, scope)
    post(client, ACTIVITY, event(scope, ids[:1], 0, task=task))
    old = summary(client, scope)
    group, = queue(client, scope, task)["groups"]
    detail = queue(client, scope, task, group_key=group["key"])
    data = detail["evidence"]
    frames = data["frames"]
    assert [row["id"] for row in frames] == ids
    assert not frames[0]["pending"] and frames[1]["pending"]
    region = frames[1]["regions"][0]
    assert region["crop_url"] == f"/photos/{ids[1]}/crop?detection_id={region['id']}"
    assert all(row["preview_url"] and row["focus_crop_url"] for row in frames)
    if task == "quality":
        assert data["comparison"]["incomplete"] and not data["comparison"]["ranked_candidate_id"]
    else:
        assert frames[0]["species"]["review_reasons"]
    assert ids[0] not in data["retryable_ids"] and ids[2] in data["retryable_ids"]
    retry = dict(expected_workspace_id=db.catalog_key, photo_ids=[ids[0]], import_review=dict(
        task=task, run_key=scope["run_key"], group_key=group["key"], evidence_version=data["version"]))
    path = "/api/v1/photos/analysis-retry"
    post(client, path, retry, 409)
    retry["import_review"]["evidence_version"] = "expired"
    post(client, path, {**retry, "photo_ids": ids[2:]}, 409)
    assert summary(client, scope) == old


def test_queue_missing_grouping_offline_and_invalid_requests(batch):
    client, db, ids, scope = batch
    db.conn.execute("UPDATE folders SET status='missing'")
    db.commit()
    post(client, PATH, scope)
    data = queue(client, scope)
    assert data["grouping_error"] and data["counts"]["ungrouped"] == 3
    assert data["groups"][0]["offline_ids"] == ids[:1]
    detail = queue(client, scope, group_key=data["groups"][0]["key"])
    assert detail["evidence"]["frames"][0]["analysis"] is None
    assert not detail["evidence"]["retryable_ids"]
    for invalid in ({"limit": 0}, {"limit": "bad"}, {"limit": 51}, {"limit": 1, "group_key": "x"},
                    {"n": 1}, {"show": "x"}, {"task": "location"}):
        queue(client, scope, status=400, **invalid)


def test_queue_reports_only_scoped_import_attempts_and_transfers(batch):
    import json

    client, db, ids, scope = batch
    first, second = scope["collection_ids"]
    other = db.collections.add_import("Unrelated", ids)
    for name, cid, parent in [("original", first, None), ("retry", second, "original"), ("unrelated", other, None)]:
        result = {"collection_id": cid, "verified": 1, "copied": 2, "failed": 1, "unsafe_files": ["private"]}
        db.conn.execute(
            "INSERT INTO job_history(id,type,workspace_id,status,result,config) VALUES(?, 'import', ?, 'failed', ?, ?)",
            (name, db.catalog_key, json.dumps(result), json.dumps({"parent_import_job_id": parent})))
        db.pending_archives.register(name, "private", "private", {})
        db.pending_archives.attach_collection(cid, name)
    db.commit()
    post(client, PATH, scope)
    data = queue(client, scope)["recovery"]
    reports = {j["id"]: j for j in data["import_attempts"]}
    assert set(reports) == {"original", "retry"} and reports["retry"]["retry_of"] == "original"
    assert reports["retry"]["verified"] == 1 and reports["original"]["failed"] == 1
    assert {a["collection_id"] for a in data["archives"]} == {first, second}
    assert "private" not in str(data)
    assert set(data["storage"]) >= {"catalog", "media", "models"}
    desktop = client.get("/import/reviews/queue")
    assert desktop.cache_control.no_store and b"/static/import-review-queue.js" in desktop.data


def test_pre_queue_decisions_lack_a_catalog_baseline(batch):
    client, db, ids, scope = batch
    post(client, PATH, scope)
    post(client, ACTIVITY, event(scope, ids, 0))
    db.conn.execute("DELETE FROM import_review_checks")
    db.commit()
    assert queue(client, scope)["counts"]["unchecked"] == len(ids)
    post(client, ACTIVITY, event(scope, ids[:1], 1))
    assert queue(client, scope)["counts"]["unchecked"] == len(ids) - 1


def test_species_comparison_keeps_whole_burst_across_evidence_batches(batch, monkeypatch):
    from services import species_review_evidence

    client, db, ids, scope = batch
    save_bursts(db, ids, [ids])
    monkeypatch.setattr(species_review_evidence, "MAX_REVIEW_PHOTOS", 2)
    add_subject(db, ids[-1])
    detection = db.conn.execute("SELECT max(id) FROM detections WHERE photo_id=?", (ids[-1],)).fetchone()[0]
    db.predictions.add(detection, "Robin", .9, "classifier")
    db.commit()
    post(client, PATH, scope)
    group, = queue(client, scope, "species", limit=1)["groups"]
    result = queue(client, scope, "species", group_key=group["key"])
    frames = result["evidence"]["frames"]
    assert [f["id"] for f in frames] == ids
    subject = frames[-1]["species"]["subjects"][0]
    assert subject["predictions"][0]["species"] == "Robin"
    assert not subject["propagation_verified"]


def test_saved_comparison_requires_the_current_quality_group(batch):
    client, db, ids, scope = batch
    save_bursts(db, ids, [ids])
    db.commit()
    post(client, PATH, scope)
    group, = queue(client, scope)["groups"]
    args = dict(group_key=group["key"], saved_subjects="{}")
    before = summary(client, scope)
    assert not queue(client, scope, **args)["saved_comparison"]["options"]
    species, = queue(client, scope, "species")["groups"]
    queue(client, scope, "species", group_key=species["key"], saved_subjects="{}", status=400)
    queue(client, scope, group_key=group["key"], saved_subjects='{"9999":123}', status=400)
    queue(client, scope, saved_subjects="{}", status=400)
    assert summary(client, scope) == before
