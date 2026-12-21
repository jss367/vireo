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
    scope = dict(expected_workspace_id=db.active_workspace_id, run_key="run-1",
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


def test_report_cannot_cross_workspace_or_reused_photo_id(batch):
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
    other = db.create_workspace("Other")
    db.commit()
    assert client.post(f"/api/workspaces/{other}/activate").status_code == 200
    post(client, ACTIVITY, event(scope, ids, 1), 409)
    wrong = {**scope, "expected_workspace_id": other}
    post(client, ACTIVITY, event(wrong, ids, 1), 404)
    post(client, PATH, wrong, 409)
    assert client.get(PATH, headers=TOKEN, query_string={"expected_workspace_id": other}).json["runs"] == []


def test_history_page_and_cursor(batch):
    client, db, ids, scope = batch
    assert b"No review reports yet" in client.get("/import/reviews").data
    assert b"/import/reviews" in client.get("/import").data
    for n in range(11):
        post(client, PATH, {**scope, "run_key": f"review-{n}"})
    query = {"expected_workspace_id": db.active_workspace_id}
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
    scope = dict(expected_workspace_id=db.active_workspace_id, run_key="example",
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
    ws = db.ensure_default_workspace()
    db.set_active_workspace(ws)
    db.collections.add_import("Old import", [])
    db.commit()
    db.close()
    with sqlite3.connect(catalog) as conn:
        for table in ("events", "reports", "members"):
            conn.execute(f"DROP TABLE import_review_{table}")
        conn.execute("DROP TABLE import_reviews")
        conn.execute("PRAGMA user_version=75")
    schema.ensure_schema(catalog)
    db = Database(catalog)
    try:
        db.set_active_workspace(ws)
        assert db.import_reviews.recent(100, 1) == []
        assert any(c["name"] == "Old import" for c in db.collections.list_all())
    finally:
        db.close()
