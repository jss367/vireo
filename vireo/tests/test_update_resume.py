"""Restart and Resume Jobs: what is saved, what starts again, what is reported."""

import json
import threading

import pytest
from job_runner.history import JobHistory
from services import update_resume
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client
from web import update_resume as web_resume

CONFIGS = {
    "previews": {"photo_ids": [1, 2], "collection_id": None},
    "duplicate-scan": {},
    "import": {},
}


def _headers(app):
    return {"X-Vireo-Token": app.config["API_TOKEN"]}


def _seed(db, job_id, kind, status="running", result=None):
    db.conn.execute(
        "INSERT INTO job_history (id, type, status, config, result, workspace_id, origin, started_at) "
        "VALUES (?, ?, ?, ?, ?, ?, 'user', '2026-01-01')",
        (job_id, kind, status, json.dumps(CONFIGS[kind]), result, db.catalog_key),
    )
    db.commit()


def _entry(job_id, name="Previews", resume="resume"):
    return {"id": job_id, "name": name, "resume": resume}


@pytest.fixture
def live_jobs(app_and_db):
    """One running job of each kind, released when the test ends."""
    app, db = app_and_db
    release = threading.Event()

    def work(job):
        assert release.wait(synchronization_timeout(10))
        return {}

    ids = {
        kind: app._job_runner.start(kind, work, config=config, workspace_id=db.catalog_key)
        for kind, config in CONFIGS.items()
    }
    yield ids
    release.set()
    for job_id in ids.values():
        wait_for_job_via_client(app.test_client(), job_id)


def test_readiness_says_how_each_job_starts_again(app_and_db, live_jobs):
    app, _ = app_and_db
    body = app.test_client().get("/api/v1/update-readiness", headers=_headers(app)).json
    assert {job["type"]: job["resume"] for job in body["blocking"]} == {
        "previews": "resume", "duplicate-scan": "restart", "import": None,
    }


@pytest.mark.parametrize("change", [{"ephemeral": True}, {"status": "pausing"}, {"workspace_id": -1}])
def test_plan_refuses_jobs_history_cannot_start_again(app_and_db, change):
    _, db = app_and_db
    job = {"type": "previews", "status": "running", "origin": "user",
           "workspace_id": db.catalog_key, "config": CONFIGS["previews"]}
    assert web_resume.resume_plan(job, db.catalog_key) == "resume"
    assert web_resume.resume_plan({**job, **change}, db.catalog_key) is None


def test_saves_only_named_jobs_that_can_start_again(app_and_db, live_jobs):
    app, db = app_and_db
    client = app.test_client()
    chosen = [live_jobs["previews"], live_jobs["import"], "gone"]
    response = client.post("/api/v1/update-resume", json={"job_ids": chosen}, headers=_headers(app))
    assert response.json == {"saved": [live_jobs["previews"]]}
    assert [job["id"] for job in update_resume.report(db)["jobs"]] == [live_jobs["previews"]]
    # The install failed, so the jobs are still running and must not start twice.
    assert client.delete("/api/v1/update-resume", headers=_headers(app)).status_code == 200
    assert update_resume.claim(db) == []


def test_save_requires_the_token_and_job_ids(app_and_db):
    app, _ = app_and_db
    client = app.test_client()
    assert client.post("/api/v1/update-resume", json={"job_ids": []}).status_code == 401
    assert client.post("/api/v1/update-resume", json={"job_ids": "a"}, headers=_headers(app)).status_code == 400


def test_interrupted_jobs_start_again_once_and_are_reported_once(app_and_db, monkeypatch):
    import web.job_launchers as launchers

    app, db = app_and_db
    calls = []

    def warm(job, media, **options):
        calls.append(options["photo_ids"])
        return {"ok": True}

    monkeypatch.setattr(launchers, "warm_previews", warm)
    _seed(db, "cut-short", "previews")
    _seed(db, "done-in-time", "previews", status="completed")
    # The backend can outlive the restart, so the user can still cancel a saved job.
    _seed(db, "user-cancelled", "previews", status="cancelled")
    _seed(db, "failed-alone", "previews", status="failed", result='{"error": "Disk full"}')
    _seed(db, "refused", "import")
    saved = ["cut-short", "done-in-time", "user-cancelled", "failed-alone", "refused"]
    update_resume.save(db, [_entry(job_id) for job_id in saved])
    JobHistory().startup_sweep(db)

    client = app.test_client()
    assert client.get("/api/update-resume").json["pending"] is True
    assert client.post("/api/update-resume/acknowledge").json == {"claimed": False}
    web_resume.resume_saved_jobs(app)
    web_resume.resume_saved_jobs(app)

    report = client.get("/api/update-resume").json
    jobs = {job["id"]: job for job in report["jobs"]}
    assert report["pending"] is False
    assert jobs["cut-short"]["outcome"] == "started"
    assert {jobs[i]["outcome"] for i in ("done-in-time", "user-cancelled", "failed-alone")} == {"ended"}
    assert jobs["refused"]["outcome"] == "failed"
    assert "cannot be restarted" in jobs["refused"]["error"]
    child = wait_for_job_via_client(client, jobs["cut-short"]["job_id"], wait_for_history=True)
    assert child["parent_job_id"] == "cut-short"
    assert calls == [[1, 2]]
    assert client.post("/api/update-resume/acknowledge").json == {"claimed": True}
    assert client.post("/api/update-resume/acknowledge").json == {"claimed": False}
    assert client.get("/api/update-resume").json == {"pending": False, "jobs": []}


def test_a_launch_that_stops_midway_is_not_repeated(app_and_db):
    _, db = app_and_db
    update_resume.save(db, [_entry("a"), _entry("b")])
    assert [job["id"] for job in update_resume.claim(db)] == ["a", "b"]
    update_resume.record_outcome(db, "a", {"outcome": "started", "job_id": "a2"})
    assert update_resume.report(db)["pending"] is True
    assert update_resume.claim(db) == []
    report = update_resume.report(db)
    assert report["pending"] is False
    assert [job["outcome"] for job in report["jobs"]] == ["started", "failed"]
    # A finished report is not an unused restart, so clearing leaves it.
    update_resume.clear_saved(db)
    assert update_resume.report(db) == report


@pytest.mark.parametrize("value", ["{broken", "[]", '{"state": "saved"}', '{"state": "saved", "jobs": [1, {}]}'])
def test_unreadable_record_starts_nothing(app_and_db, value):
    _, db = app_and_db
    with db.transaction():
        db.meta.set(update_resume.META_KEY, value)
    assert update_resume.claim(db) == []
