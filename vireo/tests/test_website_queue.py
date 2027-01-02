"""Process → publish → inspect → compare, including handoffs without an open page."""

import threading

import pytest
from test_site_publish import _seed_publish_app
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client


@pytest.fixture
def queued_site(tmp_path, monkeypatch):
    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    release = threading.Event()
    client = app.test_client()
    destination = tmp_path / "site"
    request = dict(library_source={"catalog": db.library.catalog(),
                                   "view": {"version": 1, "source": {"kind": "library"}}},
                   destination=str(destination), review_after_inspection=True, refresh_selection=True)
    preview = client.post("/api/jobs/publish-site/preflight", json=request)
    assert preview.status_code == 200, preview.json
    request["source_token"] = preview.json["source_token"]

    def process(job):
        assert release.wait(synchronization_timeout(30))
        return {"ok": True}

    runner = app._job_runner
    request["after_job"] = runner.start("pipeline", process, workspace_id=db.catalog_key)
    try:
        yield app, db, client, request, release, destination
    finally:
        release.set()
        wait_for_job_via_client(client, request["after_job"], wait_for_history=True)
        db.close()


def _submit(client, request):
    response = client.post("/api/jobs/publish-site", json=request)
    assert response.status_code == 200, response.json
    return response.json["job_id"]


def _rows(client):
    return client.get("/api/jobs").json["follow_ups"]


def test_publication_uses_the_shared_queue_and_requires_inspection(queued_site, monkeypatch):
    app, db, client, request, release, dest = queued_site
    export = _submit(client, request)
    assert _submit(client, request) == export
    runner = app._job_runner
    control = f"/api/jobs/{export}/website-review"
    assert _rows(client)[0]["status"] == "waiting"
    assert runner.get(export)["queue_gate"]["after"] == request["after_job"]
    assert client.post(control, json={"action": "approve"}).status_code == 409
    assert client.post(f"/api/jobs/{export}/queue", json={"after": "hold"}).status_code == 200
    release.set()
    wait_for_job_via_client(client, request["after_job"], wait_for_history=True)
    assert runner.get(export)["status"] == "queued"
    assert not dest.exists()
    assert client.post(f"/api/jobs/{export}/queue", json={"after": None}).status_code == 200
    done = wait_for_job_via_client(client, export, wait_for_history=True)
    assert done["status"] == "completed", done["errors"]
    assert (dest / "index.html").is_file()
    assert _rows(client)[0]["status"] == "inspect"
    assert not any(j["type"] == "representatives" for j in runner.list_jobs())

    # The approval must also work when the in-memory export has aged out.
    original = runner.get
    monkeypatch.setattr(runner, "get", lambda key: None if key == export else original(key))
    assert _rows(client)[0]["status"] == "inspect"
    calls = []

    def start(runner, path, catalog, cache, *, lineage):
        calls.append((catalog, lineage.parent_job_id))
        return "review"

    monkeypatch.setattr("representative_jobs.start", start)
    assert client.post("/api/jobs/wrong/website-review", json={"action": "approve"}).status_code == 409
    assert client.post(control, json={"action": "approve"}).json == {"job_id": "review"}
    assert client.post(control, json={"action": "approve"}).status_code == 409
    assert calls == [(db.catalog_key, export)]
    assert _rows(client) == []


def test_website_waits_for_exact_job_and_rejects_stale_preview(queued_site):
    app, db, client, request, release, dest = queued_site
    for extra in [{"source_token": "old"}, {"refresh_selection": False},
                  {"after_job": "missing"}, {"review_after_inspection": "false"}]:
        assert client.post("/api/jobs/publish-site", json={**request, **extra}).status_code in (400, 409)
    assert _rows(client) == []
    export = _submit(client, request)
    other = app._job_runner.start("scan", lambda job: {"ok": True}, workspace_id=db.catalog_key)
    wait_for_job_via_client(client, other, wait_for_history=True)
    assert app._job_runner.get(export)["status"] == "queued"
    assert client.post(f"/api/jobs/{export}/website-review", json={"action": "remove"}).status_code == 200
    assert _rows(client) == []
    assert app._job_runner.cancel_job(export)
    release.set()
    wait_for_job_via_client(client, request["after_job"], wait_for_history=True)
    assert not dest.exists()


def test_failed_process_blocks_export_and_can_be_replaced(queued_site):
    app, db, client, request, release, dest = queued_site
    export = _submit(client, request)
    runner = app._job_runner
    runner.cancel_job(request["after_job"])
    release.set()
    wait_for_job_via_client(client, request["after_job"], wait_for_history=True)
    assert runner.get(export)["queue_gate"]["blocked"]
    assert not dest.exists()
    other = runner.start("scan", lambda job: {"ok": True}, workspace_id=db.catalog_key)
    wait_for_job_via_client(client, other, wait_for_history=True)
    response = client.post(f"/api/jobs/{export}/queue", json={"after": other})
    assert response.status_code == 200, response.json
    wait_for_job_via_client(client, export, wait_for_history=True)
    assert _rows(client)[0]["status"] == "inspect"
    assert (dest / "index.html").is_file()


def test_refresh_rechecks_view_without_an_open_page_and_fails_closed(queued_site, monkeypatch):
    app, db, client, request, release, dest = queued_site
    export = _submit(client, request)

    def changed(*args, **kwargs):
        raise ValueError("Refresh the saved view.")

    monkeypatch.setattr("services.site_source.resolve", changed)
    release.set()
    done = wait_for_job_via_client(client, export, wait_for_history=True)
    assert done["status"] == "failed"
    assert "saved view" in str(done["errors"])
    assert _rows(client)[0]["status"] == "blocked"
    assert not dest.exists()


@pytest.mark.parametrize("suffix", ["", "/"])
def test_inspection_cannot_approve_a_replaced_website(queued_site, suffix):
    app, db, client, request, release, dest = queued_site
    export = _submit(client, request)
    release.set()
    wait_for_job_via_client(client, export, wait_for_history=True)
    assert _rows(client)[0]["status"] == "inspect"
    newer = app._job_runner.start("publish-site", lambda job: {"ok": True}, workspace_id=db.catalog_key,
                                  config={"destination": f"{dest}{suffix}"})
    wait_for_job_via_client(client, newer, wait_for_history=True)
    assert _rows(client)[0]["status"] == "blocked"
    assert client.post(f"/api/jobs/{export}/website-review", json={"action": "approve"}).status_code == 409


def test_authorized_refresh_recomputes_preview_when_processing_changes_photos(queued_site):
    app, db, client, request, release, dest = queued_site
    export = _submit(client, request)
    db.conn.execute("UPDATE photos SET quality_score = 0.95 WHERE filename = 'cardinal.jpg'")
    db.commit()
    preview = client.post("/api/jobs/publish-site/preflight", json=request)
    assert preview.json["source_token"] != request["source_token"]
    release.set()
    done = wait_for_job_via_client(client, export, wait_for_history=True)
    assert done["status"] == "completed", done["errors"]
    assert _rows(client)[0]["status"] == "inspect"
    (dest / "index.html").unlink()
    assert client.post(f"/api/jobs/{export}/website-review", json={"action": "approve"}).status_code == 409
    assert not [j for j in app._job_runner.list_jobs() if j["type"] == "representatives"]
