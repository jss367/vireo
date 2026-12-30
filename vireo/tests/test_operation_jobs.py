"""Page-independent work uses the real runner and a private test library."""
import gzip
import json
import threading
from pathlib import Path

from wait import wait_for_job_via_client
from werkzeug.http import parse_options_header


def launch(client, path, body, status=202):
    reply = client.post(path, json=body)
    assert reply.status_code == status, reply.get_json()
    return wait_for_job_via_client(client, reply.json["job_id"])


def report(client, job, name="response"):
    response = client.get(f"/api/jobs/{job['id']}/reports/{name}")
    assert response.status_code == 200
    assert response.headers["Content-Encoding"] == "gzip"
    assert parse_options_header(response.headers["Content-Disposition"])[1]["filename"] == f"{name}.json"
    return json.loads(gzip.decompress(response.data))


def test_audit_all_publishes_reports(client_with_photo):
    app, db, _ = client_with_photo
    client = app.test_client()
    # The registered audit route (web/jobs.py) answers 200, not the 202 of operation routes.
    job = launch(client, "/api/jobs/audit", {"check": "all"}, status=200)
    assert job["status"] == "completed", job
    assert len(job["steps"]) == 8
    for step in job["steps"]:
        assert step["status"] == "completed"
        assert step["id"] in db.audit.get_runs()
        saved = client.get(f"/api/audit/reports/{job['id']}/{step['id']}")
        assert saved.status_code == 200
        assert saved.get_json() is not None
    assert "rows" not in job["result"]


def test_duplicate_launch_and_cancel(client_with_photo, monkeypatch):
    import audit
    from testing.waits import synchronization_timeout

    app, db, _ = client_with_photo
    client = app.test_client()
    worker = threading.Event()
    release = threading.Event()

    def blocked(_db, progress):
        worker.set()
        assert release.wait(synchronization_timeout(8))
        progress(0, 1, "test.jpg")
        return []

    monkeypatch.setattr(audit, "check_drift", blocked)
    try:
        first = client.post("/api/jobs/audit", json={"check": "all"}).json
        assert worker.wait(synchronization_timeout(8))
        second = client.post("/api/jobs/audit", json={"check": "all"}).json
        assert first["job_id"] == second["job_id"] and second["joined"]
        assert client.post("/api/jobs/audit", json={"check": "gps"}).status_code == 409
        client.post(f"/api/jobs/{first['job_id']}/cancel")
    finally:
        release.set()
    assert wait_for_job_via_client(client, first["job_id"])["status"] == "cancelled"
    assert not db.audit.get_runs()


def test_assign_reports_only_committed_photos(client_with_photo, monkeypatch):
    import web.batch as batch

    app, db, pid = client_with_photo
    client = app.test_client()
    monkeypatch.setattr(batch, "MAX_SELECTION_PHOTOS", 1)
    job = launch(client, "/api/jobs/assign-locations", {
        "photo_ids": [pid, pid, pid + 10000], "text": True, "name": "Marsh"})
    assert job["status"] == "failed", job
    assert report(client, job)["completed"] == 1
    assert "1 of 2 assigned" in job["result"]["summary"]


def test_cleanup_keeps_a_non_duplicate(client_with_photo):
    app, db, pid = client_with_photo
    client = app.test_client()
    job = launch(client, "/api/jobs/duplicate-cleanup", {"photo_ids": [pid], "trash": True})
    result = report(client, job)["trash"]
    assert result["trashed"] == 0
    assert len(result["skipped"]) == 1
    assert client.get(f"/api/photos/{pid}").status_code == 200


def test_health_and_misses_have_retained_results(client_with_photo):
    app, db, pid = client_with_photo
    client = app.test_client()
    for kind, field in [("folder-health", "missing"), ("recompute-misses", "updated")]:
        job = launch(client, "/api/jobs/" + kind, {})
        assert job["status"] == "completed", job
        assert field in report(client, job)


def test_cache_round_trip_and_cleanup(client_with_photo):
    import io
    app, db, pid = client_with_photo
    client = app.test_client()
    headers = {"Prefer": "respond-async"}
    job = launch(client, "/api/jobs/cache-export", {"types": "detection"})
    assert job["status"] == "completed", job
    bundle = client.get(f"/api/jobs/{job['id']}/reports/bundle")
    assert bundle.status_code == 200
    for route, data in [("computation-cache/import", {"file": (io.BytesIO(bundle.data), "test.vireo-cache")}),
                        ("preview-cache/clear", {})]:
        reply = client.post("/api/" + route, data=data, headers=headers)
        assert reply.status_code == 202, reply.json
        job = wait_for_job_via_client(client, reply.json["job_id"])
        assert job["status"] == "completed", job
        assert report(client, job) is not None


def test_leaving_a_page_supersedes_read_only_previews(client_with_photo):
    app, db, pid = client_with_photo
    client = app.test_client()
    headers = {"X-Vireo-Search-Lane": "test-operations:preview", "X-Vireo-Search-Seq": "1"}
    newer = {**headers, "X-Vireo-Search-Seq": "2"}
    assert client.post("/api/search/cancel", headers=newer).status_code == 204
    assert client.get("/api/storage", headers=headers).status_code == 409
    body = {"mode": "discrepancies", "scope": "all"}
    assert client.post("/api/location-review/preview", headers=headers, json=body).status_code == 409
    assert client.post("/api/location-review/preview", headers=newer, json=body).status_code == 200


def test_routine_health_checks_are_automatic_and_coalesced(client_with_photo):
    from services.missing_originals import MissingOriginals

    app, db, pid = client_with_photo
    service = MissingOriginals(db_path=db._db_path, config=app.config, get_runner=lambda: app._job_runner)
    client = app.test_client()
    job = wait_for_job_via_client(client, service.schedule_folder_health(db.catalog_key))
    assert job["origin"] == "system"
    assert job["result"]["noop"] is True
    assert job["status"] == "completed"


def test_modal_folder_check_runs_during_automatic_check(client_with_photo, monkeypatch):
    from services import workspace_folders
    from services.missing_originals import MissingOriginals
    from testing.waits import synchronization_timeout

    app, db, pid = client_with_photo
    service = MissingOriginals(db_path=db._db_path, config=app.config, get_runner=lambda: app._job_runner)
    client = app.test_client()
    original = workspace_folders.check_folder_health
    reached = threading.Event()
    release = threading.Event()
    calls = []
    lock = threading.Lock()

    def blocked(*args, **kwargs):
        with lock:
            calls.append(None)
            first = len(calls) == 1
        if first:
            reached.set()
            assert release.wait(synchronization_timeout(8))
        return original(*args, **kwargs)

    monkeypatch.setattr(workspace_folders, "check_folder_health", blocked)
    automatic = service.schedule_folder_health(db.catalog_key)
    try:
        assert reached.wait(synchronization_timeout(8))
        reply = client.post("/api/jobs/folder-health", json={})
        assert reply.status_code == 202, reply.get_json()
        assert reply.json["job_id"] != automatic
    finally:
        release.set()
    job = wait_for_job_via_client(client, reply.json["job_id"])
    assert job["status"] == "completed", job
    assert "missing" in report(client, job)
    assert wait_for_job_via_client(client, automatic)["status"] == "completed"


def test_cache_cleanup_cancel_stops_between_batches(client_with_photo, monkeypatch):
    from testing.waits import synchronization_timeout
    from web.operations import Operation

    app, db, pid = client_with_photo
    client = app.test_client()
    cache = Path(app.config["THUMB_CACHE_DIR"])
    cache.mkdir(parents=True, exist_ok=True)
    files = [f"test-{n}.jpg" for n in range(101)]
    for name in files:
        (cache / name).touch()
    reached = threading.Event()
    release = threading.Event()
    checkpoint = Operation.checkpoint_result

    def first_batch(op, **counts):
        checkpoint(op, **counts)
        reached.set()
        assert release.wait(synchronization_timeout(8))

    monkeypatch.setattr(Operation, "checkpoint_result", first_batch)
    try:
        response = client.post("/api/storage/delete-files", json={"type": "thumbnails", "files": files},
                               headers={"Prefer": "respond-async"})
        job_id = response.json["job_id"]
        assert reached.wait(synchronization_timeout(8))
        assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    finally:
        release.set()
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    assert job["status"] == "cancelled"
    assert report(client, job)["deleted"] == 100
    assert [name for name in files if (cache / name).exists()] == [files[-1]]


def test_cancel_miss_recomputation_before_writes(client_with_photo, monkeypatch):
    import misses
    from testing.waits import synchronization_timeout

    app, db, pid = client_with_photo
    client = app.test_client()
    ready = threading.Event()
    release = threading.Event()
    writes = []
    original = misses._derive_miss_updates

    def pause(*args, **kwargs):
        ready.set()
        assert release.wait(synchronization_timeout(8))
        return original(*args, **kwargs)

    monkeypatch.setattr(misses, "_derive_miss_updates", pause)
    monkeypatch.setattr(type(db.detections), "write_miss_flags", lambda self, updates: writes.append(updates))
    try:
        reply = client.post("/api/jobs/recompute-misses", json={"miss_enabled": True})
        job_id = reply.json["job_id"]
        assert ready.wait(synchronization_timeout(8))
        assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    finally:
        release.set()
    assert wait_for_job_via_client(client, job_id)["status"] == "cancelled"
    assert not writes
