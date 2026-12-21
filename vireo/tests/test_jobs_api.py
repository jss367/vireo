import json
import os
import re
import sqlite3
import threading
import time
from pathlib import Path

import pytest
from import_job_patching import patch_import_job
from page_scripts import page_with_scripts
from PIL import Image
from repositories.masks_features import MaskQuality
from services import catalog_deletion, photo_ingest, photo_locations, saved_processes, subject_masks, workspace_folders
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client, wait_for_job_via_runner


def _wait_for_runner_status(runner, job_id, status, timeout=3.0):
    timeout = synchronization_timeout(timeout)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = runner.get(job_id)
        if job and job.get("status") == status:
            return job
        time.sleep(0.01)
    raise AssertionError(
        f"job {job_id} did not reach {status}; last={runner.get(job_id)!r}"
    )


def test_job_scan_returns_job_id(app_and_db, tmp_path):
    """POST /api/jobs/scan starts a background scan and returns job_id."""
    app, db = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'test.jpg'))

    resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    assert resp.status_code == 200
    data = resp.get_json()
    assert 'job_id' in data
    assert data['job_id'].startswith('scan-')


def test_job_scan_passes_pause_probe_to_scanner(
    app_and_db, tmp_path, monkeypatch,
):
    """Standalone scan jobs let scanner release CPU before parking."""
    import scanner

    app, _db = app_and_db
    runner = app._job_runner
    client = app.test_client()
    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    observed_job_ids = []

    def pause_requested(job_id):
        observed_job_ids.append(job_id)
        return False

    def fake_scan(*_args, control=None, counts=None, **_kwargs):
        assert control is not None and control.pause_check is not None
        assert control.pause_check() is False
        if counts is not None:
            counts["indexed"] = 0

    monkeypatch.setattr(runner, "pause_requested", pause_requested)
    monkeypatch.setattr(scanner, "scan", fake_scan)

    response = client.post("/api/jobs/scan", json={"root": scan_dir})
    assert response.status_code == 200
    job_id = response.get_json()["job_id"]
    job = wait_for_job_via_client(client, job_id)

    assert job["status"] == "completed"
    assert job_id in observed_job_ids


def test_job_scan_invalid_root(app_and_db):
    """POST /api/jobs/scan with invalid root returns 400."""
    app, _ = app_and_db
    client = app.test_client()

    resp = client.post('/api/jobs/scan', json={'root': '/nonexistent/path'})
    assert resp.status_code == 400


def test_job_scan_rejects_no_active_workspace(app_and_db, tmp_path, monkeypatch):
    """POST /api/jobs/scan must refuse when no workspace is active.

    Without this guard the request rides through the mutation-reservation
    ``before_request`` hook (which deliberately allows no-workspace
    requests so routes that answer that state can respond cleanly), the
    scan worker calls ``set_active_workspace(None)``, and
    ``Database.add_folder`` silently skips the workspace link — creating
    catalog entries invisible to every workspace.
    """
    from db import Database
    monkeypatch.setattr(Database, "set_active_workspace",
                        lambda self, ws_id: None)

    app, _ = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'test.jpg'))

    resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    assert resp.status_code == 400
    assert "workspace" in resp.get_json()["error"].lower()


def test_job_scan_rejects_macos_other_app_bundle(app_and_db, tmp_path):
    """POST /api/jobs/scan must reject a ``.photoslibrary`` root before
    calling ``os.path.isdir`` on it. ``os.path.isdir`` against an Apple
    Photos bundle on macOS itself trips the kTCCServiceSystemPolicyAppData
    prompt this guard exists to prevent, so the rejection must happen
    before any stat.
    """
    app, _ = app_and_db
    client = app.test_client()

    bundle = tmp_path / "Photos Library.photoslibrary"
    bundle.mkdir()

    resp = client.post('/api/jobs/scan', json={'root': str(bundle)})
    assert resp.status_code == 400
    assert "macos" in resp.get_json()["error"].lower()

    # Nested paths inside the bundle (e.g. stale folder rows pointing at
    # ``.../Photos Library.photoslibrary/originals``) must be rejected too.
    nested = bundle / "originals"
    nested.mkdir()
    resp = client.post('/api/jobs/scan', json={'root': str(nested)})
    assert resp.status_code == 400


def test_job_status_endpoint(app_and_db, tmp_path):
    """GET /api/jobs/<id> returns job status."""
    app, db = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'test.jpg'))

    resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    job_id = resp.get_json()['job_id']

    data = wait_for_job_via_client(client, job_id)

    assert resp.status_code == 200
    assert data['status'] == 'completed'


def test_jobs_list(app_and_db):
    """GET /api/jobs returns active and history lists."""
    app, _ = app_and_db
    client = app.test_client()

    resp = client.get('/api/jobs')
    assert resp.status_code == 200
    data = resp.get_json()
    assert 'active' in data
    assert 'history' in data


def test_jobs_list_strips_result_payload(app_and_db):
    """Heavy ``result`` payloads must not ride along on the polling
    response — duplicate-scan can stash thousands of proposals there
    and re-shipping that on every poll freezes the browser."""
    app, _ = app_and_db
    client = app.test_client()

    runner = app._job_runner
    big_result = {"proposals": [{"i": i, "filename": f"p_{i}.jpg"} for i in range(2000)]}
    fake_job = {
        "id": "fake-duplicate-scan-1",
        "type": "duplicate-scan",
        "status": "completed",
        "started_at": "2026-04-29T20:00:00",
        "finished_at": "2026-04-29T20:01:00",
        "progress": {"current": 0, "total": 0},
        "errors": [],
        "config": {},
        "result": big_result,
    }
    with runner._lock:
        runner._jobs["fake-duplicate-scan-1"] = fake_job

    resp = client.get('/api/jobs')
    data = resp.get_json()
    listed = next(j for j in data["active"] if j["id"] == "fake-duplicate-scan-1")
    assert "result" not in listed, (
        "result must be stripped from /api/jobs polling response so "
        "huge payloads don't ship on every poll"
    )
    assert listed["has_result"] is True, (
        "has_result lets the UI distinguish 'no result yet' from "
        "'result available, fetch on demand'"
    )


def test_jobs_list_marks_has_result_false_for_running_jobs(app_and_db):
    """A running job with no result yet must report has_result=False."""
    app, _ = app_and_db
    client = app.test_client()

    runner = app._job_runner
    fake_job = {
        "id": "fake-running-1",
        "type": "pipeline",
        "status": "running",
        "started_at": "2026-04-29T20:00:00",
        "finished_at": None,
        "progress": {"current": 5, "total": 100},
        "errors": [],
        "config": {},
        "result": None,
    }
    with runner._lock:
        runner._jobs["fake-running-1"] = fake_job

    data = client.get('/api/jobs').get_json()
    listed = next(j for j in data["active"] if j["id"] == "fake-running-1")
    assert listed["has_result"] is False


def test_job_detail_endpoint_returns_full_result(app_and_db):
    """GET /api/jobs/<id> still returns the full result so callers
    that need the heavy payload (e.g. duplicates page) can fetch on
    demand instead of paying for it on every poll."""
    app, _ = app_and_db
    client = app.test_client()

    runner = app._job_runner
    big_result = {"proposals": [{"i": i} for i in range(100)]}
    with runner._lock:
        runner._jobs["fake-detail-1"] = {
            "id": "fake-detail-1",
            "type": "duplicate-scan",
            "status": "completed",
            "started_at": "2026-04-29T20:00:00",
            "finished_at": "2026-04-29T20:01:00",
            "progress": {"current": 0, "total": 0},
            "errors": [],
            "config": {},
            "result": big_result,
        }

    detail = client.get('/api/jobs/fake-detail-1').get_json()
    assert detail["result"] == big_result


def test_pipeline_slots_empty(app_and_db):
    """GET /api/pipeline/slots reports zero active and zero queued when
    the runner has no pipeline jobs, and surfaces the module's slot cap."""
    app, _ = app_and_db
    client = app.test_client()

    from jobs import SLOT_CAP

    resp = client.get('/api/pipeline/slots')
    assert resp.status_code == 200
    data = resp.get_json()
    assert data == {"active": 0, "queued": 0, "slot_cap": SLOT_CAP}


def test_pipeline_slots_counts_only_pipeline_jobs(app_and_db):
    """``active`` and ``queued`` must count only pipeline-type jobs.
    A running scan or duplicate-scan job must not be counted as a
    pipeline slot occupant."""
    app, _ = app_and_db
    client = app.test_client()

    runner = app._job_runner

    running_pipeline = {
        "id": "pipe-running-1",
        "type": "pipeline",
        "status": "running",
        "started_at": "2026-05-27T10:00:00",
        "finished_at": None,
        "progress": {"current": 1, "total": 10, "phase": "Detect subjects"},
        "errors": [],
        "config": {},
        "result": None,
    }
    finished_pipeline = {
        "id": "pipe-done-1",
        "type": "pipeline",
        "status": "completed",
        "started_at": "2026-05-27T09:00:00",
        "finished_at": "2026-05-27T09:30:00",
        "progress": {"current": 10, "total": 10},
        "errors": [],
        "config": {},
        "result": {"ok": True},
    }
    paused_pipeline = {
        "id": "pipe-paused-1",
        "type": "pipeline",
        "status": "paused",
        "started_at": "2026-05-27T09:45:00",
        "finished_at": None,
        "progress": {"current": 5, "total": 10},
        "errors": [],
        "config": {},
        "result": None,
    }
    running_scan = {
        "id": "scan-running-1",
        "type": "scan",
        "status": "running",
        "started_at": "2026-05-27T10:05:00",
        "finished_at": None,
        "progress": {"current": 0, "total": 0},
        "errors": [],
        "config": {},
        "result": None,
    }
    with runner._lock:
        runner._jobs["pipe-running-1"] = running_pipeline
        runner._jobs["pipe-done-1"] = finished_pipeline
        runner._jobs["pipe-paused-1"] = paused_pipeline
        runner._jobs["scan-running-1"] = running_scan

    from jobs import SLOT_CAP
    resp = client.get('/api/pipeline/slots')
    assert resp.status_code == 200
    data = resp.get_json()
    tracked = client.get('/api/pipeline/slots?job=pipe-running-1').get_json()
    assert tracked["job"] == {"id": "pipe-running-1", "status": "running",
                              "phase": "Detect subjects"}
    assert data["active"] == 2, \
        "running and paused pipelines both occupy active slots"
    assert data["queued"] == 0
    assert data["slot_cap"] == SLOT_CAP


def test_pipeline_slots_restore_retained_terminal_status(app_and_db):
    app, db = app_and_db
    db.conn.execute(
        "INSERT INTO job_history (id, type, status, workspace_id) VALUES (?, ?, ?, ?)",
        ("past-run", "pipeline", "failed", db.active_workspace_id),
    )
    db.commit()
    data = app.test_client().get("/api/pipeline/slots?job=past-run").get_json()
    assert data["job"] == {"id": "past-run", "status": "failed", "phase": None}
    assert data["active"] == data["queued"] == 0


def test_pipeline_slots_counts_queued(app_and_db):
    """Queued pipelines (surfaced via ``list_jobs()`` from
    ``_queued_pipelines``) must appear in ``queued`` but not in
    ``active``."""
    app, _ = app_and_db
    client = app.test_client()

    runner = app._job_runner

    # Synthesize a queued pipeline the same way ``enqueue_pipeline``
    # would — by registering an entry in ``_queued_pipelines``. We do
    # this directly so the test doesn't need the full pipeline plumbing.
    with runner._lock:
        runner._queue.queued["pipe-queued-1"] = {
            "started_at": "2026-05-27T10:10:00",
            "config": {"sources": []},
            "workspace_id": None,
            "work_fn": lambda *a, **kw: None,
        }
        runner._jobs["pipe-running-2"] = {
            "id": "pipe-running-2",
            "type": "pipeline",
            "status": "running",
            "started_at": "2026-05-27T10:00:00",
            "finished_at": None,
            "progress": {"current": 1, "total": 10},
            "errors": [],
            "config": {},
            "result": None,
        }

    from jobs import SLOT_CAP
    resp = client.get('/api/pipeline/slots')
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["active"] == 1
    assert data["queued"] == 1
    assert data["slot_cap"] == SLOT_CAP


def test_scan_status_includes_extended_stats(app_and_db):
    """GET /api/scan/status includes keyword count, db_size, etc."""
    app, _ = app_and_db
    client = app.test_client()

    resp = client.get('/api/scan/status')
    assert resp.status_code == 200
    data = resp.get_json()
    assert 'photo_count' in data
    assert 'keyword_count' in data
    assert 'db_size' in data
    assert 'thumb_cache_size' in data
    assert 'accessible_photo_count' in data
    assert 'missing_folder_count' in data


def test_scan_status_photo_count_includes_missing_folders(app_and_db):
    """When a folder is flagged 'missing' (e.g. external drive unmounted),
    /api/scan/status reports the workspace's full inventory in
    ``photo_count`` and the actionable subset in ``accessible_photo_count``.

    Without this split, the dashboard's headline number collapses to 0 for
    any workspace whose photos live on an unmounted volume — even though
    the data is intact in the DB.
    """
    app, db = app_and_db
    client = app.test_client()

    resp = client.get('/api/scan/status')
    base = resp.get_json()
    assert base['photo_count'] == 3
    assert base['accessible_photo_count'] == 3
    assert base['missing_folder_count'] == 0

    # Mark every folder in the workspace as missing — simulates the
    # external-drive-not-mounted case.
    db.conn.execute("UPDATE folders SET status = 'missing'")
    db.conn.commit()

    resp = client.get('/api/scan/status')
    after = resp.get_json()
    assert after['photo_count'] == 3, \
        "headline photo_count must reflect inventory, not just accessible"
    assert after['accessible_photo_count'] == 0
    assert after['missing_folder_count'] >= 1
    # Keywords headline must agree with the dashboard's top_keywords chart
    # (which also includes photos in missing folders). The fixture tags two
    # keywords on photos that all sit in folders we just flagged 'missing',
    # so the unfiltered count should still see them.
    assert after['keyword_count'] == base['keyword_count'], \
        "keyword_count must be inventory-wide, not accessible-only"


def test_ingest_job_starts(app_and_db, tmp_path):
    """POST /api/jobs/ingest starts a background job and returns job_id."""
    app, db = app_and_db
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas_dest"
    src.mkdir()
    dst.mkdir()

    from PIL import Image
    Image.new("RGB", (100, 100)).save(str(src / "bird.jpg"))

    with app.test_client() as c:
        resp = c.post("/api/jobs/ingest", json={
            "source": str(src),
            "destination": str(dst),
        })
        assert resp.status_code == 200
        data = resp.get_json()
        assert "job_id" in data
        assert data["job_id"].startswith("ingest-")


def _fail_copy_of(monkeypatch, name):
    import staged_copy

    real_copy2 = staged_copy.shutil.copy2

    def fake_copy2(src_path, dst_path, *args, **kwargs):
        if os.path.basename(str(src_path)) == name:
            raise OSError("simulated copy failure")
        return real_copy2(src_path, dst_path, *args, **kwargs)

    monkeypatch.setattr(staged_copy.shutil, "copy2", fake_copy2)


def test_ingest_job_fails_and_names_a_file_it_could_not_copy(
    app_and_db, tmp_path, monkeypatch,
):
    """The ingest job ends failed, with the uncopied card file and its
    reason in the job's errors, and keeps its counts."""
    app, _db = app_and_db
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas_dest"
    src.mkdir()
    dst.mkdir()
    Image.new("RGB", (100, 100)).save(str(src / "bird.jpg"))
    Image.new("RGB", (100, 100), color="red").save(str(src / "boom.jpg"))
    _fail_copy_of(monkeypatch, "boom.jpg")

    with app.test_client() as c:
        resp = c.post("/api/jobs/ingest", json={
            "source": str(src), "destination": str(dst),
        })
        job = wait_for_job_via_client(c, resp.get_json()["job_id"])

    assert job["status"] == "failed"
    assert job["errors"] == [f"{src / 'boom.jpg'}: simulated copy failure"]
    assert job["result"]["copied"] == 1
    assert job["result"]["failed"] == 1


def test_import_full_job_fails_and_names_a_file_it_could_not_copy(
    app_and_db, tmp_path, monkeypatch,
):
    """A copy import that left a card file behind ends failed: the file is in
    the job's errors and the copy step says how many were not copied."""
    app, _db = app_and_db
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas_dest"
    src.mkdir()
    dst.mkdir()
    Image.new("RGB", (100, 100)).save(str(src / "bird.jpg"))
    Image.new("RGB", (100, 100), color="red").save(str(src / "boom.jpg"))
    _fail_copy_of(monkeypatch, "boom.jpg")

    with app.test_client() as c:
        resp = c.post("/api/jobs/import-full", json={
            "source": str(src), "destination": str(dst), "copy": True,
        })
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(c, resp.get_json()["job_id"])

    assert job["status"] == "failed"
    assert f"{src / 'boom.jpg'}: simulated copy failure" in job["errors"]
    assert job["result"]["copied"] == 1
    assert job["result"]["failed"] == 1
    ingest_step = next(s for s in job["steps"] if s["id"] == "ingest")
    assert ingest_step["status"] == "failed"
    assert ingest_step["summary"] == "1 copied, 1 not copied"
    assert ingest_step["error_count"] == 1


def test_ingest_missing_params(app_and_db, tmp_path):
    """POST /api/jobs/ingest returns error when source or destination missing."""
    app, db = app_and_db
    with app.test_client() as c:
        resp = c.post("/api/jobs/ingest", json={})
        assert resp.status_code == 400

        resp = c.post("/api/jobs/ingest", json={"source": str(tmp_path)})
        assert resp.status_code == 400

        resp = c.post("/api/jobs/ingest", json={"destination": str(tmp_path)})
        assert resp.status_code == 400


def test_ingest_nonexistent_source(app_and_db, tmp_path):
    """POST /api/jobs/ingest returns error for non-existent source directory."""
    app, db = app_and_db
    with app.test_client() as c:
        resp = c.post("/api/jobs/ingest", json={
            "source": str(tmp_path / "does_not_exist"),
            "destination": str(tmp_path),
        })
        assert resp.status_code == 400
        assert "not found" in resp.get_json()["error"]


def test_ingest_rejects_macos_other_app_bundle(app_and_db, tmp_path):
    """POST /api/jobs/ingest must reject a ``.photoslibrary`` source before
    calling ``os.path.isdir``. See test_job_scan_rejects_macos_other_app_bundle.
    """
    app, _ = app_and_db
    bundle = tmp_path / "Photos Library.photoslibrary"
    bundle.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()
    with app.test_client() as c:
        resp = c.post("/api/jobs/ingest", json={
            "source": str(bundle),
            "destination": str(dst),
        })
        assert resp.status_code == 400
        assert "macos" in resp.get_json()["error"].lower()


def test_import_full_rejects_macos_other_app_bundle(app_and_db, tmp_path):
    """POST /api/jobs/import-full must reject a ``.photoslibrary`` source
    before calling ``os.path.isdir``."""
    app, _ = app_and_db
    bundle = tmp_path / "Photos Library.photoslibrary"
    bundle.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()
    with app.test_client() as c:
        resp = c.post("/api/jobs/import-full", json={
            "source": str(bundle),
            "destination": str(dst),
        })
        assert resp.status_code == 400
        assert "macos" in resp.get_json()["error"].lower()


def test_job_import_full_rejects_no_active_workspace(
    app_and_db, tmp_path, monkeypatch,
):
    """POST /api/jobs/import-full must refuse when no workspace is active.

    Without this guard the request rides through the mutation-reservation
    ``before_request`` hook (which lets no-workspace requests through so
    routes that answer that state can respond cleanly), the worker's scan
    calls ``set_active_workspace(None)`` and ``Database.add_folder``
    silently skips the workspace link, and the later ``add_collection()``
    raises — after the scanner has already committed catalog rows
    invisible to every workspace.
    """
    from db import Database
    monkeypatch.setattr(Database, "set_active_workspace",
                        lambda self, ws_id: None)

    app, _ = app_and_db
    client = app.test_client()

    src = tmp_path / "src"
    src.mkdir()
    Image.new('RGB', (100, 100)).save(os.path.join(str(src), 'test.jpg'))
    dst = tmp_path / "dst"
    dst.mkdir()

    resp = client.post('/api/jobs/import-full', json={
        'source': str(src),
        'destination': str(dst),
    })
    assert resp.status_code == 400
    assert "workspace" in resp.get_json()["error"].lower()


def test_job_import_photos_rejects_no_active_workspace(
    app_and_db, tmp_path, monkeypatch,
):
    """POST /api/jobs/import-photos must refuse when no workspace is
    active and no ``new_workspace_name`` was provided.

    Without this guard ``_prepare_import_workspace`` returns ``None`` for
    ``active_ws`` and ``run_import_job`` binds that value; its batch
    scans then insert folders/photos while ``Database.add_folder`` skips
    the workspace link, leaving catalog rows invisible to every
    workspace.
    """
    from db import Database
    monkeypatch.setattr(Database, "set_active_workspace",
                        lambda self, ws_id: None)

    app, _ = app_and_db
    client = app.test_client()

    src = tmp_path / "src"
    src.mkdir()
    Image.new('RGB', (100, 100)).save(os.path.join(str(src), 'test.jpg'))
    dst = tmp_path / "dst"
    dst.mkdir()

    resp = client.post('/api/jobs/import-photos', json={
        'sources': [str(src)],
        'destination': str(dst),
    })
    assert resp.status_code == 400
    assert "workspace" in resp.get_json()["error"].lower()


def test_job_import_in_place_rejects_no_active_workspace(
    app_and_db, tmp_path, monkeypatch,
):
    """POST /api/jobs/import-in-place must refuse when no workspace is
    active and no ``new_workspace_name`` was provided.

    In-place imports skip the file copy but still commit catalog rows via
    the same ``run_import_job`` batch-scan path; a ``None`` workspace
    would leave those rows invisible to every workspace.
    """
    from db import Database
    monkeypatch.setattr(Database, "set_active_workspace",
                        lambda self, ws_id: None)

    app, _ = app_and_db
    client = app.test_client()

    src = tmp_path / "src"
    src.mkdir()
    Image.new('RGB', (100, 100)).save(os.path.join(str(src), 'test.jpg'))

    resp = client.post('/api/jobs/import-in-place', json={
        'sources': [str(src)],
    })
    assert resp.status_code == 400
    assert "workspace" in resp.get_json()["error"].lower()


def test_scan_and_ingest_reject_non_string_path_with_400(app_and_db, tmp_path):
    """JSON primitives (``{"root": 123}``, ``{"source": true}``) reach the
    excluded-bundle helper before the directory check. The helper must not
    raise ``TypeError`` on those — otherwise routes return 500 instead of
    the 400 the directory validation produced before this PR.
    """
    app, _ = app_and_db
    dst = tmp_path / "dst"
    dst.mkdir()
    with app.test_client() as c:
        resp = c.post("/api/jobs/scan", json={"root": 123})
        assert resp.status_code == 400

        resp = c.post("/api/jobs/ingest", json={
            "source": True,
            "destination": str(dst),
        })
        assert resp.status_code == 400

        resp = c.post("/api/jobs/import-full", json={
            "source": 42,
            "destination": str(dst),
        })
        assert resp.status_code == 400


def test_ingest_relative_destination(app_and_db, tmp_path):
    """POST /api/jobs/ingest validates destination is absolute."""
    app, db = app_and_db
    src = tmp_path / "src"
    src.mkdir()
    with app.test_client() as c:
        resp = c.post("/api/jobs/ingest", json={
            "source": str(src),
            "destination": "relative/path",
        })
        assert resp.status_code == 400


def test_pipeline_job_requires_source_or_collection(app_and_db):
    """Pipeline endpoint should require either source or collection_id."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={})
        assert resp.status_code == 400


def test_pipeline_rejects_filesystem_sources_before_stat(app_and_db, tmp_path):
    """Process owns catalog IDs, so even a valid directory is rejected
    before any filesystem access; Import owns all path admission."""
    app, _ = app_and_db
    bundle = tmp_path / "Photos Library.photoslibrary"
    bundle.mkdir()
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={"source": str(bundle)})
        assert resp.status_code == 400
        assert "use import" in resp.get_json()["error"].lower()

        # Same shape via the ``sources`` list path.
        resp = client.post(
            "/api/jobs/pipeline", json={"sources": [str(bundle)]},
        )
        assert resp.status_code == 400
        assert "use import" in resp.get_json()["error"].lower()

        # Nested paths inside the bundle must be rejected too.
        nested = bundle / "originals"
        nested.mkdir()
        resp = client.post(
            "/api/jobs/pipeline", json={"source": str(nested)},
        )
        assert resp.status_code == 400
        assert "use import" in resp.get_json()["error"].lower()


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_job_rejects_relative_destination(app_and_db, tmp_path):
    """Pipeline endpoint should reject relative destination paths."""
    app, _ = app_and_db
    src = tmp_path / "src"
    src.mkdir()
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "source": str(src),
            "destination": "relative/path",
        })
        assert resp.status_code == 400
        assert "absolute" in resp.get_json()["error"]


def test_jobs_page_returns_200(app_and_db):
    """GET /jobs returns the jobs page."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.get('/jobs')
    assert resp.status_code == 200
    # The page JS lives in vireo/static/jobs/; read the page as the
    # browser assembles it.
    html = page_with_scripts(client, '/jobs')
    assert 'Jobs' in html
    assert 'data-pause-job' in html
    assert 'data-resume-job' in html
    # A pending pause can be withdrawn while the worker is still on its way
    # to a checkpoint. The button must reuse the resume endpoint (which
    # accepts "pausing") and must not hide the pausing status pill.
    assert 'data-cancel-pause' in html
    assert '>Cancel pause</button>' in html
    # But cancelling the pause is only offered when the user requested it.
    # Automatic safety pauses (pipeline_job.py's ``_handle_source_offline``
    # publishes ``pause_reason`` before flipping to ``pausing``) must still
    # render a disabled Pausing… button — cancelling one of those would
    # burn a bounded ``_MAX_SOURCE_OFFLINE_PAUSES`` attempt on a dead
    # source and can convert a recoverable outage into a failed run.
    assert 'automaticPauseReason' in html
    assert 'job.progress && job.progress.pause_reason' in html
    assert 'data-retry-import-job' in html
    assert 'importRetryBody' in html
    # An import a restart interrupted offers Resume, but only when its
    # checkpoint recorded the photos it landed (older rows lack them).
    assert 'data-import-resume' in html
    # A retry keeps everything its parent carried, including photos a
    # resume recovered from its interrupted parent.
    assert (
        "[/** @type {const} */ ('photo_ids'), "
        "/** @type {const} */ ('carried_photo_ids'), "
        "/** @type {const} */ ('recovered_photo_ids')]"
    ) in html
    assert 'result.interrupted && Array.isArray(result.photo_ids)' in html
    # A parent with both post-import steps done has nothing to resume;
    # a parent whose chain ran but still owes tag/GPS work stays
    # resumable as a tag-only replay. ``importPhotosOk(result) !== false``
    # discounts a ``chained`` mark on a failed row — ``_chain_after_import``
    # returns early via its "import failed" branch without actually
    # enqueueing processing — while keeping a sidecar-only failure
    # (``photos_ok``) resumable. A resume whose predecessor already paid
    # the chain (``chain_already_ran``) also counts as chained so
    # processing is not re-enqueued.
    assert 'chain_already_ran || (result.chained && importPhotosOk(result) !== false)) && result.tags_applied' in html
    # Resume must force ``skip_duplicates=true`` — a parent import
    # configured with ``skip_duplicates=false`` would otherwise carry
    # that false through ``importRetryBody`` and the collision resolver
    # would suffix-copy every previously-landed file, duplicating
    # catalog rows and chaining after-import over both the carried
    # originals and the new copies.
    # Resume keeps the parent's duplicate setting (the collision walk
    # adopts the parent's landings either way).
    assert 'retryBody.skip_duplicates = true' not in html
    # Import-in-place's overall counter pauses during discovery/metadata.
    # The jobs page must not turn that pause into a growing ETA or keep
    # rendering the previous source's filenames under the new phase.
    assert 'step.started_at && !importInPlacePhaseActive' in html
    assert 'isRunning && !importInPlacePhaseActive' in html
    # A classify step names its model in the header; the label space it
    # compares photos against (regional lists vs Tree of Life) is published
    # as step.label_source and must render under the step.
    assert 'step.label_source' in html
    assert 'tree-step-label-source' in html


def test_navbar_has_jobs_link(app_and_db):
    """Navbar on any page includes a link to /jobs."""
    app, _ = app_and_db
    client = app.test_client()
    assert 'href="/jobs"' in page_with_scripts(client, '/browse')


def test_bottom_panel_has_compact_jobs(app_and_db):
    """Bottom panel Jobs tab has compact layout with View link."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.get('/browse')
    html = resp.data.decode()
    assert 'bp-compact-job' in html or 'View history' in html or 'No active jobs' in html


def test_scan_job_has_steps(app_and_db, tmp_path):
    """Scan job defines steps for the jobs page tree view."""
    app, _ = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'test.jpg'))

    resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    job_id = resp.get_json()['job_id']

    data = wait_for_job_via_client(client, job_id)

    assert data['status'] == 'completed'
    assert 'steps' in data
    assert len(data['steps']) >= 2
    assert data['steps'][0]['id'] == 'scan'
    assert data['steps'][0]['status'] == 'completed'


def test_job_history_includes_parsed_tree(app_and_db, tmp_path):
    """GET /api/jobs/history returns parsed tree data for completed jobs."""
    app, _ = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'test.jpg'))

    resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    job_id = resp.get_json()['job_id']

    wait_for_job_via_client(client, job_id, wait_for_history=True)

    resp = client.get('/api/jobs/history?limit=5')
    assert resp.status_code == 200
    history = resp.get_json()
    assert len(history) > 0
    found = [h for h in history if h['id'] == job_id]
    assert len(found) > 0
    entry = found[0]
    # tree should be a parsed list, not a JSON string
    assert 'tree' in entry
    assert isinstance(entry['tree'], list)
    assert 'summary' in entry


def test_jobs_list_includes_active_workspace_id(app_and_db):
    """GET /api/jobs includes active_workspace_id."""
    app, db = app_and_db
    client = app.test_client()

    resp = client.get('/api/jobs')
    assert resp.status_code == 200
    data = resp.get_json()
    assert 'active_workspace_id' in data
    assert data['active_workspace_id'] == db._active_workspace_id


def test_jobs_list_includes_resource_budget_snapshot(app_and_db):
    app, _db = app_and_db
    data = app.test_client().get("/api/jobs").get_json()

    budget = data["resource_budget"]
    assert budget["cpu"]["capacity"] >= 1
    assert budget["lanes"]["cpu_ml"]["capacity"] == 1
    assert budget["lanes"]["model_construction"]["capacity"] == 1
    resources = {
        "cpu": budget["cpu"],
        "cpu_ml": budget["lanes"]["cpu_ml"],
        "model_construction": budget["lanes"]["model_construction"],
    }
    for resource in resources.values():
        assert 0 <= resource["available"] <= resource["capacity"]

    embedding_metrics = data["workload_metrics"]["embedding_cache"]
    assert embedding_metrics["active_producers"] >= 0
    assert embedding_metrics["single_flight_violations"] == 0


def test_jobs_list_includes_workspace_names(app_and_db):
    """GET /api/jobs includes workspace_names mapping."""
    app, _ = app_and_db
    client = app.test_client()

    resp = client.get('/api/jobs')
    assert resp.status_code == 200
    data = resp.get_json()
    assert 'workspace_names' in data
    assert isinstance(data['workspace_names'], dict)
    # Default workspace should be present
    assert len(data['workspace_names']) >= 1


def test_readiness_includes_exiftool_status(app_and_db):
    """Readiness endpoint should report exiftool installation status."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.get("/api/classify/readiness")
        assert resp.status_code == 200
        data = resp.get_json()
        assert "exiftool" in data
        assert "installed" in data["exiftool"]
        assert "brew_available" in data["exiftool"]
        assert isinstance(data["exiftool"]["installed"], bool)
        assert isinstance(data["exiftool"]["brew_available"], bool)
        assert isinstance(data["exiftool"]["hint"], str)


def test_readiness_reports_an_all_dropped_label_set_as_blocked(
    app_and_db, tmp_path, monkeypatch,
):
    """The classify job refuses this selection and the planner marks it
    blocked, so the preflight panel must not render an empty labels line."""
    import json as _json

    import labels as labels_mod

    names = ["Honey Mushroom", "Shaggy Parasol"]
    labels_file = tmp_path / "ambiguous.txt"
    labels_file.write_text("".join(name + "\n" for name in names))
    meta = {
        "name": "Ambiguous", "labels_file": str(labels_file),
        "label_identities": {name: {"ambiguous": True} for name in names},
        "labels_text_sha256": labels_mod._text_identity(names),
    }
    (tmp_path / "ambiguous.json").write_text(_json.dumps(meta))
    monkeypatch.setattr("labels.get_saved_labels", lambda: [meta])

    app, _ = app_and_db
    with app.test_client() as client:
        data = client.get(
            "/api/classify/readiness?labels_file=" + str(labels_file)
        ).get_json()
    assert data["labels_count"] == 0
    assert data["labels_blocked"] is True
    assert data["labels_skipped"] == 2
    assert data["use_tol"] is False

    # An explicitly selected empty file is blocked too — the job refuses it
    # rather than falling back to Tree of Life — but with nothing skipped.
    empty = tmp_path / "empty.txt"
    empty.write_text("")
    with app.test_client() as client:
        data = client.get(
            "/api/classify/readiness?labels_file=" + str(empty)
        ).get_json()
    assert data["labels_blocked"] is True
    assert data["labels_skipped"] == 0

    # A path deleted since the tab rendered is a fallback, not a refusal —
    # readiness must say what classify_job._any_present would do.
    with app.test_client() as client:
        data = client.get(
            "/api/classify/readiness?labels_files=" + str(tmp_path / "gone.txt")
        ).get_json()
    assert data["labels_blocked"] is False


def test_readiness_reports_partially_dropped_prompts(app_and_db, tmp_path, monkeypatch):
    """A cross-file collision drops one prompt but keeps the rest. No per-list
    badge can see that, so the preflight count must not read as "all of it"."""
    import json as _json

    import labels as labels_mod

    metas = []
    for name, identities in (
        ("a", {"Parrot": {"taxon_id": 18976, "scientific_name": "Amazona viridigenalis"}}),
        ("b", {"Parrot": {"taxon_id": 18997, "scientific_name": "Amazona rhodocorytha"}}),
        ("legacy", None),
    ):
        names = ["Parrot"] if identities else ["Parrot", "Robin"]
        path = tmp_path / f"{name}.txt"
        path.write_text("".join(n + "\n" for n in names))
        meta = {"name": name, "labels_file": str(path)}
        if identities:
            meta["label_identities"] = identities
            meta["labels_text_sha256"] = labels_mod._text_identity(names)
        (tmp_path / f"{name}.json").write_text(_json.dumps(meta))
        metas.append(meta)
    monkeypatch.setattr("labels.get_saved_labels", lambda: metas)

    app, _ = app_and_db
    query = "&".join(
        "labels_files=" + m["labels_file"] for m in metas
    )
    with app.test_client() as client:
        data = client.get("/api/classify/readiness?" + query).get_json()
    # The bare "Parrot" cannot be attributed to either taxon and is dropped;
    # the qualified pair and "Robin" survive.
    assert data["labels_count"] == 3
    assert data["labels_blocked"] is False
    assert data["labels_skipped"] == 1


def test_install_exiftool_endpoint_exists(app_and_db, monkeypatch):
    """Install-exiftool endpoint should exist and return JSON."""
    import shutil
    import subprocess
    import sys

    import metadata
    monkeypatch.setattr(sys, "platform", "darwin")
    original_which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda cmd: "/usr/local/bin/brew" if cmd == "brew" else (None if cmd == "exiftool" else original_which(cmd)))
    monkeypatch.setattr(metadata, "find_homebrew", lambda: "/usr/local/bin/brew")
    statuses = iter([
        {"available": False, "path": "", "version": None, "error": None, "hint": ""},
        {"available": True, "path": "/usr/local/bin/exiftool", "version": "13.59", "error": None, "hint": ""},
    ])
    monkeypatch.setattr(metadata, "exiftool_status", lambda: next(statuses))
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: type("R", (), {"returncode": 0, "stderr": ""})())
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/system/install-exiftool")
        assert resp.status_code == 200
        data = resp.get_json()
        assert data.get("success") is True
        assert data["exiftool"]["path"] == "/usr/local/bin/exiftool"


def test_install_exiftool_verifies_homebrew_result(app_and_db, monkeypatch):
    """A successful brew exit must not mask an undiscoverable ExifTool."""
    import subprocess
    import sys

    import metadata

    unavailable = {
        "available": False,
        "path": "",
        "version": None,
        "error": "not found",
        "hint": "",
    }
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(metadata, "exiftool_status", lambda: unavailable)
    monkeypatch.setattr(metadata, "find_homebrew", lambda: "/opt/homebrew/bin/brew")
    monkeypatch.setattr(
        subprocess, "run",
        lambda *a, **kw: type("R", (), {"returncode": 0, "stderr": ""})(),
    )

    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/system/install-exiftool")
        assert resp.status_code == 200
        data = resp.get_json()
        assert data["success"] is False
        assert "could not run ExifTool" in data["error"]


def test_install_exiftool_fails_without_brew(app_and_db, monkeypatch):
    """Install endpoint should fail gracefully when brew is not available."""
    import shutil
    import sys

    import metadata
    monkeypatch.setattr(sys, "platform", "darwin")
    original_which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda cmd: None if cmd in ("brew", "exiftool") else original_which(cmd))
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": False, "path": "", "version": None,
        "error": None, "hint": "",
    })
    monkeypatch.setattr(metadata, "find_homebrew", lambda: None)
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/system/install-exiftool")
        data = resp.get_json()
        assert data.get("success") is False
        assert "brew" in data.get("error", "").lower()


def test_install_exiftool_without_brew_in_desktop_build_says_reinstall(app_and_db, monkeypatch, tmp_path):
    """The macOS desktop build ships ExifTool: when its copy will not run and
    Homebrew is absent, the user is told to reinstall Vireo, not to install
    Homebrew."""
    import sys

    import metadata
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(sys, "_MEIPASS", str(tmp_path), raising=False)
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": False, "path": "", "version": None,
        "error": None, "hint": "",
    })
    monkeypatch.setattr(metadata, "find_homebrew", lambda: None)
    app, _ = app_and_db
    with app.test_client() as client:
        data = client.post("/api/system/install-exiftool").get_json()
    assert data["success"] is False
    assert "Reinstall Vireo" in data["error"]
    assert "brew" not in data["error"].lower()


def test_pipeline_job_with_collection_returns_job_id(app_and_db):
    """Pipeline with collection_id should start and return job_id."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)
    col_id = db.collections.add("Test", json.dumps([]))
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "skip_extract_masks": True,
            "skip_regroup": True,
        })
        assert resp.status_code == 200
        data = resp.get_json()
        assert "job_id" in data
        assert data["job_id"].startswith("pipeline-")


def test_pipeline_job_config_includes_collection_name(app_and_db, monkeypatch):
    """Collection-scoped jobs carry the collection name for the Jobs page."""
    import json

    import pipeline_job
    from db import Database

    app, _ = app_and_db
    db = Database(app.config["DB_PATH"])
    db.set_active_workspace(db._active_workspace_id)
    col_id = db.collections.add("Costa Rica selects", json.dumps([]))
    db.commit()

    def fake_run(job, runner, db_path, workspace_id, params, thumb_cache_dir=None,
                 **_kwargs):
        return {"ok": True}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", fake_run)

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "skip_classify": True,
            "skip_extract_masks": True,
            "skip_regroup": True,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["collection_id"] == col_id
        assert cfg["collection_name"] == "Costa Rica selects"


def test_pipeline_auto_skips_classify_when_no_model(app_and_db):
    """Pipeline should auto-skip classify/extract/regroup when no model is available."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)
    col_id = db.collections.add("Test", json.dumps([]))
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            # Don't set skip_classify — let the auto-skip kick in
        })
        assert resp.status_code == 200
        data = resp.get_json()
        assert "job_id" in data
        assert "model_warning" in data
        assert "skipped" in data["model_warning"].lower() or "no model" in data["model_warning"].lower()


def test_update_step_current_file(app_and_db):
    """update_step supports current_file field on steps."""
    from job_runner.steps import StepTree
    jobs = {}
    steps = StepTree(__import__('threading').Lock(), jobs)

    job_id = "test-cf"
    jobs[job_id] = {
        "id": job_id,
        "steps": [
            {"id": "scan", "label": "Scan", "status": "running"},
        ],
    }
    steps.update_step(job_id, "scan", current_file="DSC_0001.NEF")
    assert jobs[job_id]["steps"][0]["current_file"] == "DSC_0001.NEF"


def test_update_step_records_the_pause_total_when_a_step_starts():
    """A step keeps the job's pause total from the moment it began, so the
    jobs page can subtract only the pauses that happened during the step."""
    from job_runner.steps import StepTree
    jobs = {"j": {"id": "j", "paused_seconds": 42.5, "steps": [
        {"id": "copy", "label": "Copy", "status": "pending", "started_at": None},
    ]}}
    steps = StepTree(__import__('threading').Lock(), jobs)

    steps.update_step("j", "copy", status="running")
    jobs["j"]["paused_seconds"] = 3642.5
    steps.update_step("j", "copy", status="running")

    assert jobs["j"]["steps"][0]["paused_seconds_at_start"] == 42.5


def test_start_job_ids_unique_within_same_millisecond(app_and_db, monkeypatch):
    """start() ids carry a monotonic suffix — two same-type jobs started in
    the same millisecond previously collided, overwriting each other's
    registration and history row."""
    import time as _time

    import jobs as jobs_mod
    from jobs import JobRunner
    # Freeze the clock so every start() provably lands in the same
    # millisecond — without this a slow CI worker could space the calls
    # out and the old (suffix-less) implementation would also pass.
    frozen = _time.time()
    monkeypatch.setattr(jobs_mod.time, "time", lambda: frozen)
    runner = JobRunner()
    ids = [runner.start("scan", lambda j: None) for _ in range(10)]
    assert len(set(ids)) == 10


def test_update_step_cancelled_is_terminal(app_and_db):
    """status='cancelled' finalizes a step (finished_at + duration), same as
    completed/failed — classify/pipeline steps report it on user cancel."""
    from job_runner.steps import StepTree
    jobs = {}
    steps = StepTree(__import__('threading').Lock(), jobs)

    job_id = "test-cancel-step"
    jobs[job_id] = {
        "id": job_id,
        "steps": [
            {"id": "classify", "label": "Classify", "status": "pending",
             "started_at": None, "finished_at": None, "duration": None},
        ],
    }
    steps.update_step(job_id, "classify", status="running")
    steps.update_step(job_id, "classify", status="cancelled",
                      summary="Cancelled (3 of 10 processed)")
    step = jobs[job_id]["steps"][0]
    assert step["status"] == "cancelled"
    assert step["finished_at"] is not None
    assert step["duration"] is not None


def test_scan_step_has_progress(app_and_db, tmp_path):
    """Scan step reports step-level progress with current/total."""
    app, _ = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'a.jpg'))
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'b.jpg'))

    resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    job_id = resp.get_json()['job_id']

    data = wait_for_job_via_client(client, job_id)

    assert data['status'] == 'completed'
    scan_step = data['steps'][0]
    assert scan_step['id'] == 'scan'
    # After completion, progress should have current == total
    assert 'progress' in scan_step
    assert scan_step['progress']['current'] == scan_step['progress']['total']
    assert scan_step['progress']['total'] >= 2


def test_pipeline_thumbnail_step_has_progress(app_and_db, tmp_path):
    """Thumbnail step in pipeline reports step-level progress."""
    app, db = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'a.jpg'))

    scan_resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    wait_for_job_via_client(client, scan_resp.get_json()['job_id'])
    photo_ids = [r['id'] for r in db.conn.execute(
        "SELECT id FROM photos WHERE filename = 'a.jpg'"
    )]
    collection_id = db.collections.add(
        'Thumbnail progress',
        json.dumps([{'field': 'photo_ids', 'value': photo_ids}]),
    )
    db.commit()
    resp = client.post('/api/jobs/pipeline', json={
        'collection_id': collection_id,
        'skip_classify': True,
        'skip_extract_masks': True,
        'skip_regroup': True,
    })
    job_id = resp.get_json()['job_id']

    data = wait_for_job_via_client(client, job_id)

    assert data['status'] == 'completed'
    thumb_step = next(s for s in data['steps'] if s['id'] == 'thumbnails')
    assert 'progress' in thumb_step
    assert thumb_step['progress']['current'] > 0


def test_pipeline_preview_step_has_progress(app_and_db, tmp_path):
    """Preview step in pipeline reports step-level progress."""
    app, db = app_and_db
    client = app.test_client()

    scan_dir = str(tmp_path / "scanme")
    os.makedirs(scan_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(scan_dir, 'a.jpg'))

    scan_resp = client.post('/api/jobs/scan', json={'root': scan_dir})
    wait_for_job_via_client(client, scan_resp.get_json()['job_id'])
    photo_ids = [r['id'] for r in db.conn.execute(
        "SELECT id FROM photos WHERE filename = 'a.jpg'"
    )]
    collection_id = db.collections.add(
        'Preview progress',
        json.dumps([{'field': 'photo_ids', 'value': photo_ids}]),
    )
    db.commit()
    resp = client.post('/api/jobs/pipeline', json={
        'collection_id': collection_id,
        'skip_classify': True,
        'skip_extract_masks': True,
        'skip_regroup': True,
    })
    job_id = resp.get_json()['job_id']

    data = wait_for_job_via_client(client, job_id)

    assert data['status'] == 'completed'
    preview_step = next(s for s in data['steps'] if s['id'] == 'previews')
    assert 'progress' in preview_step
    assert preview_step['progress']['total'] > 0


def test_job_export_returns_job_id(app_and_db, tmp_path):
    """POST /api/jobs/export starts a background export and returns job_id."""
    app, db = app_and_db
    client = app.test_client()

    photos = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchall()
    photo_ids = [p["id"] for p in photos]
    dest = str(tmp_path / "export_out")

    resp = client.post("/api/jobs/export", json={
        "photo_ids": photo_ids,
        "destination": dest,
        "naming_template": "{original}",
    })
    assert resp.status_code == 200
    data = resp.get_json()
    assert "job_id" in data
    assert data["job_id"].startswith("export-")


def test_job_export_preflight_reports_numbered_collision_name(
    app_and_db, tmp_path,
):
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute(
        "SELECT id, folder_id FROM photos WHERE filename = 'bird1.jpg'"
    ).fetchone()
    source = tmp_path / "source"
    source.mkdir()
    Image.new("RGB", (20, 20)).save(source / "bird1.jpg", "JPEG")
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE id = ?",
        (str(source), photo["folder_id"]),
    )
    db.conn.commit()
    destination = tmp_path / "export_out"
    destination.mkdir()
    Image.new("RGB", (20, 20)).save(destination / "bird1.jpg", "JPEG")

    resp = client.post("/api/jobs/export/preflight", json={
        "photo_ids": [photo["id"]],
        "destination": str(destination),
        "naming_template": "{original}",
        "format": "jpg",
    })

    assert resp.status_code == 200
    assert resp.get_json() == {
        "location_summary": {"photo_count": 1, "gps_count": 0, "place_count": 0},
        "metadata": {"requested_fields": [], "metadata_free": True,
                     "description": "None selected — metadata-free export"},
        "rename_count": 1,
        "renames": [{
            "photo_id": photo["id"],
            "requested_name": "bird1.jpg",
            "export_name": "bird1_2.jpg",
            "destination": str(destination),
        }],
        "truncated": False,
        "destination_folder_count": 1,
        "destination_folders": [str(destination)],
    }


def test_job_export_preflight_reports_destination_folders(
    app_and_db, tmp_path,
):
    """Without a custom destination each photo lands next to its original,
    so the preflight names every folder the export writes into, in order."""
    app, db = app_and_db
    client = app.test_client()
    rows = db.conn.execute(
        "SELECT id, folder_id, filename FROM photos "
        "WHERE filename IN ('bird1.jpg', 'bird2.jpg') ORDER BY filename"
    ).fetchall()
    assert rows[0]["folder_id"] != rows[1]["folder_id"]
    folders = []
    for index, row in enumerate(rows):
        folder = tmp_path / f"source{index}"
        folder.mkdir()
        Image.new("RGB", (20, 20)).save(folder / row["filename"], "JPEG")
        db.conn.execute(
            "UPDATE folders SET path = ? WHERE id = ?",
            (str(folder), row["folder_id"]),
        )
        folders.append(folder)
    db.conn.execute("UPDATE photos SET latitude = 0, longitude = 10 WHERE id = ?", (rows[0]["id"],))
    db.conn.commit()
    ids = [row["id"] for row in rows]

    resp = client.post("/api/jobs/export/preflight", json={
        "photo_ids": ids,
        "destination": "",
        "export_to_subfolder": True,
        "subfolder_name": "exported",
    })

    assert resp.status_code == 200
    data = resp.get_json()
    assert data["location_summary"] == {"photo_count": 2, "gps_count": 1, "place_count": 0}
    assert data["destination_folder_count"] == 2
    assert data["destination_folders"] == [str(folders[0]), str(folders[1])]

    resp = client.post("/api/jobs/export/preflight", json={
        "photo_ids": ids,
        "destination": str(tmp_path / "out"),
    })
    data = resp.get_json()
    assert data["destination_folder_count"] == 1
    assert data["destination_folders"] == [str(tmp_path / "out")]

def test_job_export_preflight_lists_files_only_when_asked(app_and_db, tmp_path, monkeypatch):
    import web.export as web_export

    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id, folder_id FROM photos WHERE filename = 'bird1.jpg'").fetchone()
    Image.new("RGB", (20, 20)).save(tmp_path / "bird1.jpg", "JPEG")
    db.conn.execute("UPDATE folders SET path = ? WHERE id = ?", (str(tmp_path), photo["folder_id"]))
    db.commit()
    body = {"photo_ids": [photo["id"], 999_999], "destination": str(tmp_path / "out")}
    plain = client.post("/api/jobs/export/preflight", json=body).get_json()
    assert "files" not in plain and "skipped" not in plain

    body["list_files"] = True
    listed = client.post("/api/jobs/export/preflight", json=body).get_json()
    key = listed["files"][0].pop("content_key")
    assert listed["files"] == [{
        "photo_id": photo["id"], "path": str(tmp_path / "out" / "bird1.jpg"), "edited": False,
        "has_coordinates": False, "has_place_name": False,
    }]
    assert listed["skipped"] == [{"photo_id": 999_999, "reason": "not visible in this workspace"}]
    db.set_photo_edit_recipe(photo["id"], {"rotation": 90})
    db.commit()
    edited = client.post("/api/jobs/export/preflight", json=body).get_json()["files"][0]
    assert edited["edited"] is True and edited["content_key"] != key
    monkeypatch.setattr(web_export, "MAX_LISTED_FILES", 1)
    assert client.post("/api/jobs/export/preflight", json=body).status_code == 400


def test_job_export_preflight_reports_unverifiable_destination(
    app_and_db, monkeypatch,
):
    import export as export_mod

    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    def fail_preflight(**_kwargs):
        raise export_mod.ExportPreflightError("destination cannot be verified")

    monkeypatch.setattr(export_mod, "preview_export", fail_preflight)

    resp = client.post("/api/jobs/export/preflight", json={
        "photo_ids": [photo["id"]],
        "destination": "",
    })

    assert resp.status_code == 409
    assert resp.get_json()["error"] == "destination cannot be verified"


def test_job_export_missing_photo_ids(app_and_db):
    """POST /api/jobs/export without photo_ids returns 400."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/export", json={"destination": "/tmp/out"})
    assert resp.status_code == 400


def test_job_export_without_destination_uses_original_folder(app_and_db):
    """POST /api/jobs/export accepts the beside-originals default."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={"photo_ids": [photo["id"]]})

    assert resp.status_code == 200
    job = app._job_runner.get(resp.get_json()["job_id"])
    assert job["config"]["destination"] == ""
    assert job["config"]["destination_mode"] == "original"
    assert job["config"]["export_to_subfolder"] is False
    assert job["config"]["subfolder_name"] is None


def test_job_export_subfolder_option_must_be_boolean(app_and_db):
    """POST /api/jobs/export rejects ambiguous subfolder values."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={
        "photo_ids": [photo["id"]],
        "export_to_subfolder": "yes",
    })

    assert resp.status_code == 400
    assert "must be a boolean" in resp.get_json()["error"]


def test_job_export_reveal_option_must_be_boolean(app_and_db):
    """POST /api/jobs/export rejects ambiguous reveal values."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={
        "photo_ids": [photo["id"]],
        "reveal_after_export": "yes",
    })

    assert resp.status_code == 400
    assert "must be a boolean" in resp.get_json()["error"]


def test_job_export_reveals_successful_output(
    client_with_photo, tmp_path, monkeypatch,
):
    """The opt-in reveal runs after rendering and receives the output path."""
    import export as export_module

    app, _db, photo_id = client_with_photo
    destination = tmp_path / "exports"
    reveal_calls = []

    def fake_reveal(paths):
        reveal_calls.append(paths)
        return True

    monkeypatch.setattr(export_module, "reveal_exported_files", fake_reveal)
    response = app.test_client().post("/api/jobs/export", json={
        "photo_ids": [photo_id],
        "destination": str(destination),
        "reveal_after_export": True,
    })
    assert response.status_code == 200

    job = wait_for_job_via_client(
        app.test_client(), response.get_json()["job_id"],
    )
    output = destination / "test.jpg"
    assert job["status"] == "completed"
    assert job["result"]["revealed"] is True
    assert "files" not in job["result"]
    assert reveal_calls == [[str(output)]]
    assert output.is_file()


def test_job_export_rejects_invalid_subfolder_name(app_and_db):
    """POST /api/jobs/export refuses path-escaping subfolder names."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    for bad in ("../escape", "a/b", "a\\b", ".."):
        resp = client.post("/api/jobs/export", json={
            "photo_ids": [photo["id"]],
            "export_to_subfolder": True,
            "subfolder_name": bad,
        })
        assert resp.status_code == 400
        assert "subfolder_name" in resp.get_json()["error"]


def test_job_export_preflight_rejects_invalid_subfolder_name(app_and_db):
    """The preflight applies the same subfolder-name validation as export."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export/preflight", json={
        "photo_ids": [photo["id"]],
        "export_to_subfolder": True,
        "subfolder_name": "../escape",
    })
    assert resp.status_code == 400
    assert "subfolder_name" in resp.get_json()["error"]


def test_job_export_ignores_subfolder_name_when_subfolder_disabled(app_and_db):
    """subfolder_name is inert while the subfolder checkbox is off."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={
        "photo_ids": [photo["id"]],
        "export_to_subfolder": False,
        "subfolder_name": "not/valid",
    })
    assert resp.status_code == 200


def test_job_export_writes_into_renamed_subfolder(client_with_photo, tmp_path):
    """A renamed subfolder replaces the historical "exported" directory."""
    app, _db, photo_id = client_with_photo
    destination = tmp_path / "exports"

    response = app.test_client().post("/api/jobs/export", json={
        "photo_ids": [photo_id],
        "destination": str(destination),
        "export_to_subfolder": True,
        "subfolder_name": "finals",
    })
    assert response.status_code == 200

    job = wait_for_job_via_client(
        app.test_client(), response.get_json()["job_id"],
    )
    assert job["status"] == "completed"
    assert job["config"]["subfolder_name"] == "finals"
    assert (destination / "finals" / "test.jpg").is_file()
    assert not (destination / "exported").exists()


def test_export_presets_crud_roundtrip(app_and_db, tmp_path):
    """Save, list, replace, and delete presets through /api/export/presets."""
    app, _db = app_and_db
    client = app.test_client()

    assert client.get("/api/export/presets").get_json() == {"presets": []}

    resp = client.post("/api/export/presets", json={
        "name": "default",
        "settings": {
            "destination": str(tmp_path / "out"),
            "export_to_subfolder": True,
            "subfolder_name": "finals",
            "reveal_after_export": True,
            "format": "jpg",
            "max_size": 2048,
            "quality": 85,
            "naming_template": "{date}_{original}",
            "metadata_fields": ["species"],
        },
    })
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["ok"] is True
    assert body["replaced"] is False

    listed = client.get("/api/export/presets").get_json()["presets"]
    assert [p["name"] for p in listed] == ["default"]
    assert listed[0]["settings"]["subfolder_name"] == "finals"
    assert listed[0]["settings"]["reveal_after_export"] is True

    # Replacement is conditional so an uncached client cannot silently
    # overwrite a preset created elsewhere.
    resp = client.post("/api/export/presets", json={
        "name": "default",
        "settings": {"quality": 70},
    })
    assert resp.status_code == 409
    assert resp.get_json()["code"] == "export_preset_exists"
    assert client.get("/api/export/presets").get_json()["presets"][0][
        "settings"
    ]["quality"] == 85

    # Confirmed replacement succeeds, and omitted keys reset to defaults (a
    # preset is a full dialog snapshot, not a patch).
    resp = client.post("/api/export/presets", json={
        "name": "default",
        "settings": {"quality": 70},
        "replace": True,
    })
    assert resp.status_code == 200
    assert resp.get_json()["replaced"] is True
    listed = client.get("/api/export/presets").get_json()["presets"]
    assert len(listed) == 1
    assert listed[0]["settings"]["quality"] == 70
    assert listed[0]["settings"]["export_to_subfolder"] is False

    assert client.delete("/api/export/presets/default").status_code == 200
    assert client.get("/api/export/presets").get_json() == {"presets": []}
    assert client.delete("/api/export/presets/default").status_code == 404


def test_export_presets_sorted_by_name(app_and_db):
    """Listing returns presets alphabetically regardless of save order."""
    app, _db = app_and_db
    client = app.test_client()

    for name in ("Web small", "archive", "Default"):
        resp = client.post("/api/export/presets", json={
            "name": name, "settings": {},
        })
        assert resp.status_code == 200

    listed = client.get("/api/export/presets").get_json()["presets"]
    assert [p["name"] for p in listed] == ["archive", "Default", "Web small"]


def test_export_presets_rejects_invalid_payloads(app_and_db):
    """Preset saves are validated with the export endpoint's rules."""
    app, _db = app_and_db
    client = app.test_client()

    resp = client.post("/api/export/presets", json={"name": "", "settings": {}})
    assert resp.status_code == 400

    resp = client.post("/api/export/presets", json={
        "name": "x", "settings": {"sharpen": 70},
    })
    assert resp.status_code == 400
    assert "unknown preset settings" in resp.get_json()["error"]

    resp = client.post("/api/export/presets", json={
        "name": "x", "settings": {"destination": "relative/path"},
    })
    assert resp.status_code == 400
    assert "absolute path" in resp.get_json()["error"]

    resp = client.post("/api/export/presets", json={
        "name": "x", "settings": {
            "export_to_subfolder": True,
            "subfolder_name": "a/b",
        },
    })
    assert resp.status_code == 400
    assert "subfolder_name" in resp.get_json()["error"]

    resp = client.post("/api/export/presets", json={
        "name": "x",
        "settings": {
            "export_to_subfolder": False,
            "subfolder_name": "a/b",
        },
    })
    assert resp.status_code == 200
    assert resp.get_json()["preset"]["settings"]["subfolder_name"] == "exported"
    assert client.delete("/api/export/presets/x").status_code == 200

    resp = client.post("/api/export/presets", json={
        "name": "replace flag",
        "settings": {},
        "replace": "yes",
    })
    assert resp.status_code == 400
    assert "replace must be a boolean" in resp.get_json()["error"]

    # Truthy non-object JSON bodies (array, string, number) must produce a
    # 400 validation error, not a 500 from AttributeError on ``.get(...)``.
    for bad in ([1, 2, 3], "default", 3):
        resp = client.post(
            "/api/export/presets",
            data=json.dumps(bad),
            content_type="application/json",
        )
        assert resp.status_code == 400, bad
        assert "JSON object" in resp.get_json()["error"]

    assert client.get("/api/export/presets").get_json() == {"presets": []}


def test_job_export_does_not_reveal_after_cancellation(
    client_with_photo, tmp_path, monkeypatch,
):
    """Cancellation after rendering suppresses the file-manager launch."""
    import export as export_module

    app, _db, photo_id = client_with_photo
    destination = tmp_path / "cancelled-exports"
    runner = app._job_runner
    real_export_photos = export_module.export_photos
    reveal_calls = []

    def cancel_after_export(*args, **kwargs):
        result = real_export_photos(*args, **kwargs)
        job_id = next(
            job_id
            for job_id, job in runner._jobs.items()
            if job["type"] == "export" and job["status"] == "running"
        )
        assert runner.cancel_job(job_id) is True
        return result

    monkeypatch.setattr(export_module, "export_photos", cancel_after_export)
    monkeypatch.setattr(
        export_module, "reveal_exported_files", reveal_calls.append,
    )
    response = app.test_client().post("/api/jobs/export", json={
        "photo_ids": [photo_id],
        "destination": str(destination),
        "reveal_after_export": True,
    })
    assert response.status_code == 200

    job = wait_for_job_via_client(
        app.test_client(), response.get_json()["job_id"],
    )
    assert job["status"] == "cancelled"
    assert job["result"]["revealed"] is False
    assert reveal_calls == []
    assert (destination / "test.jpg").is_file()


def test_job_export_relative_destination(app_and_db):
    """POST /api/jobs/export with relative destination returns 400."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/export", json={
        "photo_ids": [1],
        "destination": "relative/path",
    })
    assert resp.status_code == 400


def test_job_export_invalid_format(app_and_db, tmp_path):
    """POST /api/jobs/export rejects unsupported output formats."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={
        "photo_ids": [photo["id"]],
        "destination": str(tmp_path / "out"),
        "format": "bmp",
    })

    assert resp.status_code == 400
    assert "format must be one of" in resp.get_json()["error"]


def test_job_export_invalid_quality(app_and_db, tmp_path):
    """POST /api/jobs/export rejects JPEG quality outside Pillow's range."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={
        "photo_ids": [photo["id"]],
        "destination": str(tmp_path / "out"),
        "quality": 101,
    })

    assert resp.status_code == 400
    assert "quality must be an integer" in resp.get_json()["error"]


def test_job_export_invalid_max_size(app_and_db, tmp_path):
    """POST /api/jobs/export rejects nonsensical resize settings."""
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={
        "photo_ids": [photo["id"]],
        "destination": str(tmp_path / "out"),
        "max_size": "large",
    })

    assert resp.status_code == 400
    assert "max_size must be a positive integer" in resp.get_json()["error"]


def test_job_export_rejects_unknown_metadata_field(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    photo = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()

    resp = client.post("/api/jobs/export", json={
        "photo_ids": [photo["id"]],
        "destination": str(tmp_path / "out"),
        "metadata_fields": ["private_notes"],
    })

    assert resp.status_code == 400
    assert "metadata_fields entries must be one of" in resp.get_json()["error"]


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_ingest_saves_recent_destination(app_and_db, tmp_path, monkeypatch):
    """Starting a pipeline with a destination saves it to recent_destinations in config."""
    import config as cfg
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))

    app, db = app_and_db
    src = tmp_path / "src"
    src.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()

    from PIL import Image
    Image.new("RGB", (100, 100)).save(str(src / "bird.jpg"))

    with app.test_client() as c:
        resp = c.post("/api/jobs/pipeline", json={
            "sources": [str(src)],
            "destination": str(dst),
        })
        assert resp.status_code == 200

    config = cfg.load()
    assert config["ingest"]["recent_destinations"] == [str(dst)]


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_recent_destinations_deduplicates_and_limits(app_and_db, tmp_path, monkeypatch):
    """Recent destinations deduplicates and limits to 5 entries."""
    import config as cfg
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))

    app, db = app_and_db
    src = tmp_path / "src"
    src.mkdir()

    from PIL import Image
    Image.new("RGB", (100, 100)).save(str(src / "bird.jpg"))

    # Create 6 destination directories
    dsts = []
    for i in range(6):
        d = tmp_path / f"dst{i}"
        d.mkdir()
        dsts.append(str(d))

    with app.test_client() as c:
        # Fill up 6 destinations
        for d in dsts:
            c.post("/api/jobs/pipeline", json={
                "sources": [str(src)],
                "destination": d,
            })

    config = cfg.load()
    recents = config["ingest"]["recent_destinations"]
    assert len(recents) == 5
    # Most recent first
    assert recents[0] == dsts[5]

    # Re-use dst1 — should move to front
    with app.test_client() as c:
        c.post("/api/jobs/pipeline", json={
            "sources": [str(src)],
            "destination": dsts[1],
        })
    config = cfg.load()
    recents = config["ingest"]["recent_destinations"]
    assert recents[0] == dsts[1]
    assert len(recents) == 5


def test_job_cancel_unknown_job_returns_404(app_and_db):
    """POST /api/jobs/<id>/cancel returns 404 for unknown job."""
    app, _ = app_and_db
    with app.test_client() as c:
        resp = c.post("/api/jobs/does-not-exist/cancel")
        assert resp.status_code == 404


def test_job_cancel_running_job_marks_cancelled(app_and_db):
    """POST /api/jobs/<id>/cancel signals a running job, which then finishes
    with status 'cancelled' instead of 'completed'."""
    app, _ = app_and_db
    runner = app._job_runner

    release = {"go": False}

    def slow_work(job):
        # Poll for cancellation so the work function exits promptly.
        for _ in range(200):
            if runner.is_cancelled(job["id"]):
                return {"stopped": True}
            if release["go"]:
                return {"stopped": False}
            time.sleep(0.05)
        return {"stopped": False}

    job_id = runner.start("test", slow_work, pausable=False)

    with app.test_client() as c:
        resp = c.post(f"/api/jobs/{job_id}/cancel")
        assert resp.status_code == 200
        data = resp.get_json()
        assert data.get("cancelled") is True

    # Wait for the work function to observe cancellation and exit.
    job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "cancelled"


def test_job_cancel_finished_job_returns_404(app_and_db):
    """Cancelling a job that has already finished returns 404."""
    app, _ = app_and_db
    runner = app._job_runner

    def quick_work(job):
        return {"ok": True}

    job_id = runner.start("test", quick_work, pausable=False)

    wait_for_job_via_runner(runner, job_id)

    with app.test_client() as c:
        resp = c.post(f"/api/jobs/{job_id}/cancel")
        assert resp.status_code == 404


def test_job_pause_and_resume_api(app_and_db):
    """The Jobs API exposes cooperative pause/resume state transitions."""
    app, _ = app_and_db
    runner = app._job_runner
    progress = {"count": 0}
    finish = threading.Event()

    def work(job):
        while not finish.is_set():
            if runner.is_cancelled(job["id"]):
                break
            progress["count"] += 1
            time.sleep(0.01)
        return {"count": progress["count"]}

    job_id = runner.start("scan", work, pausable=True)

    with app.test_client() as c:
        paused = c.post(f"/api/jobs/{job_id}/pause")
        assert paused.status_code == 200
        assert paused.get_json()["status"] == "pausing"
        _wait_for_runner_status(runner, job_id, "paused")

        before = progress["count"]
        time.sleep(0.08)
        assert progress["count"] == before

        resumed = c.post(f"/api/jobs/{job_id}/resume")
        assert resumed.status_code == 200
        assert resumed.get_json()["status"] == "running"
        finish.set()

    assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"


def test_job_pause_api_rejects_unsupported_job(app_and_db):
    app, _ = app_and_db
    runner = app._job_runner
    release = threading.Event()

    def work(_job):
        release.wait(timeout=synchronization_timeout(2))
        return {}

    job_id = runner.start("test", work, pausable=False)
    with app.test_client() as c:
        resp = c.post(f"/api/jobs/{job_id}/pause")
        assert resp.status_code == 409
        assert "does not support" in resp.get_json()["error"]
    release.set()
    wait_for_job_via_runner(runner, job_id)


# --- Pipeline metadata auto-repair tests ---

def test_find_broken_metadata_folders_returns_empty_when_healthy(app_and_db):
    """_find_broken_metadata_folders returns [] when all photos have good
    metadata."""
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    # The fixture's 3 photos all have populated timestamps and .jpg ext,
    # so none should match the detection rule.
    photo_ids = [p["id"] for p in db.conn.execute(
        "SELECT id FROM photos"
    ).fetchall()]
    assert _find_broken_metadata_folders(db, photo_ids) == []


def test_find_broken_metadata_folders_detects_null_timestamp(app_and_db, monkeypatch):
    """_find_broken_metadata_folders flags a photo whose timestamp is NULL
    and returns its file path so the repair path can restrict the scan."""
    import pipeline_job
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    # Fixture rows point at synthetic /photos paths that don't exist on
    # disk; treat all DB rows as present for the SQL/grouping assertions.
    monkeypatch.setattr(pipeline_job.os.path, "isfile", lambda _p: True)

    # Break one photo's timestamp.
    row = db.conn.execute(
        "SELECT id, folder_id FROM photos WHERE filename='bird1.jpg'"
    ).fetchone()
    db.conn.execute("UPDATE photos SET timestamp=NULL WHERE id=?", (row["id"],))
    db.conn.commit()

    photo_ids = [p["id"] for p in db.conn.execute(
        "SELECT id FROM photos"
    ).fetchall()]
    result = _find_broken_metadata_folders(db, photo_ids)
    folder_path = db.conn.execute(
        "SELECT path FROM folders WHERE id=?", (row["folder_id"],)
    ).fetchone()["path"]
    assert result == [(folder_path, [os.path.join(folder_path, "bird1.jpg")])]


def test_find_broken_metadata_folders_detects_raw_thumb_dims(app_and_db, monkeypatch):
    """_find_broken_metadata_folders flags a RAW photo with sub-1000px
    width (the embedded-thumbnail bug) even when timestamp is populated."""
    import pipeline_job
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    monkeypatch.setattr(pipeline_job.os.path, "isfile", lambda _p: True)

    row = db.conn.execute(
        "SELECT id, folder_id FROM photos WHERE filename='bird1.jpg'"
    ).fetchone()
    db.conn.execute(
        "UPDATE photos SET extension='.nef', width=160, height=120 "
        "WHERE id=?", (row["id"],)
    )
    db.conn.commit()

    photo_ids = [p["id"] for p in db.conn.execute(
        "SELECT id FROM photos"
    ).fetchall()]
    result = _find_broken_metadata_folders(db, photo_ids)
    assert len(result) == 1
    # One file in the folder — bird1.jpg with the fake .nef extension.
    assert len(result[0][1]) == 1
    assert result[0][1][0].endswith("bird1.jpg")


def test_find_broken_metadata_folders_ignores_out_of_scope(app_and_db):
    """Broken photos outside the passed photo_ids list are not returned."""
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    # Break bird1, but only pass bird2's id in scope.
    bird1 = db.conn.execute(
        "SELECT id FROM photos WHERE filename='bird1.jpg'"
    ).fetchone()["id"]
    bird2 = db.conn.execute(
        "SELECT id FROM photos WHERE filename='bird2.jpg'"
    ).fetchone()["id"]
    db.conn.execute("UPDATE photos SET timestamp=NULL WHERE id=?", (bird1,))
    db.conn.commit()

    assert _find_broken_metadata_folders(db, [bird2]) == []


def test_find_broken_metadata_folders_excludes_exif_extracted(app_and_db):
    """A row whose timestamp is NULL but exif_data is populated is NOT
    returned. Such rows represent photos where ExifTool already ran and
    the source file genuinely has no DateTimeOriginal (e.g. screenshots).
    The scanner's exif_extracted guard would skip them on re-scan anyway,
    so flagging them as repairable would cause the repair path to fire
    forever without doing useful work."""
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    row = db.conn.execute(
        "SELECT id FROM photos WHERE filename='bird1.jpg'"
    ).fetchone()
    db.conn.execute(
        "UPDATE photos SET timestamp=NULL, exif_data='{\"File\":{}}' "
        "WHERE id=?", (row["id"],)
    )
    db.conn.commit()

    photo_ids = [p["id"] for p in db.conn.execute(
        "SELECT id FROM photos"
    ).fetchall()]
    assert _find_broken_metadata_folders(db, photo_ids) == []


def test_find_broken_metadata_folders_groups_by_folder(app_and_db, monkeypatch):
    """Multiple broken photos in the same folder are returned as one
    folder entry with a count."""
    import pipeline_job
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    monkeypatch.setattr(pipeline_job.os.path, "isfile", lambda _p: True)

    # Break both photos in folder '/photos/2024' (bird1 and bird3).
    db.conn.execute(
        "UPDATE photos SET timestamp=NULL "
        "WHERE filename IN ('bird1.jpg', 'bird3.jpg')"
    )
    db.conn.commit()

    photo_ids = [p["id"] for p in db.conn.execute(
        "SELECT id FROM photos"
    ).fetchall()]
    result = _find_broken_metadata_folders(db, photo_ids)
    assert len(result) == 1
    folder, paths = result[0]
    assert folder == '/photos/2024'
    assert len(paths) == 2
    assert sorted(os.path.basename(p) for p in paths) == ['bird1.jpg', 'bird3.jpg']


def test_find_broken_metadata_folders_filters_missing_files(app_and_db, tmp_path):
    """Rows whose file no longer exists on disk are filtered out. The
    scanner can only repair files it rediscovers via Path.iterdir(), so
    a missing-file row would stay broken forever and keep the collection
    stuck in repair mode on every pipeline run."""
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    # Real folder with one real file (broken) and one DB row pointing at
    # a deleted file (also broken-looking in the DB).
    real_dir = tmp_path / "photos"
    real_dir.mkdir()
    present = real_dir / "present.jpg"
    Image.new("RGB", (640, 480)).save(str(present), "JPEG")

    fid = workspace_folders.add_folder(db, str(real_dir), name="photos")
    p_present = photo_ingest.add_photo(
        db, folder_id=fid, filename="present.jpg", extension=".jpg",
        file_size=present.stat().st_size, file_mtime=present.stat().st_mtime,
        timestamp=None,
    )
    p_missing = photo_ingest.add_photo(
        db, folder_id=fid, filename="ghost.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp=None,
    )
    db.conn.commit()

    result = _find_broken_metadata_folders(db, [p_present, p_missing])
    assert len(result) == 1
    folder, paths = result[0]
    assert folder == str(real_dir)
    assert paths == [str(present)]


def test_find_broken_metadata_folders_chunks_large_id_lists(app_and_db, monkeypatch):
    """Passing more photo_ids than SQLite's default variable cap (999) must
    not raise 'too many SQL variables'. The helper chunks internally."""
    import pipeline_job
    from pipeline_job import _find_broken_metadata_folders
    _, db = app_and_db

    monkeypatch.setattr(pipeline_job.os.path, "isfile", lambda _p: True)

    folder_id = db.conn.execute(
        "SELECT id FROM folders WHERE path='/photos/2024'"
    ).fetchone()["id"]
    # Bulk-insert 1200 photos, all with populated timestamps (none broken).
    db.conn.executemany(
        "INSERT INTO photos (folder_id, filename, extension, file_size, "
        "file_mtime, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
        [
            (folder_id, f"bulk_{i}.jpg", ".jpg", 1000, float(i),
             "2024-01-01T00:00:00")
            for i in range(1200)
        ],
    )
    db.conn.commit()

    photo_ids = [p["id"] for p in db.conn.execute(
        "SELECT id FROM photos"
    ).fetchall()]
    assert len(photo_ids) > 999
    # Must not raise OperationalError: too many SQL variables.
    assert _find_broken_metadata_folders(db, photo_ids) == []

    # Break one of the bulk rows and confirm it's still found across chunks.
    target = db.conn.execute(
        "SELECT id, folder_id FROM photos WHERE filename='bulk_1100.jpg'"
    ).fetchone()
    db.conn.execute(
        "UPDATE photos SET timestamp=NULL WHERE id=?", (target["id"],)
    )
    db.conn.commit()
    result = _find_broken_metadata_folders(db, photo_ids)
    assert len(result) == 1
    assert any(p.endswith("bulk_1100.jpg") for p in result[0][1])


def test_pipeline_with_healthy_collection_skips_scan(app_and_db):
    """A pipeline run against a collection of healthy photos reports the
    scan stage as skipped — preserving existing behavior when nothing's
    broken. The downstream thumbnail stage will fail because the fixture
    files don't exist on disk; we only care about the scan step."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)

    photo_ids = [p["id"] for p in db.conn.execute(
        "SELECT id FROM photos"
    ).fetchall()]
    col_id = db.collections.add(
        "healthy", json.dumps([{"field": "photo_ids", "value": photo_ids}])
    )
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "skip_extract_masks": True,
            "skip_regroup": True,
            "skip_classify": True,
        })
        assert resp.status_code == 200
        job_id = resp.get_json()["job_id"]

        data = wait_for_job_via_client(client, job_id)

        scan_step = next(s for s in data["steps"] if s["id"] == "scan")
        assert scan_step.get("summary") == "Skipped (using collection)"


def test_pipeline_with_broken_collection_repairs_metadata(app_and_db, tmp_path, monkeypatch):
    """A pipeline run against a collection with broken-metadata photos
    triggers a targeted repair scan before downstream stages. Broken
    rows end with populated timestamp and corrected dimensions."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)

    # Create a real image file on disk and register a new folder+photo
    # pointing at it. The fixture's /photos/... folders don't exist on
    # disk, so we need our own.
    photos_root = tmp_path / "real_photos"
    photos_root.mkdir()
    image_file = photos_root / "broken.jpg"
    Image.new("RGB", (640, 480), color="red").save(str(image_file), "JPEG")

    fid = workspace_folders.add_folder(db, str(photos_root), name="real_photos")
    workspace_folders.add_workspace_folder(db, db._active_workspace_id, fid)
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="broken.jpg", extension=".jpg",
        file_size=image_file.stat().st_size,
        file_mtime=image_file.stat().st_mtime,
        timestamp=None, width=160, height=120,
    )
    # Force broken RAW-thumbnail state so the detection rule fires.
    db.conn.execute(
        "UPDATE photos SET extension='.nef', timestamp=NULL, "
        "exif_data=NULL WHERE id=?", (pid,)
    )
    db.conn.commit()

    # Mock ExifTool so the test doesn't depend on the binary.
    import scanner
    def fake_extract(paths, restricted_tags=None, progress_callback=None,
                     checkpoint=None):
        return {p: {"File": {"ImageWidth": 640, "ImageHeight": 480},
                    "EXIF": {"DateTimeOriginal": "2024:06:15 10:00:00"},
                    "Composite": {}} for p in paths}
    monkeypatch.setattr(scanner.scan_run, "extract_metadata", fake_extract)

    col_id = db.collections.add(
        "broken", json.dumps([{"field": "photo_ids", "value": [pid]}])
    )
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "skip_extract_masks": True,
            "skip_regroup": True,
            "skip_classify": True,
        })
        assert resp.status_code == 200
        job_id = resp.get_json()["job_id"]

        data = wait_for_job_via_client(client, job_id)

        assert data["status"] == "completed", data
        scan_step = next(s for s in data["steps"] if s["id"] == "scan")
        # Scan stage should have run (not been skipped) because of repair.
        assert "repair" in (scan_step.get("summary") or "").lower()

    # Verify the broken row now has correct metadata.
    row = db.conn.execute(
        "SELECT timestamp, width, height FROM photos WHERE id=?", (pid,)
    ).fetchone()
    assert row["timestamp"] == "2024-06-15T10:00:00"
    assert row["width"] == 640
    assert row["height"] == 480


def test_pipeline_repair_does_not_ingest_untracked_files(app_and_db, tmp_path, monkeypatch):
    """When the repair path scans a folder to fix broken metadata, new
    files that were added to that folder but never scanned do NOT get
    ingested as a side effect. The repair must touch only the specific
    photos flagged as broken."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)

    # Create a real folder with two files — one in the DB (broken), one
    # untracked. The repair run should touch the broken one and leave
    # the untracked one alone.
    photos_root = tmp_path / "real_photos"
    photos_root.mkdir()
    tracked = photos_root / "tracked.jpg"
    untracked = photos_root / "untracked.jpg"
    Image.new("RGB", (640, 480), color="red").save(str(tracked), "JPEG")
    Image.new("RGB", (640, 480), color="blue").save(str(untracked), "JPEG")

    fid = workspace_folders.add_folder(db, str(photos_root), name="real_photos")
    workspace_folders.add_workspace_folder(db, db._active_workspace_id, fid)
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="tracked.jpg", extension=".jpg",
        file_size=tracked.stat().st_size,
        file_mtime=tracked.stat().st_mtime,
    )
    db.conn.execute(
        "UPDATE photos SET timestamp=NULL, exif_data=NULL WHERE id=?", (pid,)
    )
    db.conn.commit()

    import scanner
    def fake_extract(paths, restricted_tags=None, progress_callback=None,
                     checkpoint=None):
        return {p: {"File": {"ImageWidth": 640, "ImageHeight": 480},
                    "EXIF": {"DateTimeOriginal": "2024:06:15 10:00:00"},
                    "Composite": {}} for p in paths}
    monkeypatch.setattr(scanner.scan_run, "extract_metadata", fake_extract)

    col_id = db.collections.add(
        "broken_tracked",
        json.dumps([{"field": "photo_ids", "value": [pid]}]),
    )
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "skip_extract_masks": True,
            "skip_regroup": True,
            "skip_classify": True,
        })
        assert resp.status_code == 200
        job_id = resp.get_json()["job_id"]

        data = wait_for_job_via_client(client, job_id)

    # Tracked photo repaired: timestamp populated.
    tracked_row = db.conn.execute(
        "SELECT timestamp FROM photos WHERE filename='tracked.jpg'"
    ).fetchone()
    assert tracked_row["timestamp"] == "2024-06-15T10:00:00"
    # Untracked file NOT ingested.
    untracked_row = db.conn.execute(
        "SELECT COUNT(*) AS n FROM photos WHERE filename='untracked.jpg'"
    ).fetchone()
    assert untracked_row["n"] == 0


def test_pipeline_with_broken_collection_handles_unreachable_folder(app_and_db):
    """A pipeline run where a broken photo's underlying file no longer
    exists on disk handles the missing file gracefully — the broken row
    is filtered out of the repair scope (since the scanner couldn't
    repair it anyway), and the scan stage falls through to the normal
    'Skipped (using collection)' fast path instead of looping forever
    in repair mode."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)

    bird1 = db.conn.execute(
        "SELECT id FROM photos WHERE filename='bird1.jpg'"
    ).fetchone()["id"]
    db.conn.execute(
        "UPDATE photos SET timestamp=NULL, exif_data=NULL WHERE id=?",
        (bird1,),
    )
    db.conn.commit()

    col_id = db.collections.add(
        "broken_unreachable",
        json.dumps([{"field": "photo_ids", "value": [bird1]}]),
    )
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "skip_extract_masks": True,
            "skip_regroup": True,
            "skip_classify": True,
        })
        assert resp.status_code == 200
        job_id = resp.get_json()["job_id"]

        data = wait_for_job_via_client(client, job_id)

        # The scan step should have completed without error. With the
        # broken row's file missing on disk, the repair-target filter
        # drops it and the scan stage falls through to "Skipped (using
        # collection)" — this is exactly the behavior we want to keep
        # the collection from getting stuck in repair mode forever.
        scan_step = next(s for s in data["steps"] if s["id"] == "scan")
        assert scan_step["status"] == "completed"
        assert scan_step.get("summary") == "Skipped (using collection)"


def test_pipeline_repair_does_not_double_process_thumbnails(
    app_and_db, tmp_path, monkeypatch,
):
    """Repaired photos must only be processed once by the thumbnail stage.
    The collection-replay loop in thumbnail_stage() already covers every
    photo in the collection, so the scan-queue callback must not also
    enqueue repaired files — doing so would generate the thumbnail twice
    and inflate the thumbnail totals beyond the collection size."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)

    photos_root = tmp_path / "real_photos"
    photos_root.mkdir()
    image_file = photos_root / "broken.jpg"
    Image.new("RGB", (640, 480), color="red").save(str(image_file), "JPEG")

    fid = workspace_folders.add_folder(db, str(photos_root), name="real_photos")
    workspace_folders.add_workspace_folder(db, db._active_workspace_id, fid)
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="broken.jpg", extension=".jpg",
        file_size=image_file.stat().st_size,
        file_mtime=image_file.stat().st_mtime,
        timestamp=None, width=160, height=120,
    )
    db.conn.execute(
        "UPDATE photos SET extension='.nef', timestamp=NULL, "
        "exif_data=NULL WHERE id=?", (pid,)
    )
    db.conn.commit()

    import scanner
    def fake_extract(paths, restricted_tags=None, progress_callback=None,
                     checkpoint=None):
        return {p: {"File": {"ImageWidth": 640, "ImageHeight": 480},
                    "EXIF": {"DateTimeOriginal": "2024:06:15 10:00:00"},
                    "Composite": {}} for p in paths}
    monkeypatch.setattr(scanner.scan_run, "extract_metadata", fake_extract)

    # Count generate_thumbnail invocations per photo_id. If the P2 bug
    # existed the repaired photo would be generated twice (once from the
    # scan queue, once from the collection replay).
    from collections import Counter
    calls = Counter()

    import thumbnails
    real_generate = thumbnails.generate_thumbnail
    def counting_generate(photo_id, *args, **kwargs):
        calls[photo_id] += 1
        return real_generate(photo_id, *args, **kwargs)
    monkeypatch.setattr(thumbnails, "generate_thumbnail", counting_generate)

    col_id = db.collections.add(
        "broken_thumb", json.dumps([{"field": "photo_ids", "value": [pid]}])
    )
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "skip_extract_masks": True,
            "skip_regroup": True,
            "skip_classify": True,
        })
        assert resp.status_code == 200
        job_id = resp.get_json()["job_id"]

        data = wait_for_job_via_client(client, job_id)

        assert data["status"] == "completed", data

        thumb_step = next(s for s in data["steps"] if s["id"] == "thumbnails")
        # Progress total must match the collection size, not double it.
        progress = thumb_step.get("progress") or {}
        assert progress.get("total") == 1, thumb_step

    # Each repaired photo should be handed to generate_thumbnail exactly once.
    assert calls[pid] == 1, dict(calls)


def test_pipeline_repair_respects_excluded_photo_ids(
    app_and_db, monkeypatch,
):
    """Photos excluded from the run via ``exclude_photo_ids`` must not
    trigger a repair scan — the downstream stages would skip them anyway,
    so rewriting their metadata would be unexpected out-of-scope work."""
    import json

    from db import Database

    app, _ = app_and_db
    db_path = app.config["DB_PATH"]
    db = Database(db_path)
    db.set_active_workspace(db._active_workspace_id)

    # The fixture's bird1.jpg doesn't exist on disk, but that's fine —
    # we only need to verify the scan stage takes the fast-path skip
    # instead of firing the repair scan. Force it into broken state so
    # that without the exclusion filter it WOULD be picked up for repair.
    bird1 = db.conn.execute(
        "SELECT id FROM photos WHERE filename='bird1.jpg'"
    ).fetchone()["id"]
    bird2 = db.conn.execute(
        "SELECT id FROM photos WHERE filename='bird2.jpg'"
    ).fetchone()["id"]
    db.conn.execute(
        "UPDATE photos SET timestamp=NULL, exif_data=NULL WHERE id=?",
        (bird1,),
    )
    db.conn.commit()

    # If repair ever runs for the excluded photo it would call
    # extract_metadata; fail loudly if so.
    import scanner
    def fail_extract(paths, restricted_tags=None):
        raise AssertionError(
            f"extract_metadata must not run for excluded photos: {paths}"
        )
    monkeypatch.setattr(scanner.scan_run, "extract_metadata", fail_extract)

    col_id = db.collections.add(
        "with_excluded",
        json.dumps([{"field": "photo_ids", "value": [bird1, bird2]}]),
    )
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "exclude_photo_ids": [bird1],
            "skip_extract_masks": True,
            "skip_regroup": True,
            "skip_classify": True,
        })
        assert resp.status_code == 200
        job_id = resp.get_json()["job_id"]

        data = wait_for_job_via_client(client, job_id)

        # The scan step should have reported the "Skipped" fast path
        # because the only broken photo was excluded from the run.
        # Downstream stages may still fail on the stub fixture files —
        # that's unrelated and does not affect the scan-stage assertion.
        scan_step = next(s for s in data["steps"] if s["id"] == "scan")
        summary = (scan_step.get("summary") or "").lower()
        assert "skipped" in summary, scan_step
        assert "repair" not in summary, scan_step

    # Excluded photo's broken metadata is untouched.
    row = db.conn.execute(
        "SELECT timestamp, exif_data FROM photos WHERE id=?", (bird1,)
    ).fetchone()
    assert row["timestamp"] is None
    assert row["exif_data"] is None


# ---------------------------------------------------------------------------
# /api/jobs/extract-masks — standalone masking route writes photo_masks rows.
#
# Phase 2 of the SAM mask history plan migrated the unified pipeline's
# masking stage to write photo_masks rows. The standalone route in
# api_job_extract_masks is a separate code path and must follow the
# same flow: write a per-variant photo_masks row, denormalize via
# set_active_mask_variant, and skip SAM when the cached row's prompt
# still matches the photo's primary detection.
# ---------------------------------------------------------------------------


def _patch_extract_masks_deps(monkeypatch, generate_mask_calls):
    """Stub out the heavy SAM2 / DINOv2 / proxy / quality modules so the
    extract-masks route runs deterministically without ONNX weights.

    `generate_mask_calls` is a list mutated in place — every fake
    generate_mask call appends a (variant, det_box_tuple) tuple. Tests
    assert against this list to check whether SAM was invoked.
    """
    import dino_embed
    import masking
    import numpy as np
    import quality

    def fake_render_proxy(image_path, longest_edge=None):
        return np.zeros((4, 4, 3), dtype=np.uint8)

    def fake_generate_mask(proxy, det_box, variant=None):
        generate_mask_calls.append(
            (variant, tuple(sorted(det_box.items())))
        )
        return np.ones((4, 4), dtype=bool)

    monkeypatch.setattr(masking, "render_proxy", fake_render_proxy)
    monkeypatch.setattr(masking, "generate_mask", fake_generate_mask)
    monkeypatch.setattr(masking, "crop_completeness", lambda m: 0.9)
    monkeypatch.setattr(
        masking, "crop_subject", lambda p, m, margin=0.15: None,
    )
    monkeypatch.setattr(
        quality, "compute_all_quality_features",
        lambda p, m: {
            "subject_tenengrad": 1.5,
            "bg_tenengrad": 0.3,
            "subject_clip_high": 0.01,
            "subject_clip_low": 0.01,
            "subject_y_median": 100.0,
            "bg_separation": 50.0,
            "phash_crop": "deadbeef",
            "noise_estimate": 5.0,
        },
    )
    # The detail measurement re-reads the source and mask files, which the
    # array proxy and placeholder mask bytes here do not provide.
    monkeypatch.setattr(
        quality, "measure_subject_detail",
        lambda mask, *, source_path, frame_size=None: {"subject_detail": 100.0, "subject_detail_px": 40.0},
    )
    monkeypatch.setattr(
        quality, "measure_cached_subject_detail",
        lambda mask_path, source_path, frame_size=None: {"subject_detail": 100.0, "subject_detail_px": 40.0},
    )
    monkeypatch.setattr(
        dino_embed, "embed",
        lambda p, variant=None: np.zeros(384, dtype=np.float32),
    )
    monkeypatch.setattr(
        dino_embed, "embed_batch",
        lambda imgs, variant=None: np.zeros((len(imgs), 384), dtype=np.float32),
    )
    monkeypatch.setattr(dino_embed, "embedding_to_blob", lambda e: b"")


def _seed_photo_with_detection(db, tmp_path, filename, box, model):
    """Create a folder + photo + JPEG on disk + a single detection row.
    Returns the photo_id."""
    folder_path = str(tmp_path / "photos")
    os.makedirs(folder_path, exist_ok=True)
    folder_id = None
    existing = db.conn.execute(
        "SELECT id FROM folders WHERE path=?", (folder_path,)
    ).fetchone()
    if existing:
        folder_id = existing["id"]
    else:
        folder_id = workspace_folders.add_folder(db, folder_path)
    pid = photo_ingest.add_photo(db, folder_id, filename, ".jpg", 1000, 1.0)
    Image.new("RGB", (16, 16), "black").save(
        os.path.join(folder_path, filename)
    )
    x, y, w, h = box
    db.detections.save(
        pid,
        [{"box": {"x": x, "y": y, "w": w, "h": h},
          "confidence": 0.9, "category": "animal"}],
        detector_model=model,
    )
    db.commit()
    return pid


def test_extract_masks_route_writes_photo_masks_row(
    app_and_db, tmp_path, monkeypatch,
):
    """POSTing /api/jobs/extract-masks must write a photo_masks row for
    the configured variant with the right prompt, AND set
    photos.active_mask_variant. Before the Phase 2 fix-up the route
    only updated photos.mask_path and left photo_masks empty."""
    import config as cfg
    cfg.save({
        "pipeline": {
            "sam2_variant": "sam2-small",
            "dinov2_variant": "vit-b14",
        },
    })

    app, db = app_and_db
    pid = _seed_photo_with_detection(
        db, tmp_path, "bird.jpg", (10, 20, 100, 200), "MegaDetector",
    )

    import pipeline_locks

    calls = []
    lock_events = []

    class TrackingLock:
        def acquire(self, timeout=-1):
            lock_events.append(("acquire", pid))
            return True

        def release(self):
            lock_events.append(("release", pid))

    monkeypatch.setattr(
        pipeline_locks, "acquire_photo_mask",
        lambda photo_id: TrackingLock(),
    )
    _patch_extract_masks_deps(monkeypatch, calls)

    col_id = db.collections.add(
        "extract-masks-test",
        json.dumps([{"field": "photo_ids", "value": [pid]}]),
    )
    db.commit()

    client = app.test_client()
    resp = client.post(
        "/api/jobs/extract-masks", json={"collection_id": col_id},
    )
    assert resp.status_code == 200
    job_id = resp.get_json()["job_id"]
    data = wait_for_job_via_client(client, job_id)
    assert data["status"] == "completed", data

    # SAM was invoked exactly once.
    assert len(calls) == 1, calls
    assert lock_events == [("acquire", pid), ("release", pid)]

    # photo_masks row exists with the right variant + prompt.
    row = db.conn.execute(
        "SELECT variant, detector_model, prompt_x, prompt_y, "
        "prompt_w, prompt_h, path FROM photo_masks WHERE photo_id=?",
        (pid,),
    ).fetchone()
    assert row is not None, "photo_masks row must be written"
    assert row["variant"] == "sam2-small"
    assert row["detector_model"] == "MegaDetector"
    assert row["prompt_x"] == 10
    assert row["prompt_y"] == 20
    assert row["prompt_w"] == 100
    assert row["prompt_h"] == 200
    assert row["path"] and os.path.isfile(row["path"]), (
        "mask PNG must be on disk"
    )

    # photos.active_mask_variant was denormalized.
    pr = db.conn.execute(
        "SELECT active_mask_variant, mask_path FROM photos WHERE id=?",
        (pid,),
    ).fetchone()
    assert pr["active_mask_variant"] == "sam2-small"
    assert pr["mask_path"] == row["path"]

    # Switching variants restores every quality field produced by this route.
    expected_quality = {
        "subject_tenengrad": 1.5, "bg_tenengrad": 0.3, "subject_clip_high": 0.01,
        "subject_clip_low": 0.01, "subject_y_median": 100.0, "bg_separation": 50.0,
        "phash_crop": "deadbeef", "noise_estimate": 5.0,
    }
    mask_row = db.masks_features.get_mask(pid, "sam2-small")
    for field, value in expected_quality.items():
        assert mask_row[field] == value
    db.masks_features.upsert_mask(
        pid,
        "sam2-large",
        row["path"],
        "MegaDetector",
        (10, 20, 100, 200),
        quality=MaskQuality(noise_estimate=999),
    )
    subject_masks.set_active_mask_variant(db, pid, "sam2-large")
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.commit()
    restored = db.conn.execute("SELECT * FROM photos WHERE id=?", (pid,)).fetchone()
    for field, value in expected_quality.items():
        assert restored[field] == value

    # A stale rerun publishes a new immutable generation and reclaims the
    # previously committed one after the atomic database switch.
    previous_path = row["path"]
    db.conn.execute(
        "UPDATE detections SET box_x = 11 WHERE photo_id = ?", (pid,),
    )
    db.conn.commit()
    rerun = client.post(
        "/api/jobs/extract-masks", json={"collection_id": col_id},
    )
    assert rerun.status_code == 200
    rerun_job = wait_for_job_via_client(
        client, rerun.get_json()["job_id"],
    )
    assert rerun_job["status"] == "completed", rerun_job
    replacement = db.conn.execute(
        "SELECT path, prompt_x FROM photo_masks WHERE photo_id = ? AND variant='sam2-small'", (pid,),
    ).fetchone()
    assert replacement["prompt_x"] == 11
    assert replacement["path"] != previous_path
    assert os.path.isfile(replacement["path"])
    assert not os.path.exists(previous_path)


@pytest.mark.parametrize("action", ["resume", "cancel"])
@pytest.mark.parametrize("pause_during", ["contention", "acquisition"])
def test_extract_masks_pauses_without_holding_photo_lock(
    app_and_db, tmp_path, monkeypatch, action, pause_during,
):
    import pipeline_locks

    app, db = app_and_db
    pid = _seed_photo_with_detection(
        db, tmp_path, "bird.jpg", (10, 20, 100, 200), "MegaDetector",
    )
    calls = []
    _patch_extract_masks_deps(monkeypatch, calls)
    lock = threading.Lock()
    entered, release = threading.Event(), threading.Event()
    held_by_test = pause_during == "contention"
    if held_by_test:
        lock.acquire()

    class ContendedLock:
        def acquire(self, timeout=-1):
            if pause_during == "contention":
                entered.set()
            acquired = lock.acquire(timeout=timeout)
            if acquired and pause_during == "acquisition":
                entered.set()
                assert release.wait(synchronization_timeout(5))
            return acquired

        def release(self):
            lock.release()

    monkeypatch.setattr(pipeline_locks, "acquire_photo_mask", lambda _: ContendedLock())
    runner = app._job_runner
    client = app.test_client()
    job_id = client.post("/api/jobs/extract-masks", json={}).get_json()["job_id"]
    try:
        assert entered.wait(synchronization_timeout(5))
        assert runner.pause_job(job_id)
        release.set()
        _wait_for_runner_status(runner, job_id, "paused")
        assert calls == []
        if pause_during == "contention":
            lock.release()
            held_by_test = False
        assert lock.acquire(timeout=1), "Paused worker must not own the photo lock"
        lock.release()
        assert db.conn.execute(
            "SELECT COUNT(*) FROM photo_masks WHERE photo_id=?", (pid,),
        ).fetchone()[0] == 0
        assert client.post(f"/api/jobs/{job_id}/{action}").status_code == 200
        job = wait_for_job_via_client(client, job_id)
        assert job["status"] == ("completed" if action == "resume" else "cancelled")
        assert len(calls) == (1 if action == "resume" else 0)
        assert lock.acquire(timeout=1), "Finished worker must release the photo lock"
        lock.release()
    finally:
        release.set()
        runner.cancel_job(job_id)
        if held_by_test:
            lock.release()


@pytest.mark.parametrize("raw_cached", [False, True])
def test_extract_masks_route_skips_sam_when_cached(
    app_and_db, tmp_path, monkeypatch, raw_cached,
):
    """Re-hitting /api/jobs/extract-masks with the same configured
    variant + unchanged detection prompt must skip generate_mask: the
    cached photo_masks row is reused and active_mask_variant is
    re-applied. Before the Phase 2 fix-up the route's `mask_path
    IS NULL` gate skipped these photos entirely instead, so the cache
    short-circuit was never tested for this route."""
    import config as cfg
    cfg.save({
        "pipeline": {
            "sam2_variant": "sam2-small",
            "dinov2_variant": "vit-b14",
        },
    })

    app, db = app_and_db
    pid = _seed_photo_with_detection(
        db, tmp_path, "bird.jpg", (10, 20, 100, 200), "MegaDetector",
    )

    calls = []
    _patch_extract_masks_deps(monkeypatch, calls)

    col_id = db.collections.add(
        "extract-masks-cache-test",
        json.dumps([{"field": "photo_ids", "value": [pid]}]),
    )
    db.commit()

    client = app.test_client()

    # First run: SAM is called once.
    resp = client.post(
        "/api/jobs/extract-masks", json={"collection_id": col_id},
    )
    assert resp.status_code == 200
    data = wait_for_job_via_client(
        client, resp.get_json()["job_id"],
    )
    assert data["status"] == "completed"
    assert len(calls) == 1, (
        f"first run should call generate_mask once; got {calls}"
    )

    # Second run with the same config + same detection: SAM must NOT
    # be called again. The cache hit re-applies active_mask_variant
    # and counts the photo as masked without re-running SAM.
    if raw_cached:
        db.conn.execute("UPDATE photo_masks SET quality_input_recipe='raw', noise_estimate=999 WHERE photo_id=?", (pid,))
        subject_masks.set_active_mask_variant(db, pid, "sam2-small")
        db.commit()
    calls.clear()
    resp2 = client.post(
        "/api/jobs/extract-masks", json={"collection_id": col_id},
    )
    assert resp2.status_code == 200
    data2 = wait_for_job_via_client(
        client, resp2.get_json()["job_id"],
    )
    assert data2["status"] == "completed"
    assert len(calls) == (1 if raw_cached else 0)
    quality_row = db.conn.execute("SELECT quality_input_recipe, noise_estimate FROM photos WHERE id=?", (pid,)).fetchone()
    assert quality_row["quality_input_recipe"] is None
    assert quality_row["noise_estimate"] == 5.0

    # Still exactly one row for this (photo, variant).
    n = db.conn.execute(
        "SELECT COUNT(*) FROM photo_masks "
        "WHERE photo_id=? AND variant='sam2-small'",
        (pid,),
    ).fetchone()[0]
    assert n == 1


def test_extract_masks_route_workspace_branch_respects_detector_confidence(
    app_and_db, tmp_path, monkeypatch,
):
    """Without a ``collection_id``, the workspace SQL branch must filter
    detections by the workspace-effective ``detector_confidence`` floor —
    matching the collection branch (which goes through
    ``get_detections``) and the legacy ``get_photos_missing_masks``
    path. Otherwise SAM/DINO runs on noisy below-threshold boxes and
    activates masks the user shouldn't see."""
    import config as cfg
    cfg.save({
        "pipeline": {
            "sam2_variant": "sam2-small",
            "dinov2_variant": "vit-b14",
        },
        "detector_confidence": 0.5,
    })

    app, db = app_and_db

    # Two photos in the workspace, both with a non-full-image detection.
    # Photo A's detection clears the 0.5 floor; Photo B's does not.
    pid_high = _seed_photo_with_detection(
        db, tmp_path, "above.jpg", (10, 20, 100, 200), "MegaDetector",
    )
    pid_low = _seed_photo_with_detection(
        db, tmp_path, "below.jpg", (30, 40, 80, 90), "MegaDetector",
    )
    # _seed_photo_with_detection hardcodes confidence=0.9, so override
    # the low-confidence row directly.
    db.conn.execute(
        "UPDATE detections SET detector_confidence=0.05 WHERE photo_id=?",
        (pid_low,),
    )
    db.conn.commit()

    calls = []
    _patch_extract_masks_deps(monkeypatch, calls)

    client = app.test_client()
    resp = client.post("/api/jobs/extract-masks", json={})
    assert resp.status_code == 200
    data = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert data["status"] == "completed", data

    # SAM was invoked exactly once — for the above-threshold photo only.
    assert len(calls) == 1, calls

    # photo_masks row exists for the above-threshold photo.
    high_row = db.conn.execute(
        "SELECT variant FROM photo_masks WHERE photo_id=?", (pid_high,),
    ).fetchone()
    assert high_row is not None, "above-threshold photo must be masked"

    # Below-threshold photo is skipped: no photo_masks row, no
    # active variant denormalized onto photos.
    low_row = db.conn.execute(
        "SELECT variant FROM photo_masks WHERE photo_id=?", (pid_low,),
    ).fetchone()
    assert low_row is None, (
        "below-threshold photo must not get a mask"
    )
    low_active = db.conn.execute(
        "SELECT active_mask_variant FROM photos WHERE id=?", (pid_low,),
    ).fetchone()
    assert low_active["active_mask_variant"] is None


# --- POST /api/jobs/cancel-queued (bulk queued-pipeline cancel) ---------
#
# These tests cover the bulk cancel endpoint used by the "Cancel all
# queued" button on the /jobs page. The endpoint must:
#   - cancel every queued pipeline (default: scoped to the active
#     workspace, explicit: scoped to ``workspace_id`` in the body),
#   - never touch running pipelines,
#   - never touch queued pipelines belonging to a different workspace
#     when a workspace is named.
#
# Tests below construct queued+running pipelines by reaching directly
# into ``runner.enqueue_pipeline`` so we don't depend on the full
# pipeline_job stack to build the fixture.


def _block_pipeline_until(event, result=None):
    """Build a work_fn that waits on ``event`` before returning.

    Used to keep a 'running' pipeline pinned to its slot so that
    subsequent ``enqueue_pipeline`` calls land in the queued state.
    """
    def work(job):
        event.wait(timeout=5.0)
        return result or {}
    return work


def _fill_pipeline_slots(runner, workspace_id):
    """Enqueue ``SLOT_CAP`` blocking pipelines + wait for them all to
    start, so the next enqueue lands in the queued state.

    Returns ``(occupant_ids, release_event)``. Call ``release_event.set()``
    to let them finish.
    """
    import threading

    from jobs import SLOT_CAP
    release = threading.Event()
    started = [threading.Event() for _ in range(SLOT_CAP)]
    ids = []
    for i in range(SLOT_CAP):
        evt = started[i]
        def work(job, _evt=evt, _release=release):
            _evt.set()
            _release.wait(timeout=5.0)
            return {}
        ids.append(runner.enqueue_pipeline(
            work_fn=work, config={}, workspace_id=workspace_id,
        ))
    for i, evt in enumerate(started):
        assert evt.wait(timeout=2.0), f"slot-filler {i} never started"
    return ids, release


def test_cancel_queued_endpoint_cancels_all_queued_in_active_workspace(app_and_db):
    """POST /api/jobs/cancel-queued (no body) cancels every queued
    pipeline in the active workspace. The currently-running pipeline
    is left alone.
    """
    app, db = app_and_db
    runner = app._job_runner
    client = app.test_client()
    ws_id = db._active_workspace_id

    # Fill every slot so the next two enqueues stay queued.
    occupant_ids, release = _fill_pipeline_slots(runner, ws_id)
    queued_a = runner.enqueue_pipeline(
        work_fn=lambda job: None, config={}, workspace_id=ws_id,
    )
    queued_b = runner.enqueue_pipeline(
        work_fn=lambda job: None, config={}, workspace_id=ws_id,
    )
    assert runner.get(queued_a)["status"] == "queued"
    assert runner.get(queued_b)["status"] == "queued"

    try:
        resp = client.post("/api/jobs/cancel-queued", json={})
        assert resp.status_code == 200, resp.get_data(as_text=True)
        data = resp.get_json()
        assert set(data["cancelled"]) == {queued_a, queued_b}

        # Queued rows are now cancelled.
        for jid in (queued_a, queued_b):
            row = db.conn.execute(
                "SELECT status FROM job_history WHERE id = ?", (jid,),
            ).fetchone()
            assert row is not None
            assert row["status"] == "cancelled", (
                f"queued job {jid} should be cancelled, was {row['status']}"
            )

        # Slot-filler pipelines (still running) are untouched.
        for jid in occupant_ids:
            assert runner.get(jid)["status"] == "running"
    finally:
        release.set()
        from wait import wait_for_job_via_runner
        for jid in occupant_ids:
            wait_for_job_via_runner(runner, jid)


def test_cancel_queued_endpoint_rejects_invalid_body(app_and_db):
    """Bulk queued cancel requires an object body when JSON is supplied."""
    app, _ = app_and_db
    client = app.test_client()

    for payload in (True, [], "workspace"):
        resp = client.post("/api/jobs/cancel-queued", json=payload)
        assert resp.status_code == 400


def test_cancel_queued_endpoint_rejects_malformed_json_without_cancel(app_and_db):
    """Malformed JSON must not fall back to the destructive default scope."""

    app, db = app_and_db
    runner = app._job_runner
    client = app.test_client()
    ws_id = db._active_workspace_id

    occupant_ids, release = _fill_pipeline_slots(runner, ws_id)
    queued_id = runner.enqueue_pipeline(
        work_fn=lambda job: None, config={}, workspace_id=ws_id,
    )
    assert runner.get(queued_id)["status"] == "queued"

    try:
        for body in ('{"workspace_id":', "   \n\t"):
            resp = client.post(
                "/api/jobs/cancel-queued",
                data=body,
                content_type="application/json",
            )
            assert resp.status_code == 400
            assert runner.get(queued_id)["status"] == "queued"
    finally:
        release.set()
        from wait import wait_for_job_via_runner
        for jid in occupant_ids:
            wait_for_job_via_runner(runner, jid)
        wait_for_job_via_runner(runner, queued_id)


def test_cancel_queued_endpoint_rejects_invalid_workspace_id(app_and_db):
    """``workspace_id`` must be an integer id, not bool or another type."""
    app, _ = app_and_db
    client = app.test_client()

    for workspace_id in (True, False, "1", 1.5):
        resp = client.post(
            "/api/jobs/cancel-queued", json={"workspace_id": workspace_id},
        )
        assert resp.status_code == 400


def test_cancel_queued_endpoint_leaves_other_workspaces_alone(app_and_db):
    """When ``workspace_id`` is given in the body, only queued
    pipelines in that workspace are cancelled. Queued pipelines in
    other workspaces stay queued.
    """
    app, db = app_and_db
    runner = app._job_runner
    client = app.test_client()
    ws_a = db._active_workspace_id
    # Create a second workspace so we have a meaningful "other" id.
    ws_b = db.create_workspace("scoped-other")
    db.commit()

    # Fill every slot in ws_a so subsequent enqueues (in either
    # workspace) stay queued. Slot capacity is global, not per-workspace.
    occupant_ids, release = _fill_pipeline_slots(runner, ws_a)
    queued_a = runner.enqueue_pipeline(
        work_fn=lambda job: None, config={}, workspace_id=ws_a,
    )
    queued_b = runner.enqueue_pipeline(
        work_fn=lambda job: None, config={}, workspace_id=ws_b,
    )
    assert runner.get(queued_a)["status"] == "queued"
    assert runner.get(queued_b)["status"] == "queued"

    try:
        # Scope explicitly to workspace A.
        resp = client.post(
            "/api/jobs/cancel-queued", json={"workspace_id": ws_a},
        )
        assert resp.status_code == 200, resp.get_data(as_text=True)
        data = resp.get_json()
        assert data["cancelled"] == [queued_a], data

        # Workspace A's queued row is cancelled.
        row_a = db.conn.execute(
            "SELECT status FROM job_history WHERE id = ?", (queued_a,),
        ).fetchone()
        assert row_a["status"] == "cancelled"

        # Workspace B's queued row is still queued — the bulk cancel
        # must not cross workspace boundaries when a workspace is named.
        assert runner.get(queued_b) is not None
        assert runner.get(queued_b)["status"] == "queued"
    finally:
        release.set()
        from wait import wait_for_job_via_runner
        for jid in occupant_ids:
            wait_for_job_via_runner(runner, jid)
        # Cancel the surviving queued job so the test fixture's
        # teardown isn't waiting on a pipeline that will never run.
        runner.cancel_job(queued_b)


# ---------------------------------------------------------------------------
# Remote (SSH) archive destination for /api/jobs/pipeline — request
# validation. These must all reject BEFORE any job starts, so no SSH/rsync
# seams need faking here; end-to-end runs live in test_pipeline_job.py.
# ---------------------------------------------------------------------------

def _save_remote_target(monkeypatch, tmp_path, **overrides):
    """Save one valid remote target into the test-isolated config and make
    the POST-time GNU-rsync resolution succeed without touching the host."""
    import config as cfg
    import move as move_mod

    entry = {
        "id": "nas1", "name": "NAS", "host": "nas", "user": "me",
        "remote_path": "/volume1/Photography",
        "mount_path": str(tmp_path / "mount"),
    }
    entry.update(overrides)
    cfg.save({"remote_targets": [entry]})
    monkeypatch.setattr(
        move_mod, "resolve_rsync_bin", lambda configured="": "/usr/bin/rsync",
    )
    # resolve_rsync_bin returns any executable path an operator explicitly
    # configured, so the import/pipeline route additionally verifies the
    # candidate is GNU rsync (Apple openrsync can't drive SSH). Stub the
    # check so happy-path tests don't depend on a real GNU rsync being
    # installed in the CI environment.
    monkeypatch.setattr(move_mod, "is_gnu_rsync", lambda _rb: True)
    # The remote-archive preflight also probes for an OpenSSH client
    # (added for Windows). Stub so happy-path tests don't require ssh
    # in the CI environment.
    # Routes resolve ssh through ``move``; ``build_remote_move_spec``
    # resolves it again inside ``move.remote``.
    for module in (move_mod, move_mod.remote):
        monkeypatch.setattr(
            module, "resolve_ssh_bin", lambda configured="": "/usr/bin/ssh",
        )
    return entry


def _remote_pipeline_body(src, **overrides):
    body = {
        "sources": [str(src)],
        "remote_target_id": "nas1",
        "remote_subpath": "2026/trip",
        "local_processing": True,
        "skip_classify": True,
        "skip_extract_masks": True,
        "skip_regroup": True,
    }
    body.update(overrides)
    return body


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_rejects_both_destinations(
    app_and_db, tmp_path, monkeypatch,
):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(
        src, destination=str(tmp_path / "archive"),
    ))
    assert resp.status_code == 400
    assert "mutually exclusive" in resp.get_json()["error"]


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_unknown_target_404(
    app_and_db, tmp_path, monkeypatch,
):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(
        src, remote_target_id="nope",
    ))
    assert resp.status_code == 404
    assert "not found" in resp.get_json()["error"].lower()


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_requires_local_processing(
    app_and_db, tmp_path, monkeypatch,
):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(
        src, local_processing=False,
    ))
    assert resp.status_code == 400
    assert "local_processing" in resp.get_json()["error"]


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_requires_subpath(
    app_and_db, tmp_path, monkeypatch,
):
    """No subpath means no archive-folder name: move_folder lands the staged
    folder inside a parent keeping its name, and the subpath's last segment
    IS that name. An empty subpath must 400, not silently merge the import
    into the target's base directory."""
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(
        src, remote_subpath="",
    ))
    assert resp.status_code == 400
    assert "remote_subpath" in resp.get_json()["error"]


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_rejects_traversal_subpath(
    app_and_db, tmp_path, monkeypatch,
):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    for bad in ("../escape", "/absolute/path"):
        resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(
            src, remote_subpath=bad,
        ))
        assert resp.status_code == 400, bad


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_requires_mount_path(
    app_and_db, tmp_path, monkeypatch,
):
    """A target with no local mount path can't keep archived photos in the
    library (the catalog is repointed at the mount path after the move) —
    mirror the move-folder endpoint's refusal."""
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path, mount_path="")
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(src))
    assert resp.status_code == 400
    assert "mount path" in resp.get_json()["error"]


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_requires_gnu_rsync(
    app_and_db, tmp_path, monkeypatch,
):
    import move as move_mod
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    monkeypatch.setattr(
        move_mod, "resolve_rsync_bin", lambda configured="": None,
    )
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(src))
    assert resp.status_code == 400
    assert "rsync" in resp.get_json()["error"].lower()


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_local_processing_requires_destination_or_remote(
    app_and_db, tmp_path,
):
    app, _ = app_and_db
    src = tmp_path / "card"
    src.mkdir()
    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json={
        "sources": [str(src)],
        "local_processing": True,
        "skip_classify": True,
        "skip_extract_masks": True,
        "skip_regroup": True,
    })
    assert resp.status_code == 400
    err = resp.get_json()["error"]
    assert "destination" in err and "remote target" in err


@pytest.mark.skip(reason="retired pipeline import/archive destination path")
def test_pipeline_remote_archive_snapshots_target_at_enqueue(
    app_and_db, tmp_path, monkeypatch,
):
    """The endpoint must capture the resolved remote target onto
    ``PipelineParams.remote_target_snapshot`` at Start-click time. Otherwise a
    queued pipeline that runs after a settings edit would archive to a
    different host/mount than the jobs panel is showing — the point of the
    move-folder endpoint's build-spec-before-enqueue pattern."""
    import pipeline_job
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    src = tmp_path / "card"
    src.mkdir()

    captured = {}

    def fake_run(job, runner, db_path, workspace_id, params,
                 thumb_cache_dir=None, **_kwargs):
        captured["params"] = params
        return {}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", fake_run)

    client = app.test_client()
    resp = client.post("/api/jobs/pipeline", json=_remote_pipeline_body(src))
    assert resp.status_code == 200, resp.get_json()

    from wait import wait_for_job_via_runner
    wait_for_job_via_runner(app._job_runner, resp.get_json()["job_id"])

    params = captured.get("params")
    assert params is not None, "fake run_pipeline_job was never invoked"
    snap = params.remote_target_snapshot
    assert snap is not None, (
        "PipelineParams must carry a snapshot of the resolved target so the "
        "queued run archives to what the user picked, not to whatever the "
        "saved target got edited to before the slot opened"
    )
    assert snap["id"] == "nas1"
    assert snap["host"] == "nas"
    assert snap["user"] == "me"
    assert snap["remote_path"] == "/volume1/Photography"
    assert snap["mount_path"] == str(tmp_path / "mount")


# ---------------------------------------------------------------------------
# strategy param on /api/jobs/pipeline (import/process split PR 1)
# ---------------------------------------------------------------------------


def _make_collection(app):
    import json as json_mod

    from db import Database

    db = Database(app.config["DB_PATH"])
    db.set_active_workspace(db._active_workspace_id)
    with db.transaction():
        return db.collections.add("Strategy test", json_mod.dumps([]))


def _job_config(client, job_id):
    resp = client.get(f"/api/jobs/{job_id}")
    assert resp.status_code == 200
    return resp.get_json()["config"]


def _fake_active_model(monkeypatch):
    """Keep the route's no-model auto-skip from firing so process flags
    survive to the job config unmangled."""
    import models

    monkeypatch.setattr(models, "get_active_model", lambda: {
        "id": "fake", "model_type": "timm", "model_str": "fake",
        "weights_path": "",
    })


def _process_id(db, name):
    return next(p["id"] for p in db.processes.list_all() if p["name"] == name)


def test_pipeline_process_id_expands_flags(app_and_db):
    app, db = app_and_db
    pid = _process_id(db, "Quick look")
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": pid,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["process_id"] == pid
        assert cfg["skip_classify"] is True
        assert cfg["skip_extract_masks"] is True
        assert cfg["skip_regroup"] is True


def test_pipeline_identify_process_keeps_classify_only(app_and_db, monkeypatch):
    app, db = app_and_db
    pid = _process_id(db, "Identify birds")
    col_id = _make_collection(app)
    _fake_active_model(monkeypatch)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": pid,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["process_id"] == pid
        assert cfg["skip_classify"] is False
        assert cfg["skip_extract_masks"] is True
        assert cfg["skip_regroup"] is True
        assert cfg["miss_enabled"] is False
        # Only Identify birds opts into the species-only save path — the flag
        # that gates regroup_stage's ``run_species_review_pipeline`` call.
        # Without it, a Custom body posting ``skip_regroup: true`` would
        # incorrectly land there too.
        assert cfg["review_mode"] == "species"


def test_pipeline_cull_ready_pins_miss_enabled_false(app_and_db, monkeypatch):
    # Quick look alone can't prove miss_enabled reached PipelineParams:
    # it also sets skip_classify=True, and the misses stage is downstream
    # of classify, so an implementation that never wires the process's
    # miss_enabled through to params would still produce a run without
    # misses (by dint of skip_classify) and this test would go green.
    # Cull-ready has skip_classify=False + miss_enabled=False, so the
    # only way misses can be suppressed is if the process's miss_enabled
    # actually reaches PipelineParams — that's the property pinned here.
    app, db = app_and_db
    pid = _process_id(db, "Cull-ready")
    col_id = _make_collection(app)
    _fake_active_model(monkeypatch)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": pid,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["process_id"] == pid
        assert cfg["miss_enabled"] is False
        assert cfg["skip_classify"] is False  # Cull-ready keeps classify on


def test_pipeline_full_process_opts_into_eye_detection(app_and_db, monkeypatch):
    # A saved process with Eye Keypoints on (the "Full" seed:
    # skip_eye_keypoints=False) run by id must set eye_detect_override=True, so
    # the eye stage runs instead of deferring to the workspace's
    # eye_detect_enabled default (False) and silently skipping — mirroring what
    # checking the Eye Keypoints box on the Process page does.
    app, db = app_and_db
    pid = _process_id(db, "Full")
    col_id = _make_collection(app)
    _fake_active_model(monkeypatch)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": pid,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["eye_detect_override"] is True


def test_pipeline_eyes_off_process_leaves_eye_override_none(app_and_db, monkeypatch):
    # A process with Eye Keypoints off (Identify birds) must NOT force the eye
    # override — nothing to opt into, and the workspace default still governs.
    app, db = app_and_db
    pid = _process_id(db, "Identify birds")
    col_id = _make_collection(app)
    _fake_active_model(monkeypatch)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": pid,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["eye_detect_override"] is None


def test_pipeline_unknown_process_id_404(app_and_db):
    app, _ = app_and_db
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": 999999,
        })
        assert resp.status_code == 404
        assert "unknown process id" in resp.get_json()["error"]


def test_pipeline_null_process_id_400(app_and_db):
    # The "no process" case is expressed by NOT calling /api/jobs/pipeline.
    # A present-but-null process_id must 400 so the server never silently
    # falls through to default processing when a caller thought they were
    # opting out. Distinct from "unknown process id" — null is a shape error.
    app, _ = app_and_db
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": None,
        })
        assert resp.status_code == 400
        assert "process_id" in resp.get_json()["error"]


def test_pipeline_non_int_process_id_400(app_and_db):
    # A string process_id is a shape error too.
    app, _ = app_and_db
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": "quick_look",
        })
        assert resp.status_code == 400


def test_pipeline_omitted_process_id_uses_body_params(app_and_db):
    # No `process_id` key at all -> the route builds PipelineParams from the
    # body as usual. Distinguishing "omitted" from "null" is exactly why the
    # route must check key presence, not truthiness.
    app, _ = app_and_db
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={"collection_id": col_id})
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg.get("process_id") is None


def test_pipeline_legacy_strategy_field_rejected(app_and_db):
    # The previous /api/jobs/pipeline shape accepted a "strategy" name
    # ("quick_look", "identify", "full", "cull_ready") and expanded it to
    # stage flags. That vocabulary was replaced by saved-process ids; a
    # caller still sending the old field must get a 400 instead of the
    # request silently falling through to a default full-pipeline run
    # (reclassifying/regrouping the whole collection unasked).
    app, _ = app_and_db
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "strategy": "quick_look",
        })
        assert resp.status_code == 400
        assert "strategy" in resp.get_json()["error"]


def test_pipeline_explicit_flags_beat_process(app_and_db, monkeypatch):
    # A caller may pin one flag on top of a process; explicit wins. The
    # fake model keeps the no-model auto-skip from flipping the same flags
    # and masking a broken merge order.
    app, db = app_and_db
    pid = _process_id(db, "Full")
    col_id = _make_collection(app)
    _fake_active_model(monkeypatch)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "process_id": pid, "skip_regroup": True,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["skip_regroup"] is True
        assert cfg["skip_classify"] is False
        # Full's ``review_mode`` is None. Pinning ``skip_regroup=True`` on
        # top of it must NOT bleed the identify preset's species-only
        # save path in — the regroup stage should skip cleanly instead of
        # overwriting the workspace cache with all-REVIEW output.
        assert cfg.get("review_mode") is None


def test_pipeline_skip_regroup_without_strategy_has_no_review_mode(
    app_and_db, monkeypatch,
):
    # No strategy at all + ``skip_regroup: true`` — the exact shape the
    # reviewer flagged: an API client refreshing classifications without
    # touching grouping. The species-only cache write must not fire, so
    # ``review_mode`` must be None in the resulting job config.
    app, _ = app_and_db
    col_id = _make_collection(app)
    _fake_active_model(monkeypatch)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "skip_regroup": True,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["skip_regroup"] is True
        assert cfg.get("review_mode") is None


# ---------------------------------------------------------------------------
# folder-scoped process runs (import/process split PR 1)
# ---------------------------------------------------------------------------


def _folder_id_by_path(db, path):
    row = db.conn.execute(
        "SELECT id FROM folders WHERE path = ?", (path,)
    ).fetchone()
    assert row is not None, f"fixture folder missing: {path}"
    return row["id"]


def _collection_photo_ids(db, collection_id):
    return sorted(
        p["id"] for p in db.collections.get_photos(collection_id, per_page=999999)
    )


def _photo_ids_in_folders(db, folder_ids):
    marks = ",".join("?" for _ in folder_ids)
    rows = db.conn.execute(
        f"SELECT id FROM photos WHERE folder_id IN ({marks})", folder_ids,
    ).fetchall()
    return sorted(r["id"] for r in rows)


def test_pipeline_folder_ids_creates_adhoc_collection(app_and_db):
    """A leaf folder scope becomes an ad-hoc collection of exactly that
    folder's photos, and the run proceeds as a collection run."""
    app, db = app_and_db
    child_id = _folder_id_by_path(db, "/photos/2024/January")
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [child_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg["collection_id"], cfg
        assert _collection_photo_ids(db, cfg["collection_id"]) == \
            _photo_ids_in_folders(db, [child_id])


def test_pipeline_folder_ids_includes_descendants(app_and_db):
    """Scoping to a workspace root must include photos in child folders —
    the rest of the app treats a folder scope as its subtree (see
    Database.get_folder_subtree_ids). A flat folder_id IN (...) over the
    raw request would miss the bulk of a dated archive tree."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    child_id = _folder_id_by_path(db, "/photos/2024/January")
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        got = _collection_photo_ids(db, cfg["collection_id"])
        assert got == _photo_ids_in_folders(db, [root_id, child_id])
        # Regression tripwire: the child's photos are the recursive part.
        assert set(_photo_ids_in_folders(db, [child_id])) <= set(got)


def test_pipeline_folder_ids_unlinked_folder_404(app_and_db):
    """A folder not linked to the active workspace must 404, mirroring the
    rescan guard — otherwise a stale UI could pollute this workspace with
    another workspace's scan output."""
    app, db = app_and_db
    original_ws = db._active_workspace_id
    other_ws = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(other_ws)
    foreign_id = workspace_folders.add_folder(db, "/photos/elsewhere", name="elsewhere")
    db.set_active_workspace(original_ws)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [foreign_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 404


def test_pipeline_folder_ids_rejects_non_int(app_and_db):
    """Malformed ids must 400 before touching SQLite, mirroring the
    source_snapshot_id validation."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": ["../etc"], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 400


@pytest.mark.parametrize(
    "bad_fid",
    [
        1 << 63,          # one past SQLite's signed 64-bit max
        -(1 << 63) - 1,   # one below SQLite's signed 64-bit min
        1 << 128,         # obviously out of range
    ],
)
def test_pipeline_folder_ids_rejects_out_of_range_integer(app_and_db, bad_fid):
    """A JSON-safe integer outside SQLite's signed 64-bit range must be
    rejected with 400 before it reaches sqlite3 parameter binding.
    Without the range guard, the workspace-linked lookup binds ``bad_fid``
    directly and raises ``OverflowError``, which escapes as an opaque 500."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [bad_fid], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 400, resp.get_json()
        assert "folder_ids" in resp.get_json()["error"]


@pytest.mark.parametrize(
    "bad_fid",
    [
        1 << 63,          # one past SQLite's signed 64-bit max
        -(1 << 63) - 1,   # one below SQLite's signed 64-bit min
        1 << 70,          # obviously out of range
    ],
)
def test_pipeline_plan_folder_ids_rejects_out_of_range_like_run(app_and_db, bad_fid):
    """``/api/pipeline/plan`` must reject an out-of-range folder id with
    the same 400 as ``/api/jobs/pipeline``. Without the shared range guard
    the plan route binds ``bad_fid`` into the workspace-visible-folder
    lookup, sqlite3 raises ``OverflowError``, and the request 500s."""
    app, _ = app_and_db
    with app.test_client() as client:
        plan = client.post("/api/pipeline/plan", json={"folder_ids": [bad_fid]})
        run = client.post("/api/jobs/pipeline", json={
            "folder_ids": [bad_fid], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert plan.status_code == 400, plan.get_json()
        assert run.status_code == 400, run.get_json()
        assert plan.get_json()["error"] == run.get_json()["error"]
        assert "signed 64-bit" in plan.get_json()["error"]


def test_pipeline_folder_ids_includes_legacy_null_parent_descendants(app_and_db):
    """A workspace root's ad-hoc collection must include descendant folders
    whose ``parent_id`` is NULL even though their paths sit under the root.
    Older databases carry such rows; ``get_folder_subtree_ids`` alone walks
    ``folders.parent_id`` and drops them, so processing a workspace root
    would silently skip legacy descendant photos the rest of the app still
    treats as part of that folder subtree. Every other subtree consumer
    (folder deletion, rescan, missing-originals) already reads through
    ``folders.subtree_ids_by_path`` — this route must too."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    # Insert a descendant folder whose path is under the root but whose
    # parent_id is NULL — simulating a legacy row from a pre-parent_id
    # backfill build. Link it to the active workspace so the route's
    # workspace-safety filter can find it.
    legacy_id = workspace_folders.add_folder(db, "/photos/2024/Legacy", name="Legacy")
    db.conn.execute(
        "UPDATE folders SET parent_id = NULL WHERE id = ?", (legacy_id,),
    )
    db.conn.commit()
    workspace_folders.add_workspace_folder(db, db._active_workspace_id, legacy_id, is_root=False)
    legacy_photo = photo_ingest.add_photo(
        db, folder_id=legacy_id, filename="legacy.jpg", extension=".jpg",
        file_size=42, file_mtime=42.0,
    )
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 200, resp.get_json()
        cfg = _job_config(client, resp.get_json()["job_id"])
        got = _collection_photo_ids(db, cfg["collection_id"])
        assert legacy_photo in got, (
            "legacy NULL-parent_id descendant was omitted from the "
            "ad-hoc collection — path-prefix fallback missing"
        )


def test_pipeline_folder_ids_honors_exclude_paths(app_and_db):
    """A folder-scoped run with ``exclude_paths`` must drop the deselected
    photos from the ad-hoc collection itself. Once ``params.collection_id``
    is set, ``run_pipeline_job`` takes the collection path and its
    ``_filter_excluded`` helper only checks ``exclude_photo_ids``, so an
    excluded path would otherwise still be thumbnailed, classified, and
    regrouped. Filter at the materialization boundary so the collection
    reflects exactly the photos the user asked to process."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    child_id = _folder_id_by_path(db, "/photos/2024/January")
    # Photos in the fixture are keyed on folder + filename; the effective
    # "path" for exclude_paths matching is os.path.join(folder.path, filename)
    # — same shape scanner/ingest use for their skip_paths sets.
    excluded_root_file = os.path.join("/photos/2024", "bird1.jpg")
    excluded_child_file = os.path.join(
        "/photos/2024/January", "bird2.jpg",
    )
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
            "exclude_paths": [excluded_root_file, excluded_child_file],
        })
        assert resp.status_code == 200, resp.get_json()
        cfg = _job_config(client, resp.get_json()["job_id"])
        got = set(_collection_photo_ids(db, cfg["collection_id"]))
        subtree = set(_photo_ids_in_folders(db, [root_id, child_id]))
        # Only the non-excluded photo (bird3 in the root) remains.
        remaining = {
            r["id"] for r in db.conn.execute(
                "SELECT id FROM photos WHERE folder_id = ? AND filename = ?",
                (root_id, "bird3.jpg"),
            )
        }
        assert got == remaining
        assert got < subtree, "exclusion produced no reduction — filter no-op"


def test_pipeline_folder_ids_honors_exclude_photo_ids(app_and_db):
    """The ad-hoc collection also drops photos in ``exclude_photo_ids`` so
    its membership matches what the user selected — even though
    ``_filter_excluded`` would drop them again downstream."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    child_id = _folder_id_by_path(db, "/photos/2024/January")
    all_ids = _photo_ids_in_folders(db, [root_id, child_id])
    excluded = all_ids[0]
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
            "exclude_photo_ids": [excluded],
        })
        assert resp.status_code == 200, resp.get_json()
        cfg = _job_config(client, resp.get_json()["job_id"])
        got = set(_collection_photo_ids(db, cfg["collection_id"]))
        assert excluded not in got
        assert got == set(all_ids) - {excluded}


def test_pipeline_folder_ids_with_collection_id_400(app_and_db):
    """Two scopes in one request is ambiguous — reject rather than pick."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id], "collection_id": col_id,
        })
        assert resp.status_code == 400


@pytest.mark.parametrize(
    "extra",
    [
        {"source": "/tmp/foo"},
        {"sources": ["/tmp/foo", "/tmp/bar"]},
        {"source_snapshot_id": 999},
    ],
)
def test_pipeline_folder_ids_with_other_scope_400(app_and_db, extra):
    """Reject folder_ids combined with *any* other scope — not just
    collection_id. Otherwise run_pipeline_job silently ignores the source
    (because collection_id skips scanning) or clears the folder-derived
    collection_id when a snapshot is present, and the job processes a
    different scope than the request implied. Also verifies no stray
    ad-hoc collection was inserted before the rejection: the check must
    fire before ``add_collection`` runs."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    before = len(db.collections.list_all())
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/pipeline",
            json={"folder_ids": [root_id], **extra},
        )
        assert resp.status_code == 400
        assert "Process only accepts photos" in resp.get_json()["error"]
    assert len(db.collections.list_all()) == before


# os.path.abspath keeps the path shape on POSIX ("/abs/dest") but rewrites
# it to a drive-anchored form on Windows ("C:\abs\dest"), so os.path.isabs
# passes on both platforms and validation falls through to the later checks
# each parametrized case is meant to exercise.
_ABS_DEST = os.path.abspath("/abs/dest")


@pytest.mark.parametrize(
    "extra,fragment",
    [
        # Any destination is rejected outright for folder scope — the
        # scope check fires before the absolute-path guard, because
        # collection scope skips ingest and a copy destination would never
        # be written. Both a relative and an absolute path trip this.
        (
            {"destination": "relative/path", "local_processing": False},
            "import/archive fields are no longer accepted",
        ),
        (
            {"destination": _ABS_DEST, "local_processing": False},
            "import/archive fields are no longer accepted",
        ),
        # local_processing + destination + folder scope: same reject —
        # destination check runs before the local_processing scope check.
        (
            {"local_processing": True, "destination": _ABS_DEST},
            "import/archive fields are no longer accepted",
        ),
        # local_processing + folder scope without destination: this
        # trips the "requires a destination or a remote target" guard
        # (which fires before the local_processing + scope check).
        (
            {"local_processing": True},
            "import/archive fields are no longer accepted",
        ),
        # Non-boolean miss_enabled — the type-check must fire BEFORE
        # ``db.collections.add`` runs. Previously the check sat after
        # materialization, so a rejected request like
        # ``{"folder_ids": [...], "miss_enabled": "false"}`` left a stray
        # "Process …" row behind.
        (
            {"miss_enabled": "false"},
            "miss_enabled",
        ),
    ],
)
def test_pipeline_folder_ids_leaves_no_stray_collection_on_400(
    app_and_db, extra, fragment,
):
    """A rejected folder-scope request must not leave a "Process …"
    collection sitting in the workspace. The ad-hoc insert has to happen
    after every other request check has passed, otherwise the workspace
    accumulates junk every time the caller trips a later validation."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    before = len(db.collections.list_all())
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/pipeline",
            json={"folder_ids": [root_id], **extra},
        )
        assert resp.status_code == 400, resp.get_json()
        assert fragment in resp.get_json()["error"]
    assert len(db.collections.list_all()) == before


def test_pipeline_folder_ids_rejects_plain_destination(app_and_db):
    """Regression for the Codex review on commit 459e092: a folder-scoped
    request with ``destination`` and ``local_processing=False`` was
    previously accepted, materializing the ad-hoc collection and queuing a
    job whose ingest step could never run (``collection_id`` sets
    ``skip_scan``). Reject at request time so the user gets a clean 400
    instead of a queued-but-broken run."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    before = len(db.collections.list_all())
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id],
            "destination": _ABS_DEST,
            "local_processing": False,
        })
        assert resp.status_code == 400, resp.get_json()
        assert "import/archive fields" in resp.get_json()["error"]
    assert len(db.collections.list_all()) == before


def test_pipeline_collection_id_rejects_plain_destination(app_and_db):
    """Same reasoning as the folder-scope regression above, applied to
    the equivalent ``collection_id + destination`` case: any collection
    scope sets ``skip_scan`` in run_pipeline_job, so the ingest block
    that would copy to ``destination`` never runs."""
    app, _ = app_and_db
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id,
            "destination": _ABS_DEST,
            "local_processing": False,
        })
        assert resp.status_code == 400, resp.get_json()
        assert "import/archive fields" in resp.get_json()["error"]


def test_pipeline_folder_ids_chunks_wide_subtree(app_and_db, monkeypatch):
    """A folder root that expands into thousands of descendant folder ids
    must not overflow SQLite's per-statement bound-variable cap
    (SQLITE_MAX_VARIABLE_NUMBER = 999 on legacy builds). Force the chunk
    size down and verify a subtree several times its width still resolves
    correctly — a single unchunked ``folder_id IN (?,...,?)`` would raise
    OperationalError before the job was queued and surface as a 500."""
    import db as db_module

    monkeypatch.setattr(db_module, "_SQLITE_PARAM_CHUNK_SIZE", 3)

    app, db = app_and_db
    parent = workspace_folders.add_folder(db, "/photos/wide", name="wide")
    photo_ids = []
    for i in range(10):
        sub = workspace_folders.add_folder(
            db, f"/photos/wide/sub{i}", name=f"sub{i}", parent_id=parent,
        )
        pid = photo_ingest.add_photo(
            db, folder_id=sub, filename=f"p{i}.jpg", extension=".jpg",
            file_size=100 + i, file_mtime=100.0 + i,
        )
        photo_ids.append(pid)
    workspace_folders.add_workspace_folder(db, db._active_workspace_id, parent)

    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [parent], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 200, resp.get_json()
        cfg = _job_config(client, resp.get_json()["job_id"])
        got = _collection_photo_ids(db, cfg["collection_id"])
        assert set(photo_ids) <= set(got)


def test_pipeline_folder_ids_persisted_in_job_config(app_and_db):
    """job_config records the caller's original folder_ids alongside the
    derived ad-hoc collection_id. Without this the Jobs page can show only
    the derived collection, not the folder subtree the user selected —
    reconstructing the selection from the collection is impossible once the
    ad-hoc collection is renamed or deleted."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True,
        })
        assert resp.status_code == 200
        cfg = _job_config(client, resp.get_json()["job_id"])
        assert cfg.get("folder_ids") == [root_id]
        # Sanity: the derived collection_id is still there so consumers can
        # keep using the collection-scoped code path.
        assert cfg.get("collection_id")


@pytest.mark.parametrize("bad", ["false", "true", 0, 1, "yes", [], {}])
def test_pipeline_miss_enabled_rejects_non_bool(app_and_db, bad):
    """miss_enabled is tri-state (None / True / False) — a truthy non-bool
    like the string ``"false"`` would flow through pipeline_job's
    ``params.miss_enabled is not None`` guard, then be treated as truthy in
    ``not miss_enabled``, silently turning misses ON when the caller wanted
    them OFF. Type-check at enqueue so the caller sees a clean 400."""
    app, _ = app_and_db
    col_id = _make_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "collection_id": col_id, "miss_enabled": bad,
        })
        assert resp.status_code == 400, resp.get_json()
        assert "miss_enabled" in resp.get_json()["error"]


def test_pipeline_miss_enabled_accepts_bools(app_and_db, monkeypatch):
    """The complement of the reject test — real bools survive to job_config
    so a strategy override or a caller explicit toggle can actually take."""
    app, _ = app_and_db
    _fake_active_model(monkeypatch)
    col_id = _make_collection(app)
    with app.test_client() as client:
        for value in (True, False):
            resp = client.post("/api/jobs/pipeline", json={
                "collection_id": col_id, "miss_enabled": value,
            })
            assert resp.status_code == 200, resp.get_json()
            cfg = _job_config(client, resp.get_json()["job_id"])
            assert cfg["miss_enabled"] is value


def _make_visual_collection(app):
    """Insert a collection with a saved visual clause.

    Pipeline stages iterate photos through ``get_collection_photos`` which
    evaluates ``rules`` only — feeding a visual collection here would
    silently scope the run to every metadata match instead of the
    visually-matched subset (Codex review r3620423210 on PR #1343).
    """
    import json as json_mod

    from db import Database

    with Database(app.config["DB_PATH"]) as db:
        with db.transaction():
            return db.collections.add(
                "Visual test",
                json_mod.dumps([{"field": "rating", "op": ">=", "value": 3}]),
                visual_json=json_mod.dumps({"prompt": "a bird", "strength": "balanced"}),
            )


def test_pipeline_rejects_visual_collection(app_and_db, monkeypatch):
    """``/api/jobs/pipeline`` refuses a visual collection_id.

    pipeline_job stages iterate ``thread_db.collections.get_photos(...)``,
    which does not resolve ``visual_json``. Without a boundary check the
    stages would silently process every metadata match instead of the
    visually-matched subset.
    """
    app, _ = app_and_db
    _fake_active_model(monkeypatch)
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={"collection_id": col_id})
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def test_jobs_sharpness_rejects_visual_collection(app_and_db):
    """``/api/jobs/sharpness`` scores every photo returned by
    ``get_collection_photos`` (see sharpness.score_collection_photos).
    A visual collection would silently score every metadata match."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/sharpness", json={"collection_id": col_id})
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def test_jobs_classify_rejects_visual_collection(app_and_db):
    """``/api/jobs/classify`` runs detection/classification per collection
    photo (classify_job); a visual collection here would silently classify
    every metadata match instead of the visual subset."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/classify", json={"collection_id": col_id})
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def test_jobs_cull_rejects_visual_collection(app_and_db):
    """``/api/jobs/cull`` (culling.analyze_for_culling) reads
    ``get_collection_photos``; a visual collection would silently analyze
    every metadata match."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/cull", json={"collection_id": col_id})
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def test_jobs_regroup_rejects_visual_collection(app_and_db):
    """``/api/jobs/regroup`` (pipeline.run_full_pipeline via
    load_photo_features) reads ``get_collection_photos``; reject visual
    collections at the boundary."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/regroup", json={"collection_id": col_id})
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def _stub_regroup_pipeline(monkeypatch, photos, saved):
    """Replace the regroup job's feature load, grouping and cache save."""
    import pipeline

    monkeypatch.setattr(pipeline, "load_photo_features", lambda *a, **k: photos)
    monkeypatch.setattr(
        pipeline, "run_full_pipeline",
        lambda photos, **k: {"summary": {"encounters": 1}, "photos": photos},
    )
    monkeypatch.setattr(
        pipeline, "save_results",
        lambda results, cache_dir, ws_id, **k: saved.append(ws_id),
    )


def _group_fingerprint(db):
    return db.conn.execute(
        "SELECT last_group_fingerprint FROM workspaces WHERE id = ?",
        (db._active_workspace_id,),
    ).fetchone()[0]


def test_jobs_regroup_no_photos_records_failure(app_and_db, monkeypatch):
    """With no pipeline features the regroup job must be recorded as failed;
    it used to return a bare ``{"error": ...}``, which JobRunner recorded as
    completed while its "load" step showed failed."""
    app, _ = app_and_db
    saved = []
    _stub_regroup_pipeline(monkeypatch, [], saved)
    with app.test_client() as client:
        job_id = client.post("/api/jobs/regroup", json={}).get_json()["job_id"]
        job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "failed"
    assert saved == []


def test_jobs_regroup_collection_scope_clears_group_fingerprint(app_and_db, monkeypatch):
    """A collection-scoped regroup replaces the whole workspace cache with
    subset output, so it must clear ``last_group_fingerprint``; otherwise the
    pipeline page keeps reporting Group as done-prior for a partial cache."""
    app, db = app_and_db
    ws_id = db._active_workspace_id
    db.workspaces.set_group_state(workspace_id=ws_id, fingerprint="stale", when_ts=1)
    db.commit()
    first = db.conn.execute("SELECT MIN(id) FROM photos").fetchone()[0]
    col_id = db.collections.add(
        "Subset", json.dumps([{"field": "photo_ids", "value": [first]}]),
    )
    db.commit()
    saved = []
    _stub_regroup_pipeline(monkeypatch, [{"id": first}], saved)
    with app.test_client() as client:
        job_id = client.post(
            "/api/jobs/regroup", json={"collection_id": col_id},
        ).get_json()["job_id"]
        job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed"
    assert saved == [ws_id]
    assert _group_fingerprint(db) is None


def test_jobs_regroup_full_workspace_stamps_group_fingerprint(app_and_db, monkeypatch):
    """A whole-workspace regroup stamps the current grouping fingerprint.

    The snapshot must include every workspace photo — coverage is measured
    against the loaded IDs, not the ``collection_id=None`` shape, so a
    workspace that gained a photo between load and save legitimately
    doesn't stamp fresh."""
    import config as cfg
    from pipeline import compute_group_fingerprint

    app, db = app_and_db
    ws_ids = [
        row["id"] for row in db.conn.execute(
            "SELECT id FROM photos ORDER BY id"
        ).fetchall()
    ]
    saved = []
    _stub_regroup_pipeline(
        monkeypatch, [{"id": pid} for pid in ws_ids], saved,
    )
    with app.test_client() as client:
        job_id = client.post("/api/jobs/regroup", json={}).get_json()["job_id"]
        job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed"
    assert _group_fingerprint(db) == compute_group_fingerprint(
        db.get_effective_config(cfg.load()),
    )


def test_jobs_regroup_waits_for_workspace_regroup_lock(app_and_db, monkeypatch):
    """The regroup job must hold the workspace regroup lock across its save,
    like reflow and regroup-live, so it can't land between a pipeline's
    regroup and miss stages or overwrite a concurrent grouping edit."""
    from pipeline_locks import acquire_workspace_regroup

    app, db = app_and_db
    saved = []
    _stub_regroup_pipeline(monkeypatch, [{"id": 1}], saved)
    lock = acquire_workspace_regroup(db._active_workspace_id)
    with app.test_client() as client:
        with lock:
            job_id = client.post("/api/jobs/regroup", json={}).get_json()["job_id"]
            time.sleep(0.5)
            assert saved == [], "regroup saved results without the regroup lock"
        job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed"
    assert saved == [db._active_workspace_id]


def test_jobs_regroup_cancel_breaks_workspace_regroup_lock_wait(
    app_and_db, monkeypatch,
):
    """Cancelling a regroup job that is waiting on the workspace regroup lock
    must exit promptly. A blocking ``with acquire_workspace_regroup(...):``
    used ``threading.Lock.acquire()``, so a cancelled job stayed stuck behind
    another pipeline's regroup + misses stages; the wait must poll and check
    cancellation between attempts."""
    from pipeline_locks import acquire_workspace_regroup

    app, db = app_and_db
    saved = []
    _stub_regroup_pipeline(monkeypatch, [{"id": 1}], saved)
    runner = app._job_runner
    lock = acquire_workspace_regroup(db._active_workspace_id)
    with app.test_client() as client:
        with lock:
            job_id = client.post(
                "/api/jobs/regroup", json={},
            ).get_json()["job_id"]
            # Give the worker time to start and block on the lock.
            time.sleep(0.5)
            assert runner.cancel_job(job_id) is True
            # The worker must observe cancellation while still waiting for
            # the lock — without releasing it — and exit within a short
            # window. Before this fix, the worker was stuck in
            # ``threading.Lock.acquire()`` and could not see the cancel.
            job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "cancelled"
    assert saved == [], "regroup should not have run its save after cancel"


def test_jobs_regroup_rechecks_cancel_after_acquiring_regroup_lock(
    app_and_db, monkeypatch,
):
    """A Cancel that lands while ``acquire()`` succeeds (uncontended, or as
    the previous holder releases) never reaches the polling loop's check, so
    the job must recheck right after acquiring — before the feature load."""
    import pipeline
    import pipeline_locks

    app, db = app_and_db
    runner = app._job_runner
    saved = []
    _stub_regroup_pipeline(monkeypatch, [{"id": 1}], saved)
    loaded = []
    monkeypatch.setattr(
        pipeline, "load_photo_features",
        lambda *a, **k: loaded.append(1) or [{"id": 1}],
    )
    job_ids = []

    class _CancelOnAcquire:
        def acquire(self, timeout=-1):
            while not job_ids:
                time.sleep(0.01)
            runner.cancel_job(job_ids[0])
            return True

        def release(self):
            pass

    monkeypatch.setattr(
        pipeline_locks, "acquire_workspace_regroup",
        lambda ws_id: _CancelOnAcquire(),
    )
    with app.test_client() as client:
        job_id = client.post("/api/jobs/regroup", json={}).get_json()["job_id"]
        job_ids.append(job_id)
        job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "cancelled"
    assert loaded == [], "feature load ran after a cancel observed at acquire"
    assert saved == []


def test_jobs_regroup_pause_does_not_hold_workspace_regroup_lock(
    app_and_db, monkeypatch,
):
    """A Pause requested while the job holds the workspace regroup lock must
    not park the worker inside the lock: ``is_cancelled`` sleeps through a
    pause, which kept every same-workspace pipeline and grouping edit out of
    its regroup critical section until the user resumed."""
    import threading

    import pipeline
    from pipeline_locks import acquire_workspace_regroup

    app, db = app_and_db
    runner = app._job_runner
    saved = []
    _stub_regroup_pipeline(monkeypatch, [{"id": 1}], saved)
    entered = threading.Event()
    proceed = threading.Event()

    def _blocking_load(*a, **k):
        entered.set()
        assert proceed.wait(synchronization_timeout(10))
        return [{"id": 1}]

    monkeypatch.setattr(pipeline, "load_photo_features", _blocking_load)
    lock = acquire_workspace_regroup(db._active_workspace_id)
    with app.test_client() as client:
        job_id = client.post("/api/jobs/regroup", json={}).get_json()["job_id"]
        assert entered.wait(synchronization_timeout(10)), "regroup never reached the feature load"
        assert runner.pause_job(job_id) is True
        proceed.set()
        # The job must finish its locked section and release the lock
        # despite the pending pause.
        assert lock.acquire(timeout=10), "paused regroup kept the regroup lock"
        lock.release()
        assert saved == [db._active_workspace_id]
        assert runner.resume_job(job_id) is True
        job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "completed"


def test_jobs_regroup_coverage_uses_photo_snapshot(app_and_db, monkeypatch):
    """The regroup job stamps the workspace fingerprint from the loaded
    photo snapshot, not by re-resolving collection membership. If a smart
    collection expands (a rating just crossed the threshold, matching an
    extra photo) or a new workspace photo lands between load and save, a
    re-resolve would falsely report full-workspace coverage and stamp the
    fingerprint for a cache that in fact excluded the newly-eligible photo."""
    app, db = app_and_db
    ws_id = db._active_workspace_id
    db.workspaces.set_group_state(workspace_id=ws_id, fingerprint="stale", when_ts=1)
    db.commit()
    all_ids = [
        row["id"] for row in db.conn.execute(
            "SELECT id FROM photos ORDER BY id"
        ).fetchall()
    ]
    assert len(all_ids) >= 3, "fixture must have three photos for this test"
    # Collection currently matches every workspace photo. If coverage is
    # measured by re-resolving the collection here, it reports full coverage
    # and stamps. The loaded snapshot below excludes one photo, so the
    # snapshot-based check correctly reports partial coverage and clears.
    col_id = db.collections.add(
        "MatchesAll",
        json.dumps([{"field": "photo_ids", "value": all_ids}]),
    )
    db.commit()
    loaded = all_ids[:-1]
    saved = []
    _stub_regroup_pipeline(
        monkeypatch, [{"id": pid} for pid in loaded], saved,
    )
    with app.test_client() as client:
        job_id = client.post(
            "/api/jobs/regroup", json={"collection_id": col_id},
        ).get_json()["job_id"]
        job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed"
    assert saved == [ws_id]
    assert _group_fingerprint(db) is None


def test_jobs_extract_masks_rejects_visual_collection(app_and_db):
    """``/api/jobs/extract-masks`` (SAM2 mask extraction) reads
    ``get_collection_photos``; reject visual collections at the boundary."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/extract-masks", json={"collection_id": col_id},
        )
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def test_jobs_previews_rejects_visual_collection(app_and_db):
    """``/api/jobs/previews`` iterates the collection to precompute preview
    JPEGs; reject visual collections so previews aren't warmed for the
    wider metadata set."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post("/api/jobs/previews", json={"collection_id": col_id})
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def test_jobs_previews_rejects_visual_collection_when_id_is_a_json_string(app_and_db):
    """The visual guard must coerce non-int JSON types before the
    ``visual_json`` lookup — SQLite's ``WHERE id = ?`` matches integer id 1
    when handed the string ``"1"`` or ``True``, so an early ``isinstance``
    bail-out would let a string- or bool-typed id skip the guard and hit
    the rules-only path anyway (Codex review r3620636582)."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/previews", json={"collection_id": str(col_id)},
        )
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


def test_jobs_previews_rejects_non_integer_collection_id(app_and_db):
    """An unparseable ``collection_id`` (e.g. ``[1]``) is rejected outright
    so a caller can't slip past the guard with an exotic type."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/previews", json={"collection_id": [1]},
        )
        assert resp.status_code == 400, resp.get_json()
        assert "must be an integer" in resp.get_json()["error"]


def test_jobs_offline_cache_rejects_visual_collection(app_and_db):
    """``/api/jobs/offline-cache`` expands ``collection_id`` via
    ``db.collections.get_photos(...)`` which evaluates ``rules`` only. A
    visual collection would silently cache every metadata match instead
    of the visually-matched subset (Codex review r3621094501)."""
    app, _ = app_and_db
    col_id = _make_visual_collection(app)
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/offline-cache", json={"collection_id": col_id},
        )
        assert resp.status_code == 400, resp.get_json()
        assert "visual-search clause" in resp.get_json()["error"]


@pytest.mark.parametrize(
    "extra",
    [
        {"exclude_paths": None},
        {"exclude_paths": "not-a-list"},
        {"exclude_photo_ids": None},
        {"exclude_photo_ids": {"id": 3}},
    ],
)
def test_pipeline_folder_ids_bad_list_field_leaves_no_stray_collection(
    app_and_db, extra,
):
    """Regression for the Codex review on commit 5dc5a9f: a folder-scoped
    request with ``"exclude_paths": null`` (or any non-list value) passed
    every up-front validation, materialized the ad-hoc collection, then
    exploded at ``set(body.get("exclude_paths", []))`` inside the
    PipelineParams constructor. The 500 left a stray "Process …" row
    behind and never queued a job. Reject at request time and confirm
    the workspace's collection count is unchanged."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    before = len(db.collections.list_all())
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/pipeline",
            json={"folder_ids": [root_id], **extra},
        )
        assert resp.status_code == 400, resp.get_json()
        # Error message names the offending field so the caller can fix it.
        offending = next(iter(extra))
        assert offending in resp.get_json()["error"]
    assert len(db.collections.list_all()) == before


@pytest.mark.parametrize(
    "extra",
    [
        {"exclude_paths": [{}]},
        {"exclude_paths": [["nested"]]},
        {"exclude_paths": [None]},
        {"exclude_paths": [42]},
        {"exclude_photo_ids": [{}]},
        {"exclude_photo_ids": ["not-int"]},
        {"exclude_photo_ids": [None]},
        {"exclude_photo_ids": [True]},
    ],
)
def test_pipeline_folder_ids_bad_list_entry_leaves_no_stray_collection(
    app_and_db, extra,
):
    """Regression for the Codex review on commit bffdabd: the outer
    list-type check let a payload like ``{"exclude_paths": [{}]}`` slip
    past, whereupon ``set(body.get(...))`` inside PipelineParams raised
    ``TypeError: unhashable type`` — a 500 that left a stray "Process …"
    collection with no queued job. Reject non-string exclude_paths
    entries and non-int (or bool) exclude_photo_ids entries at the
    request boundary and confirm no collection was created."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    before = len(db.collections.list_all())
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/pipeline",
            json={"folder_ids": [root_id], **extra},
        )
        assert resp.status_code == 400, resp.get_json()
        offending = next(iter(extra))
        assert offending in resp.get_json()["error"]
        # Error message points at "entries" so the caller can distinguish
        # this from the outer-list-type reject in the sibling regression.
        assert "entries" in resp.get_json()["error"]
    assert len(db.collections.list_all()) == before


@pytest.mark.parametrize(
    "extra",
    [
        {"model_id": []},
        {"model_id": 5},
        {"model_id": {"id": "x"}},
        {"model_ids": 5},
        {"model_ids": "megadetector-v6"},
        {"model_ids": [5]},
        {"model_ids": [None]},
        {"model_ids": [{"id": "x"}]},
    ],
)
def test_pipeline_folder_ids_bad_model_selection_leaves_no_stray_collection(
    app_and_db, extra,
):
    """Regression for the Codex review on commit f08b72e: a folder-scoped
    request with a malformed ``model_id``/``model_ids`` (e.g. ``model_ids: 5``)
    passed every up-front validation, materialized the ad-hoc collection,
    and then blew up inside the auto-skip-classify block
    (``list(params.model_ids or [])`` on a non-list). The 500 left a stray
    "Process …" row behind. Reject at request time and confirm the
    workspace's collection count is unchanged."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    before = len(db.collections.list_all())
    with app.test_client() as client:
        resp = client.post(
            "/api/jobs/pipeline",
            json={"folder_ids": [root_id], **extra},
        )
        assert resp.status_code == 400, resp.get_json()
        offending = next(iter(extra))
        assert offending in resp.get_json()["error"]
    assert len(db.collections.list_all()) == before


@pytest.mark.parametrize(
    "extra",
    [
        {"source": ""},
        {"sources": []},
        {"source": "", "sources": []},
    ],
)
def test_pipeline_folder_ids_treats_empty_sources_as_omitted(
    app_and_db, extra,
):
    """A generic pipeline form can emit ``source: ""`` / ``sources: []``
    as its unfilled defaults. The rest of this endpoint treats those as
    omitted (see the ``if sources:`` / ``elif source:`` dispatch and the
    required-scope truthiness check), so the folder-scope conflict guard
    must too — otherwise every folder-scoped request from such a form
    would falsely 400 without the client having to delete unused keys."""
    app, db = app_and_db
    root_id = _folder_id_by_path(db, "/photos/2024")
    with app.test_client() as client:
        resp = client.post("/api/jobs/pipeline", json={
            "folder_ids": [root_id], "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True, "skip_regroup": True, **extra,
        })
        assert resp.status_code == 200, resp.get_json()


# --- POST /api/jobs/import-photos (import job) ---------------------------

def _import_card(tmp_path, names=("DSC_0001.jpg",)):
    card = tmp_path / "import-card"
    card.mkdir(exist_ok=True)
    for name in names:
        target = card / name
        # Idempotent: don't rewrite an existing file. Callers that pass
        # ``_import_card(tmp_path)`` to both the parent import and the
        # retry request rely on the card looking unchanged between the
        # two calls, which now includes ``st_mtime_ns`` (part of the
        # source-drift signature) — rewriting the file would bump mtime
        # and trip the drift check.
        if not target.exists():
            Image.new("RGB", (16, 16), "red").save(str(target))
    return str(card)


@pytest.mark.parametrize("route,copy_mode", [
    ("/api/jobs/import-in-place", False),
    ("/api/jobs/import-photos", True),
])
def test_photo_import_requires_exiftool_with_explicit_advanced_override(
    app_and_db, tmp_path, monkeypatch, route, copy_mode,
):
    import metadata

    app, _ = app_and_db
    app.config["REQUIRE_EXIFTOOL_FOR_IMPORT"] = True
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": False,
        "path": "",
        "version": None,
        "error": None,
        "hint": "repair ExifTool",
    })
    card = _import_card(tmp_path)
    body = {"sources": [card], "after_import": None}
    if copy_mode:
        body["destination"] = str(tmp_path / "archive")

    with app.test_client() as client:
        blocked = client.post(route, json=body)
        assert blocked.status_code == 409
        assert blocked.get_json()["code"] == "exiftool_required"
        assert "capture dates" in blocked.get_json()["error"]

        body["allow_missing_exiftool"] = True
        allowed = client.post(route, json=body)
        assert allowed.status_code == 200, allowed.get_json()
        job = wait_for_job_via_client(client, allowed.get_json()["job_id"])
        assert job["status"] == "completed", job
        assert job["config"]["allow_missing_exiftool"] is True


def test_import_readiness_surfaces_and_starts_metadata_repair(
    app_and_db, tmp_path, monkeypatch,
):
    import metadata
    import scanner

    app, db = app_and_db
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": True,
        "path": "/bundled/exiftool",
        "version": "13.59",
        "error": None,
        "hint": "",
    })
    monkeypatch.setattr(scanner.scan_run, "extract_metadata", lambda paths, **kwargs: {
        path: {"EXIF": {"Make": "Repair Camera"}, "File": {"FileType": "JPEG"}}
        for path in paths
    })
    photos = tmp_path / "repair-photos"
    photos.mkdir()
    source = photos / "repair.jpg"
    Image.new("RGB", (32, 24), "green").save(source)
    folder_id = workspace_folders.add_folder(db, str(photos), name="repair-photos")
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename=source.name,
        extension=".jpg",
        file_size=source.stat().st_size,
        file_mtime=source.stat().st_mtime,
    )
    assert db.conn.execute(
        "SELECT exif_data FROM photos WHERE id = ?", (photo_id,),
    ).fetchone()["exif_data"] is None

    with app.test_client() as client:
        ready = client.get("/api/import/readiness")
        assert ready.status_code == 200
        payload = ready.get_json()
        assert payload["exiftool"]["available"] is True
        assert payload["metadata_repair_count"] >= 1
        assert payload["metadata_repair_available"] is True

        started = client.post("/api/jobs/repair-metadata")
        assert started.status_code == 200, started.get_json()
        assert started.get_json()["photo_count"] >= 1
        job = wait_for_job_via_client(client, started.get_json()["job_id"])
        assert job["type"] == "metadata-repair"
        assert job["config"]["repair_metadata"] is True
        repaired = db.conn.execute(
            "SELECT exif_data FROM photos WHERE id = ?", (photo_id,),
        ).fetchone()["exif_data"]
        assert json.loads(repaired)["EXIF"]["Make"] == "Repair Camera"


def test_import_readiness_skips_excluded_bundle_roots(
    app_and_db, tmp_path, monkeypatch,
):
    """The readiness endpoint fires as soon as the Import page opens; it
    must never stat a workspace root that resolves inside a macOS
    ``.photoslibrary`` bundle, since that stat itself trips the TCC
    "access data from other apps" prompt for Photos Library-style
    bundles."""
    import app as app_module
    import metadata

    app, db = app_and_db
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": True,
        "path": "/bundled/exiftool",
        "version": "13.59",
        "error": None,
        "hint": "",
    })

    reachable = tmp_path / "reachable"
    reachable.mkdir()
    bundle = tmp_path / "Photos Library.photoslibrary"
    bundle.mkdir()
    workspace_folders.add_folder(db, str(reachable), name="reachable")
    workspace_folders.add_folder(db, str(bundle), name="legacy-library")

    original_isdir = os.path.isdir
    isdir_calls = []

    def tracking_isdir(path):
        isdir_calls.append(path)
        return original_isdir(path)

    monkeypatch.setattr(app_module.os.path, "isdir", tracking_isdir)

    with app.test_client() as client:
        resp = client.get("/api/import/readiness")
        assert resp.status_code == 200
        payload = resp.get_json()
        assert payload["reachable_root_count"] == 1

    assert str(bundle) not in isdir_calls, (
        f"os.path.isdir must not be called on excluded bundle roots; "
        f"got calls: {isdir_calls!r}"
    )


def test_import_readiness_counts_photos_in_stale_missing_folders(
    app_and_db, tmp_path, monkeypatch,
):
    """A workspace root that was marked ``status='missing'`` while its
    drive was unplugged, then reconnected, still carries a stale status
    until ``folders.check_health`` next runs. The readiness count must
    include those photos anyway — otherwise the Import page would report
    ``0`` repairable rows in the reconnection window and users would have
    no button to click even though the repair job could scan the drive.
    """
    import metadata

    app, db = app_and_db
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": True,
        "path": "/bundled/exiftool",
        "version": "13.59",
        "error": None,
        "hint": "",
    })

    photos = tmp_path / "reconnected"
    photos.mkdir()
    source = photos / "needs-repair.jpg"
    Image.new("RGB", (32, 24), "green").save(source)
    folder_id = workspace_folders.add_folder(db, str(photos), name="reconnected")
    photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename=source.name,
        extension=".jpg",
        file_size=source.stat().st_size,
        file_mtime=source.stat().st_mtime,
    )
    # Simulate the drive-unplugged→plugged-back-in window: folder row
    # still says missing even though ``os.path.isdir`` sees the tree.
    db.conn.execute(
        "UPDATE folders SET status = 'missing' WHERE id = ?", (folder_id,),
    )
    db.conn.commit()

    with app.test_client() as client:
        ready = client.get("/api/import/readiness")
        assert ready.status_code == 200
        payload = ready.get_json()
        assert payload["metadata_repair_count"] >= 1
        assert payload["metadata_repair_available"] is True

        started = client.post("/api/jobs/repair-metadata")
        assert started.status_code == 200, started.get_json()
        assert started.get_json()["photo_count"] >= 1


def test_import_readiness_excludes_offline_root_photos_from_repair_count(
    app_and_db, tmp_path, monkeypatch,
):
    """Photos under an offline workspace root must not inflate the count.

    Concrete pathology this closes: a workspace with two roots, one whose
    drive is currently unplugged (photos there have ``exif_data IS NULL``)
    and another that's fully imported. An unscoped count combined with a
    non-empty reachable-roots list would enable the Repair button and
    start a job that finishes without ever touching the offline photos —
    the reported count would then stay the same, so the button would
    remain enabled and the user could re-run the same no-op forever.
    """
    import metadata

    app, db = app_and_db
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": True,
        "path": "/bundled/exiftool",
        "version": "13.59",
        "error": None,
        "hint": "",
    })

    # Reachable root — every photo already has EXIF, so this root
    # contributes zero to the repair count on its own.
    reachable = tmp_path / "reachable-drive"
    reachable.mkdir()
    reach_src = reachable / "ok.jpg"
    Image.new("RGB", (32, 24), "green").save(reach_src)
    reach_fid = workspace_folders.add_folder(db, str(reachable), name="reachable-drive")
    reach_pid = photo_ingest.add_photo(
        db, folder_id=reach_fid,
        filename=reach_src.name,
        extension=".jpg",
        file_size=reach_src.stat().st_size,
        file_mtime=reach_src.stat().st_mtime,
    )
    db.conn.execute(
        "UPDATE photos SET exif_data = ? WHERE id = ?",
        ('{"EXIF": {"Make": "cam"}}', reach_pid),
    )

    # Offline root — path lives in the DB, but the directory is not on
    # disk (drive unplugged). The photo under it has NULL EXIF.
    offline_path = str(tmp_path / "unplugged-drive")
    off_fid = workspace_folders.add_folder(db, offline_path, name="unplugged-drive")
    photo_ingest.add_photo(
        db, folder_id=off_fid,
        filename="orphan.jpg",
        extension=".jpg",
        file_size=1024,
        file_mtime=0.0,
    )
    db.conn.commit()

    with app.test_client() as client:
        resp = client.get("/api/import/readiness")
        assert resp.status_code == 200
        payload = resp.get_json()
        assert payload["reachable_root_count"] == 1
        # The offline root's photo is exif_data IS NULL but its root is
        # not reachable, so the scoped count must exclude it. The
        # reachable root has no NULL-EXIF photos, so the count is 0 and
        # the Repair button stays disabled.
        assert payload["metadata_repair_count"] == 0
        assert payload["metadata_repair_available"] is False

        # /api/jobs/repair-metadata must refuse to start the no-op job.
        blocked = client.post("/api/jobs/repair-metadata")
        assert blocked.status_code == 409
        assert "no photos need metadata repair" in blocked.get_json()["error"]


def test_import_readiness_excludes_deleted_originals_from_repair_count(
    app_and_db, tmp_path, monkeypatch,
):
    """A DB-only photo cannot be repaired by the disk-discovery scan."""
    import metadata

    app, db = app_and_db
    monkeypatch.setattr(metadata, "exiftool_status", lambda: {
        "available": True,
        "path": "/bundled/exiftool",
        "version": "13.59",
        "error": None,
        "hint": "",
    })

    photos = tmp_path / "reachable-with-deleted-original"
    photos.mkdir()
    folder_id = workspace_folders.add_folder(db, str(photos), name=photos.name)
    photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename="deleted.jpg",
        extension=".jpg",
        file_size=1024,
        file_mtime=0.0,
    )

    with app.test_client() as client:
        ready = client.get("/api/import/readiness")
        assert ready.status_code == 200
        payload = ready.get_json()
        assert payload["reachable_root_count"] == 1
        assert payload["metadata_repair_count"] == 0
        assert payload["metadata_repair_available"] is False

        blocked = client.post("/api/jobs/repair-metadata")
        assert blocked.status_code == 409
        assert "no photos need metadata repair" in blocked.get_json()["error"]


def test_lightroom_import_route_not_shadowed(app_and_db):
    """POST /api/jobs/import (Lightroom catalogs) keeps its contract —
    the photo import route is a NEW endpoint, not a rename."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import", json={})
    assert resp.status_code == 400
    assert "catalogs" in resp.get_json()["error"]


def test_import_photos_happy_path(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    dest = str(tmp_path / "archive")

    cull_ready_id = next(
        pr["id"] for pr in db.processes.list_all() if pr["name"] == "Cull-ready")
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": dest,
        "after_import": cull_ready_id,
        "trust_likely_duplicates": True,
    })
    assert resp.status_code == 200, resp.get_json()
    job_id = resp.get_json()["job_id"]
    assert job_id.startswith("import-")

    assert client.get("/api/config").get_json()["ingest"]["last_import_destination"] == {"destination": dest}
    config = _job_config(client, job_id)
    assert config["sources"] == [card]
    assert config["destination"] == dest
    assert config["folder_template"] == "%Y/%Y-%m-%d"
    assert config["after_import"] == cull_ready_id
    assert config["trust_likely_duplicates"] is True

    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed", job
    result = job["result"]
    assert result["discovered"] == 1
    assert result["copied"] == 1
    assert result["safe_to_format"] is True


def _save_nas_target(tmp_path, local_root=None):
    import config as cfg
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos", "mount_path": str(tmp_path / "mnt"),
    }
    if local_root is not None:
        target["local_archive_root"] = str(local_root)
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    return target


@pytest.mark.parametrize("template", ["", "%Y/%m/%d"])
def test_import_processes_in_managed_storage_then_moves_to_mount(
    app_and_db, tmp_path, monkeypatch, template,
):
    import move
    import pipeline_job

    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    destination = tmp_path / "NAS" / "Raw Files" / "USA" / "2026"
    processing_paths = []

    def process(*args, **kwargs):
        photos = list((tmp_path / "staging").rglob("*.jpg"))
        assert len(photos) == 1
        assert not destination.exists()
        processing_paths.extend(photos)
        return {"ok": True}

    def no_rsync(*args, **kwargs):
        raise FileNotFoundError("exercise the mounted filesystem copy")

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", process)
    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    # A mounted destination must not require any SSH configuration.
    monkeypatch.setattr(move, "resolve_ssh_bin", lambda *args: None)
    response = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": str(destination),
        "folder_template": template, "local_processing": True,
        "after_import": _process_id(db, "Quick look"),
    })
    assert response.status_code == 200, response.get_json()
    imported = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert imported["result"]["local_processing"] is True
    assert imported["config"]["destination"] == str(destination)
    processed = wait_for_job_via_client(client, imported["result"]["process_job_id"])
    assert processing_paths
    assert processed["result"].get("move_job_ids"), processed
    for job_id in processed["result"]["move_job_ids"]:
        moved = wait_for_job_via_client(client, job_id)
        assert moved["status"] == "completed", moved
    archived = list(destination.rglob("*.jpg"))
    assert len(archived) == 1
    assert archived[0].read_bytes() == (tmp_path / "import-card" / "DSC_0001.jpg").read_bytes()
    assert not list((tmp_path / "staging").iterdir())
    row = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id = p.folder_id WHERE p.id = ?",
        (imported["result"]["photo_ids"][0],),
    ).fetchone()
    assert row["path"] == str(archived[0].parent)


@pytest.mark.parametrize("failure", ["disconnected", "corrupt"])
def test_managed_import_preserves_originals_on_transfer_failure(app_and_db, tmp_path, monkeypatch, failure):
    import shutil

    import move
    import pipeline_job

    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    monkeypatch.setattr(pipeline_job, "run_pipeline_job", lambda *a, **kw: {"ok": True})
    def transfer(source, destination, *args, **kwargs):
        if failure == "disconnected":
            return 1, "NAS disconnected", False
        shutil.copytree(source, destination, dirs_exist_ok=True)
        photo = next(p for p in (tmp_path / "NAS").rglob("*.jpg"))
        data = photo.read_bytes()
        photo.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        return 0, "", False

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", transfer)
    response = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": str(tmp_path / "NAS" / "trip"),
        "local_processing": True, "after_import": _process_id(db, "Quick look"),
    })
    imported = wait_for_job_via_client(client, response.get_json()["job_id"])
    processed = wait_for_job_via_client(client, imported["result"]["process_job_id"])
    for job_id in processed["result"]["move_job_ids"]:
        moved = wait_for_job_via_client(client, job_id)
        assert moved["status"] == "failed", moved
    assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 1


@pytest.mark.parametrize("deferred", [False, True])
@pytest.mark.parametrize("when", ["before", "during"])
def test_managed_import_preserves_originals_when_mount_replaced(app_and_db, tmp_path, monkeypatch, deferred, when):
    import shutil

    import move
    import pipeline_job

    app, db = app_and_db
    client = app.test_client()
    mount = str(tmp_path / "NAS")
    identity = {"value": ("stat", 1, 2)}
    original_baseline = pipeline_job._archive_mount_baseline
    monkeypatch.setattr(pipeline_job, "_archive_mount_baseline",
                        lambda path, *a: {mount: True} if path.startswith(mount) else original_baseline(path, *a))
    monkeypatch.setattr(pipeline_job, "_mount_identity", lambda *a: identity["value"])
    monkeypatch.setattr(pipeline_job, "_unmounted_since_baseline", lambda *a: None)

    def process(*args, **kwargs):
        if when == "before":
            identity["value"] = ("stat", 3, 4)
        return {"ok": True}

    def copy(source, destination, *args, **kwargs):
        shutil.copytree(source, destination, dirs_exist_ok=True)
        identity["value"] = ("stat", 3, 4)
        return 0, "", False

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", process)
    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", copy)
    response = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "NAS" / "trip"),
        "folder_template": "", "local_processing": True, "defer_nas_transfer": deferred,
        "after_import": _process_id(db, "Quick look"),
    })
    assert response.status_code == 200, response.get_json()
    imported = wait_for_job_via_client(client, response.get_json()["job_id"])
    processed = wait_for_job_via_client(client, imported["result"]["process_job_id"])
    if deferred:
        sent = client.post(f"/api/import/pending-archives/{imported['config']['pending_archive_id']}/send")
        jobs = [sent.get_json()["job_id"]]
    else:
        jobs = processed["result"]["move_job_ids"]
    assert jobs
    for job_id in jobs:
        moved = wait_for_job_via_client(client, job_id)
        assert moved["status"] == "failed", moved
        assert "NAS volume changed" in str(moved["errors"])
    assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 1
    assert db.conn.execute("SELECT path FROM folders WHERE path = ?",
                           (imported["config"]["managed_staging"]["destination"],)).fetchone()


def test_managed_import_rejects_source_alias_containing_staging(app_and_db, tmp_path):
    from pathlib import Path

    app, db = app_and_db
    card = Path(_import_card(tmp_path))
    alias = tmp_path / "source-alias"
    alias.symlink_to(card, target_is_directory=True)
    app.config["THUMB_CACHE_DIR"] = str(card / ".vireo" / "thumbs")
    response = app.test_client().post("/api/jobs/import-photos", json={
        "sources": [str(alias)], "destination": str(tmp_path / "NAS" / "trip"),
        "local_processing": True, "defer_nas_transfer": True,
        "after_import": _process_id(db, "Cull-ready"),
    })
    assert response.status_code == 400, response.get_json()
    assert "cannot be inside a source directory" in response.get_json()["error"]
    assert not (card / ".vireo" / "staging").exists()


@pytest.mark.parametrize("outcome", ["failed", "cancelled", "duplicates"])
def test_deferred_import_without_collection_preserves_result(app_and_db, tmp_path, monkeypatch, outcome):
    import import_job

    app, db = app_and_db
    photo_id = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()[0]
    expected = {
        "ok": outcome != "failed", "cancelled": outcome == "cancelled",
        "photo_ids": [] if outcome == "duplicates" else [photo_id],
        "copied": 0 if outcome == "duplicates" else 1,
        "errors": ["Source read failed"] if outcome == "failed" else [],
    }
    monkeypatch.setattr(import_job, "run_import_job", lambda *a, **kw: dict(expected))
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "NAS" / "trip"),
        "local_processing": True, "defer_nas_transfer": True,
        "after_import": _process_id(db, "Cull-ready"),
    })
    assert response.status_code == 200, response.get_json()
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    result = job["result"]
    assert result is not None, job
    for key, value in expected.items():
        assert result[key] == value
    assert result["nas_transfer_deferred"] is True
    assert result["pending_archive_id"] == job["config"]["pending_archive_id"]
    assert result["after_import_skipped"] == {
        "failed": "import failed", "cancelled": "import cancelled", "duplicates": "no new photos",
    }[outcome]
    assert "collection_id" not in result
    assert "process_job_id" not in result
    assert len(client.get("/api/import/pending-archives").get_json()["items"]) == 1


def test_automatic_staged_transfer_reserves_workspace_after_processing(app_and_db, tmp_path, monkeypatch):
    import shutil

    import move
    import pipeline_job

    app, db = app_and_db
    original_workspace = db._ws_id()
    other_workspace = db.create_workspace("Other photos")
    db.commit()
    entered, release = threading.Event(), threading.Event()
    existing_release = threading.Event()
    runner = app._job_runner
    existing = runner.start("export", lambda job: existing_release.wait(synchronization_timeout(10)), workspace_id=db._ws_id())
    monkeypatch.setattr(pipeline_job, "run_pipeline_job", lambda *a, **kw: {"ok": True})

    def copy(source, destination, *args, **kwargs):
        entered.set()
        assert release.wait(synchronization_timeout(10))
        shutil.copytree(source, destination, dirs_exist_ok=True)
        return 0, "", False

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", copy)
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "NAS" / "trip"),
        "folder_template": "", "local_processing": True, "defer_nas_transfer": False,
        "after_import": _process_id(db, "Quick look"),
    })
    try:
        imported = wait_for_job_via_client(client, response.get_json()["job_id"])
        processed = wait_for_job_via_client(client, imported["result"]["process_job_id"])
        assert processed["status"] == "completed", processed
        assert not entered.is_set()
        existing_release.set()
        wait_for_job_via_client(client, existing)
        assert entered.wait(synchronization_timeout(10))
        assert client.post(f"/api/workspaces/{other_workspace}/activate").status_code == 200
        delete_workspace = client.delete(f"/api/workspaces/{original_workspace}")
        assert delete_workspace.status_code == 409, delete_workspace.get_json()
        assert db.workspaces.get(original_workspace) is not None
        assert client.post(f"/api/workspaces/{original_workspace}/activate").status_code == 200
        deleted = client.post("/api/batch/delete", json={
            "photo_ids": imported["result"]["photo_ids"], "mode": "disk_permanent",
            "confirm_permanent": True,
        })
        assert deleted.status_code == 409, deleted.get_json()
        scan = client.post("/api/jobs/scan", json={"root": imported["config"]["managed_staging"]["destination"]})
        assert scan.status_code == 409, scan.get_json()
    finally:
        existing_release.set()
        release.set()
    for job_id in processed["result"]["move_job_ids"]:
        moved = wait_for_job_via_client(client, job_id)
        assert moved["status"] == "completed", moved
    assert len(list((tmp_path / "NAS").rglob("*.jpg"))) == 1
    assert not list((tmp_path / "staging").rglob("*.jpg"))
    assert client.post(f"/api/workspaces/{other_workspace}/activate").status_code == 200
    assert client.delete(f"/api/workspaces/{original_workspace}").status_code == 200
    assert len(list((tmp_path / "NAS").rglob("*.jpg"))) == 1


def test_managed_import_requires_processing(app_and_db, tmp_path):
    app, _ = app_and_db
    response = app.test_client().post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "NAS"),
        "local_processing": True, "after_import": None,
    })
    assert response.status_code == 400
    assert not (tmp_path / "staging").exists()


def test_managed_import_retry_reuses_staging_and_freezes_destination(app_and_db, tmp_path, monkeypatch):
    import import_job
    import move
    import pipeline_job

    app, db = app_and_db
    client = app.test_client()
    run_import = import_job.run_import_job

    def fail_after_copy(*args, **kwargs):
        result = run_import(*args, **kwargs)
        result["ok"] = False
        return result

    monkeypatch.setattr(import_job, "run_import_job", fail_after_copy)
    body = {
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "NAS" / "trip"),
        "local_processing": True, "after_import": _process_id(db, "Quick look"),
    }
    response = client.post("/api/jobs/import-photos", json=body)
    parent = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert parent["status"] == "failed"
    body.update(parent_import_job_id=parent["id"], carry_photo_ids=parent["result"]["photo_ids"])
    direct = client.post("/api/jobs/import-photos", json={
        **body, "local_processing": False, "retry_direct_to_nas": True,
    })
    assert direct.status_code == 400
    assert "before any photos" in direct.get_json()["error"]
    rejected = client.post("/api/jobs/import-photos", json={**body, "destination": str(tmp_path / "another-NAS")})
    assert rejected.status_code == 400
    assert "destination has changed" in rejected.get_json()["error"]

    monkeypatch.setattr(import_job, "run_import_job", run_import)
    monkeypatch.setattr(pipeline_job, "run_pipeline_job", lambda *a, **kw: {"ok": True})
    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", lambda *a, **kw: (1, "offline", False))
    response = client.post("/api/jobs/import-photos", json=body)
    assert response.status_code == 200, response.get_json()
    retried = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert retried["config"]["managed_staging"] == parent["config"]["managed_staging"]
    assert retried["result"]["copied"] == 0
    processed = wait_for_job_via_client(client, retried["result"]["process_job_id"])
    assert processed["result"]["move_job_ids"]
    for job_id in processed["result"]["move_job_ids"]:
        wait_for_job_via_client(client, job_id)


@pytest.mark.parametrize("pipeline_status,pipeline_result,resumable", [
    ("failed", {"never_started": True}, True),
    ("cancelled", None, True),
    ("completed", {"ok": True}, False),
])
@pytest.mark.parametrize("recorded", [True, False])
def test_recovery_options_reads_pipeline_outside_history_window(
    app_and_db, pipeline_status, pipeline_result, resumable, recorded,
):
    app, db = app_and_db
    db.conn.execute(
        "INSERT INTO job_history (id,type,status,started_at,parent_job_id,result,workspace_id) "
        "VALUES ('old-pipeline','pipeline',?,'2020-01-01',?,?,?)",
        (pipeline_status, "interrupted-import",
         json.dumps(pipeline_result) if pipeline_result is not None else None,
         db.active_workspace_id),
    )
    db.conn.execute(
        "INSERT INTO job_history (id,type,status,started_at,config,result,workspace_id) "
        "VALUES ('interrupted-import','import','failed','2026-10-13',?,?,?)",
        (json.dumps({"sources": ["/card"], "destination": "/archive", "chain_already_ran": recorded,
                     "chain_process_job_ids": ["old-pipeline"] if recorded else []}),
         json.dumps({"interrupted": True, "photo_ids": [1], "tags_applied": True}),
         db.active_workspace_id),
    )
    db.conn.executemany(
        "INSERT INTO job_history (id,type,status,started_at,workspace_id) "
        "VALUES (?,'thumbnail','completed','2025-01-01',?)",
        [(f"filler-{i}", db.active_workspace_id) for i in range(100)],
    )
    db.commit()
    with app.test_client() as client:
        history = client.get("/api/jobs/history?limit=100").get_json()
        assert "interrupted-import" in {row["id"] for row in history}
        assert "old-pipeline" not in {row["id"] for row in history}
        options = client.get("/api/import/interrupted-import/recovery-options")
        assert options.status_code == 200, options.get_json()
        assert options.get_json()["resume_allowed"] is resumable


def test_managed_import_checks_temporary_disk_space(app_and_db, tmp_path, monkeypatch):
    import local_processing

    app, db = app_and_db
    monkeypatch.setattr(local_processing, "storage_plan", lambda *a, **kw: {"enough": False})
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "NAS" / "trip"),
        "local_processing": True, "after_import": _process_id(db, "Cull-ready"),
    })
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "failed"
    assert not (tmp_path / "staging").exists()
    assert "Not enough free space" in str(job["errors"])
    assert job["result"]["import_not_started"] is True
    wait_for_job_via_client(client, job["id"], wait_for_history=True)
    history = client.get("/api/jobs/history").get_json()
    assert next(row for row in history if row["id"] == job["id"])["result"]["import_not_started"] is True
    options = client.get(f"/api/import/{job['id']}/recovery-options")
    assert options.status_code == 200
    assert options.get_json()["direct_to_nas_allowed"] is True
    assert not (tmp_path / "staging").exists()


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("direct_to_nas", [False, True])
@pytest.mark.parametrize("deferred", [False, True])
@pytest.mark.parametrize("selection", [False, True])
def test_disk_space_failure_can_retry_but_finished_retry_takes_over(
    app_and_db, tmp_path, monkeypatch, stub_move, legacy, direct_to_nas, deferred, selection,
):
    import local_processing
    import pipeline_job

    app, db = app_and_db
    monkeypatch.setattr(local_processing, "storage_plan", lambda *a, **kw: {"enough": False})
    monkeypatch.setattr(pipeline_job, "run_pipeline_job", lambda *a, **kw: {"ok": True})
    client = app.test_client()
    card = _import_card(tmp_path, names=("selected.jpg", "excluded.jpg"))
    Image.new("RGB", (16, 16), "blue").save(Path(card) / "excluded.jpg")
    body = {
        "sources": [card], "destination": str(tmp_path / "NAS" / "trip"),
        "local_processing": True, "after_import": _process_id(db, "Quick look"),
        "defer_nas_transfer": deferred,
        "include_paths": [str(tmp_path / "import-card" / "selected.jpg")],
        "previewed_count": 2, "checked_count": 1,
    }
    if not selection:
        for key in ("include_paths", "previewed_count", "checked_count"):
            body.pop(key)
    response = client.post("/api/jobs/import-photos", json=body)
    parent = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)
    if legacy:
        # Old releases kept only the error. Exercise the persisted-history
        # validation path, after the runner prunes its in-memory row.
        db.conn.execute("UPDATE job_history SET result=? WHERE id=?", (
            json.dumps({"error": parent["result"]["error"]}), parent["id"],
        ))
        db.commit()
        with app._job_runner.admission_guard():
            app._job_runner._jobs.pop(parent["id"], None)
    if not direct_to_nas:
        monkeypatch.setattr(local_processing, "storage_plan", lambda *a, **kw: {"enough": True})
    body["parent_import_job_id"] = parent["id"]
    if direct_to_nas:
        body.update(local_processing=False, defer_nas_transfer=False, retry_direct_to_nas=True)
        wrong_destination = client.post("/api/jobs/import-photos", json={
            **body, "destination": str(tmp_path / "other-NAS"),
        })
        assert wrong_destination.status_code == 400
        assert "destination has changed" in wrong_destination.get_json()["error"]
    response = client.post("/api/jobs/import-photos", json=body)
    assert response.status_code == 200, response.get_json()
    retried = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert retried["status"] == "completed", retried
    assert retried["result"]["copied"] == (1 if selection else 2)
    if direct_to_nas:
        assert retried["config"]["managed_staging"] is None
        assert not (tmp_path / "staging").exists()
        assert len(list((tmp_path / "NAS").rglob("*.jpg"))) == (1 if selection else 2)
        assert len(list((tmp_path / "import-card").rglob("*.jpg"))) == 2
        if selection:
            assert not list((tmp_path / "NAS").rglob("excluded.jpg"))
    else:
        assert retried["config"]["managed_staging"] == parent["config"]["managed_staging"]
    processed = wait_for_job_via_client(client, retried["result"]["process_job_id"])
    if direct_to_nas:
        assert not processed["result"].get("move_job_ids")
        assert not stub_move
    for job_id in processed["result"].get("move_job_ids", []):
        wait_for_job_via_client(client, job_id)
    rejected = client.post("/api/jobs/import-photos", json=body)
    assert rejected.status_code == 409, rejected.get_json()
    assert rejected.get_json()["taken_over_by_job_id"] == retried["id"]


@pytest.mark.parametrize("remaining_work", ["staged_file", "descendant", "grandchild", "never_started_ancestor", "inherited_scope"])
def test_direct_nas_retry_refuses_existing_local_import_work(
    app_and_db, tmp_path, monkeypatch, remaining_work,
):
    import local_processing

    app, db = app_and_db
    monkeypatch.setattr(local_processing, "storage_plan", lambda *a, **kw: {"enough": False})
    client = app.test_client()
    body = {
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "NAS"),
        "local_processing": True, "after_import": _process_id(db, "Cull-ready"),
    }
    response = client.post("/api/jobs/import-photos", json=body)
    parent = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)
    if remaining_work == "staged_file":
        staging = Path(parent["config"]["managed_staging"]["destination"])
        staging.mkdir(parents=True)
        (staging / "keep.jpg").write_bytes(b"already imported")
    elif remaining_work in {"descendant", "grandchild", "never_started_ancestor"}:
        child_parent = parent["id"]
        if remaining_work != "descendant":
            db.conn.execute(
                "INSERT INTO job_history (id, type, status, config, result, workspace_id) "
                "VALUES ('before-copy-child', 'import', 'failed', ?, ?, ?)",
                (json.dumps({"parent_import_job_id": parent["id"]}),
                 json.dumps({"never_started": True} if remaining_work == "never_started_ancestor"
                            else {"import_not_started": True}), db.active_workspace_id),
            )
            child_parent = "before-copy-child"
        db.conn.execute(
            "INSERT INTO job_history (id, type, status, config, result, workspace_id) "
            "VALUES ('cancelled-retry', 'import', 'cancelled', ?, ?, ?)",
            (json.dumps({"parent_import_job_id": child_parent}),
             json.dumps({"cancelled": True, "landed_files": {"/local/photo.jpg": [1, 2, "hash"]}}),
             db.active_workspace_id),
        )
        db.commit()
    else:
        with app._job_runner.admission_guard():
            app._job_runner._jobs[parent["id"]]["config"]["carry_photo_ids"] = [123]
    response = client.post("/api/jobs/import-photos", json={
        **body, "parent_import_job_id": parent["id"],
        "local_processing": False, "retry_direct_to_nas": True,
    })
    options = client.get(f"/api/import/{parent['id']}/recovery-options")
    assert options.status_code == 200, options.get_json()
    assert options.get_json()["direct_to_nas_allowed"] is False
    assert response.status_code == 400, response.get_json()
    if remaining_work == "staged_file":
        assert (staging / "keep.jpg").read_bytes() == b"already imported"
    assert not (tmp_path / "NAS").exists()


@pytest.mark.parametrize("change", ["omit", "replace", "preview_count", "checked_count", "recursive", "file_types"])
def test_direct_nas_retry_rejects_changed_selection(app_and_db, tmp_path, monkeypatch, change):
    import local_processing

    app, db = app_and_db
    monkeypatch.setattr(local_processing, "storage_plan", lambda *a, **kw: {"enough": False})
    client = app.test_client()
    card = _import_card(tmp_path, names=("selected.jpg", "excluded.jpg"))
    body = {"sources": [card], "destination": str(tmp_path / "NAS"),
            "local_processing": True, "after_import": _process_id(db, "Cull-ready"),
            "include_paths": [str(Path(card) / "selected.jpg")], "previewed_count": 2, "checked_count": 1}
    response = client.post("/api/jobs/import-photos", json=body)
    parent = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)
    body.update(parent_import_job_id=parent["id"], local_processing=False, retry_direct_to_nas=True)
    if change == "omit":
        for key in ("include_paths", "previewed_count", "checked_count"):
            body.pop(key)
    elif change == "replace":
        body["include_paths"] = [str(Path(card) / "excluded.jpg")]
    elif change == "preview_count":
        body["previewed_count"] = 3
    elif change == "checked_count":
        body["checked_count"] = 0
    elif change == "recursive":
        body["recursive"] = False
    else:
        body["file_types"] = "jpg"
    rejected = client.post("/api/jobs/import-photos", json=body)
    assert rejected.status_code == 400, rejected.get_json()
    error = rejected.get_json()["error"]
    assert "original file selection" in error or (change == "file_types" and "source contents have changed" in error)
    assert not (tmp_path / "NAS").exists()


@pytest.mark.parametrize("direct", [False, True])
@pytest.mark.parametrize("selection", [False, True])
@pytest.mark.parametrize("source_change", ["new_file", "replacement"])
def test_initial_disk_space_failure_preserves_card_snapshot_for_retry(
    app_and_db, tmp_path, monkeypatch, direct, selection, source_change,
):
    import local_processing

    app, db = app_and_db
    monkeypatch.setattr(local_processing, "storage_plan", lambda *a, **kw: {"enough": False})
    client = app.test_client()
    card = _import_card(tmp_path, names=("selected.jpg", "excluded.jpg"))
    body = {"sources": [card], "destination": str(tmp_path / "NAS"),
            "local_processing": True, "after_import": _process_id(db, "Cull-ready")}
    if selection:
        body.update(include_paths=[str(Path(card) / "selected.jpg")], previewed_count=2, checked_count=1)
    response = client.post("/api/jobs/import-photos", json=body)
    failed = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)
    assert failed["result"]["source_snapshots"][card]["count"] == 2
    with app._job_runner.admission_guard():
        app._job_runner._jobs.pop(failed["id"], None)
    changed_path = Path(card) / ("new-file.jpg" if source_change == "new_file" else "selected.jpg")
    Image.new("RGB", (16, 16), "blue").save(changed_path)
    body["parent_import_job_id"] = failed["id"]
    if direct:
        body.update(local_processing=False, retry_direct_to_nas=True)
    rejected = client.post("/api/jobs/import-photos", json=body)
    _assert_retry_refused_by_job(client, rejected, "source contents have changed")
    assert not (tmp_path / "staging").exists()
    assert not (tmp_path / "NAS").exists()


def test_managed_import_to_ssh_target_preserves_final_subpath(app_and_db, tmp_path, monkeypatch, stub_move):
    import pipeline_job

    app, db = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    monkeypatch.setattr(pipeline_job, "run_pipeline_job", lambda *a, **kw: {"ok": True})
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "remote_target_id": "nas1",
        "remote_subpath": "Raw Files/USA/2026", "folder_template": "",
        "local_processing": True, "after_import": _process_id(db, "Quick look"),
    })
    assert response.status_code == 200, response.get_json()
    imported = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert imported["status"] == "completed", imported
    processed = wait_for_job_via_client(client, imported["result"]["process_job_id"])
    for job_id in processed["result"]["move_job_ids"]:
        moved = wait_for_job_via_client(client, job_id)
        assert moved["status"] == "completed", moved
    assert len(stub_move) == 1
    assert stub_move[0]["remote"]["ssh_dest_base"] == "/volume1/Photography/Raw Files/USA"
    assert stub_move[0]["destination"] == str(tmp_path / "mount" / "Raw Files" / "USA")
    assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 1


def _import_for_review(app, db, tmp_path, monkeypatch, *, process_fails=False, remote=False):
    import pipeline_job

    def process(*a, **kw):
        if process_fails:
            raise RuntimeError("Processing failed")
        return {"ok": True}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", process)
    card = _import_card(tmp_path, names=("keep.jpg", "reject.jpg"))
    Image.new("RGB", (16, 16), "blue").save(os.path.join(card, "reject.jpg"))
    client = app.test_client()
    destination = {"destination": str(tmp_path / "NAS" / "trip")}
    if remote:
        _save_remote_target(monkeypatch, tmp_path)
        destination = {"remote_target_id": "nas1", "remote_subpath": "Raw Files/USA/2026"}
    response = client.post("/api/jobs/import-photos", json={
        "sources": [card], **destination,
        "folder_template": "", "local_processing": True, "defer_nas_transfer": True,
        "after_import": _process_id(db, "Quick look"),
    })
    assert response.status_code == 200, response.get_json()
    imported = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert imported["status"] == "completed", imported
    processed = wait_for_job_via_client(client, imported["result"]["process_job_id"])
    assert processed["status"] == ("failed" if process_fails else "completed"), processed
    assert not (processed["result"] or {}).get("move_job_ids")
    assert imported["result"]["nas_transfer_deferred"] is True
    assert not (tmp_path / "NAS").exists()
    return imported


def test_pending_archive_review_delete_and_send(app_and_db, tmp_path, monkeypatch):
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    staging = imported["config"]["managed_staging"]["destination"]
    reject = db.conn.execute("SELECT id FROM photos WHERE filename = 'reject.jpg'").fetchone()["id"]
    os.unlink(os.path.join(staging, "reject.jpg"))
    catalog_deletion.delete_photos(db, [reject])
    # Publishing into the shoot folder must preserve that output, too.
    os.makedirs(os.path.join(staging, "published"))
    with open(os.path.join(staging, "published", "gallery.txt"), "w") as f:
        f.write("published output")
    items = client.get("/api/import/pending-archives").get_json()["items"]
    assert len(items) == 1
    assert items[0]["state"] == "ready"
    assert items[0]["collection_id"] == imported["result"]["collection_id"]

    cid = imported["result"]["collection_id"]
    members = db.collections.get_photo_ids(cid)
    assert len(members) == 1
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp = ? WHERE id = ?",
                        ("2026-10-31T23:45:00-07:00", members[0]))

    def browse_dates():
        rows = client.get("/api/collections").get_json()
        return next(row["capture_dates"] for row in rows if row["id"] == cid)

    staged_dates = browse_dates()
    assert staged_dates == {"first_day": "2026-10-31", "last_day": "2026-10-31", "undated": 0}

    def no_rsync(*a, **kw):
        raise FileNotFoundError()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    response = client.post(f"/api/import/pending-archives/{archive_id}/send")
    assert response.status_code == 200, response.get_json()
    sent = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert sent["status"] == "completed", sent
    # Every phase of the transfer is listed as its own finished step, with
    # the verify pass counting the files it compared.
    steps = {step["id"]: step for step in sent["steps"]}
    assert list(steps) == ["check", "copy", "timestamps", "verify", "catalog", "cleanup"]
    assert all(step["status"] == "completed" for step in steps.values()), steps
    assert steps["verify"]["label"] == "Verifying copy locally (NAS verification unavailable)"
    assert steps["verify"]["progress"]["current"] == steps["verify"]["progress"]["total"] > 0
    assert (tmp_path / "NAS" / "trip" / "keep.jpg").exists()
    assert not (tmp_path / "NAS" / "trip" / "reject.jpg").exists()
    assert (tmp_path / "NAS" / "trip" / "published" / "gallery.txt").exists()
    assert browse_dates() == staged_dates
    assert db.collections.get_photo_ids(cid) == members
    assert not os.path.exists(staging)
    assert client.get("/api/import/pending-archives").get_json()["items"] == []
    assert client.post(f"/api/import/pending-archives/{archive_id}/send").get_json()["already_sent"]


@pytest.mark.parametrize("action", ["resume", "cancel"])
def test_pending_archive_pause_releases_sync_lock_and_retains_originals(app_and_db, tmp_path, monkeypatch, action):
    import move
    from wait import wait_for_job

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    staging = imported["config"]["managed_staging"]["destination"]
    entered, release = threading.Event(), threading.Event()
    original_copy = move.folder_transfer._copy_tree_with_progress

    def no_rsync(*args, **kwargs):
        raise FileNotFoundError()

    def copy_with_boundary(src, dst, skip, total, progress, **kwargs):
        def report(current, count, name, phase):
            if not entered.is_set():
                entered.set()
                assert release.wait(synchronization_timeout(5))
            progress(current, count, name, phase)

        return original_copy(src, dst, skip, total, report, **kwargs)

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    monkeypatch.setattr(move.folder_transfer, "_copy_tree_with_progress", copy_with_boundary)
    response = client.post(f"/api/import/pending-archives/{archive_id}/send", json={"sync_first": True})
    assert response.status_code == 200, response.get_json()
    job_id = response.get_json()["job_id"]
    try:
        assert entered.wait(synchronization_timeout(5))
        assert client.post(f"/api/jobs/{job_id}/pause").status_code == 200
        release.set()
        wait_for_job(lambda: client.get(f"/api/jobs/{job_id}").get_json(), terminal=("paused",), timeout=5)
        assert os.path.isdir(staging)
        assert app._sync_job_lock.acquire(blocking=False)
        app._sync_job_lock.release()
        # A paused transfer still owns its source and joins repeated clicks.
        assert client.post(f"/api/import/pending-archives/{archive_id}/send",
                           json={"sync_first": True}).get_json()["job_id"] == job_id
        assert client.post(f"/api/jobs/{job_id}/{action}").status_code == 200
        job = wait_for_job_via_client(client, job_id)
        assert job["status"] == ("completed" if action == "resume" else "cancelled"), job
        assert os.path.isdir(staging) == (action == "cancel")
        assert db.pending_archives.get(archive_id)["state"] == ("complete" if action == "resume" else "pending")
    finally:
        release.set()
        app._job_runner.cancel_job(job_id)


def test_import_runs_while_another_import_is_sent_to_nas(app_and_db, tmp_path, monkeypatch):
    """A second card imports and processes in the same workspace mid-send.

    The send moves only the first import's staged originals and their NAS
    folder; an import that writes into that NAS folder still has to wait.
    """
    import move
    from xmp import read_sync_preview_metadata

    app, db = app_and_db
    first = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = first["config"]["pending_archive_id"]
    sending, release = threading.Event(), threading.Event()
    real_move_folder = move.move_folder

    def held_move_folder(*args, **kwargs):
        sending.set()
        assert release.wait(synchronization_timeout(30))
        return real_move_folder(*args, **kwargs)

    def no_rsync(*a, **kw):
        raise FileNotFoundError()

    monkeypatch.setattr(move, "move_folder", held_move_folder)
    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    response = client.post(f"/api/import/pending-archives/{archive_id}/send")
    assert response.status_code == 200, response.get_json()
    send_job = response.get_json()["job_id"]
    try:
        assert sending.wait(synchronization_timeout(30))
        second_card = tmp_path / "second-card"
        second_card.mkdir()
        Image.new("RGB", (16, 16), "green").save(str(second_card / "second.jpg"))
        response = client.post("/api/jobs/import-photos", json={
            "sources": [str(second_card)], "destination": str(tmp_path / "NAS" / "day-two"),
            "folder_template": "", "local_processing": True, "defer_nas_transfer": True,
            "after_import": _process_id(db, "Quick look"),
        })
        assert response.status_code == 200, response.get_json()
        second = wait_for_job_via_client(client, response.get_json()["job_id"])
        assert second["status"] == "completed", second
        processed = wait_for_job_via_client(client, second["result"]["process_job_id"])
        assert processed["status"] == "completed", processed
        in_place = tmp_path / "in-place"
        in_place.mkdir()
        Image.new("RGB", (16, 16), "black").save(str(in_place / "in_place.jpg"))
        response = client.post("/api/jobs/import-in-place", json={
            "sources": [str(in_place)], "after_import": None,
        })
        assert response.status_code == 200, response.get_json()
        cataloged = wait_for_job_via_client(client, response.get_json()["job_id"])
        assert cataloged["status"] == "completed", cataloged
        assert client.get(f"/api/jobs/{send_job}").get_json()["status"] == "running"

        # Copying straight into the NAS folder the send is filling must wait.
        third_card = tmp_path / "third-card"
        third_card.mkdir()
        Image.new("RGB", (16, 16), "white").save(str(third_card / "third.jpg"))
        response = client.post("/api/jobs/import-photos", json={
            "sources": [str(third_card)], "destination": str(tmp_path / "NAS" / "trip"),
            "folder_template": "",
        })
        assert response.status_code == 409, response.get_json()
        assert "which this job also uses" in response.get_json()["error"]
        assert not (tmp_path / "NAS" / "trip" / "third.jpg").exists()
        # ...including through a symlink alias of that folder (where the
        # platform lets the test create one; Windows needs a privilege).
        try:
            (tmp_path / "NAS-link").symlink_to(tmp_path / "NAS", target_is_directory=True)
        except OSError:
            pass
        else:
            response = client.post("/api/jobs/import-photos", json={
                "sources": [str(third_card)], "destination": str(tmp_path / "NAS-link" / "trip"),
                "folder_template": "",
            })
            assert response.status_code == 409, response.get_json()
            assert "which this job also uses" in response.get_json()["error"]
            assert not (tmp_path / "NAS" / "trip" / "third.jpg").exists()
        # A pick on the moving photo queues metadata. Writing it must wait.
        pid = first["result"]["photo_ids"][0]
        assert client.post("/api/batch/flag", json={"photo_ids": [pid], "flag": "flagged"}).status_code == 200
        assert client.post(f"/api/photos/{pid}/rating", json={"rating": 5}).status_code == 200
        assert client.post("/api/jobs/sync", json={}).status_code == 409
    finally:
        release.set()
    sent = wait_for_job_via_client(client, send_job)
    assert sent["status"] == "completed", sent
    assert (tmp_path / "NAS" / "trip" / "keep.jpg").exists()
    assert db.photos.get(pid)["flag"] == "flagged"
    assert db.photos.get(pid)["rating"] == 5
    assert not list((tmp_path / "NAS" / "trip").rglob("*.xmp"))
    assert {c["change_type"] for c in db.pending_changes.list_all() if c["photo_id"] == pid} == {"flag", "rating"}
    synced = wait_for_job_via_client(client, client.post("/api/jobs/sync", json={}).get_json()["job_id"])
    assert synced["status"] == "completed", synced
    sidecar, = (tmp_path / "NAS" / "trip").rglob("*.xmp")
    metadata = read_sync_preview_metadata(sidecar)
    assert metadata["flag"] == "flagged" and metadata["rating"] == "5"
    assert not any(c["photo_id"] == pid for c in db.pending_changes.list_all())
    staged = second["config"]["managed_staging"]["destination"]
    assert os.path.exists(os.path.join(staged, "second.jpg"))
    items = client.get("/api/import/pending-archives").get_json()["items"]
    assert [item["id"] for item in items] == [second["config"]["pending_archive_id"]]



@pytest.mark.parametrize("mode", ["wait_for_commit", "write_during_pause"])
def test_pending_archive_sync_first_guards_final_verification(app_and_db, tmp_path, monkeypatch, mode):
    import move
    from db import Database
    from wait import wait_for_job

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    staging = Path(imported["config"]["managed_staging"]["destination"])
    photo_id = imported["result"]["photo_ids"][0]
    db.pending_changes.queue(photo_id, "keyword_add", "Osprey")
    db.commit()
    sibling = db.create_workspace("Sibling metadata edits")
    db.commit()
    workspace_folders.add_workspace_folder(db, sibling, workspace_folders.add_folder(db, str(staging)), is_root=True)
    db.pending_changes.queue(photo_id, "keyword_add", "Kestrel", workspace_id=sibling)
    db.commit()
    entered, release = threading.Event(), threading.Event()
    verify = move.folder_transfer._first_missing_source_file

    def hold_after_verification(*args, **kwargs):
        result = verify(*args, **kwargs)
        if not entered.is_set():
            entered.set()
            assert release.wait(synchronization_timeout(10))
        return result

    def no_rsync(*args, **kwargs):
        raise FileNotFoundError()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    monkeypatch.setattr(move.folder_transfer, "_first_missing_source_file", hold_after_verification)
    response = client.post(f"/api/import/pending-archives/{archive_id}/send", json={"sync_first": True})
    assert response.status_code == 200, response.get_json()
    job_id = response.get_json()["job_id"]
    sync_id = None
    try:
        assert entered.wait(synchronization_timeout(10))
        acquired = app._sync_job_lock.acquire(blocking=False)
        if acquired:
            app._sync_job_lock.release()
        assert not acquired, "sidecar writers can change files after verification read them"
        if mode == "write_during_pause":
            assert client.post(f"/api/jobs/{job_id}/pause").status_code == 200
            release.set()
            _wait_for_runner_status(app._job_runner, job_id, "paused")
            assert app._sync_job_lock.acquire(blocking=False), "paused verification retained the sync lock"
            app._sync_job_lock.release()
        assert client.post(f"/api/workspaces/{sibling}/activate").status_code == 200
        response = client.post("/api/jobs/sync")
        assert response.status_code == 200, response.get_json()
        sync_id = response.get_json()["job_id"]
        if mode == "wait_for_commit":
            def sync_waiting():
                job = app._job_runner.get(sync_id)
                ready = job["progress"].get("phase") == "Waiting for current XMP sync"
                return {"status": "ready", "job": job} if ready or job["status"] != "running" else None

            waiting = wait_for_job(sync_waiting, terminal=("ready",), timeout=5)
            assert waiting["job"]["status"] == "running", waiting
            with Database(app.config["DB_PATH"]) as sibling_db:
                sibling_db.set_active_workspace(sibling)
                assert sibling_db.pending_changes.count() == 1, "the sibling edit was cleared before commit"
            release.set()
            sent = wait_for_job_via_client(client, job_id)
            assert sent["status"] == "completed", sent
            synced = wait_for_job_via_client(client, sync_id)
            assert synced["status"] == "completed", synced
            assert not staging.exists()
            sidecars = list((tmp_path / "NAS" / "trip").rglob("*.xmp"))
            assert len(sidecars) == 1
            assert "Kestrel" in sidecars[0].read_text()
        else:
            synced = wait_for_job_via_client(client, sync_id)
            assert synced["status"] == "completed", synced
            assert client.post(f"/api/jobs/{job_id}/resume").status_code == 200
            sent = wait_for_job_via_client(client, job_id)
            assert sent["status"] == "failed", sent
            assert staging.exists(), "stale verification deleted the newly synced edit"
            sidecars = list(staging.rglob("*.xmp"))
            assert len(sidecars) == 1
            assert "Kestrel" in sidecars[0].read_text()
    finally:
        release.set()
        app._job_runner.cancel_job(job_id)
        if sync_id is not None:
            app._job_runner.cancel_job(sync_id)


def test_pending_archive_cleanup_warning_does_not_reopen_verified_transfer(app_and_db, tmp_path, monkeypatch):
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    workspace_id = db._ws_id()
    other = db.create_workspace("Other photos")
    db.commit()
    staging = imported["config"]["managed_staging"]["destination"]
    archive_id = imported["config"]["pending_archive_id"]
    remove = os.unlink

    def cleanup(path, *args, **kwargs):
        if os.path.realpath(path).startswith(os.path.realpath(staging) + os.sep):
            raise PermissionError("Local cleanup permission denied")
        return remove(path, *args, **kwargs)

    def no_rsync(*args, **kwargs):
        raise FileNotFoundError()

    monkeypatch.setattr(move.source_cleanup.os, "unlink", cleanup)
    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    client = app.test_client()
    response = client.post(f"/api/import/pending-archives/{archive_id}/send")
    sent = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert "permission denied" in sent["result"]["cleanup_error"]
    assert "local cleanup needs attention" in sent["result"]["summary"]
    assert staging in sent["result"]["summary"]
    cleanup = next(step for step in sent["steps"] if step["id"] == "cleanup")
    assert cleanup["status"] == "completed"
    assert "permission denied" in cleanup["error"]
    assert len(list((tmp_path / "NAS").rglob("*.jpg"))) == 2
    assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 2
    assert client.get("/api/import/pending-archives").get_json()["items"] == []
    assert client.post(f"/api/import/pending-archives/{archive_id}/send").get_json()["already_sent"]
    assert client.post(f"/api/workspaces/{other}/activate").status_code == 200
    assert client.delete(f"/api/workspaces/{workspace_id}").status_code == 200
    assert len(list((tmp_path / "NAS").rglob("*.jpg"))) == 2


def test_pending_archive_persists_without_job_history_and_scopes_workspace(app_and_db, tmp_path, monkeypatch):
    from db import Database

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    archive_id = imported["config"]["pending_archive_id"]
    workspace_id = db._ws_id()
    db.conn.execute("DELETE FROM job_history")
    db.conn.commit()
    with Database(str(tmp_path / "test.db")) as reopened:
        reopened.set_active_workspace(workspace_id)
        from pending_archives import get_pending_archive
        assert get_pending_archive(reopened, archive_id)["state"] == "pending"
        other = reopened.create_workspace("Another workspace")
        reopened.commit()
        reopened.set_active_workspace(other)
        assert get_pending_archive(reopened, archive_id) is None


def test_pending_archive_deleted_collection_does_not_relink(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    collection_id = imported["result"]["collection_id"]
    db.collections.delete(collection_id)
    db.commit()
    # Force ID reuse, as SQLite may do for the newest deleted collection.
    db.conn.execute(
        "INSERT INTO collections (id, name, workspace_id) VALUES (?, ?, ?)",
        (collection_id, "Unrelated photos", db._ws_id()),
    )
    db.conn.commit()
    item = app.test_client().get("/api/import/pending-archives").get_json()["items"][0]
    assert item["collection_id"] is None
    assert item["name"] == "Imported photos"


def test_pending_archive_reports_its_staging_folders(app_and_db, tmp_path, monkeypatch):
    """Browse badges these folder ids, so they must be exactly the staging tree."""
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    staging = imported["config"]["managed_staging"]["destination"]
    unrelated = tmp_path / "already-on-nas"
    unrelated.mkdir()
    unrelated_id = workspace_folders.add_folder(db, str(unrelated), name="already-on-nas")

    item = app.test_client().get("/api/import/pending-archives").get_json()["items"][0]
    folder_ids = item["folder_ids"]
    assert folder_ids, "the staged photos' folders must be identifiable"
    assert unrelated_id not in folder_ids
    paths = {
        db.conn.execute(
            "SELECT path FROM folders WHERE id = ?", (fid,)
        ).fetchone()["path"]
        for fid in folder_ids
    }
    assert paths, folder_ids
    assert all(
        path == staging or path.startswith(os.path.join(staging, ""))
        for path in paths
    ), paths
    # A sibling directory whose name merely starts with the staging path must
    # not be swept in with it.
    near_miss = workspace_folders.add_folder(db, staging + "-backup", name="staging-backup")
    refreshed = app.test_client().get("/api/import/pending-archives").get_json()
    assert near_miss not in refreshed["items"][0]["folder_ids"]


def test_pending_archive_separates_this_workspace_from_the_others(app_and_db, tmp_path, monkeypatch):
    """Two numbers, because only one of them is what the button will write."""
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    staging = imported["config"]["managed_staging"]["destination"]
    first, second = imported["result"]["photo_ids"]

    def item():
        return client.get("/api/import/pending-archives").get_json()["items"][0]

    assert item()["unsynced_photos"] == 0
    assert item()["unsynced_photos_other_workspaces"] == 0
    assert item()["unsynced_photos_here_with_sibling_edits"] == 0

    # Queued on a photo already on the NAS: not this transfer's problem.
    elsewhere = tmp_path / "already-on-nas"
    elsewhere.mkdir()
    outside = photo_ingest.add_photo(db, workspace_folders.add_folder(db, str(elsewhere), name="already-on-nas"),
                           "elsewhere.jpg", ".jpg", 10, 0)
    db.pending_changes.queue(outside, "keyword_add", "Elsewhere")
    db.commit()
    assert item()["unsynced_photos"] == 0

    # Two changes on one photo are one photo's worth of stale sidecar.
    db.pending_changes.queue(first, "keyword_add", "Osprey")
    db.commit()
    db.pending_changes.queue(first, "rating", "3")
    db.commit()
    assert item()["unsynced_photos"] == 1

    sibling = db.create_workspace("Sibling")
    db.commit()
    workspace_folders.add_workspace_folder(db, sibling, workspace_folders.add_folder(db, staging), is_root=True)
    db.pending_changes.queue(second, "keyword_add", "Kestrel", workspace_id=sibling)
    db.commit()
    assert item()["unsynced_photos"] == 1, "a sibling's edit is not ours to write"
    assert item()["unsynced_photos_other_workspaces"] == 1
    assert item()["unsynced_photos_here_with_sibling_edits"] == 0

    # A photo counted here is not double-counted there, but the sibling's
    # half of its edits will still miss the transfer -- the sidecar is
    # shared and only this workspace's half will be written. Surfaced as
    # a separate overlap count so the "other workspaces" number does not
    # read as extra photos.
    db.pending_changes.queue(first, "keyword_add", "Kestrel", workspace_id=sibling)
    db.commit()
    assert item()["unsynced_photos"] == 1
    assert item()["unsynced_photos_other_workspaces"] == 1
    assert item()["unsynced_photos_here_with_sibling_edits"] == 1


def test_pending_archive_finds_staging_unlinked_from_its_own_workspace(app_and_db, tmp_path, monkeypatch):
    """Folder membership is not what defines the transfer -- the path is.

    Nothing guards pending_archives against folder removal, so the staging
    tree can leave the workspace that imported it. Scoping by membership
    would report nothing to sync and hide the button, which reads as
    "nothing to do here" rather than "I cannot see this tree".
    """
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    staging = imported["config"]["managed_staging"]["destination"]
    owning = db._ws_id()

    db.pending_changes.queue(imported["result"]["photo_ids"][0], "keyword_add", "Osprey")
    db.commit()
    staged_folders = [
        row["id"] for row in db.conn.execute(
            "SELECT id FROM folders WHERE path = ? OR path LIKE ?",
            (staging, os.path.join(staging, "") + "%")).fetchall()
    ]
    assert staged_folders
    for fid in staged_folders:
        db.conn.execute(
            "DELETE FROM workspace_folders WHERE workspace_id = ? AND folder_id = ?",
            (owning, fid))
    db.conn.commit()

    assert client.get("/api/import/pending-archives").get_json()["items"][0][
        "unsynced_photos"] == 1


def test_pending_archive_sync_first_writes_sidecars_before_the_transfer(app_and_db, tmp_path, monkeypatch):
    """Sidecars must be written on local disk, then travel with the move."""
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    staging = imported["config"]["managed_staging"]["destination"]
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "keyword_add", "Osprey")
    db.commit()
    assert not list((tmp_path / "staging").rglob("*.xmp"))

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert sent["result"]["metadata_synced"] == 1
    assert sent["summary"].startswith("Synced metadata for 1 photo.")

    # The originals are gone from local disk, so a sidecar holding the keyword
    # on the NAS can only have been written before the move.
    assert not os.path.exists(staging)
    sidecars = list((tmp_path / "NAS" / "trip").rglob("*.xmp"))
    assert len(sidecars) == 1, sidecars
    assert "Osprey" in sidecars[0].read_text()
    assert db.pending_changes.count() == 0


def test_pending_archive_sync_first_writes_when_staging_unlinked_from_workspace(
    app_and_db, tmp_path, monkeypatch,
):
    """Sync uses a catalog-wide folder map, not the active workspace's tree.

    The staging tree can leave the workspace that imported it while still
    linked to a sibling -- ``pending_archives`` is not guarded against folder
    removal. Membership is not what defines the transfer, the path is, so
    the pre-transfer sync has to resolve every staged photo's sidecar even
    when its folder is invisible to the active workspace. Otherwise the
    workspace-scoped folder map inside ``sync._resolve_xmp_paths`` sees no
    entry, joins the filename against an empty directory, and fails every
    photo as "folder not accessible" -- the newly offered "Sync metadata and
    send to NAS" action would then be impossible to complete even though the
    local files still exist.
    """
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    staging = imported["config"]["managed_staging"]["destination"]
    owning = db._ws_id()
    photo_id = imported["result"]["photo_ids"][0]
    db.pending_changes.queue(photo_id, "keyword_add", "Osprey")
    db.commit()

    # Unlink every staged folder from the workspace that imported it. The
    # pending_archives row survives, and so do the files on disk.
    staged_folders = [
        row["id"] for row in db.conn.execute(
            "SELECT id FROM folders WHERE path = ? OR path LIKE ?",
            (staging, os.path.join(staging, "") + "%")).fetchall()
    ]
    assert staged_folders
    for fid in staged_folders:
        db.conn.execute(
            "DELETE FROM workspace_folders WHERE workspace_id = ? AND folder_id = ?",
            (owning, fid))
    db.conn.commit()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert sent["result"]["metadata_synced"] == 1

    sidecars = list((tmp_path / "NAS" / "trip").rglob("*.xmp"))
    assert len(sidecars) == 1, sidecars
    assert "Osprey" in sidecars[0].read_text()
    assert db.pending_changes.count() == 0


def test_pending_archive_sync_first_writes_a_rating_only_sidecar(app_and_db, tmp_path, monkeypatch):
    """A rating with no sidecar yet has no later chance: the file is about to go.

    The ordinary sync job leaves rating-only photos alone rather than
    littering a sidecar beside every rated photo, and can retry once
    something else creates one. Before a NAS transfer there is no retry.
    """
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "rating", "3")
    db.commit()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert sent["status"] == "completed", sent

    sidecars = list((tmp_path / "NAS" / "trip").rglob("*.xmp"))
    assert len(sidecars) == 1, sidecars
    assert re.search(r'Rating="(\d+)"', sidecars[0].read_text()).group(1) == "3"
    assert db.pending_changes.count() == 0


def test_pending_archive_send_leaves_sidecars_alone_without_sync_first(app_and_db, tmp_path, monkeypatch):
    """Plain Send stays a pure transfer; the queued edit survives it."""
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "keyword_add", "Osprey")
    db.commit()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send").get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert "metadata_synced" not in sent["result"]
    assert not list((tmp_path / "NAS" / "trip").rglob("*.xmp"))
    # Still queued, so it can be synced later over the mount.
    assert db.pending_changes.count() == 1


def test_pending_archive_sync_drains_edits_queued_while_it_runs(app_and_db, tmp_path, monkeypatch):
    """An edit made during the sync still has to travel with the transfer."""
    import move
    import sync as sync_mod

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    first, second = imported["result"]["photo_ids"]
    db.pending_changes.queue(first, "keyword_add", "Osprey")
    db.commit()

    real_sync, late = sync_mod.sync_to_xmp, []

    def sync_then_queue_more(worker_db, **kwargs):
        result = real_sync(worker_db, **kwargs)
        # Stands in for the user tagging a photo while "Sending to NAS…" shows.
        if not late:
            late.append(True)
            worker_db.pending_changes.queue(second, "keyword_add", "Kestrel")
            worker_db.commit()
        return result

    monkeypatch.setattr(sync_mod, "sync_to_xmp", sync_then_queue_more)
    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert sent["status"] == "completed", sent

    sidecars = sorted((tmp_path / "NAS" / "trip").rglob("*.xmp"))
    assert len(sidecars) == 2, sidecars
    assert "Kestrel" in "".join(s.read_text() for s in sidecars)
    assert db.pending_changes.count() == 0
    assert sent["result"]["metadata_queued_during_transfer"] == 0


def test_pending_archive_reports_edits_that_missed_the_transfer(app_and_db, tmp_path, monkeypatch):
    """What the drain cannot catch gets said out loud, not swallowed."""
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    first, second = imported["result"]["photo_ids"]
    db.pending_changes.queue(first, "keyword_add", "Osprey")
    db.commit()

    def queue_during_the_move(*a, **kw):
        # Past the last drain, so this edit cannot travel.
        db.pending_changes.queue(second, "keyword_add", "Kestrel")
        db.commit()
        raise FileNotFoundError()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", queue_during_the_move)
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert sent["result"]["metadata_queued_during_transfer"] == 1
    assert "1 edit queued during the transfer" in sent["summary"]
    sync_step = sent["steps"][0]
    assert sync_step["id"] == "sync"
    assert sync_step["status"] == "completed"
    assert sync_step["summary"] == "1 photo"
    assert "1 edit queued during the transfer" in sync_step["error"]


def test_pending_archive_says_so_when_the_residual_recheck_fails(app_and_db, tmp_path, monkeypatch):
    """A failed re-check reports "unknown", never an affirmative zero.

    The re-read runs after the transfer has already succeeded, so a failure
    there is not fatal. But reporting 0 would tell the user that nothing
    missed the transfer -- the one claim this job has just lost the ability
    to make -- while the edits sit in the queue unmentioned.
    """
    import move
    from repositories.sync import SyncRepository

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "keyword_add", "Osprey")
    db.commit()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))

    def recheck_explodes(self, photo_ids):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(
        SyncRepository, "staged_scope_by_photos", recheck_explodes)
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert sent["result"]["metadata_queued_during_transfer"] is None
    assert "Could not re-check the sync queue" in sent["summary"]
    assert "queued during the transfer and still need a sync" not in sent["summary"]


def test_pending_archive_sends_when_a_workspace_declines_to_write_flags(app_and_db, tmp_path, monkeypatch):
    """A flag under sync_flags_to_xmp off is not a failed sync.

    sync_to_xmp reports it as a failure so the ordinary sync job lands in
    history as "failed", but nothing went wrong and the edit was never bound
    for the sidecar. Abandoning the transfer over it would strand the whole
    import on a setting the user chose.
    """
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    db.workspaces.update(db._ws_id(), config_overrides={"sync_flags_to_xmp": False})
    db.commit()
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "flag", "flagged")
    db.commit()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert (tmp_path / "NAS" / "trip" / "keep.jpg").exists()
    # Still queued -- and not miscounted as an edit that missed the transfer.
    assert db.pending_changes.count() == 1
    assert sent["result"]["metadata_queued_during_transfer"] == 0


def test_pending_archive_sync_failure_abandons_the_transfer(app_and_db, tmp_path, monkeypatch):
    """A half-done sync must not send stale sidecars to the NAS anyway."""
    import sync as sync_mod

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "keyword_add", "Osprey")
    db.commit()

    def failing_sync(*a, **kw):
        return {"synced": 0, "failed": 1, "ok": False,
                "failures": [{"photo_id": 1, "error": "folder not accessible: /gone",
                              "reason": "folder not accessible"}],
                "errors": ["folder not accessible (1 photo)"]}

    monkeypatch.setattr(sync_mod, "sync_to_xmp", failing_sync)
    failed = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert failed["status"] == "failed", failed
    # The step that failed says why; the transfer steps never started.
    assert failed["steps"][0]["id"] == "sync"
    assert failed["steps"][0]["status"] == "failed"
    assert "folder not accessible" in failed["steps"][0]["error"]
    assert {step["status"] for step in failed["steps"][1:]} == {"pending"}

    # Nothing moved, and the banner says so and stays retryable.
    assert not (tmp_path / "NAS").exists()
    assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 2
    item = client.get("/api/import/pending-archives").get_json()["items"][0]
    assert item["state"] == "ready"
    assert "folder not accessible" in item["error"]
    assert "without syncing" in item["error"]


def test_pending_archive_preflight_failure_is_not_a_sync_failure(app_and_db, tmp_path, monkeypatch):
    import pending_archives

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    archive_id = imported["config"]["pending_archive_id"]

    def refuse(*args, **kwargs):
        raise ValueError("Transfer preflight refused")

    monkeypatch.setattr(pending_archives, "send_pending_archive", refuse)
    client = app.test_client()
    job = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert job["status"] == "failed"
    steps = {step["id"]: step for step in job["steps"]}
    assert steps["sync"]["status"] == "completed"
    assert steps["check"]["status"] == "failed"
    assert "preflight refused" in steps["check"]["error"]
    assert steps["copy"]["status"] == "pending"
    assert not (tmp_path / "NAS").exists()


@pytest.mark.parametrize("cleanup_warning", [False, True])
def test_pending_archive_post_transfer_failure_stays_visible(app_and_db, tmp_path, monkeypatch, cleanup_warning):
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    archive_id = imported["config"]["pending_archive_id"]
    staging = imported["config"]["managed_staging"]["destination"]
    # Fail only this library's post-transfer bookkeeping, without changing
    # sqlite connections used by pytest/coverage or other threads.
    db.conn.execute("""CREATE TRIGGER refuse_archive_completion
        BEFORE UPDATE OF state ON pending_archives WHEN NEW.state = 'complete'
        BEGIN SELECT RAISE(FAIL, 'Transfer bookkeeping failed'); END""")
    db.conn.commit()

    def no_rsync(*args, **kwargs):
        raise FileNotFoundError()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    if cleanup_warning:
        remove = os.unlink

        def cleanup(path, *args, **kwargs):
            if os.path.realpath(path).startswith(os.path.realpath(staging) + os.sep):
                raise PermissionError("Local cleanup permission denied")
            return remove(path, *args, **kwargs)

        monkeypatch.setattr(move.source_cleanup.os, "unlink", cleanup)
    client = app.test_client()
    job = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send").get_json()["job_id"])
    assert job["status"] == "failed"
    assert all(step["status"] == "completed" for step in job["steps"])
    cleanup = next(step for step in job["steps"] if step["id"] == "cleanup")
    assert "bookkeeping failed" in cleanup["error"]
    if cleanup_warning:
        assert "permission denied" in cleanup["error"]
    assert (tmp_path / "NAS" / "trip" / "keep.jpg").exists()


def test_pending_archive_sync_first_waits_for_a_running_xmp_sync(app_and_db, tmp_path, monkeypatch):
    """Two writers on one sidecar means last-writer-wins, both queues cleared."""
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "keyword_add", "Osprey")
    db.commit()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    # Hold the app-wide lock the ordinary /api/jobs/sync job takes.
    assert app._sync_job_lock.acquire(blocking=False)
    started = client.post(f"/api/import/pending-archives/{archive_id}/send",
                          json={"sync_first": True})
    assert started.status_code == 200, started.get_json()
    try:
        time.sleep(1)
        assert db.pending_changes.count() == 1, "sync ran while the lock was held"
        assert not (tmp_path / "NAS").exists(), "transfer ran ahead of its sync"
    finally:
        app._sync_job_lock.release()
    sent = wait_for_job_via_client(client, started.get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert db.pending_changes.count() == 0


def test_pending_archive_sync_first_cancellable_while_waiting_for_lock(app_and_db, tmp_path, monkeypatch):
    """Stop during the pre-sync wait must release the transfer.

    begin_uncancellable before the lock acquire would ignore cancel and
    shutdown for as long as another workspace's XMP sync held it -- even
    though nothing on disk has been touched yet.
    """
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    db.pending_changes.queue(imported["result"]["photo_ids"][0], "keyword_add", "Osprey")
    db.commit()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    assert app._sync_job_lock.acquire(blocking=False)
    started = client.post(f"/api/import/pending-archives/{archive_id}/send",
                          json={"sync_first": True})
    job_id = started.get_json()["job_id"]
    try:
        time.sleep(0.5)
        assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
        deadline = time.time() + 5
        while time.time() < deadline:
            job = client.get(f"/api/jobs/{job_id}").get_json()
            if job["status"] in ("cancelled", "failed", "completed"):
                break
            time.sleep(0.05)
        assert job["status"] in ("cancelled", "failed"), job
        assert db.pending_changes.count() == 1
        assert not (tmp_path / "NAS").exists()
    finally:
        app._sync_job_lock.release()


def test_pending_archive_send_rejects_a_conflicting_sync_option(app_and_db, tmp_path, monkeypatch):
    """A plain transfer already in flight cannot be upgraded mid-move."""
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    entered, release = threading.Event(), threading.Event()

    def slow_transfer(*a, **kw):
        entered.set()
        assert release.wait(synchronization_timeout(10))
        raise FileNotFoundError()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", slow_transfer)
    first = client.post(f"/api/import/pending-archives/{archive_id}/send")
    assert first.status_code == 200, first.get_json()
    try:
        assert entered.wait(synchronization_timeout(10))
        # Same intent joins the running job, as before.
        assert client.post(
            f"/api/import/pending-archives/{archive_id}/send"
        ).get_json()["job_id"] == first.get_json()["job_id"]
        conflict = client.post(f"/api/import/pending-archives/{archive_id}/send",
                               json={"sync_first": True})
        assert conflict.status_code == 409, conflict.get_json()
        assert "without the metadata sync" in conflict.get_json()["error"]
    finally:
        release.set()
    wait_for_job_via_client(client, first.get_json()["job_id"])


@pytest.mark.parametrize("value", ["false", "true", 1, 0, None, []])
def test_pending_archive_send_rejects_non_boolean_sync_first(app_and_db, tmp_path, monkeypatch, value):
    """"false" is a truthy string; coercing it would write sidecars unasked."""
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    archive_id = imported["config"]["pending_archive_id"]
    response = app.test_client().post(
        f"/api/import/pending-archives/{archive_id}/send", json={"sync_first": value})
    assert response.status_code == 400, response.get_json()
    assert "sync_first must be a boolean" in response.get_json()["error"]


@pytest.mark.parametrize("raw", ["false", "0", "[]", '""', "null", "{oops"])
def test_pending_archive_send_rejects_non_object_bodies(app_and_db, tmp_path, monkeypatch, raw):
    """A falsy, null, or malformed body must not read as a plain send.

    ``get_json(silent=True)`` returns None for a parse failure as well as an
    absent body, and ``or {}`` would swallow the falsy JSON literals -- either
    way the one-way transfer would start for a request that never asked.
    """
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    archive_id = imported["config"]["pending_archive_id"]
    response = app.test_client().post(
        f"/api/import/pending-archives/{archive_id}/send",
        data=raw, content_type="application/json")
    assert response.status_code == 400, response.get_json()
    assert "must be a JSON object" in response.get_json()["error"] or \
        "must be valid JSON" in response.get_json()["error"]


@pytest.mark.parametrize("state", ["pending", "sending"])
def test_pending_archive_missing_transfer_can_be_forgotten(app_and_db, tmp_path, monkeypatch, state):
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    workspace_id = db._ws_id()
    archive_id = imported["config"]["pending_archive_id"]
    staging = imported["config"]["managed_staging"]["destination"]
    url = f"/api/import/pending-archives/{archive_id}/discard"
    photo_ids = [r[0] for r in db.conn.execute("SELECT id FROM photos ORDER BY id")]
    assert client.post(url, json={"confirmed": True}).status_code == 409
    # Simulate externally moved originals; forgetting must preserve those files.
    relocated = tmp_path / "relocated-originals"
    os.rename(staging, relocated)
    db.conn.execute("UPDATE pending_archives SET state = ? WHERE id = ?", (state, archive_id))
    db.conn.commit()
    assert client.get("/api/import/pending-archives").get_json()["items"][0]["source_available"] is False
    assert client.post(url).status_code == 400
    assert client.post(url, json={"confirmed": "true"}).status_code == 400

    release = threading.Event()
    job_id = app._job_runner.start("export", lambda job: release.wait(synchronization_timeout(10)), workspace_id=workspace_id)
    try:
        assert client.post(url, json={"confirmed": True}).status_code == 409
    finally:
        release.set()
        wait_for_job_via_client(client, job_id)

    other = db.create_workspace("Another workspace")
    db.commit()
    assert client.post(f"/api/workspaces/{other}/activate").status_code == 200
    assert client.post(url, json={"confirmed": True}).status_code == 404
    assert client.post(f"/api/workspaces/{workspace_id}/activate").status_code == 200
    assert client.post(url, json={"confirmed": True}).status_code == 200
    assert client.get("/api/import/pending-archives").get_json()["items"] == []
    assert len(list(relocated.glob("*.jpg"))) == 2
    assert [r[0] for r in db.conn.execute("SELECT id FROM photos ORDER BY id")] == photo_ids
    assert client.post(f"/api/workspaces/{other}/activate").status_code == 200
    assert client.delete(f"/api/workspaces/{workspace_id}").status_code == 200
    assert len(list(relocated.glob("*.jpg"))) == 2


def test_pending_archive_failed_send_is_retryable_and_double_click_joins(app_and_db, tmp_path, monkeypatch):
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    archive_id = imported["config"]["pending_archive_id"]
    entered, release = threading.Event(), threading.Event()

    def failed_transfer(*a, **kw):
        entered.set()
        assert release.wait(synchronization_timeout(10))
        return 1, "NAS offline", False

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", failed_transfer)
    first = client.post(f"/api/import/pending-archives/{archive_id}/send")
    assert first.status_code == 200, first.get_json()
    try:
        assert entered.wait(synchronization_timeout(10))
        second = client.post(f"/api/import/pending-archives/{archive_id}/send")
        assert second.get_json()["job_id"] == first.get_json()["job_id"]
        staging = imported["config"]["managed_staging"]["destination"]
        scan = client.post("/api/jobs/scan", json={"root": staging})
        assert scan.status_code == 409, scan.get_json()
        assert "NAS transfer" in scan.get_json()["error"]
        photo_id = imported["result"]["photo_ids"][0]
        deleted = client.post("/api/batch/delete", json={
            "photo_ids": [photo_id], "mode": "disk_permanent", "confirm_permanent": True,
        })
        assert deleted.status_code == 409, deleted.get_json()
        assert "NAS transfer" in deleted.get_json()["error"]
        assert db.conn.execute("SELECT id FROM photos WHERE id = ?", (photo_id,)).fetchone()
        assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 2
    finally:
        release.set()
    failed = wait_for_job_via_client(client, first.get_json()["job_id"])
    assert failed["status"] == "failed", failed
    items = client.get("/api/import/pending-archives").get_json()["items"]
    assert items[0]["state"] == "ready"
    assert "NAS offline" in items[0]["error"]
    assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 2

    def no_rsync(*a, **kw):
        raise FileNotFoundError()

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", no_rsync)
    retried = client.post(f"/api/import/pending-archives/{archive_id}/send")
    sent = wait_for_job_via_client(client, retried.get_json()["job_id"])
    assert sent["status"] == "completed", sent


def test_pending_archive_waits_for_synchronous_delete(app_and_db, tmp_path, monkeypatch):

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    entered, release = threading.Event(), threading.Event()
    responses = []
    delete = catalog_deletion.delete_photos

    def blocking_delete(self, *args, **kwargs):
        entered.set()
        assert release.wait(synchronization_timeout(10))
        return delete(self, *args, **kwargs)

    monkeypatch.setattr(catalog_deletion, "delete_photos", blocking_delete)

    def request_delete():
        with app.test_client() as client:
            responses.append(client.post("/api/batch/delete", json={
                "photo_ids": imported["result"]["photo_ids"], "mode": "vireo",
            }))

    thread = threading.Thread(target=request_delete)
    thread.start()
    try:
        assert entered.wait(synchronization_timeout(10))
        sent = app.test_client().post(f"/api/import/pending-archives/{imported['config']['pending_archive_id']}/send")
        assert sent.status_code == 409, sent.get_json()
    finally:
        release.set()
        thread.join(timeout=synchronization_timeout(10))
    assert responses[0].status_code == 200, responses[0].get_json()
    assert not app._job_runner._reservations.mutations


def test_pending_archive_waits_for_running_work(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    client = app.test_client()
    release = threading.Event()
    job_id = app._job_runner.start("export", lambda job: release.wait(synchronization_timeout(10)), workspace_id=db._ws_id())
    try:
        item = client.get("/api/import/pending-archives").get_json()["items"][0]
        assert item["state"] == "waiting"
        response = client.post(f"/api/import/pending-archives/{imported['config']['pending_archive_id']}/send")
        assert response.status_code == 409
    finally:
        release.set()
        wait_for_job_via_client(client, job_id)


def test_pending_archive_processing_failure_does_not_send(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    _import_for_review(app, db, tmp_path, monkeypatch, process_fails=True)
    items = app.test_client().get("/api/import/pending-archives").get_json()["items"]
    assert items[0]["state"] == "ready"
    assert len(list((tmp_path / "staging").rglob("*.jpg"))) == 2


def test_pending_archive_ssh_uses_saved_destination_after_settings_change(app_and_db, tmp_path, monkeypatch):
    import config
    import move

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch, remote=True)
    config.save({"remote_targets": []})
    calls = []

    def transfer(*args, **kwargs):
        calls.append(kwargs["remote"])
        return {"moved": 2, "errors": []}

    monkeypatch.setattr(move, "move_folder", transfer)
    client = app.test_client()
    response = client.post(f"/api/import/pending-archives/{imported['config']['pending_archive_id']}/send")
    sent = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert sent["status"] == "completed", sent
    assert len(calls) == 1
    assert calls[0]["host"] == "nas"
    assert calls[0]["ssh_dest_base"] == "/volume1/Photography/Raw Files/USA"
    assert calls[0]["mount_dest_base"] == str(tmp_path / "mount" / "Raw Files" / "USA")


def test_after_process_move_requires_after_import(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    local_root = tmp_path / "archive"
    _save_nas_target(tmp_path, local_root=local_root)
    card = _import_card(tmp_path)
    dest = local_root / "sub"

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(dest),
        "after_import": None,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "after_import" in resp.get_json()["error"]


def test_after_process_move_unknown_target(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(tmp_path / "archive"),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nope"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "nope" in resp.get_json()["error"]


def test_after_process_move_target_without_root(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    _save_nas_target(tmp_path)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(tmp_path / "archive"),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "local archive root" in resp.get_json()["error"]


def test_after_process_move_target_without_mount_path(app_and_db, tmp_path):
    """A target with a valid local_archive_root but an empty mount_path is
    unusable for the chain — the move job would reject it, but only after
    the import and processing have finished, stranding photos in the local
    archive. Reject up front."""
    import config as cfg
    local_root = tmp_path / "archive"
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": "",
        "local_archive_root": str(local_root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(local_root),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "mount path" in resp.get_json()["error"]


def test_after_process_move_target_with_relative_mount_path(
        app_and_db, tmp_path):
    """A relative mount_path would be resolved against the server's CWD by
    later realpath calls — that's non-deterministic and never what the user
    intended. Reject up front so the chain doesn't accept a target it can't
    actually deliver to."""
    import config as cfg
    local_root = tmp_path / "archive"
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": "NAS",
        "local_archive_root": str(local_root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(local_root),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount path" in err and "absolute" in err


def test_after_process_move_destination_outside_root(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    local_root = tmp_path / "archive"
    _save_nas_target(tmp_path, local_root=local_root)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(tmp_path / "elsewhere"),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "archive root" in resp.get_json()["error"]


def test_after_process_move_rejects_destination_under_mount(app_and_db, tmp_path, stub_move):
    """A local_archive_root broader than mount_path can contain the mount:
    a destination under the mount would land the import directly on the NAS
    and the chained move would re-copy it under remote_path/<mount leaf>/…,
    nesting duplicates. Reject it; a sibling inside the root stays legal."""
    import config as cfg
    root = tmp_path / "Photos"
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(root / "NAS"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    quick_look_id = _process_id(db := app_and_db[1], "Quick look")
    client = app_and_db[0].test_client()

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root / "NAS" / "staging"),
        "after_import": quick_look_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "mount" in resp.get_json()["error"]

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root / "staging"),
        "after_import": quick_look_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    for mid in process_job["result"].get("move_job_ids", []):
        wait_for_job_via_client(client, mid)


def test_after_process_move_rejects_template_landing_under_mount(
    app_and_db, tmp_path, stub_move,
):
    """The destination-vs-mount guard only inspects the base destination, but
    ``run_import_job`` joins the rendered ``folder_template`` underneath it.
    A template whose static prefix (everything before the first strftime
    directive) is already at or inside the target's NAS mount lands every
    render on the NAS — the chained move then treats "<mount leaf>/…" as
    an archive-relative subpath and re-copies it under remote_path. Reject
    up front; a sibling-in-root template stays legal."""
    import config as cfg
    root = tmp_path / "Photos"
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(root / "NAS"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    quick_look_id = _process_id(db := app_and_db[1], "Quick look")
    client = app_and_db[0].test_client()

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "NAS/%Y",
        "after_import": quick_look_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount" in err
    assert "NAS" in err

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "shoots/%Y",
        "after_import": quick_look_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    for mid in process_job["result"].get("move_job_ids", []):
        wait_for_job_via_client(client, mid)


def test_after_process_move_rejects_strftime_template_landing_under_mount(
    app_and_db, tmp_path, stub_move,
):
    """The static-prefix guard stops at the first ``%``-bearing component, so
    a template like the default ``%Y/%Y-%m-%d`` slips past it even when a
    render of ``%Y`` matches the mount leaf (e.g. mount=<root>/2026): the
    import would land on the NAS and the chained move would re-copy it under
    remote_path/2026/…. Treat strftime tokens as wildcards that could produce
    whatever the mount has at that depth and reject up front. A template with
    a literal component at the mount depth that can't match the mount leaf,
    or a template shallower than the mount, stays legal — no render can
    reach the mount."""
    import config as cfg
    root = tmp_path / "Photos"
    # Mount lives at <root>/2026 — a strftime-only template can slip past
    # the leading-static-prefix check but every %Y render lands on it.
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(root / "2026"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db := app_and_db[1], "Cull-ready")
    client = app_and_db[0].test_client()

    # Default dated template: %Y renders to "2026", matching the mount leaf.
    # Every 2026 render would land directly on the NAS mount.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "%Y/%Y-%m-%d",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount" in err
    assert "2026" in err

    # Deeper mount plus a template whose components can all match every
    # depth of the mount rel to destination — reject.
    target["mount_path"] = str(root / "2026" / "07")
    current["remote_targets"] = [target]
    cfg.save(current)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "%Y/%m/%d",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()

    # Deeper mount with a template that has a literal at the mount-depth
    # position that can't match the mount leaf — no render can reach the
    # mount, so the request is legal.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "%Y/fixed-name",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()

    # Template shallower than the mount, but every template component can
    # match the corresponding mount component at that depth: the render
    # WRAPS the mount (import folder ends up as an ancestor of the mount).
    # Example: mount=<root>/2026/07, template=%Y renders to <root>/2026,
    # which contains the mount — the chained move computes the NAS-side
    # destination as ``mount_path/2026`` = ``<root>/2026/07/2026``, INSIDE
    # the source ``<root>/2026``, and ``move_folder`` rejects mid-run
    # after the import and processing have already completed. Reject the
    # combination up front.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount" in err

    # Template shallower than the mount whose first component CAN'T match
    # the mount's first component — the render lands elsewhere entirely,
    # neither on nor around the mount. Legal.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "shoots",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()


@pytest.mark.parametrize('mount_parts, folder_template, expected_status', [
    pytest.param(('NAS',), '%Y/%Y-%m-%d', 200, id='year-cannot-render-letter-mount'),
    pytest.param(('NAS', 'shoots'), '%Y/%m/%d', 200, id='digits-cannot-render-deeper-letter-mount'),
    pytest.param(('shoots', 'mixed'), 'shoots/%d', 200, id='day-cannot-render-mixed-letter-leaf'),
    pytest.param(('NAS',), '%B/%Y', 400, id='locale-month-remains-conservative-wildcard'),
])
def test_after_process_move_accepts_digit_template_against_letter_mount_leaf(
    app_and_db, tmp_path, stub_move, mount_parts, folder_template, expected_status,
):
    """Validate each template against an isolated mount configuration.

    Digit-only directives cannot render letter-only mount components, while
    locale-dependent month names retain the conservative overlap rejection.
    Separate fixtures prevent earlier accepted imports from changing files or
    settings while the next configuration's admission checks are running.
    """
    import config as cfg

    root = tmp_path / 'Photos'
    target = {
        'id': 'nas1', 'name': 'NAS', 'host': 'nas.local',
        'user': 'julius', 'remote_path': '/volume1/Photos',
        'mount_path': str(root.joinpath(*mount_parts)),
        'local_archive_root': str(root),
    }
    current = cfg.load()
    current['remote_targets'] = [target]
    cfg.save(current)
    app, db = app_and_db
    cull_ready_id = _process_id(db, 'Cull-ready')
    response = app.test_client().post('/api/jobs/import-photos', json={
        'sources': [_import_card(tmp_path)],
        'destination': str(root),
        'folder_template': folder_template,
        'after_import': cull_ready_id,
        'after_process_move': {'remote_target_id': 'nas1'},
    })
    assert response.status_code == expected_status, response.get_json()
    if expected_status == 400:
        assert 'folder_template can render' in response.get_json()['error']


def test_after_process_move_rejects_separator_rendering_strftime_template(
    app_and_db, tmp_path, stub_move,
):
    """Some strftime directives render path separators — the POSIX ``%D``
    always renders ``MM/DD/YY``, and ``%x`` does the same on common
    locales. Those tokens survive the raw ``os.sep`` split as a single
    component but expand to multiple path components at import time. A
    template like ``%D`` with a mount at ``<root>/07/20`` slips a
    per-component length check even though every render lands on the
    NAS. Locks in that the mount-tree guard (whether via wildcard
    treatment or an explicit probe render) rejects this case up front."""
    import datetime as _dt

    # Skip on hosts whose libc doesn't implement %D (e.g. some non-glibc
    # setups) — the raw compare would then be identity to "%D", not a
    # slash-bearing render, and the case never triggers.
    if "/" not in _dt.datetime(2000, 1, 2).strftime("%D"):
        pytest.skip("%D does not render slashes on this host's libc")

    import config as cfg
    root = tmp_path / "Photos"
    # Mount lives at <root>/01/02 — deeper than the raw single-component
    # split of "%D" but overlapping its rendered MM/DD prefix.
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(root / "01" / "02"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db := app_and_db[1], "Cull-ready")
    client = app_and_db[0].test_client()

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "%D",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount" in err

    # A template with a literal first component that can't match the
    # mount's outer ancestor stays legal — no render of ``shoots/%Y``
    # can reach or wrap ``<root>/01/02``.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "shoots/%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()


def test_after_process_move_rejects_dot_prefixed_template_landing_under_mount(
    app_and_db, tmp_path, stub_move,
):
    """The mount-check guard splits the template's components; without
    normalization, a leading ``.`` stays as its own component and misaligns
    with the mount's leaf. But the import path normalizes ``./NAS/%Y``
    under ``destination`` into ``destination/NAS/2026`` — landing on the
    mount and letting the chained move duplicate under remote_path. The
    guard must normalize dot components the same way the import does."""
    import config as cfg
    root = tmp_path / "Photos"
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(root / "NAS"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db := app_and_db[1], "Cull-ready")
    client = app_and_db[0].test_client()

    # Leading ``./`` in the template renders to the same import path as
    # "NAS/%Y" (which the earlier test already rejects). Must reject too.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "./NAS/%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount" in err
    assert "NAS" in err

    # Interior ``/./`` components should collapse too — the render lands on
    # the mount just the same.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "NAS/./%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()

    # After the leading dot is dropped, the template's mount-depth component
    # is a literal that doesn't match the mount leaf — stays legal.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "./shoots/%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()


def test_after_process_move_rejects_case_alias_template_landing_under_mount(
    app_and_db, tmp_path, stub_move,
):
    """On a case-insensitive volume (default macOS APFS), a template whose
    component differs only by case from the mount leaf still resolves onto
    the mount because the filesystem treats the names as the same directory.
    A byte-wise ``os.path.normcase`` compare is a no-op on POSIX and would
    let ``nas/%Y`` slip past when the mount leaf is ``NAS`` — the import
    would land straight on the NAS mount and the chained move would then
    re-copy the on-mount files under ``remote_path/nas/…``. The guard must
    fold case via the filesystem itself (``os.path.samefile`` /
    ``_path_equal_or_descends``)."""
    probe = tmp_path / "CaseProbe"
    probe.mkdir()
    if not (tmp_path / "caseprobe").exists():
        pytest.skip("requires a case-insensitive filesystem")

    import config as cfg
    root = tmp_path / "Photos"
    (root / "NAS").mkdir(parents=True)
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(root / "NAS"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db := app_and_db[1], "Cull-ready")
    client = app_and_db[0].test_client()

    # Template component differs only in case from the mount leaf. On the
    # case-insensitive volume the render lands directly on the NAS mount.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "nas/%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount" in err
    assert "NAS" in err

    # A literal component that cannot alias the mount leaf stays legal.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "shoots/%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()


def test_after_process_move_rejects_template_wrapping_mount(
    app_and_db, tmp_path, stub_move,
):
    """The mount-depth gate accepted templates that render SHALLOWER than
    the mount, on the theory that a render ending above the mount can't
    land ON it. But when the shallower render's components all match the
    mount's corresponding components (literal-equal or ``%``-bearing), the
    render ends up as an ANCESTOR of the mount — the mount ends up inside
    the import source tree. The chained move then computes the NAS-side
    destination as ``mount_path/<rel>`` where ``<rel>`` is the import
    folder's path relative to the archive root. That destination sits
    strictly INSIDE the source folder (mount is under the source), and
    ``move_folder`` refuses it as a destination-inside-source mid-run —
    after the import and processing have already completed. Reject the
    combination up front."""
    import config as cfg
    root = tmp_path / "Photos"
    # local_archive_root broader than mount_path: mount nested TWO levels
    # deeper than what the template renders.
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(root / "2026" / "07"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db := app_and_db[1], "Cull-ready")
    client = app_and_db[0].test_client()

    # ``%Y`` renders to ``2026`` — the import folder becomes ``<root>/2026``
    # and the mount ``<root>/2026/07`` sits INSIDE it. Chained move would
    # target ``<root>/2026/07/2026`` (inside source) — reject up front.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    err = resp.get_json()["error"]
    assert "mount" in err
    assert "2026" in err

    # Literal shallower template that matches the mount's first component
    # exactly wraps the mount too — reject.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "2026",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()

    # Shallower template whose literal can't match the mount's first
    # component — the render lands elsewhere, not on or around the mount.
    # Legal.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(root),
        "folder_template": "shoots/%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()


def test_after_process_move_rejects_empty_template_wrapping_mount(
    app_and_db, tmp_path, stub_move,
):
    """When the destination is a SUBFOLDER of local_archive_root that
    contains the target's mount, a folder_template that renders empty
    (``""`` or ``"."``) leaves the import at the destination itself. The
    mount then sits INSIDE the import source tree, and the chained move
    computes the NAS-side destination as ``mount_path/<rel(dest, root)>``
    — which is inside the source — so ``move_folder`` rejects it as
    destination-inside-source only after the import and processing have
    already run. Reject up front. The earlier template-vs-mount guard
    accepted this because it required ``template_components`` to be
    non-empty; the fix lets that check run with an empty template
    (candidate = the destination itself)."""
    import config as cfg
    root = tmp_path / "Photos"
    shoot = root / "Shoot"
    # local_archive_root broader than the destination; the mount sits
    # INSIDE the destination the user picked.
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos",
        "mount_path": str(shoot / "NAS"),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(app_and_db[1], "Cull-ready")
    client = app_and_db[0].test_client()

    # Empty and "." both render to ".", so the import lands at
    # ``<shoot>`` and the mount ``<shoot>/NAS`` sits inside the source.
    for template in ("", "."):
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(shoot),
            "folder_template": template,
            "after_import": cull_ready_id,
            "after_process_move": {"remote_target_id": "nas1"},
        })
        assert resp.status_code == 400, (template, resp.get_json())
        err = resp.get_json()["error"]
        # Explains that the destination itself would wrap the mount, so
        # the user sees WHY at request time — not later, silently.
        assert "NAS mount" in err
        assert "NAS" in err

    # A non-empty template that steers away from the mount is legal:
    # the import lands in ``<shoot>/shoots/2026`` and the mount stays
    # a sibling below ``<shoot>``.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(shoot),
        "folder_template": "shoots/%Y",
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()


def test_after_process_move_non_string_target_id(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    local_root = tmp_path / "archive"
    _save_nas_target(tmp_path, local_root=local_root)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(local_root / "sub"),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": 123},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "must be a string" in resp.get_json()["error"]


def test_after_process_move_rejected_for_remote_destination(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    _save_nas_target(tmp_path, local_root=tmp_path / "archive")
    card = _import_card(tmp_path)

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "remote_target_id": "nas1",
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "local archive destination" in resp.get_json()["error"]


def test_import_in_place_rejects_after_process_move(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    _save_nas_target(tmp_path, local_root=tmp_path / "archive")
    card = _import_card(tmp_path)

    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [card],
        "after_import": None,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "import-in-place" in resp.get_json()["error"]


def test_after_process_move_rejects_root_destination_empty_template(
        app_and_db, tmp_path):
    """Root-level import with a rel-`.` folder template lands photos on the
    local_archive_root itself. The chained move skips the root deliberately —
    accepting the request would silently move nothing. Reject up front."""
    app, db = app_and_db
    client = app.test_client()
    local_root = tmp_path / "archive"
    local_root.mkdir()
    _save_nas_target(tmp_path, local_root=local_root)
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")

    for template in ("", ".", "   "):
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(local_root),
            "folder_template": template,
            "after_import": cull_ready_id,
            "after_process_move": {"remote_target_id": "nas1"},
        })
        assert resp.status_code == 400, (template, resp.get_json())
        err = resp.get_json()["error"]
        assert "local archive root" in err
        assert "folder_template" in err


def test_after_process_move_allows_root_destination_with_dated_template(
        app_and_db, tmp_path, stub_move):
    """Destination == local_archive_root is fine when the folder template
    resolves to a real subfolder — only the empty/dot case fails silently."""
    app, db = app_and_db
    client = app.test_client()
    local_root = tmp_path / "archive"
    local_root.mkdir()
    _save_nas_target(tmp_path, local_root=local_root)
    card = _import_card(tmp_path)
    quick_look_id = _process_id(db, "Quick look")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(local_root),
        "after_import": quick_look_id,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    # The accepted request starts a real import → process → move chain.
    # Drain it (with move_folder stubbed) before the test ends, or the
    # lingering move job's thread outlives this test and calls a LATER
    # test's monkeypatched move_folder — polluting that test's stub with
    # this test's destinations.
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert import_job["status"] == "completed", import_job
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    for mid in process_job["result"].get("move_job_ids", []):
        wait_for_job_via_client(client, mid)


def test_after_process_move_failure_does_not_create_workspace(
        app_and_db, tmp_path):
    """new_workspace_name + an invalid after_process_move must leave no
    orphan workspace behind: preflight the move before creating it."""
    app, db = app_and_db
    client = app.test_client()
    _save_nas_target(tmp_path, local_root=tmp_path / "archive")
    card = _import_card(tmp_path)
    cull_ready_id = _process_id(db, "Cull-ready")
    before = {w["id"] for w in db.workspaces.list_all()}
    old_ws = db._active_workspace_id

    # Destination outside the target's local_archive_root — validated by
    # _validate_after_process_move; must fail before workspace creation.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(tmp_path / "elsewhere"),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nas1"},
        "new_workspace_name": "Should Not Exist",
    })
    assert resp.status_code == 400, resp.get_json()

    after = {w["id"] for w in db.workspaces.list_all()}
    assert after == before, (
        "workspace was created before after_process_move validation ran")
    assert db._active_workspace_id == old_ws
    names = {w["name"] for w in db.workspaces.list_all()}
    assert "Should Not Exist" not in names


@pytest.fixture
def stub_move(monkeypatch):
    """Stub the move machinery so chain tests exercise the chain, not rsync.

    ``move.move_folder`` is imported inside the move job's work closure
    (``from move import move_folder``), so patching the module attribute
    intercepts it. The bin resolvers must return something truthy or the
    enqueue helper refuses before ever reaching the stub.
    """
    import move as move_mod
    calls = []

    def fake_move_folder(db, folder_id, destination, progress_cb=None,
                         developed_dir="", merge=False, remote=None,
                         destination_name="", allow_tracked_merge=False,
                         **_kwargs):
        calls.append({"folder_id": folder_id, "destination": destination,
                      "merge": merge, "remote": remote,
                      "allow_tracked_merge": allow_tracked_merge})
        return {"moved": 1, "errors": []}

    monkeypatch.setattr(move_mod, "move_folder", fake_move_folder)
    monkeypatch.setattr(move_mod, "resolve_rsync_bin", lambda v: "/usr/bin/rsync")
    # Routes resolve ssh through ``move``; ``build_remote_move_spec``
    # resolves it again inside ``move.remote``.
    for module in (move_mod, move_mod.remote):
        monkeypatch.setattr(module, "resolve_ssh_bin", lambda v: "/usr/bin/ssh")
    return calls


def _run_chained_import(client, tmp_path, process_id):
    card = _import_card(tmp_path)
    dest = str(tmp_path / "archive")
    _save_nas_target(tmp_path, local_root=dest)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": dest,
        "after_import": process_id, "trust_likely_duplicates": True,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    return wait_for_job_via_client(client, resp.get_json()["job_id"])


def test_chain_happy_path_enqueues_moves(app_and_db, tmp_path, stub_move):
    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")
    import_job = _run_chained_import(client, tmp_path, quick_look_id)
    assert import_job["status"] == "completed"
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    move_ids = process_job["result"]["move_job_ids"]
    assert move_ids
    for mid in move_ids:
        mj = wait_for_job_via_client(client, mid)
        assert mj["status"] == "completed", mj
        assert mj["parent_job_id"] == import_job["result"]["process_job_id"]
        assert mj["origin"] == "user"
    # merge + allow_tracked_merge: re-importing into an existing shoot
    # folder chains a move onto the tracked NAS copy of that folder — the
    # chain must opt into move_folder's exact-overlap reconciliation or the
    # repeat-import flow refuses and strands the new photos locally.
    assert all(c["merge"] is True and c["allow_tracked_merge"] is True
               and c["remote"] is not None
               for c in stub_move)
    # The move must aim at the target's mount view of the archive layout:
    # destination is mount_path + the PARENT of the archive-relative
    # subpath — move_folder re-appends the folder's own leaf name when it
    # lands the folder inside that destination.
    mount = str(tmp_path / "mnt")
    assert all(c["destination"].startswith(mount) for c in stub_move)
    # The import result card announces the planned move up front.
    planned = import_job["result"]["after_process_move_planned"]
    assert planned["target_name"] == "NAS"
    assert isinstance(planned["folders"], list) and planned["folders"]
    for entry in planned["folders"]:
        assert set(entry) == {"folder_id", "subpath"}
    # The handoff shows in the process job's step tree — the only surface a
    # stepped job renders.
    step = next(s for s in process_job["steps"] if s["id"] == "after-move")
    assert step["status"] == "completed"
    assert step["error_count"] == 0
    assert "started" in step["summary"] and "NAS" in step["summary"]


def test_chain_moves_even_when_process_raises(app_and_db, tmp_path, stub_move, monkeypatch):
    import pipeline_job

    def boom(*a, **k):
        raise RuntimeError("model resolution failed")

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", boom)
    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")
    import_job = _run_chained_import(client, tmp_path, quick_look_id)
    assert import_job["status"] == "completed"
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    assert process_job["status"] == "failed", process_job
    # result is None on the raise path, so move_job_ids exists nowhere — the
    # moves are only observable through the stub, and they run asynchronously
    # on their own job threads. Poll with a deadline instead of asserting
    # immediately.
    deadline = time.time() + 10
    while not stub_move and time.time() < deadline:
        time.sleep(0.05)
    assert stub_move, "chained move never fired after process failure"
    # Let the move jobs reach a terminal state before the test ends so
    # their worker threads don't race fixture teardown.
    jobs = client.get("/api/jobs").get_json()
    move_job_ids = [j["id"] for j in jobs["active"] + jobs["history"]
                    if j.get("type") == "move-folder"]
    assert move_job_ids
    for mid in move_job_ids:
        wait_for_job_via_client(client, mid)


def test_chain_moves_when_process_preblocked_on_missing_labels(
        app_and_db, tmp_path, stub_move, monkeypatch):
    """Missing species labels pre-block the process job (no pipeline job is
    enqueued), so the pipeline-side ``finally`` hook that normally fires the
    NAS move never runs. But the user accepted a chain that ends on the NAS —
    the import hook must fire the move itself so the "photos end on the NAS"
    invariant holds identically to the runtime-failure case, and the outcome
    is visible on the import job."""
    import classify_job
    import models

    # Pretend a classifier is downloaded (a test env has no models by
    # default; without an active model _enqueue_process_job skips the
    # label-check entirely and never hits the pre-block path).
    monkeypatch.setattr(models, "get_active_model", lambda: {
        "id": "bioclip-2", "name": "BioCLIP-2", "downloaded": True,
        "model_type": "bioclip", "model_str": "hf-hub:imageomics/bioclip-2",
        "weights_path": str(tmp_path / "bioclip-2"),
    })

    def boom(*a, **k):
        raise RuntimeError("no species list configured")

    monkeypatch.setattr(classify_job, "_load_labels", boom)

    app, db = app_and_db
    client = app.test_client()
    cull_ready_id = next(p["id"] for p in db.processes.list_all()
                         if p["name"] == "Cull-ready")
    import_job = _run_chained_import(client, tmp_path, cull_ready_id)
    assert import_job["status"] == "completed"
    # The pre-block message reaches the user unchanged — it tells them what
    # to fix (download labels) — and no process job was ever created.
    assert "process_job_id" not in import_job["result"]
    assert "species list" in import_job["result"]["after_import_skipped"]
    # But the promised move fired anyway: photos still end on the NAS.
    move_ids = import_job["result"]["move_job_ids"]
    assert move_ids
    for mid in move_ids:
        mj = wait_for_job_via_client(client, mid)
        assert mj["status"] == "completed", mj
        assert mj["parent_job_id"] == import_job["id"]
    # move_folder was actually called (via the stub) — the chain didn't
    # just enqueue placeholder jobs.
    assert stub_move
    assert all(c["merge"] is True and c["allow_tracked_merge"] is True
               and c["remote"] is not None
               for c in stub_move)
    # Stepped jobs render only their step tree, so the move outcome MUST
    # land there — otherwise the import job looks clean while a chain
    # branch just ran off it.
    step = next(s for s in import_job["steps"] if s["id"] == "after-move")
    assert step["status"] == "completed"
    assert "started" in step["summary"] and "NAS" in step["summary"]


def test_chain_skips_move_on_cancelled_process(app_and_db, tmp_path, stub_move, monkeypatch):
    import pipeline_job
    monkeypatch.setattr(pipeline_job, "run_pipeline_job",
                        lambda *a, **k: {"cancelled": True, "stages": {}})
    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")
    import_job = _run_chained_import(client, tmp_path, quick_look_id)
    assert import_job["status"] == "completed"
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    # Deterministic: the moves enqueue synchronously in the process job's
    # ``finally``, before its terminal status is set — so once the wait
    # above returned, a wrongly-enqueued move job would already be listed.
    jobs = client.get("/api/jobs").get_json()
    assert not [j for j in jobs["active"] + jobs["history"]
                if j.get("type") == "move-folder"]
    # Grace period so a wrongly-enqueued move job's worker thread would
    # also have had time to invoke the stub before the assertion.
    time.sleep(0.5)
    assert stub_move == [], stub_move
    assert process_job["result"]["after_move_skipped"] == "process cancelled"


def test_chain_root_level_import_reports_honest_skip(app_and_db, tmp_path, stub_move):
    """Photos cataloged ON the archive root itself get an honest chain report.

    The request-time guard rejects the obvious empty/"." templates, but it
    cannot see every template that renders to the root at runtime ("./."
    normalizes to the destination; a strftime directive can render empty for
    some locales/timestamps). When that happens, the plan on the import card
    and the process job's skip reason must both say the photos stay local —
    not a bare "no folders to move"."""
    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")
    card = _import_card(tmp_path)
    dest = str(tmp_path / "archive")
    _save_nas_target(tmp_path, local_root=dest)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": dest,
        "folder_template": "./.",
        "after_import": quick_look_id, "trust_likely_duplicates": True,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert import_job["status"] == "completed", import_job
    planned = import_job["result"]["after_process_move_planned"]
    assert planned["folders"] == []
    assert "archive root" in planned["note"]
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    assert "archive root" in process_job["result"]["after_move_skipped"]
    assert "move_job_ids" not in process_job["result"]
    assert stub_move == []
    # The honest reason also reaches the step tree as a warning.
    step = next(s for s in process_job["steps"] if s["id"] == "after-move")
    assert step["status"] == "completed"
    assert step["error_count"] == 1
    assert "archive root" in step["error"]


def test_after_process_move_bad_target_does_not_strand_new_workspace(
        app_and_db, tmp_path):
    """An invalid after_process_move must be rejected BEFORE
    _prepare_import_workspace creates the requested workspace — otherwise
    the 400 leaves an empty stray workspace behind."""
    app, db = app_and_db
    client = app.test_client()
    before = client.get("/api/workspaces").get_json()
    active_before = client.get("/api/workspaces/active").get_json()
    cull_ready_id = _process_id(db, "Cull-ready")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": cull_ready_id,
        "after_process_move": {"remote_target_id": "nope"},
        "new_workspace_name": "Stranded",
    })
    assert resp.status_code == 400, resp.get_json()
    assert "nope" in resp.get_json()["error"]
    assert client.get("/api/workspaces").get_json() == before
    assert client.get("/api/workspaces/active").get_json() == active_before

    # Same guarantee for the explicit after_import-null pairing error.
    local_root = tmp_path / "archive"
    _save_nas_target(tmp_path, local_root=local_root)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(local_root / "sub"),
        "after_import": None,
        "after_process_move": {"remote_target_id": "nas1"},
        "new_workspace_name": "Stranded",
    })
    assert resp.status_code == 400, resp.get_json()
    assert "after_import" in resp.get_json()["error"]
    assert client.get("/api/workspaces").get_json() == before
    assert client.get("/api/workspaces/active").get_json() == active_before


def test_chain_accepts_case_alias_destination(app_and_db, tmp_path, stub_move):
    """On a case-insensitive volume, a destination typed with different
    casing than the saved local_archive_root is the same directory: the
    request must be accepted AND the chain must still find the imported
    folders inside the (respelled) root instead of skipping them all as
    outside_root."""
    probe = tmp_path / "CaseProbe"
    probe.mkdir()
    if not (tmp_path / "caseprobe").exists():
        pytest.skip("requires a case-insensitive filesystem")

    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")
    card = _import_card(tmp_path)
    local_root = tmp_path / "Archive"
    local_root.mkdir()
    _save_nas_target(tmp_path, local_root=local_root)
    # Case alias of the saved root.
    alias_dest = str(tmp_path / "archive" / "sub")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": alias_dest,
        "after_import": quick_look_id, "trust_likely_duplicates": True,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert import_job["status"] == "completed", import_job
    planned = import_job["result"]["after_process_move_planned"]
    assert planned["folders"], planned
    assert all(e["subpath"].startswith("sub") for e in planned["folders"])
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    move_ids = process_job["result"].get("move_job_ids")
    assert move_ids, process_job["result"]
    for mid in move_ids:
        wait_for_job_via_client(client, mid)
    assert stub_move


def test_chain_move_enqueue_failure_surfaces_as_step(app_and_db, tmp_path, monkeypatch):
    """Processing succeeds but the chained move cannot even be enqueued (no
    usable rsync here). Stepped pipeline jobs render only the step tree, so
    the failure must appear there — not just in result.after_move_errors."""
    import move as move_mod
    monkeypatch.setattr(move_mod, "resolve_rsync_bin", lambda v: None)
    monkeypatch.setattr(move_mod, "resolve_ssh_bin", lambda v: "/usr/bin/ssh")

    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")
    import_job = _run_chained_import(client, tmp_path, quick_look_id)
    assert import_job["status"] == "completed"
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    assert process_job["status"] == "completed", process_job
    assert process_job["result"]["after_move_errors"]
    assert "move_job_ids" not in process_job["result"]
    step = next(s for s in process_job["steps"] if s["id"] == "after-move")
    assert step["status"] == "failed"
    assert step["error_count"] == 1
    assert "rsync" in step["error"]


def test_chain_cancel_while_waiting_for_serialize_lock(app_and_db, tmp_path, monkeypatch):
    """A chained move blocked on the batch serialization lock honors Cancel
    at the wait boundary instead of running the transfer anyway."""
    import move as move_mod

    release = threading.Event()
    calls = []

    def fake_move_folder(db, folder_id, destination, progress_cb=None,
                         developed_dir="", merge=False, remote=None,
                         destination_name="", allow_tracked_merge=False,
                         **_kwargs):
        first = not calls
        calls.append(folder_id)
        if first:
            # Hold the chain lock until the test releases us, pinning the
            # other move job in its lock-wait loop.
            assert release.wait(timeout=synchronization_timeout(30)), "test never released the holder"
        return {"moved": 1, "errors": []}

    monkeypatch.setattr(move_mod, "move_folder", fake_move_folder)
    monkeypatch.setattr(move_mod, "resolve_rsync_bin", lambda v: "/usr/bin/rsync")
    # Routes resolve ssh through ``move``; ``build_remote_move_spec``
    # resolves it again inside ``move.remote``.
    for module in (move_mod, move_mod.remote):
        monkeypatch.setattr(module, "resolve_ssh_bin", lambda v: "/usr/bin/ssh")

    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")

    # Two photos whose (mtime-derived) dates differ land in two archive
    # folders, producing two chained move jobs that share the batch lock.
    card = _import_card(tmp_path, ("DSC_0001.jpg", "DSC_0002.jpg"))
    Image.new("RGB", (16, 16), "blue").save(os.path.join(card, "DSC_0002.jpg"))
    os.utime(os.path.join(card, "DSC_0001.jpg"), (1577880000, 1577880000))
    os.utime(os.path.join(card, "DSC_0002.jpg"), (1609502400, 1609502400))
    dest = str(tmp_path / "archive")
    _save_nas_target(tmp_path, local_root=dest)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": dest,
        "after_import": quick_look_id, "trust_likely_duplicates": True,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert import_job["status"] == "completed"
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    move_ids = process_job["result"]["move_job_ids"]
    assert len(move_ids) == 2, process_job["result"]

    try:
        # Wait until one job holds the lock inside the stub; the other is
        # then pinned in the waiting loop.
        deadline = time.time() + 10
        while not calls and time.time() < deadline:
            time.sleep(0.05)
        assert len(calls) == 1, calls
        waiting = [mid for mid in move_ids
                   if _job_config(client, mid)["folder_id"] != calls[0]]
        assert len(waiting) == 1
        resp = client.post(f"/api/jobs/{waiting[0]}/cancel")
        assert resp.status_code == 200, resp.get_json()
        cancelled = wait_for_job_via_client(client, waiting[0])
    finally:
        release.set()

    assert cancelled["status"] == "cancelled", cancelled
    assert cancelled["result"]["summary"] == "Cancelled before transfer started"
    holder = next(mid for mid in move_ids if mid != waiting[0])
    held = wait_for_job_via_client(client, holder)
    assert held["status"] == "completed", held
    # The cancelled job never ran its transfer.
    assert len(calls) == 1, calls


def test_chain_cancel_landing_between_lock_release_and_post_check(
        app_and_db, tmp_path, monkeypatch):
    """Codex race: cancel arrives during ``acquire(timeout=0.5)`` and the
    holder releases the lock in that same interval. ``acquire`` returns
    True and the wait loop exits WITHOUT hitting its in-loop
    ``is_cancelled`` check — so the transfer would start regardless
    without a cancel check taken with the lock now held. The test forces
    the ordering by cancelling the waiter first and only then letting the
    holder return, which releases the lock and makes the waiter's next
    ``acquire`` succeed."""
    import move as move_mod

    release_holder = threading.Event()
    holder_running = threading.Event()
    calls = []

    def fake_move_folder(db, folder_id, destination, progress_cb=None,
                         developed_dir="", merge=False, remote=None,
                         destination_name="", allow_tracked_merge=False,
                         **_kwargs):
        calls.append(folder_id)
        if len(calls) == 1:
            holder_running.set()
            assert release_holder.wait(timeout=synchronization_timeout(30)), (
                "test never released the holder")
        return {"moved": 1, "errors": []}

    monkeypatch.setattr(move_mod, "move_folder", fake_move_folder)
    monkeypatch.setattr(move_mod, "resolve_rsync_bin", lambda v: "/usr/bin/rsync")
    # Routes resolve ssh through ``move``; ``build_remote_move_spec``
    # resolves it again inside ``move.remote``.
    for module in (move_mod, move_mod.remote):
        monkeypatch.setattr(module, "resolve_ssh_bin", lambda v: "/usr/bin/ssh")

    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")

    card = _import_card(tmp_path, ("DSC_0001.jpg", "DSC_0002.jpg"))
    Image.new("RGB", (16, 16), "blue").save(os.path.join(card, "DSC_0002.jpg"))
    os.utime(os.path.join(card, "DSC_0001.jpg"), (1577880000, 1577880000))
    os.utime(os.path.join(card, "DSC_0002.jpg"), (1609502400, 1609502400))
    dest = str(tmp_path / "archive")
    _save_nas_target(tmp_path, local_root=dest)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": dest,
        "after_import": quick_look_id, "trust_likely_duplicates": True,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert import_job["status"] == "completed"
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    move_ids = process_job["result"]["move_job_ids"]
    assert len(move_ids) == 2, process_job["result"]

    try:
        assert holder_running.wait(timeout=synchronization_timeout(10)), (
            "holder never entered fake_move_folder")
        assert len(calls) == 1, calls
        waiting = [mid for mid in move_ids
                   if _job_config(client, mid)["folder_id"] != calls[0]]
        assert len(waiting) == 1
        # Cancel the waiter BEFORE releasing the holder. The waiter is
        # blocked in ``acquire(timeout=0.5)``; once we release the
        # holder its acquire returns True, the loop exits, and the
        # cancel here is only caught by the post-acquire check with the
        # lock in hand.
        resp = client.post(f"/api/jobs/{waiting[0]}/cancel")
        assert resp.status_code == 200, resp.get_json()
    finally:
        release_holder.set()

    cancelled = wait_for_job_via_client(client, waiting[0])
    assert cancelled["status"] == "cancelled", cancelled
    assert cancelled["result"]["summary"] == "Cancelled before transfer started"
    holder = next(mid for mid in move_ids if mid != waiting[0])
    held = wait_for_job_via_client(client, holder)
    assert held["status"] == "completed", held
    # move_folder for the waiter must never run — that's the whole point
    # of the post-acquire cancel check.
    assert len(calls) == 1, calls


def test_chain_cancel_late_thread_skips_wait_loop_entirely(
        app_and_db, tmp_path, monkeypatch):
    """The second chained-move thread can start AFTER the first holder
    has already run and released the batch lock — under CI load the
    runner's ``thread.start()`` for the second move-folder job may not
    schedule for tens of ms while the first job runs to completion.
    When the second thread finally runs, its non-blocking
    ``serialize_lock.acquire()`` succeeds immediately, so the wait loop
    is SKIPPED. If ``/cancel`` was accepted during that gap, the only
    place left to honor it before the transfer is the post-acquire
    check — which must fire even on the non-waiter path."""
    import threading as _t

    import move as move_mod

    calls = []
    release_second_thread = _t.Event()
    second_thread_started = _t.Event()

    def fake_move_folder(db, folder_id, destination, progress_cb=None,
                         developed_dir="", merge=False, remote=None,
                         destination_name="", allow_tracked_merge=False,
                         **_kwargs):
        calls.append(folder_id)
        return {"moved": 1, "errors": []}

    monkeypatch.setattr(move_mod, "move_folder", fake_move_folder)
    monkeypatch.setattr(move_mod, "resolve_rsync_bin", lambda v: "/usr/bin/rsync")
    # Routes resolve ssh through ``move``; ``build_remote_move_spec``
    # resolves it again inside ``move.remote``.
    for module in (move_mod, move_mod.remote):
        monkeypatch.setattr(module, "resolve_ssh_bin", lambda v: "/usr/bin/ssh")

    # Deterministic ordering: intercept the SECOND move-folder thread's
    # ``start()`` and hold its worker at the front of _run_job until the
    # test signals go. The first move-folder thread runs unimpeded and
    # releases the batch lock before we let the second thread run — so
    # the second thread's initial non-blocking acquire will succeed and
    # it will NEVER enter the wait loop.
    original_start = _t.Thread.start
    move_thread_count = [0]

    def wrap_second_move_thread(self):
        target = getattr(self, "_target", None)
        args = getattr(self, "_args", ())
        kwargs = getattr(self, "_kwargs", {})
        # Only wrap _run_job invocations for move-folder jobs.
        if target is not None and getattr(target, "__name__", "") == "_run_job":
            job = args[0] if args else None
            if isinstance(job, dict) and job.get("type") == "move-folder":
                move_thread_count[0] += 1
                if move_thread_count[0] == 2:
                    original_target = target
                    original_args = args
                    original_kwargs = kwargs

                    def waited():
                        second_thread_started.set()
                        assert release_second_thread.wait(timeout=synchronization_timeout(30)), (
                            "test never released the second thread")
                        original_target(*original_args, **original_kwargs)

                    self._target = waited
                    self._args = ()
                    self._kwargs = {}
        return original_start(self)

    monkeypatch.setattr(_t.Thread, "start", wrap_second_move_thread)

    app, db = app_and_db
    client = app.test_client()
    quick_look_id = _process_id(db, "Quick look")

    card = _import_card(tmp_path, ("DSC_0001.jpg", "DSC_0002.jpg"))
    Image.new("RGB", (16, 16), "blue").save(os.path.join(card, "DSC_0002.jpg"))
    os.utime(os.path.join(card, "DSC_0001.jpg"), (1577880000, 1577880000))
    os.utime(os.path.join(card, "DSC_0002.jpg"), (1609502400, 1609502400))
    dest = str(tmp_path / "archive")
    _save_nas_target(tmp_path, local_root=dest)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": dest,
        "after_import": quick_look_id, "trust_likely_duplicates": True,
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 200, resp.get_json()
    import_job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert import_job["status"] == "completed"
    process_job = wait_for_job_via_client(
        client, import_job["result"]["process_job_id"])
    move_ids = process_job["result"]["move_job_ids"]
    assert len(move_ids) == 2, process_job["result"]

    try:
        # Wait until the second thread has entered _run_job and is
        # blocked in front of the work function.
        assert second_thread_started.wait(timeout=synchronization_timeout(10)), (
            "second move-folder thread never started")
        # The first move-folder thread ran to completion (no wait loop,
        # no contention). Confirm it finished before the second thread
        # got to run. Under CI load, ``second_thread_started`` can fire
        # before the first thread has reached ``fake_move_folder``, so
        # wait for that call to land before reading its folder id.
        deadline = time.time() + 10
        while not calls and time.time() < deadline:
            time.sleep(0.02)
        assert calls, "first move-folder thread never called fake_move_folder"
        first_folder_id = calls[0]
        first_move_id = next(
            mid for mid in move_ids
            if _job_config(client, mid)["folder_id"] == first_folder_id
        )
        first_move = wait_for_job_via_client(client, first_move_id)
        assert first_move["status"] == "completed", first_move
        second_id = next(mid for mid in move_ids if mid != first_move_id)
        # Cancel the second job BEFORE its thread runs. Its non-blocking
        # acquire will then succeed (lock is free) — the ONLY cancel
        # check that can catch this is the post-acquire one.
        resp = client.post(f"/api/jobs/{second_id}/cancel")
        assert resp.status_code == 200, resp.get_json()
    finally:
        release_second_thread.set()

    cancelled = wait_for_job_via_client(client, second_id)
    assert cancelled["status"] == "cancelled", cancelled
    assert cancelled["result"]["summary"] == "Cancelled before transfer started"
    # fake_move_folder ran exactly once — for the first (holder) job.
    assert len(calls) == 1, calls


def test_import_photos_adds_requested_tags(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path, ("DSC_0001.jpg", "DSC_0002.jpg"))
    Image.new("RGB", (16, 16), "blue").save(
        os.path.join(card, "DSC_0002.jpg")
    )

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        "tags": ["Kenya trip", "Portfolio", "kenya trip"],
    })
    assert resp.status_code == 200, resp.get_json()
    job_id = resp.get_json()["job_id"]
    config = _job_config(client, job_id)
    assert config["tags"] == ["Kenya trip", "Portfolio"]

    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed", job
    result = job["result"]
    assert result["tagging"]["tagged_photos"] == 2
    assert result["tagging"]["errors"] == []
    for photo_id in result["photo_ids"]:
        names = {row["name"] for row in db.photo_keywords.get_for_photo(photo_id)}
        assert {"Kenya trip", "Portfolio"} <= names


def test_import_pause_waits_for_tag_transaction_to_commit(
    app_and_db, tmp_path, monkeypatch,
):
    """Tag writes reach a transaction boundary before honoring Pause."""
    import import_job

    app, db = app_and_db
    runner = app._job_runner
    client = app.test_client()
    photo_id = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()["id"]
    tag_written = threading.Event()
    release_tag_write = threading.Event()
    pause_requested = threading.Event()

    def imported_result(job, runner, db_path, workspace_id, params):
        return {
            "ok": True,
            "cancelled": False,
            "photo_ids": [photo_id],
            "discovered": 1,
            "copied": 1,
            "verified": 1,
            "skipped_duplicate": 0,
            "failed": 0,
            "safe_to_format": True,
            "unsafe_files": [],
            "folders": {},
            "errors": [],
        }

    from services import keyword_tagging

    original_tag_photo = keyword_tagging.tag_photo

    # Forward *args/**kwargs rather than restating tag_photo's signature: this
    # stub is about pause timing, and a hardcoded `source=None` default here
    # would quietly re-introduce the provenance hole in the tested path.
    def pause_after_uncommitted_tag(self, *args, **kwargs):
        original_tag_photo(self, *args, **kwargs)
        if not pause_requested.is_set():
            job_id = next(
                job_id for job_id, job in runner._jobs.items()
                if job["type"] == "import" and job["status"] == "running"
            )
            assert runner.pause_job(job_id) is True
            pause_requested.set()
            tag_written.set()
            assert release_tag_write.wait(timeout=synchronization_timeout(2))

    monkeypatch.setattr(import_job, "run_import_job", imported_result)
    monkeypatch.setattr(keyword_tagging, "tag_photo", pause_after_uncommitted_tag)
    response = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        "tags": ["First import tag", "Second import tag"],
    })
    assert response.status_code == 200, response.get_json()
    job_id = response.get_json()["job_id"]
    assert tag_written.wait(timeout=synchronization_timeout(2))
    assert runner.get(job_id)["status"] == "pausing"

    release_tag_write.set()
    _wait_for_runner_status(runner, job_id, "paused")

    # Reaching paused means the first tag transaction has committed; a pause
    # can no longer pin an uncommitted SQLite write lock indefinitely.
    first_tag = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("First import tag",),
    ).fetchone()
    assert first_tag is not None
    assert db.conn.execute(
        "SELECT 1 FROM photo_keywords WHERE photo_id = ? AND keyword_id = ?",
        (photo_id, first_tag["id"]),
    ).fetchone() is not None

    assert runner.resume_job(job_id) is True
    job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "completed", job
    assert job["result"]["tagging"]["tagged_photos"] == 1


def test_duplicate_only_import_does_not_tag_existing_photos(
    app_and_db, tmp_path,
):
    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    destination = str(tmp_path / "archive")

    first = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": destination, "after_import": None,
    })
    wait_for_job_via_client(client, first.get_json()["job_id"])

    second = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": destination,
        "after_import": None,
        "tags": ["Do not add to duplicates"],
    })
    job = wait_for_job_via_client(client, second.get_json()["job_id"])
    result = job["result"]
    assert result["photo_ids"] == []
    assert result["tagging"]["skipped"] == "no new photos"
    assert db.conn.execute(
        "SELECT 1 FROM keywords WHERE name = ?",
        ("Do not add to duplicates",),
    ).fetchone() is None


def test_cancelled_import_does_not_apply_requested_tags(
    app_and_db, tmp_path, monkeypatch,
):
    import import_job

    app, db = app_and_db
    client = app.test_client()
    photo_id = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()["id"]

    def cancelled_result(job, runner, db_path, workspace_id, params):
        return {
            "ok": False,
            "cancelled": True,
            "photo_ids": [photo_id],
            "discovered": 1,
            "copied": 1,
            "verified": 0,
            "skipped_duplicate": 0,
            "failed": 0,
            "safe_to_format": False,
            "unsafe_files": [],
            "folders": {},
            "errors": [],
        }

    monkeypatch.setattr(import_job, "run_import_job", cancelled_result)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        "tags": ["Must not be added"],
        "location_choices": [{"cells": ["1,1"], "kind": "new", "name": "Must not be added either"}],
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    # The synthetic worker returns a cancelled result without setting the
    # runner's cancellation flag, so JobRunner records this fixture as failed;
    # the production cancellation path sets both. The behavior under test is
    # that the result marker alone suppresses all post-import mutations.
    assert job["status"] == "failed", job
    assert job["result"]["tagging"]["skipped"] == "import cancelled"
    assert db.conn.execute(
        "SELECT 1 FROM keywords WHERE name = ?", ("Must not be added",),
    ).fetchone() is None


def test_import_location_choices_stop_when_cancelled_during_planning(
    app_and_db, tmp_path, monkeypatch,
):
    import import_job

    app, db = app_and_db
    client = app.test_client()
    runner = app._job_runner
    photo_id = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()["id"]
    db.locations.clear_photo(photo_id)
    db.commit()

    def imported_result(job, runner, db_path, workspace_id, params):
        return {
            "ok": True,
            "cancelled": False,
            "photo_ids": [photo_id],
            "discovered": 1,
            "copied": 1,
            "verified": 1,
            "skipped_duplicate": 0,
            "failed": 0,
            "safe_to_format": True,
            "unsafe_files": [],
            "folders": {},
            "errors": [],
        }

    from repositories.photos import PhotoRepository

    original_get = PhotoRepository.get_by_ids

    def cancel_during_planning(self, photo_ids):
        running_ids = [
            job_id for job_id, job in runner._jobs.items()
            if job["type"] == "import" and job["status"] == "running"
        ]
        assert len(running_ids) == 1
        assert runner.cancel_job(running_ids[0]) is True
        return original_get(self, photo_ids)

    monkeypatch.setattr(import_job, "run_import_job", imported_result)
    monkeypatch.setattr(PhotoRepository, "get_by_ids", cancel_during_planning)
    quick_look_id = _process_id(db, "Quick look")
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": quick_look_id,
        "location_choices": [{"cells": ["1,1"], "kind": "new", "name": "Planned"}],
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "cancelled", job
    assert job["result"]["cancelled"] is True
    assert job["result"]["tagging"]["skipped"] == "import cancelled"
    assert job["result"]["after_import_skipped"] == "import cancelled"
    assert "process_job_id" not in job["result"]
    assert photo_locations.get_assigned_photo_location(db, photo_id) is None


@pytest.mark.parametrize("field,value,error", [
    ("tags", "Trip", "tags must be a list"),
    ("tags", ["Trip", 4], "only strings"),
    ("tags", ["   "], "must not be empty"),
    ("location_choices", "yes", "must be a list"),
    ("location_choices", [{"kind": "new", "name": "Spot"}], "needs its GPS cells"),
    ("location_choices", [{"cells": ["a,b"], "kind": "new", "name": "Spot"}], "needs its GPS cells"),
    ("location_choices", [{"cells": ["1,1"], "kind": "new", "name": "A | B"}], 'cannot contain "|"'),
    ("location_choices", [{"cells": ["1,1"], "kind": "keyword"}], "needs a keyword_id"),
    ("location_choices", [{"cells": ["1,1"], "kind": "google", "name": "Park"}], "needs a place_id"),
    ("location_choices", [{"cells": ["1,1"], "kind": "auto", "name": "Park"}], "kind must be"),
    ("location_choices", [{"cells": ["1,1"], "kind": "new", "name": "A"},
                          {"cells": ["1,1"], "kind": "new", "name": "B"}], "only one location"),
])
def test_import_tag_options_are_validated_before_starting_job(
    app_and_db, tmp_path, field, value, error,
):
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        field: value,
    })
    assert resp.status_code == 400
    assert error in resp.get_json()["error"]


def test_import_applies_the_location_chosen_for_each_photos_gps_cell(
    app_and_db, tmp_path, monkeypatch,
):
    """The import tags exactly what the page chose, matched by GPS cell."""
    import places
    from services.import_locations import cell_key

    app, db = app_and_db
    client = app.test_client()
    from repositories.photos import PhotoRepository

    original_get = PhotoRepository.get_by_ids
    details = {
        "place_id": "import-gps-place",
        "name": "Central Park",
        "lat": 40.785091,
        "lng": -73.968285,
        "types": ["park"],
        "address_components": [
            {"name": "New York", "types": ["locality"]},
            {"name": "New York", "types": ["administrative_area_level_1"]},
            {"name": "United States", "types": ["country"]},
        ],
    }
    looked_up = []

    def fake_details(place_id, api_key, language):
        looked_up.append(place_id)
        return details

    def photos_with_gps(self, photo_ids, **kwargs):
        rows = original_get(self, photo_ids, **kwargs)
        enriched = {}
        for photo_id, row in rows.items():
            photo = dict(row)
            photo["latitude"] = details["lat"]
            photo["longitude"] = details["lng"]
            enriched[photo_id] = photo
        return enriched

    monkeypatch.setattr(PhotoRepository, "get_by_ids", photos_with_gps)
    monkeypatch.setattr(places, "place_details_for_language", fake_details)
    import config as cfg
    original_load = cfg.load
    monkeypatch.setattr(cfg, "load", lambda *a, **k: {
        **original_load(*a, **k), "google_maps_api_key": "KEY"})
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        "location_choices": [
            {"cells": [cell_key(details["lat"], details["lng"])],
             "kind": "google", "place_id": "import-gps-place", "name": "Central Park"},
            {"cells": ["1,1"], "kind": "new", "name": "Somewhere else"},
        ],
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed", job
    result = job["result"]
    assert result["tagging"]["locations_added"] == 1
    assert looked_up == ["import-gps-place"]
    photo_id = result["photo_ids"][0]
    location = photo_locations.get_assigned_photo_location(db, photo_id)
    assert location["keyword_location_name"] == "Central Park"
    # The choice nobody's GPS fell in created nothing.
    assert db.conn.execute(
        "SELECT 1 FROM keywords WHERE name = ?", ("Somewhere else",),
    ).fetchone() is None
    assert client.post("/api/undo").status_code == 200
    assert photo_locations.get_assigned_photo_location(db, photo_id) is None
    assert client.post("/api/redo").status_code == 200
    assert photo_locations.get_assigned_photo_location(db, photo_id)["keyword_location_name"] == "Central Park"


@pytest.mark.parametrize("outcome", ["success", "error", "cancelled"])
def test_import_in_place_closes_worker_database(
    app_and_db, tmp_path, monkeypatch, outcome,
):
    import scanner

    app, _ = app_and_db
    client = app.test_client()
    worker_databases = []
    real_scan = scanner.scan

    def scan(source, db, **kwargs):
        # Retain the object so garbage collection cannot hide a missing close.
        worker_databases.append(db)
        if outcome == "cancelled":
            monkeypatch.setattr(app._job_runner, "is_cancelled", lambda _job_id: True)
            raise scanner.ScanCancelled()
        return real_scan(source, db, **kwargs)

    monkeypatch.setattr(scanner, "scan", scan)
    if outcome == "error":
        def fail_handoff(_job_id):
            raise RuntimeError("handoff failed")

        monkeypatch.setattr(app._job_runner, "begin_uncancellable", fail_handoff)

    try:
        response = client.post("/api/jobs/import-in-place", json={
            "sources": [_import_card(tmp_path)],
            "after_import": None,
        })
        assert response.status_code == 200, response.get_json()
        job = wait_for_job_via_client(client, response.get_json()["job_id"])
        if outcome == "success":
            assert job["status"] == "completed", job
            assert job["result"]["indexed"] == 1
        elif outcome == "error":
            assert job["status"] == "failed", job
        else:
            assert job["result"]["cancelled"] is True, job
        assert worker_databases
        assert all(db.closed for db in worker_databases)
    finally:
        for db in worker_databases:
            db.close()


def test_import_in_place_no_destination_required(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)

    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [card],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job_id = resp.get_json()["job_id"]

    config = _job_config(client, job_id)
    assert config["sources"] == [card]
    assert config["destination"] is None
    assert config["mode"] == "in_place"
    assert config["after_import"] is None

    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed", job
    result = job["result"]
    assert result["mode"] == "in_place"
    assert result["indexed"] == 1
    assert result["ok"] is True
    assert result["after_import_skipped"] == "import-only"
    assert result["collection_name"].startswith("Import ")
    photos = db.collections.get_photos(
        result["collection_id"], per_page=999999,
    )
    assert [p["id"] for p in photos] == result["photo_ids"]


@pytest.mark.parametrize("change", [
    None, "content", "content_preserving_mtime", "missing_metadata",
    "partial_metadata", "missing_hash", "trailing_separator",
])
def test_import_in_place_reuses_catalog_across_workspaces(
    app_and_db, tmp_path, monkeypatch, change,
):
    """Link known photos without rereading them; still process new/changed files."""
    import scanner

    app, db = app_and_db
    client = app.test_client()
    old_ws = db._active_workspace_id
    source = tmp_path / "archive"
    source.mkdir()
    unchanged = source / "unchanged.jpg"
    other = source / "other.jpg"
    Image.new("RGB", (16, 16), "red").save(unchanged)
    Image.new("RGB", (16, 16), "green").save(other)
    scanner.scan(str(source), db)
    # Stand in for successful metadata extraction when ExifTool is absent.
    db.conn.execute("UPDATE photos SET exif_data = '{}' WHERE exif_data IS NULL")
    db.conn.commit()
    original = {
        row["filename"]: dict(row)
        for row in db.conn.execute(
            "SELECT id, filename, file_hash, file_mtime, file_size FROM photos WHERE folder_id="
            "(SELECT id FROM folders WHERE path=?)", (str(source),),
        )
    }

    expected_reads = set()
    if change in {"content", "content_preserving_mtime"}:
        Image.new("RGB", (32, 32), "blue").save(other)
        mtime = original[other.name]["file_mtime"]
        if change == "content":
            mtime += 10
        os.utime(other, (mtime, mtime))
        assert other.stat().st_size != original[other.name]["file_size"]
        new_photo = source / "new.jpg"
        Image.new("RGB", (16, 16), "yellow").save(new_photo)
        expected_reads = {str(other), str(new_photo)}
    elif change == "missing_metadata":
        db.conn.execute(
            "UPDATE photos SET exif_data=NULL, timestamp=NULL WHERE id=?",
            (original[other.name]["id"],),
        )
        db.conn.commit()
        expected_reads = {str(other)}
    elif change == "partial_metadata":
        db.conn.execute(
            "UPDATE photos SET exif_data=NULL, timestamp='2026-04-03T12:00:00', "
            "camera_make='Nikon' WHERE id=?",
            (original[other.name]["id"],),
        )
        db.conn.commit()
        expected_reads = {str(other)}
    elif change == "missing_hash":
        db.conn.execute(
            "UPDATE photos SET file_hash=NULL WHERE id=?",
            (original[other.name]["id"],),
        )
        db.conn.commit()
        expected_reads = {str(other)}
    elif change == "trailing_separator":
        db.conn.execute(
            "UPDATE folders SET path=? WHERE path=?",
            (str(source) + os.sep, str(source)),
        )
        db.conn.commit()

    feature_reads = []
    metadata_reads = []
    real_features = scanner.hashing._compute_file_features
    real_metadata = scanner.scan_run.extract_metadata

    def compute_features(path, verified=None):
        feature_reads.append(path)
        return real_features(path, verified)

    def extract_metadata(paths, **kwargs):
        metadata_reads.extend(paths)
        return real_metadata(paths, **kwargs)

    monkeypatch.setattr(scanner.features, "_compute_file_features", compute_features)
    monkeypatch.setattr(scanner.scan_run, "extract_metadata", extract_metadata)
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
        "new_workspace_name": "April photos",
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed", job
    assert set(feature_reads) == expected_reads
    assert set(metadata_reads) == expected_reads

    result = job["result"]
    expected_count = 3 if change in {"content", "content_preserving_mtime"} else 2
    assert result["ok"] is True
    assert result["indexed"] == expected_count
    assert job["steps"][0]["progress"] == {
        "current": expected_count, "total": expected_count,
    }
    rows = {
        row["filename"]: dict(row)
        for row in db.conn.execute(
            "SELECT id, filename, file_hash, file_size, width FROM photos WHERE folder_id="
            "(SELECT folder_id FROM photos WHERE id=?)", (original[unchanged.name]["id"],),
        )
    }
    assert len(rows) == expected_count
    for name, previous in original.items():
        assert rows[name]["id"] == previous["id"]
    assert rows[unchanged.name]["file_hash"] == original[unchanged.name]["file_hash"]
    if change in {"content", "content_preserving_mtime"}:
        assert rows[other.name]["file_hash"] != original[other.name]["file_hash"]
        assert rows[other.name]["file_size"] == other.stat().st_size
        assert rows[other.name]["width"] == 32
    elif change == "missing_hash":
        assert rows[other.name]["file_hash"] == original[other.name]["file_hash"]
    assert set(result["photo_ids"]) == {row["id"] for row in rows.values()}
    new_ws = job["workspace_id"]
    assert new_ws != old_ws
    db.set_active_workspace(new_ws)
    assert {p["id"] for p in db.collections.get_photos(
        result["collection_id"], per_page=999999,
    )} == set(result["photo_ids"])
    linked_workspaces = {
        row["workspace_id"] for row in db.conn.execute(
            "SELECT workspace_id FROM workspace_folders WHERE folder_id="
            "(SELECT folder_id FROM photos WHERE id=?)", (original[unchanged.name]["id"],),
        )
    }
    assert {old_ws, new_ws} <= linked_workspaces


def test_import_in_place_overall_total_is_stable_across_sources(
    app_and_db, tmp_path,
):
    """Overall must not move backward when the next source is discovered.

    Regression: source 1 published 1/1, then source 2 changed the same bar to
    1/3. Discovery is now a separate phase and every processing event uses the
    final all-source denominator.
    """
    app, _db = app_and_db
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    Image.new("RGB", (16, 16), "red").save(first / "one.jpg")
    Image.new("RGB", (16, 16), "green").save(second / "two.jpg")
    Image.new("RGB", (16, 16), "blue").save(second / "three.jpg")

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "sources": [str(first), str(second)],
            "after_import": None,
        })
        assert resp.status_code == 200, resp.get_json()
        job_id = resp.get_json()["job_id"]
        job = wait_for_job_via_client(client, job_id)

    assert job["status"] == "completed", job
    assert job["result"]["indexed"] == 3
    assert job["steps"][0]["source_index"] == 2
    progress = [
        event["data"]
        for event in app._job_runner.get_events(job_id)
        if event["type"] == "progress"
    ]
    discovery = [
        data for data in progress
        if data.get("phase_label") == "Discovering sources"
    ]
    assert discovery
    assert discovery[0]["phase_total"] == 2
    assert discovery[-1]["phase_current"] == 2
    assert all(data.get("total", 0) == 0 for data in discovery)

    overall = [
        data for data in progress
        if data.get("total", 0) > 0
        and data.get("phase_current") is None
    ]
    assert overall
    assert {data["total"] for data in overall} == {3}
    currents = [data["current"] for data in overall]
    assert currents == sorted(currents)
    assert currents[-1] == 3


def test_import_in_place_reports_error_when_source_vanishes_after_discovery(
    app_and_db, tmp_path,
):
    """A source that disappears after its manifest is frozen but before
    ``scan()`` processes it must surface as a source failure — and the
    Overall counter must still reach the frozen denominator so the
    progress bar doesn't stall permanently below its promised total.

    Previously ``scan()`` silently returned zero counts on a vanished
    root, so nothing was appended to ``root_errors``, no per-source
    error was reported, and the counter was left short of the frozen
    total. The import was reported successful on an incomplete set.
    """
    import shutil

    import scanner

    app, _db = app_and_db
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    Image.new("RGB", (16, 16), "red").save(first / "one.jpg")
    Image.new("RGB", (16, 16), "green").save(second / "two.jpg")
    Image.new("RGB", (16, 16), "blue").save(second / "three.jpg")

    real_scan = scanner.scan
    removed = {"done": False}

    def scan_removing_second(*args, **kwargs):
        # After the first source's scan completes but before the second
        # source's scan runs, unlink the second source. Its manifest was
        # already frozen during the earlier discovery pass, so the scan
        # call sees ``root_path.is_dir() == False`` with a non-empty
        # discovered_files.
        root = args[0] if args else kwargs.get("root")
        if not removed["done"] and root == str(first):
            result = real_scan(*args, **kwargs)
            shutil.rmtree(second)
            removed["done"] = True
            return result
        return real_scan(*args, **kwargs)

    # ``scan`` is imported inside ``_run_import_in_place`` via ``from
    # scanner import scan as do_scan`` at job-run time, so patching
    # scanner.scan is sufficient to intercept it.
    scanner.scan = scan_removing_second
    try:
        with app.test_client() as client:
            resp = client.post("/api/jobs/import-in-place", json={
                "sources": [str(first), str(second)],
                "after_import": None,
            })
            assert resp.status_code == 200, resp.get_json()
            job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    finally:
        scanner.scan = real_scan

    # The job terminates as ``failed`` (ok=False propagates from the
    # scan step's aggregated errors) but the first source's photos still
    # made it into the catalog — it is a partial import, not a total
    # abort.
    assert job["status"] == "failed", job
    assert removed["done"] is True

    # The second source's disappearance appears in the job's error list
    # instead of being silently swallowed.
    errors = list(job.get("errors") or [])
    result_errors = list((job.get("result") or {}).get("errors") or [])
    combined = errors + result_errors
    assert any(str(second) in msg for msg in combined), combined

    # And the overall progress counter still reaches the frozen
    # denominator (1 file from `first` + 2 from `second` = 3) so the
    # progress bar is not stuck at 1/3 forever. `current` is monotone
    # non-decreasing across processing events.
    progress = [
        event["data"]
        for event in app._job_runner.get_events(job["id"])
        if event["type"] == "progress"
    ]
    overall = [
        data for data in progress
        if data.get("total", 0) > 0
        and data.get("phase_current") is None
    ]
    assert overall
    assert {data["total"] for data in overall} == {3}
    currents = [data["current"] for data in overall]
    assert currents == sorted(currents)
    assert currents[-1] == 3, currents


def test_import_in_place_reports_error_when_frozen_files_vanish(
    app_and_db, tmp_path, monkeypatch,
):
    """Files promised by a frozen manifest but missing at scan time must
    surface as a source failure.

    ``scanner.scan`` classifies files that disappear between discovery
    and processing as ``vanished`` and returns normally. Frozen manifests
    widen the window in which that race can happen (all sources are
    discovered up-front and later sources sit for the length of the
    earlier scans), so a normal-looking success return can hide a
    partial catalog. Without this guard the import job would report
    ``completed`` and run its after-import action on the incomplete set.
    """
    import scanner

    app, _ = app_and_db
    source = tmp_path / "flaky-card"
    source.mkdir()
    Image.new("RGB", (16, 16), "red").save(source / "keeper.jpg")
    Image.new("RGB", (16, 16), "green").save(source / "casualty.jpg")

    real_scan = scanner.scan

    def scan_reporting_vanished(*args, **kwargs):
        counts = kwargs.get("counts")
        result = real_scan(*args, **kwargs)
        # Simulate the scanner discovering that one promised file was
        # missing when it went to stat it. The sink is the same dict the
        # coordinator inspects after the call, so mutating it here
        # mirrors what a real vanished-during-scan run would leave
        # behind.
        if counts is not None:
            counts["vanished"] = counts.get("vanished", 0) + 1
        return result

    monkeypatch.setattr(scanner, "scan", scan_reporting_vanished)

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "sources": [str(source)],
            "after_import": None,
        })
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    # ``failed`` propagates from the scan step's aggregated errors — the
    # first source's kept photo still landed in the catalog, but the
    # missing promised file is a partial-import signal the user must see.
    assert job["status"] == "failed", job
    errors = list(job.get("errors") or [])
    result_errors = list((job.get("result") or {}).get("errors") or [])
    combined = errors + result_errors
    assert any(
        str(source) in msg and "vanished" in msg for msg in combined
    ), combined


def test_import_in_place_stops_after_interrupted_discovery(
    app_and_db, tmp_path, monkeypatch,
):
    """A transient discovery cancellation cannot feed partial manifests to scan."""
    import ingest
    import scanner

    app, _ = app_and_db
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    scan_calls = []

    def interrupt_discovery(*_args, **_kwargs):
        raise scanner.ScanCancelled("discovery interrupted")

    monkeypatch.setattr(ingest, "discover_source_files", interrupt_discovery)
    monkeypatch.setattr(
        scanner,
        "scan",
        lambda *_args, **_kwargs: scan_calls.append(True),
    )

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "sources": [str(first), str(second)],
            "after_import": None,
        })
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["result"]["cancelled"] is True, job
    assert scan_calls == []
def test_import_in_place_reports_working_copy_phase(app_and_db, tmp_path, monkeypatch):
    """A completed file scan must not hide ongoing RAW working-copy work."""
    import scanner

    app, _ = app_and_db
    runner = app._job_runner
    observed_pause_job_ids = []
    original_pause_requested = runner.pause_requested

    def record_pause_probe(job_id):
        observed_pause_job_ids.append(job_id)
        return original_pause_requested(job_id)

    monkeypatch.setattr(runner, "pause_requested", record_pause_probe)
    source = tmp_path / "raw-card"
    source.mkdir()
    (source / "IMG_0001.nef").write_bytes(b"fake raw data")

    monkeypatch.setattr(scanner.scan_run, "extract_metadata", lambda paths, **kwargs: {})

    def fake_extract(_source, output, **_kwargs):
        os.makedirs(os.path.dirname(output), exist_ok=True)
        Image.new("RGB", (64, 48), "green").save(output, "JPEG")
        return True

    monkeypatch.setattr(scanner.working_copy_batch, "extract_working_copy", fake_extract)

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job_id = resp.get_json()["job_id"]
    job = wait_for_job_via_client(client, job_id)

    assert job["status"] == "completed", job
    assert job_id in observed_pause_job_ids
    assert job["progress"]["phase_label"] == "Generating working copies"
    assert job["progress"]["phase_current"] == 1
    assert job["progress"]["phase_total"] == 1
    scan_step = next(step for step in job["steps"] if step["id"] == "scan")
    assert scan_step["progress"] == {"current": 1, "total": 1}


def test_import_in_place_aggregates_working_copy_phase_across_sources(
    app_and_db, tmp_path, monkeypatch,
):
    """Multiple sources share one working-copy denominator and progress run."""
    import scanner

    app, _ = app_and_db
    sources = []
    for index in (1, 2):
        source = tmp_path / f"raw-card-{index}"
        source.mkdir()
        (source / f"IMG_{index:04d}.nef").write_bytes(b"fake raw data")
        sources.append(str(source))

    monkeypatch.setattr(scanner.scan_run, "extract_metadata", lambda paths, **kwargs: {})

    def fake_extract(_source, output, **_kwargs):
        os.makedirs(os.path.dirname(output), exist_ok=True)
        Image.new("RGB", (64, 48), "green").save(output, "JPEG")
        return True

    monkeypatch.setattr(scanner.working_copy_batch, "extract_working_copy", fake_extract)

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": sources,
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert job["progress"]["phase_label"] == "Generating working copies"
    assert job["progress"]["phase_current"] == 2
    assert job["progress"]["phase_total"] == 2
    scan_step = next(step for step in job["steps"] if step["id"] == "scan")
    assert scan_step["progress"] == {"current": 2, "total": 2}


def test_import_in_place_omits_source_that_vanishes_during_scan(
    app_and_db, tmp_path, monkeypatch,
):
    """A disappeared root cannot poison deferred working-copy retries."""
    import scanner

    app, _ = app_and_db
    source = tmp_path / "vanishing-card"
    source.mkdir()
    extractor_calls = []

    def fake_scan(_root, _db, **_kwargs):
        source.rmdir()
        return {"discovered": 0, "indexed": 0}

    monkeypatch.setattr(scanner, "scan", fake_scan)
    monkeypatch.setattr(
        scanner,
        "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.scan_run,
        "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.working_copies,
        "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert extractor_calls == []


def test_import_in_place_revalidates_scope_after_all_scans(
    app_and_db, tmp_path, monkeypatch,
):
    """A source removed between its scan and the deferred extract is dropped.

    The per-source guard only fires immediately after each scan returns, but
    the aggregate ``_extract_working_copies`` pass runs after every source
    scans. A removable source (card, network share) can therefore vanish AFTER
    its own scan succeeded and before extraction begins; without a
    revalidation pass the extractor would follow the stale scope, fail every
    pre-existing RAW row's read, and stamp ``working_copy_failed_at`` markers
    that suppress retries for 24 hours after the volume is remounted.
    """
    from pathlib import Path

    import scanner

    app, _ = app_and_db
    source_a = tmp_path / "vanishing-card"
    source_a.mkdir()
    source_b = tmp_path / "still-here"
    source_b.mkdir()

    def fake_scan(root, _db, **_kwargs):
        # Source A stays present through its own scan (so it clears the
        # per-source guard) and only disappears while source B is scanning.
        if Path(root) == source_b and source_a.exists():
            source_a.rmdir()
        return {"discovered": 0, "indexed": 0}

    captured_scopes = []

    def fake_extract(_db, _vireo_dir, *, scope=None, **_kwargs):
        captured_scopes.append(list(scope))

    monkeypatch.setattr(scanner, "scan", fake_scan)
    monkeypatch.setattr(scanner, "_extract_working_copies", fake_extract)
    monkeypatch.setattr(scanner.scan_run, "_extract_working_copies", fake_extract)
    monkeypatch.setattr(scanner.working_copies, "_extract_working_copies", fake_extract)

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source_a), str(source_b)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert len(captured_scopes) == 1, captured_scopes
    passed = {
        entry if isinstance(entry, str) else entry[0]
        for entry in captured_scopes[0]
    }
    assert str(source_a) not in passed
    assert str(source_b) in passed


def test_import_in_place_rejects_detached_persistent_mount_stub(
    app_and_db, tmp_path, monkeypatch,
):
    """An empty directory left by an unmounted source is not extractable."""
    import pipeline_job
    import scanner

    app, _ = app_and_db
    source = tmp_path / "persistent-mountpoint"
    source.mkdir()
    extractor_calls = []

    monkeypatch.setattr(
        pipeline_job, "_load_known_mount_roots", lambda _db: set(),
    )
    monkeypatch.setattr(
        pipeline_job, "_archive_mount_baseline",
        lambda path, known: {"/mnt/card": True},
    )
    monkeypatch.setattr(
        pipeline_job, "_record_known_mount_roots",
        lambda _db, _baseline: None,
    )
    monkeypatch.setattr(
        pipeline_job, "_mount_identity_baseline",
        lambda _baseline: {"/mnt/card": ("mountinfo", "old")},
    )
    monkeypatch.setattr(
        pipeline_job, "_unmounted_since_baseline",
        lambda baseline: "/mnt/card" if baseline else None,
    )
    monkeypatch.setattr(
        pipeline_job, "_changed_mount_since_baseline",
        lambda _identities: None,
    )
    monkeypatch.setattr(
        scanner, "scan",
        lambda *_args, **_kwargs: {"discovered": 0, "indexed": 0},
    )
    monkeypatch.setattr(
        scanner, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.scan_run, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.working_copies, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert source.is_dir(), "the detached mount stub still exists"
    assert extractor_calls == []


def test_import_in_place_rejects_detached_then_remounted_source(
    app_and_db, tmp_path, monkeypatch,
):
    """A replacement mount cannot pass the final availability probe."""
    import pipeline_job
    import scanner

    app, _ = app_and_db
    source = tmp_path / "remounted-source"
    source.mkdir()
    extractor_calls = []

    monkeypatch.setattr(
        pipeline_job, "_load_known_mount_roots", lambda _db: set(),
    )
    monkeypatch.setattr(
        pipeline_job, "_archive_mount_baseline",
        lambda path, known: {"/mnt/card": True},
    )
    monkeypatch.setattr(
        pipeline_job, "_record_known_mount_roots",
        lambda _db, _baseline: None,
    )
    monkeypatch.setattr(
        pipeline_job, "_mount_identity_baseline",
        lambda _baseline: {"/mnt/card": ("mountinfo", "old")},
    )
    monkeypatch.setattr(
        pipeline_job, "_unmounted_since_baseline", lambda _baseline: None,
    )
    # First call is the per-source pre-scan revalidation (must pass so scan
    # runs and the deferred scope is populated); the subsequent call is the
    # post-scan revalidation the test is exercising.
    changed_calls = {"count": 0}

    def fake_changed(identities):
        changed_calls["count"] += 1
        if changed_calls["count"] == 1:
            return None
        return "/mnt/card" if identities else None

    monkeypatch.setattr(
        pipeline_job, "_changed_mount_since_baseline", fake_changed,
    )
    monkeypatch.setattr(
        scanner, "scan",
        lambda *_args, **_kwargs: {"discovered": 0, "indexed": 0},
    )
    monkeypatch.setattr(
        scanner, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.scan_run, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.working_copies, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert source.is_dir(), "the replacement mount is live at final probe"
    assert extractor_calls == []


def test_import_in_place_rejects_replaced_local_source(
    app_and_db, tmp_path, monkeypatch,
):
    """A local source replaced after scan is not used for extraction."""
    import pipeline_job
    import scanner

    app, _ = app_and_db
    source = tmp_path / "local-source"
    source.mkdir()
    extractor_calls = []
    # baseline, pre-scan (unchanged so scan runs), post-scan (changed so the
    # deferred scope is dropped). The test focuses on the post-scan check;
    # the separate pre-scan check has its own coverage below.
    identities = iter([
        ("stat", 1, 100),
        ("stat", 1, 100),
        ("stat", 1, 200),
    ])

    monkeypatch.setattr(
        pipeline_job, "_load_known_mount_roots", lambda _db: set(),
    )
    monkeypatch.setattr(
        pipeline_job, "_archive_mount_baseline", lambda path, known: {},
    )
    monkeypatch.setattr(
        pipeline_job, "_record_known_mount_roots",
        lambda _db, _baseline: None,
    )
    monkeypatch.setattr(
        pipeline_job, "_mount_identity", lambda _path: next(identities),
    )
    monkeypatch.setattr(
        scanner, "scan",
        lambda *_args, **_kwargs: {"discovered": 0, "indexed": 0},
    )
    monkeypatch.setattr(
        scanner, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.scan_run, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.working_copies, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert extractor_calls == []


def test_import_in_place_rejects_replaced_source_before_scan(
    app_and_db, tmp_path, monkeypatch,
):
    """A source replaced between discovery and its scan must not be scanned.

    Import-in-place freezes each source's manifest before scanning any of
    them so the "Overall" denominator is stable. If a removable or network
    source is detached and replaced at the same path while later sources
    are still being discovered, ``root_path.is_dir()`` inside scanner.scan
    would still be True, so the frozen list of common camera filenames
    (``DCIM/.../IMG_0001.JPG``) would replay against the replacement
    filesystem and catalog photos from the wrong volume. The per-source
    mount identity captured at discovery is meant to catch exactly this;
    it has to be checked immediately before ``do_scan`` runs, not only in
    the post-scan working-copy revalidation.
    """
    import pipeline_job
    import scanner

    app, _ = app_and_db
    source = tmp_path / "swapped-source"
    source.mkdir()
    scan_calls = []
    extractor_calls = []
    # baseline discovery captures identity 100; by the time the per-source
    # scan is about to start, the same path resolves to a different volume.
    identities = iter([
        ("stat", 1, 100),
        ("stat", 1, 200),
    ])

    monkeypatch.setattr(
        pipeline_job, "_load_known_mount_roots", lambda _db: set(),
    )
    monkeypatch.setattr(
        pipeline_job, "_archive_mount_baseline", lambda path, known: {},
    )
    monkeypatch.setattr(
        pipeline_job, "_record_known_mount_roots",
        lambda _db, _baseline: None,
    )
    monkeypatch.setattr(
        pipeline_job, "_mount_identity", lambda _path: next(identities),
    )

    def fake_scan(*_args, **_kwargs):
        scan_calls.append(True)
        return {"discovered": 0, "indexed": 0}

    monkeypatch.setattr(scanner, "scan", fake_scan)
    monkeypatch.setattr(
        scanner, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.scan_run, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.working_copies, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    # A replaced source is a source-level failure, not a silently successful
    # import against the wrong filesystem.
    assert job["status"] == "failed", job
    assert scan_calls == [], "scanner must not run against the replacement"
    assert extractor_calls == []
    errors = list(job.get("errors") or [])
    assert any(
        "source mount changed since discovery" in err
        for err in errors
    ), errors


def test_import_in_place_rejects_replaced_nested_directory_before_scan(
    app_and_db, tmp_path, monkeypatch,
):
    """A nested subdirectory replaced between discovery and scan is rejected.

    The source-root identity check only sees the outermost directory's
    inode, so a nested child dir, mount, or symlink swapped for an ordinary
    photo subtree with the same name after discovery would slip past it —
    ``is_excluded_scan_path`` recognizes only app-managed library bundles
    and cannot see this swap either. Import-in-place must record the
    identity of every parent directory in the frozen manifest at discovery
    time and reject the source before ``do_scan`` runs any of them,
    otherwise the frozen filenames replay against the replacement subtree
    and catalog photos from the wrong volume.
    """
    from pathlib import Path

    import pipeline_job
    import scanner

    app, _ = app_and_db
    source = tmp_path / "recursive-source"
    nested = source / "subdir"
    nested.mkdir(parents=True)
    (nested / "IMG_0001.jpg").write_bytes(b"jpeg")

    source_key = str(Path(source))
    nested_key = str(Path(nested))
    identity_calls = {source_key: 0, nested_key: 0}

    def changing_identity(path):
        normalized = str(Path(path))
        if normalized in identity_calls:
            identity_calls[normalized] += 1
        if normalized == nested_key:
            # Discovery captures identity 100; by pre-scan check the nested
            # subdir resolves to a different inode (a swap the source-root
            # check cannot see).
            return ("stat", 1, 100 if identity_calls[nested_key] == 1 else 200)
        if normalized == source_key:
            return ("stat", 1, 42)
        return ("stat", 1, hash(normalized))

    scan_calls = []
    extractor_calls = []

    monkeypatch.setattr(
        pipeline_job, "_load_known_mount_roots", lambda _db: set(),
    )
    monkeypatch.setattr(
        pipeline_job, "_archive_mount_baseline", lambda path, known: {},
    )
    monkeypatch.setattr(
        pipeline_job, "_record_known_mount_roots",
        lambda _db, _baseline: None,
    )
    monkeypatch.setattr(
        pipeline_job, "_mount_identity", changing_identity,
    )

    def fake_scan(*_args, **_kwargs):
        scan_calls.append(True)
        return {"discovered": 0, "indexed": 0}

    monkeypatch.setattr(scanner, "scan", fake_scan)
    monkeypatch.setattr(
        scanner, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.scan_run, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )
    monkeypatch.setattr(
        scanner.working_copies, "_extract_working_copies",
        lambda *args, **kwargs: extractor_calls.append((args, kwargs)),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "failed", job
    assert scan_calls == [], (
        "scanner must not run against the replacement subtree"
    )
    assert extractor_calls == []
    errors = list(job.get("errors") or [])
    assert any(
        "nested directory changed since discovery" in err
        for err in errors
    ), errors
    # Baseline (discovery) plus revalidation (pre-scan) — exactly two calls
    # against the swapped subdir prove both sides of the check ran.
    assert identity_calls[nested_key] == 2, identity_calls


def test_import_in_place_snapshot_rejects_replaced_restricted_directory(
    app_and_db, tmp_path, monkeypatch,
):
    """Each exact snapshot directory retains its own filesystem identity."""
    from pathlib import Path

    import pipeline_job
    import scanner

    app, db = app_and_db
    root = tmp_path / "registered"
    first = root / "first"
    second = root / "second"
    first.mkdir(parents=True)
    second.mkdir()
    first_raw = first / "IMG_0001.nef"
    second_raw = second / "IMG_0002.nef"
    first_raw.write_bytes(b"first")
    second_raw.write_bytes(b"second")
    workspace_folders.add_folder(db, str(root), name="registered")
    snap_id = db.workspaces.create_new_images_snapshot([
        str(first_raw), str(second_raw),
    ])
    db.commit()
    first_identity_calls = 0

    def changing_identity(path):
        nonlocal first_identity_calls
        normalized = str(Path(path))
        if normalized == str(first):
            first_identity_calls += 1
            inode = 100 if first_identity_calls == 1 else 200
            return ("stat", 1, inode)
        return ("stat", 1, hash(normalized))

    captured_scopes = []
    monkeypatch.setattr(
        pipeline_job, "_mount_identity", changing_identity,
    )
    monkeypatch.setattr(
        scanner, "scan",
        lambda *_args, **_kwargs: {"discovered": 0, "indexed": 0},
    )
    monkeypatch.setattr(
        scanner, "_extract_working_copies",
        lambda _db, _vireo_dir, *, scope=None, **_kwargs: (
            captured_scopes.append(list(scope))
        ),
    )
    monkeypatch.setattr(
        scanner.scan_run, "_extract_working_copies",
        lambda _db, _vireo_dir, *, scope=None, **_kwargs: (
            captured_scopes.append(list(scope))
        ),
    )
    monkeypatch.setattr(
        scanner.working_copies, "_extract_working_copies",
        lambda _db, _vireo_dir, *, scope=None, **_kwargs: (
            captured_scopes.append(list(scope))
        ),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "source_snapshot_id": snap_id,
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    # The fake scanner intentionally indexes none of the frozen files, so
    # the snapshot contract reports failure after deferred-scope handling.
    assert job["status"] == "failed", job
    assert first_identity_calls == 2
    assert len(captured_scopes) == 1
    passed = {entry[0] for entry in captured_scopes[0]}
    assert str(first) not in passed
    assert str(second) in passed


def test_import_in_place_normalizes_deferred_scope_spelling(
    app_and_db, tmp_path, monkeypatch,
):
    """Deferred scope uses the same Path spelling scanner catalogs."""
    import scanner

    app, _ = app_and_db
    source = tmp_path / "raw-card"
    source.mkdir()
    supplied_source = str(source) + os.sep
    captured_scopes = []

    monkeypatch.setattr(
        scanner, "scan",
        lambda *_args, **_kwargs: {"discovered": 0, "indexed": 0},
    )
    monkeypatch.setattr(
        scanner, "_extract_working_copies",
        lambda *_args, **kwargs: captured_scopes.append(kwargs["scope"]),
    )
    monkeypatch.setattr(
        scanner.scan_run, "_extract_working_copies",
        lambda *_args, **kwargs: captured_scopes.append(kwargs["scope"]),
    )
    monkeypatch.setattr(
        scanner.working_copies, "_extract_working_copies",
        lambda *_args, **kwargs: captured_scopes.append(kwargs["scope"]),
    )

    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [supplied_source],
        "recursive": False,
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert captured_scopes == [[(str(source), "exact")]]


def test_import_in_place_metadata_phase_does_not_override_step_progress(
    app_and_db, tmp_path, monkeypatch,
):
    """Metadata sub-progress stays descriptive rather than resetting the bar."""
    import scanner

    app, _ = app_and_db
    source = tmp_path / "card"
    source.mkdir()

    def fake_scan(_root, _db, *, hooks=None, **_kwargs):
        hooks.status(
            "Extracting metadata: 1 of 1",
            phase_current=1,
            phase_total=1,
            phase_label="Extracting metadata",
        )
        return {"discovered": 0, "indexed": 0}

    monkeypatch.setattr(scanner, "scan", fake_scan)
    client = app.test_client()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [str(source)],
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    scan_step = next(step for step in job["steps"] if step["id"] == "scan")
    assert scan_step["progress"] == {"current": 0, "total": 0}


def test_import_in_place_snapshot_admits_only_frozen_files(
    app_and_db, tmp_path,
):
    app, db = app_and_db
    root = tmp_path / "registered"
    nested = root / "trip"
    nested.mkdir(parents=True)
    captured = nested / "captured.jpg"
    late = nested / "late.jpg"
    Image.new("RGB", (16, 16), "red").save(captured)
    root_id = workspace_folders.add_folder(db, str(root), name="registered")
    roots_before = {
        row["folder_id"] for row in db.conn.execute(
            "SELECT folder_id FROM workspace_folders "
            "WHERE workspace_id = ? AND is_root = 1",
            (db._active_workspace_id,),
        )
    }
    snap_id = db.workspaces.create_new_images_snapshot([str(captured)])
    db.commit()
    # Arrived after discovery: it belongs to the next snapshot, not this one.
    Image.new("RGB", (16, 16), "blue").save(late)

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": None,
        })
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    result = job["result"]
    assert result["ok"] is True
    assert result["requested"] == 1
    assert result["imported"] == 1
    assert result["already_cataloged"] == 0
    assert result["missing"] == 0
    assert result["unreadable"] == 0
    assert result["unindexed"] == 0
    assert result["after_import_skipped"] == "import-only"
    filenames = {
        row["filename"] for row in db.conn.execute("SELECT filename FROM photos")
    }
    assert "captured.jpg" in filenames
    assert "late.jpg" not in filenames

    roots = db.conn.execute(
        "SELECT folder_id FROM workspace_folders "
        "WHERE workspace_id = ? AND is_root = 1",
        (db._active_workspace_id,),
    ).fetchall()
    assert {row["folder_id"] for row in roots} == roots_before
    assert root_id in roots_before

    # Replaying the same frozen snapshot is idempotent and reports the
    # already-admitted cohort honestly without creating another collection
    # or enqueueing Process for photos this import did not admit.
    quick_look_id = _process_id(db, "Quick look")
    with app.test_client() as client:
        replay = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": quick_look_id,
        })
        replay_job = wait_for_job_via_client(
            client, replay.get_json()["job_id"],
        )
    assert replay_job["result"]["imported"] == 0
    assert replay_job["result"]["already_cataloged"] == 1
    assert replay_job["result"]["after_import_skipped"] == "no new photos"
    assert "collection_id" not in replay_job["result"]
    assert "process_job_id" not in replay_job["result"]


def test_import_in_place_snapshot_leaves_out_excluded_folders(
    app_and_db, tmp_path,
):
    """A folder left out on the Import page never reaches the catalog, and
    the result says how much was left out. Leaving out a subfolder keeps
    the files directly in its captured parent."""
    app, db = app_and_db
    root = tmp_path / "registered"
    trip = root / "trip"
    trip.mkdir(parents=True)
    kept = root / "kept.jpg"
    left_out = trip / "left_out.jpg"
    for path in (kept, left_out):
        Image.new("RGB", (16, 16), "red").save(path)
    workspace_folders.add_folder(db, str(root), name="registered")
    snap_id = db.workspaces.create_new_images_snapshot(
        [str(kept), str(left_out)],
    )
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "exclude_folders": [str(trip)],
            "after_import": None,
        })
        assert resp.status_code == 200, resp.get_json()
        job_id = resp.get_json()["job_id"]
        job = wait_for_job_via_client(client, job_id)
        config = _job_config(client, job_id)

    assert job["status"] == "completed", job
    result = job["result"]
    assert result["ok"] is True
    assert result["requested"] == 1
    assert result["imported"] == 1
    assert result["excluded"] == 1
    assert result["excluded_folders"] == 1
    assert config["exclude_folders"] == [str(trip)]
    filenames = {
        row["filename"] for row in db.conn.execute("SELECT filename FROM photos")
    }
    assert "kept.jpg" in filenames
    assert "left_out.jpg" not in filenames


def test_import_in_place_snapshot_rejects_bad_exclusions(app_and_db, tmp_path):
    app, db = app_and_db
    root = tmp_path / "registered"
    root.mkdir()
    photo = root / "photo.jpg"
    Image.new("RGB", (16, 16), "red").save(photo)
    workspace_folders.add_folder(db, str(root), name="registered")
    snap_id = db.workspaces.create_new_images_snapshot([str(photo)])
    db.commit()
    photos_before = db.conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0]

    bad_bodies = [
        # Not a list of folder paths.
        {"source_snapshot_id": snap_id, "exclude_folders": str(root)},
        # A folder the snapshot never captured: a typo must not silently
        # import everything.
        {"source_snapshot_id": snap_id,
         "exclude_folders": [str(tmp_path / "elsewhere")]},
        # Every captured folder left out: nothing to import.
        {"source_snapshot_id": snap_id, "exclude_folders": [str(root)]},
        # Explicit-source imports have no captured folders to leave out.
        {"sources": [str(root)], "exclude_folders": [str(root)]},
    ]
    with app.test_client() as client:
        for body in bad_bodies:
            resp = client.post(
                "/api/jobs/import-in-place", json={**body, "after_import": None},
            )
            assert resp.status_code == 400, (body, resp.get_json())
    photos_after = db.conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0]
    assert photos_after == photos_before


def test_import_in_place_snapshot_reports_missing_without_processing(
    app_and_db, tmp_path,
):
    app, db = app_and_db
    root = tmp_path / "registered"
    root.mkdir()
    root_id = workspace_folders.add_folder(db, str(root), name="registered")
    vanished = root / "vanished.jpg"
    Image.new("RGB", (16, 16), "red").save(vanished)
    snap_id = db.workspaces.create_new_images_snapshot([str(vanished)])
    db.commit()
    quick_look_id = _process_id(db, "Quick look")
    vanished.unlink()
    db.conn.execute(
        "UPDATE folders SET status = 'missing' WHERE id = ?", (root_id,),
    )
    db.conn.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": quick_look_id,
        })
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    result = job["result"]
    assert result["ok"] is False
    assert result["requested"] == 1
    assert result["missing"] == 1
    assert result["missing_paths"] == [str(vanished)]
    assert result["photo_ids"] == []
    assert result["after_import_skipped"] == "import failed"
    assert "process_job_id" not in result


def test_import_in_place_snapshot_normalizes_raw_companion_and_replay(
    app_and_db, tmp_path,
):
    app, db = app_and_db
    root = tmp_path / "registered"
    root.mkdir()
    raw = root / "IMG_0001.nef"
    companion = root / "IMG_0001.jpg"
    Image.new("RGB", (16, 16), "red").save(raw, "JPEG")
    Image.new("RGB", (16, 16), "blue").save(companion, "JPEG")
    root_id = workspace_folders.add_folder(db, str(root), name="registered")
    raw_id = photo_ingest.add_photo(
        db, root_id, raw.name, ".nef", raw.stat().st_size, raw.stat().st_mtime,
    )
    snap_id = db.workspaces.create_new_images_snapshot([str(companion)])
    db.commit()

    with app.test_client() as client:
        first = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": None,
        })
        assert first.status_code == 200, first.get_json()
        first_job = wait_for_job_via_client(
            client, first.get_json()["job_id"],
        )

        quick_look_id = _process_id(db, "Quick look")
        replay = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": quick_look_id,
        })
        assert replay.status_code == 200, replay.get_json()
        replay_job = wait_for_job_via_client(
            client, replay.get_json()["job_id"],
        )

    assert first_job["result"]["imported"] == 1
    assert first_job["result"]["photo_ids"] == [raw_id]
    first_collection = db.collections.get_photos(
        first_job["result"]["collection_id"], per_page=999999,
    )
    assert [photo["id"] for photo in first_collection] == [raw_id]
    raw_row = db.conn.execute(
        "SELECT companion_path FROM photos WHERE id = ?", (raw_id,),
    ).fetchone()
    assert raw_row["companion_path"] == companion.name

    replay_result = replay_job["result"]
    assert replay_result["imported"] == 0
    assert replay_result["already_cataloged"] == 1
    assert replay_result["after_import_skipped"] == "no new photos"
    assert "collection_id" not in replay_result
    assert "process_job_id" not in replay_result


def test_import_in_place_snapshot_rejects_path_outside_registered_roots(
    app_and_db, tmp_path,
):
    app, db = app_and_db
    root = tmp_path / "registered"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    workspace_folders.add_folder(db, str(root), name="registered")
    path = outside / "bird.jpg"
    Image.new("RGB", (16, 16), "red").save(path)
    snap_id = db.workspaces.create_new_images_snapshot([str(path)])
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": None,
        })

    assert resp.status_code == 400
    assert "outside" in resp.get_json()["error"]


def test_import_in_place_snapshot_preserves_registered_root_spelling(
    app_and_db, tmp_path,
):
    app, db = app_and_db
    physical_root = tmp_path / "registered"
    physical_root.mkdir()
    lexical_root = os.path.join(
        str(tmp_path), "registered", "..", "registered",
    )
    captured = os.path.join(lexical_root, "captured.jpg")
    Image.new("RGB", (16, 16), "red").save(captured)
    root_id = workspace_folders.add_folder(db, lexical_root, name="registered")
    root_parent_before = db.conn.execute(
        "SELECT parent_id FROM folders WHERE id = ?", (root_id,),
    ).fetchone()["parent_id"]
    snap_id = db.workspaces.create_new_images_snapshot([captured])
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": None,
        })
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    assert job["result"]["imported"] == 1
    assert job["result"]["missing"] == 0
    assert job["result"]["unindexed"] == 0

    # The workspace-root folder row's parent_id must not have been
    # rewritten to point at a phantom ".../registered/.." folder that
    # _ensure_folder would invent if the scan source were the collapsed
    # spelling.
    root_parent_after = db.conn.execute(
        "SELECT parent_id FROM folders WHERE id = ?", (root_id,),
    ).fetchone()["parent_id"]
    assert root_parent_after == root_parent_before

    # No phantom ".." folder rows should have been inserted alongside the
    # legitimate registered/captured.jpg parent chain.
    dotdot_rows = db.conn.execute(
        "SELECT path FROM folders WHERE name = '..'",
    ).fetchall()
    assert dotdot_rows == []


def test_concurrent_snapshot_imports_serialize_and_report_one_replay(
    app_and_db, tmp_path, monkeypatch,
):
    import scanner

    app, db = app_and_db
    root = tmp_path / "registered"
    root.mkdir()
    captured = root / "captured.jpg"
    Image.new("RGB", (16, 16), "red").save(captured)
    workspace_folders.add_folder(db, str(root), name="registered")
    snap_id = db.workspaces.create_new_images_snapshot([str(captured)])
    db.commit()
    quick_look_id = _process_id(db, "Quick look")

    original_scan = scanner.scan
    first_scan_entered = threading.Event()
    second_scan_entered = threading.Event()
    release_first_scan = threading.Event()
    calls_lock = threading.Lock()
    call_count = 0

    def controlled_scan(*args, **kwargs):
        nonlocal call_count
        with calls_lock:
            call_count += 1
            call_number = call_count
        if call_number == 1:
            first_scan_entered.set()
            # Without per-snapshot serialization, the second worker enters
            # and releases this wait while both captured pre-scan membership.
            release_first_scan.wait(timeout=1.0)
        else:
            second_scan_entered.set()
            release_first_scan.set()
        return original_scan(*args, **kwargs)

    monkeypatch.setattr(scanner, "scan", controlled_scan)

    with app.test_client() as client:
        first = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": None,
        })
        assert first.status_code == 200, first.get_json()
        assert first_scan_entered.wait(timeout=synchronization_timeout(2.0))

        second = client.post("/api/jobs/import-in-place", json={
            "source_snapshot_id": snap_id,
            "after_import": quick_look_id,
        })
        assert second.status_code == 200, second.get_json()

        first_job = wait_for_job_via_client(
            client, first.get_json()["job_id"], timeout=5.0,
        )
        second_job = wait_for_job_via_client(
            client, second.get_json()["job_id"], timeout=5.0,
        )

    assert second_scan_entered.is_set()
    assert first_job["result"]["imported"] == 1
    assert second_job["result"]["imported"] == 0
    assert second_job["result"]["already_cataloged"] == 1
    assert second_job["result"]["after_import_skipped"] == "no new photos"
    assert "collection_id" not in second_job["result"]
    assert "process_job_id" not in second_job["result"]


@pytest.mark.parametrize("body", [
    {"source_snapshot_id": "1"},
    {"source_snapshot_id": True},
    {"source_snapshot_id": 999999},
    {"source_snapshot_id": 1, "sources": ["/tmp/source"]},
    {"source_snapshot_id": 1, "new_workspace_name": "Other"},
])
def test_import_in_place_snapshot_validation(app_and_db, body):
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-in-place", json=body)
    assert resp.status_code in (400, 404)


def test_import_in_place_can_target_new_workspace(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    old_ws = db._active_workspace_id

    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [_import_card(tmp_path)],
        "after_import": None,
        "new_workspace_name": "Card Import",
    })
    assert resp.status_code == 200, resp.get_json()
    data = resp.get_json()
    assert data["workspace"]["name"] == "Card Import"

    config = _job_config(client, data["job_id"])
    assert config["workspace_id"] != old_ws
    assert config["created_workspace"]["name"] == "Card Import"
    active = client.get("/api/workspaces/active").get_json()
    assert active["id"] == config["workspace_id"]


def test_import_photos_null_after_import_is_import_only(app_and_db, tmp_path):
    """after_import: null means import-only (the chaining hook short-circuits)
    — same nullable vocabulary as pipeline.default_process_id."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    assert config["after_import"] is None


def test_import_photos_can_target_new_workspace(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    old_ws = db._active_workspace_id

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        "new_workspace_name": "Archive Import",
    })
    assert resp.status_code == 200, resp.get_json()
    data = resp.get_json()
    assert data["workspace"]["name"] == "Archive Import"

    config = _job_config(client, data["job_id"])
    assert config["workspace_id"] != old_ws
    assert config["created_workspace"]["name"] == "Archive Import"
    active = client.get("/api/workspaces/active").get_json()
    assert active["id"] == config["workspace_id"]


def test_import_photos_invalid_after_import_type_400(app_and_db, tmp_path):
    """A non-int after_import fails at enqueue, not at completion — failing
    the chain hours later is the old pipeline's mistake."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": "yolo",
    })
    assert resp.status_code == 400
    assert "process id" in resp.get_json()["error"]


def test_import_photos_unknown_after_import_id_400(app_and_db, tmp_path):
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": 999999,
    })
    assert resp.status_code == 400
    assert "unknown process id" in resp.get_json()["error"]


def test_import_photos_after_import_defaults_from_workspace(
        app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    ws_id = db._active_workspace_id
    pid = next(p["id"] for p in db.processes.list_all()
               if p["name"] == "Cull-ready")
    db.workspaces.update(ws_id, config_overrides={
        "pipeline": {"default_process_id": pid},
    })
    db.commit()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    assert config["after_import"] == pid


def test_import_photos_new_workspace_ignores_old_default_process(
        app_and_db, tmp_path):
    """Regression: an omitted after_import must resolve against the TARGET
    workspace's effective config, not the caller's previously-active one.
    Otherwise a stale pipeline.default_process_id override on the old
    workspace silently chains onto a fresh-workspace import."""
    app, db = app_and_db
    client = app.test_client()
    old_ws = db._active_workspace_id
    pid = db.processes.list_all()[0]["id"]
    db.workspaces.update(old_ws, config_overrides={
        "pipeline": {"default_process_id": pid},
    })
    db.commit()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "new_workspace_name": "Fresh Archive",
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    assert config["workspace_id"] != old_ws
    assert config["after_import"] is None


def test_full_import_resolves_classifiers_against_new_workspace(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    client = app.test_client()
    full = next(p for p in db.processes.list_all() if p["name"] == "Full")

    def selected(proc, catalog):
        return ["target-model"] if catalog.workspaces.get(catalog.require_workspace_id())["name"] == "New" else []

    monkeypatch.setattr(saved_processes, "selected_models", selected)
    response = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(tmp_path / "archive"),
        "new_workspace_name": "New", "after_import": full["id"],
    })
    assert response.status_code == 200, response.get_json()
    config = _job_config(client, response.get_json()["job_id"])
    assert config["after_import_snapshot"]["model_ids"] == ["target-model"]


def test_import_photos_carry_photo_ids_persisted(app_and_db, tmp_path):
    """A recovery retry passes ``carry_photo_ids`` so the after-import chain
    covers the complete original scope, not only the newly-recovered files.
    The endpoint validates, deduplicates while preserving order, and stores
    the list on the job config where ``_chain_after_import`` can read it.

    The carry list must be bound to a real parent import job (see
    parent_import_job_id validation) so a caller can't inject arbitrary
    photo IDs into the chain scope.
    """
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        parent_id = _post_import(client, _import_card(tmp_path),
                                 tmp_path / "archive", None)
        parent_result = wait_for_job_via_client(client, parent_id)["result"]
        parent_photo_ids = list(parent_result["photo_ids"])
        assert parent_photo_ids, parent_result

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
            # Duplicate + reorder to prove dedup preserves caller order.
            "carry_photo_ids": (
                [parent_photo_ids[0]] * 2 + list(reversed(parent_photo_ids))
            ),
        })
        assert resp.status_code == 200, resp.get_json()
        config = _job_config(client, resp.get_json()["job_id"])
        expected = [parent_photo_ids[0]] + [
            pid for pid in reversed(parent_photo_ids)
            if pid != parent_photo_ids[0]
        ]
        assert config["carry_photo_ids"] == expected


def test_import_photos_persists_after_import_snapshot(app_and_db, tmp_path):
    """An import with a chained process freezes the process's stage flags in
    the persisted job config, so a recovery retry can reuse the exact stages
    the user originally accepted rather than re-resolving (and picking up a
    mid-recovery Settings edit or 404ing on a deleted process)."""
    app, db = app_and_db
    client = app.test_client()
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all() if pr["name"] == "Quick look")
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": quick_look_id,
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    snap = config["after_import_snapshot"]
    assert snap is not None
    # Snapshot mirrors saved_processes.resolve_process — a dict of the stage flags at
    # enqueue time. The important invariant is that it's persisted and
    # matches the current resolution, so the retry validator has a frozen
    # record to fall back on.
    assert snap == saved_processes.resolve_process(db, quick_look_id)


def test_import_photos_retry_reuses_parent_after_import_snapshot(
        app_and_db, tmp_path):
    """When a retry keeps the same ``after_import`` id, the endpoint uses the
    parent's frozen snapshot instead of re-resolving. This is what protects
    the retry from a mid-recovery edit to the saved process (or a delete
    that would otherwise 404 the retry outright)."""
    from wait import wait_for_job_via_client

    app, db = app_and_db
    with app.test_client() as client:
        quick_look_id = next(
            pr["id"] for pr in db.processes.list_all()
            if pr["name"] == "Quick look")
        parent_id = _post_import(client, _import_card(tmp_path),
                                 tmp_path / "archive", quick_look_id)
        wait_for_job_via_client(client, parent_id)
        parent_config = _job_config(client, parent_id)
        parent_snapshot = parent_config["after_import_snapshot"]
        assert parent_snapshot is not None

        # Flip a stage AFTER the parent has run — a Settings edit the retry
        # must not silently pick up. ``skip_classify`` starts True on the
        # Quick look seed, so flipping to False produces a different
        # resolution the frozen snapshot must not equal.
        saved_processes.update_saved_process(db, quick_look_id, skip_classify=False)
        current = saved_processes.resolve_process(db, quick_look_id)
        assert current != parent_snapshot

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": quick_look_id,
            "parent_import_job_id": parent_id,
        })
        assert resp.status_code == 200, resp.get_json()
        retry_config = _job_config(client, resp.get_json()["job_id"])
        assert retry_config["after_import_snapshot"] == parent_snapshot


def test_import_photos_retry_survives_deleted_process(app_and_db, tmp_path):
    """When the saved process is deleted after a failed run, a retry that
    still points at that id must still start — reusing the parent's frozen
    snapshot instead of 404ing on ``saved_processes.resolve_process``."""
    from wait import wait_for_job_via_client

    app, db = app_and_db
    with app.test_client() as client:
        quick_look_id = next(
            pr["id"] for pr in db.processes.list_all()
            if pr["name"] == "Quick look")
        parent_id = _post_import(client, _import_card(tmp_path),
                                 tmp_path / "archive", quick_look_id)
        wait_for_job_via_client(client, parent_id)
        parent_snapshot = _job_config(client, parent_id)[
            "after_import_snapshot"]
        assert parent_snapshot is not None

        saved_processes.delete_saved_process(db, quick_look_id)

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": quick_look_id,
            "parent_import_job_id": parent_id,
        })
        assert resp.status_code == 200, resp.get_json()
        retry_config = _job_config(client, resp.get_json()["job_id"])
        assert retry_config["after_import_snapshot"] == parent_snapshot


def test_import_photos_carry_photo_ids_defaults_to_none(app_and_db, tmp_path):
    """A first-attempt import (no carry list) leaves the field null so
    ``_chain_after_import`` reads an empty list, not a non-list sentinel."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    assert config["carry_photo_ids"] is None
    # First-attempt imports have no parent, so the persisted config
    # advertises that to the Jobs page's parallel-retry gate.
    assert config["parent_import_job_id"] is None
    assert config["root_import_job_id"] is None


def test_import_photos_persists_include_paths_for_retry(
        app_and_db, tmp_path):
    """A per-file import stores ``include_paths`` on ``job_config`` so a
    recovery retry can reconstruct the parent's selection. Without this,
    ``retryBodyFromFinishedJob`` would either fabricate a retry that
    re-imports files the user deliberately deselected (once the source-
    signature check accepts it) or, before that, has nothing to prove
    the parent's scope with. Persisted alongside ``previewed_count`` and
    ``checked_count`` because the three fields travel together through
    the endpoint's validation gate."""
    card = _import_card(tmp_path,
                        names=("DSC_0001.jpg", "DSC_0002.jpg", "DSC_0003.jpg"))
    kept = sorted([
        os.path.join(card, "DSC_0001.jpg"),
        os.path.join(card, "DSC_0002.jpg"),
    ])
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        "include_paths": kept,
        "previewed_count": 3,
        "checked_count": 2,
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    # Stored as a sorted list so JSON round-trips deterministically.
    assert config["include_paths"] == kept
    assert config["previewed_count"] == 3
    assert config["checked_count"] == 2


def test_import_photos_omits_include_paths_when_absent(app_and_db, tmp_path):
    """A whole-folder import (no per-file selection) must not persist an
    ``include_paths`` key. The endpoint's selection gate is conjunctive
    on the three fields; a stray ``include_paths`` on a follow-up retry
    without the two counts would trip validation."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    assert "include_paths" not in config
    assert "previewed_count" not in config
    assert "checked_count" not in config


def test_import_photos_retry_after_include_paths_passes_snapshot_check(
        app_and_db, tmp_path):
    """Regression: an unchanged card must not be rejected when the parent
    used ``include_paths``. Parent's ``source_snapshots`` is captured
    before ``_apply_selection`` filters the copy set, so its signature
    covers the full discovered file list — the same enumeration the retry
    performs. Capturing after filtering (an easy mistake) would store a
    signature over the selected subset only, and the retry's full-
    discovery signature would never match: every per-file import would
    strand its failed files behind a bogus 'source contents have changed'
    verdict."""
    from wait import wait_for_job_via_client

    card = _import_card(tmp_path,
                        names=("DSC_0001.jpg", "DSC_0002.jpg", "DSC_0003.jpg"))
    kept = sorted([
        os.path.join(card, "DSC_0001.jpg"),
        os.path.join(card, "DSC_0002.jpg"),
    ])
    app, _ = app_and_db
    with app.test_client() as client:
        parent_id = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "include_paths": kept,
            "previewed_count": 3,
            "checked_count": 2,
        }).get_json()["job_id"]
        wait_for_job_via_client(client, parent_id)

        # Retry against the same, unchanged card. The parent stored a
        # snapshot over three files; the retry re-enumerates three files.
        # The signatures must agree.
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
            "include_paths": kept,
            "previewed_count": 3,
            "checked_count": 2,
        })
        assert resp.status_code == 200, resp.get_json()


def test_import_photos_retry_persists_parent_import_job_id(
        app_and_db, tmp_path):
    """A recovery retry stores its parent's id on ``job_config`` so the
    Jobs page's ``hasActiveRetryFor`` gate can suppress a second Retry
    button click on the same failed parent while this retry is running.
    Without persistence the client-side check reads ``undefined`` on
    every active job and the gate never fires. On a first-level retry
    ``root_import_job_id`` equals ``parent_import_job_id`` — the parent
    is itself the root of the chain."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        parent_id = _post_import(client, _import_card(tmp_path),
                                 tmp_path / "archive", None)
        wait_for_job_via_client(client, parent_id)

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        assert resp.status_code == 200, resp.get_json()
        retry_id = resp.get_json()["job_id"]
        wait_for_job_via_client(client, retry_id)
        retry_config = _job_config(client, retry_id)
        assert retry_config["parent_import_job_id"] == parent_id
        assert retry_config["root_import_job_id"] == parent_id


def test_import_photos_retry_of_retry_inherits_root_import_job_id(
        app_and_db, tmp_path):
    """A retry-of-retry's ``root_import_job_id`` names the ORIGINAL
    failed import, not its direct parent. Without this the Jobs page's
    ``hasActiveRetryFor`` gate — keyed on the original failed job's id
    — cannot recognize a deep retry as belonging to the chain, and a
    second Retry click on the original would enqueue a parallel import
    while the retry is still in flight."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        original_id = _post_import(client, _import_card(tmp_path),
                                   tmp_path / "archive", None)
        wait_for_job_via_client(client, original_id)

        first_retry_resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": original_id,
        })
        assert first_retry_resp.status_code == 200, first_retry_resp.get_json()
        first_retry_id = first_retry_resp.get_json()["job_id"]
        wait_for_job_via_client(client, first_retry_id)

        second_retry_resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": first_retry_id,
        })
        assert second_retry_resp.status_code == 200, (
            second_retry_resp.get_json())
        second_retry_id = second_retry_resp.get_json()["job_id"]
        wait_for_job_via_client(client, second_retry_id)
        second_retry_config = _job_config(client, second_retry_id)
        # Direct parent is the first retry; root points back at the
        # original failed import so the gate matches either link.
        assert second_retry_config["parent_import_job_id"] == first_retry_id
        assert second_retry_config["root_import_job_id"] == original_id


def test_import_photos_retry_refuses_source_content_change(
        app_and_db, tmp_path):
    """A recovery retry against a source whose file set changed since
    the failed run is refused. Without this guard a "Retry failed
    files" click against ``/mnt/card`` after a different card was
    mounted there — or after new photos were shot on the same card —
    would silently enumerate the current contents and import files the
    original run never saw."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        card = _import_card(tmp_path)
        parent_id = _post_import(client, card,
                                 tmp_path / "archive", None)
        wait_for_job_via_client(client, parent_id)

        # Simulate a source-content change between runs (an
        # unexpectedly-added file on the same card, or a different card
        # entirely mounted at the same path).
        Image.new("RGB", (16, 16), "blue").save(
            os.path.join(card, "IMG_NEW.jpg"),
        )

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        _assert_retry_refused_by_job(client, resp, "source contents have changed")
        assert not os.path.exists(tmp_path / "archive" / "IMG_NEW.jpg")
        assert not list((tmp_path / "archive").rglob("IMG_NEW.jpg"))


def test_import_photos_retry_accepts_unchanged_source(
        app_and_db, tmp_path):
    """The complement to the drift check: a retry against an unchanged
    source succeeds. Documents that the check only refuses genuine
    content changes and doesn't silently break every retry."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        card = _import_card(tmp_path)
        parent_id = _post_import(client, card,
                                 tmp_path / "archive", None)
        wait_for_job_via_client(client, parent_id)

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        assert resp.status_code == 200, resp.get_json()


def test_import_photos_source_snapshot_records_discovery_time_size(
        app_and_db, tmp_path):
    """The parent's ``source_snapshots`` must be captured at DISCOVERY
    time, not at completion time. Without this, a card ejected or
    momentarily unreadable mid-run would backfill ``-1`` sizes for
    successfully-discovered files; the retry-side signature check
    would then refuse the natural "reinsert the card and retry"
    recovery even though the source hasn't actually changed.

    Regression guard: the persisted snapshot must match a fresh
    discovery-time capture of the same source, and must NOT match the
    signature a completion-time capture would have produced if the
    card had become unreadable between discovery and completion."""
    from pathlib import Path

    from import_job import _capture_source_snapshots
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        card = _import_card(tmp_path)
        parent_id = _post_import(client, card,
                                 tmp_path / "archive", None)
        parent = wait_for_job_via_client(client, parent_id)

        snapshots = parent["result"]["source_snapshots"]
        card_snap = snapshots.get(card) or next(iter(snapshots.values()))
        assert card_snap["count"] == 1
        assert card_snap["signature"]

        # A discovery-time capture repeated against the (still
        # readable) source must reproduce the parent's signature. If
        # it doesn't, the parent recorded something other than what a
        # normal discovery-time capture would produce.
        real_path = Path(card) / "DSC_0001.jpg"
        rediscovered = _capture_source_snapshots([real_path], [card])
        assert (
            rediscovered[card]["signature"] == card_snap["signature"]
        ), (
            "persisted snapshot signature does not match a fresh "
            "discovery-time capture of the same file"
        )

        # A completion-time capture with the file unreadable (the
        # ejected-card mid-run scenario) would stamp ``-1`` and yield
        # a different signature. Prove the parent's signature is NOT
        # that one — the snapshot was captured while the source was
        # readable, not backfilled after ejection.
        import unittest.mock as _mock
        original_stat = Path.stat

        def _fail_stat(self, *args, **kwargs):
            if str(self) == str(real_path):
                raise OSError("simulated ejected card")
            return original_stat(self, *args, **kwargs)

        with _mock.patch.object(Path, "stat", _fail_stat):
            ejected_snapshot = _capture_source_snapshots(
                [real_path], [card],
            )
        assert (
            ejected_snapshot[card]["signature"]
            != card_snap["signature"]
        ), (
            "parent snapshot signature matches an ejected-card capture, "
            "so the snapshot must have been recorded at completion time "
            "instead of at discovery"
        )


def test_import_photos_source_snapshot_dedupes_overlapping_sources(
        tmp_path):
    """When the Import page selects overlapping sources such as
    ``/card`` and ``/card/DCIM``, ``discover_source_files`` runs once
    per source and yields each nested file twice in the combined list.
    Without dedup, ``_capture_source_snapshots`` records each occurrence
    in every applicable source's signature — parent snapshot for
    ``/card/DCIM`` would list ``IMG.jpg`` twice, but retry validation
    re-enumerates each source alone (one occurrence per file) and
    computes a different signature, refusing a card whose contents did
    not change. Assert both parent-side snapshots collapse to what a
    single-source retry-time capture would produce."""
    from import_job import _capture_source_snapshots

    card = tmp_path / "card"
    dcim = card / "DCIM"
    dcim.mkdir(parents=True)
    img = dcim / "IMG_0001.jpg"
    img.write_bytes(b"payload")

    # Simulate the discovery loop for overlapping sources: each source's
    # enumeration runs independently and both surface the nested file.
    combined_files = [img, img]
    snapshots = _capture_source_snapshots(
        combined_files, [str(card), str(dcim)],
    )

    # Retry re-enumerates each source alone, so the per-source signature
    # captured from ``[img]`` is what the drift check will compare
    # against; those must match the deduped parent snapshot.
    single_card = _capture_source_snapshots([img], [str(card)])
    single_dcim = _capture_source_snapshots([img], [str(dcim)])

    assert snapshots[str(card)]["count"] == 1
    assert snapshots[str(dcim)]["count"] == 1
    assert (
        snapshots[str(card)]["signature"]
        == single_card[str(card)]["signature"]
    )
    assert (
        snapshots[str(dcim)]["signature"]
        == single_dcim[str(dcim)]["signature"]
    )


def test_import_photos_retry_refuses_same_size_replacement(
        app_and_db, tmp_path):
    """A file replaced with different bytes at the same path and same
    byte size still counts as a source change: without ``mtime_ns`` in
    the snapshot tuple the ``(rel_path, size)`` signature would match
    and the retry would silently copy the new bytes as if they were
    the parent's failed files. Guard against that by asserting the
    drift check refuses the retry when only the mtime differs."""
    from pathlib import Path

    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        card = _import_card(tmp_path)
        parent_id = _post_import(client, card,
                                 tmp_path / "archive", None)
        wait_for_job_via_client(client, parent_id)

        # Replace the single card file with a different-color image of
        # identical dimensions. Two 16x16 solid-color JPEGs typically
        # encode to identical byte counts; if PIL happens to differ,
        # pad the replacement to preserve the size so the test still
        # exercises the "same-size-different-bytes" invariant.
        original = Path(card) / "DSC_0001.jpg"
        original_stat = original.stat()
        original_size = original_stat.st_size
        Image.new("RGB", (16, 16), "green").save(str(original))
        replacement_size = original.stat().st_size
        if replacement_size != original_size:
            # PIL's encoder produced a slightly different byte count.
            # Pad or truncate to the original size to keep this a
            # same-size replacement test. (Ext4/APFS both accept
            # arbitrary bytes appended to a JPEG; the drift check
            # doesn't validate JPEG structure.)
            with open(original, "ab") as fh:
                needed = original_size - replacement_size
                if needed > 0:
                    fh.write(b"\x00" * needed)
                elif needed < 0:
                    fh.truncate(original_size)
            assert original.stat().st_size == original_size
        # Force an mtime change beyond coarse one-second filesystem
        # granularity instead of relying on a short wall-clock sleep.
        rewritten_stat = original.stat()
        bumped_mtime_ns = max(
            original_stat.st_mtime_ns,
            rewritten_stat.st_mtime_ns,
        ) + 2_000_000_000
        os.utime(
            original,
            ns=(rewritten_stat.st_atime_ns, bumped_mtime_ns),
        )
        assert original.stat().st_mtime_ns != original_stat.st_mtime_ns

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        _assert_retry_refused_by_job(client, resp, "source contents have changed")


def test_import_photos_carry_photo_ids_validation_400s(app_and_db, tmp_path):
    """Malformed carry lists fail at enqueue rather than crashing the
    chain hook mid-run. Rejects: non-list, non-int entries, booleans (which
    isinstance-int as True/False), zero, and negative IDs. The shape check
    runs BEFORE the parent-import binding, so a real parent isn't needed
    to fail these."""
    app, _ = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    dest = str(tmp_path / "archive")
    for bad in ("not-a-list", [1, "two"], [1, True], [0], [-3], [1.5]):
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": dest,
            "after_import": None,
            "carry_photo_ids": bad,
        })
        assert resp.status_code == 400, (bad, resp.get_json())
        assert "carry_photo_ids" in resp.get_json()["error"]


def test_import_photos_carry_photo_ids_requires_parent(app_and_db, tmp_path):
    """A carry list without ``parent_import_job_id`` is refused: without a
    parent binding an API caller could inject arbitrary positive IDs into
    the after-import chain scope (and, with after_process_move, into the
    NAS transfer's folder lookup)."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
        "carry_photo_ids": [1, 2, 3],
    })
    assert resp.status_code == 400
    error = resp.get_json()["error"]
    assert "parent_import_job_id" in error


def test_import_photos_carry_photo_ids_rejects_unlisted_ids(
        app_and_db, tmp_path):
    """Carry IDs must all come from the parent's imported or previously-
    inherited scope. A caller who names a real parent but supplies
    unrelated IDs is refused before the job is enqueued."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        parent_id = _post_import(client, _import_card(tmp_path),
                                 tmp_path / "archive", None)
        parent_result = wait_for_job_via_client(client, parent_id)["result"]
        parent_photo_ids = list(parent_result["photo_ids"])
        assert parent_photo_ids

        stray = max(parent_photo_ids) + 999
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
            "carry_photo_ids": parent_photo_ids + [stray],
        })
        assert resp.status_code == 400
        error = resp.get_json()["error"]
        assert "parent import did not land" in error
        assert str(stray) in error


def test_import_photos_parent_job_wrong_workspace_rejected(
        app_and_db, tmp_path):
    """A parent import from another workspace is refused — photos and
    folders are global, so accepting a cross-workspace parent would let a
    caller smuggle another workspace's photos into this workspace's
    after-import chain and (with after_process_move) into its NAS
    transfer's folder lookup."""
    from datetime import datetime, timedelta

    from wait import wait_for_job_via_client

    app, db = app_and_db
    original_ws = db._active_workspace_id
    other_ws = db.create_workspace("Other")
    db.commit()

    # Flask-per-request Database picks the workspace with the newest
    # last_opened_at; nudge each in turn to switch what /api/jobs/*
    # sees as active.
    now = datetime.now()
    db.workspaces.update(
        other_ws, last_opened_at=(now + timedelta(seconds=10)).isoformat())
    db.commit()
    with app.test_client() as client:
        parent_id = _post_import(client, _import_card(tmp_path),
                                 tmp_path / "archive-other", None)
        parent_result = wait_for_job_via_client(client, parent_id)["result"]
        parent_photo_ids = list(parent_result["photo_ids"])
        assert parent_photo_ids
    db.workspaces.update(
        original_ws, last_opened_at=(now + timedelta(seconds=20)).isoformat())
    db.commit()
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive-active"),
            "after_import": None,
            "parent_import_job_id": parent_id,
            "carry_photo_ids": parent_photo_ids,
        })
    assert resp.status_code == 400
    assert "different workspace" in resp.get_json()["error"]


@pytest.mark.parametrize("status", [
    "queued", "running", "pausing", "paused",
])
def test_import_photos_parent_job_must_be_terminal(
        app_and_db, tmp_path, status):
    """A retry cannot use an import that is still active as its parent.
    Active parents have incomplete results and snapshots, so accepting one
    can enqueue two imports against the same source and destination."""
    app, db = app_and_db
    runner = app._job_runner
    parent_id = f"import-active-{status}"
    with runner._lock:
        runner._jobs[parent_id] = {
            "id": parent_id,
            "type": "import",
            "status": status,
            "workspace_id": db._active_workspace_id,
            "config": {},
            "result": {},
        }

    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })

    assert resp.status_code == 409, resp.get_json()
    assert "still active" in resp.get_json()["error"]


def test_import_photos_retry_cannot_create_new_workspace(
        app_and_db, tmp_path):
    """A parent is bound to its original workspace; creating and switching
    to another workspace after validating that parent would leak carried
    photo scope across workspaces."""
    from wait import wait_for_job_via_client

    app, db = app_and_db
    original_workspace = db._active_workspace_id
    with app.test_client() as client:
        card = _import_card(tmp_path)
        parent_id = _post_import(
            client, card, tmp_path / "archive", None,
        )
        wait_for_job_via_client(client, parent_id)

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
            "new_workspace_name": "Unsafe Retry Workspace",
        })

    assert resp.status_code == 400, resp.get_json()
    assert "cannot create a new workspace" in resp.get_json()["error"]
    assert db._active_workspace_id == original_workspace


def test_import_photos_parent_job_missing_404(app_and_db, tmp_path):
    """A parent id the runner has no record of (and no history row for)
    is refused with a clear 404 rather than a silent accept."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": "not-a-real-job-id",
            "carry_photo_ids": [1],
        })
    assert resp.status_code == 404
    assert "parent_import_job_id not found" in resp.get_json()["error"]


def test_import_photos_parent_job_wrong_type_rejected(app_and_db, tmp_path):
    """A parent id that names a non-import job (e.g. a thumbnail
    generation run) can't seed an import retry — refuse with the actual
    type in the message so the caller can diagnose."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        # Need a completed non-import job with a history row.
        # /api/jobs/thumbnails is a convenient no-op when there are no
        # photos yet — it still finishes and persists a job_history row.
        resp = client.post("/api/jobs/thumbnails", json={})
        assert resp.status_code == 200, resp.get_json()
        non_import_id = resp.get_json()["job_id"]
        wait_for_job_via_client(client, non_import_id)

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [_import_card(tmp_path)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": non_import_id,
            "carry_photo_ids": [1],
        })
    assert resp.status_code == 400
    assert "must reference an import job" in resp.get_json()["error"]


def test_import_in_place_new_workspace_ignores_old_default_process(
        app_and_db, tmp_path):
    """Same regression as above, exercised through the in-place endpoint —
    both routes call _prepare_import_workspace so both had the bug."""
    app, db = app_and_db
    client = app.test_client()
    old_ws = db._active_workspace_id
    pid = db.processes.list_all()[0]["id"]
    db.workspaces.update(old_ws, config_overrides={
        "pipeline": {"default_process_id": pid},
    })
    db.commit()
    resp = client.post("/api/jobs/import-in-place", json={
        "sources": [_import_card(tmp_path)],
        "new_workspace_name": "Fresh In-Place",
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    assert config["workspace_id"] != old_ws
    assert config["after_import"] is None


def test_import_photos_validation_400s(app_and_db, tmp_path):
    app, _ = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)
    dest = str(tmp_path / "archive")

    # Missing sources.
    resp = client.post("/api/jobs/import-photos", json={"destination": dest})
    assert resp.status_code == 400
    # Missing destination.
    resp = client.post("/api/jobs/import-photos", json={"sources": [card]})
    assert resp.status_code == 400
    # Relative destination.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": "relative/archive",
    })
    assert resp.status_code == 400
    # Nonexistent source directory.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [str(tmp_path / "nope")], "destination": dest,
    })
    assert resp.status_code == 400
    # macOS app-managed library as source (pre-stat rejection).
    bundle = tmp_path / "Photos Library.photoslibrary"
    bundle.mkdir()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [str(bundle)], "destination": dest,
    })
    assert resp.status_code == 400
    assert "macos" in resp.get_json()["error"].lower()
    # Unsafe folder template.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": dest,
        "folder_template": "../escape",
    })
    assert resp.status_code == 400


def test_import_photos_rejects_destination_inside_source(app_and_db, tmp_path):
    """Destinations equal to or nested under any source path are rejected
    at enqueue. Otherwise the importer copies card files into the same
    tree it's importing, ``safe_to_format`` still flips green once
    ``copied + skipped_duplicate == discovered``, and formatting the card
    erases the supposed archive copy — silent data loss.
    """
    app, _ = app_and_db
    client = app.test_client()
    card = _import_card(tmp_path)

    # Destination equal to source.
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": card,
    })
    assert resp.status_code == 400
    assert "inside a source" in resp.get_json()["error"]

    # Destination nested under source.
    nested = os.path.join(card, "archive")
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": nested,
    })
    assert resp.status_code == 400
    assert "inside a source" in resp.get_json()["error"]

    # A symlink that resolves back inside the source must also be
    # rejected — otherwise the rule is trivially bypassed.
    symlinked_dest = tmp_path / "symlinked-archive"
    try:
        os.symlink(card, str(symlinked_dest))
    except (OSError, NotImplementedError):
        # Windows filesystems without symlink support: skip that leg.
        pass
    else:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [card], "destination": str(symlinked_dest),
        })
        assert resp.status_code == 400
        assert "inside a source" in resp.get_json()["error"]

    # A sibling destination NOT nested under the source is fine.
    sibling = str(tmp_path / "archive")
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "destination": sibling,
    })
    assert resp.status_code == 200, resp.get_json()


def test_import_photos_inconclusive_case_probe_rejects_case_collision(
    app_and_db, tmp_path,
):
    """When the case-sensitivity probe of a source cannot determine the
    filesystem's semantics (no alpha-containing entry to swap — an SD
    card whose root holds only numeric ``100``/``200``-style Nikon
    subdirectories), the containment check must fall back to case-fold.

    Otherwise, on a case-insensitive card mounted at ``/mnt/Card`` a
    destination like ``/mnt/card/archive`` differs only in case and
    resolves to the same directory as the source, but a case-sensitive
    string comparison accepts it — and ``safe_to_format`` later goes
    green even though formatting the card would erase the archive
    copy. See PR #1107 review.
    """
    import sys as _sys

    if _sys.platform in ("darwin", "win32"):
        pytest.skip(
            "Linux-only probe fallback: darwin/win32 skip the probe "
            "entirely and always case-fold."
        )

    app, _ = app_and_db
    client = app.test_client()

    # Source has only numeric-named entries: the probe has no alpha
    # character to case-swap, so it must return True (assume
    # case-insensitive) — the stricter fallback.
    source = tmp_path / "Card-BAR"
    source.mkdir()
    (source / "100").mkdir()
    (source / "200").mkdir()

    # Destination differs from the source parent only in case. On a
    # real case-insensitive card these resolve to the same directory;
    # the guard must reject the destination even though the CI
    # filesystem (ext4) treats them as distinct.
    dest = str(tmp_path / "card-bar" / "archive")

    resp = client.post("/api/jobs/import-photos", json={
        "sources": [str(source)], "destination": dest,
    })
    assert resp.status_code == 400
    assert "inside a source" in resp.get_json()["error"]


# --- POST /api/jobs/import-photos remote (SSH) archive target ------------
#
# Mirror the pipeline route's remote-target guards: accept a saved
# remote_target_id + remote_subpath, reject the bad shapes.

def _remote_import_body(card, **overrides):
    body = {
        "sources": [card],
        "remote_target_id": "nas1",
        "remote_subpath": "2026/trip",
    }
    body.update(overrides)
    return body


def test_import_photos_remote_happy_path(app_and_db, tmp_path, monkeypatch):
    """A valid remote target + subpath enqueues an import job whose config
    records the target and subpath and whose destination is the resolved
    mount path (mount_path/subpath)."""
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    client = app.test_client()
    card = _import_card(tmp_path)

    resp = client.post(
        "/api/jobs/import-photos", json=_remote_import_body(card))
    assert resp.status_code == 200, resp.get_json()
    job_id = resp.get_json()["job_id"]
    assert job_id.startswith("import-")

    assert client.get("/api/config").get_json()["ingest"]["last_import_destination"] == {
        "remote_target_id": "nas1", "remote_subpath": "2026/trip",
    }
    config = _job_config(client, job_id)
    assert config["remote_target_id"] == "nas1"
    assert config["remote_subpath"] == "2026/trip"
    # Destination recorded as the resolved local mount path.
    expected_dest = os.path.join(str(tmp_path / "mount"), "2026", "trip")
    assert config["destination"] == expected_dest
    # Snapshot the parts of the target that decide where files land so a
    # later retry can detect a Settings edit and refuse rather than
    # silently transferring to a different NAS.
    assert config["remote_target_snapshot"] == {
        "host": "nas",
        "user": "me",
        "port": 22,
        "remote_path": "/volume1/Photography",
        "mount_path": str(tmp_path / "mount"),
        "subpath": "2026/trip",
    }


def test_import_photos_local_has_no_remote_target_snapshot(
        app_and_db, tmp_path):
    """A local-destination import records ``remote_target_snapshot`` as
    None so a later retry (which is also local) compares None==None and
    doesn't spuriously reject."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)],
        "destination": str(tmp_path / "archive"),
        "after_import": None,
    })
    assert resp.status_code == 200, resp.get_json()
    config = _job_config(client, resp.get_json()["job_id"])
    assert config["remote_target_snapshot"] is None


def test_import_photos_remote_target_edit_blocks_retry(
        app_and_db, tmp_path, monkeypatch):
    """When the saved remote target has been edited since the parent run
    (host, remote_path, mount_path, port, or user), refuse the retry.
    Otherwise the retry would copy the remaining files to a different
    NAS, or (if the mount changed) skip prior successes based on the
    old catalog view while transferring failures to a new location."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    with app.test_client() as client:
        card = _import_card(tmp_path)
        first = client.post(
            "/api/jobs/import-photos", json=_remote_import_body(card))
        assert first.status_code == 200, first.get_json()
        parent_id = first.get_json()["job_id"]
        wait_for_job_via_client(client, parent_id)

        # Simulate the operator editing the target — new host, new
        # remote_path, new mount — after the failed run finished.
        _save_remote_target(
            monkeypatch,
            tmp_path,
            host="different-nas",
            remote_path="/volume2/Elsewhere",
            mount_path=str(tmp_path / "mount2"),
        )

        # Retry with parent_import_job_id should be refused because the
        # resolved current snapshot no longer matches the parent's.
        retry = client.post(
            "/api/jobs/import-photos", json=_remote_import_body(
                card, parent_import_job_id=parent_id,
            ),
        )
        assert retry.status_code == 400, retry.get_json()
        assert "remote target" in retry.get_json()["error"].lower()
        assert "changed" in retry.get_json()["error"].lower()


def test_import_photos_remote_target_unchanged_retry_ok(
        app_and_db, tmp_path, monkeypatch):
    """When the target hasn't changed, a retry with parent_import_job_id
    is accepted — same host/root/mount/subpath resolves to the same
    snapshot."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    with app.test_client() as client:
        card = _import_card(tmp_path)
        first = client.post(
            "/api/jobs/import-photos", json=_remote_import_body(card))
        assert first.status_code == 200, first.get_json()
        parent_id = first.get_json()["job_id"]
        wait_for_job_via_client(client, parent_id)

        retry = client.post(
            "/api/jobs/import-photos", json=_remote_import_body(
                card, parent_import_job_id=parent_id,
            ),
        )
        assert retry.status_code == 200, retry.get_json()


def test_import_photos_retry_rejects_unknown_source(
        app_and_db, tmp_path):
    """A retry that lists a source path the parent never enumerated is
    refused: skipping validation for unknown paths would let the retry
    import every file at that path and stream them into the after-
    import / NAS-move scope, even though the button only promises the
    parent's failed files. See PR #1387 Codex review."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    with app.test_client() as client:
        parent_card = _import_card(tmp_path)
        parent_id = _post_import(
            client, parent_card, tmp_path / "archive", None,
        )
        wait_for_job_via_client(client, parent_id)

        # Retry lists a *different* card path the parent never saw.
        (tmp_path / "rogue").mkdir()
        rogue_card = _import_card(tmp_path / "rogue")
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [rogue_card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        assert resp.status_code == 400, resp.get_json()
        assert "never enumerated" in resp.get_json()["error"]


def test_import_photos_retry_requires_every_parent_source(
        app_and_db, tmp_path):
    """A retry cannot omit one of a multi-source parent's sources.
    Otherwise it can finish and run carried processing even though failures
    from the omitted source were never retried."""
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    card_a = tmp_path / "card-a"
    card_b = tmp_path / "card-b"
    card_a.mkdir()
    card_b.mkdir()
    Image.new("RGB", (16, 16), "red").save(card_a / "A.jpg")
    Image.new("RGB", (16, 16), "blue").save(card_b / "B.jpg")

    with app.test_client() as client:
        parent = client.post("/api/jobs/import-photos", json={
            "sources": [str(card_a), str(card_b)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
        })
        assert parent.status_code == 200, parent.get_json()
        parent_id = parent.get_json()["job_id"]
        wait_for_job_via_client(client, parent_id)

        retry = client.post("/api/jobs/import-photos", json={
            "sources": [str(card_a)],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })

    assert retry.status_code == 400, retry.get_json()
    error = retry.get_json()["error"]
    assert "every source" in error
    assert str(card_b) in error


def test_import_photos_retry_rejects_second_concurrent_retry(
        app_and_db, tmp_path, monkeypatch):
    """Once one retry for a failed import is in flight, a second
    submission with the same parent (or its root ancestor) is rejected
    409 rather than racing another import + after-import chain against
    the first one. See PR #1387 Codex review."""
    import import_job
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    card = _import_card(tmp_path)
    with app.test_client() as client:
        parent_id = _post_import(
            client, card, tmp_path / "archive", None,
        )
        wait_for_job_via_client(client, parent_id)

        # Block the first retry inside run_import_job so it stays
        # active while we submit the second one. The parent already
        # finished above, so it doesn't hit this hook.
        release_first_retry = threading.Event()

        def blocking_result(job, runner, db_path, workspace_id, params):
            assert release_first_retry.wait(timeout=synchronization_timeout(5))
            return {
                "ok": True, "cancelled": False, "photo_ids": [],
                "discovered": 0, "copied": 0, "verified": 0,
                "skipped_duplicate": 0, "failed": 0,
                "safe_to_format": True, "unsafe_files": [],
                "folders": {}, "errors": [],
            }

        monkeypatch.setattr(import_job, "run_import_job", blocking_result)

        first_retry = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        assert first_retry.status_code == 200, first_retry.get_json()

        # Second retry with the same parent should be rejected 409.
        second_retry = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        assert second_retry.status_code == 409, second_retry.get_json()
        assert "already in flight" in second_retry.get_json()["error"]

        release_first_retry.set()
        wait_for_job_via_client(client, first_retry.get_json()["job_id"])


def test_import_photos_retry_rejects_second_retry_while_first_is_pausing(
        app_and_db, tmp_path, monkeypatch):
    """``pause_job`` publishes ``pausing`` immediately, but the worker
    keeps running until it reaches a checkpoint — so the first retry is
    still actively copying/writing while its public status is
    ``pausing``. Treating that state as inactive would let a second
    retry slip in and race the chained after-import / NAS move against
    the still-running first one. See PR #1387 Codex review."""
    import import_job
    from wait import wait_for_job_via_client

    app, _ = app_and_db
    card = _import_card(tmp_path)
    with app.test_client() as client:
        parent_id = _post_import(
            client, card, tmp_path / "archive", None,
        )
        wait_for_job_via_client(client, parent_id)

        # Signal from inside the worker so we know its public status
        # has advanced from ``queued`` to ``running`` before we try to
        # pause it — ``pause_job`` requires ``running``.
        first_retry_running = threading.Event()
        release_first_retry = threading.Event()

        def blocking_result(job, runner, db_path, workspace_id, params):
            first_retry_running.set()
            assert release_first_retry.wait(timeout=synchronization_timeout(5))
            return {
                "ok": True, "cancelled": False, "photo_ids": [],
                "discovered": 0, "copied": 0, "verified": 0,
                "skipped_duplicate": 0, "failed": 0,
                "safe_to_format": True, "unsafe_files": [],
                "folders": {}, "errors": [],
            }

        monkeypatch.setattr(import_job, "run_import_job", blocking_result)

        first_retry = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        assert first_retry.status_code == 200, first_retry.get_json()
        first_retry_id = first_retry.get_json()["job_id"]

        # Wait until the worker is running, then request a pause. The
        # worker is still blocked in ``blocking_result``, so the job
        # sits in ``pausing`` (never advances to ``paused``).
        assert first_retry_running.wait(timeout=synchronization_timeout(5))
        assert app._job_runner.pause_job(first_retry_id) is True
        assert app._job_runner.get(first_retry_id)["status"] == "pausing"

        second_retry = client.post("/api/jobs/import-photos", json={
            "sources": [card],
            "destination": str(tmp_path / "archive"),
            "after_import": None,
            "parent_import_job_id": parent_id,
        })
        assert second_retry.status_code == 409, second_retry.get_json()
        assert "already in flight" in second_retry.get_json()["error"]

        # The runner honors pending pauses even when the worker returns.
        # Withdraw this test's pause before allowing its fake worker to finish.
        assert client.post(f"/api/jobs/{first_retry_id}/resume").status_code == 200
        release_first_retry.set()
        finished = wait_for_job_via_client(client, first_retry_id)
        assert finished["status"] == "completed"


def test_import_photos_remote_and_destination_mutually_exclusive(
        app_and_db, tmp_path, monkeypatch):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    client = app.test_client()
    card = _import_card(tmp_path)
    resp = client.post("/api/jobs/import-photos", json=_remote_import_body(
        card, destination=str(tmp_path / "archive"),
    ))
    assert resp.status_code == 400
    assert "mutually exclusive" in resp.get_json()["error"]


def test_import_photos_remote_unknown_target_404(
        app_and_db, tmp_path, monkeypatch):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    client = app.test_client()
    card = _import_card(tmp_path)
    resp = client.post("/api/jobs/import-photos", json=_remote_import_body(
        card, remote_target_id="nope",
    ))
    assert resp.status_code == 404
    assert "not found" in resp.get_json()["error"].lower()


def test_import_photos_remote_requires_subpath(
        app_and_db, tmp_path, monkeypatch):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    client = app.test_client()
    card = _import_card(tmp_path)
    resp = client.post("/api/jobs/import-photos", json=_remote_import_body(
        card, remote_subpath="",
    ))
    assert resp.status_code == 400
    assert "remote_subpath" in resp.get_json()["error"]


def test_import_photos_remote_subpath_requires_target(
        app_and_db, tmp_path, monkeypatch):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    client = app.test_client()
    card = _import_card(tmp_path)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [card], "remote_subpath": "2026/trip",
    })
    assert resp.status_code == 400
    assert "remote_subpath requires remote_target_id" in \
        resp.get_json()["error"]


def test_import_photos_remote_rejects_traversal_subpath(
        app_and_db, tmp_path, monkeypatch):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    client = app.test_client()
    card = _import_card(tmp_path)
    for bad in ("../escape", "/absolute/path"):
        resp = client.post(
            "/api/jobs/import-photos",
            json=_remote_import_body(card, remote_subpath=bad),
        )
        assert resp.status_code == 400, bad


def test_import_photos_remote_requires_mount_path(
        app_and_db, tmp_path, monkeypatch):
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path, mount_path="")
    client = app.test_client()
    card = _import_card(tmp_path)
    resp = client.post(
        "/api/jobs/import-photos", json=_remote_import_body(card))
    assert resp.status_code == 400
    assert "mount path" in resp.get_json()["error"]


def test_import_photos_remote_requires_gnu_rsync(
        app_and_db, tmp_path, monkeypatch):
    import move as move_mod
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    monkeypatch.setattr(
        move_mod, "resolve_rsync_bin", lambda configured="": None)
    client = app.test_client()
    card = _import_card(tmp_path)
    resp = client.post(
        "/api/jobs/import-photos", json=_remote_import_body(card))
    assert resp.status_code == 400
    assert "rsync" in resp.get_json()["error"].lower()


def test_import_photos_remote_rejects_openrsync_before_enqueue(
        app_and_db, tmp_path, monkeypatch):
    """resolve_rsync_bin returns any executable file, so a user who
    explicitly sets Settings→Paths to macOS's /usr/bin/rsync (Apple
    openrsync) passes the presence check even though openrsync can't
    drive rsync-over-SSH. The route must additionally consult
    is_gnu_rsync and fail fast at enqueue instead of starting a job that
    dies mid-transfer. See PR #1113 review."""
    import move as move_mod
    app, _ = app_and_db
    _save_remote_target(monkeypatch, tmp_path)
    monkeypatch.setattr(
        move_mod, "resolve_rsync_bin",
        lambda configured="": "/usr/bin/rsync")
    monkeypatch.setattr(move_mod, "is_gnu_rsync", lambda p: False)
    client = app.test_client()
    card = _import_card(tmp_path)
    resp = client.post(
        "/api/jobs/import-photos", json=_remote_import_body(card))
    assert resp.status_code == 400
    assert "rsync" in resp.get_json()["error"].lower()


# --- after-import chaining (import/process split PR 3) ---


def _chain_card(tmp_path, n=2, name="chain-card"):
    import datetime as _dt

    card = tmp_path / name
    card.mkdir(exist_ok=True)
    for i in range(n):
        p = card / f"DSC_{i:04d}.jpg"
        Image.new("RGB", (16, 16), "red").save(str(p))
        ts = _dt.datetime(2026, 7, 3, 10, i).timestamp()
        os.utime(str(p), (ts, ts))
    return card


def _assert_retry_refused_by_job(client, resp, phrase):
    """The retry's job refused it before copying anything.

    Checks that read files (carried photos, the card) run in the job, so a
    refused retry is a failed job whose result says the import never
    started, which leaves its parent retryable.
    """
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"], wait_for_history=True)
    assert job["status"] == "failed", job
    assert job["result"]["import_not_started"] is True, job["result"]
    assert phrase in job["result"]["error"], job["result"]
    assert not job["result"].get("photo_ids"), job["result"]
    return job


def _post_import(client, card, archive, after_import="omit"):
    body = {"sources": [str(card)], "destination": str(archive)}
    if after_import != "omit":
        body["after_import"] = after_import
    resp = client.post("/api/jobs/import-photos", json=body)
    assert resp.status_code == 200, resp.get_json()
    return resp.get_json()["job_id"]


def test_import_chains_process_job(app_and_db, tmp_path):
    """A successful import with after_import set enqueues a process job
    scoped to exactly the imported photos, and links the two in history."""
    from wait import wait_for_job_via_client

    app, db = app_and_db
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        quick_look_id = next(
            pr["id"] for pr in db.processes.list_all()
            if pr["name"] == "Quick look")
        job_id = _post_import(client, card, tmp_path / "arch", quick_look_id)
        job = wait_for_job_via_client(client, job_id)
        res = job["result"]
        assert res.get("process_job_id"), res
        assert "after_import_skipped" not in res

        pj = client.get(f"/api/jobs/{res['process_job_id']}").get_json()
        assert pj["config"]["process_id"] == quick_look_id
        assert pj["parent_job_id"] == job_id
        assert pj["origin"] == "user"
        col_id = pj["config"]["collection_id"]
        assert res["collection_id"] == col_id
        assert res["collection_name"].startswith("Import ")
        photos = db.collections.get_photos(col_id, per_page=999999)
        assert sorted(p["id"] for p in photos) == sorted(res["photo_ids"])


def test_import_retry_chains_carried_photo_ids(app_and_db, tmp_path):
    """A recovery-retry import carries forward the original run's successful
    photo IDs so the chained process runs on the complete original scope,
    not only the files this retry newly landed.

    Reproduction of the P1 bug: the original run had 1 file failed, so its
    ``_chain_after_import`` returned early on ``not ok`` — nothing was
    processed. On retry, ``skip_duplicates`` is forced True, so the
    previously-successful files are excluded from ``photo_ids`` (they are
    now duplicates). Without ``carry_photo_ids`` the retry's collection
    holds only the newly-recovered files and the previously-successful
    ones stay unprocessed forever.
    """
    from wait import wait_for_job_via_client

    app, db = app_and_db
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all()
        if pr["name"] == "Quick look")
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        # Land the seed files successfully. In production this would be
        # the "984 succeeded" from a partially-failed run; here we
        # simulate the "previously-imported" set by running a complete
        # import first, then use those IDs as the carry list for the
        # follow-up retry.
        first = _post_import(client, card, tmp_path / "arch", None)
        first_result = wait_for_job_via_client(client, first)["result"]
        seed_ids = list(first_result["photo_ids"])
        assert seed_ids, first_result

        # Re-import the same card with skip_duplicates=True and a
        # non-empty carry list. Every card file dedupes (skipped_duplicate),
        # photo_ids is empty, but carry_photo_ids reintroduces the seed
        # scope for the chain — the recovery-retry codepath.
        # parent_import_job_id binds the carry list to the first run so
        # the server can validate that every carry ID actually came from
        # a real parent import (the security check that prevents
        # arbitrary-ID injection).
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "after_import": quick_look_id,
            "skip_duplicates": True,
            "parent_import_job_id": first,
            "carry_photo_ids": seed_ids,
        })
        assert resp.status_code == 200, resp.get_json()
        retry_id = resp.get_json()["job_id"]
        retry_job = wait_for_job_via_client(client, retry_id)
        retry_result = retry_job["result"]

        # The retry itself imported nothing (all files dedupe), but the
        # chain must fire because carry_photo_ids brought the original
        # scope back in.
        assert retry_result.get("photo_ids") == []
        assert sorted(retry_result.get("carried_photo_ids") or []) == \
            sorted(seed_ids)
        assert retry_result.get("process_job_id"), retry_result
        assert retry_result.get("after_import_skipped") is None
        assert retry_result.get("collection_id")
        col_id = retry_result["collection_id"]
        photos = db.collections.get_photos(col_id, per_page=999999)
        # The collection must cover the original scope so quick-look runs
        # against every photo the user intended to import.
        assert sorted(p["id"] for p in photos) == sorted(seed_ids)


def test_interrupted_import_resumes_with_the_photos_it_landed(
    app_and_db, tmp_path, monkeypatch,
):
    """An import a restart cut short keeps, on its interrupted history row,
    the photos it had landed (via the checkpointed ``partial_result``). The
    Jobs page's Resume sends them as the carry list: the resume copies
    nothing again, finishes their working copies, and chains the
    after-import process over them.
    """
    import import_job
    import scanner
    from jobs import INTERRUPTED_BY_RESTART

    app, db = app_and_db
    runner = app._job_runner
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all()
        if pr["name"] == "Quick look")
    card = _chain_card(tmp_path)
    archive = tmp_path / "arch"

    partials = {}
    real_publish = import_job.resume._publish_resume_scope

    def recording_publish(job, db_, state, source_snapshots, runner=None, **kw):
        published = real_publish(
            job, db_, state, source_snapshots, runner=runner, **kw)
        partials[job["id"]] = job["partial_result"]
        return published

    patch_import_job(monkeypatch, "_publish_resume_scope", recording_publish)

    with app.test_client() as client:
        parent_id = _post_import(client, card, archive, quick_look_id)
        parent = wait_for_job_via_client(client, parent_id)
        final = parent["result"]
        wait_for_job_via_client(client, final["process_job_id"])

        # The last checkpointable scope matches what the finished run
        # reports, so a resume sees exactly what a retry would.
        partial = partials[parent_id]
        assert partial["photo_ids"] == final["photo_ids"] and partial["photo_ids"]
        assert partial["photo_fingerprints"] == final["photo_fingerprints"]
        assert partial["source_snapshots"] == final["source_snapshots"]

        # The interrupted run never reached its working-copy pass.
        seed_ids = partial["photo_ids"]
        db.conn.execute(
            "UPDATE photos SET working_copy_path = NULL WHERE id IN (%s)"
            % ",".join("?" * len(seed_ids)),
            seed_ids,
        )
        db.conn.commit()
        # Replay the crash: the row holds the checkpoint, the process is
        # gone, and the next start's sweep marks it interrupted.
        _interrupt_import_row(app, db, parent_id, partial)
        row = next(
            h for h in client.get("/api/jobs/history").get_json()
            if h["id"] == parent_id
        )
        assert row["status"] == "failed"
        assert row["result"]["interrupted"] is True
        assert row["result"]["error"] == INTERRUPTED_BY_RESTART
        assert row["result"]["photo_ids"] == seed_ids

        wc_scopes = []
        monkeypatch.setattr(
            scanner, "_extract_working_copies",
            lambda db_, vireo_dir, **kw: wc_scopes.append(kw.get("scope")),
        )
        monkeypatch.setattr(
            scanner.scan_run, "_extract_working_copies",
            lambda db_, vireo_dir, **kw: wc_scopes.append(kw.get("scope")),
        )
        monkeypatch.setattr(
            scanner.working_copies, "_extract_working_copies",
            lambda db_, vireo_dir, **kw: wc_scopes.append(kw.get("scope")),
        )
        # The body the Jobs page's importRetryBody builds for this row.
        cfg = row["config"]
        resp = client.post("/api/jobs/import-photos", json={
            "sources": cfg["sources"],
            "destination": cfg["destination"],
            "recursive": True,
            "folder_template": cfg["folder_template"],
            "file_types": cfg["file_types"],
            "skip_duplicates": cfg["skip_duplicates"],
            "after_import": cfg["after_import"],
            "parent_import_job_id": parent_id,
            "carry_photo_ids": row["result"]["photo_ids"],
            "local_processing": False,
            "defer_nas_transfer": False,
        })
        assert resp.status_code == 200, resp.get_json()
        resumed = wait_for_job_via_client(client, resp.get_json()["job_id"])
        result = resumed["result"]

        assert result["copied"] == 0
        assert result["photo_ids"] == []
        assert sorted(result["carried_photo_ids"]) == sorted(seed_ids)
        assert result.get("process_job_id"), result
        assert sorted(
            p["id"] for p in db.collections.get_photos(
                result["collection_id"], per_page=999999)
        ) == sorted(seed_ids)
        seed_folders = {
            r["path"] for r in db.conn.execute(
                "SELECT DISTINCT f.path FROM photos p "
                "JOIN folders f ON f.id = p.folder_id WHERE p.id IN (%s)"
                % ",".join("?" * len(seed_ids)),
                seed_ids,
            )
        }
        assert wc_scopes, "the resume must finish the carried working copies"
        assert {d for d, _mode in wc_scopes[0]} == seed_folders


def test_interrupted_import_resume_tags_the_carried_photos(
    app_and_db, tmp_path, monkeypatch,
):
    """Codex PR #1842 P1: when an import with common tags is
    interrupted after landing a batch, the parent dies before the
    post-``run_import_job`` tag apply, so its photos are cataloged
    without their requested tags. The resume forces
    ``skip_duplicates=true``, so those photos are absent from
    ``result["photo_ids"]``; if the tag apply only saw the newly
    imported ids, every photo landed before the restart would silently
    miss the tags. The resume must apply the tags to the union of
    newly imported and carried ids.
    """
    import import_job
    import scanner
    from jobs import INTERRUPTED_BY_RESTART

    app, db = app_and_db
    runner = app._job_runner
    card = _chain_card(tmp_path)
    archive = tmp_path / "arch"
    tag_name = "Kenya trip"

    partials = {}
    real_publish = import_job.resume._publish_resume_scope

    def recording_publish(job, db_, state, source_snapshots, runner=None, **kw):
        published = real_publish(
            job, db_, state, source_snapshots, runner=runner, **kw)
        partials[job["id"]] = job["partial_result"]
        return published

    patch_import_job(monkeypatch, "_publish_resume_scope", recording_publish)

    with app.test_client() as client:
        # Parent import with common tags, no chained after-import so the
        # test doesn't need a saved process for this leg.
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(archive),
            "after_import": None,
            "tags": [tag_name],
        })
        assert resp.status_code == 200, resp.get_json()
        parent_id = resp.get_json()["job_id"]
        # The job reads as finished before its thread writes the final
        # history row; wait for that write to land, or _persist_job can
        # commit the completed result AFTER the sweep replays the crash,
        # reverting the row so the resume sees a completed parent and
        # never tags the carried photos (`_interrupted_parent_resume`
        # returns None; owed stays empty).
        parent = wait_for_job_via_client(client, parent_id, wait_for_history=True)
        final = parent["result"]
        assert final["photo_ids"]

        # Simulate the parent dying BEFORE its post-import tag apply:
        # strip the tag rows the completed parent added, so we start
        # the resume from the state an interrupted parent would leave.
        keyword_id = db.conn.execute(
            "SELECT id FROM keywords WHERE name = ?", (tag_name,),
        ).fetchone()["id"]
        db.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(final["photo_ids"])),
            final["photo_ids"],
        )
        db.conn.commit()

        # Replay the crash on the parent row so the sweep marks it
        # interrupted with its landed ``photo_ids`` (partials was
        # captured by the recording publish).
        partial = partials[parent_id]
        with runner._lock:
            runner._jobs.pop(parent_id)
        db.conn.execute(
            "UPDATE job_history SET status = 'running', result = ? "
            "WHERE id = ?",
            (json.dumps(partial), parent_id),
        )
        seed_ids = partial["photo_ids"]
        db.conn.execute(
            "UPDATE photos SET working_copy_path = NULL WHERE id IN (%s)"
            % ",".join("?" * len(seed_ids)),
            seed_ids,
        )
        db.conn.commit()
        runner._history.startup_sweep(db)
        db.conn.commit()
        row = next(
            h for h in client.get("/api/jobs/history").get_json()
            if h["id"] == parent_id
        )
        assert row["status"] == "failed"
        assert row["result"]["interrupted"] is True
        assert row["result"]["error"] == INTERRUPTED_BY_RESTART

        # Skip the working-copy pass — it isn't what this test covers.
        monkeypatch.setattr(
            scanner, "_extract_working_copies",
            lambda db_, vireo_dir, **kw: None,
        )
        monkeypatch.setattr(
            scanner.scan_run, "_extract_working_copies",
            lambda db_, vireo_dir, **kw: None,
        )
        monkeypatch.setattr(
            scanner.working_copies, "_extract_working_copies",
            lambda db_, vireo_dir, **kw: None,
        )
        cfg = row["config"]
        resp = client.post("/api/jobs/import-photos", json={
            "sources": cfg["sources"],
            "destination": cfg["destination"],
            "recursive": True,
            "folder_template": cfg["folder_template"],
            "file_types": cfg["file_types"],
            "skip_duplicates": True,
            "after_import": cfg["after_import"],
            "tags": cfg["tags"],
            "parent_import_job_id": parent_id,
            "carry_photo_ids": row["result"]["photo_ids"],
            "local_processing": False,
            "defer_nas_transfer": False,
        })
        assert resp.status_code == 200, resp.get_json()
        resumed = wait_for_job_via_client(client, resp.get_json()["job_id"])
        result = resumed["result"]

        # The resume copies nothing new (all files skipped as
        # duplicates) — ``photo_ids`` is empty — but the carried photos
        # still get the tag.
        assert result["photo_ids"] == []
        assert sorted(result["carried_photo_ids"]) == sorted(seed_ids)
        assert result["tagging"]["tagged_photos"] == len(seed_ids), (
            result["tagging"]
        )
        for pid in seed_ids:
            names = {row["name"] for row in db.photo_keywords.get_for_photo(pid)}
            assert tag_name in names, (pid, names)
        # ``keyword_id`` didn't change under us — the tag apply must
        # reuse the same keyword rather than create a shadow.
        current_kw = db.conn.execute(
            "SELECT id FROM keywords WHERE name = ?", (tag_name,),
        ).fetchone()["id"]
        assert current_kw == keyword_id


def _interrupt_import_row(app, db, job_id, result, *, chained=False):
    """Replay a crash: the history row holds ``result`` as its last
    checkpoint, the process is gone, and the next start sweeps it. Unless
    ``chained``, the crash came before the import chained its processing
    run, so that run never existed."""
    runner = app._job_runner
    # The job reads as finished before its thread writes the final history
    # row; let that land first, or it overwrites the replayed checkpoint
    # below and the sweep never sees an interrupted row.
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    with runner._lock:
        chained_ids = [
            jid for jid, j in runner._jobs.items()
            if j.get("parent_job_id") == job_id
        ]
    # Let each chained run land its final history row first, or it could
    # write it back after the delete below.
    for other_id in chained_ids:
        wait_for_job_via_runner(runner, other_id, wait_for_history=True)
    with runner._lock:
        runner._jobs.pop(job_id, None)
        if not chained:
            for other_id in chained_ids:
                runner._jobs.pop(other_id, None)
    if not chained:
        db.conn.execute(
            "DELETE FROM job_history WHERE parent_job_id = ?",
            (job_id,),
        )
    db.conn.execute(
        "UPDATE job_history SET status = 'running', result = ? WHERE id = ?",
        (json.dumps(result), job_id),
    )
    db.conn.commit()
    runner._history.startup_sweep(db)
    db.conn.commit()


def _photo_paths(db, photo_ids):
    return sorted(
        os.path.normpath(os.path.join(r["path"], r["filename"]))
        for r in db.conn.execute(
            "SELECT f.path, p.filename FROM photos p "
            "JOIN folders f ON f.id = p.folder_id WHERE p.id IN (%s)"
            % ",".join("?" * len(photo_ids)),
            list(photo_ids),
        )
    )


def _resume_body(client, parent_id):
    row = next(
        h for h in client.get("/api/jobs/history").get_json()
        if h["id"] == parent_id
    )
    assert row["result"]["interrupted"] is True
    cfg = row["config"]
    return {
        "sources": cfg["sources"],
        "destination": cfg["destination"],
        "folder_template": cfg["folder_template"],
        "file_types": cfg["file_types"],
        "skip_duplicates": True,
        "after_import": cfg["after_import"],
        "tags": cfg["tags"],
        "parent_import_job_id": parent_id,
        "carry_photo_ids": row["result"]["photo_ids"],
    }


def test_resume_recovers_landings_its_parent_checkpoint_missed(
    app_and_db, tmp_path,
):
    """A kill between a batch's catalog commit and the next checkpoint
    leaves photos cataloged but missing from the interrupted row's
    ``photo_ids``. The resume skips their files as duplicates, and must
    still carry them: the parent recorded their destination paths before
    cataloging them, and a twin at one of those paths is its landing.
    """
    app, db = app_and_db
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all()
        if pr["name"] == "Quick look")
    card = _chain_card(tmp_path, n=4)
    for i, color in enumerate(("red", "green", "blue", "white")):
        path = card / f"DSC_{i:04d}.jpg"
        stat = path.stat()
        Image.new("RGB", (16, 16), color).save(str(path))
        os.utime(str(path), (stat.st_atime, stat.st_mtime))
    with app.test_client() as client:
        parent_id = _post_import(client, card, tmp_path / "arch", quick_look_id)
        final = wait_for_job_via_client(client, parent_id)["result"]
        wait_for_job_via_client(client, final["process_job_id"])
        landed = sorted(final["photo_ids"])
        assert len(landed) == 4
        # The checkpoint recorded only the first two ids before the kill,
        # but every landed path (paths are recorded before cataloging).
        recorded, missed = landed[:2], landed[2:]
        assert sorted(final["landed_files"]) == _photo_paths(db, landed)
        _interrupt_import_row(app, db, parent_id, {
            "landed_files": final["landed_files"],
            "photo_ids": recorded,
            "photo_fingerprints": {
                str(pid): final["photo_fingerprints"][str(pid)]
                for pid in recorded
            },
            "source_snapshots": final["source_snapshots"],
        })

        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()
        result = wait_for_job_via_client(
            client, resp.get_json()["job_id"])["result"]

        assert result["copied"] == 0
        assert result["recovered_photo_ids"] == missed
        assert sorted(result["carried_photo_ids"]) == landed
        assert result.get("process_job_id"), result
        assert sorted(
            p["id"] for p in db.collections.get_photos(
                result["collection_id"], per_page=999999)
        ) == landed
        # Codex PR #1842 P2: every recovered id gets an expected
        # fingerprint on the result too. Without this a later retry
        # would land in the ``expected is None`` branch of
        # ``_validate_parent_import_job`` and accept an unrelated row
        # whose id SQLite reused after a delete.
        fingerprints = result.get("photo_fingerprints") or {}
        for pid in missed:
            assert str(pid) in fingerprints, (pid, fingerprints)

        # A later retry of this resume may carry the recovered photos:
        # the resume isn't interrupted, so it can't recover them again.
        body = _resume_body(client, parent_id)
        body["parent_import_job_id"] = resp.get_json()["job_id"]
        body["carry_photo_ids"] = result["recovered_photo_ids"]
        retry = client.post("/api/jobs/import-photos", json=body)
        assert retry.status_code == 200, retry.get_json()
        wait_for_job_via_client(client, retry.get_json()["job_id"])


def test_resume_recovers_only_its_parents_own_landings(
    app_and_db, tmp_path,
):
    """Recovery is bound to the rows the interrupted import landed, not to
    anything newer: another import that catalogs the same card files
    under the destination afterwards (here into a different subfolder)
    has twins the resume skips past, and none of them join its scope."""
    app, db = app_and_db
    card = _chain_card(tmp_path)
    archive = tmp_path / "arch"
    with app.test_client() as client:
        parent_id = _post_import(client, card, archive)
        parent = wait_for_job_via_client(client, parent_id)["result"]
        own = sorted(parent["photo_ids"])
        assert own

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(archive),
            "folder_template": "other/%Y",
            "skip_duplicates": False,
        })
        assert resp.status_code == 200, resp.get_json()
        other = wait_for_job_via_client(
            client, resp.get_json()["job_id"])["result"]
        assert other["photo_ids"] and not set(other["photo_ids"]) & set(own)

        # The parent's checkpoint lost every id but kept its paths.
        _interrupt_import_row(app, db, parent_id, {
            "landed_files": parent["landed_files"],
            "photo_ids": [],
            "photo_fingerprints": {},
            "source_snapshots": parent["source_snapshots"],
        })
        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()
        result = wait_for_job_via_client(
            client, resp.get_json()["job_id"])["result"]
        assert result["recovered_photo_ids"] == own


def test_resume_of_an_interrupted_retry_leaves_inherited_tags_alone(
    app_and_db, tmp_path,
):
    """A resume replays the tag/GPS pass only for photos its interrupted
    parent owed it. When that parent was itself a retry, the photos it
    inherited were tagged by the import that landed them; re-tagging them
    would undo the user's edits since (and re-resolving GPS would
    overwrite a corrected location)."""
    app, db = app_and_db
    card = _chain_card(tmp_path)
    tag_name = "Kenya trip"
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "tags": [tag_name],
        })
        assert resp.status_code == 200, resp.get_json()
        first_id = resp.get_json()["job_id"]
        first = wait_for_job_via_client(client, first_id)["result"]
        inherited = first["photo_ids"]
        assert inherited

        # A retry of the first import carries its photos; a restart
        # interrupts the retry before it lands anything of its own.
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "tags": [tag_name],
            "skip_duplicates": True,
            "parent_import_job_id": first_id,
            "carry_photo_ids": inherited,
        })
        assert resp.status_code == 200, resp.get_json()
        retry_id = resp.get_json()["job_id"]
        retry = wait_for_job_via_client(client, retry_id)["result"]
        _interrupt_import_row(app, db, retry_id, {
            "landed_files": {},
            "photo_ids": [],
            "photo_fingerprints": {},
            "source_snapshots": retry["source_snapshots"],
        })
        # The user removes the tag after the first import.
        db.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(inherited)),
            inherited,
        )
        db.conn.commit()

        body = _resume_body(client, retry_id)
        body["carry_photo_ids"] = inherited
        resp = client.post("/api/jobs/import-photos", json=body)
        assert resp.status_code == 200, resp.get_json()
        resumed = wait_for_job_via_client(
            client, resp.get_json()["job_id"])["result"]
        assert sorted(resumed["carried_photo_ids"]) == sorted(inherited)
        tagged = db.conn.execute(
            "SELECT COUNT(*) FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(inherited)),
            inherited,
        ).fetchone()[0]
        assert tagged == 0


def test_tag_pass_cut_short_is_not_marked_applied(
    app_and_db, tmp_path, monkeypatch,
):
    """Stop during the tag/GPS pass leaves work owed, so the import must
    not mark ``tags_applied``: a resume after a restart would skip it."""
    from services.imports import ImportService

    def stopped_tag_pass(self, workspace_id, photo_ids, tags,
                         location_choices, result, **kw):
        result["cancelled"] = True

    monkeypatch.setattr(ImportService, "_apply_import_tags", stopped_tag_pass)
    app, _db = app_and_db
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "tags": ["Kenya trip"],
        })
        assert resp.status_code == 200, resp.get_json()
        job_id = resp.get_json()["job_id"]
        wait_for_job_via_client(client, job_id)
        with app._job_runner._lock:
            marks = app._job_runner._jobs[job_id]["partial_result"]
        assert "tags_applied" not in marks
        # The cancelled run skipped its chain, so it stays resumable.
        assert "chained" not in marks


def test_tag_pass_with_failures_is_not_marked_applied(
    app_and_db, tmp_path, monkeypatch,
):
    """Failed tags or locations are still owed, so no ``tags_applied``."""
    from services.imports import ImportService

    def failing_tag_pass(self, workspace_id, photo_ids, tags,
                         location_choices, result, **kw):
        result["tagging"] = {"errors": ["Kenya trip: database is locked"]}

    monkeypatch.setattr(ImportService, "_apply_import_tags", failing_tag_pass)
    app, _db = app_and_db
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        job_id = _post_import(client, card, tmp_path / "arch")
        wait_for_job_via_client(client, job_id)
        with app._job_runner._lock:
            marks = app._job_runner._jobs[job_id]["partial_result"]
        assert "tags_applied" not in marks


def test_interrupted_parent_owes_tags_only_for_its_own_landings():
    """A retry with duplicate skipping off adopts its carried files, so
    they show up in its ``photo_ids``; if it's interrupted, those were
    tagged by their own import and aren't owed again. Ids it inherited
    as untagged still are."""
    from services.imports import ImportService

    resume = ImportService._interrupted_parent_resume(
        {"carry_photo_ids": [1, 2], "untagged_photo_ids": [2]},
        {"interrupted": True, "photo_ids": [1, 2, 3]},
    )
    assert resume["untagged_ids"] == [2, 3]


def test_resume_skips_post_import_steps_its_parent_finished(
    app_and_db, tmp_path,
):
    """The import marks each post-import step on its checkpoint as it
    finishes. A parent that applied its tags before the restart must not
    have them re-applied (the user may have edited them since)."""
    app, db = app_and_db
    card = _chain_card(tmp_path)
    tag_name = "Kenya trip"
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "tags": [tag_name],
        })
        assert resp.status_code == 200, resp.get_json()
        parent_id = resp.get_json()["job_id"]
        parent = wait_for_job_via_client(client, parent_id)["result"]
        own = parent["photo_ids"]
        with app._job_runner._lock:
            marks = app._job_runner._jobs[parent_id]["partial_result"]
        assert marks["tags_applied"] is True and marks["chained"] is True
        # Chained carries the final result, so a row the restart caught
        # right after it still offers an ordinary retry of failed files.
        assert marks["failed"] == parent["failed"]
        assert marks["photo_ids"] == parent["photo_ids"]

        _interrupt_import_row(app, db, parent_id, {
            "landed_files": parent["landed_files"],
            "photo_ids": own,
            "photo_fingerprints": parent["photo_fingerprints"],
            "source_snapshots": parent["source_snapshots"],
            "tags_applied": True,
        })
        db.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(own)),
            own,
        )
        db.conn.commit()
        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()
        wait_for_job_via_client(client, resp.get_json()["job_id"])
        tagged = db.conn.execute(
            "SELECT COUNT(*) FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(own)),
            own,
        ).fetchone()[0]
        assert tagged == 0


def test_resume_refuses_a_parent_that_already_chained_processing(
    app_and_db, tmp_path,
):
    """A restart after the import queued its processing run, but before
    its ``chained`` mark reached the row, must not resume: the queued run
    records ``chained_from``, and resuming would process the photos
    twice."""
    app, db = app_and_db
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all()
        if pr["name"] == "Quick look")
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        parent_id = _post_import(client, card, tmp_path / "arch", quick_look_id)
        parent = wait_for_job_via_client(client, parent_id)["result"]
        wait_for_job_via_client(client, parent["process_job_id"])
        _interrupt_import_row(app, db, parent_id, {
            "landed_files": parent["landed_files"],
            "photo_ids": parent["photo_ids"],
            "photo_fingerprints": parent["photo_fingerprints"],
            "source_snapshots": parent["source_snapshots"],
            "tags_applied": True,
        }, chained=True)
        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 409, resp.get_json()
        assert "nothing to resume" in resp.get_json()["error"]


def test_resume_allows_a_parent_whose_chained_pipeline_never_started(
    app_and_db, tmp_path,
):
    """When both pipeline slots were occupied at chain-enqueue time, the
    child pipeline sat queued in ``job_history`` until a Vireo restart.
    ``JobRunner._startup_sweep`` fails such rows with a ``never_started``
    marker; the parent's processing never ran, so Resume must still
    offer to run it. Refusing would strand the processing permanently.
    """
    app, db = app_and_db
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all()
        if pr["name"] == "Quick look")
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        parent_id = _post_import(client, card, tmp_path / "arch", quick_look_id)
        parent = wait_for_job_via_client(client, parent_id)["result"]
        # Let the chained pipeline actually finish before we replay a
        # crash on the parent alone — otherwise the runner would race
        # with our sweep replay below.
        wait_for_job_via_client(client, parent["process_job_id"])
        _interrupt_import_row(app, db, parent_id, {
            "landed_files": parent["landed_files"],
            "photo_ids": parent["photo_ids"],
            "photo_fingerprints": parent["photo_fingerprints"],
            "source_snapshots": parent["source_snapshots"],
            "tags_applied": True,
        })
        # Replay the sweep marker _startup_sweep writes for a chained
        # pipeline that was queued when Vireo crashed: same status,
        # same ``chained_from``, same ``never_started`` on the result.
        db.conn.execute(
            "INSERT INTO job_history "
            "(id, type, status, parent_job_id, result, workspace_id) "
            "VALUES (?, 'pipeline', 'failed', ?, ?, ?)",
            (
                f"never-started-{parent_id}",
                parent_id,
                json.dumps({
                    "error": "Interrupted by Vireo restart",
                    "interrupted": True,
                    "never_started": True,
                    "last_progress_at": None,
                }),
                db._active_workspace_id,
            ),
        )
        db.conn.commit()
        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()


def _interrupted_tagged_import(app, db, client, tmp_path, tag_name):
    """Run a tagged import and replay a restart that cut it short before
    its tag pass; return ``(parent_id, its photo ids)``."""
    card = _chain_card(tmp_path)
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [str(card)],
        "destination": str(tmp_path / "arch"),
        "tags": [tag_name],
    })
    assert resp.status_code == 200, resp.get_json()
    parent_id = resp.get_json()["job_id"]
    parent = wait_for_job_via_client(client, parent_id)["result"]
    own = parent["photo_ids"]
    assert own
    _interrupt_import_row(app, db, parent_id, {
        "landed_files": parent["landed_files"],
        "photo_ids": own,
        "photo_fingerprints": parent["photo_fingerprints"],
        "source_snapshots": parent["source_snapshots"],
    })
    return parent_id, own


def _tagged_count(db, photo_ids):
    return db.conn.execute(
        "SELECT COUNT(*) FROM photo_keywords WHERE photo_id IN (%s)"
        % ",".join("?" * len(photo_ids)),
        photo_ids,
    ).fetchone()[0]


def _untag(db, photo_ids):
    """Remove the tags, as a restart before the parent's tag pass leaves them."""
    db.conn.execute(
        "DELETE FROM photo_keywords WHERE photo_id IN (%s)" % ",".join("?" * len(photo_ids)),
        photo_ids,
    )
    db.conn.commit()


def _block_carried_photo_check(monkeypatch):
    """Hold the retry job inside its carried-photo check until released.

    Returns ``(entered, release, threads)``; ``threads`` names the thread
    of each call.
    """
    from services.imports import ImportService

    original = ImportService._capture_photo_fingerprints_for_ids
    entered, release, threads = threading.Event(), threading.Event(), []

    def blocking_capture(service, catalog, ids, on_file=None, remote=None):
        threads.append(threading.current_thread().name)
        entered.set()
        assert release.wait(synchronization_timeout(10))
        return original(service, catalog, ids, on_file)

    monkeypatch.setattr(ImportService, "_capture_photo_fingerprints_for_ids", blocking_capture)
    return entered, release, threads


def test_retry_request_returns_before_its_job_reads_the_carried_photos(
    app_and_db, tmp_path, monkeypatch,
):
    """On 2026-12-07 a retry request hashed 903 carried photos through a
    stalled NAS share before it created a job, and held the workspace
    for 33 to 44 minutes. The request must return a job id at once and
    leave that reading to the job, where Pause and Cancel reach it."""
    app, db = app_and_db
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(app, db, client, tmp_path, "trip")
        body = _resume_body(client, parent_id)
        _untag(db, own)
        entered, release, threads = _block_carried_photo_check(monkeypatch)
        try:
            resp = client.post("/api/jobs/import-photos", json=body)
            assert resp.status_code == 200, resp.get_json()
            job_id = resp.get_json()["job_id"]
            assert entered.wait(synchronization_timeout(10))
            live = client.get(f"/api/jobs/{job_id}").get_json()
            assert live["status"] == "running", live
            assert [step["id"] for step in live["steps"]] == ["retry-check"]
        finally:
            release.set()
        finished = wait_for_job_via_client(client, job_id, wait_for_history=True)
        assert finished["status"] == "completed", finished
        assert threading.current_thread().name not in threads
        assert _tagged_count(db, own) == len(own)


def test_retry_job_refuses_a_carried_photo_whose_bytes_changed(app_and_db, tmp_path):
    """A carried photo overwritten at its path since the parent ran is
    refused by the job before it tags, copies or processes anything, and
    the parent can still be retried."""
    app, db = app_and_db
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(app, db, client, tmp_path, "trip")
        body = _resume_body(client, parent_id)
        _untag(db, own)
        folder, filename = db.conn.execute(
            "SELECT f.path, p.filename FROM photos p JOIN folders f ON f.id = p.folder_id WHERE p.id = ?",
            (own[0],),
        ).fetchone()
        Image.new("RGB", (24, 24), "green").save(os.path.join(folder, filename))

        job = _assert_retry_refused_by_job(
            client, client.post("/api/jobs/import-photos", json=body),
            "carry_photo_ids no longer matches",
        )
        assert str(own[0]) in job["result"]["error"]
        assert job["steps"][0]["status"] == "failed"
        assert _tagged_count(db, own) == 0
        with app._job_runner.admission_guard():
            app._job_runner._jobs.pop(job["id"], None)
        again = client.post("/api/jobs/import-photos", json=body)
        assert again.status_code == 200, again.get_json()
        wait_for_job_via_client(client, again.get_json()["job_id"], wait_for_history=True)


def test_retry_job_cancelled_while_checking_carried_photos_starts_nothing(
    app_and_db, tmp_path, monkeypatch,
):
    app, db = app_and_db
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(app, db, client, tmp_path, "trip")
        body = _resume_body(client, parent_id)
        _untag(db, own)
        entered, release, _ = _block_carried_photo_check(monkeypatch)
        try:
            resp = client.post("/api/jobs/import-photos", json=body)
            assert resp.status_code == 200, resp.get_json()
            job_id = resp.get_json()["job_id"]
            assert entered.wait(synchronization_timeout(10))
            cancel = client.post(f"/api/jobs/{job_id}/cancel")
            assert cancel.status_code == 200, cancel.get_json()
        finally:
            release.set()
        job = wait_for_job_via_client(client, job_id, wait_for_history=True)
        assert job["status"] == "cancelled", job
        assert job["result"]["import_not_started"] is True
        assert _tagged_count(db, own) == 0


def test_retry_stopped_by_a_restart_while_checking_keeps_the_card_snapshot(
    app_and_db, tmp_path, monkeypatch,
):
    """A restart during Check the retry leaves only the running row's last
    checkpoint. That row must already hold the card snapshot the retry
    inherited, or a retry of the interrupted retry skips the source check
    and imports a different card mounted at the same path."""
    app, db = app_and_db
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(app, db, client, tmp_path, "trip")
        parent_snapshots = next(
            h for h in client.get("/api/jobs/history").get_json() if h["id"] == parent_id
        )["result"]["source_snapshots"]
        body = _resume_body(client, parent_id)
        _untag(db, own)
        entered, release, _ = _block_carried_photo_check(monkeypatch)
        try:
            resp = client.post("/api/jobs/import-photos", json=body)
            assert resp.status_code == 200, resp.get_json()
            retry_id = resp.get_json()["job_id"]
            assert entered.wait(synchronization_timeout(10))
            row = db.conn.execute(
                "SELECT status, result FROM job_history WHERE id = ?", (retry_id,),
            ).fetchone()
            assert row["status"] == "running"
            held = json.loads(row["result"])
            assert held["source_snapshots"] == parent_snapshots, held
        finally:
            release.set()
        # Replay a restart that stopped the retry while it was held.
        _interrupt_import_row(app, db, retry_id, held)

        card = Path(body["sources"][0])
        Image.new("RGB", (16, 16), "blue").save(str(card / "IMG_NEW.jpg"))
        again = dict(body, parent_import_job_id=retry_id)
        again.pop("carry_photo_ids")
        _assert_retry_refused_by_job(
            client, client.post("/api/jobs/import-photos", json=again),
            "source contents have changed",
        )
        assert not list(Path(body["destination"]).rglob("IMG_NEW.jpg"))


def test_retry_checks_save_the_relocated_scope_on_the_running_row(app_and_db):
    """A resume of a retry reads the retry's saved config, so the scope its
    checks settled (moved landings, rebased fingerprints) is written to
    the running row before the import starts, not only at the end."""
    from services.import_photos import _RetryChecks

    _, db = app_and_db
    config = {"carry_photo_fingerprints": {"7": "/old/a.jpg|s=1|h=x"}, "recover_landed_files": {}}
    db.conn.execute(
        "INSERT INTO job_history (id, type, status, started_at, config, workspace_id) "
        "VALUES ('retry-1', 'import', 'running', '2026-12-08T00:00:00', ?, ?)",
        (json.dumps(config), db.active_workspace_id),
    )
    db.conn.commit()
    checks = object.__new__(_RetryChecks)
    checks.carry_photo_ids = [7]
    checks.expected = {7: "/new/a.jpg|s=1|h=x"}
    checks.landed_files = {"/new/a.jpg": [1, 2, "x"]}
    job = {"id": "retry-1", "config": dict(config)}

    checks.publish(job, db)

    saved = json.loads(db.conn.execute(
        "SELECT config FROM job_history WHERE id = 'retry-1'").fetchone()[0])
    assert saved["carry_photo_fingerprints"] == {"7": "/new/a.jpg|s=1|h=x"}
    assert saved["recover_landed_files"] == {"/new/a.jpg": [1, 2, "x"]}
    assert job["config"] == saved


def test_resume_refuses_a_parent_its_finished_resume_took_over(
    app_and_db, tmp_path,
):
    """Regression for #1842: the interrupted row never changes after its
    resume finishes (the resume's marks and its processing run's
    ``chained_from`` name the resume, not the parent), so a second Resume
    passed validation. It replayed the tag/GPS pass over the parent's
    photos, overwriting what the user corrected since, and created a
    second collection and processing run. It must be refused."""
    app, db = app_and_db
    tag_name = "Kenya trip"
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(
            app, db, client, tmp_path, tag_name)

        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()
        resume_id = resp.get_json()["job_id"]
        resumed = wait_for_job_via_client(
            client, resume_id, wait_for_history=True)["result"]
        if resumed.get("process_job_id"):
            wait_for_job_via_client(
                client, resumed["process_job_id"], wait_for_history=True)
        assert _tagged_count(db, own) == len(own)
        # The marks reach the finished row, not just the checkpoint.
        row = next(
            h for h in client.get("/api/jobs/history").get_json()
            if h["id"] == resume_id
        )
        assert row["result"]["tags_applied"] is True
        assert row["result"]["chained"] is True

        # The user removes the tag after the resume.
        db.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(own)),
            own,
        )
        db.conn.commit()
        collections = db.conn.execute(
            "SELECT COUNT(*) FROM collections").fetchone()[0]
        jobs_before = len(app._job_runner.list_jobs())

        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 409, resp.get_json()
        body = resp.get_json()
        assert body["code"] == "import_already_resumed"
        assert body["taken_over_by_job_id"] == resume_id
        assert body["takeover"] == "done"
        assert "already resumed" in body["error"]
        assert "nothing left to resume" in body["error"]
        assert len(app._job_runner.list_jobs()) == jobs_before
        assert db.conn.execute(
            "SELECT COUNT(*) FROM collections").fetchone()[0] == collections
        assert _tagged_count(db, own) == 0


def test_resume_of_a_parent_whose_resume_was_interrupted_goes_through_it(
    app_and_db, tmp_path,
):
    """When the resume is interrupted too, the way forward is resuming the
    resume (it inherits the parent's carried, untagged and landed photos).
    Resuming the original as well would fork the chain, and whichever ran
    second would redo the other's tags and processing."""
    app, db = app_and_db
    tag_name = "Kenya trip"
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(
            app, db, client, tmp_path, tag_name)
        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()
        resume_id = resp.get_json()["job_id"]
        resumed = wait_for_job_via_client(client, resume_id)["result"]
        # A restart cuts the resume short before its tag pass.
        _interrupt_import_row(app, db, resume_id, {
            "landed_files": {},
            "photo_ids": [],
            "photo_fingerprints": {},
            "source_snapshots": resumed["source_snapshots"],
        })
        db.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(own)),
            own,
        )
        db.conn.commit()

        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 409, resp.get_json()
        body = resp.get_json()
        assert body["taken_over_by_job_id"] == resume_id
        assert body["takeover"] == "resume"
        assert "Resume that import" in body["error"]

        # The interrupted resume still resumes, and pays the parent's tags.
        retry_body = _resume_body(client, resume_id)
        retry_body["carry_photo_ids"] = own
        resp = client.post("/api/jobs/import-photos", json=retry_body)
        assert resp.status_code == 200, resp.get_json()
        wait_for_job_via_client(client, resp.get_json()["job_id"])
        assert _tagged_count(db, own) == len(own)


def test_resume_stays_available_when_the_resume_failed_before_any_work(
    app_and_db, tmp_path,
):
    """A resume that crashed before its tag pass or chain did none of the
    parent's owed work, and has no Retry or Resume of its own; the parent
    is still the way forward."""
    app, db = app_and_db
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(
            app, db, client, tmp_path, "Kenya trip")
        db.conn.execute(
            "INSERT INTO job_history "
            "(id, type, status, started_at, config, result, workspace_id) "
            "VALUES (?, 'import', 'failed', ?, ?, ?, ?)",
            (
                f"crashed-resume-{parent_id}",
                "2999-01-01T00:00:00",
                json.dumps({
                    "parent_import_job_id": parent_id,
                    "root_import_job_id": parent_id,
                }),
                json.dumps({"error": "disk vanished"}),
                db._active_workspace_id,
            ),
        )
        db.conn.commit()
        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()
        wait_for_job_via_client(client, resp.get_json()["job_id"])
        assert _tagged_count(db, own) == len(own)


def _import_with_failed_files(client, tmp_path, monkeypatch):
    """Run an import whose run reports one failed file (so its row offers
    Retry); return ``(parent_id, its result, the retry body)``. Later runs
    are real."""
    import import_job

    run_import = import_job.run_import_job

    def one_failed(*args, **kwargs):
        result = run_import(*args, **kwargs)
        result.update(failed=1, ok=False)
        return result

    monkeypatch.setattr(import_job, "run_import_job", one_failed)
    card = _chain_card(tmp_path)
    body = {
        "sources": [str(card)],
        "destination": str(tmp_path / "arch"),
        "skip_duplicates": True,
    }
    resp = client.post("/api/jobs/import-photos", json=body)
    assert resp.status_code == 200, resp.get_json()
    parent_id = resp.get_json()["job_id"]
    parent = wait_for_job_via_client(
        client, parent_id, wait_for_history=True)
    assert parent["status"] == "failed"
    result = parent["result"]
    assert result["failed"] == 1
    assert result.get("process_job_id") is None
    monkeypatch.setattr(import_job, "run_import_job", run_import)
    # The body the Jobs page's importRetryBody builds for this row.
    retry_body = {
        **body,
        "after_import": parent["config"]["after_import"],
        "parent_import_job_id": parent_id,
        "carry_photo_ids": result["photo_ids"],
    }
    return parent_id, result, retry_body


def test_retry_refuses_a_failed_import_its_finished_retry_took_over(
    app_and_db, tmp_path, monkeypatch,
):
    """The failed row never changes after its retry succeeds, so "Retry 1
    failed file" stayed offered, and a second click made another
    collection and processing run over the same photos. It must be
    refused, pointing at the retry that finished the work."""
    app, db = app_and_db
    with app.test_client() as client:
        parent_id, parent, retry_body = _import_with_failed_files(
            client, tmp_path, monkeypatch)

        resp = client.post("/api/jobs/import-photos", json=retry_body)
        assert resp.status_code == 200, resp.get_json()
        retry_id = resp.get_json()["job_id"]
        retried = wait_for_job_via_client(
            client, retry_id, wait_for_history=True)
        assert retried["status"] == "completed", retried
        assert retried["result"]["chained"] is True
        if retried["result"].get("process_job_id"):
            wait_for_job_via_client(
                client, retried["result"]["process_job_id"],
                wait_for_history=True)

        collections = db.conn.execute(
            "SELECT COUNT(*) FROM collections").fetchone()[0]
        jobs_before = len(app._job_runner.list_jobs())
        resp = client.post("/api/jobs/import-photos", json=retry_body)
        assert resp.status_code == 409, resp.get_json()
        body = resp.get_json()
        assert body["code"] == "import_already_retried"
        assert body["taken_over_by_job_id"] == retry_id
        assert body["takeover"] == "done"
        assert "already retried" in body["error"]
        assert "nothing left to retry" in body["error"]
        assert len(app._job_runner.list_jobs()) == jobs_before
        assert db.conn.execute(
            "SELECT COUNT(*) FROM collections").fetchone()[0] == collections


def test_retry_of_a_failed_import_goes_through_a_retry_that_failed_too(
    app_and_db, tmp_path, monkeypatch,
):
    """A retry that failed files of its own offers its own Retry, which
    carries the original's photos; the original points there. A retry that
    crashed before doing anything leaves the original retryable."""
    import import_job

    app, db = app_and_db
    with app.test_client() as client:
        parent_id, parent, retry_body = _import_with_failed_files(
            client, tmp_path, monkeypatch)

        # A retry that crashed before its tag pass: the original stays
        # the place to retry from.
        db.conn.execute(
            "INSERT INTO job_history "
            "(id, type, status, started_at, config, result, workspace_id) "
            "VALUES (?, 'import', 'failed', ?, ?, ?, ?)",
            (
                f"crashed-retry-{parent_id}",
                "2999-01-01T00:00:00",
                json.dumps({
                    "parent_import_job_id": parent_id,
                    "root_import_job_id": parent_id,
                }),
                json.dumps({"error": "disk vanished"}),
                db._active_workspace_id,
            ),
        )
        db.conn.commit()

        run_import = import_job.run_import_job

        def one_failed(*args, **kwargs):
            result = run_import(*args, **kwargs)
            result.update(failed=1, ok=False)
            return result

        monkeypatch.setattr(import_job, "run_import_job", one_failed)
        resp = client.post("/api/jobs/import-photos", json=retry_body)
        assert resp.status_code == 200, resp.get_json()
        retry_id = resp.get_json()["job_id"]
        retried = wait_for_job_via_client(
            client, retry_id, wait_for_history=True)
        assert retried["status"] == "failed"
        monkeypatch.setattr(import_job, "run_import_job", run_import)

        resp = client.post("/api/jobs/import-photos", json=retry_body)
        assert resp.status_code == 409, resp.get_json()
        body = resp.get_json()
        assert body["taken_over_by_job_id"] == retry_id
        assert body["takeover"] == "retry"
        assert "Retry its failed files" in body["error"]

        # The failed retry's own Retry still goes through.
        resp = client.post("/api/jobs/import-photos", json={
            **retry_body,
            "parent_import_job_id": retry_id,
            "carry_photo_ids": parent["photo_ids"],
        })
        assert resp.status_code == 200, resp.get_json()
        wait_for_job_via_client(client, resp.get_json()["job_id"])


@pytest.mark.parametrize("chain_paid,never_started,cancelled,alternative", [
    (False, False, False, False), (True, False, False, False),
    (True, True, False, False), (True, False, True, False), (True, False, True, True),
])
def test_resume_preparation_failure_preserves_paid_chain_on_retry(
    app_and_db, tmp_path, monkeypatch, chain_paid, never_started, cancelled, alternative,
):
    import pipeline_job
    from services.import_photos import _ImportPhotosJob

    app, db = app_and_db
    client = app.test_client()
    original_id, photo_ids = _interrupted_tagged_import(app, db, client, tmp_path, "Recovery tags")
    original = next(row for row in client.get("/api/jobs/history").get_json() if row["id"] == original_id)
    original["result"]["chained"] = chain_paid
    original["config"]["after_import"] = _process_id(db, "Cull-ready")
    monkeypatch.setattr(pipeline_job, "run_pipeline_job", lambda *a, **kw: {"ok": True})
    if chain_paid:
        original["result"]["process_job_id"] = "original-process"
        db.conn.execute(
            "INSERT INTO job_history (id, type, status, parent_job_id, result, workspace_id) "
            "VALUES ('original-process', 'pipeline', 'queued', ?, '{}', ?)",
            (original_id, db.active_workspace_id),
        )
    db.conn.execute("UPDATE job_history SET result=?, config=? WHERE id=?", (
        json.dumps(original["result"]), json.dumps(original["config"]), original_id,
    ))
    db.commit()
    prepare = _ImportPhotosJob._prepare_import_destination

    def fail_preparation(self):
        raise ValueError("Temporary storage unavailable")

    monkeypatch.setattr(_ImportPhotosJob, "_prepare_import_destination", fail_preparation)
    body = _resume_body(client, original_id)
    response = client.post("/api/jobs/import-photos", json=body)
    assert response.status_code == 200, response.get_json()
    failed = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)
    assert failed["result"]["import_not_started"] is True
    assert failed["config"]["chain_already_ran"] is chain_paid
    assert failed["config"]["chain_process_job_ids"] == (["original-process"] if chain_paid else [])
    assert failed["config"]["chain_process_job_groups"] == ([["original-process"]] if chain_paid else [])
    assert failed["result"]["source_snapshots"] == original["result"]["source_snapshots"]
    monkeypatch.setattr(_ImportPhotosJob, "_prepare_import_destination", prepare)
    if never_started or cancelled:
        # Reproduce rows saved before pipeline provenance was recorded.
        if alternative:
            failed["config"]["chain_process_job_ids"] = ["original-process", "alternative-process"]
            failed["config"]["chain_process_job_groups"] = [["original-process", "alternative-process"]]
            db.conn.execute(
                "INSERT INTO job_history (id,type,status,config,result,workspace_id) "
                "VALUES ('alternative-process','pipeline','completed','{}','{}',?)", (db.active_workspace_id,),
            )
        else:
            failed["config"].pop("chain_process_job_ids")
        db.conn.execute("UPDATE job_history SET config=? WHERE id=?", (
            json.dumps(failed["config"]), failed["id"],
        ))
        with app._job_runner.admission_guard():
            app._job_runner._jobs.pop(failed["id"], None)
        db.conn.execute("UPDATE job_history SET status=?, result=? WHERE id='original-process'", (
            "cancelled" if cancelled else "failed", None if cancelled else json.dumps({"never_started": True}),
        ))
        db.commit()
    chain = _ImportPhotosJob._chain_after_import
    chain_calls = []

    def record_chain(self, job, result):
        chain_calls.append(job["id"])
        return chain(self, job, result)

    monkeypatch.setattr(_ImportPhotosJob, "_chain_after_import", record_chain)
    body["parent_import_job_id"] = failed["id"]
    response = client.post("/api/jobs/import-photos", json=body)
    assert response.status_code == 200, response.get_json()
    retried = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert retried["status"] == "completed", retried
    still_paid = chain_paid and (alternative or (not never_started and not cancelled))
    assert retried["config"]["chain_already_ran"] is still_paid
    assert len(chain_calls) == (0 if still_paid else 1)
    if still_paid:
        assert retried["result"]["after_import_skipped"] == "chain already ran on the interrupted parent"
        if alternative:
            assert retried["config"]["chain_process_job_groups"] == [["alternative-process", "original-process"]]
    assert set(retried["config"]["carry_photo_ids"]) == set(photo_ids)
    if retried["result"].get("process_job_id"):
        wait_for_job_via_client(client, retried["result"]["process_job_id"])


@pytest.mark.parametrize("source_change", ["new_file", "replacement"])
@pytest.mark.parametrize("legacy", [False, True])
def test_resume_preparation_failure_keeps_source_snapshot_for_next_retry(
    app_and_db, tmp_path, monkeypatch, source_change, legacy,
):
    from services.import_photos import _ImportPhotosJob

    app, db = app_and_db
    client = app.test_client()
    original_id, _ = _interrupted_tagged_import(app, db, client, tmp_path, "Recovery tags")
    prepare = _ImportPhotosJob._prepare_import_destination

    def fail_preparation(self):
        raise ValueError("Temporary storage unavailable")

    monkeypatch.setattr(_ImportPhotosJob, "_prepare_import_destination", fail_preparation)
    body = _resume_body(client, original_id)
    response = client.post("/api/jobs/import-photos", json=body)
    assert response.status_code == 200, response.get_json()
    failed = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)
    assert failed["result"]["source_snapshots"]
    monkeypatch.setattr(_ImportPhotosJob, "_prepare_import_destination", prepare)
    if legacy:
        db.conn.execute("UPDATE job_history SET result=? WHERE id=?", (
            json.dumps({"error": "Not enough free space on this computer for temporary processing. Free up space or import fewer photos."}),
            failed["id"],
        ))
        db.commit()
    with app._job_runner.admission_guard():
        app._job_runner._jobs.pop(failed["id"], None)
    card = Path(body["sources"][0])
    changed_path = card / ("new-file.jpg" if source_change == "new_file" else "DSC_0000.jpg")
    Image.new("RGB", (16, 16), "blue").save(changed_path)
    body["parent_import_job_id"] = failed["id"]
    rejected = client.post("/api/jobs/import-photos", json=body)
    _assert_retry_refused_by_job(client, rejected, "source contents have changed")
    assert not list((tmp_path / "arch").rglob("new-file.jpg"))


def test_resume_replays_tags_when_chain_ran_but_tags_owed(
    app_and_db, tmp_path, monkeypatch,
):
    """Tag errors leave ``tags_applied`` unset while ``_chain_after_import``
    still runs, so a crash before the final job write leaves the row with
    ``chained=True`` and ``tags_applied=False``. Without the tag-only
    resume path the row is dead — Retry needs ``failed > 0`` (tag errors
    don't set it), and Resume used to refuse any ``chained=True`` row.
    Resume must now offer to replay the owed tag pass and skip re-chain.
    """
    from services.imports import ImportService

    first_call = {"done": False}

    def flaky_tag_pass(self, workspace_id, photo_ids, tags,
                       location_choices, result, **kw):
        if not first_call["done"]:
            first_call["done"] = True
            result["tagging"] = {"errors": ["Kenya trip: transient DB lock"]}
            return
        # The resume replays the pass — apply for real this time.
        real_apply(self, workspace_id, photo_ids, tags,
                   location_choices, result, **kw)

    real_apply = ImportService._apply_import_tags
    monkeypatch.setattr(ImportService, "_apply_import_tags", flaky_tag_pass)

    app, db = app_and_db
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all()
        if pr["name"] == "Quick look")
    card = _chain_card(tmp_path)
    tag_name = "Kenya trip"
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "tags": [tag_name],
            "after_import": quick_look_id,
        })
        assert resp.status_code == 200, resp.get_json()
        parent_id = resp.get_json()["job_id"]
        parent = wait_for_job_via_client(client, parent_id)["result"]
        # Let the chained pipeline finish (the parent chained even though
        # tags failed) before replaying a crash on the parent alone.
        if parent.get("process_job_id"):
            wait_for_job_via_client(client, parent["process_job_id"])
        with app._job_runner._lock:
            marks = app._job_runner._jobs[parent_id]["partial_result"]
        # The chain ran, but tags are owed — the row is resumable via the
        # tag-only path.
        assert "tags_applied" not in marks
        assert marks["chained"] is True
        own = parent["photo_ids"]
        assert own

        _interrupt_import_row(app, db, parent_id, {
            "landed_files": parent["landed_files"],
            "photo_ids": own,
            "photo_fingerprints": parent["photo_fingerprints"],
            "source_snapshots": parent["source_snapshots"],
            # Simulate the crash-window state: chain flushed, tags still
            # owed.
            "chained": True,
        }, chained=True)
        # Nothing is tagged yet on the interrupted row's photos.
        tagged = db.conn.execute(
            "SELECT COUNT(*) FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(own)),
            own,
        ).fetchone()[0]
        assert tagged == 0

        resp = client.post(
            "/api/jobs/import-photos", json=_resume_body(client, parent_id),
        )
        assert resp.status_code == 200, resp.get_json()
        resume_id = resp.get_json()["job_id"]
        resume = wait_for_job_via_client(client, resume_id)["result"]
        # The resume must skip re-chaining (chain already ran on the parent).
        assert resume.get("process_job_id") is None
        assert resume.get("after_import_skipped") == (
            "chain already ran on the interrupted parent"
        )
        # And the owed tags must have landed.
        tagged = db.conn.execute(
            "SELECT COUNT(*) FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(own)),
            own,
        ).fetchone()[0]
        assert tagged == len(own)


def test_resume_with_duplicate_skipping_off_adopts_the_parents_landings(
    app_and_db, tmp_path,
):
    """Resume keeps the parent's ``skip_duplicates=False``. The parent's
    files are adopted where they landed (no second copy), photos it
    tagged are not tagged again, and processing still covers them."""
    app, db = app_and_db
    card = _chain_card(tmp_path, n=3)
    for i, color in enumerate(("red", "green", "blue")):
        path = card / f"DSC_{i:04d}.jpg"
        stat = path.stat()
        Image.new("RGB", (16, 16), color).save(str(path))
        os.utime(str(path), (stat.st_atime, stat.st_mtime))
    archive = tmp_path / "arch"
    tag_name = "Kenya trip"
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(archive),
            "skip_duplicates": False,
            "tags": [tag_name],
        })
        assert resp.status_code == 200, resp.get_json()
        parent_id = resp.get_json()["job_id"]
        parent = wait_for_job_via_client(client, parent_id)["result"]
        landed = sorted(parent["photo_ids"])
        _interrupt_import_row(app, db, parent_id, {
            "landed_files": parent["landed_files"],
            "photo_ids": landed[:1],
            "photo_fingerprints": {
                str(landed[0]): parent["photo_fingerprints"][str(landed[0])],
            },
            "source_snapshots": parent["source_snapshots"],
            "tags_applied": True,
        })
        db.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(landed)),
            landed,
        )
        db.conn.commit()
        body = _resume_body(client, parent_id)
        body["skip_duplicates"] = False
        resp = client.post("/api/jobs/import-photos", json=body)
        assert resp.status_code == 200, resp.get_json()
        result = wait_for_job_via_client(
            client, resp.get_json()["job_id"])["result"]

        assert result["copied"] == 0
        assert sorted(result["parent_landing_ids"]) == landed
        files = sorted(
            name for _root, _dirs, names in os.walk(archive)
            for name in names if not name.startswith(".")
        )
        assert files == ["DSC_0000.jpg", "DSC_0001.jpg", "DSC_0002.jpg"]
        assert db.conn.execute(
            "SELECT COUNT(*) FROM photos p JOIN folders f ON f.id = p.folder_id "
            "WHERE f.path LIKE ?", (str(archive) + "%",),
        ).fetchone()[0] == 3
        tagged = db.conn.execute(
            "SELECT COUNT(*) FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(landed)),
            landed,
        ).fetchone()[0]
        assert tagged == 0


def test_failed_file_retry_leaves_carried_photos_tags_alone(
    app_and_db, tmp_path,
):
    """Only an interrupted parent skipped its tag/GPS pass. An ordinary
    retry's carried photos were already tagged and located by their
    parent, so the retry must not re-apply to them: re-resolving GPS
    would overwrite a location the user corrected in between.
    """
    app, db = app_and_db
    card = _chain_card(tmp_path)
    tag_name = "Kenya trip"
    with app.test_client() as client:
        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "tags": [tag_name],
        })
        assert resp.status_code == 200, resp.get_json()
        parent_id = resp.get_json()["job_id"]
        seed_ids = wait_for_job_via_client(client, parent_id)["result"]["photo_ids"]
        assert seed_ids
        # Stand-in for the user editing these photos after the import:
        # a retry that re-applied the parent's tags would bring them back.
        db.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(seed_ids)),
            seed_ids,
        )
        db.conn.commit()

        resp = client.post("/api/jobs/import-photos", json={
            "sources": [str(card)],
            "destination": str(tmp_path / "arch"),
            "tags": [tag_name],
            "skip_duplicates": True,
            "parent_import_job_id": parent_id,
            "carry_photo_ids": seed_ids,
        })
        assert resp.status_code == 200, resp.get_json()
        retry = wait_for_job_via_client(client, resp.get_json()["job_id"])
        assert sorted(retry["result"]["carried_photo_ids"]) == sorted(seed_ids)
        tagged = db.conn.execute(
            "SELECT COUNT(*) FROM photo_keywords WHERE photo_id IN (%s)"
            % ",".join("?" * len(seed_ids)),
            seed_ids,
        ).fetchone()[0]
        assert tagged == 0


def test_import_pauses_chained_classification_when_labels_are_missing(
    app_and_db, tmp_path, monkeypatch,
):
    """A successful import must not enqueue a pipeline guaranteed to fail."""
    import models

    app, db = app_and_db
    monkeypatch.setattr(models, "get_active_model", lambda: {
        "id": "bioclip-vit-b-16",
        "downloaded": True,
        "model_type": "bioclip",
        "model_str": "ViT-B-16",
        "weights_path": str(tmp_path / "model"),
    })
    identify_id = _process_id(db, "Identify birds")
    card = _chain_card(tmp_path)

    with app.test_client() as client:
        job_id = _post_import(client, card, tmp_path / "arch", identify_id)
        job = wait_for_job_via_client(client, job_id)
        result = job["result"]

        assert job["status"] == "completed", job
        assert result["collection_id"]
        assert "process_job_id" not in result
        assert result["after_import_skipped"].startswith("paused —")
        assert "Settings › Labels" in result["after_import_skipped"]
        history = client.get("/api/jobs/history").get_json()
        chained = [
            item for item in history
            if item.get("parent_job_id") == job_id
        ]
        assert chained == []


def test_import_only_choice_skips_chaining(app_and_db, tmp_path):
    """Import-only still records the exact import as a Browse collection."""
    from wait import wait_for_job_via_client

    app, db = app_and_db
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        job_id = _post_import(client, card, tmp_path / "arch", None)
        job = wait_for_job_via_client(client, job_id)
        res = job["result"]
        assert res.get("after_import_skipped") == "import-only"
        assert "process_job_id" not in res
        assert res["collection_name"].startswith("Import ")
        photos = db.collections.get_photos(
            res["collection_id"], per_page=999999,
        )
        assert sorted(p["id"] for p in photos) == sorted(res["photo_ids"])


def test_failed_import_does_not_chain(app_and_db, tmp_path, monkeypatch):
    """A green processing run must not hide a failed import (rollup
    convention): any failed file suppresses chaining."""
    from import_job import copy_verify
    from wait import wait_for_job_via_client

    app, db = app_and_db
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all() if pr["name"] == "Quick look")
    card = _chain_card(tmp_path)
    unreadable = card / "DSC_9999.jpg"
    Image.new("RGB", (16, 16), "blue").save(str(unreadable))
    real_copy2 = copy_verify.shutil.copy2

    def copy2(src, dst, *args, **kwargs):
        # chmod(0) does not deny reads on Windows or privileged runners.
        if Path(src) == unreadable:
            raise PermissionError("synthetic source is unreadable")
        return real_copy2(src, dst, *args, **kwargs)

    monkeypatch.setattr(copy_verify.shutil, "copy2", copy2)
    with app.test_client() as client:
        job_id = _post_import(
            client, card, tmp_path / "arch", quick_look_id,
        )
        job = wait_for_job_via_client(client, job_id)
        res = job["result"]
        assert res["failed"] >= 1
        assert res["copied"] >= 1
        assert res.get("after_import_skipped") == "import failed"
        assert "process_job_id" not in res
        assert "collection_id" not in res


def test_cancelled_import_does_not_create_collection(
        app_and_db, tmp_path, monkeypatch):
    """Partial photo ids from a cancelled run must not look like a complete
    import collection in Browse."""
    import import_job
    from wait import wait_for_job_via_client

    app, db = app_and_db
    existing_photo_id = db.conn.execute(
        "SELECT id FROM photos ORDER BY id LIMIT 1"
    ).fetchone()["id"]

    def cancelled_result(*args, **kwargs):
        return {
            "ok": False,
            "cancelled": True,
            "photo_ids": [existing_photo_id],
            "copied": 1,
            "failed": 0,
        }

    monkeypatch.setattr(import_job, "run_import_job", cancelled_result)
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all() if pr["name"] == "Quick look")
    card = _chain_card(tmp_path, n=1)
    with app.test_client() as client:
        job_id = _post_import(
            client, card, tmp_path / "arch", quick_look_id,
        )
        result = wait_for_job_via_client(client, job_id)["result"]

    assert result["after_import_skipped"] == "import failed"
    assert "collection_id" not in result
    assert "process_job_id" not in result


def test_duplicates_only_import_skips_chaining(app_and_db, tmp_path):
    """Re-importing an already-archived card chains to 'no new photos',
    not an empty process run."""
    from wait import wait_for_job_via_client

    app, db = app_and_db
    quick_look_id = next(
        pr["id"] for pr in db.processes.list_all() if pr["name"] == "Quick look")
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        first = _post_import(client, card, tmp_path / "arch", None)
        wait_for_job_via_client(client, first)
        second = _post_import(client, card, tmp_path / "arch", quick_look_id)
        job = wait_for_job_via_client(client, second)
        res = job["result"]
        assert res["skipped_duplicate"] == 2
        assert res.get("after_import_skipped") == "no new photos"
        assert "process_job_id" not in res
        assert "collection_id" not in res


def test_chained_run_blocks_missing_classifier(app_and_db, tmp_path, monkeypatch, stub_move):
    import models

    app, db = app_and_db
    monkeypatch.setattr(models, "get_active_model", lambda: None)
    with app.test_client() as client:
        job = _run_chained_import(client, tmp_path, _process_id(db, "Cull-ready"))
        res = job["result"]
        assert job["status"] == "completed"
        assert res["collection_id"]
        assert "classifier" in res["after_import_skipped"]
        assert "process_job_id" not in res
        move_id, = res["move_job_ids"]
        assert wait_for_job_via_client(client, move_id)["status"] == "completed"
        assert stub_move


def test_chained_process_snapshot_survives_mid_import_edit(
    app_and_db, tmp_path, monkeypatch,
):
    """A saved process edited AFTER the user submits the import must not
    change the chained run — the enqueue point captures the flag snapshot.

    An archive-copy import from a full card can take many minutes; if the
    resolve happens only when the chain hook fires, a settings edit in
    that window would silently swap in different toggles than the user
    accepted at the click. This test flips skip_regroup on the chosen
    process between submit and the chained job's config read, then asserts
    the chained run reflects the ORIGINAL flags.

    The fake active model keeps the no-model auto-skip from touching
    skip_classify (which would otherwise mask an unrelated flag flip),
    so skip_regroup (which the auto-skip never touches) cleanly proves
    the snapshot survived.
    """
    from wait import wait_for_job_via_client

    app, db = app_and_db
    # Snapshot the "Full" seed and then flip skip_regroup=True after the
    # import request returns. Any live-resolve would show skip_regroup=True
    # in the chained job config; the enqueue-time snapshot keeps it False.
    full_id = next(pr["id"] for pr in db.processes.list_all()
                   if pr["name"] == "Full")
    original = db.processes.get(full_id)
    assert original["skip_regroup"] is False, original

    _fake_active_model(monkeypatch)
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        job_id = _post_import(client, card, tmp_path / "arch", full_id)
        # Mutate the saved process BEFORE the chain hook fires. The import
        # still runs to completion, so this is the exact window the fix
        # closes: the chain hook fires from the import-job thread after
        # ingest, and without the snapshot it would call resolve_process
        # against this mutated row.
        saved_processes.update_saved_process(db, full_id, skip_regroup=True)

        job = wait_for_job_via_client(client, job_id)
        res = job["result"]
        assert res.get("process_job_id"), res

        pj = client.get(f"/api/jobs/{res['process_job_id']}").get_json()
        # The chained run should reflect the snapshot at enqueue time
        # (skip_regroup=False), not the post-submit edit.
        assert pj["config"]["skip_regroup"] is False, pj["config"]
        # And the process_id link is still preserved for provenance.
        assert pj["config"]["process_id"] == full_id


# --- POST /api/jobs/import-photos per-file selection validation ----------

def _import_body(tmp_path, **over):
    """Build a minimal valid import-photos body with a one-file selection.

    Any ``<SRC>`` in an ``include_paths`` entry is replaced with the source
    directory so parametrized cases can express paths relative to the card
    without needing the fixture at collection time.
    """
    src = str(tmp_path / "card")
    os.makedirs(src, exist_ok=True)
    Image.new('RGB', (16, 16)).save(os.path.join(src, 'a.jpg'))
    body = {
        "sources": [src],
        "destination": str(tmp_path / "archive"),
        "include_paths": [os.path.join(src, "a.jpg")],
        "previewed_count": 1,
        "checked_count": 1,
    }
    body.update(over)
    paths = body.get("include_paths")
    if isinstance(paths, list):
        body["include_paths"] = [
            p.replace("<SRC>", src) if isinstance(p, str) else p
            for p in paths
        ]
    return body


def _drain(client, resp):
    """Let an accepted import job finish before the test's DB is closed.

    These tests only assert on the enqueue response, but an unwaited job
    thread keeps writing to the tmp_path database after the fixture tears
    down. Status is deliberately not asserted — validation, not import
    outcome, is what's under test here.
    """
    wait_for_job_via_client(client, resp.get_json()["job_id"])


@pytest.mark.parametrize("over", [
    {"include_paths": []},                       # empty list
    # Empty list with counts that agree with it — isolates the non-empty
    # guard from the checked_count/previewed_count arithmetic.
    {"include_paths": [], "previewed_count": 0, "checked_count": 0},
    {"include_paths": "not-a-list"},
    # Not iterable at all: without the isinstance guard this is a 500, not a
    # 400 (the string case above still gets caught downstream by arithmetic).
    {"include_paths": 123},
    {"include_paths": [123]},
    {"include_paths": [""]},
    {"previewed_count": -1},
    {"checked_count": -1},
    {"previewed_count": True},                   # bool is an int in Python
    {"checked_count": True},
    {"previewed_count": None},                   # partial field set
    {"include_paths": None},                     # counts without paths
    {"checked_count": 5},                        # > len(include_paths)
    # More selected files than the preview ever showed.
    {"include_paths": ["<SRC>/a.jpg", "<SRC>/b.jpg"], "previewed_count": 1},
    {"include_paths": ["/etc/passwd"]},          # outside sources
    {"include_paths": ["relative/path.jpg"]},    # commonpath ValueError -> 400
    {"include_paths": ["<SRC>/../outside/a.jpg"]},   # escapes to a sibling
    {"include_paths": ["<SRC>-extra/a.jpg"]},        # sibling sharing a prefix
])
def test_import_photos_rejects_bad_selection(app_and_db, tmp_path, over):
    app, _ = app_and_db
    resp = app.test_client().post(
        '/api/jobs/import-photos', json=_import_body(tmp_path, **over),
    )
    assert resp.status_code == 400, resp.get_json()


def test_import_photos_accepts_a_valid_selection(app_and_db, tmp_path):
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post(
            '/api/jobs/import-photos', json=_import_body(tmp_path),
        )
        assert resp.status_code == 200, resp.get_json()
        _drain(client, resp)


def test_import_photos_accepts_dot_dot_that_normalizes_back_inside(
        app_and_db, tmp_path):
    """Containment is judged on the normalized path, so a `..` that returns
    to the source is contained — the check is not a naive string prefix."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post('/api/jobs/import-photos', json=_import_body(
            tmp_path, include_paths=["<SRC>/../card/a.jpg"],
        ))
        assert resp.status_code == 200, resp.get_json()
        _drain(client, resp)


def test_import_photos_accepts_counts_at_the_boundary(app_and_db, tmp_path):
    """previewed_count == checked_count == len(include_paths): everything the
    preview showed is selected. The comparisons are <=, not <."""
    app, _ = app_and_db
    with app.test_client() as client:
        resp = client.post('/api/jobs/import-photos', json=_import_body(
            tmp_path,
            include_paths=["<SRC>/a.jpg", "<SRC>/b.jpg"],
            previewed_count=2,
            checked_count=2,
        ))
        assert resp.status_code == 200, resp.get_json()
        _drain(client, resp)


def test_repeated_paths_do_not_inflate_the_deselected_count(app_and_db,
                                                            tmp_path):
    """include_paths is deduped at validation. Without it, a client repeating
    a path shrinks previewed_count - len(include_paths) and could hide a
    deselection from the card-safety verdict."""
    app, _ = app_and_db
    body = _import_body(tmp_path)
    body["include_paths"] = body["include_paths"] * 3
    with app.test_client() as client:
        resp = client.post('/api/jobs/import-photos', json=body)
        assert resp.status_code == 200, resp.get_json()
        _drain(client, resp)


def test_import_in_place_ignores_include_paths(app_and_db, tmp_path):
    """That route is unchanged by this feature — it must not half-apply a
    selection it has no machinery to honor."""
    app, _ = app_and_db
    src = str(tmp_path / "card")
    os.makedirs(src, exist_ok=True)
    Image.new('RGB', (16, 16)).save(os.path.join(src, 'a.jpg'))
    with app.test_client() as client:
        resp = client.post('/api/jobs/import-in-place', json={
            "sources": [src],
            "include_paths": [os.path.join(src, "nonexistent.jpg")],
        })
        assert resp.status_code == 200, resp.get_json()
        _drain(client, resp)


def test_import_photos_passes_selection_to_the_job(app_and_db, tmp_path,
                                                   monkeypatch):
    """The route must hand the validated selection to ``ImportParams``.

    ``work()`` does ``from import_job import ... run_import_job`` at call
    time, so patching the module attribute before the POST is what the job
    thread actually resolves.
    """
    app, _ = app_and_db
    captured = {}
    import import_job

    real = import_job.run_import_job

    def spy(job, runner, db_path, ws, params):
        captured["params"] = params
        return real(job, runner, db_path, ws, params)

    monkeypatch.setattr(import_job, "run_import_job", spy)

    with app.test_client() as client:
        # Asymmetric counts (previewed 2, checked 1) so a transposed pair of
        # keyword arguments fails here rather than sailing through on 1 == 1.
        resp = client.post(
            '/api/jobs/import-photos',
            json=_import_body(tmp_path, previewed_count=2),
        )
        assert resp.status_code == 200, resp.get_json()
        _drain(client, resp)

    params = captured["params"]
    # A set, not a list: the job's ``include_paths - discovered_paths`` drift
    # math would raise TypeError on a list if the job's own defensive
    # coercion were ever removed.
    assert isinstance(params.include_paths, set)
    assert params.previewed_count == 2
    assert params.checked_count == 1


def test_import_photos_selection_is_honored_end_to_end(app_and_db, tmp_path):
    """The only test that exercises route -> job with a real deselection.

    Every other backend test builds ``ImportParams`` directly, so a broken
    wire between the route and the job would be invisible to them.
    """
    app, _ = app_and_db
    src = tmp_path / "card"
    src.mkdir()
    Image.new('RGB', (16, 16)).save(str(src / "a.jpg"))
    Image.new('RGB', (16, 16)).save(str(src / "b.jpg"))
    archive = tmp_path / "archive"

    with app.test_client() as client:
        resp = client.post('/api/jobs/import-photos', json={
            "sources": [str(src)],
            "destination": str(archive),
            "include_paths": [str(src / "a.jpg")],
            "previewed_count": 2,
            "checked_count": 1,
        })
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "completed", job
    result = job["result"]
    assert result["copied"] == 1, result
    # ``discovered`` is the whole card, not the filtered copy set — the
    # card-safety ledger is judged against what is physically on the card.
    assert result["discovered"] == 2, result
    # One file was deliberately left behind, so the card is NOT safe to wipe.
    assert result["safe_to_format"] is False, result
    # ...and the pill says why, in the user's terms. This needs
    # ``previewed_count`` to have survived the trip: without it the ledger
    # check still turns the pill red, but bare.
    assert any("deselect" in u["reason"] for u in result["unsafe_files"]), \
        result["unsafe_files"]
    # The step summary reads off ``checked_count``, the third field.
    step = next(s for s in job["steps"] if s["id"] == "import")
    assert step["summary"].startswith("1 selected of 2 discovered"), step

    landed = [f for _, _, fs in os.walk(str(archive)) for f in fs]
    assert landed == ["a.jpg"], landed


def test_import_job_config_records_counts_and_path_list(
        app_and_db, tmp_path):
    """A per-file import persists all three selection fields on the job
    row: the two counts explain the ledger for anyone reading history
    ("why did this copy 1 of 2?") and ``include_paths`` lets a recovery
    retry reconstruct the parent's exact scope without silently
    re-importing files the user deselected. The path list is stored
    sorted so JSON round-trips deterministically.
    """
    app, _ = app_and_db
    with app.test_client() as client:
        # Asymmetric on purpose: transposed keys would pass on 1 == 1.
        resp = client.post('/api/jobs/import-photos',
                           json=_import_body(tmp_path, previewed_count=2))
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    config = job["config"]
    assert config["previewed_count"] == 2, config
    assert config["checked_count"] == 1, config
    # The list matches the request's include_paths, stored sorted.
    expected = sorted([os.path.join(str(tmp_path / "card"), "a.jpg")])
    assert config["include_paths"] == expected, config


def test_import_job_config_omits_the_counts_when_nothing_was_selected(
        app_and_db, tmp_path):
    """An import sent without a selection keeps its historical config shape.

    The counts are added conditionally so unselected imports — every import
    predating this feature, and every one from a client that doesn't send
    the fields — don't gain two null keys.
    """
    app, _ = app_and_db
    body = _import_body(tmp_path)
    for key in ("include_paths", "previewed_count", "checked_count"):
        del body[key]

    with app.test_client() as client:
        resp = client.post('/api/jobs/import-photos', json=body)
        assert resp.status_code == 200, resp.get_json()
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    config = job["config"]
    assert "previewed_count" not in config, config
    assert "checked_count" not in config, config
    assert "include_paths" not in config, config


def test_import_photos_accepts_symlinked_file_inside_source(
        app_and_db, tmp_path):
    """Lexical containment admits it, matching today's ingest() behavior.

    Regression guard against someone "hardening" this with realpath, which
    would break imports that work today.
    """
    app, _ = app_and_db
    src = tmp_path / "card"
    src.mkdir()
    outside = tmp_path / "outside.jpg"
    Image.new('RGB', (16, 16)).save(str(outside))
    os.symlink(str(outside), str(src / "link.jpg"))

    with app.test_client() as client:
        resp = client.post('/api/jobs/import-photos', json={
            "sources": [str(src)],
            "destination": str(tmp_path / "archive"),
            "include_paths": [str(src / "link.jpg")],
            "previewed_count": 1,
            "checked_count": 1,
        })
        assert resp.status_code == 200, resp.get_json()
        _drain(client, resp)


def test_extract_masks_route_reports_unreadable_sources(
    app_and_db, tmp_path, monkeypatch,
):
    """The standalone Extract card must not report a dropped share as a
    benign skip.

    `/api/jobs/extract-masks` runs its own copy of the mask loop, and a
    `render_proxy` returning None — the source file never opened — landed in
    the same `skipped` bucket as "SAM found no subject". The job then
    completed green while the photo stayed unmasked and got hard-rejected in
    Process Review as `no_subject_mask` (Codex #1392 P1).
    """
    import config as cfg
    cfg.save({
        "pipeline": {
            "sam2_variant": "sam2-small",
            "dinov2_variant": "vit-b14",
        },
    })

    app, db = app_and_db
    pid = _seed_photo_with_detection(
        db, tmp_path, "gone.jpg", (10, 20, 100, 200), "MegaDetector",
    )

    calls = []
    _patch_extract_masks_deps(monkeypatch, calls)

    import masking
    monkeypatch.setattr(
        masking, "render_proxy", lambda path, longest_edge=None: None,
    )

    col_id = db.collections.add(
        "unreadable-source-test",
        json.dumps([{"field": "photo_ids", "value": [pid]}]),
    )
    db.commit()

    client = app.test_client()
    resp = client.post(
        "/api/jobs/extract-masks", json={"collection_id": col_id},
    )
    assert resp.status_code == 200
    data = wait_for_job_via_client(client, resp.get_json()["job_id"])

    result = data.get("result") or {}
    assert result.get("unreadable") == 1, (
        f"An unopenable source is not a benign skip; got {result!r}"
    )
    assert result.get("skipped") == 0, (
        f"Unreadable photos must not inflate the skip count; got {result!r}"
    )
    # The pipeline card can style itself honestly, but the Jobs page,
    # history, API clients and the completion event all read the job status.
    # Opt into the runner's ok=False convention so they agree (Codex #1392).
    assert data["status"] == "failed", (
        f"A job that left photos unmasked must not report success; got "
        f"{data['status']!r}"
    )
    assert result.get("ok") is False
    assert any("could not be read" in e for e in (result.get("errors") or [])), (
        f"The job needs an actionable error, not just a counter; got {result!r}"
    )


def test_pending_archive_sync_repairs_keyword_cancelled_during_publish(app_and_db, tmp_path, monkeypatch):
    """The NAS receives the cancellation before the local original is deleted."""
    import move
    import xmp
    from db import Database

    app, db = app_and_db
    imported = _import_for_review(app, db, tmp_path, monkeypatch)
    archive_id = imported["config"]["pending_archive_id"]
    staging = imported["config"]["managed_staging"]["destination"]
    photo_id = imported["result"]["photo_ids"][0]
    db.pending_changes.queue(photo_id, "keyword_add", "Osprey")
    db.commit()
    real_publish = xmp.document._write_tree_atomic
    cancelled = []

    def cancel_before_publish(tree, path):
        if not cancelled:
            with Database(db._db_path, initialize_schema=False) as editor_db:
                editor_db.set_active_workspace(db._ws_id())
                with editor_db.transaction():
                    editor_db._flip_pending_keyword_change(
                        photo_id, "Osprey", "keyword_add", "keyword_remove",
                    )
            cancelled.append(True)
        return real_publish(tree, path)

    monkeypatch.setattr(xmp.document, "_write_tree_atomic", cancel_before_publish)
    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **kw: (_ for _ in ()).throw(FileNotFoundError()))
    client = app.test_client()
    sent = wait_for_job_via_client(client, client.post(
        f"/api/import/pending-archives/{archive_id}/send",
        json={"sync_first": True}).get_json()["job_id"])
    assert cancelled
    assert sent["status"] == "completed", sent
    assert not os.path.exists(staging)
    sidecars = list((tmp_path / "NAS" / "trip").rglob("*.xmp"))
    assert len(sidecars) == 1
    assert "Osprey" not in xmp.read_keywords(sidecars[0])
    assert db.pending_changes.count() == 0
    assert sent["result"]["metadata_queued_during_transfer"] == 0


@pytest.mark.parametrize("template", ["{file_type}/%Y", "%Y/{file_type}", "{file_type}"])
def test_file_type_template_cannot_land_on_after_process_mount(
    app_and_db, tmp_path, stub_move, template,
):
    import config as cfg

    root = tmp_path / "Photos"
    mount = root / ("2026/RAW" if template.startswith("%Y") else "RAW")
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos", "mount_path": str(mount),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    client = app_and_db[0].test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(root),
        "folder_template": template,
        "after_import": _process_id(app_and_db[1], "Cull-ready"),
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "mount" in resp.get_json()["error"]


def test_file_type_template_mount_check_skips_unused_categories(
    app_and_db, tmp_path, stub_move,
):
    # A RAW-only import can never render a JPEG folder even with a
    # ``{file_type}`` template, so a mount at ``<root>/JPEG`` must not block
    # the request. The old guard iterated every DESTINATION_FILE_TYPES entry
    # unconditionally and rejected renders the run could never produce.
    import config as cfg

    root = tmp_path / "Photos"
    root.mkdir()
    mount = root / "JPEG"
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos", "mount_path": str(mount),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    client = app_and_db[0].test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(root),
        "folder_template": "{file_type}",
        "file_types": "raw",
        "after_import": _process_id(app_and_db[1], "Cull-ready"),
        "after_process_move": {"remote_target_id": "nas1"},
    })
    # A JPEG mount is out of reach for a RAW-only run — the endpoint must
    # accept the request rather than reject it on a hypothetical JPEG render.
    assert resp.status_code == 200, resp.get_json()


def test_file_type_template_mount_check_still_blocks_used_categories(
    app_and_db, tmp_path, stub_move,
):
    # The narrowed guard must still catch a mount that overlaps a category
    # the selected ``file_types`` CAN produce — RAW-only against a RAW mount
    # is a genuine collision.
    import config as cfg

    root = tmp_path / "Photos"
    root.mkdir()
    mount = root / "RAW"
    target = {
        "id": "nas1", "name": "NAS", "host": "nas.local", "user": "julius",
        "remote_path": "/volume1/Photos", "mount_path": str(mount),
        "local_archive_root": str(root),
    }
    current = cfg.load()
    current["remote_targets"] = [target]
    cfg.save(current)
    client = app_and_db[0].test_client()
    resp = client.post("/api/jobs/import-photos", json={
        "sources": [_import_card(tmp_path)], "destination": str(root),
        "folder_template": "{file_type}",
        "file_types": "raw",
        "after_import": _process_id(app_and_db[1], "Cull-ready"),
        "after_process_move": {"remote_target_id": "nas1"},
    })
    assert resp.status_code == 400, resp.get_json()
    assert "mount" in resp.get_json()["error"]


def test_failed_import_with_tag_errors_does_not_mark_chain_paid(app_and_db, tmp_path, monkeypatch):
    import import_job
    from services.imports import ImportService

    monkeypatch.setattr(import_job, "run_import_job", lambda *a, **k: {
        "ok": False, "failed": 1, "photo_ids": [], "errors": ["copy failed"],
    })

    def failed_tags(self, workspace_id, photo_ids, tags, location_choices, result, **kw):
        result["tagging"] = {"errors": ["tag write failed"]}

    monkeypatch.setattr(ImportService, "_apply_import_tags", failed_tags)
    app, _db = app_and_db
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        job_id = _post_import(client, card, tmp_path / "archive")
        result = wait_for_job_via_client(client, job_id)["result"]
        assert result["chained"] is False
        assert result["tags_applied"] is False
        assert "chained" not in app._job_runner.get(job_id).get("partial_result", {})


def test_failed_processing_handoff_does_not_mark_chain_paid(app_and_db, tmp_path, monkeypatch):
    from services.import_photos import _ImportPhotosJob

    def failed_handoff(*args, **kwargs):
        raise RuntimeError("process handoff failed")

    original_chain = _ImportPhotosJob._chain_after_import

    def chain_with_failed_handoff(self, job, result):
        monkeypatch.setattr(self.service, "enqueue_process_job", failed_handoff)
        return original_chain(self, job, result)

    monkeypatch.setattr(_ImportPhotosJob, "_chain_after_import", chain_with_failed_handoff)
    app, db = app_and_db
    card = _chain_card(tmp_path)
    with app.test_client() as client:
        job_id = _post_import(client, card, tmp_path / "archive",
                              after_import=_process_id(db, "Cull-ready"))
        result = wait_for_job_via_client(client, job_id)["result"]
        assert result["ok"] is True
        assert result["tags_applied"] is True
        assert result["chained"] is False
        assert "failed to enqueue processing" in result["after_import_skipped"]
        assert "chained" not in app._job_runner.get(job_id).get("partial_result", {})


@pytest.mark.parametrize("interrupted", [True, False])
@pytest.mark.parametrize("move_all", [False, True])
def test_parent_resume_recovers_photos_landed_by_unpaid_descendant(app_and_db, tmp_path, monkeypatch, interrupted, move_all):
    from services.import_photos import _ImportPhotosJob

    app, db = app_and_db
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(app, db, client, tmp_path, "trip")
        Image.new("RGB", (16, 16), "green").save(tmp_path / "chain-card" / "new.jpg")
        # Model original discovery of a third file that the interrupted
        # parent had not copied. Its source fingerprint stays unchanged
        # through both real resume runs below.
        from import_job import _capture_source_snapshots
        from ingest import discover_source_files
        card = str(tmp_path / "chain-card")
        snapshots = _capture_source_snapshots(
            discover_source_files(card, "both", recursive=True), [card],
        )
        db.conn.execute(
            "UPDATE job_history SET result=json_set(result, '$.source_snapshots', json(?)) WHERE id=?",
            (json.dumps(snapshots), parent_id),
        )
        db.conn.commit()
        body = _resume_body(client, parent_id)
        if not interrupted:
            db.conn.execute(
                "UPDATE job_history SET result=json_set(result, '$.interrupted', json('false'), '$.failed', 1, '$.ok', json('false')) WHERE id=?",
                (parent_id,),
            )
            db.conn.commit()
        body["after_import"] = _process_id(db, "Cull-ready")
        original_chain = _ImportPhotosJob._chain_after_import
        handoffs = []

        def chain_with_stubbed_handoff(self, job, result):
            def handoff(*args, **kwargs):
                handoffs.append(kwargs["collection_id"])
                if len(handoffs) == 1:
                    raise RuntimeError("temporary handoff failure")
                return "stub-process", None, None
            monkeypatch.setattr(self.service, "enqueue_process_job", handoff)
            return original_chain(self, job, result)

        monkeypatch.setattr(_ImportPhotosJob, "_chain_after_import", chain_with_stubbed_handoff)
        response = client.post("/api/jobs/import-photos", json=body)
        assert response.status_code == 200, response.get_json()
        first = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)["result"]
        assert first["photo_ids"] and first["chained"] is False
        child_ids = set(first["photo_ids"])
        if move_all:
            from pathlib import Path
            nas = tmp_path / "nas"
            nas.mkdir()
            folder_id = workspace_folders.add_folder(db, str(nas), name="NAS")
            for pid in set(own) | child_ids:
                row = db.conn.execute(
                    "SELECT p.filename, f.path FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?", (pid,),
                ).fetchone()
                Path(row["path"], row["filename"]).rename(nas / row["filename"])
                db.conn.execute("UPDATE photos SET folder_id=? WHERE id=?", (folder_id, pid))
            db.conn.commit()
        response = client.post("/api/jobs/import-photos", json=body)
        assert response.status_code == 200, response.get_json()
        second = wait_for_job_via_client(client, response.get_json()["job_id"])["result"]
        assert child_ids <= set(second["recovered_photo_ids"])
        assert second["chained"] is True
        collected = {p["id"] for p in db.collections.get_photos(handoffs[-1], per_page=999999)}
        assert set(own) | child_ids <= collected


def test_import_only_collection_failure_leaves_chain_unpaid(app_and_db, tmp_path, monkeypatch):
    from services.imports import ImportService

    def failed_collection(self, result, workspace_id, chain_photo_ids=None):
        result["collection_error"] = "collection unavailable"
        return None, None
    monkeypatch.setattr(ImportService, "_record_import_collection", failed_collection)
    app, _db = app_and_db
    with app.test_client() as client:
        job_id = _post_import(client, _chain_card(tmp_path), tmp_path / "archive", after_import=None)
        result = wait_for_job_via_client(client, job_id)["result"]
        assert result["photo_ids"]
        assert result["chained"] is False
        assert result["collection_error"] == "collection unavailable"


@pytest.mark.parametrize("chained", [True, False])
def test_resume_rechecks_takeover_after_request_validation(app_and_db, tmp_path, monkeypatch, chained):
    from unittest.mock import Mock

    from services.import_photos import _ImportPhotosRequest

    app, db = app_and_db
    with app.test_client() as client:
        parent_id, _ = _interrupted_tagged_import(app, db, client, tmp_path, "trip")
        body = _resume_body(client, parent_id)
        from services.imports import ImportService

        def capture_in_request(service, catalog, ids, on_file=None, remote=None):
            raise AssertionError("a retry request read the carried photos; only its job may")

        monkeypatch.setattr(ImportService, "_capture_photo_fingerprints_for_ids", capture_in_request)
        original = _ImportPhotosRequest.prepare_workspace

        def finish_descendant(request):
            failure = original(request)
            request.db.conn.execute(
                "INSERT OR REPLACE INTO job_history (id,type,status,started_at,config,result,workspace_id) VALUES (?,?,?,?,?,?,?)",
                ("late-resume", "import", "completed", "2026-09-01T12:00:00",
                 json.dumps({"parent_import_job_id": parent_id, "root_import_job_id": parent_id}),
                 json.dumps({"ok": True, "tags_applied": True, "chained": chained,
                             "landed_files": {"/archive/child.jpg": [12, 34, "hash"]}}), request.active_ws),
            )
            request.db.conn.commit()
            return failure

        monkeypatch.setattr(_ImportPhotosRequest, "prepare_workspace", finish_descendant)
        jobs_before = len(app._job_runner.list_jobs())
        start_job = Mock(return_value="fresh-resume")
        if not chained:
            monkeypatch.setattr(app._job_runner, "start", start_job)
        response = client.post("/api/jobs/import-photos", json=body)
        if chained:
            assert response.status_code == 409, response.get_json()
            assert response.get_json()["taken_over_by_job_id"] == "late-resume"
        else:
            assert response.status_code == 409, response.get_json()
            assert response.get_json()["code"] == "import_retry_state_changed"
            start_job.assert_not_called()
            # A fresh request validates the new partial scope outside locks.
            response = client.post("/api/jobs/import-photos", json=body)
            assert response.status_code == 200, response.get_json()
            started_job = start_job.call_args.args[1].__self__
            assert started_job.parent_resume["tags_applied"] is True
            assert started_job.parent_resume["landed_files"]["/archive/child.jpg"] == [12, 34, "hash"]
            config = start_job.call_args.kwargs["config"]
            assert config["recover_landed_files"]["/archive/child.jpg"] == [12, 34, "hash"]
            assert config["untagged_photo_ids"] == []
        assert len(app._job_runner.list_jobs()) == jobs_before


def test_expanded_scope_tag_retry_preserves_paid_parent_tags(app_and_db, tmp_path, monkeypatch):
    from services.import_photos import _ImportPhotosJob

    interrupted = True
    app, db = app_and_db
    with app.test_client() as client:
        parent_id, own = _interrupted_tagged_import(app, db, client, tmp_path, "trip")
        Image.new("RGB", (16, 16), "green").save(tmp_path / "chain-card" / "new.jpg")
        # Model original discovery of a third file that the interrupted
        # parent had not copied. Its source fingerprint stays unchanged
        # through both real resume runs below.
        from import_job import _capture_source_snapshots
        from ingest import discover_source_files
        card = str(tmp_path / "chain-card")
        snapshots = _capture_source_snapshots(
            discover_source_files(card, "both", recursive=True), [card],
        )
        db.conn.execute(
            "UPDATE job_history SET result=json_set(result, '$.source_snapshots', json(?)) WHERE id=?",
            (json.dumps(snapshots), parent_id),
        )
        db.conn.commit()
        body = _resume_body(client, parent_id)
        if not interrupted:
            db.conn.execute(
                "UPDATE job_history SET result=json_set(result, '$.interrupted', json('false'), '$.failed', 1, '$.ok', json('false')) WHERE id=?",
                (parent_id,),
            )
            db.conn.commit()
        body["after_import"] = _process_id(db, "Cull-ready")

        from services.imports import ImportService
        db.conn.execute("UPDATE job_history SET result=json_set(result, '$.tags_applied', json('true')) WHERE id=?", (parent_id,))
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id IN (%s)" % ",".join("?" * len(own)), own)
        db.conn.commit()
        original_apply = ImportService._apply_import_tags
        original_chain = _ImportPhotosJob._chain_after_import
        tag_calls, handoffs = [], []

        def failing_then_successful_tags(self, active_ws, ids, tags, gps, result, **kwargs):
            tag_calls.append(set(ids))
            if len(tag_calls) == 1:
                result["tagging"] = {"errors": ["temporary tag write failure"]}
            else:
                return original_apply(self, active_ws, ids, tags, gps, result, **kwargs)

        def successful_chain(self, job, result):
            def handoff(*args, **kwargs):
                handoffs.append(kwargs["collection_id"])
                return "stub-process", None, None
            monkeypatch.setattr(self.service, "enqueue_process_job", handoff)
            return original_chain(self, job, result)

        monkeypatch.setattr(ImportService, "_apply_import_tags", failing_then_successful_tags)
        monkeypatch.setattr(_ImportPhotosJob, "_chain_after_import", successful_chain)
        response = client.post("/api/jobs/import-photos", json=body)
        assert response.status_code == 200, response.get_json()
        first = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)["result"]
        child_ids = set(first["photo_ids"])
        assert child_ids and first["tags_applied"] is False and first["chained"] is True
        response = client.post("/api/jobs/import-photos", json=body)
        assert response.status_code == 200, response.get_json()
        second = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)["result"]
        assert second["tags_applied"] is True
        assert second["after_import_skipped"] == "chain already ran on the interrupted parent"
        assert tag_calls == [child_ids, child_ids]
        assert len(handoffs) == 1
        assert _tagged_count(db, own) == 0
        assert _tagged_count(db, list(child_ids)) == len(child_ids)


# -- In-place import collection: which photos count as "under" the root ------


def _import_collection_photo_ids(db, collection_id):
    row = next(c for c in db.collections.list_all() if c["id"] == collection_id)
    rules = json.loads(row["rules"])
    return sorted(next(r["value"] for r in rules if r["field"] == "photo_ids"))


def _import_in_place(client, source):
    resp = client.post("/api/jobs/import-full", json={
        "source": str(source), "copy": False, "file_types": [".jpg"],
    })
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed", job
    return job["result"]


def _photo_ids_in(db, folder):
    return sorted(
        r["id"] for r in db.conn.execute(
            "SELECT p.id FROM photos p JOIN folders f ON f.id = p.folder_id "
            "WHERE f.path = ?", (str(folder),),
        )
    )


def test_import_in_place_collection_excludes_wildcard_sibling(app_and_db, tmp_path):
    """Importing ``my_trip`` in place must not sweep ``myXtrip``'s photos
    into the "Import ..." collection: ``_`` in a folder name is a literal
    character, not LIKE's single-character wildcard."""
    app, db = app_and_db
    client = app.test_client()
    lib = tmp_path / "lib"
    for name in ("my_trip", "myXtrip"):
        (lib / name / "day1").mkdir(parents=True)
        Image.new("RGB", (10, 10)).save(str(lib / name / "day1" / f"{name}.jpg"))
    # The sibling is already in the catalog, from an earlier import.
    _import_in_place(client, lib / "myXtrip")

    result = _import_in_place(client, lib / "my_trip")

    mine = _photo_ids_in(db, lib / "my_trip" / "day1")
    assert len(mine) == 1
    assert result["photos_indexed"] == 1
    assert _import_collection_photo_ids(db, result["collection_id"]) == mine


class _CollectionStepCtx:
    """The slice of ``JobLaunch`` that ``_create_collection`` touches."""

    class _Runner:
        def update_step(self, *args, **kwargs):
            pass

    def __init__(self):
        self.runner = self._Runner()

    def checkpoint(self, job):
        pass


def _collect_in_place(db, scan_target):
    """Run the import's collection step for an in-place import of
    ``scan_target`` whose scan already cataloged the photos."""
    from types import SimpleNamespace

    from web.imports import _ImportFullRun

    run = _ImportFullRun(
        _CollectionStepCtx(), SimpleNamespace(copy=False), {},
        lambda: None, {"id": "job-1"},
    )
    run.thread_db = db
    run.scan_target = scan_target
    result = run._create_collection()
    if result["collection_id"] is None:
        return []
    return _import_collection_photo_ids(db, result["collection_id"])


def _add_photo(db, folder_id, filename):
    return photo_ingest.add_photo(
        db, folder_id=folder_id, filename=filename, extension=".jpg",
        file_size=100, file_mtime=1.0,
    )


def test_import_in_place_collection_follows_case_alias_of_root(
    app_and_db, tmp_path, monkeypatch,
):
    """On a case-insensitive filesystem the user can import ``éTÉ`` when the
    catalog stores the folder as ``Été``. The scanner files the photos under
    the stored spelling (``file_identity.catalog_folder_path``), so the
    collection must look there too, descendants included. Case folding is
    simulated through ``samefile`` so the test behaves the same on every
    host; the non-ASCII name defeats LIKE's ASCII-only case folding."""
    import file_identity

    _app, db = app_and_db
    base = os.path.realpath(str(tmp_path))
    stored = os.path.join(base, "Été")
    root = workspace_folders.add_folder(db, stored, name="Été")
    day = workspace_folders.add_folder(db, os.path.join(stored, "day1"), name="day1", parent_id=root)
    mine = sorted([_add_photo(db, root, "r.jpg"), _add_photo(db, day, "d.jpg")])

    def case_insensitive_samefile(a, b):
        return (os.path.normpath(os.fspath(a)).casefold()
                == os.path.normpath(os.fspath(b)).casefold())

    monkeypatch.setattr(file_identity.os.path, "samefile", case_insensitive_samefile)

    assert _collect_in_place(db, os.path.join(base, "éTÉ")) == mine


def test_import_in_place_collection_is_case_sensitive_on_case_sensitive_fs(
    app_and_db, tmp_path,
):
    """Where the catalog holds both ``Photos/Trip`` and ``photos/trip``, the
    filesystem is case-sensitive and they are different folders: importing
    one must not collect the other's photos."""
    _app, db = app_and_db
    base = os.path.realpath(str(tmp_path))
    ids = {}
    for top, sub in (("Photos", "Trip"), ("photos", "trip")):
        path = os.path.join(base, top, sub)
        fid = workspace_folders.add_folder(db, path, name=sub)
        day = workspace_folders.add_folder(db, os.path.join(path, "day1"), name="day1", parent_id=fid)
        ids[top] = sorted([_add_photo(db, fid, "a.jpg"), _add_photo(db, day, "b.jpg")])

    assert _collect_in_place(db, os.path.join(base, "Photos", "Trip")) == ids["Photos"]
    assert _collect_in_place(db, os.path.join(base, "photos", "trip")) == ids["photos"]


@pytest.mark.parametrize('fields', [[], ['location', 'species', 'location']])
def test_export_preflight_reports_explicit_metadata_selection(app_and_db, fields):
    app, db = app_and_db
    photo_id = db.conn.execute('SELECT id FROM photos LIMIT 1').fetchone()['id']
    response = app.test_client().post('/api/jobs/export/preflight', json={
        'photo_ids': [photo_id], 'metadata_fields': fields,
    })
    assert response.status_code == 200
    metadata = response.get_json()['metadata']
    assert metadata['requested_fields'] == list(dict.fromkeys(fields))
    assert metadata['metadata_free'] == (not fields)
    if fields:
        assert metadata['description'] == 'Location (GPS), Species keywords'
    else:
        assert 'None selected' in metadata['description']


def test_export_preflight_rejects_unknown_metadata_fields(app_and_db):
    app, db = app_and_db
    photo_id = db.conn.execute('SELECT id FROM photos LIMIT 1').fetchone()['id']
    response = app.test_client().post('/api/jobs/export/preflight', json={
        'photo_ids': [photo_id], 'metadata_fields': ['invented'],
    })
    assert response.status_code == 400
    assert 'metadata_fields' in response.get_json()['error']
