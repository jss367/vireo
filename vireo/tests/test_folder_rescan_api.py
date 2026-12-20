"""Tests for POST /api/folders/<id>/rescan — per-folder rescan endpoint.

The rescan endpoint queues a background scan job scoped to a single folder's
path. It re-uses the same job infrastructure as POST /api/jobs/scan.

Schema note: the job runner's job dict exposes `type` at the top level and
stores caller-supplied config (including `folder_id`) under `config`. Tests
read the folder id through `job["config"]["folder_id"]` to match the actual
schema produced by `JobRunner.start()`.
"""

import json
import time

from services import workspace_folders
from testing.waits import synchronization_timeout


def _wait_for_job_listed(runner, job_id, timeout=2.0):
    """Wait until `list_jobs()` reports the given job id.

    The runner registers the job synchronously inside `start()`, so this
    should return immediately in practice; the poll loop is just a safety
    net against scheduler jitter on slow CI.
    """
    timeout = synchronization_timeout(timeout)
    deadline = time.time() + timeout
    while time.time() < deadline:
        jobs = runner.list_jobs()
        if any(j.get("id") == job_id for j in jobs):
            return jobs
        time.sleep(0.05)
    return runner.list_jobs()


def test_folder_rescan_queues_job(app_and_db, tmp_path):
    app, db = app_and_db
    # The fixture folders use fabricated paths; create a real on-disk
    # directory so the on-disk existence check passes.
    real_dir = tmp_path / "scan-me"
    real_dir.mkdir()
    folder_id = workspace_folders.add_folder(db, str(real_dir), name="scan-me")

    with app.test_client() as c:
        resp = c.post(f"/api/folders/{folder_id}/rescan", json={})
        assert resp.status_code == 200, resp.get_json()
        body = resp.get_json()
        assert "job_id" in body
        assert body["job_id"].startswith("scan-")

    runner = app._job_runner
    jobs = _wait_for_job_listed(runner, body["job_id"])
    # The job is tagged as a scan and carries the folder id in its config.
    assert any(
        j.get("type") == "scan"
        and (j.get("config") or {}).get("folder_id") == folder_id
        for j in jobs
    ), jobs


def test_folder_rescan_unknown_folder(app_and_db):
    app, _ = app_and_db
    with app.test_client() as c:
        resp = c.post("/api/folders/999999/rescan", json={})
        assert resp.status_code == 404


def test_folder_rescan_invalid_id_returns_404(app_and_db):
    """Routing restricts the id to <int:...>, so non-int paths should
    fall through to a 404 from Flask itself."""
    app, _ = app_and_db
    with app.test_client() as c:
        resp = c.post("/api/folders/abc/rescan", json={})
        assert resp.status_code == 404


def test_folder_rescan_missing_path_returns_400(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    # Add a folder row whose on-disk path does not exist.
    fid = workspace_folders.add_folder(db, str(tmp_path / "does-not-exist"), name="ghost")
    with app.test_client() as c:
        resp = c.post(f"/api/folders/{fid}/rescan", json={})
        assert resp.status_code == 400
        assert "no longer exists" in resp.get_json().get("error", "")


def test_folder_rescan_rejects_macos_other_app_bundle(app_and_db, tmp_path):
    """A folder row pointing inside a macOS app-managed library (e.g. a
    stale row from before the prune guards landed) must be rejected
    BEFORE ``os.path.isdir`` runs — that stat itself trips the macOS
    "access data from other apps" TCC prompt the guards exist to avoid.
    """
    app, db = app_and_db
    bundle = tmp_path / "Photos Library.photoslibrary"
    bundle.mkdir()
    fid = workspace_folders.add_folder(db, str(bundle), name="stale-bundle")
    with app.test_client() as c:
        resp = c.post(f"/api/folders/{fid}/rescan", json={})
        assert resp.status_code == 400
        assert "macos" in resp.get_json().get("error", "").lower()


def test_folder_rescan_rejects_folder_outside_active_workspace(app_and_db, tmp_path):
    """A folder that exists globally but is NOT linked to the active
    workspace must 404 — otherwise a rescan would pollute the active
    workspace with scan output (add_folder auto-links any discovered
    subfolders) from an unrelated folder.
    """
    app, db = app_and_db
    real_dir = tmp_path / "other-ws"
    real_dir.mkdir()
    # Create a second workspace, add the folder while it's active, then
    # switch back so the folder is only linked to the other workspace.
    default_ws = db._active_workspace_id
    other_ws = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(other_ws)
    folder_id = workspace_folders.add_folder(db, str(real_dir), name="other-ws")
    db.set_active_workspace(default_ws)

    with app.test_client() as c:
        resp = c.post(f"/api/folders/{folder_id}/rescan", json={})
        assert resp.status_code == 404


def test_folder_rescan_job_config_includes_folder_path(app_and_db, tmp_path):
    """The queued job's config carries the folder path so the work
    function can target the right directory."""
    app, db = app_and_db
    # Use a real on-disk directory so the existence check passes.
    real_dir = tmp_path / "scan-config"
    real_dir.mkdir()
    folder_path = str(real_dir)
    folder_id = workspace_folders.add_folder(db, folder_path, name="scan-config")

    with app.test_client() as c:
        resp = c.post(f"/api/folders/{folder_id}/rescan", json={})
        assert resp.status_code == 200
        job_id = resp.get_json()["job_id"]

    runner = app._job_runner
    jobs = _wait_for_job_listed(runner, job_id)
    job = next(j for j in jobs if j.get("id") == job_id)
    cfg = job.get("config") or {}
    assert cfg.get("folder_id") == folder_id
    assert cfg.get("root") == folder_path


def test_partial_scan_details_filter_private_errors_and_distinguish_job_history(app_and_db):
    app, db = app_and_db
    path = "/photos/2026"
    fid = workspace_folders.add_folder(db, path)
    ws = db.active_workspace_id
    other = db.create_workspace("Other")
    db.scanning.set_folder_status("partial", folder_ids=[fid], partial_scan=json.dumps({
        "workspace_id": other, "stopped_at": "2026-05-04T12:00:00Z", "reason": "private file",
    }))
    for i, (workspace, root, error) in enumerate([
        (ws, path, "drive disconnected"),
        (ws, path + "-other", "unrelated folder"),
        (other, path, "other workspace"),
    ]):
        db.conn.execute(
            """INSERT INTO job_history(id, type, status, started_at, config, result, workspace_id)
               VALUES (?, 'scan', 'failed', ?, ?, ?, ?)""",
            (f"scan-{i}", f"2026-05-0{i + 1}", json.dumps({"root": root}),
             json.dumps({"error": error}), workspace),
        )
    db.commit()
    with app.test_client() as c:
        url = f"/api/folders/{fid}?scan_details=1"
        data = c.get(url).get_json()
        assert "partial_scan" not in data
        assert data["last_scan"]["error"] == "drive disconnected"
        db.scanning.set_folder_status("partial", folder_ids=[fid], partial_scan=json.dumps({
            "workspace_id": ws, "stopped_at": "2026-05-04T12:00:00Z", "reason": "read error",
        }))
        db.commit()
        data = c.get(url).get_json()
        assert data["partial_scan"] == {"reason": "read error", "stopped_at": "2026-05-04T12:00:00Z"}
        assert "last_scan" not in data
        assert "partial_scan" not in c.get(f"/api/folders/{fid}").get_json()
