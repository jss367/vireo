"""Standalone scan ETA, from scanner callbacks to the live Jobs snapshot."""

from types import SimpleNamespace

import scanner
import thumbnails
from services import scan_work
from services.scan_eta import COPIES, INDEX, METADATA, THUMBS, ScanEta
from wait import wait_for_job_via_client


def test_rate_tracks_recent_batches_and_drops_retries(app_and_db):
    _, db = app_and_db
    eta = ScanEta(db, 1)
    eta.begin_root(1)
    assert eta.observe(METADATA, 0, 5000, 0)["scan_eta"] is None
    assert eta.observe(METADATA, 100, 5000, 10)["scan_eta"] is None
    assert eta.observe(METADATA, 200, 5000, 20)["scan_eta"]["seconds"] == 480
    assert eta.observe(METADATA, 200, 5000, 80)["scan_eta"] is None
    for batch in range(1, 15):
        fields = eta.observe(METADATA, 200 + batch * 100, 5000, 80 + batch * 5)
    assert fields["rate"] == 20
    assert fields["scan_eta"]["seconds"] == 170
    assert eta.observe(METADATA, 0, 10, 170)["scan_eta"] is None


def test_multi_root_does_not_project_undiscovered_work(app_and_db):
    _, db = app_and_db
    eta = ScanEta(db, 2)
    for root in (1, 2):
        eta.begin_root(root)
        for batch in range(3):
            fields = eta.observe(METADATA, 100 * batch, 500, root * 100 + batch * root * 5)
        assert fields["scan_eta"]["seconds"] == 15 * root
        assert ("overall" in fields["scan_eta"]) == (root == 2)
    assert eta.timing(250) is None


def test_scan_estimates_reset_between_phases_and_learn_from_finished_jobs(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    root = tmp_path / "scan"
    root.mkdir()
    client = app.test_client()
    now = 0
    monkeypatch.setattr(scan_work, "time", SimpleNamespace(time=lambda: now, monotonic=lambda: now))

    def scan(*args, hooks, counts, **kwargs):
        nonlocal now
        # Triage reused 900 files. Only 100 need metadata and indexing.
        hooks.progress(900, 1000)
        for n in (0, 25, 50, 100):
            now = n * 10
            hooks.status("Reading", phase_label=METADATA, phase_current=n, phase_total=100)
        for n in (1, 10, 20, 100):
            now = 1000 + n
            hooks.progress(900 + n, 1000)
        for n in (0, 10, 20, 50):
            now = 1100 + n * 2
            hooks.status("Copying", phase_label=COPIES, phase_current=n, phase_total=50)
        counts["indexed"] = 1000

    def generate(*args, progress_callback, **kwargs):
        nonlocal now
        for n in (1, 10, 20, 100):
            now = 1200 + n / 2
            progress_callback(n, 100)
        return {"generated": 100, "skipped": 0, "failed": 0}

    monkeypatch.setattr(scanner, "scan", scan)
    monkeypatch.setattr(thumbnails, "generate_all", generate)
    for run in range(2):
        job_id = client.post("/api/jobs/scan", json={"root": str(root)}).get_json()["job_id"]
        job = wait_for_job_via_client(client, job_id, wait_for_history=True)
        assert job["status"] == "completed", job
        assert job["result"]["scan_timing"] == {"index": 1, "copies": 1, "thumbnails": 0.5}
        events = [e["data"] for e in app._job_runner.get_events(job_id) if e["type"] == "progress"]
        estimates = {e["phase"]: e for e in events if e["scan_eta"]}
        reading = estimates[METADATA]
        assert reading["current"] == 900
        assert reading["scan_eta"]["seconds"] == 500
        assert reading["scan_eta"]["history"] == run
        indexing = estimates[INDEX]
        assert indexing["phase_current"] is None
        assert indexing["current_file"] == ""
        assert indexing["rate"] == 1
        assert indexing["scan_eta"]["seconds"] == 80
        assert estimates[COPIES]["scan_eta"]["seconds"] == 60
        assert estimates[THUMBS]["scan_eta"]["overall"] == (40, 40)
        assert estimates[THUMBS]["steps"][1]["progress"] == {"current": 20, "total": 100}
        assert job["progress"]["scan_eta"] is None
        if run:
            assert reading["scan_eta"]["overall"] == (750, 750)
            assert indexing["scan_eta"]["overall"] == (230, 230)
            assert estimates[COPIES]["scan_eta"]["overall"] == (110, 110)
        else:
            low, high = reading["scan_eta"]["overall"]
            assert 500 < low < high


def test_scan_clock_subtracts_only_paused_time(monkeypatch):
    monkeypatch.setattr(scan_work, "time", SimpleNamespace(monotonic=lambda: 3610))
    assert scan_work._active_time({}) == 3610
    assert scan_work._active_time({"paused_seconds": 3600}) == 10


def test_history_uses_only_valid_successful_scans_in_this_workspace(app_and_db):
    _, db = app_and_db
    workspace = db.create_workspace("Timing samples")
    other = db.create_workspace("Other scans")
    db.set_active_workspace(workspace)
    sample = '{"scan_timing":{"index":1,"copies":0.5,"thumbnails":0.25}}'
    db.conn.executemany(
        "INSERT INTO job_history (id, type, status, workspace_id, result) VALUES (?, 'scan', ?, ?, ?)",
        [
            ("valid", "completed", workspace, sample),
            ("elsewhere", "completed", other, sample),
            ("failed", "failed", workspace, sample),
            ("old", "completed", workspace, "{}"),
            ("broken", "completed", workspace, "not JSON"),
            ("incomplete", "completed", workspace, '{"scan_timing":{}}'),
            ("negative", "completed", workspace, sample.replace('0.5', '-1')),
        ],
    )
    db.commit()
    eta = ScanEta(db, 1)
    eta.begin_root(1)
    for n in (0, 10, 20):
        fields = eta.observe(METADATA, n, 100, n)
    assert fields["scan_eta"]["history"] == 1
    assert fields["scan_eta"]["overall"] == (255, 255)


def test_thumbnail_backlog_uses_live_rate_without_training_future_scans(app_and_db):
    _, db = app_and_db
    eta = ScanEta(db, 1)
    eta.begin_root(1)
    eta.observe(METADATA, 100, 100, 10)
    eta.observe(INDEX, 100, 100, 30)
    eta.observe(THUMBS, 0, 0, 32)
    for n in (1, 10, 20):
        fields = eta.observe(THUMBS, n, 5000, 32 + n)
    assert fields["scan_eta"]["seconds"] == 4980
    assert eta.timing(5032) is None
