"""Remaining-time projections at the worker/Jobs event boundary."""

import json
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
from job_runner import events
from job_runner.eta import JobEta
from job_runner.history import JobHistory


@pytest.mark.parametrize("kind", [
    "fetch-labels", "capture-time", "sync", "prepare-full-resolution",
    "thumbnails", "previews", "verify-hashes", "duplicate-scan",
    "catalog-backup", "retained-cache-maintenance", "export",
])
def test_stream_and_poll_agree_and_transitions_clear_estimates(monkeypatch, kind):
    job = {"type": kind, "status": "running"}
    stream = events.EventStreams(threading.Lock(), {"one": job})
    stream.open_locked("one")
    clock = SimpleNamespace(monotonic=lambda: now, time=lambda: now)
    monkeypatch.setattr(events, "time", clock)
    for now, current in [(0, 0), (5, 10), (3610, 20)]:
        if now > 3600:
            job["paused_seconds"] = 3600
        data = {"phase": "Checking", "current": current, "total": 100}
        stream.push("one", "progress", data)
        assert "job_eta" not in data
    assert job["progress"]["job_eta"] == {"seconds": 40}
    assert stream.get_events("one")[-1]["data"]["job_eta"] == {"seconds": 40}
    stream.push("one", "progress", {"phase": "Saving", "current": 21, "total": 100})
    assert job["progress"]["job_eta"] is None
    assert stream.get_events("one")[-1]["data"]["job_eta"] is None
    stream.push("one", "complete", {})
    assert "one" not in stream._estimates


def test_in_place_phases_use_their_own_counters_and_clocks():
    job = {"type": "import-in-place", "status": "running", "steps": [{"id": "scan"}]}
    estimator = JobEta()
    for start, phase in [(0, "Extracting metadata"), (4000, "Generating working copies")]:
        for count in (0, 10, 20):
            estimate = estimator.estimate(job, {
                "current": 500, "total": 500, "phase_label": phase,
                "phase_current": count, "phase_total": 50,
            }, start + count)
            assert estimate == ({"seconds": 30} if count == 20 else None)
    assert estimator.estimate(job, {"phase": "Finishing"}, 5000) is None


def test_pipeline_projects_only_pending_serial_steps_from_live_work():
    job = {"type": "pipeline", "status": "running", "config": {"skip_eye_keypoints": True}, "steps": [
        {"id": "scan", "status": "running"},
        {"id": "thumbnails", "status": "running"},
        {"id": "detect", "status": "running"},
        {"id": "classify:a", "status": "pending"},
        {"id": "extract_masks", "status": "pending"},
        {"id": "eye_keypoints", "status": "pending"},
    ]}
    estimator = JobEta({"classify:a": 2})
    for stage in ("scan", "thumbnails", "detect"):
        for count in (0, 10, 20):
            progress = {
                "current": 99, "total": 100, "stage_id": stage,
                "stages": {stage: {"status": "running", "count": count, "total": 100},
                           "extract_masks": {"status": "skipped"}},
            }
            result = estimator.estimate(job, progress, count)
        assert result["seconds"] == 80
        if stage == "detect":
            assert result["overall"] == (80, 420)
        else:
            assert "overall" not in result


def test_classifier_waits_for_uncached_inference_and_counts_each_model_once():
    estimator = JobEta({"classify:b": 1.0})
    step = {"id": "classify:a", "status": "running", "progress": {
        "eta_kind": "classification", "eta_state": "estimating", "total": 100,
    }}
    job = {"status": "running", "type": "pipeline", "steps": [
        step, {"id": "classify:b", "status": "pending"},
    ]}
    data = {"stage_id": "classify", "step_id": "classify:a", "stages": {
        "classify": {"status": "running", "seen": 95, "total": 200},
    }}
    assert estimator.estimate(job, data, 100) is None
    step["progress"].update(eta_state="ready", eta_seconds=120)
    assert estimator.estimate(job, data, 101)["overall"] == (120, 290)
    job["steps"].append({"id": "archive", "status": "pending"})
    assert "overall" not in estimator.estimate(job, data, 102)
    job["status"] = "paused"
    assert estimator.estimate(job, data, 110) is None


def test_pipeline_history_uses_finished_steps_from_this_workspace(app_and_db):
    app, db = app_and_db
    workspace = db.create_workspace("Local estimates")
    other = db.create_workspace("Other estimates")
    for index, (ws, duration, status) in enumerate([
        (workspace, 100, "completed"), (workspace, 200, "completed"),
        (workspace, 20000, "completed"), (workspace, 5, "failed"), (other, 5, "completed"),
    ]):
        tree = [{"id": "extract_masks", "duration": duration, "status": "completed",
                 "progress": {"current": 100, "total": 100}}]
        db.conn.execute(
            "INSERT INTO job_history (id, workspace_id, type, status, tree) VALUES (?, ?, 'pipeline', ?, ?)",
            (str(index), ws, status, json.dumps(tree)),
        )
    db.commit()
    assert JobHistory(app.config["DB_PATH"]).pipeline_costs(workspace) == {"extract_masks": 2.0}


def test_download_estimates_bytes_and_resumed_offsets_without_file_counts(tmp_path, monkeypatch):
    import hub_download
    import huggingface_hub

    now = 0
    job = {"type": "download-model", "status": "running"}
    estimator = JobEta()
    estimates = []

    def report(filename, current, total):
        estimates.append(estimator.estimate(job, {
            "phase": filename, "unit": "bytes", "current": current, "total": total,
        }, now))

    def download(*, filename, local_dir, tqdm_class, **kwargs):
        nonlocal now
        with tqdm_class(initial=200, total=1000, disable=True, name="test") as bar:
            for tick in (2, 4):
                now = tick
                bar.update(100)
        file = Path(local_dir) / filename
        file.write_bytes(b"fixture")
        return str(file)

    monkeypatch.setattr(hub_download, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(huggingface_hub, "hf_hub_download", download)
    with hub_download.report_download_bytes(report):
        hub_download.fetch_hub_file("fake/model", "weights", str(tmp_path / "weights"))
    assert estimates == [None, None, {"seconds": 12}]
    for n in (1, 2, 3):
        assert estimator.estimate(job, {"current": n, "total": 10}, 10 * n) is None
