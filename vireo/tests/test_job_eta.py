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
    "catalog-backup", "retained-cache-maintenance", "export", "publish-site",
    "prepare-inat", "analysis-retry", "video-analysis", "subject-search",
    "verify-models", "cull", "load-taxonomy", "import",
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
    assert job["progress"]["job_eta"] == {"seconds": 40, "range": (20, 80)}
    assert stream.get_events("one")[-1]["data"]["job_eta"] == {"seconds": 40, "range": (20, 80)}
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
            expected = {0: None, 10: {"seconds": 40, "range": (13, 120)},
                        20: {"seconds": 30, "range": (15, 60)}}
            assert estimate == expected[count]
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
            assert result["overall"] == (40, 500)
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
    assert estimates == [None, {"seconds": 14, "range": (5, 42)}, {"seconds": 12, "range": (6, 24)}]
    for n in (1, 2, 3):
        assert estimator.estimate(job, {"current": n, "total": 10}, 10 * n) is None


def test_range_settles_after_consistent_batches_and_reopens_when_load_changes():
    job = {"type": "publish-site", "status": "running"}
    estimator = JobEta()

    def at(now, done):
        return estimator.estimate(job, {
            "phase_current": done, "phase_total": 100, "phase_label": "Comparing",
            "current": 0, "total": 0, "current_file": f"photo-{done}.NEF",
        }, now)

    assert at(0, 0) is None
    for n in range(1, 10):
        assert at(n / 10, n) is None  # Many callbacks do not mean many timed batches.
    first = at(2, 10)
    assert first["range"] == (6, 54)
    for n in range(2, 9):
        settled = at(2 * n, n * 10)
    assert settled == {"seconds": 4}
    slower = at(36, 81)
    assert slower["range"][0] < slower["seconds"] < slower["range"][1]
    assert at(38, 81) is None  # A stall shouldn't keep advertising a rate.
    assert at(40, 100) is None
    assert estimator.estimate(job, {"phase": "Publishing website", "current": 0, "total": 20}, 45) is None


def test_step_and_transfer_estimates_reset_and_use_bytes_instead_of_file_count():
    step = {"id": "copy", "status": "running"}
    job = {"type": "stage", "status": "running", "steps": [step]}
    estimator = JobEta()
    event = {"current": 0, "total": 3, "bytes_total": 1000}
    for now in (0, 10, 20):
        eta = estimator.estimate(job, {**event, "bytes_current": 500 + 10 * now}, now)
    assert eta["step"] == "copy"
    assert eta["seconds"] == 30
    step["id"] = "verify"
    assert estimator.estimate(job, {**event, "bytes_current": 800}, 30) is None
    assert estimator.estimate(job, {**event, "bytes_current": 200}, 40) is None
    assert estimator.estimate(job, {**event, "bytes_current": 300, "bytes_total": 2000}, 50) is None
    job["status"] = "paused"
    assert estimator.estimate(job, {**event, "bytes_current": 400, "bytes_total": 2000}, 60) is None


def test_dynamic_status_uses_stable_key_but_specialized_estimates_are_respected():
    estimator = JobEta()
    job = {"type": "missing-originals", "status": "running"}
    for n in range(3):
        data = {"current": n, "total": 12, "phase": f"{n} folders visited", "eta_key": "missing-originals"}
        eta = estimator.estimate(job, data, 3 * n)
    assert eta["seconds"] == 30
    for kind in ("import", "scan", "metadata-repair"):
        job["type"] = kind
        assert estimator.estimate(job, {**data, "current": 3, "eta_state": "estimating"}, 9) is None


def test_counted_pass_throttles_events_and_never_completes_interrupted_work(monkeypatch):
    import job_contract
    now = 0
    monkeypatch.setattr(job_contract, "time", SimpleNamespace(monotonic=lambda: now))
    emitted = []
    items = job_contract.counted_items(range(5), "Checking", emitted.append)
    assert next(items) == 0
    assert next(items) == 1
    now = 1
    assert list(items) == [2, 3, 4]
    assert [e["current"] for e in emitted] == [0, 2, 5]
    assert all(e["total"] == 5 and e["phase"] == "Checking" for e in emitted)
    emitted.clear()
    items = job_contract.counted_items(range(5), "Checking", emitted.append)
    next(items)
    items.close()
    assert [e["current"] for e in emitted] == [0]


def test_proxy_progress_ignores_incomplete_and_unavailable_timestamps(tmp_path):
    from video_proxy import _encoded_seconds
    path = tmp_path / "progress.txt"
    path.write_bytes(b"out_time_us=N/A\n")
    assert _encoded_seconds(path) == 0
    path.write_bytes(b"." * 4096 + b"\nout_time_us=7350000\r\nprogress=continue\r\nout_time_us=80")
    assert _encoded_seconds(path) == 7


def test_site_output_estimate_filters_bad_history_and_other_publishes(app_and_db):
    from web.export import _site_output_cost
    _, db = app_and_db
    workspace = db.create_workspace("Publication estimates")
    other = db.create_workspace("Another workspace")
    db.set_active_workspace(workspace)
    config = {"max_size": 1200, "destination": "/site"}
    for i, (ws, size, errors, seconds) in enumerate([
        (workspace, 1200, 0, 50), (workspace, 1200, 0, 60), (workspace, 1200, 0, 5000),
        (workspace, 1200, 1, 5), (workspace, 3600, 0, 5), (other, 1200, 0, 5),
        (workspace, 1200, 0, "bad"), (workspace, 1200, 0, -100),
    ]):
        result = {"preparation": {"output_timing": {"placements": 10, "seconds": seconds}}}
        db.conn.execute(
            "INSERT INTO job_history (id, workspace_id, type, status, config, error_count, result) "
            "VALUES (?, ?, 'publish-site', 'completed', ?, ?, ?)",
            (str(i), ws, json.dumps({**config, "max_size": size}), errors, json.dumps(result)),
        )
    db.commit()
    assert _site_output_cost(db, config) == 6
    assert _site_output_cost(db, {**config, "destination": "/other"}) is None


def test_composite_timing_follows_passes_even_when_the_filename_changes():
    from web.export import _composite_progress
    estimator = JobEta()
    job = {"type": "focus-stack", "status": "running"}
    for i in (0, 1, 2):
        data = _composite_progress("focus-stack", 6, i, 13, f"Aligning {i}.jpg")
        eta = estimator.estimate(job, data, 2 * i)
    assert eta["seconds"] == 8
    blend = _composite_progress("focus-stack", 6, 6, 13, "Blending")
    assert estimator.estimate(job, blend, 15) is None
    assert blend["phase_current"] == 0 and blend["phase_total"] == 6
    saving = _composite_progress("focus-stack", 6, 12, 13, "Saving focus stack")
    assert saving["phase_current"] is None and saving["phase_total"] is None
