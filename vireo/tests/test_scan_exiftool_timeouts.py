"""A scan says when ExifTool times out, while it retries and once it gives up.

A batch that times out is split and run again, and every attempt waits out
the whole timeout. The scan's status stayed at "Extracting metadata (0 / N
files)" for many minutes with the timeouts only in the log.
"""

import os

import metadata
import scanner
from db import Database
from PIL import Image
from scanner import ScanHooks


def test_listener_hears_each_timed_out_batch_and_whether_it_is_retried(monkeypatch):
    paths = [f"/photos/img{i}.jpg" for i in range(4)]
    monkeypatch.setattr(metadata, "_MAX_TIMEOUT_SPLIT_ATTEMPTS", 1)
    monkeypatch.setattr(metadata, "_run_exiftool", lambda file_paths, extra_args=None: metadata._TIMEOUT)
    heard = []

    with metadata.exiftool_timeouts(lambda batch, retrying: heard.append((list(batch), retrying))):
        assert metadata.extract_metadata(paths) == {}

    assert heard == [(paths, True), (paths[:2], False), (paths[2:], False)]


def test_listener_is_dropped_when_the_block_ends(monkeypatch):
    monkeypatch.setattr(metadata, "_run_exiftool", lambda file_paths, extra_args=None: metadata._TIMEOUT)
    heard = []
    with metadata.exiftool_timeouts(lambda batch, retrying: heard.append(batch)):
        pass

    metadata.extract_metadata(["/photos/a.jpg"])

    assert heard == []


def test_timeout_note_wording():
    assert metadata.metadata_timeout_note(0) is None
    assert metadata.metadata_timeout_note(1) == (
        "⚠ 1 file has no capture date, GPS, or camera info: ExifTool timed out"
    )
    assert metadata.metadata_timeout_note(12).startswith("⚠ 12 files have no capture date")


def _scan_with_one_stuck_file(tmp_path, monkeypatch):
    """Scan three photos where ExifTool never answers for ``stuck.jpg``."""
    root = tmp_path / "photos"
    root.mkdir()
    for name in ("a.jpg", "b.jpg", "stuck.jpg"):
        Image.new("RGB", (16, 16), "black").save(root / name)

    def run_exiftool(file_paths, extra_args=None):
        if any(os.path.basename(path) == "stuck.jpg" for path in file_paths):
            return metadata._TIMEOUT
        return [{"SourceFile": path, "EXIF:Make": "TestCam"} for path in file_paths]

    monkeypatch.setattr(metadata, "_run_exiftool", run_exiftool)
    db = Database(str(tmp_path / "test.db"))
    statuses = []
    counts = scanner.scan(str(root), db, hooks=ScanHooks(status=lambda message, **_kw: statuses.append(message)))
    db.close()
    return counts, [message for message in statuses if message.startswith("Extracting metadata")]


def test_scan_status_names_the_timeout_while_it_retries_and_after_it_gives_up(tmp_path, monkeypatch):
    counts, statuses = _scan_with_one_stuck_file(tmp_path, monkeypatch)

    assert statuses[0] == "Extracting metadata (0 / 3 files)..."
    assert (
        "Extracting metadata (0 / 3 files). ExifTool gave no answer for 3 files; "
        "retrying them in smaller batches..."
    ) in statuses
    assert statuses[-1] == (
        "Extracting metadata (3 / 3 files). 1 file left without metadata after ExifTool timed out..."
    )
    assert counts["metadata_timed_out"] == 1
    assert counts["indexed"] == 3


def test_scan_without_timeouts_keeps_the_plain_status(tmp_path, monkeypatch):
    root = tmp_path / "photos"
    root.mkdir()
    Image.new("RGB", (16, 16), "black").save(root / "a.jpg")
    monkeypatch.setattr(
        metadata, "_run_exiftool",
        lambda file_paths, extra_args=None: [{"SourceFile": path} for path in file_paths],
    )
    db = Database(str(tmp_path / "test.db"))
    statuses = []

    counts = scanner.scan(str(root), db, hooks=ScanHooks(status=lambda message, **_kw: statuses.append(message)))

    db.close()
    assert [m for m in statuses if m.startswith("Extracting metadata")] == [
        "Extracting metadata (0 / 1 files)...", "Extracting metadata (1 / 1 files)...",
    ]
    assert counts["metadata_timed_out"] == 0


def test_scan_job_summary_says_how_many_files_have_no_metadata(app_and_db, tmp_path, monkeypatch):
    from wait import wait_for_job_via_client

    monkeypatch.setattr(metadata, "scan_metadata_warning", lambda: None)
    app, _db = app_and_db
    root = tmp_path / "scanme"
    root.mkdir()
    for name in ("a.jpg", "stuck.jpg"):
        Image.new("RGB", (60, 40), "blue").save(root / name)

    def run_exiftool(file_paths, extra_args=None):
        if any(os.path.basename(path) == "stuck.jpg" for path in file_paths):
            return metadata._TIMEOUT
        return [{"SourceFile": path} for path in file_paths]

    monkeypatch.setattr(metadata, "_run_exiftool", run_exiftool)
    client = app.test_client()

    job_id = client.post("/api/jobs/scan", json={"root": str(root)}).get_json()["job_id"]
    job = wait_for_job_via_client(client, job_id)

    steps = {step["id"]: step for step in job["steps"]}
    assert steps["scan"]["summary"] == (
        "2 photos — ⚠ 1 file has no capture date, GPS, or camera info: ExifTool timed out"
    )
