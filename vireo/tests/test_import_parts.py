"""An import larger than this computer's free space runs in parts."""

import json
import os
import shutil
import threading
from datetime import datetime
from pathlib import Path

import local_processing
import move
import pipeline_job
import pytest
from disk_space_watch import DiskReading
from local_processing import GIB
from PIL import Image
from services import import_parts, import_parts_run
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client

ROUTE = "/api/jobs/import-photos"


def _photo(card, name, color, taken):
    path = card / name
    exif = Image.Exif()
    exif.get_ifd(0x8769)[0x9003] = taken.strftime("%Y:%m:%d %H:%M:%S")
    Image.new("RGB", (32, 32), color).save(path, exif=exif)
    os.utime(path, (taken.timestamp(), taken.timestamp()))
    return path


class Rig:
    """A card of six photos in three bursts, and room for about two photos."""

    def __init__(self, app, db, tmp_path, monkeypatch):
        self.app, self.db, self.tmp_path = app, db, tmp_path
        self.client = app.test_client()
        self.card = tmp_path / "card"
        self.card.mkdir()
        self.nas = tmp_path / "NAS" / "Trip"
        self.photos = [
            _photo(self.card, f"DSC_{i:04}.jpg", (40 * i, 10, 10), datetime(2026, 5, 1, 8 + hour, 0, second))
            for i, (hour, second) in enumerate([(0, 0), (0, 1), (2, 0), (2, 1), (5, 0), (5, 1)], start=1)
        ]
        self.free = 2 * max(p.stat().st_size for p in self.photos)
        self.processed = []
        self.staged_at_once = []
        self.on_process = None
        self.move_result = None
        monkeypatch.setattr(pipeline_job, "run_pipeline_job", self._process)
        monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", self._transfer)
        for module in (import_parts, import_parts_run):
            monkeypatch.setattr(module, "usable_bytes", self._usable)
        for module in (local_processing, import_parts_run):
            monkeypatch.setattr(module, "MIN_PART_BYTES", 1)
        monkeypatch.setattr(import_parts_run, "POLL_SECONDS", 0.02)
        monkeypatch.setattr(import_parts_run, "SPACE_WAIT_SECONDS", 0.1)
        # Copies are what the free space is spent on; working copies are not simulated.
        monkeypatch.setattr(local_processing, "DERIVED_OVERHEAD_RATIO", 0.0)

    def _usable(self, _staging):
        used = sum(p.stat().st_size for p in self.staged())
        return local_processing.MIN_DERIVED_OVERHEAD_BYTES + self.free - used

    def _process(self, _job, _runner, _db_path, _workspace, params, **_kwargs):
        self.staged_at_once.append(len(self.staged()))
        self.processed.append(params)
        return self.on_process(params) if self.on_process else {"ok": True}

    def _transfer(self, source, destination, *_args, **_kwargs):
        if self.move_result:
            return self.move_result
        shutil.copytree(source, destination, dirs_exist_ok=True)
        return 0, "", False

    def staged(self):
        return list((self.tmp_path / "staging").rglob("*.jpg"))

    def archived(self):
        return sorted(p.name for p in self.nas.rglob("*.jpg"))

    def body(self, **extra):
        process = next(p["id"] for p in self.db.processes.list_all() if p["name"] == "Cull-ready")
        return {"sources": [str(self.card)], "destination": str(self.nas), "local_processing": True,
                "split_to_fit": True, "after_import": process, **extra}

    def start(self, **extra):
        response = self.client.post(ROUTE, json=self.body(**extra))
        assert response.status_code == 200, response.get_json()
        return response.get_json()["job_id"]

    def finish(self, job_id):
        return wait_for_job_via_client(self.client, job_id, wait_for_history=True)

    def run(self, **extra):
        return self.finish(self.start(**extra))


@pytest.fixture
def rig(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    from services import pipeline_launch
    monkeypatch.setattr(pipeline_launch, "_chained_classification_blocker", lambda *a: None)
    return Rig(app, db, tmp_path, monkeypatch)


def test_each_part_reaches_the_nas_before_the_next_is_copied(rig):
    job = rig.run()
    assert job["status"] == "completed", job["result"]["errors"]
    result = job["result"]
    assert job["type"] == "import-parts"
    assert [part["photos"] for part in result["parts"]] == [2, 2, 2]
    # Never more originals here than fit, and none left at the end.
    assert rig.staged_at_once[:3] == [2, 2, 2]
    assert rig.staged() == []
    assert rig.archived() == [p.name for p in rig.photos]
    for photo in rig.photos:
        assert next(rig.nas.rglob(photo.name)).read_bytes() == photo.read_bytes()
    assert result["copied"] == 6
    assert result["photos_remaining"] == 0
    assert result["unsafe_files"] == []
    assert result["safe_to_format"] is True


def test_the_whole_import_is_grouped_once_at_the_end(rig):
    result = rig.run()["result"]
    *parts, last = rig.processed
    assert len(parts) == 3
    assert not any(params.skip_classify for params in parts)
    assert last.skip_classify and last.skip_extract_masks and not last.skip_regroup
    assert last.collection_id == result["collection_id"]
    assert rig.db.collections.count_photos(result["collection_id"]) == 6


def test_an_import_that_fits_is_an_ordinary_import(rig):
    rig.free *= 10
    job = rig.run()
    assert job["type"] == "import"
    assert job["result"]["copied"] == 6


def test_a_caller_that_does_not_ask_is_never_split(rig):
    response = rig.client.post(ROUTE, json={**rig.body(), "split_to_fit": False})
    assert rig.finish(response.get_json()["job_id"])["type"] == "import"
    assert rig.client.post(ROUTE, json=rig.body(split_to_fit="yes")).status_code == 400


def test_keeping_photos_local_cannot_be_split(rig):
    response = rig.client.post(ROUTE, json=rig.body(defer_nas_transfer=True))
    assert response.status_code == 409
    data = response.get_json()
    assert data["split_needs_transfer"] is True
    assert data["parts"]["count"] == 3
    assert "Keep photos local" in data["error"]
    assert not rig.nas.exists() and rig.staged() == []


def test_failed_transfer_stops_the_rest_and_keeps_the_photos(rig):
    rig.move_result = (1, "NAS disconnected", False)
    job = rig.run()
    assert job["status"] == "failed"
    result = job["result"]
    assert len(result["parts"]) == 1
    assert len(rig.staged()) == 2
    assert result["photos_remaining"] == 4
    assert result["safe_to_format"] is False
    assert "did not reach the NAS" in result["errors"][0]
    assert all(photo.exists() for photo in rig.photos)
    assert len(rig.db.pending_archives.open_with_review_collection()) == 1


def test_a_transfer_that_did_not_start_stops_the_rest(rig, monkeypatch):
    from services.pipeline_launch import PipelineChain

    original = PipelineChain._enqueue_after_moves
    calls = []

    def enqueue(self, *args):
        move_ids, failures = original(self, *args)
        calls.append(move_ids)
        if len(calls) == 2:
            # One folder of the part started its transfer, another did not.
            failures = [*failures, "2026-05-01/extra: folder guard refused it"]
        return move_ids, failures

    monkeypatch.setattr(PipelineChain, "_enqueue_after_moves", enqueue)
    job = rig.run()
    assert job["status"] == "failed"
    result = job["result"]
    assert len(result["parts"]) == 2
    assert result["photos_remaining"] == 2
    assert result["safe_to_format"] is False
    error = next(error for error in result["errors"] if "did not reach the NAS" in error)
    assert "folder guard refused it" in error
    assert all(photo.exists() for photo in rig.photos)


def test_photos_left_in_a_parts_staging_keep_the_card(rig, monkeypatch):
    # Every part of this run is checked for originals still on this computer.
    monkeypatch.setattr(import_parts_run, "directory_bytes", lambda _path: 1)
    result = rig.run()["result"]
    assert result["photos_remaining"] == 0
    assert result["safe_to_format"] is False
    assert {entry["path"] for entry in result["unsafe_files"]} >= {"Part 1", "Part 2", "Part 3"}


def test_failed_processing_still_sends_the_part_and_goes_on(rig):
    def fail(params):
        if len(rig.processed) == 1:
            raise RuntimeError("model crashed")
        return {"ok": True}

    rig.on_process = fail
    job = rig.run()
    assert job["status"] == "failed"
    assert rig.archived() == [p.name for p in rig.photos]
    assert "model crashed" in job["result"]["errors"][0]
    assert job["result"]["photos_remaining"] == 0


def test_running_out_of_space_stops_and_continue_imports_the_rest(rig):
    room = rig.free

    def fill_disk(_params):
        rig.free = 0
        return {"ok": True}

    rig.on_process = fill_disk
    stopped = rig.run()
    assert stopped["status"] == "failed"
    assert stopped["result"]["photos_remaining"] == 4
    assert "too little" in stopped["result"]["errors"][0]
    route = f"/api/jobs/import-parts/{stopped['id']}/continue"
    assert rig.client.post(route).status_code == 409
    rig.free, rig.on_process = room, None
    response = rig.client.post(route)
    assert response.status_code == 200, response.get_json()
    job = rig.finish(response.get_json()["job_id"])
    assert job["status"] == "completed", job["result"]["errors"]
    assert job["parent_job_id"] == stopped["id"]
    result = job["result"]
    assert [part["number"] for part in result["parts"]] == [1, 2, 3]
    assert rig.archived() == [p.name for p in rig.photos]
    # The verdict and the collection cover the part the first run imported.
    assert result["safe_to_format"] is True, result["unsafe_files"]
    assert rig.db.collections.count_photos(result["collection_id"]) == 6
    refused = rig.client.post(route)
    assert refused.status_code == 409
    assert refused.get_json()["continuation_job_id"] == job["id"]
    rows = rig.client.get(f"/api/jobs/history?limit=1&include_job_id={stopped['id']}").get_json()
    pinned = next(row for row in rows if row["id"] == stopped["id"])
    assert pinned["continuation_job_id"] == job["id"]


def test_continue_refuses_a_source_that_changed(rig):
    rig.on_process = lambda _params: setattr(rig, "free", 0) or {"ok": True}
    room = rig.free
    stopped = rig.run()
    _photo(rig.card, "DSC_0099.jpg", "blue", datetime(2026, 5, 2))
    rig.free, rig.on_process = room, None
    response = rig.client.post(f"/api/jobs/import-parts/{stopped['id']}/continue")
    job = rig.finish(response.get_json()["job_id"])
    assert job["status"] == "failed"
    assert "source changed" in job["result"]["errors"][0]
    assert job["result"]["photos_remaining"] == 4
    assert len(rig.archived()) == 2


def test_a_file_replaced_during_the_import_stops_before_its_part(rig):
    def replace(_params):
        if len(rig.processed) == 1:
            _photo(rig.card, rig.photos[2].name, "white", datetime(2026, 5, 3))
        return {"ok": True}

    rig.on_process = replace
    result = rig.run()["result"]
    assert "changed since this import started" in result["errors"][0]
    assert result["photos_remaining"] == 4
    assert len(rig.archived()) == 2


def test_a_photo_added_during_the_import_keeps_the_card(rig):
    def add(_params):
        if len(rig.processed) == 1:
            _photo(rig.card, "DSC_0099.jpg", "blue", datetime(2026, 5, 2))
        return {"ok": True}

    rig.on_process = add
    job = rig.run()
    assert job["status"] == "completed", job["result"]["errors"]
    assert job["result"]["safe_to_format"] is False
    assert any("changed during the import" in item["reason"] for item in job["result"]["unsafe_files"])


def test_sidecars_travel_with_their_photo_and_a_stray_one_keeps_the_card(rig):
    (rig.card / "DSC_0003.xmp").write_text("<x:xmpmeta xmlns:x='adobe:ns:meta/'/>")
    result = rig.run()["result"]
    assert result["safe_to_format"] is True, result["unsafe_files"]
    assert len(list(rig.nas.rglob("DSC_0003.xmp"))) == 1


def test_a_sidecar_without_a_photo_keeps_the_card(rig):
    (rig.card / "NOTES.xmp").write_text("<x:xmpmeta xmlns:x='adobe:ns:meta/'/>")
    result = rig.run()["result"]
    assert result["safe_to_format"] is False
    assert [item["path"] for item in result["unsafe_files"]] == [str(rig.card / "NOTES.xmp")]


def test_files_the_user_left_out_are_not_imported_and_keep_the_card(rig):
    chosen = [str(p) for p in rig.photos[:5]]
    result = rig.run(include_paths=chosen, previewed_count=6, checked_count=5)["result"]
    assert result["copied"] == 5
    assert rig.photos[5].name not in rig.archived()
    assert result["safe_to_format"] is False
    assert [item["path"] for item in result["unsafe_files"]] == ["Deselected files"]


def test_cancel_during_processing_lets_the_part_finish(rig):
    entered, release = threading.Event(), threading.Event()

    def hold(_params):
        entered.set()
        assert release.wait(synchronization_timeout(20))
        return {"ok": True}

    rig.on_process = hold
    job_id = rig.start()
    assert entered.wait(synchronization_timeout(20))
    assert rig.client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    job = rig.finish(job_id)
    assert job["status"] == "cancelled"
    assert job["result"]["photos_remaining"] == 4
    assert "continue as their own jobs" in job["result"]["parts"][0]["outcome"]
    release.set()
    processed = rig.finish(job["result"]["parts"][0]["process_job_id"]) if job["result"]["parts"][0].get(
        "process_job_id") else None
    assert processed and processed["status"] == "completed"
    for move_id in processed["result"]["move_job_ids"]:
        assert rig.finish(move_id)["status"] == "completed"
    assert len(rig.archived()) == 2


def test_processing_paused_for_disk_space_keeps_the_import_waiting(rig, monkeypatch):
    paused = threading.Event()

    def short_of_space(job, runner, *_args, **_kwargs):
        if not paused.is_set():
            assert runner.pause_job(job["id"])
            runner.push_event(job["id"], "progress", {"pause_reason": "Paused: only 1.0 GB free"})
            paused.set()
            assert not runner.wait_if_paused(job["id"], publish_paused=True)
        return {"ok": True}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", short_of_space)
    job_id = rig.start()
    assert paused.wait(synchronization_timeout(20))
    runner = rig.app._job_runner
    _wait_until(lambda: "only 1.0 GB free" in runner.get(job_id)["progress"]["phase"])
    assert runner.get(job_id)["status"] == "running"
    process_id = next(job["id"] for job in runner.list_jobs() if job["type"] == "pipeline")
    assert rig.client.post(f"/api/jobs/{process_id}/resume").status_code == 200
    assert rig.finish(job_id)["status"] == "completed"
    assert len(rig.archived()) == 6


def test_a_running_split_import_warns_about_low_space(rig, monkeypatch):
    entered, release = threading.Event(), threading.Event()

    def hold(_params):
        entered.set()
        assert release.wait(synchronization_timeout(20))
        return {"ok": True}

    rig.on_process = hold
    monkeypatch.setattr(import_parts_run, "tightest_disk", lambda paths: DiskReading(paths[0], 5 * GIB, 1000 * GIB))
    job_id = rig.start()
    assert entered.wait(synchronization_timeout(20))
    progress = rig.app._job_runner.get(job_id)["progress"]
    release.set()
    assert "5.0 GB free" in progress["space_warning"]
    assert rig.finish(job_id)["status"] == "completed"


def test_parts_do_not_block_their_own_transfer_and_follow_the_import(rig):
    job = rig.run()
    children = rig.db.job_history.followers(job["id"], "import")
    assert len(children) == 3
    configs = [json.loads(row["config"]) for row in children]
    assert [config["import_part"]["number"] for config in configs] == [1, 2, 3]
    assert {len(config["include_paths"]) for config in configs} == {2}
    first = json.loads(children[0]["result"])
    assert first["part_verified"] is True and first["safe_to_format"] is False
    assert first["unsafe_files"][0]["path"] == "Part 1 of a larger import"
    assert "deselected" not in first["unsafe_files"][0]["reason"]


def test_repeating_a_split_import_copies_nothing(rig):
    rig.run()
    result = rig.run()["result"]
    assert result["copied"] == 0 and result["skipped_duplicate"] == 6
    assert result["errors"] == [] and result["safe_to_format"] is True
    assert len(rig.archived()) == 6


def test_storage_check_describes_the_parts(rig, monkeypatch):
    from services import import_storage
    monkeypatch.setattr(import_storage, "_mounted_free_bytes", lambda *_a: None)
    body = {key: value for key, value in rig.body().items() if key in ("sources", "destination")}
    data = rig.client.post("/api/import/storage-preview", json=body).get_json()
    assert data["parts"]["count"] == 3
    assert "about 3 parts" in data["parts"]["summary"]
    rig.free *= 10
    assert rig.client.post("/api/import/storage-preview", json=body).get_json()["parts"] is None


def test_a_name_used_by_two_cameras_on_one_day_keeps_both_photos(rig):
    second = rig.tmp_path / "second"
    second.mkdir()
    twin = _photo(second, rig.photos[0].name, "blue", datetime(2026, 5, 1, 18))
    job = rig.run(sources=[str(rig.card), str(second)])
    assert job["status"] == "completed", job["result"]["errors"]
    contents = {p.read_bytes() for p in Path(rig.nas).rglob("DSC_0001*.jpg")}
    assert contents == {rig.photos[0].read_bytes(), twin.read_bytes()}


def _wait_until(ready):
    pause = threading.Event()
    for _ in range(int(synchronization_timeout(20) / 0.02)):
        if ready():
            return
        pause.wait(0.02)
    raise AssertionError("timed out")


def _hook_copies(monkeypatch, hook):
    from import_job import transports

    real = transports.copy_and_hash_verify

    def copy(src, *args, **kwargs):
        hook(Path(src).name)
        return real(src, *args, **kwargs)

    monkeypatch.setattr(transports, "copy_and_hash_verify", copy)


def test_cancel_while_copying_resumes_in_the_same_folder(rig, monkeypatch):
    runner = rig.app._job_runner
    ids = {}
    ready = threading.Event()

    def hook(name):
        if name == "DSC_0004.jpg" and not ids.get("cancelled"):
            assert ready.wait(synchronization_timeout(20))
            ids["cancelled"] = True
            runner.cancel_job(ids["job"])
            child = next(j["id"] for j in runner.list_jobs() if j["type"] == "import" and j["status"] == "running")
            _wait_until(lambda: runner.cancellation_requested(child))

    _hook_copies(monkeypatch, hook)
    ids["job"] = rig.start()
    ready.set()
    job = rig.finish(ids["job"])
    assert job["status"] == "cancelled"
    assert job["result"]["photos_remaining"] == 4
    assert job["result"]["safe_to_format"] is False
    left = {p.name for p in rig.staged()}
    assert left and left <= {"DSC_0003.jpg", "DSC_0004.jpg"}
    response = rig.client.post(f"/api/jobs/import-parts/{job['id']}/continue")
    assert response.status_code == 200, response.get_json()
    resumed = rig.finish(response.get_json()["job_id"])
    assert resumed["status"] == "completed", resumed["result"]["errors"]
    # The part resumed in the folder it had, so its copies are not left behind.
    assert rig.staged() == []
    assert rig.archived() == [p.name for p in rig.photos]
    assert [part["photos"] for part in resumed["result"]["parts"]] == [2, 2, 2]
    assert resumed["result"]["safe_to_format"] is True, resumed["result"]["unsafe_files"]
    assert rig.db.collections.count_photos(resumed["result"]["collection_id"]) == 6


def test_a_failed_part_is_retried_on_its_own_then_the_rest_continues(rig, monkeypatch):
    broken = {"DSC_0002.jpg"}

    def hook(name):
        if name in broken:
            raise OSError("card read error")

    _hook_copies(monkeypatch, hook)
    stopped = rig.run()
    assert stopped["status"] == "failed"
    assert "Retry it from its own import job" in stopped["result"]["errors"][0]
    assert stopped["result"]["photos_remaining"] == 4
    broken.clear()
    part = rig.finish(stopped["result"]["parts"][0]["import_job_id"])
    config = part["config"]
    retry = rig.finish(rig.client.post(ROUTE, json={
        **import_parts_run.request_body(config), "parent_import_job_id": part["id"],
        "carry_photo_ids": part["result"]["photo_ids"], "defer_nas_transfer": False,
        **{key: config[key] for key in ("include_paths", "previewed_count", "checked_count")},
    }).get_json()["job_id"])
    assert retry["result"]["part_verified"] is True, retry["result"]
    processed = rig.finish(retry["result"]["process_job_id"])
    for move_id in processed["result"]["move_job_ids"]:
        rig.finish(move_id)
    response = rig.client.post(f"/api/jobs/import-parts/{stopped['id']}/continue")
    job = rig.finish(response.get_json()["job_id"])
    assert job["status"] == "completed", job["result"]["errors"]
    assert rig.archived() == [p.name for p in rig.photos]
    assert job["result"]["safe_to_format"] is True, job["result"]["unsafe_files"]


def test_a_restart_leaves_a_run_that_can_be_continued(rig):
    from db import Database
    from jobs import JobRunner

    entered, release = threading.Event(), threading.Event()

    def hold(_params):
        entered.set()
        assert release.wait(synchronization_timeout(20))
        return {"ok": True}

    rig.on_process = hold
    job_id = rig.start()
    assert entered.wait(synchronization_timeout(20))
    _wait_until(lambda: json.loads(rig.db.job_history.get(job_id)["result"] or "{}").get("photos_remaining") == 4)
    copy = str(rig.tmp_path / "crashed.db")
    rig.db.conn.execute("VACUUM INTO ?", (copy,))
    release.set()
    rig.finish(job_id)
    with Database(copy) as crashed:
        JobRunner(crashed)
        row = crashed.job_history.get(job_id)
        result = json.loads(row["result"])
    assert row["status"] == "failed" and result["interrupted"]
    assert result["photos_remaining"] == 4
    assert result["source_snapshots"]


def _stop_after_first_part(rig):
    room = rig.free
    rig.on_process = lambda _: setattr(rig, "free", 0) or {"ok": True}
    stopped = rig.run()
    rig.free, rig.on_process = room, None
    assert stopped["result"]["photos_remaining"] == 4
    return f"/api/jobs/import-parts/{stopped['id']}/continue"


@pytest.mark.parametrize("damage", ["missing", "rewritten", "sidecar"])
def test_continue_rechecks_earlier_archive_bytes(rig, damage):
    rig.photos[0].with_suffix(".xmp").write_text("<x:xmpmeta xmlns:x='adobe:ns:meta/'/>")
    route = _stop_after_first_part(rig)
    target = next(rig.nas.rglob(rig.photos[0].name))
    if damage == "missing":
        target.unlink()
    elif damage == "sidecar":
        target.with_suffix(".xmp").unlink()
    else:
        old = target.stat()
        target.write_bytes(b"x" * old.st_size)
        os.utime(target, ns=(old.st_atime_ns, old.st_mtime_ns))
    job = rig.finish(rig.client.post(route).get_json()["job_id"])
    assert job["status"] == "failed"
    assert not job["result"]["safe_to_format"]
    assert "NAS" in str(job["result"]["errors"])
    assert any(item["path"] == "Unverified files" for item in job["result"]["unsafe_files"])


def test_duplicate_only_in_another_staging_folder_cannot_clear_card(rig):
    free = rig.free
    rig.free *= 10
    job = rig.run(defer_nas_transfer=True)
    rig.finish(job["result"]["process_job_id"])
    assert len(rig.staged()) == 6 and not rig.archived()
    rig.free = free + sum(p.stat().st_size for p in rig.staged())
    result = rig.run()["result"]
    assert result["skipped_duplicate"]
    assert not result["safe_to_format"]
    assert "NAS" in str(result["errors"])
    assert "On the NAS" not in result["parts"][0]["outcome"]


def test_cannot_skip_a_failed_part_or_retry_a_subset(rig, monkeypatch):
    def fail(name):
        if name == "DSC_0002.jpg":
            raise OSError("read failed")

    _hook_copies(monkeypatch, fail)
    stopped = rig.run()
    route = f"/api/jobs/import-parts/{stopped['id']}/continue"
    response = rig.client.post(route)
    assert response.status_code == 409
    assert "retry" in response.get_json()["error"].lower()
    part = rig.finish(stopped["result"]["parts"][0]["import_job_id"])
    config = part["config"]
    request = {
        **import_parts_run.request_body(config), "parent_import_job_id": part["id"],
        "carry_photo_ids": part["result"]["photo_ids"], "previewed_count": config["previewed_count"],
        "include_paths": config["include_paths"][:1], "checked_count": 1,
    }
    response = rig.client.post(ROUTE, json=request)
    assert response.status_code == 400
    assert "selection" in response.get_json()["error"]


def test_retry_space_only_credits_selected_matching_originals(rig, monkeypatch):
    from types import SimpleNamespace

    from services.import_photos import _ImportPhotosJob

    root = rig.tmp_path / "partial"
    root.mkdir()
    a, b = rig.photos[:2]
    shutil.copy2(a, root / a.name)
    (root / ".vireo-import-incomplete.tmp").write_bytes(b.read_bytes())
    attempt = SimpleNamespace(
        destination=str(rig.nas), managed_staging={"destination": str(root)}, folder_template="",
        sources=[str(rig.card)], file_types="both", recursive=True, source_snapshots={"existing": True},
        include_paths={str(b)}, vireo_dir=str(rig.tmp_path), pending_archive_id=None)
    credits = []

    def plan(_root, size, *, staged_bytes):
        assert size == b.stat().st_size
        credits.append(staged_bytes)
        return {"enough": True}

    monkeypatch.setattr(local_processing, "storage_plan", plan)
    _ImportPhotosJob._prepare_import_destination(attempt)
    shutil.copy2(b, root / b.name)
    _ImportPhotosJob._prepare_import_destination(attempt)
    assert credits == [0, b.stat().st_size]


def test_old_partial_retry_cannot_stand_for_a_whole_part():
    from unittest.mock import Mock

    db = Mock()
    parent = {"workspace_id": 1, "id": "part", "config": json.dumps({"include_paths": ["a", "b"]})}
    retry = {"status": "completed", "id": "retry", "config": json.dumps({"include_paths": ["a"]}),
             "result": json.dumps({"ok": True, "copied": 1, "part_verified": True})}
    db.job_history.terminal_import_lineage.return_value = [retry]
    assert import_parts_run._completed_retry(db, parent) is None
