"""A disconnected share is one recoverable outage, not a library of bad photos."""

import json
from pathlib import Path

import pytest
import source_volumes
import volume_reachability
from PIL import Image
from services import photo_ingest
from wait import wait_for_job_via_client


def _paused(client, job_id):
    job = wait_for_job_via_client(client, job_id, terminal={"paused", "failed", "completed", "cancelled"})
    assert job["status"] == "paused", job
    assert "/share" in job["progress"]["pause_reason"]
    assert not job["errors"]
    return job


def _resume(client, job_id, share):
    share.online = True
    assert client.post(f"/api/jobs/{job_id}/resume").status_code == 200
    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed", job
    assert not job["progress"].get("pause_reason")
    return job


def _second(db, first):
    folder_id = db.photos.get(first)["folder_id"]
    path = Path(db.folders.get(folder_id)["path"]) / "second.jpg"
    Image.new("RGB", (32, 32), "blue").save(path)
    return photo_ingest.add_photo(
        db, folder_id, path.name, ".jpg", path.stat().st_size, path.stat().st_mtime, width=32, height=32,
    )


def test_two_jobs_share_one_outage_and_recover_without_overriding_manual_pause(
    client_with_photo, photo_share, monkeypatch,
):
    app, db, pid = client_with_photo
    client = app.test_client()
    monkeypatch.setattr(source_volumes, "_RECHECK_SECONDS", 0.02)
    photo_share.online = False
    previews = client.post("/api/jobs/previews", json={"photo_ids": [pid]}).json["job_id"]
    _paused(client, previews)
    thumbs = client.post("/api/jobs/thumbnails").json["job_id"]
    _paused(client, thumbs)
    assert photo_share.probes == 1
    assert not app._job_runner.pause_job(thumbs)  # Add an independent user pause.
    photo_share.online = True
    photo_share.now += 31
    finished = wait_for_job_via_client(client, previews)
    assert finished["status"] == "completed" and finished["result"]["generated"] == 1
    assert photo_share.probes == 2
    assert app._job_runner.pause_requested(thumbs)
    assert db.photos.get(pid)["thumb_path"] is None
    assert _resume(client, thumbs, photo_share)["result"]["generated"] == 1


def test_outage_is_scoped_to_one_volume_and_local_work_needs_no_probe(monkeypatch):
    probes = []
    gate = volume_reachability.VolumeReachability(probe=lambda root: probes.append(root) or root != "/nas")
    monkeypatch.setattr(volume_reachability, "photo_sources", gate)
    monkeypatch.setattr(volume_reachability, "mount_root_candidates_checked",
                        lambda path: ([] if path == "local" else [path], True))
    one = source_volumes.SourceVolumes(None, {})
    two = source_volumes.SourceVolumes(None, {})
    with pytest.raises(source_volumes.SourceOffline):
        one.check("/nas")
    two.check("local")
    two.check("/usb")
    with pytest.raises(source_volumes.SourceOffline):
        two.check("/nas", refresh=True)
    assert two.read("/nas", lambda: "cached", local=True) == "cached"
    assert probes == ["/nas", "/usb"]


@pytest.mark.parametrize("stage", ["thumbnails", "previews"])
def test_process_retries_just_the_interrupted_photo(client_with_photo, photo_share, monkeypatch, stage):
    import thumbnails
    from pipeline_stages import media

    app, db, first = client_with_photo
    client = app.test_client()
    ids = [first, _second(db, first)]
    collection = db.collections.add("Trip", json.dumps([{"field": "photo_ids", "value": ids}]))
    db.commit()
    calls = []
    render = thumbnails.generate_thumbnail if stage == "thumbnails" else media.materialize_preview

    def drop(*args, **kwargs):
        calls.append(args[0] if stage == "thumbnails" else args[1]["id"])
        if len(calls) == 2:
            photo_share.online = False
            if stage == "thumbnails":
                return None
            raise media.PreviewMaterializationError("source unavailable")
        return render(*args, **kwargs)

    if stage == "thumbnails":
        monkeypatch.setattr(thumbnails, "generate_thumbnail", drop)
    else:
        monkeypatch.setattr(media, "materialize_preview", drop)
    job_id = client.post("/api/jobs/pipeline", json={
        "collection_id": collection, "skip_classify": True, "skip_extract_masks": True, "skip_regroup": True,
    }).json["job_id"]
    _paused(client, job_id)
    assert len(calls) == 2
    finished = _resume(client, job_id, photo_share)
    assert len(calls) == 3 and calls[-1] == calls[1] != calls[0]
    assert finished["result"]["stages"][stage]["failed"] == 0


@pytest.mark.parametrize("endpoint", ["verify-hashes", "audit"])
def test_hash_read_commits_prefix_and_never_records_outage_as_damage(
    client_with_photo, photo_share, monkeypatch, endpoint,
):
    import scanner

    app, db, first = client_with_photo
    second = _second(db, first)
    client = app.test_client()
    compute = scanner.compute_file_hash
    reads = []

    def disconnect(path):
        reads.append(path)
        if len(reads) == 2:
            photo_share.online = False
            raise OSError("share dropped")
        return compute(path)

    monkeypatch.setattr(scanner, "compute_file_hash", disconnect)
    job_id = client.post("/api/jobs/" + endpoint, json={"check": "integrity"}).json["job_id"]
    _paused(client, job_id)
    prefix, pending = db.audit.get_integrity_photos([first, second])
    assert prefix["hash_status"] == "ok"
    assert pending["hash_checked_at"] is None
    assert not db.audit.get_runs()
    _resume(client, job_id, photo_share)
    assert db.audit.get_integrity_photos([second])[0]["hash_status"] == "ok"
    assert len(reads) == 3 and reads[1] == reads[2]


@pytest.mark.parametrize("endpoint", ["offline-cache", "prepare-full-resolution"])
def test_disconnected_original_is_not_saved_as_missing(client_with_photo, photo_share, endpoint):
    app, db, pid = client_with_photo
    client = app.test_client()
    photo_share.online = False
    job_id = client.post("/api/jobs/" + endpoint, json={"photo_ids": [pid]}).json["job_id"]
    _paused(client, job_id)
    assert db.caches.offline_original_get(pid) is None
    _resume(client, job_id, photo_share)
    assert db.caches.offline_original_get(pid)["status"] == "cached"


def test_export_retries_decode_without_rewriting_finished_outputs(client_with_photo, photo_share, tmp_path, monkeypatch):
    import export

    app, db, first = client_with_photo
    ids = [first, _second(db, first)]
    client = app.test_client()
    destination = tmp_path / "export"
    decode = export.load_export_image
    reads = []

    def disconnect(photo, *args, **kwargs):
        reads.append(photo["id"])
        if len(reads) == 2:
            photo_share.online = False
            raise FileNotFoundError("source file missing")
        return decode(photo, *args, **kwargs)

    monkeypatch.setattr(export, "load_export_image", disconnect)
    job_id = client.post("/api/jobs/export", json={
        "photo_ids": ids, "destination": str(destination), "naming_template": "{seq}",
    }).json["job_id"]
    _paused(client, job_id)
    assert len(list(destination.iterdir())) == 1
    _resume(client, job_id, photo_share)
    assert reads == [*ids, ids[-1]]
    assert len(list(destination.iterdir())) == 2


def test_resume_releases_stuck_probe_and_cached_previews_stay_available(
    client_with_photo, photo_share, monkeypatch,
):
    app, _, pid = client_with_photo
    client = app.test_client()
    photo_share.online = False
    invalidations = []
    original = volume_reachability._forget_wedged_probes

    def release():
        invalidations.append(True)
        original()

    monkeypatch.setattr(volume_reachability, "_forget_wedged_probes", release)
    body = {"photo_ids": [pid]}
    job_id = client.post("/api/jobs/previews", json=body).json["job_id"]
    _paused(client, job_id)
    _resume(client, job_id, photo_share)
    assert invalidations == [True]
    photo_share.online = False
    volume_reachability.photo_sources.mark_offline("/share")
    cached = client.post("/api/jobs/previews", json=body).json["job_id"]
    result = wait_for_job_via_client(client, cached)
    assert result["status"] == "completed" and result["result"]["skipped"] == 1


def test_offline_report_during_a_probe_wins_over_late_success():
    def probe(root):
        gate.mark_offline(root)
        return True

    gate = volume_reachability.VolumeReachability(probe=probe)
    assert not gate.root_reachable("/share")
    assert not gate.root_reachable("/share")


def test_detection_retries_before_recording_a_detector_run(client_with_photo, photo_share, monkeypatch):
    from unittest.mock import Mock

    from classify_job import detection

    _, db, pid = client_with_photo
    photo = db.photos.get(pid)
    folders = db.folders.paths_by_id([photo["folder_id"]])
    job = {"id": "detect", "progress": {}}
    runner = Mock()
    runner.cancellation_requested.return_value = False
    runner.is_cancelled.return_value = False
    calls = []

    def detect(path):
        calls.append(path)
        if len(calls) == 1:
            photo_share.online = False
            return None
        return []

    def reconnect(job_id, *, cause, accept_existing):
        assert not db.model_runs.get_detector_run_photo_ids("megadetector-v6")
        photo_share.online = True
        return True

    runner.pause_job.side_effect = reconnect
    monkeypatch.setattr(detection, "detect_animals", detect)
    monkeypatch.setattr(detection, "get_primary_detection", lambda found: None)
    _, _, processed = detection._detect_batch(
        [photo], folders, runner, job, False, db, det_conf_threshold=0.2,
        volumes=source_volumes.SourceVolumes(runner, job),
    )
    assert len(calls) == 2 and calls[0] == calls[1]
    assert processed == {pid}
    assert db.model_runs.get_detector_run_photo_ids("megadetector-v6") == {pid}


def test_cancel_during_disconnected_reclassification_preserves_old_predictions(
    client_with_photo, photo_share, monkeypatch,
):
    from unittest.mock import Mock

    from classify_job.classify_pass import ClassifierModel, _classify_photos

    _, db, pid = client_with_photo
    photo = db.photos.get(pid)
    folders = db.folders.paths_by_id([photo["folder_id"]])
    job = {"id": "classify", "pausable": True, "progress": {}}
    clear = Mock()
    monkeypatch.setattr(db.predictions, "clear", clear)
    runner = Mock()
    runner.is_cancelled.side_effect = [False, True]
    runner.cancellation_requested.return_value = True
    photo_share.online = False
    _, failed, _ = _classify_photos(
        [photo], folders, {}, ClassifierModel(None, "timm", "test"), runner, job, db,
        reclassify=True,
    )
    runner.pause_job.assert_called_once()
    clear.assert_not_called()
    assert failed == 0


def test_missing_candidate_folder_is_resolved_before_inspection(client_with_photo, photo_share):
    from types import SimpleNamespace
    from unittest.mock import Mock

    import representative_quality

    _, db, pid = client_with_photo
    run = SimpleNamespace(db=db, prepared=Mock())
    run.prepared.get.return_value = None
    candidate = SimpleNamespace(pid=pid, photo={})
    inspect = Mock()
    photo_share.online = False
    with pytest.raises(source_volumes.SourceOffline, match="/share"):
        representative_quality.assess(
            run, candidate, "Aves", inspect, volumes=source_volumes.SourceVolumes(None, {}),
        )
    inspect.assert_not_called()


def test_resume_immediately_after_joining_a_pending_pause(client_with_photo, photo_share, monkeypatch):
    app, _, _ = client_with_photo
    client = app.test_client()
    runner = app._job_runner
    pause = runner.pause_job
    photo_share.online = False

    def race(job_id, **options):
        assert pause(job_id)  # A user pause landed during the read.
        accepted = pause(job_id, **options)
        photo_share.online = True
        assert runner.resume_job(job_id)
        return accepted

    monkeypatch.setattr(runner, "pause_job", race)
    job_id = client.post("/api/jobs/thumbnails").json["job_id"]
    finished = wait_for_job_via_client(client, job_id)
    assert finished["status"] == "completed", finished
    assert finished["result"]["generated"] == 1


def test_edited_raw_does_not_record_a_decode_failure_during_disconnect(
    client_with_photo, photo_share, monkeypatch,
):
    import thumbnails

    app, db, pid = client_with_photo
    client = app.test_client()
    folder = Path(db.folders.get(db.photos.get(pid)["folder_id"])["path"])
    (folder / "test.nef").write_bytes(b"raw")
    with db.transaction():
        db.conn.execute(
            "UPDATE photos SET filename='test.nef', extension='.nef', companion_path='test.jpg' WHERE id=?",
            (pid,),
        )
        db.set_photo_edit_recipe(pid, {"rotation": 90})
    attempts = []
    render = thumbnails.generate_thumbnail

    def disconnect(photo_id, source_path, *args, **kwargs):
        attempts.append(source_path)
        if len(attempts) == 1:
            photo_share.online = False
            return None
        return render(photo_id, str(Path(source_path).with_suffix(".jpg")), *args, **kwargs)

    monkeypatch.setattr(thumbnails, "generate_thumbnail", disconnect)
    job_id = client.post("/api/jobs/thumbnails").json["job_id"]
    _paused(client, job_id)
    assert len(attempts) == 1 and attempts[0].endswith(".nef")
    assert db.photos.get(pid)["working_copy_failed_at"] is None
    _resume(client, job_id, photo_share)
    assert attempts == [attempts[0]] * 2
    assert db.photos.get(pid)["working_copy_failed_at"] is None
