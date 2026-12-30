import threading

from repositories.videos import list_clips
from video_import import import_videos
from xmp.editor import SidecarEditor


def write_rating(path, rating):
    editor = SidecarEditor(path)
    editor.set_rating(rating, create=True)
    editor.commit()


def test_mixed_card_retry_and_conflict(db, tmp_path):
    db.commit()
    card = tmp_path / "card"
    card.mkdir()
    (card / "bird.NEF").write_bytes(b"photo")
    (card / "bird.MOV").write_bytes(b"damaged clip")
    write_rating(str(card / "bird.MOV.xmp"), 4)
    write_rating(str(card / "bird.xmp"), 2)
    archive = tmp_path / "archive"
    for _ in range(2):
        result = import_videos(db, [card], archive)
        assert result["indexed"] == 1
        assert not result["errors"]
        assert len(result["warnings"]) == 1
    clip, = list_clips(db)
    assert clip["rating"] == 4
    assert not (archive / "Videos/bird.xmp").exists()
    (card / "bird.MOV").write_bytes(b"different clip")
    assert import_videos(db, [card], archive)["errors"]
    assert (archive / "Videos/bird.MOV").read_bytes() == b"damaged clip"
    assert (card / "bird.MOV").read_bytes() == b"different clip"
    assert db.photos.count() == 0
    assert list_clips(db) == [clip]


def test_mixed_import_job(app_and_db, tmp_path):
    from PIL import Image
    from wait import wait_for_job_via_client

    app, db = app_and_db
    card = tmp_path / "card"
    card.mkdir()
    Image.new("RGB", (64, 64)).save(card / "bird.jpg")
    (card / "bird.mov").write_bytes(b"broken but recoverable")
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [str(card)], "destination": str(tmp_path / "archive"),
        "include_videos": True, "after_import": None, "allow_missing_exiftool": True,
    })
    assert response.status_code == 200, response.json
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job.get("errors")
    assert job["result"]["videos"]["indexed"] == 1
    assert not job["result"]["safe_to_format"]
    assert list_clips(db)[0]["name"] == "bird.mov"
    assert db.photos.count() == 4


def test_low_disk_space_is_still_reported_while_videos_copy(app_and_db, tmp_path, monkeypatch):
    import disk_space_watch
    import video_import
    from local_processing import GIB
    from PIL import Image
    from testing.waits import synchronization_timeout
    from wait import wait_for_job_via_client

    app, _db = app_and_db
    card = tmp_path / "card"
    card.mkdir()
    Image.new("RGB", (64, 64)).save(card / "bird.jpg")
    (card / "bird.mov").write_bytes(b"clip")
    monkeypatch.setattr(disk_space_watch, "read_disks",
                        lambda paths: [disk_space_watch.DiskReading(paths[0], 5 * GIB, 1000 * GIB)])
    seen = []
    copy = video_import.import_videos

    def copying(*args, **kwargs):
        job = app._job_runner.list_jobs()[0]
        for _ in range(int(synchronization_timeout(5) / 0.01)):
            seen[:] = [job["progress"].get("space_warning")]
            if seen[0]:
                break
            threading.Event().wait(0.01)
        return copy(*args, **kwargs)

    monkeypatch.setattr(video_import, "import_videos", copying)
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [str(card)], "destination": str(tmp_path / "archive"),
        "include_videos": True, "after_import": None, "allow_missing_exiftool": True,
    })
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job.get("errors")
    assert "5.0 GB free" in seen[0]
    assert not job["progress"].get("space_warning")


def test_mixed_import_video_discovery_failure_keeps_photo_result(app_and_db, tmp_path, monkeypatch):
    import video_import
    from PIL import Image
    from video_media import VideoError
    from wait import wait_for_job_via_client

    app, db = app_and_db
    card = tmp_path / "card"
    card.mkdir()
    Image.new("RGB", (64, 64)).save(card / "bird.jpg")
    (card / "bird.mov").write_bytes(b"clip")

    def unreadable(root, recursive):
        raise VideoError("Select an accessible source folder.")
        yield  # pragma: no cover - makes this a generator like _clips

    monkeypatch.setattr(video_import, "_clips", unreadable)
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [str(card)], "destination": str(tmp_path / "archive"),
        "include_videos": True, "after_import": None, "allow_missing_exiftool": True,
    })
    assert response.status_code == 200, response.json
    job = wait_for_job_via_client(client, response.json["job_id"])
    result = job["result"]
    assert result, job.get("errors")
    assert result["photo_ids"]
    assert len(result["videos"]["errors"]) == 1
    assert result["videos"]["indexed"] == 0
    assert result["ok"] is False
    assert "tags_applied" in result
    assert not list_clips(db)


def test_mixed_import_cancelled_between_clips_keeps_result(app_and_db, tmp_path, monkeypatch):
    from PIL import Image
    from wait import wait_for_job_via_client

    app, db = app_and_db
    card = tmp_path / "card"
    card.mkdir()
    Image.new("RGB", (64, 64)).save(card / "bird.jpg")
    (card / "a.mov").write_bytes(b"first clip")
    (card / "b.mov").write_bytes(b"second clip")
    push = app._job_runner.push_event

    def cancel_after_first_clip(job_id, event_type, data):
        push(job_id, event_type, data)
        if event_type == "progress" and data.get("phase") == "Verifying videos":
            app._job_runner.cancel_job(job_id)

    monkeypatch.setattr(app._job_runner, "push_event", cancel_after_first_clip)
    client = app.test_client()
    response = client.post("/api/jobs/import-photos", json={
        "sources": [str(card)], "destination": str(tmp_path / "archive"),
        "include_videos": True, "after_import": None, "allow_missing_exiftool": True,
    })
    assert response.status_code == 200, response.json
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "cancelled", job.get("errors")
    result = job["result"]
    assert result["cancelled"] is True
    assert result["photo_ids"]
    assert result["videos"]["indexed"] == 1
    assert "cancelled" not in result["videos"]
    assert len(list_clips(db)) == 1


def test_video_only_failure_retry_after_disconnect(app_and_db, tmp_path, monkeypatch):
    import pipeline_job
    from PIL import Image
    from wait import wait_for_job_via_client

    app, db = app_and_db
    client = app.test_client()
    card = tmp_path / "card"
    card.mkdir()
    Image.new("RGB", (64, 64)).save(card / "bird.jpg")
    source = card / "bird.mov"
    source.write_bytes(b"clip")
    archive = tmp_path / "archive"
    target = archive / "Videos" / source.name
    body = {"sources": [str(card)], "destination": str(archive), "include_videos": True,
            "after_import": None, "allow_missing_exiftool": True}

    def run():
        response = client.post("/api/jobs/import-photos", json=body)
        assert response.status_code == 200, response.json
        job_id = response.json["job_id"]
        job = wait_for_job_via_client(client, job_id)
        assert job["result"], job.get("errors")
        return job_id, job["result"]

    # Leave the mount directory visible after the photo phase, like a
    # detached network filesystem on Linux.
    mounted = True
    push = app._job_runner.push_event

    def disconnect(job_id, event_type, data):
        nonlocal mounted
        if event_type == "progress" and data.get("phase") == "Verifying videos":
            mounted = False
        push(job_id, event_type, data)

    with monkeypatch.context() as patch:
        patch.setattr(app._job_runner, "push_event", disconnect)
        patch.setattr(pipeline_job, "_archive_mount_baseline", lambda *args: {str(tmp_path): mounted})
        patch.setattr(pipeline_job, "_unmounted_since_baseline",
                      lambda baseline: str(tmp_path) if baseline.get(str(tmp_path)) and not mounted else None)
        parent_id, failed = run()
        assert failed["photo_ids"] and not failed["failed"]
        assert "disconnected" in failed["videos"]["errors"][0]
        assert not target.parent.exists() and not list_clips(db)
        assert not failed["safe_to_format"]
        body.update(parent_import_job_id=parent_id, carry_photo_ids=failed["photo_ids"])
        mounted = True
        patch.setattr(app._job_runner, "push_event", push)
        _, result = run()
    assert result["videos"]["indexed"] == 1, result
    assert target.read_bytes() == source.read_bytes()
    assert db.photos.count() == 4


def test_video_retry_rejects_new_clips(db, tmp_path):
    import pytest
    from video_media import VideoError

    card = tmp_path / "card"
    card.mkdir()
    (card / "a.mov").write_bytes(b"one")
    snapshot = {}
    import_videos(db, [str(card)], tmp_path / "dest", snapshots=snapshot)
    (card / "b.mov").write_bytes(b"two")
    with pytest.raises(VideoError, match="source changed"):
        import_videos(db, [str(card)], tmp_path / "dest", snapshots={}, previous=snapshot)
    assert not (tmp_path / "dest/Videos/b.mov").exists()


def test_video_retry_rejects_new_clips_through_symlinked_source(db, tmp_path):
    import pytest
    from import_job import _capture_source_snapshots
    from video_media import VideoError

    card = tmp_path / "card"
    card.mkdir()
    (card / "a.mov").write_bytes(b"one")
    link = tmp_path / "link"
    link.symlink_to(card)
    snapshot = {}
    import_videos(db, [str(link)], tmp_path / "dest", snapshots=snapshot)
    empty = _capture_source_snapshots([], [str(link)])[str(link)]["signature"]
    assert snapshot[str(link)]["video_signature"] != empty
    (card / "b.mov").write_bytes(b"two")
    with pytest.raises(VideoError, match="source changed"):
        import_videos(db, [str(link)], tmp_path / "dest", snapshots={}, previous=snapshot)
    assert not (tmp_path / "dest/Videos/b.mov").exists()
