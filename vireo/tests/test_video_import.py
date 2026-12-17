from repositories.videos import list_clips
from video_import import import_videos
from xmp.editor import SidecarEditor


def write_rating(path, rating):
    editor = SidecarEditor(path)
    editor.set_rating(rating, create=True)
    editor.commit()


def test_mixed_card_retry_and_conflict(db, tmp_path):
    db.set_active_workspace(db.ensure_default_workspace())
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
    db.set_active_workspace(db.create_workspace("Other"))
    assert not list_clips(db)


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


def test_mixed_import_video_discovery_failure_keeps_photo_result(app_and_db, tmp_path, monkeypatch):
    from PIL import Image
    from wait import wait_for_job_via_client

    import video_import
    from video_media import VideoError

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
