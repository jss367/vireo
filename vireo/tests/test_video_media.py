import io
import shutil
import subprocess

import pytest
from flask import Flask
from PIL import Image
from video_media import VideoError, probe_video, stream_video, video_frame


@pytest.fixture
def clip(tmp_path):
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("requires FFmpeg")
    path = tmp_path / "bird.MP4"
    subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=s=160x90:r=10:d=2",
                    "-c:v", "mpeg4", "-metadata", "creation_time=2026-12-01T12:00:00Z", str(path)], check=True)
    return path


def test_decode(clip):
    info = probe_video(clip)
    assert info["duration"] == 2
    assert info["fps"] == 10
    assert info["captured"].startswith("2026-12-01")
    assert Image.open(io.BytesIO(video_frame(clip, 0, size=80))).size == (80, 45)
    assert video_frame(clip, 0) != video_frame(clip, 1.2)
    with pytest.raises(VideoError):
        video_frame(clip, 10)
    clip.write_bytes(b"damaged")
    with pytest.raises(VideoError):
        probe_video(clip)


def test_playback_ranges(tmp_path):
    path = tmp_path / "bird.mov"
    path.write_bytes(b"0123456789")
    app = Flask(__name__)
    app.add_url_rule("/", "stream", lambda: stream_video(path))
    client = app.test_client()
    with client.get("/", headers={"Range": "bytes=2-4"}) as response:
        assert response.status_code == 206
        assert response.headers["Content-Range"] == "bytes 2-4/10"
        assert response.data == b"234"
    with client.get("/", headers={"Range": "bytes=-2"}) as response:
        assert response.data == b"89"
    assert client.get("/", headers={"Range": "bytes=11-"}).status_code == 416


def test_scan_review_and_seek(app_and_db, clip):
    from wait import wait_for_job_via_client

    app, db = app_and_db
    client = app.test_client()
    response = client.post("/api/videos/scan", json={"source": str(clip.parent)})
    assert response.status_code == 200, response.data
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["pausable"]
    assert job["status"] == "completed", job.get("errors")
    item, = client.get("/api/videos").json["clips"]
    base = f"/api/videos/{item['id']}"
    version = "?v=" + item["version"]
    assert client.get(base + "/poster" + version).mimetype == "image/png"
    with client.get(base + "/stream" + version, headers={"Range": "bytes=0-1"}) as response:
        assert response.status_code == 206
        assert response.data == clip.read_bytes()[:2]
    data = {"rating": 5, "flag": "flagged", "keywords": ["Osprey"],
            "previous": {"rating": 0, "flag": "none", "keywords": []}}
    saved = client.post(base + "/review" + version, json=data)
    assert saved.status_code == 200, saved.data
    assert saved.json["keywords"] == ["Osprey"]
    assert saved.json["rating"] == 5
    assert saved.json["flag"] == "flagged"
    assert client.post(base + "/review" + version, json=data).status_code == 409
    # Another app edits the sidecar: the conflict refreshes the cached review
    # so reopening Videos shows it and a save based on it succeeds.
    from xmp.editor import SidecarEditor
    editor = SidecarEditor(str(clip.with_name(clip.name + ".xmp")))
    editor.set_rating(2)
    editor.commit()
    stale = dict(data, previous=saved.json)
    assert client.post(base + "/review" + version, json=stale).status_code == 409
    item, = client.get("/api/videos").json["clips"]
    assert item["rating"] == 2
    fresh = dict(data, previous={k: item[k] for k in ("rating", "flag", "keywords")})
    assert client.post(base + "/review" + version, json=fresh).status_code == 200
    assert clip.with_name(clip.name + ".xmp").exists()
    assert not clip.with_suffix(".xmp").exists()
    response = client.post(base + "/proxy" + version, json={})
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job.get("errors")
    clip.unlink()
    with client.get(base + "/proxy" + version, headers={"Range": "bytes=0-1"}) as response:
        assert response.status_code == 206
    clip.write_bytes(b"replaced")
    assert client.get(base + "/stream" + version).status_code == 409


def test_save_frame_and_recover(app_and_db, clip, tmp_path):
    from video_import import import_videos
    from wait import wait_for_job_via_client

    app, db = app_and_db
    import_videos(db, [clip.parent])
    client = app.test_client()
    item, = client.get("/api/videos").json["clips"]
    url = f"/api/videos/{item['id']}/frame?v={item['version']}"
    target = tmp_path / "frames"
    target.mkdir()
    assert client.get(url + "&seconds=1").status_code == 200
    for _ in range(2):
        response = client.post(url, json={"seconds": 1, "folder": str(target)})
        assert response.status_code == 200, response.data
        job = wait_for_job_via_client(client, response.json["job_id"])
        assert job["status"] == "completed", job["errors"]
        assert job["result"]["photo_id"]
    frame, = list(target.glob("*.jpg"))
    with Image.open(frame) as image:
        assert image.size == (160, 90)
        assert image.getexif().get_ifd(34665)[36867] == "2026:12:01 12:00:01"
        assert item["version"] in image.getexif()[270]


def test_save_frame_cancelled_before_publish(app_and_db, clip, tmp_path):
    from job_runner.work_control import JobCancelled
    from repositories.videos import get_clip
    from video_frames import save_frame
    from video_import import import_videos

    app, db = app_and_db
    import_videos(db, [clip.parent])
    item, = app.test_client().get("/api/videos").json["clips"]
    row = get_clip(db, item["id"])
    target = tmp_path / "frames"
    target.mkdir()
    with pytest.raises(JobCancelled):
        save_frame(db, row, clip, 1, str(target), begin_commit=lambda: False)
    assert list(target.iterdir()) == []

    commits = []
    result = save_frame(db, row, clip, 1, str(target), begin_commit=lambda: commits.append(1) or True)
    assert commits == [1]
    assert result["photo_id"]


def test_frame_coordinates():
    import json

    from video_frames import frame_exif

    row = {"metadata": json.dumps({"location": "+37.5000-122.2500+012.0/"}), "digest": "abc"}
    output = io.BytesIO()
    Image.new("RGB", (10, 10)).save(output, "JPEG", exif=frame_exif(row, 2))
    gps = Image.open(output).getexif().get_ifd(34853)
    assert gps[1] == "N" and gps[3] == "W"
    assert gps[2] == (37, 30, 0)
    assert gps[4] == (122, 15, 0)


def test_pausing_playback_copy_stops_encoder_before_parking(app_and_db, clip, monkeypatch):
    import sys
    import threading
    from types import SimpleNamespace

    import video_proxy
    from testing.waits import synchronization_timeout
    from video_import import import_videos
    from wait import wait_for_job_via_client

    app, db = app_and_db
    import_videos(db, [clip.parent])
    client = app.test_client()
    item, = client.get("/api/videos").json["clips"]
    started = threading.Event()
    encoders = []

    def encode(command, **kwargs):
        if not encoders:
            # Keep the first process alive until the worker handles Pause.
            command = [sys.executable, "-c", "import sys; sys.stdin.read()"]
            kwargs["stdin"] = subprocess.PIPE
        process = subprocess.Popen(command, **kwargs)
        encoders.append(process)
        started.set()
        return process

    monkeypatch.setattr(video_proxy, "subprocess", SimpleNamespace(
        Popen=encode, DEVNULL=subprocess.DEVNULL, TimeoutExpired=subprocess.TimeoutExpired,
    ))
    response = client.post(f"/api/videos/{item['id']}/proxy?v={item['version']}", json={})
    jid = response.json["job_id"]
    try:
        assert started.wait(synchronization_timeout(8))
        assert client.post(f"/api/jobs/{jid}/pause").status_code == 200
        wait_for_job_via_client(client, jid, terminal=("paused",), timeout=6)
        assert encoders[0].returncode is not None
        assert not video_proxy._encode_slot.locked()
        assert client.post(f"/api/jobs/{jid}/resume").status_code == 200
        assert wait_for_job_via_client(client, jid, wait_for_history=True)["status"] == "completed"
        assert len(encoders) == 2
        restarted = client.post(f"/api/jobs/{jid}/restart")
        assert restarted.status_code == 200
        child = wait_for_job_via_client(client, restarted.json["job_id"])
        assert child["status"] == "completed" and child["parent_job_id"] == jid
    finally:
        app._job_runner.cancel_job(jid)
