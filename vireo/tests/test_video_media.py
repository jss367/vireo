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
