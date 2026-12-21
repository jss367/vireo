"""Optional H.264 playback copies, kept outside the library."""

import contextlib
import re
import subprocess
import tempfile
import threading
from pathlib import Path

from file_replace import replace_file
from video_media import VideoError, _source, _tool

_PROXY_LIMIT = 4 * 1024**3
_encode_slot = threading.Lock()


def proxy_path(cache_root, row):
    return Path(cache_root, "video-playback", f"vireo-{row['digest']}.mp4")


def _encoded_seconds(path):
    """Read the last complete timestamp without blocking cancellation on a pipe."""
    with path.open("rb") as stream:
        stream.seek(max(0, path.stat().st_size - 2048))
        times = re.findall(rb"out_time_us=(\d+)\r?\n", stream.read())
    return int(times[-1]) // 1_000_000 if times else 0


def make_proxy(source, output, checkpoint, *, progress=None):
    output.parent.mkdir(parents=True, exist_ok=True)
    with _encode_slot, tempfile.TemporaryDirectory(dir=output.parent) as scratch:
        checkpoint()
        if output.is_file():
            return
        temp = Path(scratch, "playback.mp4")
        timing = Path(scratch, "progress.txt")
        timing.touch()
        command = [
            _tool("ffmpeg"), "-nostdin", "-v", "error", "-progress", str(timing), *_source(source),
            "-map", "0:V:0", "-map", "0:a:0?", "-map_metadata", "-1",
            "-vf", "scale='min(1280,iw)':'min(1280,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2",
            "-c:v", "libx264", "-threads", "2", "-preset", "veryfast", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-movflags", "+faststart", str(temp),
        ]
        reported = -1
        with subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
            try:
                while proc.poll() is None:
                    checkpoint()
                    if progress and (seconds := _encoded_seconds(timing)) > reported:
                        progress(seconds)
                        reported = seconds
                    if temp.exists() and temp.stat().st_size > _PROXY_LIMIT:
                        raise VideoError("Playback copy exceeds the 4 GiB cache limit.")
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=0.5)
            finally:
                if proc.poll() is None:
                    proc.kill()
        if proc.returncode:
            raise VideoError("Conversion failed. Check disk space and FFmpeg H.264/AAC support.")
        checkpoint()
        total = temp.stat().st_size
        if total > _PROXY_LIMIT:
            raise VideoError("Playback copy exceeds the 4 GiB cache limit.")
        managed = (p for p in output.parent.glob("vireo-*.mp4")
                   if re.fullmatch(r"vireo-[0-9a-f]{64}\.mp4", p.name) and not p.is_symlink())
        cached = sorted(managed, key=lambda p: p.stat().st_mtime)
        total += sum(p.stat().st_size for p in cached)
        for path in cached:
            if total <= _PROXY_LIMIT:
                break
            size = path.stat().st_size
            path.unlink()
            total -= size
        if total > _PROXY_LIMIT:
            raise VideoError("Playback copy exceeds the 4 GiB cache limit.")
        replace_file(temp, output)
