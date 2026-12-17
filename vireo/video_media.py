"""Local camera clips. Only the MOV family demuxer may open the input."""

import json
import math
import os
import shutil
import subprocess
import threading
from pathlib import Path

from flask import request, send_file

VIDEO_EXTENSIONS = frozenset({".mp4", ".mov"})
_decode_slots = threading.BoundedSemaphore(2)


class VideoError(ValueError):
    """A media failure safe to report for this clip."""


def _tool(name):
    executable = shutil.which(name)
    if executable:
        return executable
    for root in ("/opt/homebrew/bin", "/usr/local/bin"):
        path = Path(root, name)
        if path.is_file() and os.access(path, os.X_OK):
            return str(path)
    raise VideoError(f"Install FFmpeg with {name} to preview and analyze clips.")


def _run(name, args, timeout=30):
    command = [_tool(name), "-v", "error", *args]
    with _decode_slots:
        try:
            return subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True,
                                  timeout=timeout, check=True).stdout
        except (OSError, subprocess.SubprocessError) as exc:
            raise VideoError(f"{name} could not read this clip.") from exc


def _source(path):
    return ["-protocol_whitelist", "file", "-f", "mov", "-i", str(path)]


def _number(value):
    try:
        result = float(value)
    except (ValueError, TypeError):
        return None
    return result if math.isfinite(result) else None


def probe_video(path):
    raw = _run("ffprobe", [
        "-select_streams", "V:0", "-show_entries",
        "stream=index,codec_name,width,height,avg_frame_rate,duration:stream_side_data=rotation:"
        "format=duration:format_tags=creation_time,com.apple.quicktime.creationdate,com.apple.quicktime.location.ISO6709,location",
        "-of", "json", *_source(path),
    ])
    info = json.loads(raw)
    if not info.get("streams"):
        raise VideoError("No video stream found.")
    stream = info["streams"][0]
    container = info.get("format", {})
    tags = container.get("tags", {})
    width, height = stream["width"], stream["height"]
    for entry in stream.get("side_data_list", []):
        if abs(entry.get("rotation", 0)) % 180 == 90:
            width, height = height, width
            break
    numerator, _, denominator = stream.get("avg_frame_rate", "").partition("/")
    rate = _number(numerator)
    divisor = _number(denominator)
    return {
        "width": width, "height": height, "codec": stream.get("codec_name"),
        "fps": rate / divisor if rate and divisor else None,
        "duration": _number(stream.get("duration")) or _number(container.get("duration")),
        "captured": tags.get("com.apple.quicktime.creationdate") or tags.get("creation_time"),
        "location": tags.get("com.apple.quicktime.location.ISO6709") or tags.get("location"),
    }


def video_frame(path, seconds, *, size=None):
    if not math.isfinite(seconds) or seconds < 0:
        raise VideoError("Choose a time within the clip.")
    args = ["-ss", f"{seconds:.6f}", *_source(path), "-map", "0:V:0", "-frames:v", "1"]
    if size:
        args.extend(["-vf", f"scale={size}:{size}:force_original_aspect_ratio=decrease"])
    data = _run("ffmpeg", [*args, "-threads", "2", "-f", "image2pipe", "-c:v", "png", "pipe:1"])
    if not data:
        raise VideoError("No frame at this time. Try an earlier position.")
    return data


def stream_video(path):
    """Use a path for Werkzeug's Content-Length and conditional range support."""
    return send_file(path, mimetype="video/quicktime" if path.suffix.lower() == ".mov" else "video/mp4",
                     conditional=True, as_attachment=request.args.get("download") == "1")
