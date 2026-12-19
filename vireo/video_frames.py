"""Save a frame from the original with clip provenance and capture metadata."""

import hashlib
import io
import json
import math
import os
import re
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

from image_loader import is_excluded_scan_path
from PIL import Image, TiffImagePlugin
from scanner import ScanOptions, scan
from sidecar_identity import sidecar_slot_taken
from staged_copy import copy_via_temp
from video_media import VideoError, video_frame


def frame_time(data, row):
    seconds = data.get("seconds")
    duration = json.loads(row["metadata"]).get("duration")
    if (type(seconds) not in (float, int) or not 0 <= seconds < (duration or 86400)
            or not math.isfinite(seconds)):
        raise VideoError("Choose a time within the clip.")
    return round(seconds, 6)


def _degrees(number):
    degrees = int(abs(number))
    minutes = (abs(number) - degrees) * 60
    rational = TiffImagePlugin.IFDRational
    return rational(degrees), rational(int(minutes)), rational(round((minutes % 1) * 600000), 10000)


def frame_exif(row, seconds):
    metadata = json.loads(row["metadata"])
    exif = Image.Exif()
    exif[270] = f"Vireo video SHA256 {row['digest']} at {seconds:.6f} seconds"
    if metadata.get("captured"):
        try:
            captured = datetime.fromisoformat(metadata["captured"]) + timedelta(seconds=seconds)
        except (ValueError, OverflowError):
            captured = None
        if captured:
            fields = {36867: captured.strftime("%Y:%m:%d %H:%M:%S"), 37521: captured.strftime("%f")}
            if captured.tzinfo:
                fields[36881] = captured.strftime("%:z")
            exif[34665] = fields
    match = re.fullmatch(r"([+-]\d{2}\.\d+)([+-]\d{3}\.\d+)(?:[+-][\d.]+)?/?", metadata.get("location") or "")
    if match:
        lat, lon = map(float, match.groups())
        if abs(lat) <= 90 and abs(lon) <= 180:
            exif[34853] = {1: "N" if lat >= 0 else "S", 2: _degrees(lat),
                           3: "E" if lon >= 0 else "W", 4: _degrees(lon)}
    return exif


def save_frame(db, row, source, seconds, folder, begin_commit=None):
    """Write the frame as a JPEG in ``folder`` and catalog it.

    ``begin_commit`` is an optional callable run after decoding and before
    the JPEG is published. It honors a pending cancellation (returning
    false aborts with nothing written) and keeps the write and indexing
    that follow from being recorded as cancelled.
    """
    folder = Path(folder)
    if not folder.is_absolute() or is_excluded_scan_path(folder) or not folder.is_dir():
        raise VideoError("Choose an existing output folder.")
    folder = folder.resolve()
    pixels = video_frame(source, seconds)
    with Image.open(io.BytesIO(pixels)) as frame:
        output = io.BytesIO()
        frame.convert("RGB").save(output, "JPEG", quality=96, subsampling=0, exif=frame_exif(row, seconds))
    data = output.getvalue()
    key = hashlib.sha256(data).hexdigest()[:12]
    path = folder / f"{source.stem[:60]}_frame_{round(seconds * 1000)}ms_{key}.jpg"
    if begin_commit is not None and not begin_commit():
        from job_runner.work_control import JobCancelled
        raise JobCancelled("Frame extraction cancelled")
    # The commit gate can pause indefinitely. Check the clip after resuming.
    stat = source.stat()
    if (stat.st_mtime_ns, stat.st_size) != (row["modified_ns"], row["size"]):
        raise VideoError("Clip changed during extraction.")
    if not os.path.lexists(path):
        if sidecar_slot_taken(str(path)):
            raise VideoError("An existing sidecar has this name. Choose another folder.")
        with tempfile.TemporaryDirectory() as scratch:
            temp = Path(scratch, "frame.jpg")
            temp.write_bytes(data)
            copy_via_temp(str(temp), str(path))
    if path.is_symlink() or path.stat().st_size != len(data) or path.read_bytes() != data:
        raise VideoError("Output name already taken. Choose another folder.")
    # Deterministic output lets a retry finish indexing after an interruption.
    scan(str(folder), db, options=ScanOptions(restrict_dirs=[str(folder)], restrict_files=[str(path)]))
    photo_id = db.photos.by_paths([str(path)]).get(str(path))
    if not photo_id:
        raise VideoError(f"Saved {path}. Retry to finish indexing.")
    return {"photo_id": photo_id, "path": str(path)}
