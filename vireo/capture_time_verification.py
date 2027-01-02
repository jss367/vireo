"""Verify an ExifTool capture-time rewrite before accepting it into the catalog.

ExifTool renames the original to <path>_original. Keep that recovery file
until the entire job succeeds. ImageDataHash alone omits some Nikon previews
and cannot establish whether any of the requested time tags were written.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import stat
import subprocess
from dataclasses import dataclass
from datetime import datetime, timedelta

import capture_time_copies
from metadata import _exiftool_command
from proc import no_window_kwargs

OFFSETS = ("OffsetTime", "OffsetTimeOriginal", "OffsetTimeDigitized")
DATES = ("DateTimeOriginal", "CreateDate", "ModifyDate")

# ExifTool reads only the first 1000 entries of an XMP list, such as the brush
# strokes of a Lightroom retouch. None of the fields checked here come from a
# list, and ExifTool still copies every entry when it rewrites the file.
_LONG_XMP_LIST = re.compile(
    r"\[Minor\] Extracted only \d+ [\w-]+:[\w-]+ items\. Ignore minor errors to extract all")


def _identity(path):
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode) or not info.st_size:
        raise ValueError(f"Expected a nonempty regular file at {path}")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _digest(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@dataclass(frozen=True)
class Original:
    path: str
    digest: str
    fields: dict

    @property
    def backup(self):
        return self.path + "_original"


def preflight(exiftool, path, expected_hash=None, expected_time=None, expected_offset=None):
    """Refuse to overwrite a prior recovery file, even a dangling symlink."""
    if os.path.lexists(path + "_original"):
        raise ValueError(f"Existing backup at {path}_original. Review it before retrying.")
    identity = _identity(path)
    digest = _digest(path)
    if (expected_hash and digest != expected_hash) or _identity(path) != identity:
        raise ValueError(f"The original changed. Rescan {path} before correcting it.")
    fields = _read_evidence(exiftool, path)
    before, offset = _reading(fields)
    if ((expected_time and before != expected_time.isoformat()) or
            (expected_offset and offset != expected_offset) or _identity(path) != identity):
        raise ValueError(f"Capture time differs from the preview. Rescan {path} before correcting it.")
    return Original(path, digest, fields)


@dataclass(frozen=True)
class VerifiedFile:
    original: Original
    original_identity: tuple
    corrected_identity: tuple
    corrected_hash: str
    before_time: str
    before_offset: str | None
    after_time: str
    after_offset: str | None

    @property
    def content_path(self):
        """A file holding the corrected photo's bytes."""
        return self.original.path

    def catalog_file(self, metadata):
        """``(metadata, size, mtime)`` of the corrected photo at its catalog path."""
        info = os.stat(self.original.path)
        return metadata, info.st_size, info.st_mtime

    def digests(self):
        """The digests the corrected file and its backup have now."""
        return _digest(self.original.path), _digest(self.original.backup)

    def remove_backup(self):
        os.unlink(self.original.backup)

    def check_paths(self):
        if (_identity(self.original.path) != self.corrected_identity
                or _identity(self.original.backup) != self.original_identity):
            raise ValueError(f"Files changed after verification for {self.original.path}")


def _read_evidence(exiftool, path):
    """Read one file, preserving duplicate IFDs. Retain only digests of big previews.

    A warning about a long XMP list stays in the result, so a correction that
    adds, drops or changes one still fails. Any other warning is refused.
    """
    result = subprocess.run([
        *_exiftool_command(exiftool), "-j", "-G1:4", "-n", "-a", "-b",
        "-api", "ImageHashType=SHA256", "-ImageDataHash", "-preview:all",
        "-EXIF:DateTimeOriginal", "-EXIF:CreateDate", "-EXIF:ModifyDate",
        "-EXIF:SubSecTime*", "-EXIF:OffsetTime*", *capture_time_copies.READ_ARGS,
        "-Warning", "-Error", "--", path,
    ], capture_output=True, timeout=120, **no_window_kwargs())
    if result.returncode:
        raise ValueError(f"ExifTool could not verify {path}: {result.stderr!r}")
    rows = json.loads(result.stdout)
    if len(rows) != 1 or os.path.normcase(rows[0].pop("SourceFile", "")) != os.path.normcase(path):
        raise ValueError("ExifTool returned the wrong file for verification")
    fields = rows[0]
    if not re.fullmatch("[0-9a-fA-F]{64}", fields.get("File:ImageDataHash", "")):
        raise ValueError("ExifTool could not verify the image data")
    for key, value in fields.items():
        if key.endswith(":Warning") and _LONG_XMP_LIST.fullmatch(str(value)):
            continue
        if key.endswith((":Warning", ":Error")):
            raise ValueError(f"ExifTool could not verify {path}: {value}")
        if isinstance(value, str) and value.startswith("base64:"):
            fields[key] = hashlib.sha256(base64.b64decode(value[7:], validate=True)).hexdigest()
        elif isinstance(value, str) and value.startswith("(Binary data"):
            raise ValueError(f"Could not verify embedded image {key}")
    return fields


def _tag(key):
    return key.rsplit(":", 1)[-1]


def _reading(fields):
    tags = {_tag(key): value for key, value in capture_time_copies.split(fields)[0].items()}
    date = tags.get("DateTimeOriginal") or tags.get("CreateDate")
    if not date:
        raise ValueError("No EXIF capture time to verify")
    dt = datetime.strptime(date, "%Y:%m:%d %H:%M:%S")
    fraction = str(tags.get("SubSecTimeOriginal", tags.get("SubSecTime", ""))).strip()
    if fraction:
        dt = dt.replace(microsecond=int(fraction[:6].ljust(6, "0")))
    offset = tags.get("OffsetTimeOriginal") or tags.get("OffsetTime") or tags.get("OffsetTimeDigitized")
    return dt.isoformat(), offset


def _verify_fields(before, after, shift):
    """Only the EXIF dates, their copies and explicitly requested offsets may change."""
    capture_time_copies.verify(before, after, shift)
    before, after = capture_time_copies.split(before)[0], capture_time_copies.split(after)[0]
    minutes, target = shift.by_tag(), shift.target
    for key in before.keys() | after.keys():
        tag = _tag(key)
        expected = before.get(key)
        if tag in DATES and expected is not None:
            date = datetime.strptime(expected, "%Y:%m:%d %H:%M:%S")
            expected = (date + timedelta(minutes=minutes[tag])).strftime("%Y:%m:%d %H:%M:%S")
        elif target and tag in OFFSETS:
            expected = target
        if expected is None or after.get(key) != expected:
            raise ValueError(f"Capture-time verification failed for {key}")
    if target and not set(OFFSETS).issubset(_tag(key) for key in after):
        raise ValueError("Missing UTC offset tags after correction")


def verify(exiftool, source, shift):
    original = _identity(source.backup)
    corrected = _identity(source.path)
    if _digest(source.backup) != source.digest:
        raise ValueError(f"The backup is not the reviewed original for {source.path}")
    before, after = source.fields, _read_evidence(exiftool, source.path)
    _verify_fields(before, after, shift)
    check = VerifiedFile(source, original, corrected, _digest(source.path), *_reading(before), *_reading(after))
    check.check_paths()
    return check


def remove_verified_backups(files, cancel_check=None):
    """Check the whole set before removing any, then guard each unlink again."""
    removed = 0
    try:
        for item in files:
            if cancel_check and cancel_check():
                return 0, "Cleanup canceled"
            item.check_paths()
            # A writer can preserve size and mtime. Verify both copies before
            # deleting the first backup, outside the catalog transaction.
            if item.digests() != (item.corrected_hash, item.original.digest):
                raise ValueError(f"File contents changed after verification for {item.original.path}")
            item.check_paths()
        for item in files:
            if cancel_check and cancel_check():
                return removed, "Cleanup canceled"
            item.check_paths()
            item.remove_backup()
            removed += 1
    except (OSError, RuntimeError, ValueError) as exc:
        return removed, str(exc)
    return removed, None
