"""Keep the copies of a photo's EXIF dates in step with a corrected capture time.

Photo editors repeat the EXIF dates in XMP and IPTC when they export a JPEG.
ExifTool can shift the clock time in those copies, but each carries its own UTC
offset, which a shift leaves behind. So each copy is set to the corrected EXIF
time instead.

A copy is a date that named the same clock time or the same moment as its EXIF
date before the correction. This also repairs copies an earlier correction left
behind. Any other date describes something else, such as when a slide was
scanned, and stays as it is.
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta, timezone

log = logging.getLogger(__name__)

EXIF_FORMAT = "%Y:%m:%d %H:%M:%S"

_TAKEN = ("DateTimeOriginal", "CreateDate")
_DIGITIZED = ("CreateDate", "DateTimeOriginal")
_MODIFIED = ("ModifyDate",)

# Each copy and the EXIF dates it can repeat, in the order they are tried.
_XMP = {
    "XMP-xmp:CreateDate": _DIGITIZED,
    "XMP-exif:DateTimeDigitized": _DIGITIZED,
    "XMP-exif:DateTimeOriginal": _TAKEN,
    "XMP-photoshop:DateCreated": _TAKEN,
    "XMP-xmp:ModifyDate": _MODIFIED,
    "XMP-tiff:DateTime": _MODIFIED,
}
# IPTC splits a date and its time into two fields.
_IPTC = {
    ("IPTC:DateCreated", "IPTC:TimeCreated"): _TAKEN,
    ("IPTC:DigitalCreationDate", "IPTC:DigitalCreationTime"): _DIGITIZED,
}
# Photoshop stores a digest of the IPTC block. Programs that find it out of
# date distrust the XMP beside it, so it has to follow an IPTC change.
_DIGEST = "Photoshop:IPTCDigest"
_CURRENT_DIGEST = "File:CurrentIPTCDigest"

_NAMES = (*_XMP, *(name for pair in _IPTC for name in pair), _DIGEST, _CURRENT_DIGEST)
READ_ARGS = tuple(f"-{name}" for name in _NAMES)

_OFFSET_TAGS = {"DateTimeOriginal": "OffsetTimeOriginal", "CreateDate": "OffsetTimeDigitized",
                "ModifyDate": "OffsetTime"}
_OFFSET = re.compile(r"Z|[+-]\d\d:\d\d")
_DATE = re.compile(
    r"(?P<clock>\d{4}:\d\d:\d\d(?: \d\d:\d\d(?::\d\d)?)?)(?P<fraction>\.\d+)?(?P<offset>Z|[+-]\d\d:\d\d)?")


def split(fields: dict) -> tuple[dict, dict[str, list[str]]]:
    """Separate ExifTool's ``-G1:4`` fields into the rest and the copies by name.

    ExifTool numbers repeated tags (``XMP-xmp:Copy1:CreateDate``) in the order
    it meets them, which a rewrite can change, so copies are keyed without it.
    """
    rest, copies = {}, {}
    for key, value in fields.items():
        parts = key.split(":")
        name = f"{parts[0]}:{parts[-1]}"
        if name in _NAMES:
            copies.setdefault(name, []).append(str(value))
        else:
            rest[key] = value
    return rest, copies


def _zone(offset: str) -> timezone:
    if offset == "Z":
        return UTC
    minutes = int(offset[1:3]) * 60 + int(offset[4:6])
    return timezone(timedelta(minutes=-minutes if offset[0] == "-" else minutes))


def _exif_dates(rest: dict, sources: tuple[str, ...]) -> list[tuple[datetime, str | None]]:
    """Each EXIF date in ``sources`` with its UTC offset.

    A file can hold several dates of one name, such as the main image's and
    its thumbnail's, and a copy can repeat any of them.
    """
    tags: dict[str, list[str]] = {}
    for key, value in rest.items():
        tags.setdefault(key.rsplit(":", 1)[-1], []).append(value)
    dates = []
    for source in sources:
        zones = [zone for tag in (_OFFSET_TAGS[source], *_OFFSET_TAGS.values()) for zone in tags.get(tag, [])]
        zone = next((zone for zone in zones if zone and _OFFSET.fullmatch(zone)), None)
        dates.extend((datetime.strptime(value, EXIF_FORMAT), zone) for value in tags.get(source, []) if value)
    return dates


def _followed(value: str, rest: dict, sources: tuple[str, ...], minutes: int, target: str | None) -> str | None:
    """``value`` after the correction, or None when it does not repeat an EXIF date."""
    match = _DATE.fullmatch(value)
    if not match:
        return None
    clock, fraction, offset = match["clock"], match["fraction"] or "", match["offset"]
    for taken, zone in _exif_dates(rest, sources):
        readings = [taken]
        if offset and zone:
            readings.append(taken.replace(tzinfo=_zone(zone)).astimezone(_zone(offset)))
        # A copy can leave out the seconds or the time, so compare what it has.
        if any(reading.strftime(EXIF_FORMAT).startswith(clock) for reading in readings):
            corrected = (taken + timedelta(minutes=minutes)).strftime(EXIF_FORMAT)[:len(clock)]
            return corrected + fraction + ((target or zone or offset) if offset else "")
    return None


def plan(fields: dict, minutes: int, target: str | None) -> dict[str, str]:
    """The copies to write, and their new values, for one file's ``fields``."""
    rest, found = split(fields)
    copies = {name: values[0] for name, values in found.items() if len(values) == 1}
    planned: dict[str, str] = {}
    for name, sources in _XMP.items():
        value = copies.get(name)
        if value and (new := _followed(value, rest, sources, minutes, target)):
            planned[name] = new
    for (date_name, time_name), sources in _IPTC.items():
        date, time = copies.get(date_name), copies.get(time_name)
        if not date:
            continue
        if time and time[-6:-5] not in ("+", "-"):
            # ExifTool would add this computer's offset to a time without one.
            continue
        new = _followed(f"{date} {time}" if time else date, rest, sources, minutes, target)
        if new:
            planned.update(zip((date_name, time_name), new.split(" "), strict=False))
    left = sorted(name for name in found if name not in planned and name not in (_DIGEST, _CURRENT_DIGEST))
    if left:
        log.info("Leaving dates that do not repeat the EXIF capture time: %s", ", ".join(left))
    return {name: value for name, value in planned.items() if value != copies[name]}


def write_args(fields: dict, minutes: int, target: str | None) -> list[str]:
    """ExifTool arguments that carry ``plan`` out."""
    planned = plan(fields, minutes, target)
    args = [f"-{name}={value}" for name, value in planned.items()]
    if _DIGEST in split(fields)[1] and any(name.startswith("IPTC:") for name in planned):
        args.append(f"-{_DIGEST}=new")
    return args


def verify(before: dict, after: dict, minutes: int, target: str | None) -> None:
    """Every planned copy has its new value, and nothing else changed."""
    planned = plan(before, minutes, target)
    old, new = split(before)[1], split(after)[1]
    expected = {**old, **{name: [value] for name, value in planned.items()}}
    if any(name.startswith("IPTC:") for name in planned):
        expected[_CURRENT_DIGEST] = new.get(_CURRENT_DIGEST, [])
        if _DIGEST in old:
            expected[_DIGEST] = expected[_CURRENT_DIGEST]
    for name in expected.keys() | new.keys():
        if sorted(expected.get(name, [])) != sorted(new.get(name, [])):
            raise ValueError(f"Capture-time verification failed for {name}")
