"""Work out how far each EXIF date of a file moves in a capture-time correction.

The photo itself moves by the shift the user reviewed. The file saved beside
it, such as the JPEG exported from a RAW, can name the same moment differently:
in another time zone, or with a clock time an editor already corrected while
the UTC offset stayed behind. So its shift comes from its own dates, and it has
to end at the same corrected time as the photo.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone

EXIF_FORMAT = "%Y:%m:%d %H:%M:%S"

_OFFSET_TAGS = {"DateTimeOriginal": "OffsetTimeOriginal", "CreateDate": "OffsetTimeDigitized",
                "ModifyDate": "OffsetTime"}
_OFFSET = re.compile(r"Z|[+-]\d\d:\d\d")

# A phone can stamp the two files of one shot a moment apart. Time zones differ
# by far more than this.
_SAME_TIME = timedelta(minutes=1)


@dataclass(frozen=True)
class Shift:
    """Minutes each EXIF date of one file moves, and the UTC offset it gets."""

    taken: int
    digitized: int
    modified: int
    target: str | None

    @classmethod
    def same(cls, minutes: int, target: str | None) -> Shift:
        """Every date moves by ``minutes``."""
        return cls(minutes, minutes, minutes, target)

    def by_tag(self) -> dict[str, int]:
        return {"DateTimeOriginal": self.taken, "CreateDate": self.digitized, "ModifyDate": self.modified}


def zone_of(offset: str) -> timezone:
    if offset == "Z":
        return UTC
    minutes = int(offset[1:3]) * 60 + int(offset[4:6])
    return timezone(timedelta(minutes=-minutes if offset[0] == "-" else minutes))


def exif_dates(exif: dict, sources: Iterable[str]) -> list[tuple[str, datetime, str | None]]:
    """Each EXIF date named in ``sources``: its tag, clock time and UTC offset.

    A file can hold several dates of one name, such as the main image's and
    its thumbnail's. A date without an offset of its own takes the file's.
    """
    tags: dict[str, list[str]] = {}
    for key, value in exif.items():
        tags.setdefault(key.rsplit(":", 1)[-1], []).append(value)
    dates = []
    for source in sources:
        zones = [zone for tag in (_OFFSET_TAGS[source], *_OFFSET_TAGS.values()) for zone in tags.get(tag, [])]
        zone = next((zone for zone in zones if zone and _OFFSET.fullmatch(zone)), None)
        dates.extend((source, datetime.strptime(value, EXIF_FORMAT), zone)
                     for value in tags.get(source, []) if value)
    return dates


def _keeping_the_moment(zone: str, target: str) -> int:
    """Minutes the clock moves when the same moment is written in ``target``."""
    change = zone_of(target).utcoffset(None) - zone_of(zone).utcoffset(None)
    return round(change.total_seconds() / 60)


def _described(taken: datetime, zone: str | None) -> str:
    return f"{taken:%Y-%m-%d %H:%M:%S} {zone or 'without a UTC offset'}"


def companion_shift(exif: dict, photo: tuple[datetime, str], minutes: int, target: str) -> Shift:
    """The shift for the file beside a photo whose moment of capture is kept.

    ``photo`` is the photo's own time and offset before the correction, and
    ``minutes`` its shift. The file agrees with the photo when it names the
    same moment, shows the same clock time, or already shows the corrected
    clock time. Anything else is refused, because then one of them is wrong.
    """
    # The thumbnail in IFD1 can carry dates of its own, which say nothing about
    # how far the photo's dates move.
    exif = {key: value for key, value in exif.items() if not key.startswith("IFD1:")}
    dates = exif_dates(exif, ("DateTimeOriginal", "CreateDate"))
    if not dates:
        raise ValueError("No EXIF capture time to verify")
    _, taken, zone = dates[0]
    corrected = photo[0] + timedelta(minutes=minutes)
    agreeing = [_keeping_the_moment(zone, target)] if zone else []
    agreeing += [minutes, 0]
    shift = next((m for m in agreeing if abs(taken + timedelta(minutes=m) - corrected) < _SAME_TIME), None)
    if shift is None:
        raise ValueError(
            f"It was taken at {_described(taken, zone)}, but the photo it belongs to was taken at "
            f"{_described(*photo)}. Neither file was changed.")
    # Another date at the capture time repeats it. One at any other time, such
    # as the export, is its own moment.
    moved = {"CreateDate": shift, "ModifyDate": shift}
    for tag, value, own in exif_dates(exif, moved):
        if own and abs(value - taken) >= _SAME_TIME:
            moved[tag] = _keeping_the_moment(own, target)
    return Shift(shift, moved["CreateDate"], moved["ModifyDate"], target)
