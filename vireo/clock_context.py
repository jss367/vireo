"""Offline location and daylight evidence for one camera between clock resets.

Only original GPS positions can establish a zone for other frames. Keep
inferred positions out of the GPS evidence, including nearest-frame lookups.
"""

from __future__ import annotations

import math
from calendar import isleap
from collections import defaultdict
from collections.abc import Callable, Hashable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta


@dataclass(frozen=True)
class ClockPlace:
    id: int
    name: str
    latitude: float | None
    longitude: float | None
    manual: bool


# (latitude, longitude, approximate UTC) -> (zone name, offset minutes) or None.
ZoneLookup = Callable[[float, float, datetime], "tuple[str, int] | None"]


@dataclass(frozen=True)
class ClockFrame:
    """One photo's clock evidence.

    ``ref`` identifies the photo to the caller (a photo id or a source path).
    ``captured`` is the camera's clock time, naive. ``offset_minutes`` is the
    UTC offset the camera recorded, if any. ``camera`` groups frames that share
    one clock (a serial number when known). ``gps_utc`` is the GPS fix time.
    """

    ref: Hashable
    filename: str
    captured: datetime
    offset_minutes: int | None = None
    camera: str | None = None
    shutter_count: int | None = None
    gps_utc: datetime | None = None
    latitude: float | None = None
    longitude: float | None = None
    place: ClockPlace | None = None
    bright: bool = False

    def instant(self) -> datetime | None:
        """The camera's own idea of UTC, or None without a recorded offset."""
        if self.offset_minutes is None:
            return None
        return self.captured - timedelta(minutes=self.offset_minutes)


@dataclass(frozen=True)
class PlaceZone:
    """The source of a local zone for a frame without its own GPS position."""

    place: ClockPlace
    zone: tuple[str, int]
    gps_photos: int = 0


def bright_exposure(seconds: float | None, aperture: float | None,
                    iso: float | None, flash: object) -> bool:
    """Require explicit no-flash EXIF and a daylight-like exposure (EV100 >= 12).

    These settings can also occur under artificial lighting. Never infer
    a time zone or a clock shift from exposure.
    """
    if not isinstance(flash, int) or not 0 <= flash <= 127 or flash & 1:
        return False
    if seconds is None or aperture is None or iso is None:
        return False
    if not all(math.isfinite(n) and n > 0 for n in (seconds, aperture, iso)):
        return False
    return aperture * aperture * 100 >= 2**12 * seconds * iso


def solar_elevation(utc: datetime, latitude: float, longitude: float) -> float:
    """Geometric solar elevation in degrees, using NOAA's fractional-year approximation.

    https://gml.noaa.gov/grad/solcalc/solareqns.PDF
    """
    minutes = utc.hour * 60 + utc.minute + utc.second / 60
    days = (utc.date() - date(utc.year, 1, 1)).days + minutes / 1440 - 0.5
    angle = math.tau * days / (366 if isleap(utc.year) else 365)
    cos, sin = math.cos, math.sin
    equation = 229.18 * (0.000075 + 0.001868 * cos(angle) - 0.032077 * sin(angle)
                         - 0.014615 * cos(2 * angle) - 0.040849 * sin(2 * angle))
    declination = (0.006918 - 0.399912 * cos(angle) + 0.070257 * sin(angle)
                   - 0.006758 * cos(2 * angle) + 0.000907 * sin(2 * angle)
                   - 0.002697 * cos(3 * angle) + 0.00148 * sin(3 * angle))
    hour_angle = math.radians((minutes + equation) / 4 + longitude - 180)
    lat = math.radians(latitude)
    height = sin(lat) * sin(declination) + cos(lat) * cos(declination) * cos(hour_angle)
    return math.degrees(math.asin(max(-1, min(1, height))))


def _instant(frame: ClockFrame, error: int) -> datetime:
    return frame.captured - timedelta(minutes=(frame.offset_minutes or 0) + error)


def _place_points(frames: Sequence[ClockFrame], zones: dict[Hashable, tuple[str, int]],
                  lookup: ZoneLookup, min_fixes: int) -> dict[tuple[int, date], tuple[float, float, int]]:
    """One unambiguous position source per place and day, scoped to this shoot."""
    tagged: dict[tuple[int, date], list[ClockFrame]] = defaultdict(list)
    for frame in frames:
        if frame.place:
            tagged[frame.place.id, frame.captured.date()].append(frame)
    points = {}
    for key, group in tagged.items():
        place = group[0].place
        assert place is not None
        anchors = [f for f in group if f.ref in zones]
        # A broad or reused tag spanning multiple time zones cannot locate a photo.
        names = {zones[f.ref][0] for f in anchors}
        if len(names) > 1:
            continue
        if place.latitude is not None and place.longitude is not None:
            zone = lookup(place.latitude, place.longitude, group[0].captured)
            if zone is None or (names and zone[0] not in names):
                continue
            points[key] = (place.latitude, place.longitude, 0)
        elif group[0].camera and len({f.gps_utc for f in anchors if f.gps_utc is not None}) >= min_fixes:
            first = anchors[0]
            assert first.latitude is not None and first.longitude is not None
            points[key] = (first.latitude, first.longitude, len(anchors))
    return points


def _light_lines(samples: list[tuple[ClockFrame, bool]]) -> list[str]:
    # A rapid burst under a lamp or a bright moon should not trigger an alert.
    if len({f.captured.replace(second=0, microsecond=0) for f, _ in samples}) < 3:
        return []
    first = min((f for f, _ in samples), key=lambda f: f.captured)
    last = max(f.captured for f, _ in samples)
    line = (f"{len(samples):,} photos from {first.captured:%Y-%m-%d %H:%M} to {last:%H:%M}, "
            f"starting with {first.filename}, have bright exposures without flash. "
            "At those local times the sun would have been at least 12° below the horizon.")
    if all(daylight for _, daylight in samples):
        line += " Keeping the recorded moments of capture puts those photos in daylight."
    else:
        line += " Check the time and location. Artificial lighting can also explain these exposures."
    return [line]


def check_locations(frames: Sequence[ClockFrame], lookup: ZoneLookup, error: int, min_fixes: int
                    ) -> tuple[dict[Hashable, tuple[str, int]], dict[Hashable, PlaceZone], list[str]]:
    """Resolve real GPS first. Recompute local offsets at each instant, including across DST."""
    zones = {}
    for frame in frames:
        if frame.latitude is not None and frame.longitude is not None:
            zone = lookup(frame.latitude, frame.longitude, _instant(frame, error))
            if zone:
                zones[frame.ref] = zone
    points = _place_points(frames, zones, lookup, min_fixes)
    inferred = {}
    night = defaultdict(list)
    for frame in frames:
        lat, lon = frame.latitude, frame.longitude
        zone = zones.get(frame.ref)
        place = frame.place
        if zone is None and place and lat is None and lon is None:
            point = points.get((place.id, frame.captured.date()))
            if point:
                lat, lon, count = point
                zone = lookup(lat, lon, _instant(frame, error))
                if zone:
                    inferred[frame.ref] = PlaceZone(place, zone, count)
        if not zone or not frame.bright or lat is None or lon is None:
            continue
        # Interpret the displayed wall time in the local zone, independently
        # of the camera's recorded offset. Compare it with preserving UTC.
        local_reading = frame.captured - timedelta(minutes=zone[1])
        if solar_elevation(local_reading, lat, lon) <= -12:
            instant = frame.instant()
            daylight = instant is not None and solar_elevation(instant, lat, lon) > 0
            night[frame.captured.date(), frame.offset_minutes, zone].append((frame, daylight))
    return zones, inferred, [line for group in night.values() for line in _light_lines(group)]
