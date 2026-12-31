"""Match camera capture times to recorded GPX track positions."""

import hashlib
import json
import math
import re
from bisect import bisect_left
from collections import Counter
from datetime import UTC, datetime, timedelta, timezone
from typing import NotRequired, TypedDict
from xml.etree import ElementTree as ET

from capture_time import parse_offset_minutes
from services.camera_clocks import camera_name

MAX_TRACK_BYTES = 8 * 1024 * 1024
MAX_CLOCK_SHIFT_SECONDS = 7 * 86400
RECORDER_ACCURACY = "{https://github.com/jss367/simple-gps-recorder/gpx/1}horizontalAccuracyMeters"


def reported_accuracy(node, namespace):
    """Read only the recorder's documented 68% horizontal accuracy radius."""
    values = node.findall(f"{namespace}extensions/{RECORDER_ACCURACY}")
    if len(values) != 1 or len(values[0]):
        return None
    text = (values[0].text or "").strip()
    if not re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", text):
        return None
    value = float(text)
    return value if math.isfinite(value) and value >= 0 else None


class Track:
    def __init__(self, xml):
        data = xml.encode("utf-8") if isinstance(xml, str) else b""
        if not data or len(data) > MAX_TRACK_BYTES:
            raise ValueError("Choose a GPX file up to 8 MiB.")
        self.digest = hashlib.sha256(data).hexdigest()
        if "<!DOCTYPE" in xml or "\x00" in xml:
            raise ValueError("Use a GPX file without a document type declaration.")
        try:
            root = ET.fromstring(xml)
        except ET.ParseError as exc:
            raise ValueError("The file contains invalid GPX XML.") from exc
        namespace = root.tag.removesuffix("gpx")
        if root.tag not in {"gpx", "{http://www.topografix.com/GPX/1/0}gpx",
                            "{http://www.topografix.com/GPX/1/1}gpx"}:
            raise ValueError("Choose a GPX track file.")
        segments = []
        self.approximate_times = set()
        self.accuracy_by_time = {}
        start = end = None
        for segment in root.findall(f"{namespace}trk/{namespace}trkseg"):
            points = []
            for node in segment.findall(f"{namespace}trkpt"):
                try:
                    instant = datetime.fromisoformat((node.findtext(f"{namespace}time") or "").strip())
                    lat, lon = float(node.attrib["lat"]), float(node.attrib["lon"])
                    if instant.tzinfo is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
                        raise ValueError
                    utc = instant.astimezone(UTC)
                    point = (utc.timestamp(), lat, lon)
                except (KeyError, ValueError, OverflowError) as exc:
                    raise ValueError("Each track point needs valid coordinates and a time with a UTC offset.") from exc
                # Simple GPS Recorder marks fallback fixes with this GPX source.
                # Missing or other sources do not establish spatial accuracy.
                source = (node.findtext(f"{namespace}src") or "").strip().casefold()
                if source == "wi-fi and cell towers":
                    self.approximate_times.add(point[0])
                accuracy = reported_accuracy(node, namespace)
                if points and point == points[-1]:
                    # Conflicting or incomplete duplicate reports cannot establish a radius.
                    if self.accuracy_by_time[point[0]] != accuracy:
                        self.accuracy_by_time[point[0]] = None
                    continue
                self.accuracy_by_time[point[0]] = accuracy
                if points and point[0] <= points[-1][0]:
                    raise ValueError("Track point times must increase within each segment.")
                points.append(point)
                if start is None or utc < start:
                    start = utc
                if end is None or utc > end:
                    end = utc
            if points:
                segments.append(points)
        if start is None or end is None:
            raise ValueError("The GPX file contains no track points.")
        self.time_range = (start.isoformat(), end.isoformat())
        self.points = []
        self.starts = set()
        for points in sorted(segments, key=lambda s: s[0][0]):
            if self.points and points[0][0] <= self.points[-1][0]:
                raise ValueError("Choose a track with non-overlapping segment times.")
            self.starts.add(len(self.points))
            self.points.extend(points)
        self.times = [p[0] for p in self.points]

    def position(self, instant, max_gap):
        i = bisect_left(self.times, instant)
        if i < len(self.times) and self.times[i] == instant:
            return self.points[i][1:], "exact"
        if i == len(self.times) or i == 0:
            return None, "Outside track"
        if i in self.starts:
            return None, "Between segments"
        t0, lat0, lon0 = self.points[i - 1]
        t1, lat1, lon1 = self.points[i]
        if t1 - t0 > max_gap:
            return None, "Gap too long"
        fraction = (instant - t0) / (t1 - t0)
        longitude_delta = (lon1 - lon0 + 180) % 360 - 180
        return (lat0 + fraction * (lat1 - lat0), (lon0 + fraction * longitude_delta + 180) % 360 - 180), "interpolated"

    def uses_approximate_source(self, instant, method):
        """A successful match uses fallback evidence if any contributing fix does."""
        i = bisect_left(self.times, instant)
        if method == "exact":
            return instant in self.approximate_times
        if method == "interpolated":
            return (self.times[i - 1] in self.approximate_times
                    or self.times[i] in self.approximate_times)
        return False

    def accuracy_evidence(self, instant, method):
        """Return reported fix radii, never an interpolated position's uncertainty."""
        if method == "exact":
            return [self.accuracy_by_time.get(instant)]
        if method == "interpolated":
            i = bisect_left(self.times, instant)
            return [self.accuracy_by_time.get(self.times[j]) for j in (i - 1, i)]
        return []

    def capture_windows(self, shift):
        """Bound the stored capture times that can match this track.

        A clock correction adds a second window: photos that match only
        without it count as lost. Stored times are usually in the camera's
        own zone, which is within a day of UTC.
        """
        return [self._capture_window(seconds) for seconds in dict.fromkeys((shift, 0))]

    def _capture_window(self, shift):
        start, end = (datetime.fromisoformat(t).replace(tzinfo=None) for t in self.time_range)
        try:
            low, high = start - timedelta(days=1, seconds=shift), end + timedelta(days=1, seconds=-shift)
        except OverflowError:
            return "", "~"
        return low.isoformat(), high.isoformat()

    def paths(self, max_gap):
        """Draw only the stretches on which a match can be interpolated."""
        paths = []
        for index, (instant, latitude, longitude) in enumerate(self.points):
            if index in self.starts or instant - self.times[index - 1] > max_gap:
                paths.append([])
            paths[-1].append((latitude, longitude))
        return paths


class Point(TypedDict):
    latitude: float
    longitude: float


class AssignedPlace(Point):
    id: int
    name: str


class Match(TypedDict):
    id: int
    filename: str
    captured: str
    matched_at: str
    camera: str | None
    latitude: float
    longitude: float
    method: str
    approximate_source: NotRequired[bool]
    reported_accuracy_meters: NotRequired[float]
    endpoint_accuracy_meters: NotRequired[list[float | None]]
    before_shift: NotRequired[Point | None]
    assigned_place: NotRequired[AssignedPlace]
    camera_point: NotRequired[Point]


class Preview(TypedDict):
    matches: list[Match]
    skipped: dict[str, int]
    token: str
    clock_shift_seconds: int
    gained: int
    lost: int


def preview(rows, track, max_gap, fallback, workspace_id, *, get_places, get_cameras, shift=0) -> Preview:
    """Add the signed correction after resolving each camera's own UTC offset.

    Compare both instants against the same segment and gap rules. Only the
    shifted point is eligible for saving, never the comparison position.
    """
    matches = []
    skipped = Counter()
    gained = lost = 0
    delta = timedelta(seconds=shift)
    for row in rows:
        try:
            capture = datetime.fromisoformat(row["timestamp"] or "")
        except (TypeError, ValueError):
            skipped["Missing capture time"] += 1
            continue
        if capture.tzinfo is None:
            minutes = parse_offset_minutes(row["offset"]) if row["offset"] else fallback
            if minutes is None:
                skipped["Missing or invalid camera UTC offset"] += 1
                continue
            capture = capture.replace(tzinfo=timezone(timedelta(minutes=minutes)))
        previous = track.position(capture.timestamp(), max_gap)[0] if shift else None
        try:
            adjusted = capture + delta
        except OverflowError:
            skipped["Outside track"] += 1
            lost += previous is not None
            continue
        coords, method = track.position(adjusted.timestamp(), max_gap)
        if coords is None:
            skipped[method] += 1
            lost += previous is not None
            continue
        match = Match(id=row["id"], filename=row["filename"], captured=capture.isoformat(),
                      matched_at=adjusted.isoformat(), latitude=coords[0], longitude=coords[1],
                      method=method, camera=None)
        if track.uses_approximate_source(adjusted.timestamp(), method):
            match["approximate_source"] = True
        radii = track.accuracy_evidence(adjusted.timestamp(), method)
        if method == "exact" and radii[0] is not None:
            match["reported_accuracy_meters"] = radii[0]
        elif method == "interpolated" and any(radius is not None for radius in radii):
            match["endpoint_accuracy_meters"] = radii
        if row["latitude"] is not None and row["longitude"] is not None:
            match["camera_point"] = Point(latitude=row["latitude"], longitude=row["longitude"])
        if shift:
            gained += previous is None
            match["before_shift"] = Point(latitude=previous[0], longitude=previous[1]) if previous else None
        matches.append(match)
    # Look up only photos covered by the track. The name and fallback point
    # are part of the decision, so changing either invalidates the preview.
    ids = [match["id"] for match in matches]
    places = get_places(ids)
    cameras = get_cameras(ids)
    for match in matches:
        match["camera"] = camera_name(cameras[match["id"]])
        place = places.get(match["id"])
        if place and place["latitude"] is not None and place["longitude"] is not None:
            match["assigned_place"] = AssignedPlace(
                id=place["id"], name=place["name"], latitude=place["latitude"], longitude=place["longitude"],
            )
    evidence = json.dumps([workspace_id, track.digest, max_gap, fallback, shift, matches], separators=(",", ":")).encode()
    return Preview(matches=matches, skipped=dict(skipped), token=hashlib.sha256(evidence).hexdigest(),
                   clock_shift_seconds=shift, gained=gained, lost=lost)
