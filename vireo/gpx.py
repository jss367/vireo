"""Match camera capture times to recorded GPX track positions."""

import hashlib
import json
from bisect import bisect_left
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import NotRequired, TypedDict
from xml.etree import ElementTree as ET

from capture_time import parse_offset_minutes

MAX_TRACK_BYTES = 8 * 1024 * 1024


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
        for segment in root.findall(f"{namespace}trk/{namespace}trkseg"):
            points = []
            for node in segment.findall(f"{namespace}trkpt"):
                try:
                    instant = datetime.fromisoformat((node.findtext(f"{namespace}time") or "").strip())
                    lat, lon = float(node.attrib["lat"]), float(node.attrib["lon"])
                    if instant.tzinfo is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
                        raise ValueError
                    point = (instant.timestamp(), lat, lon)
                except (KeyError, ValueError, OverflowError) as exc:
                    raise ValueError("Each track point needs valid coordinates and a time with a UTC offset.") from exc
                if points and point == points[-1]:
                    continue
                if points and point[0] <= points[-1][0]:
                    raise ValueError("Track point times must increase within each segment.")
                points.append(point)
            if points:
                segments.append(points)
        if not segments:
            raise ValueError("The GPX file contains no track points.")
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

    def paths(self, max_gap):
        """Draw only the stretches on which a match can be interpolated."""
        paths = []
        for index, (instant, latitude, longitude) in enumerate(self.points):
            if index in self.starts or instant - self.times[index - 1] > max_gap:
                paths.append([])
            paths[-1].append((latitude, longitude))
        return paths


class AssignedPlace(TypedDict):
    id: int
    name: str
    latitude: float
    longitude: float


class Match(TypedDict):
    id: int
    filename: str
    captured: str
    latitude: float
    longitude: float
    method: str
    assigned_place: NotRequired[AssignedPlace]


class Preview(TypedDict):
    matches: list[Match]
    skipped: dict[str, int]
    token: str


def preview(rows, track, max_gap, fallback, workspace_id, *, get_places) -> Preview:
    matches = []
    skipped = Counter()
    for row in rows:
        try:
            capture = datetime.fromisoformat(row["timestamp"] or "")
        except ValueError:
            skipped["Missing capture time"] += 1
            continue
        if capture.tzinfo is None:
            minutes = parse_offset_minutes(row["offset"]) if row["offset"] else fallback
            if minutes is None:
                skipped["Missing or invalid camera UTC offset"] += 1
                continue
            capture = capture.replace(tzinfo=timezone(timedelta(minutes=minutes)))
        coords, method = track.position(capture.timestamp(), max_gap)
        if coords is None:
            skipped[method] += 1
            continue
        matches.append(Match(id=row["id"], filename=row["filename"], captured=capture.isoformat(),
                            latitude=coords[0], longitude=coords[1], method=method))
    # Look up only photos covered by the track. The name and fallback point
    # are part of the decision, so changing either invalidates the preview.
    places = get_places([match["id"] for match in matches])
    for match in matches:
        place = places.get(match["id"])
        if place and place["latitude"] is not None and place["longitude"] is not None:
            match["assigned_place"] = AssignedPlace(
                id=place["id"], name=place["name"], latitude=place["latitude"], longitude=place["longitude"],
            )
    evidence = json.dumps([workspace_id, track.digest, max_gap, matches], separators=(",", ":")).encode()
    return Preview(matches=matches, skipped=dict(skipped), token=hashlib.sha256(evidence).hexdigest())
