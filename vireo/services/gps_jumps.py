"""Check for implausible GPS jumps across the library, in shot order by folder and camera.

An outing on foot is judged as a whole by ``services.gps_excursions``. The
speed rules below cover the rest: drives, flights, and outings with too few
positions to show a walk. ``services.gps_stuck`` finds the opposite problem, a
position that never changes because the camera kept repeating an old one.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Callable, Hashable, Iterator
from datetime import timedelta
from itertools import groupby, pairwise
from typing import TYPE_CHECKING

from camera_clock import ClockFrame, shot_sequences
from location_review import distance_meters, has_usable_coordinates
from services.camera_clocks import frame_from_row
from services.gps_excursions import find_excursions, meters_between, outings
from services.gps_stuck import StuckReading, find_stuck

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict


# An excursion is a run of frames at one position that sits between frames
# taken at another: the camera reports a position some distance away, then is
# back where it was. It is flagged when the camera could not have made the
# trip. No one walks or drives away and back at EXCURSION_MIN_SPEED (144
# km/h) between frames a few minutes apart, so that speed on either leg marks
# a wrong fix. EXCURSION_MIN_METERS keeps ordinary receiver scatter, which
# stays within tens of meters, out of the findings.
EXCURSION_MIN_METERS = 300
EXCURSION_MIN_SPEED = 40
# The frames on either side of an excursion are this close in space and time.
EXCURSION_RETURN_METERS = 100
EXCURSION_MAX_SECONDS = 300

# A jump is one move between consecutive positions with no return. The camera
# may really have travelled, so it is flagged only above the speed of an
# airliner, in meters per second.
JUMP_MIN_METERS = 1000
JUMP_MIN_SPEED = 350

# Reviews that place a photo by better evidence than the camera's position.
PLACED_REVIEWS = ("gpx:", "pin:")


def _point(frame: ClockFrame) -> dict[str, float | None]:
    return {"latitude": frame.latitude, "longitude": frame.longitude}


def _elapsed(first: ClockFrame, last: ClockFrame) -> float:
    """Seconds between two frames, or -1 when their offsets differ."""
    if first.offset_minutes != last.offset_minutes:
        return -1
    return (last.captured - first.captured).total_seconds()


def _excursion(before: ClockFrame, run: list[ClockFrame], after: ClockFrame, folder: str,
               reviews: dict[Hashable, str | None], neighbor: ClockFrame | None = None) -> JsonDict:
    """The report entry for frames at a wrong position.

    ``neighbor`` supplies the suggested position. It defaults to the frame
    nearer in time.
    """
    first, last = run[0], run[-1]
    old, anchor, end = _point(first), _point(before), _point(after)
    outbound, inbound = _elapsed(before, first), _elapsed(last, after)
    if neighbor is None:
        neighbor = before if outbound < inbound else after
    ids = [frame.ref for frame in run]
    evidence = [folder, before.ref, after.ref, anchor, old, end, ids, neighbor.ref]
    key = hashlib.sha256(json.dumps(evidence).encode()).hexdigest()
    previous_reviews = {reviews.get(pid) for pid in ids}
    return dict(
        kind="excursion",
        key=key,
        ids=ids,
        filenames=[frame.filename for frame in run],
        before_id=before.ref,
        after_id=after.ref,
        before_point=anchor,
        after_point=end,
        folder=folder,
        first=first.filename,
        last=last.filename,
        camera=first.camera,
        before=before.filename,
        after=after.filename,
        distance=round(distance_meters(anchor, old)),
        seconds=round(outbound, 2),
        back=round(distance_meters(old, end)),
        return_seconds=round(inbound, 2),
        original=old,
        suggested=_point(neighbor),
        neighbor=neighbor.filename,
        reviewed=previous_reviews == {key},
        conflict=previous_reviews not in ({None}, {key}),
    )


def _too_fast(before: ClockFrame, run: list[ClockFrame], after: ClockFrame) -> bool:
    first, last = run[0], run[-1]
    old, anchor, end = _point(first), _point(before), _point(after)
    if not all(map(has_usable_coordinates, (old, anchor, end))):
        return False
    outbound, inbound = _elapsed(before, first), _elapsed(last, after)
    if min(outbound, inbound) < 0 or not 0 <= _elapsed(before, after) <= EXCURSION_MAX_SECONDS:
        return False
    if any(_elapsed(a, b) < 0 for a, b in pairwise(run)):
        return False
    outward, back = distance_meters(anchor, old), distance_meters(old, end)
    if min(outward, back) < EXCURSION_MIN_METERS or distance_meters(anchor, end) > EXCURSION_RETURN_METERS:
        return False
    return max(outward / max(1, outbound), back / max(1, inbound)) >= EXCURSION_MIN_SPEED


def _walk_findings(sequence: list[ClockFrame], folder: str, reviews: dict[Hashable, str | None],
                   judged: set[Hashable]) -> Iterator[JsonDict]:
    """Findings from outings on foot. ``judged`` collects every photo on those walks."""
    located = [frame for frame in sequence if has_usable_coordinates(_point(frame))]
    for outing in outings(located):
        walks = find_excursions(outing)
        judged.update(walks.refs)
        for found in walks.excursions:
            yield _excursion(found.before, found.frames, found.after, folder, reviews, found.neighbor) | dict(
                speed_kmh=round(found.speed * 3.6),
                repeats=found.repeats.filename if found.repeats else None,
            )


def _stuck(found: StuckReading, folder: str, reviews: dict[Hashable, str | None]) -> JsonDict:
    """The report entry for photos that repeat an old position. Only the user knows the right one."""
    first, last, after = found.frames[0], found.frames[-1], found.after
    ids = [frame.ref for frame in found.frames]
    original = _point(first)
    key = hashlib.sha256(json.dumps(["stuck", folder, original, str(first.gps_utc), ids]).encode()).hexdigest()
    previous_reviews = {reviews.get(pid) for pid in ids}
    return dict(
        kind="stuck",
        key=key,
        ids=ids,
        filenames=[frame.filename for frame in found.frames],
        folder=folder,
        first=first.filename,
        last=last.filename,
        camera=first.camera,
        measured=(first.captured - timedelta(seconds=found.first_age)).isoformat(timespec="seconds"),
        start=first.captured.isoformat(timespec="seconds"),
        end=last.captured.isoformat(timespec="seconds"),
        first_age=round(found.first_age),
        last_age=round(found.last_age),
        after=after.filename if after else None,
        after_id=after.ref if after else None,
        after_point=_point(after) if after else None,
        after_distance=round(meters_between(last, after)) if after else None,
        original=original,
        suggested=None,
        reviewed=previous_reviews == {key},
        conflict=previous_reviews not in ({None}, {key}),
    )


def _sequence_findings(sequence: list[ClockFrame], folder: str,
                       reviews: dict[Hashable, str | None]) -> Iterator[JsonDict]:
    judged: set[Hashable] = set()
    wrong: set[Hashable] = set()
    for finding in _walk_findings(sequence, folder, reviews, judged):
        wrong.update(finding["ids"])
        yield finding
    runs = [list(run) for _, run in groupby(sequence, lambda f: (f.latitude, f.longitude))]
    for i in range(1, len(runs) - 1):
        # An outing on foot has better evidence than one leg's speed, whose
        # neighbors can be wrong too.
        if runs[i][0].ref not in judged and _too_fast(runs[i - 1][-1], runs[i], runs[i + 1][0]):
            wrong.update(frame.ref for frame in runs[i])
            yield _excursion(runs[i - 1][-1], runs[i], runs[i + 1][0], folder, reviews)
    for stuck in find_stuck(sequence):
        # An excursion already covers these photos and suggests where they belong.
        if wrong.isdisjoint(frame.ref for frame in stuck.frames):
            wrong.update(frame.ref for frame in stuck.frames)
            yield _stuck(stuck, folder, reviews)
    for left, right in pairwise(runs):
        before, after = left[-1], right[0]
        start, end = _point(before), _point(after)
        seconds = _elapsed(before, after)
        if not wrong.isdisjoint((before.ref, after.ref)) or seconds < 0 or not all(
            map(has_usable_coordinates, (start, end))
        ):
            continue
        meters = distance_meters(start, end)
        if meters >= JUMP_MIN_METERS and meters / max(1, seconds) >= JUMP_MIN_SPEED:
            yield dict(
                kind="jump",
                ids=[before.ref, after.ref],
                folder=folder,
                camera=before.camera,
                before=before.filename,
                after=after.filename,
                original=start,
                suggested=end,
                distance=round(meters),
                seconds=round(seconds, 2),
                reviewed=False,
            )


def check_gps_jumps(
    db: Database, folder_id: int | None = None, progress: Callable[[int, int, str, str], None] | None = None,
    *, targeted: bool = False,
) -> list[JsonDict]:
    groups = defaultdict(list)
    reviews = {}
    rows = db.audit.camera_clock_rows(folder_id, targeted=targeted)
    for i, row in enumerate(rows):
        if progress:
            progress(i, len(rows), row["filename"], "Reading GPS positions")
        # The camera's position no longer matters for a photo that a track or
        # a map pin has placed.
        if (row["gps_review"] or "").startswith(PLACED_REVIEWS):
            continue
        frame = frame_from_row(row)
        if frame and frame.camera:
            groups[row["folder_id"], row["folder_path"], frame.camera].append(frame)
            reviews[frame.ref] = row["gps_review"]
    findings = []
    del rows
    for i, ((fid, folder, _camera), frames) in enumerate(groups.items()):
        if progress:
            progress(i, len(groups), folder, "Checking GPS jumps")
        for sequence in shot_sequences(frames):
            for finding in _sequence_findings(sequence, folder, reviews):
                findings.append({**finding, "folder_id": fid})
    current = {f.get("key") for f in findings if f["reviewed"]}
    saved = db.audit.saved_gps_reviews(folder_id, targeted=targeted)
    for (fid, key), items in groupby(saved, lambda row: (row["folder_id"], row["evidence"])):
        rows = list(items)
        first = rows[0]
        if key in current:
            for finding in findings:
                if finding["kind"] == "stuck" and finding["key"] == key:
                    # The chosen position is only saved with the correction.
                    finding["suggested"] = {"latitude": first["latitude"], "longitude": first["longitude"]}
            continue
        findings.append(
            dict(
                kind="saved",
                folder_id=fid,
                key=key,
                folder=first["folder"],
                first=first["filename"],
                last=rows[-1]["filename"],
                ids=[r["photo_id"] for r in rows],
                reviewed=True,
                conflict=False,
                suggested={"latitude": first["latitude"], "longitude": first["longitude"]},
            )
        )
    if progress:
        progress(len(groups), len(groups), "", "Checking GPS jumps")
    return findings


def correction_point(finding: JsonDict, choice: JsonDict) -> JsonDict | None:
    """Where a correction puts the photos: the suggestion, or for a stuck position the point the user chose."""
    if finding["kind"] != "stuck":
        return finding["suggested"]
    point = {}
    for axis, limit in (("latitude", 90), ("longitude", 180)):
        value = choice.get(axis)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not -limit <= value <= limit:
            return None
        point[axis] = float(value)
    return point


def assigned_places(db: Database, photo_ids: list[int]) -> list[JsonDict]:
    """The photos' location tags, most used first. A tag without a map point has null coordinates."""
    leaves = db.locations.get_photo_leaves(photo_ids).values()
    counts = Counter(leaf["id"] for leaf in leaves)
    places = {leaf["id"]: leaf for leaf in leaves}
    return [
        dict(id=key, name=places[key]["name"], photos=count, latitude=places[key]["latitude"],
             longitude=places[key]["longitude"])
        for key, count in counts.most_common()
    ]
