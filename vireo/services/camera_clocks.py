"""Audit camera clocks across the library.

Reads stored clock evidence for available library photos (``db.audit.camera_clock_rows``),
groups it by folder and camera, and runs ``camera_clock.analyze_camera`` on
each group with GPS positions, assigned places and exposure evidence.
All time zone and daylight checks run locally.

A folder with too few GPS fixes to measure its camera's clock borrows the
clock error measured for the same camera in the nearest folder by date, within
``NEARBY_DAYS``. It only ranks the readings offered for that folder: the
finding still shows every reading and says where the hint came from.
"""

from __future__ import annotations

import json
import os
from collections import Counter, defaultdict
from collections.abc import Callable, Hashable, Iterable
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from functools import lru_cache
from itertools import pairwise
from typing import TYPE_CHECKING

import camera_clock
import time_zones
from camera_clock import CLOCK_ERROR_MIN_MINUTES, ClockFrame
from capture_time import capture_time_token, place_clock_token
from clock_context import ClockPlace, bright_exposure
from repositories.keyword_source import KEYWORD_SOURCE_MANUAL
from services.clock_review import add_clock_reviews

if TYPE_CHECKING:
    import sqlite3

    from db import Database
    from services.service_types import JsonDict

NEARBY_DAYS = 21


@dataclass(frozen=True)
class _FolderClock:
    folder_id: int
    folder_path: str
    camera: str | None
    day: date
    error: int


def _parse_exif_time(value: object) -> datetime | None:
    """``'2026:01:25 12:53:59'`` (any trailing fraction or zone ignored) -> datetime."""
    if not isinstance(value, str) or len(value) < 19:
        return None
    try:
        return datetime.strptime(value[:19], "%Y:%m:%d %H:%M:%S")
    except ValueError:
        return None


def _with_subseconds(captured: datetime, subsec: object) -> datetime:
    digits = "".join(ch for ch in str(subsec) if ch.isdigit()) if subsec is not None else ""
    if not digits:
        return captured
    return captured.replace(microsecond=int(digits[:6].ljust(6, "0")))


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


@lru_cache(maxsize=256)
def _clock_place(value: str | None) -> ClockPlace | None:
    if value is None:
        return None
    key, name, lat, lon, source = json.loads(value)
    return ClockPlace(key, name, _number(lat), _number(lon), source == KEYWORD_SOURCE_MANUAL)


def camera_name(row: sqlite3.Row) -> str | None:
    """Label a camera clock by model or make, plus the body serial when known."""
    model = str(row["model"]).strip() if row["model"] else ""
    make = str(row["make"]).strip() if row["make"] else ""
    name = model or make
    if row["serial"] not in (None, ""):
        return f"{name or 'Camera'} #{row['serial']}"
    return name or None


def frame_from_row(row: sqlite3.Row) -> ClockFrame | None:
    """A ``ClockFrame`` from one ``camera_clock_rows`` row, or None without a capture time."""
    captured = _parse_exif_time(row["date_time_original"] or row["create_date"])
    if captured is None:
        return None
    shutter = _number(row["shutter_count"])
    latitude, longitude = _number(row["gps_latitude"]), _number(row["gps_longitude"])
    place = _clock_place(row["clock_place"])
    # An unpinned tag borrows GPS from other frames. Require the same
    # identified camera body and independent, uncorrected location evidence.
    if place and (place.latitude is None or place.longitude is None) and (
        not place.manual or row["serial"] in (None, "") or row["gps_review"] is not None
    ):
        place = None
    return ClockFrame(
        ref=row["id"],
        filename=row["filename"],
        captured=_with_subseconds(captured, row["subsec"] or row["subsec_fallback"]),
        offset_minutes=camera_clock.parse_offset(row["offset_original"] or row["offset_time"] or row["offset_digitized"]),
        camera=camera_name(row),
        shutter_count=int(shutter) if shutter is not None else None,
        gps_utc=_parse_exif_time(row["gps_date_time"]),
        latitude=latitude,
        longitude=longitude,
        place=place,
        bright=bright_exposure(_number(row["exposure_time"]), _number(row["f_number"]),
                               _number(row["iso"]), row["flash"]),
    )


def _main_day(frames: Iterable[ClockFrame]) -> date:
    return Counter(f.captured.date() for f in frames).most_common(1)[0][0]


def _nearby_error(measured: list[_FolderClock], folder_id: int, day: date) -> tuple[int, str] | None:
    candidates = [
        m for m in measured
        if m.folder_id != folder_id and abs((m.day - day).days) <= NEARBY_DAYS
    ]
    if not candidates:
        return None
    best = min(candidates, key=lambda m: abs((m.day - day).days))
    return best.error, f"{best.day.isoformat()} ({os.path.basename(best.folder_path) or best.folder_path})"


def _confirmed_zone(frames: list[ClockFrame]) -> tuple[str, int] | None:
    zone = None
    for frame in frames:
        instant = frame.instant()
        if frame.latitude is None or frame.longitude is None or instant is None:
            return None
        found = time_zones.local_zone(frame.latitude, frame.longitude, instant)
        if found is None or found[1] != frame.offset_minutes or (zone and zone != found):
            return None
        zone = found
    return zone


def _place_problem(
    frames: list[ClockFrame], tagged: dict[Hashable, sqlite3.Row],
) -> camera_clock.ClockProblem | None:
    """A second opinion only when the ordinary detector has no fix.

    A manual place is evidence for a shared zone, never a GPS position.
    Require independent fixes from this body on this day. Do not carry a
    correction across a reset, a date boundary or a daylight saving switch.
    """
    outings: dict[tuple[date, int], list[ClockFrame]] = defaultdict(list)
    for frame in frames:
        row = tagged.get(frame.ref)
        if row is not None and row["serial"] not in (None, "") and row["gps_review"] is None:
            outings[frame.captured.date(), row["place_id"]].append(frame)

    fixes = []
    evidence = []
    for (day, place_id), group in outings.items():
        positioned = [f for f in group if f.latitude is not None and f.longitude is not None]
        missing = [f for f in group if f.latitude is None and f.longitude is None and f.gps_utc is None]
        if not missing or not positioned:
            continue
        estimate = camera_clock.estimate_clock_error(positioned)
        if estimate is None or estimate[0] != 0:
            continue
        reference = positioned[0]
        assert reference.latitude is not None and reference.longitude is not None
        found = _confirmed_zone(positioned)
        if found is None:
            continue
        zone, target = found
        place = tagged[reference.ref]["place_name"]
        candidates: dict[int, list[ClockFrame]] = defaultdict(list)
        for frame in missing:
            offset = frame.offset_minutes
            instant = frame.instant()
            if instant is None or offset is None or offset == target:
                continue
            if (instant + timedelta(minutes=target)).date() != day:
                continue
            if time_zones.local_zone(reference.latitude, reference.longitude, instant) == (zone, target):
                candidates[offset].append(frame)
        if candidates:
            evidence.append(
                f"On {day}, {estimate[1]} GPS fixes agree with this camera’s clock at "
                f"{place} ({zone}, {camera_clock.format_offset(target)})."
            )
        for offset, photos in sorted(candidates.items()):
            fixes.append(camera_clock.ClockFix(
                frames=sorted(photos, key=lambda f: (f.captured, f.filename)),
                group=f"{day}-{place_id}-{offset}", recorded_offset=offset, target_offset=target,
                shift_minutes=target - offset,
                explanation=f"These photos have no GPS but share the manual place tag “{place}”. "
                            "Confirm they were taken there before changing the time zone. "
                            "This keeps the moment of capture unchanged.",
            ))
    if not fixes:
        return None
    return camera_clock.ClockProblem(
        camera=frames[0].camera, summary="Recorded time zone differs from other photos at the same place",
        photo_count=len(frames), evidence=evidence, fixes=fixes,
    )


def _stable_day(
    frames: list[ClockFrame], fix: camera_clock.ClockFix, mapped: ClockPlace, tagged: dict[Hashable, sqlite3.Row],
) -> bool:
    """One identified body, unchanged offset and no independent GPS evidence."""
    if mapped.latitude is None or mapped.longitude is None:
        return False
    day = fix.frames[0].captured.date()
    shift = timedelta(minutes=fix.shift_minutes)
    target = (fix.target_zone, fix.target_offset)
    for frame in frames:
        row = tagged.get(frame.ref)
        if row is None or row["serial"] in (None, "") or row["gps_review"] is not None:
            return False
        if frame.latitude is not None or frame.longitude is not None or frame.gps_utc is not None:
            return False
        if frame.offset_minutes != fix.recorded_offset or (frame.captured + shift).date() != day:
            return False
        # Check the offset on both sides of the visit in case daylight saving changed.
        instant = frame.instant()
        if instant is None or time_zones.local_zone(mapped.latitude, mapped.longitude, instant) != target:
            return False
    return True


def _same_day_option(
    frames: list[ClockFrame], problem: camera_clock.ClockProblem, tagged: dict[Hashable, sqlite3.Row],
) -> camera_clock.ClockFix | None:
    """Offer a wider choice when a camera returns to the same unpinned place.

    A constant camera setting alone says little on a travel day. Require the
    same manual tag before and after a visit to a mapped place, in shutter
    order. Keep the direct corrections and their evidence separate.
    """
    if problem.jump_count or len({fix.group for fix in problem.fixes}) != 1:
        return None
    fix = next((f for f in problem.fixes if f.keeps_instant and f.shift_minutes), None)
    if not fix or not fix.target_zone:
        return None
    if any(f.dependent_fixes or f.shift_minutes not in (0, fix.shift_minutes) for f in problem.fixes):
        return None
    day = fix.frames[0].captured.date()
    ordered = sorted((f for f in frames if f.captured.date() == day), key=lambda f: f.shutter_count or 0)
    if len(ordered) < len(fix.frames) + 2 or any((f.shutter_count or 0) <= 0 for f in ordered):
        return None
    if any(a.shutter_count == b.shutter_count or a.captured > b.captured for a, b in pairwise(ordered)):
        return None
    other = ordered[0].place
    if other is None or other.latitude is not None or other.longitude is not None or ordered[-1].place != other:
        return None
    if [f for f in ordered if f.place != other] != fix.frames:
        return None
    mapped = fix.frames[0].place
    if not mapped or not _stable_day(ordered, fix, mapped, tagged):
        return None
    extra = len(ordered) - len(fix.frames)
    return replace(
        fix, frames=ordered, recommended=False,
        explanation=(
            f"The camera recorded UTC{camera_clock.format_offset(fix.recorded_offset)} throughout {day}. "
            f"Before and after the visit to “{mapped.name}”, this camera took {extra:,} photos "
            f"tagged “{other.name}”. That tag has no coordinates. Confirm both places shared a time zone."
        ),
    )


def check_camera_clocks(
    db: Database, progress: Callable[[int, int, str, str], None] | None = None,
) -> JsonDict:
    """Every camera-clock problem in the library (or its bound Library review), one per folder and camera.

    Returns ``{"findings": [...], "location_available": bool}``. Each finding
    carries ``folder_id``, ``folder_path`` and the fields of
    ``ClockProblem.to_json`` with photo ids as each fix's ``refs``.
    """
    groups: dict[tuple[int, str | None], list[ClockFrame]] = defaultdict(list)
    folder_paths: dict[int, str] = {}
    states = {}
    tagged: dict[int, dict[Hashable, sqlite3.Row]] = defaultdict(dict)
    identified: set[str] = set()
    rows = db.audit.camera_clock_rows()
    # Untagged frames can reveal a clock reset that rules out a place correction.
    evidence_rows: dict[int, list[sqlite3.Row]] = {
        row["folder_id"]: [] for row in rows if row["place_id"] is not None
    }
    for i, row in enumerate(rows):
        if progress:
            progress(i, len(rows), row["filename"], "Reading camera times")
        states[row["id"]] = (row["id"], row["timestamp"], row["file_mtime"], row["file_hash"],
                             row["clock_state"], row["clock_place"])
        if row["folder_id"] in evidence_rows:
            evidence_rows[row["folder_id"]].append(row)
        if row["place_id"] is not None:
            tagged[row["folder_id"]][row["id"]] = row
        frame = frame_from_row(row)
        if frame is None:
            continue
        if frame.camera and row["serial"] not in (None, ""):
            identified.add(frame.camera)
        groups[(row["folder_id"], frame.camera)].append(frame)
        folder_paths[row["folder_id"]] = row["folder_path"]

    measured_by_camera: dict[str | None, list[_FolderClock]] = defaultdict(list)
    del rows
    for i, ((folder_id, camera), frames) in enumerate(groups.items()):
        if progress:
            progress(i, len(groups), folder_paths[folder_id], "Estimating camera offsets")
        estimate = camera_clock.estimate_clock_error(frames)
        if estimate is None or any(jump.kind == "reset" for run in camera_clock.shot_sequences(frames)
                                   for jump in camera_clock.find_jumps(run)):
            continue
        error = estimate[0] if abs(estimate[0]) >= CLOCK_ERROR_MIN_MINUTES else 0
        measured_by_camera[camera].append(
            _FolderClock(folder_id, folder_paths[folder_id], camera, _main_day(frames), error)
        )

    location = time_zones.available()
    zone_lookup = time_zones.local_zone if location else None
    observed_zones: dict[Hashable, tuple[str, int]] = {}
    findings = []
    for i, ((folder_id, camera), frames) in enumerate(groups.items()):
        if progress:
            progress(i, len(groups), folder_paths[folder_id], "Checking camera clocks")
        nearby = None
        if camera is not None:
            nearby = _nearby_error(measured_by_camera.get(camera, []), folder_id, _main_day(frames))
        problem = camera_clock.analyze_camera(frames, zone_lookup=zone_lookup, nearby_error=nearby,
                                              observed_zones=observed_zones)
        inferred = problem is None
        if inferred and location and camera and folder_id in tagged:
            problem = _place_problem(frames, tagged[folder_id])
        if problem is None:
            continue
        payload = problem.to_json(include_refs=True)
        if location and camera in identified and folder_id in tagged:
            option = _same_day_option(frames, problem, tagged[folder_id])
            if option:
                payload["fixes"].append({**option.to_json(include_refs=True), "same_day": True})
        for fix in payload["fixes"]:
            # Ordinary analysis can also infer a zone from a shared place.
            if inferred or (not fix.get("dependent_fixes") and any(
                ref in tagged.get(folder_id, {}) for ref in fix["refs"]
            )):
                fix["expected_state"] = place_clock_token(folder_id, fix["refs"], evidence_rows[folder_id])
                continue
            for step in [fix, *fix.get("dependent_fixes", [])]:
                step["expected_state"] = capture_time_token(states[pid] for pid in step["refs"])
        findings.append({
            "folder_id": folder_id,
            "folder_path": folder_paths[folder_id],
            "warnings": problem.warnings,
            **payload,
        })
    del states
    if findings:
        if progress:
            progress(0, len(findings), "", "Comparing photos at clock changes")
        add_clock_reviews(findings, groups, folder_paths, identified, observed_zones)
    if progress:
        progress(len(groups), len(groups), "", "Checking camera clocks")
    findings.sort(key=lambda f: (str(f["folder_path"]), str(f["camera"] or "")))
    return {"findings": findings, "location_available": location}
