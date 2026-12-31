"""Find photos that carry a GPS position measured long before they were taken.

A camera linked to a phone writes the latest position it received into each
frame. When the link drops, it can keep writing that one for hours, so a whole
outing sits at the spot where the phone was last heard from. Nothing jumps, so
comparing positions between shots finds nothing. The reading's own time does
show it: every frame repeats the same one while the camera's clock moves on.

The clock can be wrong too, or be changed partway through a folder. So an old
reading alone proves nothing: photos sharing it must also be that far apart.
When the readings around it agree on the clock's error, its age allows for
that error, which also explains a gap left by moving the clock forward.

An old reading can still be right, for example at a blind where nobody moved.
If the next reading shows the camera still there, nothing is reported.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import pairwise

from camera_clock import (
    CLOCK_ERROR_MIN_MINUTES,
    GPS_MIN_FIXES,
    GPS_SNAP_MINUTES,
    ClockFrame,
    estimate_clock_error,
    find_jumps,
)
from location_review import has_usable_coordinates
from services.gps_excursions import MIN_METERS, frame_time, meters_between

# A photo this long after its reading may have been taken somewhere else.
STUCK_SECONDS = 900
# A later reading at the same spot vouches for the stuck one within this time.
STILL_THERE_SECONDS = 3600
HOUR = timedelta(hours=1)
SNAP = timedelta(minutes=GPS_SNAP_MINUTES)


@dataclass(frozen=True)
class StuckReading:
    """Photos taken more than ``STUCK_SECONDS`` after the position they carry."""

    frames: list[ClockFrame]
    # Seconds from the reading to the first and last of these photos.
    first_age: float
    last_age: float
    # The next frame with another position, if the camera recorded one.
    after: ClockFrame | None


def _located(frame: ClockFrame) -> bool:
    return has_usable_coordinates({"latitude": frame.latitude, "longitude": frame.longitude})


def _measured_error(runs: Sequence[list[ClockFrame]]) -> timedelta | None:
    estimate = estimate_clock_error(frame for run in runs for frame in run)
    if estimate is None:
        return None
    # An error under the Camera Clocks floor is the usual delay before a photo.
    return timedelta(minutes=estimate[0] if abs(estimate[0]) >= CLOCK_ERROR_MIN_MINUTES else 0)


def _in_force(frames: Sequence[ClockFrame], error: timedelta, before: timedelta | None) -> bool:
    """Whether a clock error measured after these frames can already apply to the last of them.

    The clock was either that far off from the first frame on, or it was moved
    forward in a gap between two frames that is long enough to hold the change.
    """
    reading = frames[0].gps_utc
    if reading is None:
        return False
    times = [frame_time(frame) for frame in frames]
    first_age = times[0] - reading
    widest = max((second - first for first, second in pairwise(times)), default=timedelta())
    return first_age >= error - SNAP or widest >= error - (first_age if before is None else before) - SNAP


def _clock_error(runs: Sequence[list[ClockFrame]], index: int) -> timedelta | None:
    """How far ahead the clock was by the last frame with one reading, measured from the readings around it."""
    near = 2 * GPS_MIN_FIXES
    before = _measured_error(runs[max(0, index - near):index])
    after = _measured_error(runs[index + 1:index + 1 + near])
    return after if after is not None and _in_force(runs[index], after, before) else before


def _measured_at(frames: Sequence[ClockFrame], error: timedelta | None) -> datetime:
    """When the frames' shared reading was taken, by the camera's clock."""
    first = min(map(frame_time, frames))
    reading = frames[0].gps_utc
    if reading is None or any(frame.instant() is None for frame in frames):
        return first
    if error is None:
        # Nothing measures the clock. A whole hour is more likely a time-zone
        # or daylight-saving slip than the age of the reading.
        hours = round((first - reading) / HOUR)
        slipped = hours > 0 and abs(first - reading - hours * HOUR) <= SNAP
        error = hours * HOUR if slipped else timedelta()
    # A photo can't predate its position. If it seems to, the clock is behind.
    return min(first, reading + error)


def _reused_seconds(frames: Sequence[ClockFrame], error: timedelta | None) -> float:
    """How long the camera provably kept using the frames' shared reading."""
    last, reading = frame_time(frames[-1]), frames[0].gps_utc
    reused = last - frame_time(frames[0])
    if error is not None and reading is not None and frames[-1].instant() is not None:
        reused = min(reused, last - (reading + error))
    return reused.total_seconds()


def _still_there(last: ClockFrame, after: ClockFrame | None, measured: datetime | None) -> bool:
    """Whether ``after`` holds a recent reading at the stuck position."""
    if after is None or measured is None or meters_between(last, after) >= MIN_METERS:
        return False
    fresh = (frame_time(after) - measured).total_seconds() <= STUCK_SECONDS
    return fresh and 0 <= (frame_time(after) - frame_time(last)).total_seconds() <= STILL_THERE_SECONDS


def _between_resets(sequence: Sequence[ClockFrame]) -> Iterator[list[ClockFrame]]:
    """Split frames in shot order wherever the clock was set back."""
    starts = {jump.after.ref for jump in find_jumps(sequence) if jump.kind == "reset"}
    current: list[ClockFrame] = []
    for frame in sequence:
        if frame.ref in starts:
            yield current
            current = []
        current.append(frame)
    yield current


def find_stuck(sequence: Sequence[ClockFrame]) -> Iterator[StuckReading]:
    """Reused positions in one camera's frames, which are in shot order."""
    for stretch in _between_resets(sequence):
        # Without a recorded offset a time is local. It can't be compared with UTC times.
        for local in (False, True):
            yield from _stuck_in([f for f in stretch if _located(f) and (f.offset_minutes is None) == local])


def _stuck_in(located: Sequence[ClockFrame]) -> Iterator[StuckReading]:
    readings: dict[tuple[datetime, float | None, float | None], list[ClockFrame]] = defaultdict(list)
    for frame in located:
        if frame.gps_utc is not None:
            readings[frame.gps_utc, frame.latitude, frame.longitude].append(frame)
    runs = list(readings.values())
    order = {frame.ref: index for index, frame in enumerate(located)}
    position = {key: index for index, key in enumerate(readings)}

    def measured(key: tuple[datetime, float | None, float | None]) -> datetime:
        return _measured_at(readings[key], _clock_error(runs, position[key]))

    for key, frames in readings.items():
        # Compare the photos first: few readings last this long, and measuring the clock is slower.
        if _reused_seconds(frames, None) <= STUCK_SECONDS:
            continue
        if _reused_seconds(frames, _clock_error(runs, position[key])) <= STUCK_SECONDS:
            continue
        start = measured(key)
        ages = {frame.ref: (frame_time(frame) - start).total_seconds() for frame in frames}
        stale = [frame for frame in frames if ages[frame.ref] > STUCK_SECONDS]
        rest = located[order[stale[-1].ref] + 1:]
        after = next((f for f in rest if (f.gps_utc, f.latitude, f.longitude) != key), None)
        fix = None if after is None or after.gps_utc is None else measured(
            (after.gps_utc, after.latitude, after.longitude))
        if not _still_there(stale[-1], after, fix):
            yield StuckReading(stale, min(ages[f.ref] for f in stale), max(ages[f.ref] for f in stale), after)
