"""Find photos that carry a GPS position measured long before they were taken.

A camera linked to a phone writes the latest position it received into each
frame. When the link drops, it can keep writing that one for hours, so a whole
outing sits at the spot where the phone was last heard from. Nothing jumps, so
comparing positions between shots finds nothing. The reading's own time does
show it: every frame repeats the same one while the camera's clock moves on.

The clock can be wrong too. When enough readings measure its error, the age of
a reading allows for it. Otherwise only the time that passed between photos
sharing the reading counts as proof that it was reused.

An old reading can still be right, for example at a blind where nobody moved.
If the next reading shows the camera still there, nothing is reported.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from camera_clock import CLOCK_ERROR_MIN_MINUTES, ClockFrame, estimate_clock_error
from location_review import has_usable_coordinates
from services.gps_excursions import MIN_METERS, frame_time, meters_between

# A photo this long after its reading may have been taken somewhere else.
STUCK_SECONDS = 900
# A later reading at the same spot vouches for the stuck one within this time.
STILL_THERE_SECONDS = 3600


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


def _measured_at(frames: Sequence[ClockFrame], error: timedelta) -> datetime:
    """When the frames' shared reading was taken, by the camera's clock."""
    first = min(map(frame_time, frames))
    reading = frames[0].gps_utc
    if reading is None or any(frame.instant() is None for frame in frames):
        return first
    # A photo can't predate its position. If it seems to, the clock is behind.
    return min(first, reading + error)


def _still_there(last: ClockFrame, after: ClockFrame | None, measured: datetime | None) -> bool:
    """Whether ``after`` holds a recent reading at the stuck position."""
    if after is None or measured is None or meters_between(last, after) >= MIN_METERS:
        return False
    fresh = (frame_time(after) - measured).total_seconds() <= STUCK_SECONDS
    return fresh and 0 <= (frame_time(after) - frame_time(last)).total_seconds() <= STILL_THERE_SECONDS


def find_stuck(sequence: Sequence[ClockFrame]) -> Iterator[StuckReading]:
    """Reused positions in one camera's frames, which are in shot order."""
    readings: dict[tuple[datetime, float | None, float | None], list[ClockFrame]] = defaultdict(list)
    located = [frame for frame in sequence if _located(frame)]
    for frame in located:
        if frame.gps_utc is not None:
            readings[frame.gps_utc, frame.latitude, frame.longitude].append(frame)
    estimate = estimate_clock_error(located)
    # An error under the Camera Clocks floor is the usual delay before a photo.
    minutes = estimate[0] if estimate and abs(estimate[0]) >= CLOCK_ERROR_MIN_MINUTES else 0
    error = timedelta(minutes=minutes)
    measured = {key: _measured_at(frames, error) for key, frames in readings.items()}
    order = {frame.ref: index for index, frame in enumerate(located)}
    for key, frames in readings.items():
        times = [frame_time(frame) for frame in frames]
        reused = max(times) - (measured[key] if estimate else min(times))
        if reused.total_seconds() <= STUCK_SECONDS:
            continue
        ages = {frame.ref: (frame_time(frame) - measured[key]).total_seconds() for frame in frames}
        stale = [frame for frame in frames if ages[frame.ref] > STUCK_SECONDS]
        rest = located[order[stale[-1].ref] + 1:]
        after = next((f for f in rest if (f.gps_utc, f.latitude, f.longitude) != key), None)
        fix = None if after is None or after.gps_utc is None else measured[
            after.gps_utc, after.latitude, after.longitude]
        if not _still_there(stale[-1], after, fix):
            yield StuckReading(stale, min(ages[f.ref] for f in stale), max(ages[f.ref] for f in stale), after)
