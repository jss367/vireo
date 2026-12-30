"""Find wrong GPS positions in an outing on foot.

A phone linked to a camera sends a position every minute or two, and the
camera writes the latest one into each frame. When the phone guesses from
Wi-Fi instead of satellites, the position can land hundreds of meters away for
one or several readings, then return. Speeds between frames rarely prove that:
the readings are minutes apart, so a detour looks like a fast walk or a run.

This module reads the outing as a whole. It groups the frames into stays and
looks for the route through them that fits a walk best. A stay costs a little
to leave out, and a leg costs more the farther it is beyond what the
photographer could have walked. Time spent shooting doesn't count toward
walking. Stays that the best route leaves out, and that lie well away from it,
are reported. A phone tends to repeat the same wrong guess, so another stay at
a reported spot is reported too when the photos on both sides are elsewhere.

Part of an outing with too few stays at walking pace gives no such route to
compare with, and the caller falls back to speeds between neighboring frames.
"""

from __future__ import annotations

from bisect import bisect_right
from collections import Counter
from collections.abc import Hashable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from itertools import pairwise

from camera_clock import ClockFrame
from location_review import distance_meters

# Positions this close together are one stay: ordinary receiver scatter.
STAY_METERS = 30
# Frames at most this many seconds apart count as time spent shooting.
SHOOTING_GAP_SECONDS = 10
# A longer pause than this starts a new outing.
OUTING_GAP_SECONDS = 1800
# A steady walk, in meters per second (about 6 km/h).
WALK_SPEED = 1.6
# A leg costs one unit for each DETOUR_METERS beyond what a walk covers. The
# cap lets the route cross one real drive without leaving out what follows.
DETOUR_METERS = 60
MAX_LEG_COST = 6
# A leg ``MIN_METERS`` or more beyond what this speed covers (about 11 km/h)
# was not on foot. Shorter overshoots are receiver scatter within a burst.
FOOT_SPEED = 3
# The route must hold this many stays at walking pace to be evidence.
MIN_ROUTE_STAYS = 5
# How many stays the route may leave out in a row.
MAX_SKIPPED = 11
# A reported stay is at least this far from the photos on both sides.
MIN_METERS = 150
# Another stay this close to a reported one repeats the same wrong position.
REPEAT_METERS = 50
# A reading older than this says nothing about when the camera was there.
MAX_FIX_AGE_SECONDS = 3600
FIX_CLOCK_SLACK_SECONDS = 60


@dataclass
class Stay:
    """Consecutive frames with positions within ``STAY_METERS`` of the first."""

    frames: list[ClockFrame]
    # When the first and last readings were taken, which can be well before
    # the frames that carry them.
    start: datetime
    end: datetime
    fixes: set[tuple[datetime | None, float | None, float | None]] = field(default_factory=set)

    @property
    def weight(self) -> float:
        """What leaving this stay out costs: repeated readings and photos support it."""
        return min(len(self.fixes), 2) + min(len(self.frames), 50) / 100


@dataclass(frozen=True)
class Excursion:
    """Frames at a position that doesn't fit the walk between ``before`` and ``after``."""

    frames: list[ClockFrame]
    before: ClockFrame
    after: ClockFrame
    # Whichever of the two gives the better position for these frames.
    neighbor: ClockFrame
    # The faster of the two legs, in meters per second of the time available.
    speed: float
    # The first frame of an earlier finding at the same spot, when that is the evidence.
    repeats: ClockFrame | None = None


@dataclass(frozen=True)
class Walks:
    """What the walks in one outing show."""

    excursions: list[Excursion]
    # The photos taken between the start and end of a walk, wrong ones included.
    refs: set[Hashable]


def meters_between(first: ClockFrame, second: ClockFrame) -> float:
    return distance_meters(
        {"latitude": first.latitude, "longitude": first.longitude},
        {"latitude": second.latitude, "longitude": second.longitude},
    )


def frame_time(frame: ClockFrame) -> datetime:
    """The capture instant, or the camera's clock time when it recorded no offset."""
    return frame.instant() or frame.captured


def _reading_time(frame: ClockFrame) -> datetime:
    """When the position was measured. Fall back to the capture time for an unusable reading."""
    taken = frame_time(frame)
    if frame.gps_utc is None or frame.instant() is None:
        return taken
    age = (taken - frame.gps_utc).total_seconds()
    return frame.gps_utc if -FIX_CLOCK_SLACK_SECONDS <= age <= MAX_FIX_AGE_SECONDS else taken


def outings(sequence: Sequence[ClockFrame]) -> Iterator[list[ClockFrame]]:
    """Split frames in shot order at long pauses, clock resets and lost offsets."""
    current: list[ClockFrame] = []
    for frame in sequence:
        if current:
            gap = (frame_time(frame) - frame_time(current[-1])).total_seconds()
            # Subseconds can put a frame of a burst slightly before the last one.
            if not -2 <= gap <= OUTING_GAP_SECONDS or (
                (frame.offset_minutes is None) != (current[-1].offset_minutes is None)
            ):
                yield current
                current = []
        current.append(frame)
    if current:
        yield current


def _stays(outing: Sequence[ClockFrame]) -> list[Stay]:
    stays: list[Stay] = []
    for frame in outing:
        reading = _reading_time(frame)
        if not stays or meters_between(stays[-1].frames[0], frame) > STAY_METERS:
            stays.append(Stay([], reading, reading))
        stay = stays[-1]
        stay.frames.append(frame)
        stay.end = max(stay.end, reading)
        stay.fixes.add((frame.gps_utc, frame.latitude, frame.longitude))
    return stays


class _Legs:
    """Distances between stays and the time available to walk them."""

    def __init__(self, outing: Sequence[ClockFrame]) -> None:
        self._origin = frame_time(outing[0])
        self._times: list[float] = []
        self._shooting = [0.0]
        for frame in outing:
            seconds = self._seconds(frame_time(frame))
            self._times.append(max(seconds, self._times[-1]) if self._times else seconds)
        for first, second in pairwise(self._times):
            gap = second - first
            self._shooting.append(self._shooting[-1] + (gap if gap <= SHOOTING_GAP_SECONDS else 0))

    def _seconds(self, time: datetime) -> float:
        return (time - self._origin) / timedelta(seconds=1)

    def _shot_until(self, seconds: float) -> float:
        """Seconds spent shooting from the start of the outing to this moment."""
        index = bisect_right(self._times, seconds) - 1
        if index < 0:
            return 0
        if index == len(self._times) - 1:
            return self._shooting[-1]
        gap = self._times[index + 1] - self._times[index]
        return self._shooting[index] + (seconds - self._times[index] if gap <= SHOOTING_GAP_SECONDS else 0)

    def _leg(self, first: Stay, second: Stay) -> tuple[float, float]:
        meters = max(0, meters_between(first.frames[-1], second.frames[0]) - STAY_METERS)
        start, end = self._seconds(first.end), self._seconds(second.start)
        return meters, max(1, end - start - (self._shot_until(end) - self._shot_until(start)))

    def speed(self, first: Stay, second: Stay) -> float:
        meters, seconds = self._leg(first, second)
        return meters / seconds

    def on_foot(self, first: Stay, second: Stay) -> bool:
        meters, seconds = self._leg(first, second)
        return meters - FOOT_SPEED * seconds < MIN_METERS

    def cost(self, first: Stay, second: Stay) -> float:
        meters, seconds = self._leg(first, second)
        return min(MAX_LEG_COST, max(0, meters - WALK_SPEED * seconds) / DETOUR_METERS)


def _best_route(stays: Sequence[Stay], legs: _Legs) -> list[int]:
    """Indexes of the stays on the route that keeps the most support for the least cost."""
    best: list[float] = []
    previous: list[int | None] = []
    for index, stay in enumerate(stays):
        score, source = 0.0, None
        for earlier in range(max(0, index - MAX_SKIPPED - 1), index):
            candidate = best[earlier] - legs.cost(stays[earlier], stay)
            if candidate > score:
                score, source = candidate, earlier
        best.append(score + stay.weight)
        previous.append(source)
    route: list[int] = []
    step: int | None = max(range(len(stays)), key=best.__getitem__)
    while step is not None:
        route.append(step)
        step = previous[step]
    return route[::-1]


def _walks(route: Sequence[int], stays: Sequence[Stay], legs: _Legs) -> dict[int, int]:
    """Number the stretches of the route at foot speed. Stays on a short stretch are left out."""
    stretch, numbers = 0, {route[0]: 0}
    for first, second in pairwise(route):
        stretch += not legs.on_foot(stays[first], stays[second])
        numbers[second] = stretch
    sizes = Counter(numbers.values())
    return {index: number for index, number in numbers.items() if sizes[number] >= MIN_ROUTE_STAYS}


def _detached(index: int, trusted: Sequence[int], stays: Sequence[Stay]) -> bool:
    """Whether a trusted stay lies away from the trusted stays on both of its sides.

    It may be a real detour at walking pace or another wrong position.
    """
    position = trusted.index(index)
    if not 0 < position < len(trusted) - 1:
        return False
    first, stay, last = (stays[trusted[i]] for i in (position - 1, position, position + 1))
    return min(meters_between(first.frames[-1], stay.frames[0]),
               meters_between(stay.frames[-1], last.frames[0])) >= MIN_METERS


def _neighbor(before: int, index: int, after: int, trusted: Sequence[int], stays: Sequence[Stay]) -> ClockFrame:
    """The frame to borrow a position from: the nearer one in time, unless only that one is detached."""
    first, last = stays[before].frames[-1], stays[after].frames[0]
    detached = _detached(before, trusted, stays), _detached(after, trusted, stays)
    if detached[0] != detached[1]:
        return last if detached[0] else first
    frames = stays[index].frames
    earlier = frame_time(frames[0]) - frame_time(first) < frame_time(last) - frame_time(frames[-1])
    return first if earlier else last


def _off_route(route: Sequence[int], walks: dict[int, int], stays: Sequence[Stay]) -> dict[int, int]:
    """Stays the route leaves out within a walk, well away from the stays it goes between.

    Maps each one to its walk's number.
    """
    found: dict[int, int] = {}
    for before, after in pairwise(route):
        if before not in walks or walks[before] != walks.get(after):
            continue
        first, last = stays[before].frames[-1], stays[after].frames[0]
        least = max(MIN_METERS, meters_between(first, last))
        found.update((index, walks[before]) for index in range(before + 1, after)
                     if min(meters_between(first, stays[index].frames[0]),
                            meters_between(stays[index].frames[-1], last)) >= least)
    return found


def _repeats(missed: dict[int, int], walks: dict[int, int], stays: Sequence[Stay]) -> dict[int, ClockFrame]:
    """Stays on the route at a spot that the same walk already shows is wrong, with that spot's first frame.

    Another walk's wrong position is no evidence: the camera can really be there later.
    """
    found: dict[int, ClockFrame] = {}
    for index, walk in walks.items():
        for wrong, number in missed.items():
            spot = stays[wrong].frames[0]
            if number == walk and meters_between(spot, stays[index].frames[0]) <= REPEAT_METERS:
                found[index] = spot
                break
    return found


def _excursions(route: Sequence[int], walks: dict[int, int], stays: Sequence[Stay],
                legs: _Legs) -> Iterator[Excursion]:
    missed = _off_route(route, walks, stays)
    spots = _repeats(missed, walks, stays)
    trusted = [index for index in route if index not in spots]
    for index in sorted([*missed, *spots]):
        before = max((i for i in trusted if i < index), default=None)
        after = min((i for i in trusted if i > index), default=None)
        if before is None or after is None or before not in walks or walks[before] != walks.get(after):
            continue
        first, stay, last = stays[before], stays[index], stays[after]
        if min(meters_between(first.frames[-1], stay.frames[0]),
               meters_between(stay.frames[-1], last.frames[0])) >= MIN_METERS:
            yield Excursion(
                stay.frames, first.frames[-1], last.frames[0], _neighbor(before, index, after, trusted, stays),
                max(legs.speed(first, stay), legs.speed(stay, last)), spots.get(index),
            )


def find_excursions(outing: Sequence[ClockFrame]) -> Walks:
    """Positions that don't fit a walk, in shot order. Every frame needs usable coordinates."""
    stays = _stays(outing)
    if len(stays) < MIN_ROUTE_STAYS:
        return Walks([], set())
    legs = _Legs(outing)
    route = _best_route(stays, legs)
    walks = _walks(route, stays, legs)
    refs: set[Hashable] = set()
    for number in set(walks.values()):
        members = [index for index in walks if walks[index] == number]
        refs.update(frame.ref for stay in stays[min(members):max(members) + 1] for frame in stay.frames)
    return Walks(list(_excursions(route, walks, stays, legs)), refs)
