"""Photo pairs for Camera Clocks. Context never participates in a repair.

A camera can carry a setting across a trip. Follow the recorded offset back
to its previous change, and show the edge of the actual selection separately.
Only a body serial and shutter counts let us follow it across folders.
"""

from __future__ import annotations

from bisect import bisect_right
from collections import Counter, defaultdict
from collections.abc import Hashable
from datetime import timedelta
from itertools import pairwise
from typing import TYPE_CHECKING

from camera_clock import ClockFrame, find_jumps, format_offset, shot_sequences

if TYPE_CHECKING:
    from services.service_types import JsonDict


class _History:
    """One body's shutter order and the runs of identical camera settings."""

    def __init__(self, frames: list[ClockFrame], zones: dict[Hashable, tuple[str, int]]) -> None:
        self.zones = zones
        self.frames = sorted(frames, key=lambda f: (f.shutter_count or 0, f.filename))
        self.positions = {f.ref: i for i, f in enumerate(self.frames)}
        changes = [i for i, (a, b) in enumerate(pairwise(self.frames), 1)
                   if a.offset_minutes != b.offset_minutes]
        self.starts = [0, *changes, len(self.frames)]
        self.names: dict[int, str | None] = {}

    def recorded_zone(self, frame: ClockFrame) -> str | None:
        """Name a setting only when matching GPS evidence agrees within this run."""
        if frame.offset_minutes is None or not self.zones:
            return None
        local = self.zones.get(frame.ref)
        if frame.ref not in self.positions:
            return local[0] if local and local[1] == frame.offset_minutes else None
        run = bisect_right(self.starts, self.positions[frame.ref]) - 1
        if run not in self.names:
            names = set()
            for i in range(self.starts[run], self.starts[run + 1]):
                gps = self.zones.get(self.frames[i].ref)
                if gps and gps[1] == frame.offset_minutes:
                    names.add(gps[0])
            self.names[run] = next(iter(names)) if len(names) == 1 else None
        name = self.names[run]
        if local and local[0] == name and local[1] != frame.offset_minutes:
            return None  # Same place, but on the other side of a seasonal change.
        return name

    def context(self, frame: ClockFrame, direction: int) -> list[tuple[str, ClockFrame, ClockFrame]]:
        """The adjacent photo and, if the setting continued, its other boundary."""
        pos = self.positions.get(frame.ref)
        if pos is None or not 0 <= pos + direction < len(self.frames):
            return []
        first = direction < 0
        edge = pos if first else pos + 1
        run = bisect_right(self.starts, pos) - 1
        switch = self.starts[run if first else run + 1]
        pairs = []
        for index, kind in [(edge, "start" if first else "end"), (switch, "previous" if first else "next")]:
            if not 0 < index < len(self.frames):
                continue
            before, after = self.frames[index - 1], self.frames[index]
            if before.shutter_count == after.shutter_count:
                continue
            if index != edge and (before.offset_minutes is None or after.offset_minutes is None):
                continue
            pairs.append((kind, before, after))
            if index == switch:
                break
        return pairs


def _photo(frame: ClockFrame, history: _History, folders: dict[Hashable, str],
           step: JsonDict | None) -> JsonDict:
    gps = history.zones.get(frame.ref)
    after = None
    if step:
        shifted = frame.captured + timedelta(minutes=step["shift_minutes"])
        after = {"captured": shifted.isoformat(timespec="seconds"),
                 "offset": step["target_offset"] or format_offset(frame.offset_minutes)}
    return {
        "proposed": after,
        "id": frame.ref, "filename": frame.filename, "folder": folders[frame.ref],
        "captured": frame.captured.isoformat(timespec="seconds"),
        "offset": format_offset(frame.offset_minutes), "zone": history.recorded_zone(frame),
        "gps_zone": gps[0] if gps else None, "gps_offset": format_offset(gps[1]) if gps else None,
    }


def _pairs(frames: list[ClockFrame], history: _History, changed: set[Hashable]
           ) -> list[tuple[str, ClockFrame, ClockFrame]]:
    """One row per break, even when a zone switch also turned the clock back."""
    pairs = []
    for sequence in shot_sequences(frames):
        jumps = {jump.after.ref for jump in find_jumps(sequence)}
        for before, after in pairwise(sequence):
            if after.ref in jumps:
                kind = "jump"
            elif None not in (before.offset_minutes, after.offset_minutes) and before.offset_minutes != after.offset_minutes:
                kind = "switch"
            elif (before.ref in changed) != (after.ref in changed):
                kind = "start" if after.ref in changed else "end"
            else:
                continue
            pairs.append((kind, before, after))
    counted = [f for f in frames if f.ref in history.positions]
    if counted:
        for edge, direction in [(min(counted, key=lambda f: history.positions[f.ref]), -1),
                                (max(counted, key=lambda f: history.positions[f.ref]), 1)]:
            if edge.ref in changed:
                pairs.extend(history.context(edge, direction))
    return pairs


def add_clock_reviews(findings: list[JsonDict], groups: dict[tuple[int, str | None], list[ClockFrame]],
                      folder_paths: dict[int, str], identified: set[str], zones: dict[Hashable, tuple[str, int]]) -> None:
    """Use only the photos already in the audit, indexing one affected body at a time."""
    by_camera: dict[str | None, list[JsonDict]] = defaultdict(list)
    for finding in findings:
        by_camera[finding["camera"]].append(finding)
    shoots: dict[str | None, list[int]] = defaultdict(list)
    for folder_id, camera in groups:
        if camera in by_camera:
            shoots[camera].append(folder_id)
    for camera, problems in by_camera.items():
        folders = {f.ref: folder_paths[fid] for fid in shoots[camera] for f in groups[fid, camera]}
        counted = []
        if camera in identified:
            counted = [f for fid in shoots[camera] for f in groups[fid, camera]
                       if f.shutter_count is not None and f.shutter_count > 0]
        history = _History(counted, zones)
        for finding in problems:
            frames = groups[finding["folder_id"], camera]
            steps = _review_steps(finding, frames, history)
            day_option = any(fix.get("same_day") for fix in finding["fixes"])
            finding["breaks"] = [
                {"kind": f"place_{kind}" if day_option and kind in ("start", "end") else kind,
                 "before": _photo(a, history, folders, steps.get(a.ref)),
                 "after": _photo(b, history, folders, steps.get(b.ref)),
                 "order": "shutter count" if a.shutter_count is not None else "file number"}
                for kind, a, b in _pairs(frames, history, set(steps))
            ]


def _review_steps(finding: JsonDict, frames: list[ClockFrame],
                  history: _History) -> dict[Hashable, JsonDict | None]:
    """Show a corrected time on a photo only when there is a single plan for it."""
    by_id = {f.ref: f for f in frames}
    steps: dict[Hashable, JsonDict | None] = {}
    options = Counter(fix["group"] for fix in finding["fixes"])
    for fix in finding["fixes"]:
        for step in [fix, *fix.get("dependent_fixes", [])]:
            names = set()
            for pid in step["refs"]:
                # Keep the pairs at the edges of the mapped visit even when
                # the reviewer can also choose the surrounding photos.
                if not fix.get("same_day"):
                    steps[pid] = step if options[fix["group"]] == 1 else None
                names.add(history.recorded_zone(by_id[pid]))
            step["recorded_zone"] = next(iter(names)) if len(names) == 1 else None
    return steps
