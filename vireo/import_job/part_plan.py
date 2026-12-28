"""How an import that does not fit on this computer divides into parts.

Pure planning over the card's files, their sizes and capture times. A part is
a run of consecutive units in shooting order. A unit is the smallest set of
files that must be imported together: a RAW and its JPEG, and any files that
would claim one name in one destination folder (two cameras' ``DSC_0001``
shot the same day), because only a single import can give them distinct
names. Parts end at the longest pause in shooting near the space limit, so a
burst is not cut in half when there is a better place to cut.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from import_job.siblings import _companion_key
from ingest import build_destination_path

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime
    from pathlib import Path

# A part may stop this far short of the space limit to end at a longer pause.
CUT_SEARCH_RATIO = 0.2


@dataclass(frozen=True)
class PartUnit:
    """Files that must land in the same part, and when they were taken."""

    paths: tuple[str, ...]
    size: int
    captured: datetime | None


@dataclass(frozen=True)
class ImportPart:
    """Which part of a split import one import job carries.

    ``card_files`` is how many photo files the card held when the import was
    planned; the files of other parts are expected leftovers, never files the
    user deselected.
    """

    number: int
    card_files: int


def build_units(
    sizes: Mapping[Path, int], timestamps: Mapping[Path, datetime | None], folder_template: str,
) -> list[PartUnit]:
    """Group files into units, in shooting order; undated units come last."""
    paths = list(sizes)
    parent = list(range(len(paths)))

    def root(index: int) -> int:
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    first_with: dict[tuple[str, ...], int] = {}
    for index, path in enumerate(paths):
        directory, stem = _companion_key(path)
        folder = build_destination_path(timestamps.get(path), folder_template, path)
        for key in (("card", directory, stem), ("landing", folder, stem)):
            parent[root(index)] = root(first_with.setdefault(key, index))
    groups: dict[int, list[Path]] = {}
    for index, path in enumerate(paths):
        groups.setdefault(root(index), []).append(path)
    units = []
    for members in groups.values():
        times = [taken for path in members if (taken := timestamps.get(path)) is not None]
        units.append(PartUnit(
            tuple(sorted(str(path) for path in members)),
            sum(sizes[path] for path in members),
            min(times) if times else None,
        ))
    return sorted(units, key=_shooting_order)


def _shooting_order(unit: PartUnit) -> tuple[bool, float, tuple[str, ...]]:
    taken = unit.captured
    return taken is None, taken.timestamp() if taken else 0.0, unit.paths


def _pause_before(units: Sequence[PartUnit], index: int) -> float:
    """Seconds between unit ``index`` and the one before it."""
    before, after = units[index - 1].captured, units[index].captured
    if before is None or after is None:
        # Undated files sort last, so the boundary with them splits no burst.
        return float("inf") if before is not after else 0.0
    return (after - before).total_seconds()


def next_part(units: Sequence[PartUnit], capacity: int) -> int:
    """How many leading ``units`` the next part takes; 0 when none fits."""
    total = 0
    totals = []
    for unit in units:
        total += unit.size
        if total > capacity:
            break
        totals.append(total)
    limit = len(totals)
    if limit in (0, len(units)):
        return limit
    earliest = totals[-1] * (1 - CUT_SEARCH_RATIO)
    cuts = [count for count in range(1, limit + 1) if totals[count - 1] >= earliest]
    return max(cuts, key=lambda count: (_pause_before(units, count), count))
