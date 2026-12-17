"""Phase-local timing for standalone scans and projections for unfinished work."""

from __future__ import annotations

import json
import logging
import sqlite3
from collections import deque
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict

log = logging.getLogger(__name__)

METADATA = "Extracting metadata"
INDEX = "Indexing photos"
COPIES = "Generating working copies"
THUMBS = "Generating thumbnails"

# Seconds per file needing metadata, in execution order. A first scan has
# no local baseline. Use a broad planning range, not a confidence interval:
# local 12 MP JPEGs measured ~0.02 s indexing and ~0.06 s thumbnailing,
# slower storage ~0.65 s indexing and up to ~0.41 s thumbnailing. Allow
# zero working copies (small JPEGs) through a preview pass for every file.
_INITIAL = ((0.02, 1.0), (0.0, 0.5), (0.03, 0.45))


def _history(db: Database) -> list[tuple[float, float, float]]:
    """Read only successful runs that recorded separate phase timings."""
    try:
        rows = db.job_history.scan_timings(db.active_workspace_id)
    except sqlite3.Error:
        log.warning("Scan timing history is unavailable", exc_info=True)
        return []
    samples = []
    for row in rows:
        try:
            timing = json.loads(row[0])
            values = tuple(float(timing[key]) for key in ("index", "copies", "thumbnails"))
        except (ValueError, TypeError, KeyError, OverflowError):
            continue
        # Bad history must never break a scan (including overflow when
        # multiplying an implausible duration by the new file count).
        if all(0 <= v < 86400 for v in values) and values[0] > 0:
            samples.append(values)
    return samples


class _Pace:
    """A rolling rate over recent batches, coalescing fast per-file callbacks."""

    def __init__(self) -> None:
        self.points: deque[tuple[float, int]] = deque(maxlen=12)
        self.total = 0
        self.last = -1
        self.advances = 0

    def rate(self, now: float, current: int, total: int) -> float:
        if total != self.total or current < self.last:
            self.points.clear()
            self.advances = 0
        if self.points and current == self.last:
            # A repeated count can be an ExifTool timeout. Don't keep
            # advertising the previous speed while a batch is being retried.
            return 0
        self.total, self.last = total, current
        if self.points:
            self.advances += 1
        if not self.points or now - self.points[-1][0] >= 1:
            self.points.append((now, current))
        start, count = self.points[0]
        if self.advances < 2 or now - start < 2 or current >= total:
            return 0
        return (current - count) / (now - start)


class ScanEta:
    """Observe one job on a monotonic clock with pauses already subtracted."""

    def __init__(self, db: Database, roots: int) -> None:
        self.samples = _history(db)
        self.roots = roots
        self.root = 0
        self.files = 0
        self.previous_files = 0
        self.phase = ""
        self.pace = _Pace()
        self.index_start: float | None = None
        self.index_end: float | None = None
        self.thumbnail_start: float | None = None
        self.backfill = False

    def begin_root(self, number: int) -> None:
        self.root = number
        self.previous_files += self.files
        self.files = 0
        self.index_start = self.index_end = None
        self.phase = ""

    def _remaining(self, seconds: float) -> tuple[int, int]:
        # Before the thumbnail pass the exact cache misses are unknown.
        # Use the observed cost per input (including cache hits and pairing).
        counts = (
            self.files if self.phase == METADATA else 0,
            self.files if self.phase in (METADATA, INDEX) else 0,
            self.previous_files + self.files,
        )
        if self.samples:
            estimates = [sum(n * t for n, t in zip(counts, sample, strict=True)) for sample in self.samples]
            low, high = min(estimates), max(estimates)
        else:
            low = sum(n * bounds[0] for n, bounds in zip(counts, _INITIAL, strict=True))
            high = sum(n * bounds[1] for n, bounds in zip(counts, _INITIAL, strict=True))
        return max(1, round(seconds + low)), max(1, round(seconds + high))

    def observe(self, phase: str, current: int, total: int, now: float) -> JsonDict:
        if phase != self.phase:
            self.phase = phase
            self.pace = _Pace()
            if phase == METADATA:
                self.files = total
            elif phase == THUMBS:
                self.thumbnail_start = now
        # These passes can pick up old missing copies or thumbnails.
        # A library backlog divided by just this scan's input would make
        # later scans of new files look far more expensive than they are.
        if phase in (COPIES, THUMBS) and total > self.previous_files + self.files:
            self.backfill = True
        if phase == METADATA and current == total:
            self.index_start = now
        if phase == INDEX and current == total and self.index_start is not None:
            self.index_end = now
        rate = self.pace.rate(now, current, total)
        fields: JsonDict = {"rate": rate, "scan_eta": None}
        if not rate or not total or current >= total:
            return fields
        seconds = (total - current) / rate
        estimate: JsonDict = {"phase": phase, "seconds": max(1, round(seconds))}
        if phase == THUMBS:
            estimate["overall"] = (estimate["seconds"], estimate["seconds"])
            estimate["final_phase"] = True
        elif self.root == self.roots and (self.files or self.previous_files):
            estimate["overall"] = self._remaining(seconds)
            estimate["history"] = len(self.samples)
        elif self.root < self.roots:
            estimate["more_roots"] = True
        fields["scan_eta"] = estimate
        return fields

    def timing(self, now: float) -> dict[str, float] | None:
        """Skip small scans dominated by startup and ambiguous multi-root totals."""
        if (self.roots != 1 or self.backfill or self.files < 20 or self.index_start is None
                or self.index_end is None or self.thumbnail_start is None):
            return None
        return {
            "index": (self.index_end - self.index_start) / self.files,
            "copies": (self.thumbnail_start - self.index_end) / self.files,
            "thumbnails": (now - self.thumbnail_start) / self.files,
        }
