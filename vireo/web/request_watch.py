"""Log requests that are still running long after they should have finished.

The ordinary request log is written when a request ends, so a request that
hangs leaves nothing to read until then. ``RequestWatch`` keeps the requests in
progress and a background thread logs any that has run past the next entry of
``REPORT_AFTER``: what was asked for, and where its thread is right now. Several
reports of one request show whether it is stuck in one place or moving slowly.

A streamed response is watched only until its view returns, so an open job or
log stream is never reported.
"""

from __future__ import annotations

import logging
import sys
import threading
import time
import traceback
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from job_runner.reservations import format_duration

if TYPE_CHECKING:
    from collections.abc import Callable

log = logging.getLogger(__name__)

# Seconds a request has run when it is reported, then every REPEAT_EVERY.
REPORT_AFTER = (60, 300, 1800)
REPEAT_EVERY = 3600
CHECK_EVERY = 15
STACK_FRAMES = 25

# Only the shape of a request is logged. Text can be a token, a note or a
# place, so it appears as a length unless it names a choice under one of these
# keys, which is what tells one slow query from another.
_CHOICE_KEYS = frozenset({
    "action", "field", "group", "kind", "mode", "op", "scope", "section", "sort", "species_preset",
})
_MAX_KEYS = 30
_MAX_ITEMS = 5
_MAX_DEPTH = 8


def describe_shape(value: object, key: str = "", depth: int = 0) -> str:
    """Summarize a request body: its keys, numbers and list lengths, without its text."""
    if isinstance(value, str):
        return value[:40] if key in _CHOICE_KEYS else f"<{len(value)} chars>"
    if value is None or isinstance(value, (bool, int, float)):
        return str(value)
    if depth >= _MAX_DEPTH:
        return "…"
    if isinstance(value, dict):
        parts = [f"{str(k)[:40]}: {describe_shape(v, str(k), depth + 1)}" for k, v in list(value.items())[:_MAX_KEYS]]
        return "{" + ", ".join(parts + ["…"] * (len(value) > _MAX_KEYS)) + "}"
    if isinstance(value, list):
        # Long lists hold IDs or names, where the length is what matters.
        if len(value) > _MAX_ITEMS:
            return f"[{len(value)} items]"
        return "[" + ", ".join(describe_shape(item, key, depth + 1) for item in value) + "]"
    return f"<{type(value).__name__}>"


@dataclass
class _Running:
    label: str
    shape: str
    request_id: str
    started: float
    thread: int = field(default_factory=threading.get_ident)
    reports: int = 0

    def next_report(self) -> float:
        if self.reports < len(REPORT_AFTER):
            return REPORT_AFTER[self.reports]
        return REPORT_AFTER[-1] + REPEAT_EVERY * (self.reports - len(REPORT_AFTER) + 1)


class RequestWatch:
    """The requests in progress in this process."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._running: dict[int, _Running] = {}
        self._next_key = 0
        self._thread: threading.Thread | None = None

    def begin(self, label: str, shape: str, request_id: str) -> int:
        """Record a request on the calling thread. Pass the result to ``end``."""
        entry = _Running(label, shape, request_id, self._clock())
        with self._lock:
            self._next_key += 1
            self._running[self._next_key] = entry
            return self._next_key

    def end(self, key: int) -> None:
        with self._lock:
            self._running.pop(key, None)

    def report(self) -> None:
        """Log every request that is due, each with its thread's current stack."""
        now = self._clock()
        due = []
        with self._lock:
            for entry in self._running.values():
                if now - entry.started >= entry.next_report():
                    # A late check reports once, not once per missed entry.
                    while now - entry.started >= entry.next_report():
                        entry.reports += 1
                    due.append(entry)
            # Read under the lock, so the thread cannot have moved on to
            # another request between the check and its stack.
            frames = sys._current_frames() if due else {}
            stacks = [traceback.format_stack(frames[e.thread], STACK_FRAMES) if e.thread in frames else []
                      for e in due]
        for entry, stack in zip(due, stacks, strict=True):
            log.warning("Request still running after %s: %s request_id=%s body=%s\n%s",
                        format_duration(now - entry.started), entry.label, entry.request_id, entry.shape,
                        "".join(stack) or "Its thread has exited.")

    def start(self) -> None:
        """Check for long requests on a daemon thread for the life of the process."""
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, name="request-watch", daemon=True)
            self._thread.start()

    def _run(self) -> None:
        while True:
            time.sleep(CHECK_EVERY)
            self.report()


# One table serves every app in the process, like ``search_lanes.SEARCH_LANES``.
REQUEST_WATCH = RequestWatch()
