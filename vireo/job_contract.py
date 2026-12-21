"""Stable progress and failure shapes shared by long-running workflows."""

import time


class ProgressInterval:
    """Keep slow items visible, coalescing fast callbacks between phase boundaries."""

    def __init__(self) -> None:
        self.last: float | None = None
        self.phase = ""

    def due(self, current: int, total: int, phase: str = "") -> bool:
        now = time.monotonic()
        finished = total > 0 and current >= total
        if self.last is not None and self.phase == phase and not finished and now - self.last < .25:
            return False
        self.phase, self.last = phase, now
        return True


def counted_items(items, phase, report):
    """Time a sized pass without queuing an event for every fast row.

    Report completed work just before the next item, including a baseline
    before the first item. An interrupted pass never publishes completion.
    """
    if report is None:
        yield from items
        return
    total = len(items)
    interval = ProgressInterval()
    for index, item in enumerate(items):
        if interval.due(index, total):
            report(progress_event(phase, index, total))
        yield item
    report(progress_event(phase, total, total))


def progress_event(phase, current, total, current_file="", **extra):
    """Describe completed work for the runner's shared ETA.

    Push a progress event before the first item, as work advances and at
    phase boundaries. Keep phase stable or supply eta_key when it contains
    changing detail. For a pass with its own denominator, use phase_label,
    phase_current and phase_total. Leave an unknown total at zero.
    """
    event = {
        "phase": phase,
        "current": current,
        "total": total,
        "current_file": current_file,
    }
    event.update(extra)
    return event


def failure_event(error, *, phase=None, retryable=False):
    return {
        "message": str(error),
        "phase": phase,
        "retryable": bool(retryable),
    }
