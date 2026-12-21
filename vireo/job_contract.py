"""Stable progress and failure shapes shared by long-running workflows."""

import time


def counted_items(items, phase, report):
    """Time a sized pass without queuing an event for every fast row.

    Report completed work just before the next item, including a baseline
    before the first item. An interrupted pass never publishes completion.
    """
    if report is None:
        yield from items
        return
    total = len(items)
    last = None
    for index, item in enumerate(items):
        now = time.monotonic()
        if last is None or now - last >= .25:
            report(progress_event(phase, index, total))
            last = now
        yield item
    report(progress_event(phase, total, total))


def progress_event(phase, current, total, current_file="", **extra):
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
