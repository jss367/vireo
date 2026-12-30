"""Watch free disk space while a job writes, warn when it runs low, and pause.

Other programs can fill the disk hours after a job checked it. A Process run
that meets a full disk loses its later stages, and a split import that was
waiting for it stops too. ``DiskSpaceWatch`` checks the disks a job writes to
every second. Below ``RESERVED_FREE_BYTES`` it publishes ``space_warning`` on
the job's progress. Below ``pause_floor`` it also pauses a job that supports
it, publishes ``pause_reason``, and resumes the job once the space is back.

Each disk is judged against its own size, and a run continues only when all of
them have recovered. A pause somebody else asked for is never resumed here, also
when it was asked for during a pause for space. When the user resumes a
run this watch paused, the watch leaves it running until space has recovered.
"""

from __future__ import annotations

import logging
import os
import shutil
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from local_processing import GIB, RESERVED_FREE_BYTES, format_bytes

if TYPE_CHECKING:
    from collections.abc import Iterable
    from types import TracebackType

log = logging.getLogger(__name__)

POLL_SECONDS = 1.0
# Leaves the catalog room to commit what is in flight while the workers park.
PAUSE_FLOOR_BYTES = 2 * GIB
PAUSE_CAUSE = "disk space"
# Space must recover to this multiple of the floor before a run continues, so
# a disk hovering at the floor does not pause and resume the run repeatedly.
RESUME_FACTOR = 2


@dataclass(frozen=True)
class DiskReading:
    """The free space on the disk that holds ``path``."""

    path: str
    free: int
    total: int

    @property
    def pause_floor(self) -> int:
        """Free space below which a run pauses: 2 GB, or 2% of a small disk."""
        return min(PAUSE_FLOOR_BYTES, self.total // 50)

    @property
    def resume_mark(self) -> int:
        """Free space at which a run this watch paused continues."""
        return self.pause_floor * RESUME_FACTOR

    @property
    def warning_mark(self) -> int:
        """Free space below which a running job warns: 10 GB, or 5% of a small disk."""
        return min(RESERVED_FREE_BYTES, self.total // 20)


def read_disks(paths: Iterable[str]) -> list[DiskReading]:
    """The free space behind each path whose disk can be read."""
    readings = []
    for path in paths:
        try:
            usage = shutil.disk_usage(path)
        except OSError:
            continue
        readings.append(DiskReading(path, usage.free, usage.total))
    return readings


def tightest_disk(readings: Iterable[DiskReading]) -> DiskReading | None:
    """The disk closest to its own warning mark, or None without readings."""
    return min(readings, key=lambda reading: reading.free / max(reading.warning_mark, 1), default=None)


def space_warning(reading: DiskReading | None, *, pauses: bool = False) -> str | None:
    """What to tell the user about a disk running low, or None when it is not."""
    if reading is None or reading.free >= reading.warning_mark:
        return None
    consequence = (
        f"This run pauses by itself below {format_bytes(reading.pause_floor)}."
        if pauses else "This job can fail if the disk fills up."
    )
    return (
        f"Low disk space: {format_bytes(reading.free)} free on the disk that holds "
        f"{reading.path}. {consequence} Free some space to be safe."
    )


def existing_folder(path: str) -> str:
    """The nearest folder at or above ``path`` that exists, so its disk can be read."""
    path = os.path.abspath(path)
    while not os.path.isdir(path) and os.path.dirname(path) != path:
        path = os.path.dirname(path)
    return path


class DiskSpaceWatch:
    """Watch the disks behind ``paths`` for one job, as a context manager.

    ``pauses`` says whether the watch may pause the job. The watch is not one
    of the job's workers, so it never waits at a pause checkpoint itself.
    """

    def __init__(self, runner: Any, job: dict[str, Any], paths: Iterable[str], *, pauses: bool) -> None:
        self._runner = runner
        self._job = job
        self._paths = sorted({existing_folder(path) for path in paths})
        self._pauses = pauses and bool(job.get("pausable"))
        self._stop = threading.Event()
        # Orders each check against ``__exit__``: a pause requested after the
        # job's last check would leave it paused with nothing to resume it.
        self._lock = threading.Lock()
        self._holding = False
        self._overridden = False
        self._published: dict[str, str | None] = {"pause_reason": None, "space_warning": None}

    def __enter__(self) -> DiskSpaceWatch:
        threading.Thread(target=self._run, name="disk-space-watch", daemon=True).start()
        return self

    def __exit__(
        self, _type: type[BaseException] | None, _error: BaseException | None, _traceback: TracebackType | None,
    ) -> None:
        self._stop.set()
        with self._lock:
            if self._holding:
                self._release()
            self._publish("space_warning", None)

    def _run(self) -> None:
        while not self._stop.is_set():
            self.check()
            self._stop.wait(POLL_SECONDS)

    def check(self) -> None:
        """Read the disks once and warn, pause or resume as they require."""
        readings = read_disks(self._paths)
        if not readings:
            return
        fullest = min(readings, key=lambda reading: reading.free / max(reading.pause_floor, 1))
        # A disk that cannot be read has not been seen to recover.
        recovered = len(readings) == len(self._paths) and fullest.free >= fullest.resume_mark
        with self._lock:
            if self._stop.is_set():
                return
            if self._holding:
                self._keep_or_release(fullest, recovered)
            elif recovered:
                self._overridden = False
            elif fullest.free < fullest.pause_floor and self._pauses and not self._overridden:
                self._pause(fullest)
            self._publish("space_warning", None if self._holding else space_warning(
                tightest_disk(readings), pauses=self._pauses and not self._overridden))

    def _pause(self, reading: DiskReading) -> None:
        # Refused while another pause is pending or the job is past the point
        # where it can stop. The next check asks again.
        if not self._runner.pause_job(self._job["id"], cause=PAUSE_CAUSE):
            return
        self._holding = True
        log.warning("Paused job %s: %s free on the disk that holds %s",
                    self._job["id"], format_bytes(reading.free), reading.path)
        self._explain(reading)

    def _keep_or_release(self, reading: DiskReading, recovered: bool) -> None:
        if not self._runner.pause_requested(self._job["id"]):
            # The user resumed or cancelled the run.
            self._holding = False
            self._overridden = True
            self._publish("pause_reason", None)
        elif recovered:
            log.info("Disk space is back for job %s: %s free", self._job["id"], format_bytes(reading.free))
            self._release()
        else:
            self._explain(reading)

    def _release(self) -> None:
        self._runner.resume_job(self._job["id"], cause=PAUSE_CAUSE)
        self._holding = False
        self._publish("pause_reason", None)

    def _explain(self, reading: DiskReading) -> None:
        self._publish("pause_reason", (
            f"Paused: only {format_bytes(reading.free)} free on the disk that holds {reading.path}. "
            f"The run continues by itself once {format_bytes(reading.resume_mark)} is free. "
            "Resume it yourself to continue anyway."
        ))

    def _publish(self, field: str, message: str | None) -> None:
        if self._published[field] == message:
            return
        progress = dict(self._job.get("progress") or {})
        if progress.get(field) not in (None, self._published[field]):
            # The job put its own reason there, and clears it itself.
            self._published[field] = None
            return
        self._published[field] = message
        # Some listeners replace a job's progress with each event, so send all of it.
        self._runner.push_event(self._job["id"], "progress", {**progress, field: message})
