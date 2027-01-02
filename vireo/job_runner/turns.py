"""Taking turns: long jobs step aside for a NAS transfer or a job the user chose.

A job that works through independent items (species, thumbnails) takes a
``Turn``. Between items it remembers no photo path, so it can stop there for
as long as needed and read its remaining items again afterwards. Stopped like
that the job is *parked*: it holds nothing a transfer could invalidate, so a
transfer does not wait for it, and it does not continue until the transfer
ends.

Jobs that share a ``lane`` run one at a time, oldest first. ``run_next`` puts
one of the waiting jobs first; the running job steps aside after its current
item and continues when that job finishes.
"""

import time

from job_runner.work_control import JobCancelled, JobNotStarted

_LIVE = ("running", "pausing", "paused")
_POLL_SECONDS = 0.25


class StepAside(Exception):
    """Unwind the current item, then call ``Turn.step_aside`` and read it again."""


class JobTurns:
    """Owns the lanes and decides which job goes next.

    ``_holders`` and the turn fields of the job dicts (``parked``,
    ``yields_turn``, ``turn_lane``, ``run_next_rank``, ``can_run_next`` and
    ``waiting_on``) are guarded by the runner lock, which ``_pause_condition``
    is built on.
    """

    def __init__(self, pause_condition, jobs, control, workers):
        self._pause_condition = pause_condition
        self._jobs = jobs
        self._control = control
        self._workers = workers
        self._holders = {}  # lane -> id of the job whose turn it is
        self._ranks = 0

    def next_rank_locked(self):
        """A rank above every earlier ``run_next`` choice."""
        self._ranks += 1
        return self._ranks

    def start_yielding(self, job_id):
        """Mark a job outside every lane as one that steps aside for transfers."""
        with self._pause_condition:
            self._jobs[job_id]["yields_turn"] = True
            self._pause_condition.notify_all()

    def take(self, job_id, lane):
        """Park until it is this job's turn. False when cancelled or shutting down."""
        with self._pause_condition:
            job = self._jobs[job_id]
            self._release_lane_locked(job_id, lane)
            job.update(parked=True, yields_turn=True, turn_lane=lane)
            # A parked job no longer holds up a waiting transfer or its lane.
            self._pause_condition.notify_all()
            try:
                while True:
                    if job_id in self._control.cancelled or self._workers.shutting_down:
                        return False
                    if self._control.wait_if_paused(job_id, publish_paused=True):
                        return False
                    ahead = self._ahead_locked(job)
                    if not ahead:
                        if lane is not None:
                            self._holders[lane] = job_id
                        return True
                    job["waiting_on"] = [
                        {"id": j["id"], "type": j["type"], "status": j["status"]} for j in ahead
                    ]
                    job["can_run_next"] = lane is not None and not self._is_next_locked(job)
                    started = time.monotonic()
                    self._pause_condition.wait(timeout=_POLL_SECONDS)
                    self._control.note_idle_locked(job_id, time.monotonic() - started)
            finally:
                job.pop("waiting_on", None)
                job.update(parked=False, can_run_next=False)

    def finish(self, job_id, lane):
        """End the job's turn. What it does next may depend on photo paths again."""
        with self._pause_condition:
            self._release_lane_locked(job_id, lane)
            job = self._jobs.get(job_id)
            if job is not None:
                job.update(yields_turn=False, turn_lane=None, run_next_rank=0)
            self._pause_condition.notify_all()

    def should_step_aside(self, job_id):
        """Whether the job should park before it goes on. Never blocks."""
        with self._pause_condition:
            job = self._jobs.get(job_id)
            if job is None:
                return False
            return (
                self._control.is_pause_requested(job_id)
                or bool(self._transfers_locked(job))
                or any(j["run_next_rank"] > job["run_next_rank"] for j in self._waiting_locked(job))
            )

    def cancelled(self, job_id):
        """Whether cancellation was requested, without waiting on a pause."""
        return self._control.cancellation_requested(job_id)

    def run_next(self, job_id):
        """Put a job that waits in a lane first. False if it is not waiting in one."""
        with self._pause_condition:
            job = self._jobs.get(job_id)
            if job is None or not job.get("parked") or job.get("turn_lane") is None:
                return False
            if not self._is_next_locked(job):
                job["run_next_rank"] = self.next_rank_locked()
            job["can_run_next"] = False
            self._pause_condition.notify_all()
            return True

    def _release_lane_locked(self, job_id, lane):
        if self._holders.get(lane) == job_id:
            del self._holders[lane]

    def _transfers_locked(self, job):
        """Transfers that hold the library, or that only yielding jobs hold back."""
        return [
            j for j in self._jobs.values()
            if j is not job and j.get("status") in _LIVE
            and j.get("workspace_id") == job.get("workspace_id")
            and (j.get("exclusive_workspace") or j.get("wants_library"))
        ]

    def _waiting_locked(self, job):
        """The other jobs parked in this job's lane, without the paused ones."""
        if job.get("turn_lane") is None:
            return []
        return [
            j for j in self._jobs.values()
            if j is not job and j.get("parked") and j.get("status") == "running"
            and j.get("turn_lane") == job["turn_lane"]
        ]

    def _is_next_locked(self, job):
        """Whether the user's latest Run next choice in this lane is this job."""
        others = [j["run_next_rank"] for j in self._waiting_locked(job)]
        return job["run_next_rank"] > max(others, default=0)

    def _ahead_locked(self, job):
        """The jobs this one waits for; empty when it is its turn."""
        transfers = self._transfers_locked(job)
        if transfers or job["turn_lane"] is None:
            return transfers
        holder = self._jobs.get(self._holders.get(job["turn_lane"]))
        if holder is not None:
            return [holder]
        # The registry keeps registration order, so equal ranks go oldest first.
        waiting = self._waiting_locked(job)
        in_order = [j for j in self._jobs.values() if j is job or any(j is w for w in waiting)]
        first = max(in_order, key=lambda j: j["run_next_rank"])
        return [] if first is job else [first]


class Turn:
    """One job's turn, as a context manager around its loop over items.

    Inside it, ``step_aside`` is the only way to wait for a pause or a drive.
    ``JobRunner.is_cancelled`` also sleeps through a pause, but without
    parking the job, so a transfer would wait for it.
    """

    def __init__(self, turns, job_id, lane=None):
        self._turns = turns
        self._job_id = job_id
        self._lane = lane

    def __enter__(self):
        if self._lane is None:
            # Nothing to wait for: only a transfer can ask this job to stop.
            self._turns.start_yielding(self._job_id)
        elif not self._turns.take(self._job_id, self._lane):
            self._turns.finish(self._job_id, self._lane)
            raise JobNotStarted("Cancelled before it started")
        return self

    def __exit__(self, *exc):
        self._turns.finish(self._job_id, self._lane)

    def wanted(self):
        """Whether a pause, a transfer or a Run next job asks this one to stop."""
        return self._turns.should_step_aside(self._job_id)

    def cancelled(self):
        """Whether the job was cancelled. Never waits on a pause."""
        return self._turns.cancelled(self._job_id)

    def checkpoint(self):
        """Raise ``StepAside`` when wanted, or ``JobCancelled`` when cancelled."""
        if self.cancelled():
            raise JobCancelled("Job cancelled at a safe checkpoint")
        if self.wanted():
            raise StepAside()

    def step_aside(self):
        """Park until it is this job's turn again. Hold no photo path across this."""
        if not self._turns.take(self._job_id, self._lane):
            raise JobCancelled("Job cancelled at a safe checkpoint")
