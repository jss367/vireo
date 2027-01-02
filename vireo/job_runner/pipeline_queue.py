"""Jobs waiting for a successful prerequisite, user release, or a Process slot."""

import time

from job_runner.outcome import error_total
from job_summaries import describe_result
from job_type_names import job_type_name

# Maximum number of pipeline jobs allowed to run concurrently. Bumped
# to 2 in Step 6 of the concurrency rollout (Steps 1-3 added the
# ModelCache + GPU/regroup locks that make this safe; Steps 4-5 added
# the queue + UI). The cap is intentionally low: the gains from
# overlapping two pipelines come from one's GPU phase running while
# another's I/O / CPU phases progress. A third pipeline would mostly
# queue at the GPU lock without adding throughput.
# See docs/plans/2026-05-26-pipeline-concurrency-design.md.
SLOT_CAP = 2

_PROMOTION_RETRY_DELAY_SECS = 0.1


def prerequisite_problem(job):
    """Only a clean completion can release work chosen by the user."""
    if job["status"] in ("running", "queued", "paused", "pausing"):
        return ""
    if job["status"] != "completed":
        return "The required job was canceled or failed."
    result = job.get("result")
    result = result if isinstance(result, dict) else {}
    if (job.get("error_count") or error_total(job) or job.get("coverage_incomplete")
            or result.get("ok") is False or result.get("interrupted")
            or describe_result(job["type"], result, job.get("config")).get("coverage_incomplete")):
        return "The required job finished with problems. Check its results in History."
    return ""


class JobQueue:
    """Owns queued work, admissions and the retry flag.

    ``queued``, ``admissions`` and ``retry_scheduled`` are guarded by the
    runner lock; every ``*_locked`` method must be called with it held.
    The runner moves a context out of here and into its job registry when
    it promotes one; this class only decides which context goes next.
    """

    def __init__(self, lock, jobs, workers, promote):
        self._lock = lock
        self._jobs = jobs
        self._workers = workers
        self._promote = promote
        # Ordinary jobs retain their live registration for singleton and
        # path checks. Pipelines register only once they have a slot.
        # The work_fn closure can't be persisted
        # cross-process, so a process restart will see queued rows in
        # job_history without a matching entry here; the startup sweep
        # promotes such rows to 'failed'.
        self.queued = {}  # job_id -> dict(work_fn, config, ...)
        self.admissions = {}  # workspace -> enqueues persisting outside the lock
        self.retry_scheduled = False

    def admit_locked(self, workspace_id):
        """Count an enqueue whose queued row is about to be persisted."""
        self.admissions[workspace_id] = self.admissions.get(workspace_id, 0) + 1

    def release_admission(self, workspace_id):
        """Stop counting an enqueue once its context is published (or failed)."""
        with self._lock:
            self.admissions[workspace_id] -= 1
            if not self.admissions[workspace_id]:
                del self.admissions[workspace_id]

    def add_locked(self, job_id, ctx):
        """Publish a queued job's context."""
        self.queued[job_id] = ctx

    def remove_locked(self, job_id):
        """Remove a promoted job's context (KeyError if absent)."""
        del self.queued[job_id]

    def discard_locked(self, job_id):
        """Remove ``job_id``'s context if it is still here."""
        self.queued.pop(job_id, None)

    def is_current_locked(self, job_id, ctx):
        """Whether ``ctx`` is still the published context for ``job_id``."""
        return self.queued.get(job_id) is ctx

    def unclaim_locked(self, job_id, ctx):
        """Clear ``ctx``'s promoting mark; False if ``ctx`` is no longer queued."""
        if self.queued.get(job_id) is not ctx:
            return False
        ctx.pop("_promoting", None)
        return True

    def pipeline_count_locked(self, workspace_id):
        """Only queued pipelines are absent from the normal reservation list."""
        return sum(1 for ctx in self.queued.values()
                   if "job" not in ctx and ctx.get("workspace_id") == workspace_id)

    def order_locked(self):
        """Ids of the queued pipelines, the next to start first.

        The latest Run next choice goes first, then the oldest run.
        """
        return sorted((k for k, ctx in self.queued.items() if "job" not in ctx), key=lambda job_id: (
            bool(self.queued[job_id].get("queue_gate")),
            -self.queued[job_id].get("_run_next_rank", 0), self.queued[job_id]["started_at"],
        ))

    def run_next_locked(self, job_id, rank):
        """Put a queued pipeline first; False if it is no longer queued."""
        if job_id not in self.queued or self.queued[job_id].get("queue_gate") or "job" in self.queued[job_id]:
            return False
        self.queued[job_id]["_run_next_rank"] = rank
        return True

    def claim_locked(self):
        """Claim one eligible job. Only pipelines count toward the Process cap.

        Returns ``(job_id, ctx)``, or None when shutting down, no slot is
        free, or nothing is waiting. Must be called with self._lock held.
        """
        if self._workers.shutting_down:
            return None
        for job_id, ctx in self.queued.items():
            if "job" in ctx and not ctx.get("_promoting") and not ctx["job"].get("queue_gate"):
                ctx["_promoting"] = True
                return job_id, ctx
        active = sum(
            1 for j in self._jobs.values()
            if (
                j["type"] == "pipeline"
                and j["status"] in ("running", "pausing", "paused")
            )
        )
        if active >= SLOT_CAP:
            return None
        promoting = sum(
            1 for ctx in self.queued.values()
            if ctx.get("_promoting") and "job" not in ctx
        )
        if active + promoting >= SLOT_CAP:
            return None
        job_id = next(
            (i for i in self.order_locked()
             if not self.queued[i].get("_promoting") and not self.queued[i].get("queue_gate")), None,
        )
        if job_id is None:
            return None
        ctx = self.queued[job_id]
        ctx["_promoting"] = True
        return job_id, ctx

    def change_locked(self, job_id, after, workspace_id):
        """Change a pending dependency atomically with promotion and completion."""
        ctx = self.queued.get(job_id)
        if not ctx or ctx.get("_promoting") or ctx.get("workspace_id") not in (workspace_id, None):
            raise ValueError("This job is no longer waiting in this library.")
        job = ctx.get("job", ctx)
        if job.get("origin") == "system" or job.get("parent_job_id"):
            raise ValueError("Vireo manages the timing of this job.")
        if after is None:
            job.pop("queue_gate", None)
        elif after == "hold":
            job["queue_gate"] = {"after": None}
        else:
            parent = self._jobs.get(after) or self.queued.get(after)
            if not parent or parent.get("workspace_id") not in (workspace_id, None) or parent.get("ephemeral"):
                raise ValueError("Choose a job in this library.")
            self._check_chain_locked(job_id, after)
            if parent.get("status") in ("completed", "cancelled", "failed"):
                if problem := prerequisite_problem(parent):
                    raise ValueError(problem)
                job.pop("queue_gate", None)
            else:
                name = (parent.get("config") or {}).get("collection_name") or job_type_name(parent.get("type", "pipeline"))
                job["queue_gate"] = {"after": after, "label": name + " · " + parent["started_at"][:19].replace("T", " ")}

    def _check_chain_locked(self, job_id, after):
        seen = {job_id}
        while after:
            if after in seen:
                raise ValueError("These jobs would wait for each other. Choose another job.")
            seen.add(after)
            parent = self._jobs.get(after) or self.queued.get(after) or {}
            if parent.get("workspace_transfer_batch") or parent.get("wants_library"):
                raise ValueError("This transfer may need the queued job to finish first.")
            after = (parent.get("queue_gate") or {}).get("after")

    def finished_locked(self, parent):
        """Return how many jobs became eligible, including siblings."""
        ready = 0
        problem = None
        for ctx in self.queued.values():
            job = ctx.get("job", ctx)
            gate = job.get("queue_gate")
            if gate and gate["after"] == parent["id"]:
                if problem is None:
                    problem = prerequisite_problem(parent)
                if problem:
                    job["queue_gate"] = {**gate, "blocked": problem}
                else:
                    job.pop("queue_gate")
                    ready += 1
        return ready

    def schedule_retry_locked(self):
        """Retry queue promotion after a transient DB failure.

        Must be called with self._lock held.
        """
        if self.retry_scheduled or self._workers.shutting_down:
            return
        self.retry_scheduled = True

        def retry():
            time.sleep(_PROMOTION_RETRY_DELAY_SECS)
            with self._lock:
                self.retry_scheduled = False
                if self._workers.shutting_down:
                    return
            self._promote()

        self._workers.start_promotion_retry_locked(retry)
