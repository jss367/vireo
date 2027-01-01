"""Pause photo jobs on a disconnected volume and retry after it returns."""

import threading

import volume_reachability

_RECHECK_SECONDS = 30


class SourceOffline(Exception):
    """Retry the current photo or comparison outside any leases or writes."""


class SourceVolumes:
    """Resolve folders once per run, and share one bounded probe per volume.

    Only wrap repeatable reads. If a job holds a lock or batches catalog
    changes, let SourceOffline unwind to its safe checkpoint before parking.
    """

    def __init__(self, runner, job, checkpoint=None):
        self.runner = runner
        self.job = job
        self.checkpoint = checkpoint or (lambda: runner.is_cancelled(job["id"]))
        self.roots = {}
        self.gate = volume_reachability.photo_sources

    def check(self, folder, *, refresh=False):
        if not folder:
            return
        if folder not in self.roots:
            roots, conclusive = volume_reachability.mount_root_candidates_checked(folder)
            if not conclusive:
                raise SourceOffline(roots[0] if roots else folder)
            self.roots[folder] = roots
        for root in self.roots[folder]:
            if refresh:
                # ENOENT can mean an unmount even just after a good probe.
                self.gate.forget_success(root)
            if not self.gate.root_reachable(root):
                raise SourceOffline(root)

    def read(self, folder, operation, *args, local=False, errors=(OSError,),
             failed=None, before_pause=None, **kwargs):
        """Check before touching originals and recheck on a failed read.

        A local alternative gets the first try even during an outage. A
        reachable root preserves the operation's normal error or return value.
        Cancellation at a boolean checkpoint returns None.
        """
        def attempt():
            if not local:
                self.check(folder)
            try:
                result = operation(*args, **kwargs)
            except errors:
                self.check(folder, refresh=True)
                raise
            if failed and failed(result):
                self.check(folder, refresh=True)
            return result

        return self.retry(attempt, before_pause=before_pause)

    def retry(self, operation, *args, before_pause=None, **kwargs):
        """Repeat just the interrupted operation, after releasing its resources."""
        while True:
            try:
                return operation(*args, **kwargs)
            except SourceOffline as outage:
                if before_pause:
                    before_pause()
                if self.pause(outage):
                    return None

    def pause(self, outage):
        """Park at the worker's normal checkpoint. Return True on cancellation."""
        job_id = self.job["id"]
        root = str(outage)
        reason = f"Vireo can’t reach {root}. Work will continue when it reconnects. Choose Resume to check now."
        self._reason(reason)
        stopped = threading.Event()
        recovered = threading.Event()
        try:
            # A unique cause keeps a late probe from releasing a newer pause,
            # including another outage on this very same share.
            if not (self.runner.pause_job(job_id, cause=recovered)
                    or self.runner.pause_requested(job_id)
                    or self.runner.cancellation_requested(job_id)):
                raise RuntimeError(reason) from outage
            threading.Thread(
                target=self._watch, args=(root, reason, stopped, recovered), daemon=True, name="source-reconnect",
            ).start()
            if self.checkpoint():
                return True
            if not recovered.is_set():
                # Explicit Resume must also release timed-out probe registrations.
                # Automatic polls keep those caps and reuse the successful probe.
                volume_reachability.invalidate_caches()
            return False
        finally:
            stopped.set()
            self._clear_reason(reason)
            self.roots.clear()

    def _watch(self, root, reason, stopped, recovered):
        while not stopped.wait(_RECHECK_SECONDS):
            if self.gate.root_reachable(root):
                if not stopped.is_set():
                    recovered.set()
                    # A manual pause may still be holding this job.
                    self._clear_reason(reason)
                    self.runner.resume_job(self.job["id"], cause=recovered)
                return

    def _clear_reason(self, reason):
        if self.job.get("progress", {}).get("pause_reason") == reason:
            self._reason(None)

    def _reason(self, message):
        progress = {**self.job.get("progress", {}), "pause_reason": message}
        self.runner.push_event(self.job["id"], "progress", progress)
