"""Pause a photo job at the first unreachable source volume."""

import volume_reachability


class SourceOffline(Exception):
    """Retry the current photo or comparison outside any leases or writes."""


def _probe(root):
    # A busy NAS can miss the five-second interactive probe while still
    # serving photos. Give a background job longer before requiring Resume.
    return volume_reachability.probe_root(root, timeout=15)


class SourceVolumes:
    """Resolve each folder once per run and share bounded probes by volume.

    A successful probe is short-lived. A failed read needs a fresh answer
    immediately, since an unmount can turn every subsequent open into ENOENT.
    """

    def __init__(self, runner, job, checkpoint):
        self.runner = runner
        self.job = job
        self.checkpoint = checkpoint
        self.roots = {}
        self.gate = volume_reachability.VolumeReachability(probe=_probe)

    def check(self, folder, *, refresh=False):
        if not folder:
            return
        if folder not in self.roots:
            roots, conclusive = volume_reachability.mount_root_candidates_checked(folder)
            if not conclusive:
                raise SourceOffline(roots[0] if roots else folder)
            self.roots[folder] = roots
        roots = self.roots[folder]
        if refresh and roots:
            self.gate.clear()
        for root in roots:
            if not self.gate.root_reachable(root):
                raise SourceOffline(root)

    def pause(self, outage):
        """Park through the worker's normal checkpoint, then recheck on retry."""
        job_id = self.job["id"]
        reason = f"Vireo can’t reach {outage}. Reconnect the drive or network share, then choose Resume."
        self._reason(reason)
        try:
            if not (self.runner.pause_job(job_id, cause="source-offline")
                    or self.runner.pause_requested(job_id)
                    or self.runner.cancellation_requested(job_id)):
                raise RuntimeError(reason) from outage
            self.checkpoint()
            # Resume is the user's explicit "look again": drop any probe still
            # wedged on the old mount so the retry actually reads the share.
            volume_reachability.invalidate_caches()
        finally:
            self._reason(None)
            self.roots.clear()
            self.gate.clear()

    def _reason(self, message):
        progress = {**self.job["progress"], "pause_reason": message}
        self.runner.push_event(self.job["id"], "progress", progress)
