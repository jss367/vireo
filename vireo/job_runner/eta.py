"""Rolling, pause-adjusted estimates shared by job streams and scan workers."""

from collections import deque
from math import isfinite
from statistics import median, quantiles


class RollingRate:
    """A rolling rate over recent batches, coalescing fast per-file callbacks."""

    def __init__(self) -> None:
        self.points: deque[tuple[float, int]] = deque(maxlen=12)
        self.total = 0
        self.last = -1
        self.advances = 0

    def rate(self, now: float, current: int, total: int, *, min_advances: int = 2) -> float:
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
        if self.advances < min_advances or now - start < 2 or current >= total:
            return 0
        return (current - count) / (now - start)

    def forecast(self, now: float, current: int, total: int) -> dict | None:
        """A planning range, not a confidence interval.

        Start wide after one timed batch. Count independent time buckets,
        not callbacks (a single batch can report hundreds of files). Keep
        the range wide if the two halves of the window disagree, e.g. after
        switching from cached results to decoding originals.
        """
        rate = self.rate(now, current, total, min_advances=1)
        if not rate:
            return None
        seconds = (total - current) / rate
        intervals = len(self.points) - 1
        spread = 1 / max(1, intervals)
        if intervals >= 2:
            start, first = self.points[0]
            mid, middle = self.points[intervals // 2]
            early = (mid - start) / (middle - first)
            late = (now - mid) / (current - middle)
            spread = max(spread, abs(late - early) / (late + early))
        estimate = {"seconds": max(1, round(seconds))}
        if spread > 0.15:
            factor = 1 + 2 * spread
            estimate["range"] = (max(1, round(seconds / factor)), max(1, round(seconds * factor)))
        return estimate


# Later stages run serially. These are the per-photo planning costs from
# pipeline_plan._process_time_hint and the subject feature benchmark, used
# for a step this catalog has no timing for.
_PROCESS_COST = {
    "previews": 0.23, "detect": 0.40, "classify": 0.65,
    "extract_masks": 4.53, "eye_keypoints": 0.11, "regroup": 9 / 2549,
}
# Steps whose time grows with the photos in the run. Every other step counts
# something else (suggested edits, iNaturalist requests) or nothing at all, so
# its history is the time of the whole step and is never multiplied by photos.
PER_PHOTO_STEPS = frozenset({"previews", "detect", "classify", "extract_masks", "eye_keypoints", "archive"})


def cost_range(samples):
    """The usual ``(low, high)`` of past timings: the middle half of them.

    Never narrower than 20% below to 25% above the median, because a few
    similar runs do not prove that the next one will match them.
    """
    middle = median(samples)
    if len(samples) == 1:
        return (middle / 1.7, middle * 1.7)
    low, _, high = quantiles(samples, n=4, method="inclusive")
    return (min(low, middle * 0.8), max(high, middle * 1.25))


def _redone_share(name, stages):
    """The share of photos whose ``name`` result this run is known to need.

    A photo detected again needs classifying again, and a mask if it shows an
    animal. A new mask needs its eyes located again. Work the upstream stage
    reused says nothing about the later stage, which may be cached or owed.
    """
    masks = stages.get("extract_masks") or {}
    if name == "eye_keypoints" and masks.get("count"):
        return min(1.0, masks.get("rebuilt", 0) / masks["count"])
    detect = stages.get("detect") or {}
    if not detect.get("count"):
        return 0.0
    redone = detect.get("rebuilt", 0)
    if name in ("extract_masks", "eye_keypoints"):
        redone = min(redone, detect.get("with_animal", redone))
    return min(1.0, redone / detect["count"])


def _step_range(step, stages, total, costs):
    """``(low, high)`` seconds for one step that has not started."""
    name = step["id"].split(":")[0]
    known = costs.get(step["id"])
    if known and name not in PER_PHOTO_STEPS:
        return known
    default = _PROCESS_COST.get(name, 0)
    low, high = known or (default / 1.7, default * 1.7)
    # The current selection is a proxy until the step reports its own queue.
    units = (step.get("progress") or {}).get("total") or total
    return (units * low * _redone_share(name, stages), units * high)


def _process_range(job, step_id, stages, current, total, costs):
    """Bound the remaining serial work, never extrapolate a weighted percent.

    ``current`` is the running stage's own ``(low, high)``. The low end adds
    only the later work this run is known to need; the high end assumes no
    later result is cached.

    Scan, thumbnails and model loading overlap. Wait for the first serial
    stage rather than summing those workers' wall times. A classifier row
    counts one model, whereas its stage counts all models together.
    """
    if step_id.split(":")[0] not in _PROCESS_COST:
        return None
    low, high = current
    found = False
    config = job.get("config") or {}
    for step in job.get("steps", []):
        if step["id"] == step_id:
            found = True
            continue
        if not found or step["status"] not in ("pending", "running"):
            continue
        name = step["id"].split(":")[0]
        if name == "eye_keypoints" and config.get("skip_eye_keypoints"):
            continue
        if name == "misses" and config.get("miss_enabled") is False:
            continue
        stage = stages.get(name) or {}
        if stage.get("status") in ("skipped", "completed", "failed"):
            continue
        if name == "archive" and step["id"] not in costs:
            # A remote transfer can dominate the remaining processing.
            return None
        step_low, step_high = _step_range(step, stages, total, costs)
        low += step_low
        high += step_high
    return (round(low), round(high)) if found else None


class JobEta:
    """One live job, owned by EventStreams under the runner lock."""

    def __init__(self, costs=None):
        self.costs = costs or {}
        self.rates = {}

    def _measure(self, channel, phase, now, current, total):
        # Keep a separate window for each concurrent pipeline worker.
        # For ordinary jobs there is only one window, even if phase
        # strings contain filenames or other unbounded detail.
        if not (all(isinstance(n, (int, float)) and isfinite(n) for n in (current, total))
                and 0 <= current < total):
            self.rates.pop(channel, None)
            return None
        if channel not in self.rates or self.rates[channel][0] != phase:
            self.rates[channel] = phase, RollingRate()
        return self.rates[channel][1].forecast(now, current, total)

    def estimate(self, job, data, now):
        kind = job.get("type")
        if job.get("status") != "running" or data.get("pause_reason"):
            return None
        # Card imports own their batch-aware estimates. Catalog rows,
        # retry checks and videos share the job type but use plain counts.
        if kind in ("scan", "metadata-repair") or (kind == "import" and data.get("eta_state")):
            return None
        now -= job.get("paused_seconds", 0)
        if kind == "pipeline":
            return self._pipeline(job, data, now)
        if kind == "download-model" and data.get("unit") != "bytes":
            self.rates.clear()
            return None
        if data.get("phase_current") is not None:
            current, total = data["phase_current"], data.get("phase_total")
            phase = data.get("phase_label") or data.get("phase")
        elif data.get("bytes_total") and data.get("bytes_current") is not None:
            current, total = data["bytes_current"], data["bytes_total"]
            phase = ("bytes", data.get("phase"))
        elif kind == "import-in-place":
            # Indexing a single source uses a local denominator. The
            # top-level count also includes sources still awaiting metadata.
            current, total = data.get("source_current"), data.get("source_total")
            phase = data.get("phase")
        else:
            current, total = data.get("current"), data.get("total")
            phase = data.get("phase")
        step_id = None
        if job.get("steps") and kind not in ("import-in-place", "import"):
            running = [s for s in job["steps"] if s.get("status") == "running"]
            if len(running) != 1:
                self.rates.clear()
                return None
            step = running[0]
            progress = step.get("progress") or {}
            if progress.get("eta_kind") or progress.get("unit") == "labels":
                return None
            step_id = step["id"]
        key = (step_id, data.get("unit"), data.get("eta_key", phase))
        estimate = self._measure("job", key, now, current, total)
        if estimate and step_id:
            estimate["step"] = step_id
        if estimate and data.get("later_seconds"):
            # A rough forecast for serial follow-up work, e.g. rendering
            # the selected photos after publication choices settle.
            low, high = estimate.get("range", (estimate["seconds"], estimate["seconds"]))
            later = data["later_seconds"]
            estimate["overall"] = (low + round(later / 2), high + round(later * 2))
        return estimate

    def _pipeline(self, job, data, now):
        steps = job.get("steps", [])
        stages = data.get("stages") or {}
        name = data.get("stage_id")
        stage = stages.get(name)
        if not stage or stage.get("status") != "running":
            return None
        step_id = data.get("step_id") or name
        total = stage.get("total")
        if data.get("phase_label") == "Species labels":
            return None  # The embedding worker reports its own estimate.
        if data.get("phase_current") is not None:
            result = self._measure(name, data.get("phase_label"), now,
                                   data["phase_current"], data.get("phase_total"))
            return {**result, "step": step_id} if result else None
        if name == "classify":
            # Only the classifier knows how many uncached inferences remain.
            step = next((s for s in steps if s["id"] == step_id), None)
            progress = (step or {}).get("progress") or {}
            if progress.get("eta_state") != "ready" or progress.get("eta_kind") != "classification":
                return None
            result = {"seconds": progress.get("eta_seconds")}
            total = progress.get("total")
        else:
            result = self._measure(name, data.get("phase"), now, stage.get("count"), total)
        if not result or not result["seconds"] or result["seconds"] <= 0 or not total:
            return None
        seconds = result["seconds"]
        result["step"] = step_id
        overall = _process_range(
            job, step_id, stages, result.get("range", (seconds, seconds)), total, self.costs,
        )
        if overall:
            result["overall"] = overall
        return result
