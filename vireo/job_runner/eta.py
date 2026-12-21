"""Rolling, pause-adjusted estimates shared by job streams and scan workers."""

from collections import deque
from math import isfinite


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


# Later stages run serially. These are the per-item planning costs from
# pipeline_plan._process_time_hint and the subject feature benchmark.
# Use a range because downstream work can be cached or filtered out.
_PROCESS_COST = {
    "previews": 0.23, "detect": 0.40, "classify": 0.65,
    "extract_masks": 4.53, "eye_keypoints": 0.11, "regroup": 9 / 2549,
}


def _process_range(job, step_id, stages, seconds, total, costs):
    """Bound the remaining serial work, never extrapolate a weighted percent.

    Scan, thumbnails and model loading overlap. Wait for the first serial
    stage rather than summing those workers' wall times. A classifier row
    counts one model, whereas its stage counts all models together.
    """
    if step_id.split(":")[0] not in _PROCESS_COST:
        return None
    remaining = 0.0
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
        # The current selection is a proxy until the next stage reports
        # its own queue. An enabled stage can still turn out fully cached.
        units = (step.get("progress") or {}).get("total") or total
        remaining += units * costs.get(step["id"], _PROCESS_COST.get(name, 0))
    if not found:
        return None
    return (seconds, seconds + round(remaining * 1.7))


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
        overall = _process_range(job, step_id, stages, seconds, total, self.costs)
        if overall:
            low, high = result.get("range", (seconds, seconds))
            result["overall"] = (low, high + overall[1] - seconds)
        return result
