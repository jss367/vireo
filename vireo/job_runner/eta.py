"""Rolling, pause-adjusted estimates shared by job streams and scan workers."""

from collections import deque


class RollingRate:
    """A rolling rate over recent batches, coalescing fast per-file callbacks."""

    def __init__(self) -> None:
        self.points: deque[tuple[float, int]] = deque(maxlen=12)
        self.total = 0
        self.last = -1
        self.advances = 0

    def rate(self, now: float, current: int, total: int) -> float:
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
        if self.advances < 2 or now - start < 2 or current >= total:
            return 0
        return (current - count) / (now - start)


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
        if not isinstance(current, (int, float)) or not isinstance(total, (int, float)) or not 0 <= current < total:
            self.rates.pop(channel, None)
            return None
        if channel not in self.rates or self.rates[channel][0] != phase:
            self.rates[channel] = phase, RollingRate()
        rate = self.rates[channel][1].rate(now, current, total)
        if rate > 0:
            return max(1, round((total - current) / rate))
        return None

    def estimate(self, job, data, now):
        kind = job.get("type")
        # Scan and copy-import workers own their more specific estimates.
        if kind in ("scan", "metadata-repair", "import") or job.get("status") != "running":
            return None
        now -= job.get("paused_seconds", 0)
        if kind == "pipeline":
            return self._pipeline(job, data, now)
        if job.get("steps") and kind != "import-in-place":
            return None  # The step tree already estimates these.
        if kind == "download-model" and data.get("unit") != "bytes":
            self.rates.clear()
            return None
        if data.get("phase_current") is not None:
            current, total = data["phase_current"], data.get("phase_total")
            phase = data.get("phase_label")
        elif kind == "import-in-place":
            # Indexing a single source uses a local denominator. The
            # top-level count also includes sources still awaiting metadata.
            current, total = data.get("source_current"), data.get("source_total")
            phase = data.get("phase")
        else:
            current, total = data.get("current"), data.get("total")
            phase = data.get("phase")
        seconds = self._measure("job", phase, now, current, total)
        return {"seconds": seconds} if seconds else None

    def _pipeline(self, job, data, now):
        steps = job.get("steps", [])
        stages = data.get("stages") or {}
        name = data.get("stage_id")
        stage = stages.get(name)
        if not stage or stage.get("status") != "running" or data.get("pause_reason"):
            return None
        step_id = data.get("step_id") or name
        total = stage.get("total")
        if data.get("phase_label") == "Species labels":
            return None  # The embedding worker reports its own estimate.
        if data.get("phase_current") is not None:
            seconds = self._measure(name, data.get("phase_label"), now,
                                    data["phase_current"], data.get("phase_total"))
            return {"seconds": seconds, "step": step_id} if seconds else None
        if name == "classify":
            # Only the classifier knows how many uncached inferences remain.
            step = next((s for s in steps if s["id"] == step_id), None)
            progress = (step or {}).get("progress") or {}
            if progress.get("eta_state") != "ready" or progress.get("eta_kind") != "classification":
                return None
            seconds, total = progress.get("eta_seconds"), progress.get("total")
        else:
            seconds = self._measure(name, data.get("phase"), now, stage.get("count"), total)
        if not seconds or seconds <= 0 or not total:
            return None
        result = {"seconds": seconds, "step": step_id}
        overall = _process_range(job, step_id, stages, seconds, total, self.costs)
        if overall:
            result["overall"] = overall
        return result
