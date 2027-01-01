"""Short-lived, shareable job diagnostics. Never retain the source job or its free text."""

from __future__ import annotations

import secrets
import threading
import time
from typing import TYPE_CHECKING

from job_type_names import JOB_TYPE_NAMES

if TYPE_CHECKING:
    from services.service_types import JobDict, JsonDict

_STAGES = {
    "storage": "storage check", "ingest": "import", "import": "import", "scan": "scan",
    "thumbnails": "thumbnails", "previews": "previews", "model_loader": "load models",
    "detect": "detect subjects", "classify": "identify species", "location_checks": "location checks",
    "extract_masks": "extract features", "eye_keypoints": "detect eyes", "regroup": "group encounters",
    "misses": "flag missed shots", "suggest_edits": "suggest edits", "archive": "archive",
    "rank_highlights": "rank highlights", "export": "export", "copy": "copy",
    "verify": "verify", "move": "move",
}
_SIGNALS = {
    "disk space": ("no space left", "not enough free space", "insufficient space", "disk full", "errno 28"),
    "permission": ("permission denied", "permissionerror", "access is denied", "read-only file system"),
    "file or folder unavailable": ("no such file", "filenotfounderror", "not mounted", "offline"),
    "input/output": ("input/output error", "i/o error", "errno 5"),
    "timeout": ("timeout", "timed out"),
    "connection": ("connection refused", "connection reset", "network is unreachable"),
    "out of memory": ("out of memory", "memoryerror"),
    "database locked": ("database is locked",),
    "verification": ("checksum", "hash mismatch", "verification failed"),
    "decoding": ("decode", "unsupported format", "cannot identify image"),
    "model": ("model file", "model load", "load model"),
    "metadata reader": ("exiftool",),
}


def _signal(value: object) -> str:
    text = value[:4096].lower() if isinstance(value, str) else ""
    for label, patterns in _SIGNALS.items():
        if any(pattern in text for pattern in patterns):
            return label
    return "unclassified"


def _step_log(job: JobDict) -> list[str]:
    steps = job.get("steps") or job.get("tree")
    if not isinstance(steps, list):
        return []
    rows = []
    # Keep the point of failure visible even when a long plan ends in pending steps.
    start = 0
    if len(steps) > 40:
        failed = next((i for i, step in enumerate(steps)
                       if isinstance(step, dict) and step.get("status") == "failed"), len(steps) - 1)
        start = min(max(failed - 20, 0), len(steps) - 40)
    if start:
        rows.append("Earlier steps omitted")
    for step in steps[start:start + 40]:
        if not isinstance(step, dict):
            continue
        stage = str(step.get("id")).partition(":")[0]
        status = step.get("status")
        if status not in ("completed", "failed", "cancelled", "pending", "running", "skipped"):
            status = "unknown"
        row = f"{_STAGES.get(stage, 'other')} ({'canceled' if status == 'cancelled' else status})"
        if step.get("error"):
            row += f" — {_signal(step['error'])}"
        rows.append(row)
    if len(steps) > start + 40:
        rows.append("Later steps omitted")
    return rows


def describe_job(job: JobDict, version: str, system: str) -> JsonDict:
    """Derive all outputs from fixed labels, including the offline prompt and public draft."""
    operation = JOB_TYPE_NAMES.get(str(job.get("type")), "Background job")
    outcome = "failed" if job.get("status") == "failed" else "completed with gaps"
    raw = job.get("result")
    result = raw if isinstance(raw, dict) else {}
    messages = [job.get("_fatal_error"), job.get("error"), result.get("error")]
    for source in (job, result):
        errors = source.get("errors")
        if isinstance(errors, list):
            messages.extend(errors[-10:])
    signals = list(dict.fromkeys(_signal(message) for message in messages if message))
    steps = _step_log(job)
    context: JsonDict = {"operation": operation, "outcome": outcome, "version": version, "os": system}
    summary = f"{operation} — {outcome}"
    if job.get("type") == "import":
        counts = {key: result[key] for key in ("discovered", "copied", "verified", "failed")
                  if type(result.get(key)) is int and result[key] >= 0}
        if counts:
            context["import_counts"] = counts
            summary += "\nImport counts: " + ", ".join(f"{key} {n}" for key, n in counts.items())
            summary += ". These counts alone cannot establish that a card is safe to erase."
    if signals:
        summary += "\nError clues (matched words only): " + ", ".join(signals)
    if steps:
        summary += "\nRecorded steps: " + ", ".join(steps)
    return {
        "context": context,
        "recent_errors": signals,
        "job_logs": steps,
        "summary": summary,
    }


class TroubleshootingCases:
    """Bound memory per running app. Only the random reference retrieves a snapshot."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cases: dict[str, tuple[float, JsonDict]] = {}

    def add(self, snapshot: JsonDict) -> str:
        key = secrets.token_hex(16)
        with self._lock:
            if len(self._cases) >= 64:
                del self._cases[next(iter(self._cases))]
            self._cases[key] = (time.monotonic() + 1800, snapshot)
        return key

    def get(self, key: str) -> JsonDict | None:
        with self._lock:
            item = self._cases.get(key)
            if item and item[0] > time.monotonic():
                return item[1]
            self._cases.pop(key, None)
            return None
