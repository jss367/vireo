"""The jobs Vireo starts again after it restarts to install an update.

One ``db_meta`` record carries them across the restart. It moves through
three states:

- ``saved``: the user chose Restart and Resume Jobs, and the desktop shell is
  about to restart. The shell clears the record if the install fails.
- ``resuming``: the restarted Vireo is starting the jobs again. The state is
  written before the first job starts, so a launch that crashes here is not
  repeated at every later launch.
- ``done``: every job has an outcome. The record stays until a page has shown
  the outcomes.

An older Vireo writes the record and a newer one reads it, so a reader must
accept every shape an earlier release wrote.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

    from db import Database
    from services.service_types import JsonDict

META_KEY = "update_restart_resume"

INTERRUPTED_RESUME = "Vireo closed before it could start this job again."


def _read(db: Database) -> JsonDict | None:
    raw = db.meta.get(META_KEY)
    if not raw:
        return None
    try:
        record = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(record, dict) or not isinstance(record.get("jobs"), list):
        return None
    record["jobs"] = [job for job in record["jobs"] if isinstance(job, dict) and isinstance(job.get("id"), str)]
    return record


def _write(db: Database, state: str, jobs: list[JsonDict]) -> None:
    db.meta.set(META_KEY, json.dumps({"state": state, "jobs": jobs}))


def save(db: Database, jobs: Iterable[JsonDict]) -> list[str]:
    """Remember ``jobs`` (readiness entries) for the next launch; return their ids."""
    entries = [{"id": job["id"], "name": job["name"], "resume": job["resume"]} for job in jobs]
    with db.transaction(immediate=True):
        if entries:
            _write(db, "saved", entries)
        else:
            db.meta.unset(META_KEY)
    return [entry["id"] for entry in entries]


def clear_saved(db: Database) -> None:
    """Forget the jobs of a restart that did not happen."""
    with db.transaction(immediate=True):
        record = _read(db)
        if record and record.get("state") == "saved":
            db.meta.unset(META_KEY)


def claim(db: Database) -> list[JsonDict]:
    """The jobs this launch must start again. A second call returns none."""
    with db.transaction(immediate=True):
        record = _read(db)
        if record is None or record.get("state") not in ("saved", "resuming"):
            return []
        jobs: list[JsonDict] = record["jobs"]
        if record["state"] == "saved":
            _write(db, "resuming", jobs)
            return jobs
        # The launch that claimed these jobs never finished.
        for job in jobs:
            if "outcome" not in job:
                job.update(outcome="failed", error=INTERRUPTED_RESUME)
        _write(db, "done", jobs)
        return []


def record_outcome(db: Database, job_id: str, outcome: JsonDict) -> None:
    """Store what happened to one claimed job, and finish after the last one."""
    with db.transaction(immediate=True):
        record = _read(db)
        if record is None:
            return
        jobs: list[JsonDict] = record["jobs"]
        for job in jobs:
            if job["id"] == job_id:
                job.update(outcome)
        state = "done" if all("outcome" in job for job in jobs) else "resuming"
        _write(db, state, jobs)


def report(db: Database) -> JsonDict:
    """What a page shows: whether jobs are still starting, and each outcome."""
    record = _read(db)
    if record is None:
        return {"pending": False, "jobs": []}
    return {"pending": record.get("state") != "done", "jobs": record["jobs"]}


def acknowledge(db: Database) -> bool:
    """Drop a finished report. True for the one page that gets to show it."""
    with db.transaction(immediate=True):
        record = _read(db)
        if record is None or record.get("state") != "done":
            return False
        db.meta.unset(META_KEY)
        return True
