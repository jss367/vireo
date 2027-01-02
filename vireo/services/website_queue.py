"""Manual inspection before a whole-library comparison.

Publication itself uses the runner's queue. A pending inspection stores only
the export id and folder. It cannot launch anything on startup. Claim the
exact receipt once across windows before submitting the comparison.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from job_runner.history import JobHistoryUnavailable
from job_runner.pipeline_queue import prerequisite_problem

if TYPE_CHECKING:
    from db import Database
    from jobs import JobRunner
    from services.service_types import JsonDict


def _prefix(db: Database) -> str:
    return f"website_inspection.v1.{db.catalog_key}."


def remember(db: Database, export: str, folder: str) -> None:
    with db.transaction(immediate=True):
        db.meta.set(_prefix(db) + export, folder)


def publication(db: Database, runner: JobRunner, export: str) -> JsonDict | None:
    job = runner.get(export)
    if not job and (folder := db.meta.get(_prefix(db) + export)):
        try:
            rows = runner.get_history(db, limit=1, job_id=export)
        except JobHistoryUnavailable:
            return None
        job = rows[0] if rows else None
        result = job.get("result") if job else None
        page = result.get("index_file") if isinstance(result, dict) else None
        if not isinstance(page, str) or os.path.realpath(page) != os.path.join(folder, "index.html"):
            return None
    if not job or job["type"] != "publish-site" or job.get("workspace_id") != db.catalog_key:
        return None
    return job


def _status(db: Database, runner: JobRunner, export: str, folder: str) -> tuple[str, str]:
    job = publication(db, runner, export)
    if not job:
        return "blocked", "The export is unavailable in this library."
    if job["status"] in ("queued", "running", "paused", "pausing"):
        return "waiting", "Waiting for the website export and your inspection."
    if problem := prerequisite_problem(job):
        return "blocked", problem
    if db.job_history.replaced_website(db.catalog_key, export, folder):
        return "blocked", "A newer export replaced this website. Check History before starting a review."
    return "inspect", "Inspect the exported website before starting the full-library review."


def snapshot(db: Database, runner: JobRunner) -> list[JsonDict]:
    rows = []
    prefix = _prefix(db)
    for key, folder in db.meta.prefixed(prefix).items():
        export = key.removeprefix(prefix)
        status, note = _status(db, runner, export, folder)
        rows.append(dict(export=export, destination=folder, status=status, note=note,
                         type="representatives", title="Full-library species review"))
    return rows


def claim(db: Database, runner: JobRunner, export: str, approve: bool) -> str:
    """Remove one inspection, conditionally checking it is still ready for approval."""
    with db.transaction(immediate=True):
        key = _prefix(db) + export
        folder = db.meta.get(key)
        if not folder:
            raise ValueError("This review has already left the queue.")
        if approve:
            status, note = _status(db, runner, export, folder)
            if status != "inspect":
                raise ValueError(note)
            job = publication(db, runner, export)
            result = job.get("result") if job else None
            page = result.get("index_file") if isinstance(result, dict) else None
            if not page or os.path.realpath(page) != os.path.join(folder, "index.html") or not os.path.isfile(page):
                raise ValueError("The exported website is no longer in this folder.")
            for other in runner.list_jobs():
                if (other["type"] == "publish-site" and other["status"] in ("running", "paused", "pausing")
                        and os.path.realpath((other.get("config") or {}).get("destination") or "") == folder):
                    raise ValueError("Wait for the current export to finish and inspect the website again.")
        db.meta.unset(key)
        return folder
