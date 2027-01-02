"""Restarting for an update without losing the user's jobs.

The desktop shell reads ``/api/v1/update-readiness`` to learn which jobs a
restart would stop and which of them Vireo can start again. When the user
chooses Restart and Resume Jobs, the shell saves those jobs with
``POST /api/v1/update-resume`` and restarts. ``start`` runs once the new
process answers requests and sends each job through the same
``/api/jobs/<id>/restart`` route as the Resume job button in Jobs, so the same
checks apply. The page then reads ``/api/update-resume`` and says what
happened to each job.
"""
from __future__ import annotations

import json
import logging
import threading
from typing import TYPE_CHECKING

from db import Database
from flask import Blueprint, jsonify, request
from services import update_resume
from services.update_readiness import restart_readiness
from web.job_recovery import launch_for
from web.responses import json_error

if TYPE_CHECKING:
    from flask import Flask
    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict
    from web.web_types import GetDb, GetRunner

log = logging.getLogger(__name__)


def resume_plan(job: JobDict, catalog_key: int) -> str | None:
    """How a live job starts again after a restart.

    ``resume`` reuses saved results, ``restart`` starts over, and ``None``
    means Vireo cannot start it again without the user.
    """
    if job.get("ephemeral") or job.get("queue_gate") or job.get("status") not in ("running", "queued"):
        return None
    launch = launch_for({**job, "status": "failed"}, catalog_key)
    if launch is None:
        return None
    return "resume" if launch.incremental else "restart"


def create_update_resume_blueprint(get_db: GetDb, get_runner: GetRunner) -> Blueprint:
    """Build the routes the desktop shell and the page use around an update restart."""
    blueprint = Blueprint("update_resume", __name__)

    def readiness() -> JsonDict:
        catalog_key = get_db().catalog_key
        return restart_readiness(get_runner().list_jobs(), lambda job: resume_plan(job, catalog_key))

    @blueprint.get("/api/v1/update-readiness")
    def update_readiness() -> ResponseReturnValue:
        # The desktop shell polls this, with the runtime token, while it
        # waits to restart for an update.
        return jsonify(readiness())

    @blueprint.post("/api/v1/update-resume")
    def save() -> ResponseReturnValue:
        """Remember the named jobs that are still live and can start again."""
        body = request.get_json(silent=True) or {}
        ids = body.get("job_ids")
        if not isinstance(ids, list) or not all(isinstance(job_id, str) for job_id in ids):
            return json_error("job_ids must be a list of job ids")
        jobs = [job for job in readiness()["blocking"] if job["id"] in ids and job["resume"]]
        return jsonify(saved=update_resume.save(get_db(), jobs))

    @blueprint.delete("/api/v1/update-resume")
    def clear() -> ResponseReturnValue:
        """Forget the saved jobs: the install failed and they are still running."""
        update_resume.clear_saved(get_db())
        return jsonify(ok=True)

    @blueprint.get("/api/update-resume")
    def report() -> ResponseReturnValue:
        response = jsonify(update_resume.report(get_db()))
        response.headers["Cache-Control"] = "no-store"
        return response

    @blueprint.post("/api/update-resume/acknowledge")
    def acknowledge() -> ResponseReturnValue:
        """Claim the finished report, so only one window shows it."""
        return jsonify(claimed=update_resume.acknowledge(get_db()))

    return blueprint


def _was_interrupted(result: str | None) -> bool:
    """Whether the startup sweep found the job cut short (``JobHistory.startup_sweep``)."""
    try:
        parsed = json.loads(result or "null")
    except ValueError:
        return False
    return isinstance(parsed, dict) and parsed.get("interrupted") is True


def _resume_job(app: Flask, db: Database, job_id: str) -> JsonDict:
    """Start one saved job again and describe the result."""
    row = db.job_history.get(job_id)
    if row is not None and not _was_interrupted(row["result"]):
        # It finished, failed or was cancelled before Vireo stopped.
        return {"outcome": "ended"}
    response = app.test_client().post(
        f"/api/jobs/{job_id}/restart", json={},
        headers={"X-Vireo-Token": app.config["API_TOKEN"] or ""},
    )
    body = response.get_json(silent=True) or {}
    if response.status_code == 200 and body.get("job_id"):
        return {"outcome": "started", "job_id": body["job_id"]}
    error = body.get("message") or body.get("error") or "Vireo could not start this job again."
    return {"outcome": "failed", "error": error}


def resume_saved_jobs(app: Flask) -> None:
    """Start every saved job again, in the order they were running."""
    db = Database(app.config["DB_PATH"])
    try:
        for job in update_resume.claim(db):
            outcome = _resume_job(app, db, job["id"])
            log.info("Resume after update restart: job %s: %s", job["id"], outcome)
            update_resume.record_outcome(db, job["id"], outcome)
    finally:
        db.close()


def start(app: Flask) -> None:
    """Resume the saved jobs without holding up the request that launched this."""
    threading.Thread(target=resume_saved_jobs, args=(app,), daemon=True).start()
