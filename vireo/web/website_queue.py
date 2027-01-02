"""Actions on an inspection requested when the user submitted a website export."""

from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING

import representative_jobs
from flask import current_app, jsonify, request
from job_runner.lineage import JobLineage
from services import website_queue
from web.responses import json_error

if TYPE_CHECKING:
    from flask import Blueprint
    from flask.typing import ResponseReturnValue
    from web.web_types import GetDb, GetRunner


def register(blueprint: Blueprint, get_db: GetDb, get_runner: GetRunner) -> None:
    @blueprint.post("/api/jobs/<export>/website-review")
    def control_website_review(export: str) -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("action") not in ("remove", "approve"):
            return json_error("Choose whether to approve or remove the review.")
        if request.headers.get("X-Vireo-Review"):
            return json_error("Open Jobs outside the Library review to change the queue.", 409)
        db, runner = get_db(), get_runner()
        approve = body["action"] == "approve"
        try:
            folder = website_queue.claim(db, runner, export, approve)
        except ValueError as exc:
            return json_error(str(exc), 409)
        if not approve:
            return jsonify(ok=True)
        try:
            job_id = representative_jobs.start(
                runner, current_app.config["DB_PATH"], db.catalog_key,
                current_app.config["THUMB_CACHE_DIR"], lineage=JobLineage.following(export),
            )
        except (ValueError, OSError, RuntimeError, sqlite3.Error) as exc:
            website_queue.remember(db, export, folder)
            return json_error(str(exc), 409)
        return jsonify(job_id=job_id)
