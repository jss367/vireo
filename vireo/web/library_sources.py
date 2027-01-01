"""Manage automatic imports separately from one-time import destinations."""
from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING

from flask import jsonify, request
from job_runner.work_control import repeat_on_pause
from library_view import positive
from services.library_sources import configure
from services.library_watcher import LibrarySources
from services.missing_originals import get_folder_health_version
from web.operations import Operation, operation_job, start

if TYPE_CHECKING:
    from flask import Blueprint
    from flask.blueprints import BlueprintSetupState
    from flask.typing import ResponseReturnValue
    from services.imports import ImportService
    from services.service_types import JsonDict
    from web.background_jobs import JobLaunch
    from web.web_types import GetDb


def register_sources(bp: Blueprint, get_db: GetDb, imports: ImportService) -> None:
    manager = LibrarySources(imports)

    @bp.record_once
    def install(state: BlueprintSetupState) -> None:
        state.app.extensions["library_sources"] = manager
        if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS") and imports.db_path != ":memory:":
            manager.start()

    @bp.get("/api/library/folders")
    def folders() -> ResponseReturnValue:
        db = get_db()
        if request.args.get("activity"):
            return jsonify(catalog=db.library.catalog(), latest=db.library.latest_import(), health=get_folder_health_version(db))
        rows = db.library.sources()
        for row in rows:
            row["exclusions"] = json.loads(row["exclusions"])
            if row["job"]:
                job = imports.get_runner().get(row["job"])
                if job:
                    row["job_status"] = job["status"]
                    if job["status"] == "failed":
                        row["status"] = "Import failed. See Jobs for details."
                    elif job["status"] == "completed" and row["status"] and row["status"].startswith("Queued"):
                        added = (job.get("result") or {}).get("imported", 0)
                        row["status"] = f"Added {added} photos"
            row.pop("identity")
        return jsonify(sources=rows, suggestions=db.library.previous_roots(), catalog=db.library.catalog())

    @bp.post("/api/jobs/library-discovery")
    @operation_job
    def check(ctx: JobLaunch) -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        if body.get("catalog") != db.library.catalog() or type(body.get("id")) is not int:
            return jsonify(error="Reopen Library folders in the current catalog"), 400

        def work(op: Operation) -> JsonDict:
            op.progress("Looking for new photos")
            result = repeat_on_pause(op.runner, op.id, lambda probe: manager.check(
                op.db, body["id"], checkpoint=probe,
            ))
            return op.response(jsonify(result), result["message"])

        return start(ctx, "library-discovery", body, work, config={"catalog": body["catalog"], "id": body["id"]})

    @bp.post("/api/library/folders")
    def manage() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("catalog") != db.library.catalog():
            return jsonify(error="Reopen Library folders in the current catalog"), 400
        try:
            action = body.get("action")
            if action == "preview":
                return jsonify(manager.preview(db, body))
            if action == "save":
                source = configure(db, body)
                if source["mode"] == "auto":
                    manager.wake.set()
                return jsonify(id=source["id"])
            key = positive(body.get("id"))
            if action == "stop":
                with db.transaction(immediate=True):
                    if db.library.source_by_id(key)["revision"] != body.get("revision"):
                        raise ValueError("Folder settings changed. Refresh the list.")
                    db.library.stop_source(key)
                return jsonify(ok=True)
            if action == "check":
                return jsonify(manager.check(db, key))
            if action == "add" and isinstance(body.get("token"), str):
                return jsonify(manager.check(db, key, token=body["token"]))
            raise ValueError("Choose a folder action")
        except (ValueError, OSError) as exc:
            return jsonify(error=str(exc)), 400
