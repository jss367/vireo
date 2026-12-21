"""Review and run saved, workspace-bound archive plans."""

from __future__ import annotations

from typing import TYPE_CHECKING

import config
from db import Database
from flask import Blueprint, jsonify, request
from job_contract import ProgressInterval
from move.archive_plan import build, scope, validate
from move.archive_run import execute
from web.background_jobs import make_background_job

if TYPE_CHECKING:
    from collections.abc import Callable

    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict, JsonError
    from web.background_jobs import JobLaunch
    from web.web_types import GetDb, GetRunner, GuardMoveFolder


def _progress(ctx: JobLaunch, job: JobDict) -> Callable[[int, int, str], None]:
    interval = ProgressInterval()

    def progress(current: int, total: int, phase: str) -> None:
        ctx.checkpoint(job)
        job["progress"].update(current=current, total=total, phase=phase)
        if interval.due(current, total, phase):
            ctx.runner.push_event(job["id"], "progress", dict(job["progress"]))
    return progress


def _developed(db: Database) -> str:
    return db.get_effective_config(config.load()).get("darktable_output_dir") or ""


def _options(body: JsonDict, db: Database) -> JsonDict:
    options = {key: body[key] for key in (
        "scope", "collection", "folders", "photos", "destination", "template",
        "use_modified", "rename", "country_level",
    ) if key in body}
    options["developed"] = _developed(db)
    if options.get("scope") != "collection":
        scope(db, options)
    return validate(options)


def create_archive_blueprint(
    get_db: GetDb, get_runner: GetRunner, json_error: JsonError, db_path: str,
    guard: GuardMoveFolder, invalidate: Callable[[], None],
) -> Blueprint:
    bp = Blueprint("archive", __name__, url_prefix="/api/archive")
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    @bp.get("/plans")
    def plans() -> ResponseReturnValue:
        db = get_db()
        store = db.archive_plans
        history = store.history()
        for plan in history:
            plan["summary"].pop("folders")
            plan["options"].pop("photos", None)
        collections = [{"id": row["id"], "name": row["name"]}
                       for row in db.collections.list_for_picker() if not row["visual_json"]]
        return jsonify(plans=history, collections=collections)

    @bp.get("/plans/<pid>")
    def page(pid: str) -> ResponseReturnValue:
        store = get_db().archive_plans
        try:
            return jsonify(store.page(
                pid, request.args.get("status"), request.args.get("search"),
                max(1, min(100000000, request.args.get("page", 1, type=int))),
                request.args.get("directory"), request.args.get("compare")))
        except ValueError as exc:
            return json_error(str(exc), 404)

    @bp.delete("/plans/<pid>")
    def discard(pid: str) -> ResponseReturnValue:
        db = get_db()
        store = db.archive_plans
        try:
            with db.transaction():
                store.discard(pid)
        except ValueError as exc:
            return json_error(str(exc), 409)
        return jsonify(ok=True)

    @bp.post("/analyze")
    @background_job
    def analyze(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Choose an archive scope and layout.")
        parent = body.get("parent")
        try:
            if parent is not None:
                if not isinstance(parent, str):
                    return json_error("Invalid plan.")
                store = get_db().archive_plans
                old = store.get(parent)
                if old["options"]["developed"] != _developed(get_db()):
                    raise ValueError("The developed output folder changed. Restore it before continuing.")
                options = old["options"]
            else:
                options = _options(body, get_db())
        except (ValueError, OSError) as exc:
            return json_error(str(exc), 400)

        def work(job: JobDict) -> JsonDict:
            db = ctx.thread_db()
            try:
                store = db.archive_plans
                pid = build(db, store, options, guard, _progress(ctx, job),
                            parent=parent, reverse=body.get("reverse") is True,
                            exclude=body.get("exclude"))
                return {"ok": True, "plan_id": pid}
            finally:
                db.close()

        return ctx.start("archive-analysis", work, pausable=True)

    @bp.post("/run")
    @background_job
    def run(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or not isinstance(body.get("plan_id"), str):
            return json_error("Review a plan first.")
        store = get_db().archive_plans
        try:
            plan = store.get(body["plan_id"])
        except ValueError as exc:
            return json_error(str(exc), 404)
        count = plan["summary"]["counts"].get("ready", 0)
        if not count or plan["state"] != "review" or body.get("count") != count:
            return json_error("Review the pending moves again.", 409)
        if plan["options"]["scope"] == "catalog" and body.get("catalog") is not True:
            return json_error("Confirm the catalog-wide move.", 409)

        def work(job: JobDict) -> JsonDict:
            db = ctx.thread_db()
            try:
                if _developed(db) != plan["options"]["developed"]:
                    raise ValueError("Developed output folder changed. Analyze again.")
                store = db.archive_plans
                return execute(db, store, plan, guard, _progress(ctx, job), job["id"], invalidate)
            finally:
                db.close()

        return ctx.start("move-photos", work, pausable=True, config={"archive_plan": plan["id"]})

    return bp
