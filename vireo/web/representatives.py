"""Local review of proposed species highlights and explicit website handoff."""
from __future__ import annotations

from contextlib import closing
from typing import TYPE_CHECKING

import representative_feedback as feedback
import representative_jobs
import representative_review as review
import representative_updates as updates
from db import Database
from flask import Blueprint, Response, g, jsonify, request
from job_runner.work_control import JobCancelled
from web.background_jobs import JobLaunch, make_background_job
from web.responses import json_error

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict
    from web.web_types import GetDb, GetRunner


def _item(body: JsonDict) -> tuple[str, str]:
    if not isinstance(body, dict) or not all(isinstance(body.get(k), str) and len(body[k]) == 64
                                            for k in ("key", "token")):
        raise ValueError("Select a current recommendation.")
    return body["key"], body["token"]


def _summary(pair: JsonDict) -> JsonDict:
    summary = {k: pair[k] for k in ("key", "token", "species", "reasons", "tradeoffs", "checked", "missed", "total")}
    for role in ("current", "proposed"):
        fields = ("id", "filename", "date", "eye", "center", "automatic", "features", "measured")
        summary[role] = {k: pair[role][k] for k in fields}
    return summary


def create_representatives_blueprint(get_db: GetDb, get_runner: GetRunner, path: str, cache: str) -> Blueprint:
    bp = Blueprint("representatives", __name__, url_prefix="/api/representatives")
    background_job = make_background_job(get_runner, get_db, path, Database)

    @bp.errorhandler(ValueError)
    def changed(exc: ValueError) -> ResponseReturnValue:
        return json_error(str(exc), 409)

    @bp.get("")
    def status() -> ResponseReturnValue:
        db = get_db()
        if request.args.get("count"):
            count = db.meta.count_prefixed(review.PREFIX + "pending.")
            if count == 1:
                single = next(iter(review.records(db, "pending")), None)
                if single:
                    return jsonify(count=count, species=single["species"])
            return jsonify(count=count)
        pairs = sorted(review.records(db, "pending"), key=lambda pair: pair["species"])
        active = [j["id"] for j in get_runner().list_jobs()
                  if j["type"] in ("representatives", "website-updates") and j["status"] in
                  ("running", "paused", "queued", "pausing") and j.get("workspace_id") == db.catalog_key]
        policy = feedback.preferences(db)
        name = request.args.get("species", "").strip().casefold()
        published = next((c["preferred"] for c in policy.get("published", ()) if c["species"].casefold() == name), None)
        return jsonify(catalog=db.catalog_key, published=published, pending=[_summary(p) for pair in pairs for p in review.options(pair)],
                       active=active,
                       approved=[_summary(p) for p in review.records(db, "approved")],
                       automatic=review.read(db, "automatic", False), last=review.read(db, "last"),
                       examples=len(feedback.examples(db, policy)[-200:]), weights=feedback.weights(db, policy),
                       excluded=[item["species"] for item in policy["excluded"]],
                       destination=str(updates.destination(cache)),
                       staged=review.read(db, "staged"))

    @bp.post("/review")
    def check() -> ResponseReturnValue:
        species = (request.get_json(silent=True) or {}).get("species")
        if species is not None and (not isinstance(species, str) or not species.strip()):
            return json_error("Choose a species or review the library.", 400)
        return jsonify(job_id=representative_jobs.start(get_runner(), path, get_db().catalog_key,
                                                       cache, lineage=g.get("recovery_lineage"),
                                                       species=species.strip() if species else None))

    @bp.post("/preference")
    def preference() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("user_confirmed") is not True:
            return json_error("Record only a comparison the photographer explicitly confirmed.", 400)
        db = get_db()
        if type(body.get("catalog")) is not int or body["catalog"] != db.catalog_key:
            return json_error("The active catalog changed. Check the species again.", 409)
        with feedback.edit(feedback.location(db._db_path, db.catalog_key)) as data:
            result = feedback.record_pair(data, db.species_curation, body.get("species"), body.get("preferred"),
                                          body.get("other"), body.get("reason"), body.get("criterion"))
        return jsonify(result)

    @bp.post("/exclusion")
    def exclusion() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or not isinstance(body.get("exclude"), bool):
            return json_error("Choose whether to exclude this species.", 400)
        species = body.get("species")
        if not isinstance(species, str) or not species.strip():
            return json_error("Enter a species name.", 400)
        db = get_db()
        with feedback.edit(feedback.location(db._db_path, db.catalog_key)) as data:
            result = feedback.set_exclusion(data, db.species_curation, species.strip(), body["exclude"])
        return jsonify(result)

    @bp.post("/automatic")
    def configure() -> ResponseReturnValue:
        enabled = (request.get_json(silent=True) or {}).get("enabled")
        if not isinstance(enabled, bool):
            return json_error("Choose whether to compare after processing.", 400)
        db = get_db()
        with db.transaction():
            review.write(db, "automatic", enabled)
        return jsonify(automatic=enabled)

    @bp.get("/<key>/<token>/<role>")
    def preview(key: str, token: str, role: str) -> ResponseReturnValue:
        if role not in ("current", "proposed"):
            return json_error("Choose a photograph.", 400)
        db = get_db()
        pair = review.pending(db, key, token)
        review.verify_files(db, cache, pair)
        return Response(updates.jpeg(db, cache, pair[role]), mimetype="image/jpeg",
                        headers={"Cache-Control": "private, no-store"})

    @bp.post("/decide")
    def choose() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        key, token = _item(body)
        action = body.get("action")
        db = get_db()
        if action == "discard":
            with db.transaction(immediate=True):
                review.pending(db, key, token, "approved")
                review.write(db, "approved." + key, None)
        elif action == "dismiss":
            review.dismiss(db, key, token)
        elif action in ("use", "keep"):
            review.decide(db, cache, key, token, action == "use")
        else:
            return json_error("Choose whether to change the representative.", 400)
        return jsonify(ok=True)

    @bp.post("/stage")
    @background_job
    def stage(ctx: JobLaunch) -> ResponseReturnValue:
        items = (request.get_json(silent=True) or {}).get("items")
        if not isinstance(items, list) or not 1 <= len(items) <= 25:
            return json_error("Choose between 1 and 25 replacements.", 400)
        selected = [_item(item) for item in items]
        if len(set(k for k, _ in selected)) != len(selected):
            return json_error("Choose each species once.", 400)
        for key, token in selected:
            review.pending(get_db(), key, token, "approved")

        def work(job: JobDict) -> JsonDict:
            def begin_publish() -> None:
                if not ctx.runner.begin_uncancellable(job["id"]):
                    raise JobCancelled("Website update canceled")

            with closing(ctx.thread_db()) as db:
                return updates.stage(db, cache, selected, lambda: ctx.checkpoint(job), begin_publish)

        return ctx.start("website-updates", work)

    return bp
