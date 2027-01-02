"""Interactive authorization, reviewed exports and explicitly enabled publishing rules."""

from __future__ import annotations

from contextlib import ExitStack
from functools import partial
from typing import TYPE_CHECKING

from db import Database
from export import ExportPreflightError
from flask import Blueprint, Response, g, jsonify, request
from google_photos import GooglePhotos
from services import google_album, google_publication, library_actions, publication_rules, site_source
from web.background_jobs import make_background_job
from web.responses import json_error

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict
    from services.visual_scope import VisualScope
    from web.background_jobs import JobLaunch
    from web.web_types import GetDb, GetRunner


def create_google_blueprint(get_db: GetDb, get_runner: GetRunner, path: str, media: str,
                            google: GooglePhotos, visual: VisualScope) -> Blueprint:
    bp = Blueprint("google_photos", __name__)
    background_job = make_background_job(get_runner, get_db, path, Database)
    _register_account(bp, google)

    @bp.errorhandler(ValueError)
    @bp.errorhandler(ExportPreflightError)
    def invalid(exc: Exception) -> ResponseReturnValue:
        return json_error(str(exc), 409)

    @bp.after_request
    def no_store(response: Response) -> Response:
        response.cache_control.no_store = True
        return response

    @bp.get("/api/google-photos")
    def status() -> ResponseReturnValue:
        data = google.read()
        if not data.get("connection"):
            return jsonify(connected=False)
        albums = [name for name, key in data["albums"].get(data["profile"], {}).items() if key]
        result: JsonDict = dict(connected=True, account=data["email"], albums=albums)
        if request.args.get("settings") == "1" or request.args.get("comparison") == "1":
            result.update(connection=data["connection"], album_access=data.get("album_access", False))
        if request.args.get("settings") == "1":
            db = get_db()
            result.update(sources=publication_rules.sources(db),
                          presets=list(publication_rules.presets()), rules=[
                              publication_rules.describe(rule) for rule in data["rules"]
                              if rule["catalog"] == db.library.catalog()])
        return jsonify(result)

    @bp.post("/api/google-photos/rules")
    def configure() -> ResponseReturnValue:
        body = request.json or {}
        if "action" in body:
            publication_rules.change(get_db(), google, body)
            return jsonify(ok=True)
        return jsonify(publication_rules.configure(get_db(), google, visual, body))

    @bp.post("/api/google-photos/compare")
    def compare_album() -> ResponseReturnValue:
        return jsonify(google_album.compare(get_db(), google, visual, request.json or {}))

    def reviewed(db: Database, body: JsonDict) -> google_publication.Plan:
        plan = google_publication.prepare(db, google, media, body)
        if "comparison" in body:
            google_album.validate(db, google, visual, plan, body)
        return plan

    @bp.post("/api/google-photos/preview")
    def preview() -> ResponseReturnValue:
        return jsonify(reviewed(get_db(), request.json or {}).summary())

    @bp.post("/api/jobs/google-photos")
    @background_job
    def publish(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.json or {}
        db = get_db()
        plan = reviewed(db, body)
        if body.get("revision") != plan.summary()["revision"]:
            return json_error("The account, settings or photos changed. Review the upload again.", 409)
        manifest = body.get("library_manifest")
        scoped = manifest is not None or g.get("library_review") is not None

        def work(job: JobDict) -> JsonDict:
            def progress(current: int, total: int, name: str) -> None:
                ctx.runner.push_event(job["id"], "progress", dict(phase="Google Photos", current=current,
                                                                total=total, current_file=name))

            with ctx.thread_db() as worker:
                if scoped:
                    site_source.bind(worker, [item["photo_id"] for item in plan.files])
                return google_publication.deliver(worker, google, plan, changed=body.get("include_changed") is True,
                                                  restore=body.get("restore_removed") is True,
                                                  retry_uncertain=body.get("retry_uncertain") is True,
                                                  checkpoint=lambda: ctx.checkpoint(job), progress=progress,
                                                  paused=lambda: ctx.runner.pause_requested(job["id"]))

        if not manifest:
            return ctx.start("google-photos", work, pausable=True)
        task = library_actions.guard_job(db, path, manifest, "export", work)
        with ExitStack() as cleanup:
            on_never_started = partial(library_actions.release, path, manifest)
            cleanup.callback(on_never_started)
            result = ctx.start("google-photos", task, pausable=True, on_never_started=on_never_started)
            cleanup.pop_all()
            return result

    return bp


def _register_account(bp: Blueprint, google: GooglePhotos) -> None:
    @bp.post("/api/google-photos/oauth/start")
    def start() -> ResponseReturnValue:
        return jsonify(google.start(request.json or {}, int(request.environ["SERVER_PORT"])))

    @bp.post("/api/google-photos/oauth/finish")
    def finish() -> ResponseReturnValue:
        body = request.json or {}
        return jsonify(done=google.finish(body.get("attempt", ""), body.get("cancel") is True))

    @bp.post("/api/google-photos/oauth/disconnect")
    def disconnect() -> ResponseReturnValue:
        google.disconnect()
        return jsonify(ok=True)


def oauth_callback(google: GooglePhotos) -> Response:
    """Finish only in the authenticated app. The browser receives no session cookie."""
    args = request.args
    state = args.get("state", "") if len(args.getlist("state")) == 1 else ""
    code = args.get("code", "") if "error" not in args and len(args.getlist("code")) == 1 else ""
    valid = request.method == "GET" and google.callback(state, code)
    if not valid:
        message = "Invalid or expired sign-in. Try again in Vireo."
    elif code:
        message = "Return to Vireo to finish connecting Google Photos."
    else:
        message = "Authorization canceled. Return to Vireo to try again."
    return Response(message, status=200 if valid else 400, mimetype="text/plain", headers={"Cache-Control": "no-store"})
