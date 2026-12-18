"""Suggested edits: every ``/api/edit-suggestions`` endpoint.

``status`` is the read Highlights makes for the cards it shows; it starts no
work. ``prepare`` starts (or joins) the one ``edit-suggestions`` job of the
workspace. ``image`` serves the rendered proposal, and ``accept``,
``discard`` and ``restore`` record the user's decision. The logic lives in
``services.edit_suggestions``.
"""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING

from app_paths import media_root
from db import Database
from flask import Blueprint, Response, jsonify, request, send_file
from services import edit_suggestions
from web.background_jobs import make_background_job
from web.responses import photo_not_found_error

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from jobs import JobRunner
    from services.service_types import ErrorResponse, JobDict, JsonDict, JsonError
    from web.background_jobs import JobLaunch
    from web.web_types import AppConfig, GetDb, GetRunner, InvalidatePhotoRenderCache

#: The most photo ids one status or prepare request may name. A Highlights
#: page loads at most 100 cards per section.
MAX_PHOTO_IDS = 20000


def _photo_ids(body: JsonDict, key: str) -> list[int] | None:
    """The body's id list without duplicates, or None when it is malformed."""
    raw = body.get(key, [])
    if not isinstance(raw, list) or len(raw) > MAX_PHOTO_IDS:
        return None
    if any(not isinstance(v, int) or isinstance(v, bool) or not 0 < v < 2**63 for v in raw):
        return None
    return list(dict.fromkeys(raw))


def _active_job(runner: JobRunner, workspace_id: int | None) -> JsonDict | None:
    """The workspace's running ``edit-suggestions`` job as the page needs it."""
    for job in runner.list_jobs():
        if (
            job.get("type") == edit_suggestions.JOB_TYPE
            and job.get("workspace_id") == workspace_id
            and job.get("status") in ("running", "pausing", "paused")
        ):
            progress = job.get("progress") or {}
            return {
                "id": job["id"],
                "current": progress.get("current", 0),
                "total": progress.get("total", 0),
            }
    return None


def create_edit_suggestions_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    config: AppConfig,
    *,
    get_runner: GetRunner,
    db_path: str,
    invalidate_photo_render_cache: InvalidatePhotoRenderCache,
) -> Blueprint:
    """Build the suggested-edits blueprint.

    ``config`` is ``app.config`` (``THUMB_CACHE_DIR`` is read at request
    time). ``invalidate_photo_render_cache`` is the app's ``RenderCache``
    method, called after an accepted suggestion becomes the photo's edit.
    """
    blueprint = Blueprint("edit_suggestions", __name__)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    def media_dir() -> str:
        return media_root(config["THUMB_CACHE_DIR"])

    @blueprint.errorhandler(edit_suggestions.SuggestionConflict)
    def conflict(error: edit_suggestions.SuggestionConflict) -> ErrorResponse:
        return json_error(str(error), 409, code="edit_suggestion_changed")

    def decision_body() -> tuple[JsonDict, str] | None:
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or not isinstance(body.get("revision"), str):
            return None
        return body, body["revision"]

    @blueprint.route("/api/edit-suggestions/status", methods=["POST"])
    def api_edit_suggestions_status() -> ResponseReturnValue:
        """Each named photo's suggestion and the photos that still need one.

        ``top_ids`` are the caller's top candidates (the first photos of each
        species row it shows); picks and highlights are found here. Reads the
        catalog only.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids, top_ids = _photo_ids(body, "photo_ids"), _photo_ids(body, "top_ids")
        if photo_ids is None or top_ids is None:
            return json_error("photo_ids and top_ids must be lists of photo ids")
        result = edit_suggestions.states(db, photo_ids, media_dir(), top_ids)
        for photo_id, entry in result["photos"].items():
            if entry["status"] == "open":
                entry["image"] = f"/api/edit-suggestions/{photo_id}/image?revision={entry['revision']}"
        result["job"] = _active_job(get_runner(), db.active_workspace_id)
        return jsonify(result)

    @blueprint.route("/api/edit-suggestions/prepare", methods=["POST"])
    @background_job
    def api_edit_suggestions_prepare(ctx: JobLaunch) -> ResponseReturnValue:
        """Prepare suggestions for ``photo_ids``, in that order.

        One job runs per workspace: a request made while it runs joins it
        (``joined`` is true) and its own photos are not added, so the page
        asks again for what is still missing when the job ends.
        """
        body = request.get_json(silent=True) or {}
        photo_ids = _photo_ids(body, "photo_ids")
        if not photo_ids:
            return json_error("photo_ids required")
        directory = media_dir()

        def work(job: JobDict) -> JsonDict:
            return edit_suggestions.prepare_suggestions(
                job, directory, runner=ctx.runner, open_db=ctx.thread_db, photo_ids=photo_ids,
            )

        job_id, joined, _ = ctx.runner.start_singleton(
            edit_suggestions.JOB_TYPE, work, singleton_key=ctx.workspace_id,
            workspace_id=ctx.workspace_id, config={"photo_count": len(photo_ids)}, pausable=False,
        )
        return jsonify({"job_id": job_id, "joined": joined, "total": len(photo_ids)})

    @blueprint.route("/api/edit-suggestions/<int:photo_id>/image")
    def api_edit_suggestion_image(photo_id: int) -> ResponseReturnValue:
        """The rendered proposal ``revision``: the adjusted full frame, or
        the proposed crop of it with ``cropped=1``."""
        db = get_db()
        if not db.photos.get(photo_id, verify_workspace=True):
            return photo_not_found_error(legacy_error="not found")
        row = db.edit_suggestions.get(photo_id)
        revision = request.args.get("revision")
        if not row or row["revision"] != revision or row["status"] not in ("open", "dismissed"):
            return json_error("This suggestion was updated.", 404)
        path = edit_suggestions.image_path(media_dir(), photo_id, row["revision"])
        try:
            if request.args.get("cropped") == "1" and row["crop"]:
                response = Response(
                    edit_suggestions.cropped_image(path, json.loads(row["crop"])), mimetype="image/jpeg",
                )
            else:
                # Flask resolves a relative path against the application
                # root, not the working directory a relative --thumb-dir is
                # relative to.
                response = send_file(os.path.abspath(path), mimetype="image/jpeg", max_age=31536000)
        except OSError:
            return json_error("Suggestion preview unavailable", 404)
        response.headers["Cache-Control"] = "private, max-age=31536000, immutable"
        return response

    @blueprint.route("/api/edit-suggestions/<int:photo_id>/accept", methods=["POST"])
    def api_edit_suggestion_accept(photo_id: int) -> ResponseReturnValue:
        """Save the proposal ``revision`` as the photo's edit, one Undo step.

        ``include_crop`` (default true) says whether its crop is saved too.
        """
        decision = decision_body()
        if decision is None:
            return json_error("revision required")
        body, revision = decision
        db = get_db()
        result = edit_suggestions.accept(
            db, photo_id, revision, include_crop=body.get("include_crop", True) is not False,
        )
        invalidate_photo_render_cache(db, [photo_id])
        return jsonify(result)

    @blueprint.route("/api/edit-suggestions/<int:photo_id>/discard", methods=["POST"])
    def api_edit_suggestion_discard(photo_id: int) -> ResponseReturnValue:
        """Dismiss the proposal ``revision``; the answer is what restore takes."""
        decision = decision_body()
        if decision is None:
            return json_error("revision required")
        return jsonify(edit_suggestions.discard(get_db(), photo_id, decision[1]))

    @blueprint.route("/api/edit-suggestions/<int:photo_id>/restore", methods=["POST"])
    def api_edit_suggestion_restore(photo_id: int) -> ResponseReturnValue:
        """Undo the dismissal made at ``decided_at``."""
        decision = decision_body()
        if decision is None or not isinstance(decision[0].get("decided_at"), str):
            return json_error("revision and decided_at required")
        body, revision = decision
        return jsonify(edit_suggestions.restore(
            get_db(), photo_id, revision, body["decided_at"], media_dir(),
        ))

    return blueprint
