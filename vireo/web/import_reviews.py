"""Workspace-bound review measurement for the import page and review clients."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flask import Blueprint, make_response, render_template, request
from services import import_reviews
from web.review_snapshots import ReviewConflict, _response, require_workspace, valid_id
from web.system import _application_build_commit, _application_version

if TYPE_CHECKING:
    from db import Database
    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict, JsonError
    from web.web_types import GetDb


def _history(db: Database) -> JsonDict:
    before = request.args.get("before", str(2**63 - 1))
    if not before.isascii() or not before.isdigit() or len(before) > 19 or not valid_id(int(before)):
        raise ReviewConflict("Invalid review history cursor", "invalid_cursor", [], 400)
    runs = db.import_reviews.recent(int(before), 11)
    return {
        "workspace_id": db.active_workspace_id,
        "runs": [import_reviews.scorecard(db, row) for row in runs[:10]],
        "next_before": runs[9]["id"] if len(runs) > 10 else None,
    }


def create_import_reviews_blueprint(get_db: GetDb, json_error: JsonError) -> Blueprint:
    blueprint = Blueprint("import_reviews", __name__)

    @blueprint.after_request
    def no_cache(response: Response) -> Response:
        response.cache_control.no_store = True
        return response

    @blueprint.app_errorhandler(import_reviews.Conflict)
    def conflict(error: import_reviews.Conflict) -> ResponseReturnValue:
        return json_error(str(error), 409)

    @blueprint.post("/api/review/imports")
    def start_import_review() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected a review scope")
        version, commit = _application_version(), _application_build_commit()
        db = get_db()
        try:
            with db.transaction(immediate=True):
                require_workspace(db, body.get("expected_workspace_id", 0), [])
                return _response(import_reviews.start(db, body, version, commit))
        except ValueError as exc:
            return json_error(str(exc))

    @blueprint.post("/api/review/imports/activity")
    def report_import_review() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected a review activity report")
        db = get_db()
        try:
            with db.transaction(immediate=True):
                require_workspace(db, body.get("expected_workspace_id", 0), [])
                return _response(import_reviews.record(db, body))
        except ValueError as exc:
            return json_error(str(exc))
        except LookupError as exc:
            return json_error(str(exc), 404)

    @blueprint.get("/api/review/imports")
    def import_scorecards() -> ResponseReturnValue:
        if (set(request.args) - {"expected_workspace_id", "before", "run_key"}
                or any(len(request.args.getlist(k)) != 1 for k in request.args)
                or "before" in request.args and "run_key" in request.args):
            return json_error("Supply expected_workspace_id and optionally run_key or before")
        db = get_db()
        with db.transaction():
            db.hold_read_snapshot()
            require_workspace(db, request.args.get("expected_workspace_id", 0, type=int), [])
            if "run_key" not in request.args:
                return _response(_history(db))
            try:
                return _response(import_reviews.scorecard(db, import_reviews.lookup(db, request.args["run_key"])))
            except ValueError as exc:
                return json_error(str(exc))
            except LookupError as exc:
                return json_error(str(exc), 404)

    @blueprint.get("/import/reviews")
    def review_history() -> ResponseReturnValue:
        db = get_db()
        with db.transaction():
            db.hold_read_snapshot()
            workspace = db.active_workspace_id
            if workspace is None:
                return json_error("Open a workspace to see its review history", 409)
            require_workspace(db, workspace, [])
            data = _history(db)
            info = db.workspaces.get(workspace)
        return make_response(render_template("import_reviews.html", history=data, workspace=info))

    return blueprint
