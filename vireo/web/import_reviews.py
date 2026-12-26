"""Workspace-bound review measurement for the import page and review clients."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flask import Blueprint, current_app, make_response, render_template, request
from services import import_policy, import_proposals, import_review_queue, import_reviews
from web.review_snapshots import ReviewConflict, _response, require_workspace, valid_id
from web.system import _application_build_commit, _application_version

if TYPE_CHECKING:
    from db import Database
    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict, JsonError
    from web.web_types import GetDb, GetRunner


def _history(db: Database) -> JsonDict:
    before = request.args.get("before", str(2**63 - 1))
    if not before.isascii() or not before.isdigit() or len(before) > 19 or not valid_id(int(before)):
        raise ReviewConflict("Invalid review history cursor", "invalid_cursor", [], 400)
    runs = db.import_reviews.recent(int(before), 11)
    return {
        "workspace_id": db.catalog_key,
        "runs": [import_proposals.scorecard(db, row) for row in runs[:10]],
        "next_before": runs[9]["id"] if len(runs) > 10 else None,
    }


def _scope_media(data: JsonDict) -> None:
    """Evidence URLs are fetched separately from the queue's database connection."""
    review = data.get("library_review_id")
    if not review:
        return

    def scoped(url: str) -> str:
        return url + ("&" if "?" in url else "?") + f"import_review={review}"

    for group in data.get("groups", []):
        group["thumbnail_url"] = scoped(f"/thumbnails/{group['photo_ids'][0]}.jpg")
    for frame in data.get("evidence", {}).get("frames", []):
        for key, url in frame.items():
            if key.endswith("_url") and isinstance(url, str) and url.startswith("/"):
                frame[key] = scoped(url)
        for region in frame["regions"]:
            region["crop_url"] = scoped(region["crop_url"])
    for frame in data.get("saved_comparison", {}).get("frames", []):
        for key in ("focus_crop_url", "focus_crop_mask_url"):
            if frame.get(key):
                frame[key] = scoped(frame[key])
    for option in data.get("saved_comparison", {}).get("options", []):
        option["urls"] = [scoped(url) for url in option["urls"]]
    for candidate in data.get("proposals", {}).get("quality", {}).get("alternatives", []):
        if eye := candidate.get("eye"):
            eye["focus_url"] = scoped(eye["focus_url"])


def _queue(db: Database, get_runner: GetRunner) -> JsonDict:
    from models import DEFAULT_MODELS_DIR
    from services.system_health import disk_health

    args = request.args
    required = {"expected_workspace_id", "run_key", "task"}
    optional = {"group_key", "proposals", "saved_subjects"} if "group_key" in args else {"show", "limit", "cursor"}
    if args.get("proposals", "0") not in ("0", "1"):
        raise ValueError("Use proposals=1 to compare originals")
    if (not required.issubset(args) or set(args) - required - optional
            or any(len(args.getlist(k)) != 1 for k in args)):
        raise ValueError("Supply expected_workspace_id, run_key and task plus either a group key or queue filters")
    jobs = get_runner().list_jobs()
    with db.transaction():
        db.hold_read_snapshot()
        require_workspace(db, args.get("expected_workspace_id", 0, type=int), [])
        run = import_reviews.lookup(db, args["run_key"])
        data = import_review_queue.queue(
            db, run, args["task"], jobs, show=args.get("show", "open"),
            limit=(args.get("limit", type=int) or 0) if "limit" in args else 10,
            cursor=args.get("cursor"), group_key=args.get("group_key"), proposals=args.get("proposals") == "1",
        )
        if "saved_subjects" in args:
            from services.saved_comparison import preview
            from subject_ranking import parse_comparison

            if args["task"] != "quality" or data["grouping_jobs"] or "proposals" in data:
                raise ValueError("Compare saved measurements separately in a stable quality group")
            import_proposals.guard_blind(db, run, args["task"], data["group"]["photo_ids"])
            comparison = parse_comparison({"subject_overrides": args["saved_subjects"], "compare_subjects": True})
            if comparison is None:
                raise ValueError("Select a saved comparison")
            data["saved_comparison"] = preview(db, data["group"], data["evidence"]["frames"],
                                               comparison.subject_overrides)
        if "proposals" in data:
            import_proposals.guard_blind(db, run, args["task"], data["group"]["photo_ids"])
    _scope_media(data)
    data["recovery"]["storage"] = disk_health(db._db_path, current_app.config["THUMB_CACHE_DIR"], DEFAULT_MODELS_DIR)
    return data


def validate_retry(db: Database, get_runner: GetRunner, body: JsonDict, ids: list[int]) -> int | None:
    """Only submit a bounded, explicitly selected subset of a current evidence packet."""
    from services.analysis_retry import MAX_READINESS_IDS

    guard = body["import_review"]
    if (not isinstance(guard, dict) or set(guard) != {"run_key", "task", "group_key", "evidence_version"}
            or not all(isinstance(value, str) and value for value in guard.values())
            or len(ids) > MAX_READINESS_IDS or len(ids) != len(body["photo_ids"])):
        raise ValueError("Supply an import comparison and up to 200 distinct retry IDs")
    jobs = get_runner().list_jobs()
    with db.transaction():
        db.hold_read_snapshot()
        require_workspace(db, body.get("expected_workspace_id", 0), [])
        run = import_reviews.lookup(db, guard["run_key"])
        data = import_review_queue.queue(db, run, guard["task"], jobs, group_key=guard["group_key"])
    evidence = data["evidence"]
    if (evidence["version"] != guard["evidence_version"] or not set(ids) <= set(evidence["retryable_ids"])
            or data["grouping_jobs"] or any(j["type"] == "analysis-retry" for j in data["recovery"]["active_jobs"])):
        raise import_reviews.Conflict("Analysis changed or is already running. Refresh the comparison.")
    return data.get("library_review_id")


def _proposals(db: Database, get_runner: GetRunner, body: JsonDict) -> JsonDict:
    op = body.get("operation")
    fields = {"observe": {"action", "group_key"}, "preview": {"action", "group_key"},
              "mode": {"action", "mode", "release", "choice_id"}, "reveal": {"token"},
              "audit": {"token", "actor", "result", "expected_revision", "photo_id"}}
    if (not isinstance(op, str) or op not in fields
            or set(body) != {"expected_workspace_id", "run_key", "operation"} | fields[op]):
        raise ValueError("Supply a review operation and its exact arguments")
    prepared = None
    if op in ("preview", "observe"):
        # Decode original frames without taking the catalog writer lock.
        jobs = get_runner().list_jobs()
        with db.transaction():
            db.hold_read_snapshot()
            require_workspace(db, body["expected_workspace_id"], [])
            initial = import_reviews.lookup(db, body["run_key"])
            prepared = import_proposals.prepare(db, initial, jobs, body)
    with db.transaction(immediate=True):
        require_workspace(db, body["expected_workspace_id"], [])
        run = import_reviews.lookup(db, body["run_key"])
        if op == "mode":
            if request.path.startswith("/api/v1/") and body["mode"] == "automatic":
                raise ValueError("Enable automatic actions in the desktop review")
            return import_policy.choose(db, run, body)
        if prepared is not None:
            return import_proposals.freeze(db, run, prepared)
        return import_proposals.inspect(db, run, body)


def create_import_reviews_blueprint(get_db: GetDb, get_runner: GetRunner, json_error: JsonError) -> Blueprint:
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
                return _response(import_proposals.scorecard(db, import_reviews.lookup(db, request.args["run_key"])))
            except ValueError as exc:
                return json_error(str(exc))
            except LookupError as exc:
                return json_error(str(exc), 404)

    @blueprint.get("/api/review/imports/queue")
    def import_queue() -> ResponseReturnValue:
        try:
            return _response(_queue(get_db(), get_runner))
        except ValueError as exc:
            return json_error(str(exc))
        except LookupError as exc:
            return json_error(str(exc), 404)

    @blueprint.post("/api/review/imports/proposals")
    def review_proposals() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected an import proposal operation")
        try:
            return _response(_proposals(get_db(), get_runner, body))
        except ValueError as exc:
            return json_error(str(exc))
        except LookupError as exc:
            return json_error(str(exc), 404)

    @blueprint.post("/api/review/imports/apply")
    def apply_proposal() -> ResponseReturnValue:
        from web import import_batches
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected an import proposal token")
        try:
            return import_batches.apply(get_db(), get_runner().list_jobs(), body, json_error)
        except ValueError as exc:
            return json_error(str(exc))
        except LookupError as exc:
            return json_error(str(exc), 404)

    @blueprint.get("/import/reviews/queue")
    def desktop_queue() -> ResponseReturnValue:
        return make_response(render_template("import_review_queue.html"))

    @blueprint.get("/import/reviews")
    def review_history() -> ResponseReturnValue:
        return make_response(render_template("import_reviews.html"))

    return blueprint
