"""Workspace-bound UI operations and their retained, on-demand reports.

Only the small summary belongs on a job. A drift report can have tens of
thousands of rows. Publish each report separately so polling and opening Jobs
never deserialize every finding. Reports live as long as their history row.
"""
from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import re
import shutil
import tempfile
import time
from collections.abc import Callable
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from db import Database
from file_replace import replace_file
from flask import Blueprint, current_app, g, jsonify, request, send_file
from flask.json.provider import DefaultJSONProvider
from job_contract import ProgressInterval
from web.background_jobs import JobCancelled, JobLaunch, make_background_job
from web.responses import json_error

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict
    from web.web_types import GetDb, GetRunner


def operation_job(view: Callable[[JobLaunch], ResponseReturnValue]) -> Callable[[], ResponseReturnValue]:
    """Use the app's shared background-job factory across domain blueprints."""
    @wraps(view)
    def launch() -> ResponseReturnValue:
        return current_app.extensions["operation_job"](view)()
    return launch


def _root(db_path: str) -> Path:
    path = Path(db_path).absolute()
    return path.parent / (path.name + ".reports")


def _prune(root: Path, db: Database) -> None:
    if not root.exists():
        return
    for directory in root.iterdir():
        if (directory.is_dir() and not directory.is_symlink()
                and re.fullmatch(r"[a-z-]+-\d+-\d+", directory.name)
                and time.time() - directory.stat().st_mtime > 86400
                and not db.job_history.get(directory.name)):
            shutil.rmtree(directory, ignore_errors=True)


class Operation:
    def __init__(self, ctx: JobLaunch, job: JobDict, db: Database, review: str | None) -> None:
        self.ctx, self.job, self.db, self.review = ctx, job, db, review
        self.id = job["id"]
        self.runner = ctx.runner
        self.interval = ProgressInterval()
        self.last_progress: JsonDict = {}
        self.directory = _root(ctx.db_path) / self.id

    def check(self) -> None:
        self.ctx.check_cancelled(self.job)

    def commit_phase(self) -> None:
        """Finish an indivisible write before accepting any further controls."""
        if not self.runner.begin_uncancellable(self.id):
            raise JobCancelled()

    def progress(self, phase: str, current: int = 0, total: int = 0, filename: str = "",
                 *, step: str | None = None, unit: str = "photos", details: JsonDict | None = None) -> None:
        if not self.interval.due(current, total, phase) and not (total and not self.last_progress.get("total")):
            return
        data = dict(phase=phase, current=current, total=total, current_file=filename, unit=unit, **(details or {}))
        self.last_progress = data
        self.runner.push_event(self.id, "progress", data)
        if step:
            self.runner.update_step(self.id, step, progress=data)

    def bundle_progress(self, phase: str, current: int, total: int) -> None:
        self.ctx.checkpoint(self.job)
        self.progress(phase, current, total, unit="results")

    def checkpoint_result(self, **values: Any) -> None:
        # Publish immutable snapshots. The runner also persists these on
        # restart and preserves the latest result if a later unit fails.
        self.job["result"] = self.job["partial_result"] = values

    def report(self, name: str, data: Any) -> None:
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.directory) as scratch:
            temp = Path(scratch) / "report.gz"
            with gzip.open(temp, mode="wt", encoding="utf-8", compresslevel=1) as output:
                json.dump(data, output, default=DefaultJSONProvider.default, separators=(",", ":"))
            replace_file(temp, self.directory / (name + ".json.gz"))

    def response(self, response: ResponseReturnValue, summary: str) -> JsonDict:
        reply = current_app.make_response(response)
        data = reply.get_json()
        self.report("response", data)
        ok = reply.status_code < 400 and data.get("ok") is not False
        message = data.get("error") or data.get("message") or "Operation failed"
        return dict(ok=ok, summary=summary if ok else message, errors=[] if ok else [message],
                    response_status=reply.status_code, completed=data.get("completed"))


def start(ctx: JobLaunch, kind: str, inputs: Any, work: Callable[[Operation], JsonDict],
          *, config: JsonDict | None = None, exclusive: bool = False,
          pausable: bool | None = None) -> ResponseReturnValue:
    """Capture only submitted values. Reopen the review projection on the worker."""
    app = cast(Any, current_app)._get_current_object()
    review = request.headers.get("X-Vireo-Review") or None
    signature = hashlib.sha256(json.dumps([review, inputs], sort_keys=True).encode()).hexdigest()
    key = f"{ctx.workspace_id}:" + ("exclusive" if exclusive else signature)

    def run(job: JobDict) -> JsonDict:
        with app.app_context(), ctx.thread_db() as db:
            if review:
                with db.transaction():
                    if db.library.bind_review(review) != ctx.workspace_id:
                        raise ValueError("This review is unavailable. Reopen the Library view.")
                g.library_review = ctx.workspace_id
            op = Operation(ctx, job, db, review)
            op.check()
            with contextlib.suppress(OSError):
                _prune(_root(ctx.db_path), db)
            return work(op)

    job_id, joined, existing = ctx.runner.start_singleton(
        kind, run, singleton_key=key, workspace_id=ctx.workspace_id,
        config={**(config or {}), "operation_key": signature, "review": review},
        lineage=g.get("recovery_lineage"), pausable=pausable,
    )
    if joined and existing and (existing.get("config") or {}).get("operation_key") != signature:
        return json_error("Another operation of this kind is running. Check Jobs before starting another.", 409)
    return jsonify(job_id=job_id, joined=joined), 202


def create_operations_blueprint(get_db: GetDb, get_runner: GetRunner, db_path: str) -> Blueprint:
    bp = Blueprint("operations", __name__)

    @bp.record_once
    def setup(state: Any) -> None:
        state.app.extensions["operation_job"] = make_background_job(get_runner, get_db, db_path, Database)

    @bp.post("/api/search/cancel")
    def cancel_preview() -> ResponseReturnValue:
        from services import search_lanes
        lane = search_lanes.parse_lane(request.headers.get(search_lanes.LANE_HEADER),
                                       request.headers.get(search_lanes.SEQ_HEADER))
        if lane:
            search_lanes.SEARCH_LANES.claim(*lane)
        return "", 204

    @bp.get("/api/jobs/<job_id>/reports/<name>")
    def report(job_id: str, name: str) -> ResponseReturnValue:
        if not re.fullmatch(r"[a-z-]+-\d+-\d+", job_id) or not re.fullmatch("[a-z-]+", name):
            return json_error("Unknown report", 404)
        db = get_db()
        job = get_runner().get(job_id) or db.job_history.get(job_id)
        if not job or job["workspace_id"] != db.catalog_key:
            return json_error("Job unavailable", 404)
        folder = _root(db_path) / job_id
        bundle = name == "bundle"
        path = folder / ("results.vireo-cache" if bundle else name + ".json.gz")
        if not path.is_file():
            return json_error("Report unavailable", 404)
        if bundle:
            return send_file(path, as_attachment=True, download_name="vireo-results.vireo-cache")
        # WebKit leaves the gzip bytes encoded when the suggested filename ends
        # in .gz. Name the decoded report so folder review can read it as JSON.
        result = send_file(path, mimetype="application/json", download_name=f"{name}.json", conditional=False)
        result.headers["Content-Encoding"] = "gzip"
        result.headers["Cache-Control"] = "no-store"
        return result

    return bp


def _delete_batches(op: Operation, action: Callable[[Database, JsonDict], ResponseReturnValue],
                    body: JsonDict, label: str) -> JsonDict:
    # Keep the cache index consistent with the files in each completed batch.
    files = body["files"]
    completed = deleted = 0
    op.progress(label, total=len(files), unit="files")
    for offset in range(0, len(files), 100):
        if op.runner.is_cancelled(op.id):
            break
        batch = files[offset:offset + 100]
        reply = current_app.make_response(action(op.db, {**body, "files": batch}))
        if reply.status_code >= 400:
            return op.response(reply, label)
        deleted += reply.get_json()["deleted"]
        completed += len(batch)
        op.checkpoint_result(completed=completed, summary=f"Removed {deleted:,} of {len(files):,} cached files")
        op.progress(label, completed, len(files), unit="files")
    return op.response(jsonify(ok=True, deleted=deleted, completed=completed),
                       f"Removed {deleted:,} cached files · {len(files) - completed:,} left to check")


def cache_action(get_db: GetDb, label: str, *, file_batches: bool = False) -> Callable[
    [Callable[[Database, JsonDict], ResponseReturnValue]], Callable[[], ResponseReturnValue]
]:
    """Run a confirmed cache action with the same validation for both clients."""
    def decorate(action: Callable[[Database, JsonDict], ResponseReturnValue]) -> Callable[[], ResponseReturnValue]:
        @wraps(action)
        def dispatch() -> ResponseReturnValue:
            body = request.get_json(silent=True) or {}
            if request.headers.get("Prefer") != "respond-async":
                return action(get_db(), body)

            batched = file_batches and isinstance(body.get("files"), list) and bool(body["files"])

            def work(op: Operation) -> JsonDict:
                if batched:
                    return _delete_batches(op, action, body, label)
                op.progress(label)
                op.commit_phase()
                reply = current_app.make_response(action(op.db, body))
                data = reply.get_json()
                removed = data.get("deleted", data.get("files_removed"))
                summary = label + (f" · {removed:,} removed" if type(removed) is int else " · finished")
                result = op.response(reply, summary)
                if data.get("failed"):
                    message = "Some files could not be removed."
                    result.update(ok=False, summary=f"{label} · {message}", errors=[message])
                return result

            return operation_job(lambda ctx: start(
                ctx, "cache-cleanup", [label, body], work, exclusive=True, pausable=batched,
            ))()
        return dispatch
    return decorate
