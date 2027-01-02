"""Job-control endpoints and the self-contained background-job launchers.

Job *control* (list, status, cancel, pause, resume, stream, history) talks
only to the ``JobRunner``. The launchers here are the ones whose request
handling needs nothing from the legacy application module beyond what every
blueprint already receives: the request database, ``json_error``, the runner,
the database path and the thumbnail cache directory. Launchers that lean on
import/pipeline/settings helpers stay in ``app.py`` until their domain moves.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

from app_paths import media_root
from db import Database
from flask import Blueprint, Response, g, jsonify, request
from job_contract import ProgressInterval, counted_items, progress_event
from job_runner.history import JobHistoryUnavailable
from services import job_plans, website_queue
from source_volumes import SourceVolumes
from web import job_recovery
from web import website_queue as queue_controls
from web.background_jobs import make_background_job
from web.request_args import reject_visual_collection, too_many_photo_ids
from werkzeug.exceptions import BadRequest

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict, JsonError
    from web.background_jobs import JobLaunch
    from web.web_types import GetDb, GetRunner

log = logging.getLogger(__name__)


def _strip_heavy_for_list(job: JobDict) -> JsonDict:
    """Drop heavy fields from a job dict for the polling response.

    ``GET /api/jobs`` is fetched every few seconds by the navbar and the
    Jobs page. Some jobs (notably duplicate-scan, which stores every
    proposal) accumulate ``result`` payloads of tens of MB — re-shipping
    that on every poll freezes the browser and starves the Flask thread
    pool.

    Callers that need the full result fetch ``GET /api/jobs/<id>`` (active
    jobs) or ``GET /api/jobs/history`` (history rows), which keep the full
    payload. ``has_result`` lets the UI tell "no result yet" apart from
    "result available, fetch on demand" without round-tripping.
    """
    trimmed = {k: v for k, v in job.items() if k != "result"}
    trimmed["has_result"] = job.get("result") is not None
    return trimmed


def _completion_fields(job: JobDict | None) -> JsonDict:
    """Give the stream the same outcome as polling, even before history is saved."""
    if not job:
        return {}
    fields = ("summary", "result_details", "coverage_incomplete", "error", "steps", "finished_at")
    return {key: job[key] for key in fields if key in job}


def _rate(job: JobDict, current: int) -> float:
    return round(current / max(time.time() - job["_start_time"], 0.01), 1)


def create_jobs_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    get_runner: GetRunner,
    db_path: str,
    get_thumb_cache_dir: Callable[[], str],
) -> Blueprint:
    """Build the jobs blueprint.

    ``get_thumb_cache_dir`` is a callable rather than a path because the
    launchers read ``app.config["THUMB_CACHE_DIR"]`` when the job runs, not
    when the app is built. The collection-scoped launchers call
    ``web.request_args.reject_visual_collection`` before starting work so
    a visual-only collection gets a 400 instead of a widened scope.
    """
    blueprint = Blueprint("jobs", __name__)
    job_recovery.register(blueprint, get_db, get_runner)
    queue_controls.register(blueprint, get_db, get_runner)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    def vireo_dir() -> str:
        return media_root(get_thumb_cache_dir())

    # -- Job control -------------------------------------------------------

    @blueprint.get("/api/jobs")
    def api_jobs_list() -> ResponseReturnValue:
        from embedding_cache import get_embedding_cache_diagnostics
        from resource_ledger import get_resource_ledger

        runner = get_runner()
        db = get_db()
        active = [_strip_heavy_for_list(j) for j in runner.list_jobs()]
        # An unreadable history must not take the active list down with it,
        # and must not pass for "no jobs have run" either: name the failure.
        history_error = None
        try:
            history = [_strip_heavy_for_list(j) for j in runner.get_history(db, limit=10)]
        except JobHistoryUnavailable as exc:
            history = []
            history_error = str(exc)
        payload = {
            "active": active,
            "follow_ups": website_queue.snapshot(db, runner),
            **job_plans.snapshot(db, db_path, active),
            "history": history,
            # Vireo is overriding the system's idle-sleep setting while a
            # job runs. Surfacing it keeps that visible
            # rather than silent — see CORE_PHILOSOPHY "no black boxes".
            "keeping_awake": runner.sleep_blocker.active,
            "resource_budget": get_resource_ledger().snapshot(),
            "workload_metrics": {
                "embedding_cache": get_embedding_cache_diagnostics(),
            },
            "active_workspace_id": db.catalog_key,
            "workspace_names": {db.catalog_key: "Library"},
        }
        if history_error is not None:
            payload["history_error"] = history_error
        return jsonify(payload)

    @blueprint.post("/api/jobs/runtime-warning/dismiss")
    def api_job_runtime_warning_dismiss() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        warning_id = body.get("id")
        if not warning_id:
            return json_error("id required")
        log.info("Client dismissed runtime warning: %s", warning_id)
        return jsonify({"ok": True, "id": str(warning_id)})

    @blueprint.get("/api/jobs/history")
    def api_job_history() -> ResponseReturnValue:
        db = get_db()
        limit = min(max(1, request.args.get("limit", 10, type=int)), 1000)
        # The Jobs page's "Started by" filter reads one origin's window, so
        # newer jobs of the other origin cannot push older ones out of it.
        origin = request.args.get("origin") or None
        if origin not in (None, "user", "system"):
            return json_error("origin must be user or system")
        runner = get_runner()
        hide_routine = request.args.get("hide_routine") == "1"
        include = request.args.get("include_job_id")
        try:
            rows = runner.get_history(db, limit=limit + 1, origin=origin, hide_routine=hide_routine)
            more = len(rows) > limit
            rows = rows[:limit]
            # A notification or the current selection can point outside the
            # latest page. The detail pane can keep a selected job across
            # origin changes. Workspace and visibility rules still apply.
            if include and not any(row["id"] == include for row in rows):
                selected = runner.get_history(
                    db, limit=1, origin=origin, job_id=include, hide_routine=hide_routine,
                )
                if not selected and request.args.get("pin_selection") == "1":
                    # Keep the detail pane and recovery controls available even
                    # when the job no longer belongs in the filtered list.
                    selected = [
                        {**row, "outside_filters": True}
                        for row in runner.get_history(db, limit=1, job_id=include)
                    ]
                rows.extend(selected)
            job_recovery.describe(rows, db)
            response = jsonify(rows)
            response.headers["X-Vireo-History-Has-More"] = "1" if more else "0"
            return response
        except JobHistoryUnavailable as exc:
            # The Jobs page shows this text in its history error state.
            return json_error(str(exc), 503, code="job_history_unavailable")

    @blueprint.get("/api/jobs/<job_id>")
    def api_job_status(job_id: str) -> ResponseReturnValue:
        """Return live status or a retained, read-only terminal history record.

        Historical records carry historical=true and the stored result,
        steps, progress and error count. Older records may only have error
        details in the result and may lack final progress counters.
        """
        runner = get_runner()
        job = runner.get(job_id)
        if job is not None:
            return jsonify(job)
        try:
            rows = runner.get_history(get_db(), limit=1, job_id=job_id)
        except JobHistoryUnavailable as exc:
            return json_error(str(exc), 503, code="job_history_unavailable")
        if not rows:
            return json_error("job not found", 404)
        job_recovery.describe(rows, get_db())
        row = rows[0]
        errors = row.get("errors")
        if not isinstance(errors, list):
            result = row["result"] if isinstance(row["result"], dict) else {}
            errors = list(result["errors"]) if isinstance(result.get("errors"), list) else []
            if result.get("error") and result["error"] not in errors:
                errors.append(result["error"])
        row["steps"] = row.pop("tree") or []
        return jsonify({
            **row, "errors": errors,
            "historical": True, "_persisted": True, "pausable": False, "cancellable": False,
            "control_unavailable_reason": "This job is in history.",
        })

    @blueprint.post("/api/jobs/<job_id>/cancel")
    def api_job_cancel(job_id: str) -> ResponseReturnValue:
        """Request cancellation of a running, pausing, paused, or queued job.

        Returns 200 if the live job accepted cancellation, or 404 if the job
        does not exist or has already reached a terminal state.
        """
        runner = get_runner()
        if runner.cancel_job(job_id):
            return jsonify({"cancelled": True, "job_id": job_id})
        job = runner.get(job_id)
        if job is None:
            return json_error("job not found", 404)
        return json_error(f"job is not running (status={job['status']})", 404)

    @blueprint.post("/api/jobs/<job_id>/pause")
    def api_job_pause(job_id: str) -> ResponseReturnValue:
        """Pause supported work at its next safe checkpoint."""
        runner = get_runner()
        if runner.pause_job(job_id):
            return jsonify({
                "pause_requested": True,
                "job_id": job_id,
                "status": "pausing",
            })
        job = runner.get(job_id)
        if job is None:
            return json_error("job not found", 404)
        if not job.get("pausable"):
            return json_error("job does not support pausing", 409)
        return json_error(
            f"job cannot be paused (status={job['status']})", 409,
        )

    @blueprint.post("/api/jobs/<job_id>/resume")
    def api_job_resume(job_id: str) -> ResponseReturnValue:
        """Resume a pausing or paused job."""
        runner = get_runner()
        if runner.resume_job(job_id):
            return jsonify({
                "resumed": True,
                "job_id": job_id,
                "status": "running",
            })
        job = runner.get(job_id)
        if job is None:
            return json_error("job not found", 404)
        return json_error(
            f"job cannot be resumed (status={job['status']})", 409,
        )

    @blueprint.post("/api/jobs/<job_id>/run-next")
    def api_job_run_next(job_id: str) -> ResponseReturnValue:
        """Put a waiting job ahead of the others that wait with it."""
        runner = get_runner()
        if runner.run_next(job_id):
            return jsonify({"run_next": True, "job_id": job_id})
        if runner.get(job_id) is None:
            return json_error("job not found", 404)
        return json_error("This job is not waiting for its turn.", 409)

    @blueprint.post("/api/jobs/<job_id>/queue")
    def api_change_queue(job_id: str) -> ResponseReturnValue:
        """Set a prerequisite, hold for manual release, or allow immediate scheduling."""
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or "after" not in body:
            return json_error("Choose when to run this job.")
        after = body["after"]
        if after is not None and (not isinstance(after, str) or not after):
            return json_error("Choose a job, hold, or release.")
        try:
            get_runner().change_queue(job_id, after, get_db().catalog_key)
        except ValueError as exc:
            return json_error(str(exc), 409)
        return jsonify(ok=True)

    @blueprint.post("/api/jobs/control")
    def api_jobs_control() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        ids, action = body.get("job_ids"), body.get("action")
        if (action not in ("pause", "resume") or not isinstance(ids, list) or not ids
                or not all(isinstance(key, str) and key for key in ids)):
            return json_error("Choose jobs to pause or resume.")
        changed = get_runner().control_many(dict.fromkeys(ids), get_db().catalog_key, resume=action == "resume")
        return jsonify(changed=changed)

    @blueprint.post("/api/jobs/cancel-queued")
    def api_jobs_cancel_queued() -> ResponseReturnValue:
        """Bulk-cancel every queued job in a workspace.

        Body (optional): ``{"workspace_id": <id>}``. Default scope is
        the library — matching what the user sees on the Jobs
        page. Running jobs and queued jobs in OTHER
        workspaces are untouched.

        Returns ``{"cancelled": [job_ids...]}``.
        """
        runner = get_runner()
        db = get_db()
        raw_body = request.get_data(cache=True)
        if request.is_json and raw_body:
            try:
                body = request.get_json()
            except BadRequest:
                return json_error("Malformed JSON body", 400)
        elif raw_body.strip():
            body = request.get_json(silent=True)
        else:
            body = {}
        if not isinstance(body, dict):
            return json_error("JSON body must be an object", 400)

        if "workspace_id" in body:
            ws_id = body["workspace_id"]
            if isinstance(ws_id, bool) or not isinstance(ws_id, int):
                return json_error("workspace_id must be an integer", 400)
        else:
            ws_id = db.catalog_key
            if ws_id is None:
                return json_error("workspace_id is required", 400)

        cancelled = runner.cancel_queued_jobs(workspace_id=ws_id)
        return jsonify({"cancelled": cancelled})

    @blueprint.get("/api/jobs/<job_id>/stream")
    def api_job_stream(job_id: str) -> ResponseReturnValue:
        """SSE stream of job progress events."""
        runner = get_runner()
        job = runner.get(job_id)
        if not job:
            return json_error("job not found", 404)

        q = runner.subscribe(job_id)

        def generate() -> Iterator[str]:
            try:
                while True:
                    try:
                        event = q.get(timeout=1)
                        data = event["data"]
                        if event["type"] == "complete":
                            data = {**data, **_completion_fields(runner.get(job_id))}
                        yield f"event: {event['type']}\ndata: {json.dumps(data)}\n\n"
                        if event["type"] == "complete":
                            break
                    except queue.Empty:
                        # Send keepalive
                        yield ": keepalive\n\n"
                        # Check if job is done (in case we missed the complete event).
                        # Include "cancelled" as a terminal state so cancelled jobs
                        # close the SSE stream instead of looping indefinitely.
                        j = runner.get(job_id)
                        if j is None:
                            # Job was pruned from finished jobs dict; true terminal
                            # status is unknown (could have been completed, failed, or
                            # cancelled before pruning).  Emit "expired" so callers do
                            # not incorrectly execute success-only code paths.
                            yield f"event: complete\ndata: {json.dumps({'status': 'expired', 'result': None, 'errors': ['job expired from server memory before stream could read final status']})}\n\n"
                            break
                        if j["status"] in ("completed", "failed", "cancelled"):
                            data = {
                                "status": j["status"], "result": j["result"], "errors": j["errors"],
                                **_completion_fields(j),
                            }
                            yield f"event: complete\ndata: {json.dumps(data)}\n\n"
                            break
            finally:
                runner.unsubscribe(job_id, q)

        return Response(
            generate(),
            mimetype="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    # -- Maintenance launchers ---------------------------------------------

    @blueprint.post("/api/jobs/thumbnails")
    @background_job
    def api_job_thumbnails(ctx: JobLaunch) -> ResponseReturnValue:
        def work(job: JobDict) -> dict[str, int]:
            from thumbnails import generate_all

            thread_db = ctx.thread_db()

            def progress_cb(current: int, total: int) -> None:
                job["progress"]["current"] = current
                job["progress"]["total"] = total
                ctx.runner.push_event(
                    job["id"],
                    "progress",
                    {"current": current, "total": total, "rate": _rate(job, current)},
                )

            job["_start_time"] = time.time()
            thumb_cache_dir = get_thumb_cache_dir()

            with ctx.runner.turn(job["id"]) as turn:
                return generate_all(
                    thread_db, thumb_cache_dir, progress_callback=progress_cb,
                    vireo_dir=media_root(thumb_cache_dir),
                    volumes=SourceVolumes(ctx.runner, job, turn.step_aside), turn=turn,
                )

        return ctx.start("thumbnails", work, pausable=True)

    @blueprint.post("/api/duplicates/scan")
    @background_job
    def api_duplicates_scan(ctx: JobLaunch) -> ResponseReturnValue:
        """Start a background duplicate-detection job.

        Returns immediately with the job id. The job walks every file_hash
        group with 2+ rows (both unresolved AND already-auto-resolved
        groups) and proposes a winner/losers per group. Resolved groups
        are flagged ``status='resolved'`` so the UI can surface them in a
        separate section for disk cleanup.

        The UI polls /api/jobs/<id> to fetch the proposals from job.result
        and lets the user apply unresolved groups via /api/duplicates/apply
        or trash already-resolved loser files via
        /api/duplicates/delete-loser-files.
        """

        def work(job: JobDict) -> JsonDict:
            from duplicate_scan import run_duplicate_scan

            interval = ProgressInterval()

            def progress(phase: str, current: int, total: int) -> None:
                if not interval.due(current, total, phase):
                    return
                ctx.runner.push_event(job["id"], "progress", {
                    "phase": phase, "current": current, "total": total, "current_file": "",
                })

            thread_db = ctx.thread_db()
            try:
                return run_duplicate_scan(
                    job, thread_db, include_resolved=True, progress=progress,
                    cancel_check=lambda: ctx.runner.is_cancelled(job["id"]),
                )
            finally:
                thread_db.close()

        return ctx.start("duplicate-scan", work, pausable=True)

    @blueprint.post("/api/jobs/audit")
    @background_job
    def api_job_audit(ctx: JobLaunch) -> ResponseReturnValue:
        """Launch a single check or a group of checks for a fixed review or the catalog."""
        from services.audit_jobs import AuditJob, plan

        body = request.get_json(silent=True)
        if not isinstance(body, dict) or not isinstance(body.get("check"), str):
            return json_error("Choose an audit check.")
        if body.keys() - {"check", "review"}:
            return json_error("Open a Library review to audit a subset of photos.")
        review = request.headers.get("X-Vireo-Review")
        if body.get("review") != review or review == "":
            return json_error("The audit scope changed. Reopen it in Library.", 409)
        try:
            plan(body["check"], review)
        except ValueError as exc:
            return json_error(str(exc))
        config = {"check": body["check"], "review": review}
        if review:
            db = get_db()
            target = db.library.review_target(review)
            collection = db.collections.get(target[1]) if target else None
            if not collection:
                return json_error("This review is unavailable. Reopen the view in Library.", 409)
            config.update(collection_id=collection["id"], collection_name=collection["name"])

        def work(job: JobDict) -> JsonDict:
            with closing(ctx.thread_db()) as db:
                return AuditJob(db, ctx.runner, job).run()

        job_id, joined, existing = ctx.runner.start_singleton(
            "audit", work, config=config, workspace_id=ctx.workspace_id, lineage=g.get("recovery_lineage"),
            singleton_key=f"{ctx.workspace_id}:{review or ''}", pausable=True,
        )
        if joined and existing and existing["config"]["check"] != config["check"]:
            return json_error("An audit is running for these photos. See Jobs for progress.", 409)
        return jsonify(job_id=job_id, joined=joined)

    @blueprint.post("/api/jobs/verify-hashes")
    @background_job
    def api_job_verify_hashes(ctx: JobLaunch) -> ResponseReturnValue:
        """Re-hash every photo file and compare against the stored SHA-256.

        Background job: flags silent corruption (content changed, mtime
        unchanged), external edits (content + mtime changed), unreadable
        files, and baselines photos that have no stored hash yet. Results
        land in photos.hash_status; the audit page reads them via
        /api/audit/integrity.
        """

        if request.headers.get("X-Vireo-Review"):
            return json_error("Use the Integrity check in Audit for a Library review.", 409)

        def work(job: JobDict) -> JsonDict:
            from audit import verify_hashes

            thread_db = ctx.thread_db()
            interval = ProgressInterval()

            def progress_cb(current: int, total: int, filename: str) -> None:
                if not interval.due(current, total):
                    return
                ctx.runner.push_event(
                    job["id"],
                    "progress",
                    {
                        "current": current,
                        "total": total,
                        "current_file": filename,
                        "phase": "Verifying file hashes",
                    },
                )

            return verify_hashes(
                thread_db,
                progress_cb=progress_cb,
                should_cancel=lambda: ctx.runner.cancellation_requested(job["id"]),
                pause_requested=lambda: ctx.runner.pause_requested(job["id"]),
                pause_callback=lambda: ctx.runner.is_cancelled(job["id"]),
                volumes=SourceVolumes(ctx.runner, job, lambda: ctx.checkpoint(job)),
            )

        return ctx.start("verify-hashes", work, pausable=True)

    @blueprint.post("/api/jobs/capture-time")
    @background_job
    def api_job_capture_time(ctx: JobLaunch) -> ResponseReturnValue:
        """Adjust capture timestamps and timezone offsets for selected photos."""
        body = request.get_json(silent=True)
        if body is None:
            body = {}
        elif not isinstance(body, dict):
            return json_error("request body must be a JSON object", 400)
        raw_ids = body.get("photo_ids", [])
        if not isinstance(raw_ids, list):
            return json_error("photo_ids must be a list", 400)
        if not raw_ids:
            return json_error("photo_ids required", 400)
        if len(raw_ids) > 50000:
            return json_error(too_many_photo_ids(len(raw_ids), 50000), 400)

        photo_ids = []
        seen = set()
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return json_error("photo_ids must be integers", 400)
            if raw in seen:
                continue
            seen.add(raw)
            photo_ids.append(raw)

        mode = body.get("mode", "preserve_instant")
        target_offset = body.get("target_offset")
        shift_minutes = body.get("shift_minutes")
        keep_backups = bool(body.get("keep_backups", True))

        from capture_time import capture_time_plan, guard_capture_time

        try:
            photo_ids, dependent_shifts, expected = capture_time_plan(get_db(), photo_ids, body)
        except ValueError as exc:
            return json_error(str(exc), 400)
        except RuntimeError as exc:
            return json_error(str(exc), 409)

        review = request.headers.get("X-Vireo-Review")

        def work(job: JobDict) -> JsonDict:
            from capture_time import adjust_capture_time
            from capture_time_nas import NasFiles
            from services.audit_jobs import bind_review

            job["_start_time"] = time.time()
            job["progress"]["total"] = len(photo_ids)
            nas = NasFiles()

            def progress_cb(current: int, total: int, filename: str) -> None:
                job["progress"]["current"] = current
                job["progress"]["total"] = total
                job["progress"]["current_file"] = filename
                ctx.runner.push_event(
                    job["id"],
                    "progress",
                    {
                        "current": current,
                        "total": total,
                        "current_file": filename,
                        "rate": _rate(job, current),
                        "phase": "Adjusting capture time" + (
                            ", sending whole files: " + nas.problem if nas.problem else ""),
                    },
                )

            with closing(ctx.thread_db()) as thread_db:
                bind_review(thread_db, review)
                with guard_capture_time(thread_db, photo_ids, expected):
                    return adjust_capture_time(
                        thread_db,
                        photo_ids,
                        mode=mode,
                        target_offset=target_offset,
                        shift_minutes=shift_minutes,
                        dependent_shifts=dependent_shifts,
                        review_interrupted=(lambda: ctx.runner.pause_elapsed_seconds(job["id"]) > 0)
                        if expected.startswith("place:") else None,
                        keep_backups=keep_backups,
                        progress_callback=progress_cb,
                        cancel_check=lambda: ctx.runner.is_cancelled(job["id"]),
                        nas=nas,
                    )

        return ctx.start(
            "capture-time",
            work,
            pausable=True,
            config={
                "photo_count": len(photo_ids),
                "photo_ids_sample": photo_ids[:20],
                "mode": mode,
                "target_offset": target_offset,
                "shift_minutes": shift_minutes,
                "keep_backups": keep_backups,
            },
        )

    @blueprint.get("/api/visual-search/setup")
    def visual_search_setup() -> ResponseReturnValue:
        from services.visual_index import setup_plan

        db = get_db()
        for job in get_runner().list_jobs():
            if (job["type"] == "visual-index" and job["workspace_id"] == db.catalog_key
                    and job["status"] in ("running", "pausing", "paused", "queued")):
                return jsonify(job_id=job["id"])
        return jsonify(setup_plan(db))

    @blueprint.post("/api/jobs/visual-index")
    @background_job
    def api_job_visual_index(ctx: JobLaunch) -> ResponseReturnValue:
        from services.visual_index import build_index, setup_plan

        plan = setup_plan(get_db())
        if request.get_json(silent=True) != plan:
            return json_error("The library or download changed. Reopen visual search setup.", 409)
        directory = vireo_dir()

        def work(job: JobDict) -> JsonDict:
            def report(event: JsonDict) -> None:
                ctx.runner.push_event(job["id"], "progress", event)

            def download(msg: str, current: int = 0, total: int = 0, rate: float = 0) -> None:
                ctx.check_cancelled(job)
                report(progress_event("Downloading " + plan["model"], current, total, msg, unit="files"))

            if plan["download_mb"]:
                from models import download_model

                download("")
                with ctx.download_progress(job):
                    download_model(plan["model_id"], progress_callback=download)
            with closing(ctx.thread_db()) as db:
                return build_index(
                    db, plan, directory, lambda: ctx.checkpoint(job), report,
                    volumes=SourceVolumes(ctx.runner, job, lambda: ctx.checkpoint(job)),
                )

        job_id, joined, _ = ctx.runner.start_singleton(
            "visual-index", work, singleton_key=plan["catalog"], workspace_id=ctx.workspace_id,
            lineage=g.get("recovery_lineage"),
            config={"model": plan["model"], "photo_count": plan["pending"],
                    "model_id": plan["model_id"], "download_mb": plan["download_mb"]},
        )
        return jsonify(job_id=job_id, joined=joined)

    # -- Model and taxonomy downloads --------------------------------------

    @blueprint.post("/api/jobs/download-model")
    @background_job
    def api_job_download_model(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        model_id = body.get("model_id")
        if not model_id:
            return json_error("model_id required")

        def work(job: JobDict) -> JsonDict:
            from models import download_model

            def progress_cb(msg: str, current: int = 0, total: int = 0, rate: float = 0) -> None:
                job["progress"]["current"] = current
                job["progress"]["total"] = total
                job["progress"]["current_file"] = msg
                ctx.runner.push_event(
                    job["id"],
                    "progress",
                    {
                        "current": current,
                        "total": total,
                        "current_file": msg,
                        "rate": rate,
                        "phase": "Downloading model", "unit": "files",
                    },
                )

            with ctx.download_progress(job):
                path = download_model(model_id, progress_callback=progress_cb)
            return {"model_id": model_id, "weights_path": path}

        return ctx.start("download-model", work, config={"model_id": model_id})

    @blueprint.post("/api/jobs/verify-all-models")
    @background_job
    def api_job_verify_all_models(ctx: JobLaunch) -> ResponseReturnValue:
        """Run SHA256 verification on every installed known model.

        Launches a background job that iterates get_models(), hashes each
        model's LFS files, and writes a .verify_failed sentinel into any
        directory whose files don't match HuggingFace's reported hashes.
        The UI can then show Repair for the bad ones via the existing
        state classifier path.
        """

        def work(job: JobDict) -> JsonDict:
            import model_verify
            from models import get_models

            def report(current: int, total: int, message: str) -> None:
                ctx.runner.push_event(job["id"], "progress",
                                      progress_event("Verifying models", current, total, message))

            results = model_verify.verify_all_models(
                get_models(), report=report, pause_callback=lambda: ctx.checkpoint(job),
            )
            failed = [mid for mid, r in results.items() if not r.ok]
            # A model that failed verification fails the job (rollup rule).
            for mid in failed:
                job["errors"].append(f"{mid}: failed verification")
            return {
                "verified": len(results),
                "failed": failed,
                "ok": [mid for mid, r in results.items() if r.ok],
            }

        return ctx.start("verify-models", work, pausable=True)

    @blueprint.post("/api/jobs/download-hf-model")
    @background_job
    def api_job_download_hf_model(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        repo_id = body.get("repo_id", "").strip()
        if not repo_id:
            return json_error("repo_id required")

        def work(job: JobDict) -> JsonDict:
            from models import download_hf_model

            def progress_cb(msg: str) -> None:
                job["progress"]["current_file"] = msg
                ctx.runner.push_event(
                    job["id"],
                    "progress",
                    {
                        "current": 0,
                        "total": 0,
                        "current_file": msg,
                        "rate": 0, "phase": "Downloading model", "unit": "files",
                    },
                )

            with ctx.download_progress(job):
                result = download_hf_model(repo_id, progress_callback=progress_cb)
            return result

        return ctx.start("download-model", work, config={"repo_id": repo_id})

    @blueprint.post("/api/jobs/download-taxonomy")
    @background_job
    def api_job_download_taxonomy(ctx: JobLaunch) -> ResponseReturnValue:
        def work(job: JobDict) -> JsonDict:
            from services.taxa_loading import load_taxa_from_file
            from taxonomy import TAXONOMY_JSON_PATH, download_taxonomy

            def report(data: JsonDict) -> None:
                ctx.runner.push_event(job["id"], "progress", data)

            def progress_cb(msg: str) -> None:
                report(progress_event("Preparing taxonomy", 0, 0, msg, unit=None))

            def on_bytes(current: int, total: int | None) -> None:
                report(progress_event("Downloading taxonomy", current, total or 0, "taxonomy-dwca.zip", unit="bytes"))

            download_taxonomy(TAXONOMY_JSON_PATH, progress_callback=progress_cb, byte_callback=on_bytes)
            # Keyword creation reads the taxa tables, so include loading in this job.
            loaded = load_taxa_from_file(ctx.thread_db(), TAXONOMY_JSON_PATH, progress_cb, report=report)
            return {"ok": True, "keywords_retyped": loaded["keywords_retyped"]}

        return ctx.start("download-taxonomy", work)

    # -- Collection-scoped analysis launchers ------------------------------

    @blueprint.post("/api/jobs/sharpness")
    @background_job
    def api_job_sharpness(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        collection_id = body.get("collection_id")
        db = get_db()
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err

        working_dir = vireo_dir()

        def work(job: JobDict) -> JsonDict:
            from sharpness import score_collection_photos

            thread_db = ctx.thread_db()
            job["_start_time"] = time.time()

            ctx.runner.set_steps(job["id"], [
                {"id": "score", "label": "Score sharpness"},
                {"id": "save", "label": "Save results & auto-flag"},
            ])
            ctx.runner.update_step(job["id"], "score", status="running")

            def progress_cb(current: int, total: int, msg: str) -> None:
                job["progress"]["current"] = current
                job["progress"]["total"] = total
                job["progress"]["current_file"] = msg
                ctx.runner.push_event(
                    job["id"],
                    "progress",
                    {
                        "current": current,
                        "total": total,
                        "current_file": msg,
                        "rate": _rate(job, current),
                        "phase": "Scoring sharpness",
                    },
                )

            result = score_collection_photos(
                thread_db,
                collection_id,
                progress_callback=progress_cb,
                vireo_dir=working_dir,
                pause_callback=lambda: ctx.checkpoint(job),
            )
            ctx.runner.update_step(job["id"], "score", status="completed",
                                   summary=f"{len(result['results'])} scored")

            # Save scores to database
            ctx.runner.update_step(job["id"], "save", status="running")

            def report(data: JsonDict) -> None:
                ctx.runner.push_event(job["id"], "progress", data)

            for r in counted_items(result["results"], "Saving scores", report):
                ctx.checkpoint(job)
                with thread_db.transaction():
                    thread_db.photos.update_sharpness(r["photo_id"], r["sharpness"])

            # Auto-flag: flag best in each group, suggest reject for worst
            best_count = 0
            for r in counted_items(result["results"], "Flagging group favorites", report):
                ctx.checkpoint(job)
                if r["group_size"] > 1 and r["is_best"]:
                    # Durable boundary: one flagged candidate per transaction.
                    with thread_db.transaction():
                        flagged = thread_db.photo_review.flag_ranked_candidate(r["photo_id"])
                    best_count += int(flagged)

            result["auto_flagged"] = best_count
            ctx.runner.update_step(job["id"], "save", status="completed",
                                   summary=f"{best_count} flagged")
            # Don't return the full results list (could be huge)
            del result["results"]
            return result

        return ctx.start(
            "sharpness",
            work,
            pausable=True,
            config={
                "collection_id": collection_id,
            },
        )

    @blueprint.post("/api/jobs/cull")
    @background_job
    def api_job_cull(ctx: JobLaunch) -> ResponseReturnValue:
        """Run culling analysis as a background job."""
        body = request.get_json(silent=True) or {}
        collection_id = body.get("collection_id")
        db = get_db()
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err
        separate_file_types = body.get("separate_file_types", True)
        time_window = body.get("time_window", 60)
        phash_threshold = body.get("phash_threshold", 19)
        cross_bucket_merge = body.get("cross_bucket_merge", False)

        def analyze(job: JobDict) -> JsonDict:
            from culling import analyze_for_culling

            thread_db = ctx.thread_db()

            def report(data: JsonDict) -> None:
                ctx.runner.push_event(job["id"], "progress", data)

            report(progress_event("Analyzing photos for culling", 0, 0))
            result = analyze_for_culling(
                thread_db,
                collection_id=collection_id,
                separate_file_types=separate_file_types,
                time_window=time_window,
                phash_threshold=phash_threshold,
                cross_bucket_merge=cross_bucket_merge,
                report=report,
                vireo_dir=vireo_dir(),
                pause_callback=lambda: ctx.checkpoint(job),
            )

            # Store culling results in a temporary cache for the UI
            ctx.checkpoint(job)
            cache_path = os.path.join(
                os.path.dirname(db_path), f"culling_results_ws{ctx.workspace_id}.json"
            )
            from pipeline import _atomic_json_dump
            _atomic_json_dump(result, cache_path)

            return {
                "total_photos": result["total_photos"],
                "suggested_keepers": result["suggested_keepers"],
                "suggested_reviews": result.get("suggested_reviews", 0),
                "suggested_rejects": result["suggested_rejects"],
                "keep_review_message": result.get("keep_review_message"),
                "species_count": len(result["species_groups"]),
                "photos_missing_phash": result.get("photos_missing_phash", 0),
                "unfingerprinted_photos": result.get("unfingerprinted_photos", []),
            }

        def work(job: JobDict) -> JsonDict:
            from pipeline_locks import acquire_workspace_regroup
            lock = acquire_workspace_regroup(ctx.workspace_id)
            while not lock.acquire(timeout=0.2):
                ctx.checkpoint(job)
            try:
                ctx.checkpoint(job)
                return analyze(job)
            finally:
                lock.release()

        return ctx.start(
            "cull", work, pausable=True, config={
                "collection_id": collection_id, "separate_file_types": separate_file_types,
                "time_window": time_window, "phash_threshold": phash_threshold, "cross_bucket_merge": cross_bucket_merge,
            },
        )

    @blueprint.post("/api/jobs/regroup")
    @background_job
    def api_job_regroup(ctx: JobLaunch) -> ResponseReturnValue:
        """Run pipeline stages 2-6 (grouping + scoring + triage) from cached features.

        This is fast (seconds) — no model inference, just math on stored features.
        Requires extract-masks to have been run first.
        """
        body = request.get_json(silent=True) or {}
        collection_id = body.get("collection_id")
        db = get_db()
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err

        import config as cfg

        effective_cfg = db.get_effective_config(cfg.load())
        pipeline_cfg = effective_cfg.get("pipeline", {})

        def work(job: JobDict) -> JsonDict:
            return _run_regroup(
                ctx, job,
                collection_id=collection_id,
                effective_cfg=effective_cfg,
                pipeline_cfg=pipeline_cfg,
                db_path=db_path,
            )

        return ctx.start("regroup", work, config={"pipeline": pipeline_cfg, "collection_id": collection_id}, pausable=True)

    return blueprint


def _run_regroup(
    ctx: JobLaunch, job: JobDict, *, collection_id: int | None, effective_cfg: JsonDict, pipeline_cfg: JsonDict,
    db_path: str,
) -> JsonDict:
    """The ``/api/jobs/regroup`` work function."""
    from pipeline import (
        collection_covers_workspace,
        compute_group_fingerprint,
        load_photo_features,
        run_full_pipeline,
        save_results,
    )
    from pipeline_locks import acquire_workspace_regroup

    pipeline_fns = SimpleNamespace(
        collection_covers_workspace=collection_covers_workspace,
        compute_group_fingerprint=compute_group_fingerprint,
        load_photo_features=load_photo_features,
        run_full_pipeline=run_full_pipeline,
        save_results=save_results,
    )

    thread_db = ctx.thread_db()

    ctx.runner.set_steps(job["id"], [
        {"id": "load", "label": "Load features"},
        {"id": "group", "label": "Group encounters & bursts"},
        {"id": "save", "label": "Save results"},
    ])

    ctx.runner.update_step(job["id"], "load", status="running")
    ctx.runner.push_event(
        job["id"],
        "progress",
        {"phase": "Loading features from database", "current": 0, "total": 3},
    )

    # Hold the library regroup lock across load/compute/save, like
    # /api/pipeline/reflow and regroup-live. Without it this save can
    # land between a pipeline's regroup and miss stages (pairing its
    # miss flags with a grouping they never saw) or overwrite a
    # concurrent detach/grouping edit, leaving that edit's undo stale.
    #
    # Poll acquisition instead of ``with acquire_workspace_regroup(...):``:
    # the lock is a bare ``threading.Lock`` so a blocking ``with``
    # would keep this job stuck behind another same-workspace
    # pipeline's regroup + misses stages even after the user
    # cancelled it. Short-timeout polling lets ``JobRunner.cancel``
    # reach this job promptly, and ``is_cancelled`` honours the
    # cooperative pause between attempts — only while the lock is
    # NOT held.
    #
    # Inside the lock, cancellation is probed with the non-waiting
    # ``cancellation_requested``: ``is_cancelled`` sleeps through a
    # Pause, and pausing here would keep every same-workspace
    # pipeline and grouping edit out of its regroup critical
    # section until the user resumed. The locked section is seconds
    # of in-memory math, so a Pause that arrives there is honoured
    # by ``JobRunner`` after the worker returns, with the lock
    # already released.
    if ctx.runner.is_cancelled(job["id"]):
        return {}
    workspace_regroup_lock = acquire_workspace_regroup(ctx.workspace_id)
    while not workspace_regroup_lock.acquire(timeout=0.2):
        if ctx.runner.is_cancelled(job["id"]):
            return {}
    try:
        early_result, results = _regroup_under_lock(
            ctx, job, thread_db, pipeline_fns,
            collection_id=collection_id,
            effective_cfg=effective_cfg,
            pipeline_cfg=pipeline_cfg,
            db_path=db_path,
        )
    finally:
        workspace_regroup_lock.release()
    if early_result is not None:
        return early_result
    ctx.runner.update_step(job["id"], "save", status="completed")

    return results["summary"]


def _regroup_under_lock(
    ctx: JobLaunch, job: JobDict, thread_db: Database, pipeline_fns: SimpleNamespace, *, collection_id: int | None,
    effective_cfg: JsonDict, pipeline_cfg: JsonDict, db_path: str,
) -> tuple[JsonDict | None, JsonDict]:
    """Load, group and save while holding the library regroup lock.

    Returns ``(early_result, results)``: ``early_result`` is what the job
    returns when it stops early (cancelled, or no photos to group), with
    empty ``results``, and is None when ``results`` were saved.
    """
    # A Cancel that landed just before an uncontended acquire (or
    # while the previous holder was releasing) never reached the
    # polling loop's check; recheck before the feature load.
    if ctx.runner.cancellation_requested(job["id"]):
        return {}, {}
    photos = pipeline_fns.load_photo_features(
        thread_db, collection_id=collection_id, config=effective_cfg,
    )
    if not photos:
        msg = "No photos have extracted features. Run Extract Features on the Process page first."
        ctx.runner.update_step(job["id"], "load", status="failed",
                               error="No photos have extracted features")
        for step_id in ("group", "save"):
            ctx.runner.update_step(job["id"], step_id, status="completed",
                                   summary="Skipped")
        # ``ok: False`` makes JobRunner record the job as failed;
        # a bare ``{"error": ...}`` was recorded as completed.
        return {"ok": False, "error": msg, "errors": [msg]}, {}
    ctx.runner.update_step(job["id"], "load", status="completed",
                           summary=f"{len(photos)} photos")

    ctx.runner.update_step(job["id"], "group", status="running")
    ctx.runner.push_event(
        job["id"],
        "progress",
        {"phase": "Grouping encounters and bursts", "current": 1, "total": 3},
    )

    # emit_trace=True so the pipeline-review sidebar's algorithm-trace
    # panel can show per-cut-point details for each encounter on the
    # very first load (not only after the user drags a live-tuning
    # slider). Cost is negligible (~300B per adjacent pair).
    if ctx.runner.cancellation_requested(job["id"]):
        return {}, {}
    results = pipeline_fns.run_full_pipeline(
        photos, config=pipeline_cfg, emit_trace=True,
    )
    summary = results.get("summary", {})
    ctx.runner.update_step(job["id"], "group", status="completed",
                           summary=f"{summary.get('encounters', 0)} encounters")

    ctx.runner.update_step(job["id"], "save", status="running")
    ctx.runner.push_event(
        job["id"],
        "progress",
        {"phase": "Saving results", "current": 2, "total": 3},
    )

    if ctx.runner.cancellation_requested(job["id"]):
        return {}, {}
    cache_dir = os.path.dirname(db_path)
    pipeline_fns.save_results(results, cache_dir, ctx.workspace_id)
    _stamp_regroup_state(
        ctx, thread_db, pipeline_fns, photos,
        collection_id=collection_id, effective_cfg=effective_cfg,
    )
    return None, results


def _stamp_regroup_state(
    ctx: JobLaunch, thread_db: Database, pipeline_fns: SimpleNamespace, photos: list[JsonDict], *,
    collection_id: int | None, effective_cfg: JsonDict,
) -> None:
    """Stamp or clear the library grouping fingerprint after a save.

    save_results replaced the whole library cache. Stamp the
    grouping fingerprint only when this run covered the whole
    workspace; a collection-scoped run leaves a partial cache, so
    clear the stamp instead (as regroup_stage does) or the
    pipeline page would report Group as done-prior.

    Coverage is measured against the loaded photo snapshot, not
    the current collection membership: if a smart collection
    expanded (a rating just crossed the threshold, matching an
    extra photo) or a new library photo was added between
    ``load_photo_features`` and here, a re-resolve would falsely
    claim full-workspace coverage and stamp the fingerprint for
    a cache that in fact excluded the newly-eligible photo.
    """
    snapshot_photo_ids = {p["id"] for p in photos}
    # The regroup route runs in the request's library.
    workspace_id = cast(int, ctx.workspace_id)
    if pipeline_fns.collection_covers_workspace(
        thread_db, ctx.workspace_id, collection_id,
        snapshot_photo_ids=snapshot_photo_ids,
    ):
        with thread_db.transaction():
            thread_db.catalog_settings.set_group_state(
                workspace_id=workspace_id,
                fingerprint=pipeline_fns.compute_group_fingerprint(effective_cfg),
                when_ts=int(time.time()),
            )
    else:
        with thread_db.transaction():
            thread_db.catalog_settings.set_group_state(
                workspace_id=workspace_id,
                fingerprint=None,
                when_ts=None,
            )
