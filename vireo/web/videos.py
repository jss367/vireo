"""Video library and seekable playback inside Browse."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import config
from db import Database
from flask import Blueprint, Response, g, jsonify, request
from job_runner.work_control import repeat_on_pause
from repositories.videos import get_clip, list_clips, publish_analysis, update_review
from services.local_folder import local_copy_scan_conflict, stage_pending_source_paths
from services.local_workspace import has_local_workspace, stage_boundary_lock
from video_frames import frame_time, save_frame
from video_import import clip_sidecar, import_videos, read_review
from video_media import VideoError, stream_video, video_frame
from web.background_jobs import make_background_job
from web.responses import json_error
from xmp.editor import SidecarEditor

if TYPE_CHECKING:
    from sqlite3 import Row

    from flask.typing import ResponseReturnValue
    from services.service_types import ErrorResponse, JobDict, JsonDict
    from web.background_jobs import JobLaunch
    from web.web_types import GetDb, GetRunner

_review_lock = threading.Lock()


def checked_path(row: Row) -> Path:
    path = Path(row["path"])
    if path.resolve() != path or not path.is_file():
        raise VideoError("Clip offline or moved. Reconnect the original or scan again.")
    stat = path.stat()
    if (stat.st_size, stat.st_mtime_ns) != (row["size"], row["modified_ns"]):
        raise VideoError("Clip changed on disk. Scan the folder again.")
    return path


def create_videos_blueprint(get_db: GetDb, get_runner: GetRunner, db_path: str) -> Blueprint:
    bp = Blueprint("videos", __name__, url_prefix="/api/videos")
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    @bp.errorhandler(VideoError)
    def video_problem(exc: VideoError) -> ErrorResponse:
        return json_error(str(exc), 409)

    @bp.errorhandler(OSError)
    def unavailable(exc: OSError) -> ErrorResponse:
        return json_error(f"Video file unavailable: {exc}", 409)

    def lookup(clip_id: int) -> Row:
        row = get_clip(get_db(), clip_id)
        if row is None or request.args.get("v") != row["digest"]:
            raise VideoError("Clip unavailable in this library. Refresh the video list.")
        return row

    def resolve(clip_id: int) -> tuple[Row, Path]:
        row = lookup(clip_id)
        return row, checked_path(row)

    @bp.get("/<int:clip_id>/proxy")
    def playback_copy(clip_id: int) -> ResponseReturnValue:
        from flask import current_app
        from video_proxy import proxy_path

        row = lookup(clip_id)
        cache = proxy_path(current_app.config["THUMB_CACHE_DIR"], row)
        if cache.is_symlink() or not cache.is_file():
            return json_error("Prepare a playback copy first.", 404)
        return stream_video(cache)

    @bp.post("/<int:clip_id>/proxy")
    @background_job
    def prepare_copy(ctx: JobLaunch, clip_id: int) -> ResponseReturnValue:
        from flask import current_app
        from video_proxy import make_proxy, proxy_path

        row, path = resolve(clip_id)
        cache = proxy_path(current_app.config["THUMB_CACHE_DIR"], row)

        def work(job: JobDict) -> JsonDict:
            def encode(probe: Callable[[], None]) -> None:
                def checkpoint() -> None:
                    probe()
                    checked_path(row)

                make_proxy(path, cache, checkpoint, progress=progress)

            duration = round(json.loads(row["metadata"]).get("duration") or 0)

            def progress(seconds: int) -> None:
                ctx.runner.push_event(job["id"], "progress", {
                    "phase": "Preparing playback copy", "current": min(seconds, duration) if duration else seconds,
                    "total": duration, "current_file": f"{seconds:,} seconds encoded",
                })

            # Unwind the encoder and release its slot before parking.
            repeat_on_pause(ctx.runner, job["id"], encode)
            return {"ready": True}

        job_id, _, _ = ctx.runner.start_singleton(
            "video-proxy", work, singleton_key=(ctx.workspace_id, row["digest"]),
            workspace_id=ctx.workspace_id, lineage=g.get("recovery_lineage"),
            config={"clip_id": clip_id, "digest": row["digest"]},
        )
        return jsonify(job_id=job_id)

    @bp.get("")
    def library() -> ResponseReturnValue:
        db = get_db()
        return jsonify(clips=list_clips(db) if db.catalog_key else [])

    @bp.post("/scan")
    @background_job
    def scan_clips(ctx: JobLaunch) -> ResponseReturnValue:
        source = (request.get_json(silent=True) or {}).get("source")
        if not ctx.workspace_id or not isinstance(source, str) or not Path(source).is_absolute():
            return json_error("Enter an absolute folder path.")

        def work(job: JobDict) -> JsonDict:
            def progress(current: int, total: int, name: str) -> None:
                ctx.checkpoint(job)
                ctx.runner.push_event(job["id"], "progress", {
                    "current": current, "total": total, "current_file": name, "phase": "Indexing clips",
                })

            with ctx.thread_db() as db:
                return import_videos(db, [source], progress=progress)

        return ctx.start("video-scan", work, config={"source": source})

    @bp.get("/<int:clip_id>/stream")
    def playback(clip_id: int) -> ResponseReturnValue:
        _, path = resolve(clip_id)
        return stream_video(path)

    @bp.get("/<int:clip_id>/poster")
    def poster(clip_id: int) -> ResponseReturnValue:
        _, path = resolve(clip_id)
        response = Response(video_frame(path, 0, size=384), mimetype="image/png")
        response.cache_control.private = True
        response.cache_control.max_age = 86400
        return response

    @bp.post("/<int:clip_id>/review")
    def review(clip_id: int) -> ResponseReturnValue:
        data = request.get_json(silent=True) or {}
        rating = data.get("rating")
        flag = data.get("flag")
        keywords = data.get("keywords", [])
        if (type(rating) is not int or rating not in range(6) or flag not in ("flagged", "rejected", "none")
                or not isinstance(keywords, list) or not all(isinstance(k, str) and k.strip() for k in keywords)):
            return json_error("Invalid rating, flag, or keywords.")
        db = get_db()
        with _review_lock:
            row, path = resolve(clip_id)
            current = read_review(path)
            if data.get("previous") != current:
                # Cache the sidecar's current review so reopening Videos shows it
                # and the next save submits a matching ``previous``.
                with db.transaction():
                    update_review(db, row, current)
                return json_error("Review changed. Reopen Videos before saving.", 409)
            editor = SidecarEditor(str(clip_sidecar(path)))
            editor.set_pick_flag(flag)
            editor.set_rating(rating, create=True)
            editor.add_keywords(set(keywords))
            editor.commit()
            saved = read_review(path)
            with db.transaction():
                update_review(db, row, saved)
            return jsonify(saved)

    @bp.post("/<int:clip_id>/sightings")
    def sighting(clip_id: int) -> ResponseReturnValue:
        from video_sightings import change_sighting

        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return json_error("Provide a species and time or a sighting to remove.")
        row = lookup(clip_id)
        if "remove_id" not in data:
            checked_path(row)
        db = get_db()
        with db.transaction():
            sightings = change_sighting(db, row, data)
        return jsonify(sightings=sightings)

    @bp.get("/<int:clip_id>/frame")
    def preview(clip_id: int) -> ResponseReturnValue:
        row, path = resolve(clip_id)
        seconds = frame_time({"seconds": request.args.get("seconds", type=float)}, row)
        return Response(video_frame(path, seconds, size=960), mimetype="image/png")

    @bp.post("/<int:clip_id>/frame")
    @background_job
    def extract(ctx: JobLaunch, clip_id: int) -> ResponseReturnValue:
        row, path = resolve(clip_id)
        data = request.get_json(silent=True) or {}
        seconds = frame_time(data, row)
        folder = data.get("folder")
        if not isinstance(folder, str) or not Path(folder).is_absolute():
            return json_error("Choose an absolute folder path.")

        def work(job: JobDict) -> JsonDict:
            with ctx.thread_db() as db:
                ctx.checkpoint(job)
                return save_frame(
                    db, row, checked_path(row), seconds, folder,
                    begin_commit=lambda: ctx.runner.begin_uncancellable(job["id"]),
                )

        with stage_boundary_lock():
            db = get_db()
            if ctx.workspace_id is None or has_local_workspace(db, ctx.workspace_id):
                return json_error("Sync your local copy before adding a frame.", 409)
            conflict = local_copy_scan_conflict(
                db, [folder], active_workspace_id=ctx.workspace_id,
                pending_stage_sources=stage_pending_source_paths(ctx.runner.list_jobs, db),
            )
            if conflict:
                return json_error(conflict, 409)
            return ctx.start("video-frame", work,
                             config={"source": str(path), "destination": folder})

    @bp.get("/<int:clip_id>/analysis")
    def evidence(clip_id: int) -> ResponseReturnValue:
        row, _ = resolve(clip_id)
        return jsonify(json.loads(row["analysis"]) if row["analysis"] else {})

    @bp.post("/<int:clip_id>/analysis")
    @background_job
    def analyze(ctx: JobLaunch, clip_id: int) -> ResponseReturnValue:
        from video_wildlife import analyze_clip

        row, _ = resolve(clip_id)
        settings = get_db().get_effective_config(config.load())
        threshold = config.config_value(settings, "detector_confidence")

        def work(job: JobDict) -> JsonDict:
            def progress(i: int, total: int, seconds: float) -> None:
                ctx.checkpoint(job)
                ctx.runner.push_event(job["id"], "progress", {
                    "current": i, "total": total, "phase": "Looking for animals",
                    "current_file": f"Sample {i + 1}/{total} at {seconds:.1f}s",
                })

            result = analyze_clip(row, threshold, progress)
            ctx.checkpoint(job)
            checked_path(row)
            with ctx.thread_db() as db, db.transaction():
                publish_analysis(db, row, result)
            return {"samples": result["samples"], "moments": len(result["moments"])}

        job_id, _, _ = ctx.runner.start_singleton(
            "video-analysis", work, singleton_key=(ctx.workspace_id, clip_id, row["digest"]),
            workspace_id=ctx.workspace_id, lineage=g.get("recovery_lineage"),
            config={"clip_id": clip_id, "digest": row["digest"]},
        )
        return jsonify(job_id=job_id)

    return bp
