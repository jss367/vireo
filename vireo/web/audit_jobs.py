"""Run a plan of audit checks independently of the page displaying them."""
from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING, Any

import audit
from flask import g, request
from services import workspace_folders
from services.camera_clocks import check_camera_clocks
from services.gps_jumps import check_gps_jumps
from services.subject_audit import subject_audit
from web.background_jobs import JobCancelled
from web.operations import Operation, operation_job, start
from web.responses import json_error

if TYPE_CHECKING:
    from collections.abc import Callable

    from db import Database
    from flask import Blueprint
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict
    from web.background_jobs import JobLaunch
    type DriftToken = Callable[[Database, list[JsonDict]], str]


CHECKS = {
    "drift": "Compare catalog and XMP keywords",
    "orphans": "Check for missing originals",
    "untracked": "Find untracked files",
    "sidecars": "Find stray sidecars",
    "subjects": "Check subject evidence",
    "clocks": "Check camera clocks",
    "gps": "Check GPS jumps",
    "integrity": "Verify file hashes",
}
FOLDER_CHECKS = {"untracked", "sidecars"}


def _scan(op: Operation, key: str, token: DriftToken) -> tuple[Any, int]:
    db = op.db

    def progress(current: int, total: int, filename: str, phase: str = "") -> None:
        op.check()
        op.progress(phase or CHECKS[key], current, total, filename, step=key,
                    unit="groups" if phase else "photos")

    def missing(data: JsonDict) -> None:
        op.progress(CHECKS[key], data["photos_considered"], data["total_photos"],
                    data["current_folder"], step=key)

    if key == "drift":
        rows = audit.check_drift(db, progress)
        return dict(rows=rows, review_token=token(db, rows)), len(rows)
    if key == "orphans":
        photos = audit.check_orphans(db, progress_callback=missing, cancel_callback=op.check)
        return photos, len(photos)
    if key in FOLDER_CHECKS:
        roots = workspace_folders.get_audit_root_paths(db)
        files = (audit.check_stray_sidecars(roots, progress) if key == "sidecars"
                 else audit.check_untracked(db, roots, progress))
        return files, len(files)
    if key == "subjects":
        subjects = subject_audit(db)
        return subjects, len(subjects["findings"])
    if key == "clocks":
        clocks = check_camera_clocks(db, progress=progress)
        return clocks, len(clocks["findings"])
    if key == "gps":
        jumps = check_gps_jumps(db, progress=progress)
        return jumps, sum(not r["reviewed"] for r in jumps)
    # verify_hashes commits a checked prefix before acknowledging cancellation.
    stats = audit.verify_hashes(
        db, progress_cb=lambda i, n, path: op.progress(CHECKS[key], i - 1, n, path, step=key),
        should_cancel=lambda: op.runner.cancellation_requested(op.id), record_run=not op.review,
    )
    return stats, sum(stats[k] for k in ("modified", "corrupt", "unreadable"))


def _run(op: Operation, plan: list[str], token: DriftToken) -> JsonDict:
    op.runner.set_steps(op.id, [{"id": k, "label": CHECKS[k]} for k in plan])
    counts: dict[str, int] = {}
    errors = []
    for key in plan:
        op.runner.update_step(op.id, key, status="running")
        op.progress(CHECKS[key], step=key)
        try:
            op.check()
            data, count = _scan(op, key, token)
            op.check()
            op.report(key, data)
            if not op.review and key != "integrity":
                with op.db.transaction():
                    op.db.audit.record_run(key, count)
            counts[key] = count
            op.checkpoint_result(counts=dict(counts), summary=f"{len(counts)} of {len(plan)} checks completed")
            last = op.last_progress
            if last.get("total"):
                op.progress(last["phase"], last["total"], last["total"], step=key, unit=last["unit"])
            op.runner.update_step(op.id, key, status="completed", summary=f"{count:,} findings")
        except JobCancelled:
            op.runner.update_step(op.id, key, status="cancelled")
            break
        except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
            errors.append(f"{CHECKS[key]} — {exc}")
            op.runner.update_step(op.id, key, status="failed", error=str(exc), error_count=1)
    return dict(ok=not errors, errors=errors, counts=counts,
                summary=f"{len(counts)} of {len(plan)} checks completed · {sum(counts.values()):,} findings")


def register_audit_jobs(bp: Blueprint, token: DriftToken) -> None:
    @bp.post("/api/jobs/audit")
    @operation_job
    def launch_audit(ctx: JobLaunch) -> ResponseReturnValue:
        key = (request.get_json(silent=True) or {}).get("check")
        review = request.headers.get("X-Vireo-Review")
        if bool(review) != bool(getattr(g, "library_review", None)):
            return json_error("Reopen the Library view.", 409)
        eligible = [k for k in CHECKS if not (review and k in FOLDER_CHECKS)]
        if key != "all" and key not in eligible:
            return json_error("Choose a check available for these photos.")
        plan = eligible if key == "all" else [key]
        return start(ctx, "audit", plan, lambda op: _run(op, plan, token), exclusive=True,
                     config={"checks": plan, "review": review, "scope": "Library view" if review else "Workspace"})
