"""Run a plan of audit checks independently of the page that started it."""

from __future__ import annotations

import hashlib
import json
import sys
import time
import zlib
from typing import TYPE_CHECKING, Any

import audit
from job_contract import ProgressInterval, progress_event
from job_runner.work_control import JobCancelled
from services import workspace_folders
from services.camera_clocks import check_camera_clocks
from services.gps_jumps import check_gps_jumps
from services.subject_audit import subject_audit

if TYPE_CHECKING:
    from db import Database
    from jobs import JobRunner
    from services.service_types import JobDict, JsonDict


LABELS = {
    "drift": "Compare keywords with XMP",
    "orphans": "Check for missing originals",
    "untracked": "Find untracked files",
    "sidecars": "Find stray sidecars",
    "subjects": "Check subject evidence",
    "clocks": "Check camera clocks",
    "gps": "Check GPS jumps",
    "integrity": "Verify file hashes",
}
FOLDER_CHECKS = {"untracked", "sidecars"}


def plan(check: str, review: str | None) -> list[str]:
    available = [key for key in audit.AUDIT_CHECKS if not review or key not in FOLDER_CHECKS]
    if check == "photos":
        return [key for key in available if key != "integrity"]
    if check == "all":
        return available
    if check not in available:
        raise ValueError("Choose a check available for these photos.")
    return [check]


def action_summary(db: Database, review: str | None, stats: dict[str, int]) -> JsonDict:
    """Scale measured active time by photos or bytes at the previous read speed.

    Prefer this selection's rate. Another fixed review can supply a rate for
    a new selection, but never its completion date or results. Whole-library
    jobs include folder walks and are only comparable with each other.
    """
    actions: JsonDict = {"photos": {}, "integrity": {}}
    for row in db.audit.action_history(review, plan("photos", review)[-1]):
        key = "integrity" if row["check_name"] == "integrity" else "photos"
        action = actions[key]
        if row["same_scope"]:
            action.setdefault("ran_at", row["ran_at"])
        units, seconds = row["units"], row["seconds"]
        if "seconds" in action or not isinstance(units, int) or not isinstance(seconds, (int, float)):
            continue
        amount = stats["file_bytes" if key == "integrity" else "total"]
        if amount > 0 and units > 0 and seconds >= 1:
            action["seconds"] = max(1, round(amount * seconds / units))
    return actions


def drift_token(db: Database, drifts: list[JsonDict]) -> str:
    """Identify the reviewed catalog, photos, differences and allowed repairs."""
    snapshot = [db.catalog_key, sorted(drifts, key=lambda row: row["photo_id"])]
    return hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()


def bind_review(db: Database, review: str | None) -> None:
    """Give a scan or capture-time repair the fixed review on its own connection."""
    if review:
        with db.transaction():
            if db.library.bind_review(review) != db.catalog_key:
                raise ValueError("This review is unavailable. Reopen the view in Library.")


def _pack(data: Any) -> bytes:
    return zlib.compress(json.dumps(data, separators=(",", ":")).encode(), 1)


class AuditJob:
    """Keep the job small. Each completed check has its own durable report."""

    def __init__(self, db: Database, runner: JobRunner, job: JobDict) -> None:
        self.db = db
        self.runner = runner
        self.id = job["id"]
        self.review = job["config"].get("review")
        self.action = job["config"]["check"]
        self.checks = plan(self.action, self.review)
        self.last_photo_check = plan("photos", self.review)[-1] if self.action in ("photos", "all") else None
        self.unchecked: list[str] = []
        self.units = 0
        self.check = ""
        self.interval = ProgressInterval()
        self.last_progress: JsonDict = {}
        self.missing: list[JsonDict] = []

    def checkpoint(self) -> None:
        if self.runner.is_cancelled(self.id):
            raise JobCancelled("Audit cancelled")

    def cancelled(self) -> bool:
        return self.runner.cancellation_requested(self.id)

    def progress(self, current: int, total: int, filename: str, phase: str = "") -> None:
        # Subject evidence holds a read snapshot. Hash verification commits
        # before parking. Neither should pause inside a transaction here.
        if self.check not in ("integrity", "subjects", "orphans"):
            self.checkpoint()
        elif self.check == "subjects" and self.cancelled():
            raise JobCancelled("Audit cancelled")
        phase = phase or LABELS[self.check]
        self.last_progress = progress_event(phase, current, total, filename, check=self.check)
        if self.interval.due(current, total, phase):
            self.runner.update_step(self.id, self.check, progress=self.last_progress, current_file=filename)
            self.runner.push_event(self.id, "progress", self.last_progress)

    def _hashes(self) -> tuple[JsonDict, int]:
        if self.action == "integrity":
            self.units = self.db.audit.get_integrity_stats()["file_bytes"]
        stats = audit.verify_hashes(
            self.db, progress_cb=lambda i, n, f: self.progress(i - 1, n, f),
            should_cancel=self.cancelled, pause_requested=lambda: self.runner.pause_requested(self.id),
            pause_callback=self.checkpoint, record=False, missing_cb=self.missing.append,
        )
        if stats["missing"] or stats["unreadable"]:
            self.units = 0  # Skipped bytes would make the next estimate too optimistic.
        total = stats["checked"] + stats["missing"]
        self.progress(total, total, "")
        return stats, sum(stats[k] for k in ("modified", "corrupt", "unreadable"))

    def _scan(self) -> tuple[Any, int]:
        db = self.db
        if self.check == "drift":
            if self.last_photo_check:
                with db.transaction():
                    db.audit.stage_photo_checks()
            rows = audit.check_drift(db, self.progress)
            self.units = self.last_progress.get("total", 0)
            return {"rows": rows, "review_token": drift_token(db, rows)}, len(rows)
        if self.check == "orphans":
            rows = audit.check_orphans(
                db, cancel_callback=self.checkpoint,
                unchecked_folders=self.unchecked if self.last_photo_check else None,
                progress_callback=lambda d: self.progress(
                    d["photos_considered"], d["total_photos"], d["current_folder"]),
            )
        elif self.check in FOLDER_CHECKS:
            roots = workspace_folders.get_audit_root_paths(db)
            rows = (audit.check_untracked(db, roots, self.progress) if self.check == "untracked"
                    else audit.check_stray_sidecars(roots, self.progress))
        elif self.check == "subjects":
            subjects = subject_audit(db, self.progress)
            return subjects, len(subjects["findings"])
        elif self.check == "clocks":
            clocks = check_camera_clocks(db, self.progress)
            return clocks, len(clocks["findings"])
        elif self.check == "gps":
            gps = check_gps_jumps(db, progress=self.progress)
            return gps, sum(not f["reviewed"] for f in gps)
        else:
            return self._hashes()
        return rows, len(rows)

    def _run_check(self) -> int:
        self.runner.update_step(self.id, self.check, status="running")
        self.progress(0, 0, "")
        # Allow cancellation during expensive metadata reads, too. Keep the
        # verifier's writes outside the interruptible SQL region.
        if self.check != "integrity":
            self.db.set_progress_handler(lambda: int(self.cancelled()), 50000)
        try:
            data, count = self._scan()
        finally:
            self.db.set_progress_handler(None, 0)
        self.checkpoint()
        payload = _pack(data)
        # Verification checks existence again. Save exactly what it saw so
        # a file lost since the Orphans scan cannot leave a clean verdict.
        orphans = _pack(self.missing) if self.check == "integrity" else None
        self.checkpoint()
        if self.check == self.checks[-1] and not self.runner.begin_uncancellable(self.id):
            raise JobCancelled("Audit cancelled before saving")
        with self.db.transaction():
            ran_at = self.db.audit.save_report(self.id, self.review, self.check, count, payload)
            if self.check == self.last_photo_check:
                self.db.audit.complete_photo_checks(ran_at, self.unchecked)
            if orphans is not None:
                self.db.audit.save_report(self.id, self.review, "orphans", len(self.missing), orphans)
            if not self.review:
                self.db.audit.record_run(self.check, count)
                if self.check == "integrity":
                    self.db.audit.record_run("orphans", data["missing"])
        summary = f"{count:,} finding" + ("" if count == 1 else "s")
        if self.check == "integrity":
            summary = f'{data["checked"]:,} files checked, {data["missing"]:,} missing, {summary}'
        # Retain a final count only for a measured, complete pass. Folder
        # walks have no known denominator and can never display a percentage.
        p = self.last_progress
        measured = p.get("total") and p["current"] == p["total"]
        self.runner.update_step(self.id, self.check, status="completed", summary=summary,
                                current_file="", progress=p if measured else {})
        return count

    def run(self) -> JsonDict:
        bind_review(self.db, self.review)
        self.runner.set_steps(self.id, [{"id": key, "label": LABELS[key]} for key in self.checks])
        started = time.monotonic()
        paused = self.runner.pause_elapsed_seconds(self.id)
        counts = {}
        for check in self.checks:
            self.check = check
            self.checkpoint()
            try:
                counts[self.check] = self._run_check()
            finally:
                if self.check not in counts:
                    cancelled = self.cancelled()
                    self.runner.update_step(self.id, self.check, status="cancelled" if cancelled else "failed",
                                            error=None if cancelled else str(sys.exception()))
        if "integrity" in counts:
            counts["orphans"] = len(self.missing)
        total = sum(counts.values())
        completed = LABELS[self.check] if len(self.checks) == 1 else f"{len(counts)} checks completed"
        result: JsonDict = {"counts": counts, "summary": f"{completed} · {total:,} finding" + ("" if total == 1 else "s")}
        if self.action in ("photos", "integrity") and self.units:
            elapsed = time.monotonic() - started - (self.runner.pause_elapsed_seconds(self.id) - paused)
            result["audit_timing"] = {"units": self.units, "seconds": elapsed}
        return result
