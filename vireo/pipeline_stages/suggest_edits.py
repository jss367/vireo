"""The last per-photo stage of a Process run: suggested edits for top photos.

After grouping has ranked the run's photos, this stage prepares a suggested
edit for the top photos of each species and for the picks and highlights
(``services.edit_suggestions.process_targets``), so Highlights has them when
the user opens it. It decodes each photo once and saves nothing as the
photo's edit.
"""

from __future__ import annotations

import logging
import os
import sqlite3
from collections.abc import Callable
from contextlib import closing
from typing import TYPE_CHECKING

from services import edit_suggestions

if TYPE_CHECKING:
    from db import Database
    from pipeline_stages.context import PipelineRun
    from services.service_types import JsonDict

    #: ``pipeline_job._source_offline_reason``: ``(scope, reason)`` when the
    #: photo's volume or folder is unreachable, else None.
    type SourceOfflineReason = Callable[[str, str], tuple[str, str] | None]

log = logging.getLogger(__name__)

STAGE = "suggest_edits"
# What reading the catalog, ranking the run's photos and removing old images
# raise. The stage records one of these as its own failure, so the step ends
# failed and the run reports it; each photo's own failure is handled inside
# ``edit_suggestions.prepare_recorded``.
_STAGE_ERRORS = (sqlite3.Error, OSError, ValueError, TypeError, LookupError, ArithmeticError, RuntimeError)


def _finish(run: PipelineRun, status: str, summary: str, **step: object) -> None:
    run.stages[STAGE]["status"] = status
    run.runner.update_step(
        run.job["id"], STAGE, status="failed" if status == "failed" else "completed",
        summary=summary, **step,
    )
    run.update_stages(run.runner, run.job["id"], run.stages)


def _offline(db: Database, photo_id: int, source_offline_reason: SourceOfflineReason) -> str | None:
    """Why the photo's whole volume is unreachable, or None when it is not."""
    photo = db.photos.get(photo_id)
    folder = db.folders.get(photo["folder_id"]) if photo else None
    if not folder:
        return None
    offline = source_offline_reason(folder["path"], os.path.join(folder["path"], photo["filename"]))
    return offline[1] if offline and offline[0] == "mount" else None


def _summary(counts: dict[str, int], left: int) -> str:
    parts = [f"{counts['ready']} suggested"]
    if counts["none"]:
        parts.append(f"{counts['none']} need no edit")
    if counts["failed"]:
        parts.append(f"{counts['failed']} failed")
    if left:
        parts.append(f"{left} not reached")
    return ", ".join(parts)


def suggest_edits_stage(
    run: PipelineRun, *, media_dir: str, source_offline_reason: SourceOfflineReason,
) -> None:
    """Prepare suggested edits for the run's top photos, picks and highlights.

    Always invoked so the step reaches a terminal status: an aborted run, a
    run with no collection (or one deleted since) and a workspace with
    suggested edits off mark it skipped. One photo's failure is recorded and the stage goes on; a source
    volume that went offline stops it, since every later read would fail.
    """
    if run.abort.is_set() or not run.collection_id:
        _finish(run, "skipped", "Skipped")
        return
    try:
        db = run.database_factory(run.db_path)
        db.set_active_workspace(run.workspace_id)
    except (sqlite3.Error, OSError, RuntimeError) as error:
        log.exception("Pipeline suggested-edits stage could not open the catalog")
        run.errors.append(f"[{STAGE}] Fatal: {error}")
        _finish(run, "failed", "Failed", error=str(error))
        return
    with closing(db):
        if edit_suggestions.suggestions_per_species(db) <= 0:
            _finish(run, "skipped", "Skipped: suggested edits are off in Settings")
            return
        if db.collections.get(run.collection_id) is None:
            # Nothing to rank: the collection the run worked on was deleted.
            _finish(run, "skipped", "Skipped: the run's collection no longer exists")
            return
        run.stages[STAGE]["status"] = "running"
        run.runner.update_step(run.job["id"], STAGE, status="running")
        run.update_stages(run.runner, run.job["id"], run.stages)
        try:
            _prepare_targets(run, db, media_dir, source_offline_reason)
        except _STAGE_ERRORS as error:
            log.exception("Pipeline suggested-edits stage failed")
            run.errors.append(f"[{STAGE}] Fatal: {error}")
            _finish(run, "failed", "Failed", error=str(error))


def _prepare_targets(
    run: PipelineRun, db: Database, media_dir: str, source_offline_reason: SourceOfflineReason,
) -> None:
    targets = edit_suggestions.process_targets(
        db, run.collection_id, media_dir, run.params.exclude_photo_ids or (),
    )
    total = len(targets)
    counts = {"ready": 0, "none": 0, "skipped": 0, "failed": 0}
    errors: list[JsonDict] = []
    stopped = None
    done = 0
    for photo_id in targets:
        if run.control.should_abort(run.abort):
            stopped = "Cancelled"
            break
        outcome = edit_suggestions.prepare_recorded(db, photo_id, media_dir, errors)
        if outcome == "failed" and (reason := _offline(db, photo_id, source_offline_reason)):
            # The volume is gone: this photo did not fail, it was not reached.
            errors.pop()
            stopped = f"Stopped: {reason}"
            break
        counts[outcome] += 1
        done += 1
        run.stages[STAGE]["count"] = done
        run.stages[STAGE]["total"] = total
        run.runner.update_step(
            run.job["id"], STAGE, progress={"current": done, "total": total},
            error_count=counts["failed"],
        )
        run.emit_progress(run.runner, run.job["id"], run.stages, STAGE, "Suggesting edits")
    edit_suggestions.remove_unused_images(db, media_dir)
    left = total - done
    for entry in errors:
        run.errors.append(f"[{STAGE}] Photo {entry['photo_id']}: {entry['error']}")
    if stopped and stopped != "Cancelled":
        run.note(
            f"[{STAGE}] {stopped}. {left} photo{'' if left == 1 else 's'} got no suggested edit; "
            "run Process again, or use Prepare on Highlights, when the photos are reachable."
        )
    run.result["stages"][STAGE] = {**counts, "total": total, "not_reached": left}
    summary = _summary(counts, left) if total else "Nothing to suggest: every top photo, pick and highlight is covered"
    if stopped:
        summary = f"{stopped} ({summary})"
    _finish(
        run, "completed", summary, progress={"current": done, "total": total},
        error_count=counts["failed"],
    )
