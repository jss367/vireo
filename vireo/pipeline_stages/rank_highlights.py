"""The last stage of a Process run: bring the stored Highlights ranking up to date.

A run changes detections, species and quality for many photos, so the
workspace's stored ranking (``services.highlight_rankings``) is behind when
it ends. Ranking it here means Highlights opens on a stored ranking instead
of computing one while the user waits.
"""

from __future__ import annotations

import logging
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

from services import highlight_rankings

if TYPE_CHECKING:
    from pipeline_stages.context import PipelineRun

log = logging.getLogger(__name__)

STAGE = "rank_highlights"
# What opening the catalog and ranking raise. The stage records one of these
# as its own failure, so the step ends failed and the run reports it; the
# ranking is then computed when Highlights is next opened.
_STAGE_ERRORS = (sqlite3.Error, OSError, ValueError, TypeError, LookupError, ArithmeticError, RuntimeError)


def _finish(run: PipelineRun, status: str, summary: str, **step: object) -> None:
    run.stages[STAGE]["status"] = status
    run.runner.update_step(
        run.job["id"], STAGE, status="failed" if status == "failed" else "completed",
        summary=summary, **step,
    )
    run.update_stages(run.runner, run.job["id"], run.stages)


def rank_highlights_stage(run: PipelineRun) -> None:
    """Rank the workspace's Highlights for the filters it was last shown with.

    Always invoked so the step reaches a terminal status; an aborted run
    marks it skipped and leaves the ranking to the next time Highlights is
    opened.
    """
    if run.abort.is_set():
        _finish(run, "skipped", "Skipped")
        return
    run.stages[STAGE]["status"] = "running"
    run.runner.update_step(run.job["id"], STAGE, status="running")
    run.update_stages(run.runner, run.job["id"], run.stages)
    try:
        db = run.database_factory(run.db_path)
        with closing(db):
            db.set_active_workspace(run.workspace_id)
            outcome = highlight_rankings.refresh(db, retry_busy=True)
    except _STAGE_ERRORS as error:
        log.exception("Pipeline highlight-ranking stage failed")
        run.errors.append(f"[{STAGE}] Fatal: {error}")
        _finish(run, "failed", "Failed", error=str(error))
        return
    run.result["stages"][STAGE] = {"mode": outcome["mode"]}
    _finish(run, "completed", highlight_rankings.OUTCOME_SUMMARIES[outcome["mode"]])
