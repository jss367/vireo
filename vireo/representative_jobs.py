"""Run review in its own cancellable job after successful processing or identification."""

import logging
import sqlite3
from contextlib import closing

from db import Database
from job_runner.lineage import JobLineage
from representative_review import read, review
from source_volumes import SourceVolumes

log = logging.getLogger(__name__)
# Two jobs may arrive together, e.g. confirmation while processing a card.
# The expensive model passes take turns, keeping both scopes.
LANE = "species-comparison"


def start(runner, path, catalog, cache, *, touched=None, species=None, lineage=None):
    def work(job):

        def progress(done, total, name, reused):
            phase = "Comparing species photos"
            if reused:
                phase += f" · Reused results for {reused:,} unchanged species"
            runner.push_event(
                job["id"],
                "progress",
                dict(phase=phase, current=done, total=total, current_file=name, unit="species", reused=reused),
            )

        with (
            runner.turn(job["id"], LANE) as turn,
            closing(Database(path, initialize_schema=False)) as db,
        ):
            db.verify_catalog_key(catalog)
            runner.push_event(job["id"], "progress", {"phase": "Finding confirmed species"})
            volumes = SourceVolumes(runner, job, turn.step_aside)
            return review(
                db, cache, turn.checkpoint, progress, touched, species, volumes=volumes, step_aside=turn.step_aside,
            )

    if touched is None and species is None:
        job_id, _, _ = runner.start_singleton(
            "representatives", work, workspace_id=catalog, singleton_key=catalog, lineage=lineage,
            config={"species": None, "photos": None},
        )
        return job_id
    return runner.start(
        "representatives",
        work,
        workspace_id=catalog,
        lineage=lineage,
        config={"species": species, "photos": len(touched) if touched is not None else None},
    )


def follow(runner, path, catalog, cache, ids, parent=None):
    """Do not turn a completed Process or confirmation into a failed edit."""
    if not ids:
        return None
    try:
        with closing(Database(path, initialize_schema=False)) as db:
            db.verify_catalog_key(catalog)
            if not read(db, "automatic", False):
                return None
        lineage = (
            JobLineage.following(parent)
            if parent
            else JobLineage.system("Check representative photos after a species confirmation.")
        )
        return start(runner, path, catalog, cache, touched=set(ids), lineage=lineage)
    except OSError, sqlite3.Error, RuntimeError, ValueError:
        log.exception("Could not schedule species photo review")
        return None
