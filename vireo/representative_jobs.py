"""Run review in its own cancellable job after successful processing or identification."""

import logging
import sqlite3
import threading
from contextlib import closing

from db import Database
from job_runner.lineage import JobLineage
from job_runner.work_control import SerializedWork
from representative_review import read, review
from source_volumes import SourceVolumes

log = logging.getLogger(__name__)
# Two jobs may arrive together, e.g. confirmation while processing a card.
# Serialize the expensive model passes, keeping both scopes.
_review_lock = threading.Lock()


def start(runner, path, catalog, cache, *, touched=None, species=None, lineage=None):
    def work(job):

        def progress(done, total, name):
            runner.push_event(
                job["id"],
                "progress",
                dict(phase="Comparing species photos", current=done, total=total, current_file=name, unit="species"),
            )

        with (
            SerializedWork(runner, job["id"], _review_lock) as control,
            closing(Database(path, initialize_schema=False)) as db,
        ):
            db.verify_catalog_key(catalog)
            volumes = SourceVolumes(runner, job, control.checkpoint)
            return review(db, cache, control.checkpoint, progress, touched, species, volumes=volumes)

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
