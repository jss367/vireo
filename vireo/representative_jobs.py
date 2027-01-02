"""Run review in its own cancellable job after successful processing or identification."""

import logging
import sqlite3
import threading
import weakref
from contextlib import closing

from db import Database
from job_runner.lineage import JobLineage
from representative_review import read, review
from source_volumes import SourceVolumes

log = logging.getLogger(__name__)
# Two jobs may arrive together, e.g. confirmation while processing a card.
# The expensive model passes take turns, keeping both scopes.
LANE = "species-comparison"

# Saving species one after another asks for a comparison each time. Requests
# for changed photos join the job that still waits for its turn, so a card's
# worth of saves is compared once. A job the user paused takes no more.
# ``_joining`` guards every ``_Waiting``; never take it while holding the
# runner's lock.
_joining = threading.Lock()
_waiting = weakref.WeakKeyDictionary()  # runner -> {catalog: _Waiting}


class _Waiting:
    """The changed photos of a comparison that has not begun."""

    def __init__(self, photos):
        self.photos = set(photos)
        self.job_id = None
        self.config = {"species": None, "photos": len(self.photos)}

    def add(self, photos):
        self.photos |= photos
        self.config["photos"] = len(self.photos)


def _start_changed(runner, catalog, touched, launch):
    """Add ``touched`` to the waiting comparison, or ``launch`` one for it."""
    with _joining:
        catalogs = _waiting.setdefault(runner, {})
        waiting = catalogs.get(catalog)
        if waiting is not None and not (
            runner.cancellation_requested(waiting.job_id) or runner.pause_requested(waiting.job_id)
        ):
            waiting.add(touched)
            return waiting.job_id
        waiting = _Waiting(touched)
        waiting.job_id = launch(waiting)
        catalogs[catalog] = waiting
        return waiting.job_id


def _close(runner, catalog, waiting):
    """Stop ``waiting`` from taking more photos and return those it has."""
    with _joining:
        catalogs = _waiting.get(runner, {})
        if catalogs.get(catalog) is waiting:
            del catalogs[catalog]
        return set(waiting.photos)


def start(runner, path, catalog, cache, *, touched=None, species=None, lineage=None):
    """Start a comparison and return its job id.

    ``touched`` limits it to the species of those photos, and may be added to
    a job that is already waiting. ``species`` limits it to one species.
    Without either the whole library is compared, by one job at a time.
    """
    if touched is not None:
        return _start_changed(runner, catalog, set(touched), lambda waiting: runner.start(
            "representatives", _work(runner, path, catalog, cache, waiting=waiting),
            workspace_id=catalog, lineage=lineage, config=waiting.config,
        ))
    work = _work(runner, path, catalog, cache, species=species)
    config = {"species": species, "photos": None}
    if species is not None:
        return runner.start("representatives", work, workspace_id=catalog, lineage=lineage, config=config)
    job_id, _, _ = runner.start_singleton(
        "representatives", work, workspace_id=catalog, singleton_key=catalog, lineage=lineage, config=config,
    )
    return job_id


def _work(runner, path, catalog, cache, *, species=None, waiting=None):
    """The job body. ``waiting`` holds the photos collected up to its turn."""
    def work(job):
        try:
            return compare(job)
        finally:
            # Cancelled before its turn, it must not collect photos for nobody.
            if waiting is not None:
                _close(runner, catalog, waiting)

    def compare(job):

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
            touched = None if waiting is None else _close(runner, catalog, waiting)
            runner.push_event(job["id"], "progress", {"phase": "Finding confirmed species"})
            volumes = SourceVolumes(runner, job, turn.step_aside)
            return review(
                db, cache, turn.checkpoint, progress, touched, species, volumes=volumes, step_aside=turn.step_aside,
            )

    return work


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
