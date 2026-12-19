"""The Process stage that asks iNaturalist which species are recorded near the run's photos.

After classification, for the run's photos that have a location and a
prediction, this stage fetches the nearby-species lists that are missing or
older than 90 days (``services.species_locations``), so Review can say whether
a predicted species has been recorded near the photo. It is the only place
those requests are made. It changes no prediction, flag or keyword.

With the lists stored it then decides the workspace's location picks for the
run's photos (``services.location_picks``): the regions whose models name
different species, where the list holds one and not the higher-scored other.
That step sends nothing, and the summary says how many subjects it decided.
A list fetched again is stored in one transaction with the removal of the
picks, in any workspace, that it no longer supports, so a run cancelled
between two lists leaves no pick the stored lists contradict.

A request that fails is an error of the run, named with how many locations
were not checked; the stage still ends and the later stages run. Photos with
no location are counted in the summary and are not failures.
"""

from __future__ import annotations

import logging
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

import nearby_species
from services import location_picks, species_locations

if TYPE_CHECKING:
    from db import Database
    from pipeline_stages.context import PipelineRun
    from services.species_locations import Check, Outcome, Survey

log = logging.getLogger(__name__)

STAGE = "location_checks"
# What reading the catalog and storing a fetched list raise. The stage records
# one of these as its own failure, so the step ends failed and the run reports
# it; a request that fails is handled inside ``species_locations.run_checks``.
_STAGE_ERRORS = (sqlite3.Error, OSError, ValueError, TypeError, LookupError, ArithmeticError, RuntimeError)


def _finish(run: PipelineRun, status: str, summary: str, **step: object) -> None:
    run.stages[STAGE]["status"] = status
    run.runner.update_step(
        run.job["id"], STAGE, status="failed" if status == "failed" else "completed",
        summary=summary, **step,
    )
    run.update_stages(run.runner, run.job["id"], run.stages)


def _locations(count: int) -> str:
    return f"{count:,} location{'' if count == 1 else 's'}"


def _nothing_owed_summary(found: Survey) -> str:
    if not found.checks:
        return "Nothing to check: no photo has both a location and a prediction for a kind Vireo checks"
    verb = "was" if found.locations == 1 else "were"
    return (
        f"Nothing to ask iNaturalist: {_locations(found.locations)} {verb} checked "
        f"in the last {species_locations.MAX_AGE_DAYS} days"
    )


def _outcome_summary(outcome: Outcome) -> str:
    checked, total = outcome.locations_checked, outcome.locations
    if outcome.cancelled:
        return f"Cancelled ({checked:,} of {_locations(total)} checked with iNaturalist)"
    if outcome.locations_not_checked:
        return (
            f"{checked:,} of {_locations(total)} checked with iNaturalist; "
            f"{outcome.locations_not_checked:,} not checked because a request failed"
        )
    return f"{_locations(total)} checked with iNaturalist ({outcome.species:,} species listed)"


def _failure_message(outcome: Outcome) -> str:
    """The run's error for requests that failed: how many locations went unchecked, and why."""
    failed = len({check.cell for check in outcome.failed})
    after = ""
    if outcome.cancelled:
        after = ", and the run was cancelled before the rest"
    elif outcome.not_tried:
        after = f", and Vireo stopped asking after {species_locations.STOP_AFTER_FAILURES} failures in a row"
    return (
        f"[{STAGE}] {outcome.locations_not_checked:,} of {_locations(outcome.locations)} were not "
        f"checked with iNaturalist. Requests failed for {failed:,} ({outcome.last_error}){after}. "
        "No new answer was stored for them; run Process again to retry."
    )


def location_checks_stage(run: PipelineRun) -> None:
    """Fetch the nearby-species lists the run's photos are owed.

    Always invoked so the step reaches a terminal status: an aborted run, a
    run with no collection (or one deleted since) and a workspace with the
    checks off mark it skipped, and make no request.
    """
    if run.abort.is_set() or not run.collection_id:
        _finish(run, "skipped", "Skipped")
        return
    try:
        db = run.database_factory(run.db_path)
        db.set_active_workspace(run.workspace_id)
    except (sqlite3.Error, OSError, RuntimeError) as error:
        log.exception("Pipeline location-check stage could not open the catalog")
        run.errors.append(f"[{STAGE}] Fatal: {error}")
        _finish(run, "failed", "Failed", error=str(error))
        return
    with closing(db):
        if not species_locations.checks_enabled(db.effective_config()):
            _finish(run, "skipped", "Skipped: species location checks are off in Settings; nothing was sent to iNaturalist")
            return
        if db.collections.get(run.collection_id) is None:
            # No photos to read: the collection the run worked on was deleted.
            _finish(run, "skipped", "Skipped: the run's collection no longer exists")
            return
        run.stages[STAGE]["status"] = "running"
        run.runner.update_step(run.job["id"], STAGE, status="running")
        run.update_stages(run.runner, run.job["id"], run.stages)
        try:
            _check_locations(run, db)
        except _STAGE_ERRORS as error:
            log.exception("Pipeline location-check stage failed")
            run.errors.append(f"[{STAGE}] Fatal: {error}")
            _finish(run, "failed", "Failed", error=str(error))


def _decide_picks(run: PipelineRun, db: Database, photo_ids: list[int]) -> int:
    """Decide the run's location picks from the stored lists; no request is made.

    Returns how many subjects of the run's photos the lists decide in this
    workspace: 0 with the setting off, and 0 for a run cancelled by now,
    both of which leave the stored picks alone.
    """
    if run.control.should_abort(run.abort):
        return 0
    return location_picks.decide(db, photo_ids)


def _check_locations(run: PipelineRun, db: Database) -> None:
    excluded = set(run.params.exclude_photo_ids or ())
    photo_ids = [pid for pid in db.collections.photo_ids(run.collection_id) if pid not in excluded]
    found = species_locations.survey(db, photo_ids)
    total = len(found.owed)
    no_location = species_locations.no_location_note(found.no_location).rstrip(".")
    counts = {
        "photos": found.photos, "no_location": found.no_location,
        "locations": found.owed_locations, "requests": total,
    }
    if not total:
        picks = {"location_picks": _decide_picks(run, db, photo_ids), "location_picks_withdrawn": 0}
        run.result["stages"][STAGE] = {**counts, "checked": 0, "not_checked": 0, "species": 0, **picks}
        _finish(run, "completed", "; ".join(filter(None, [
            _nothing_owed_summary(found), no_location, nearby_species.picks_summary(picks["location_picks"]),
        ])))
        return

    def on_progress(done: int, of: int) -> None:
        run.stages[STAGE]["count"] = done
        run.stages[STAGE]["total"] = of
        run.runner.update_step(run.job["id"], STAGE, progress={"current": done, "total": of})
        run.emit_progress(run.runner, run.job["id"], run.stages, STAGE, "Checking species near photo locations")

    withdrawn = 0

    def on_stored(check: Check) -> None:
        # Picks of any workspace decided from the list just read again are
        # checked against it in the transaction that stores it, so a run
        # cancelled or failed after this list leaves no pick the stored list
        # does not support.
        nonlocal withdrawn
        withdrawn += location_picks.revalidate(db, [check])

    outcome = species_locations.run_checks(
        db, found.owed, should_stop=lambda: run.control.should_abort(run.abort),
        on_progress=on_progress, on_stored=on_stored,
    )
    # A cancelled run decides no new pick; the ones its lists still support stay.
    picks = {"location_picks": _decide_picks(run, db, photo_ids), "location_picks_withdrawn": withdrawn}
    run.result["stages"][STAGE] = {
        **counts, "checked": outcome.locations_checked, "not_checked": outcome.locations_not_checked,
        "species": outcome.species, "requests_failed": len(outcome.failed),
        "requests_not_made": len(outcome.not_tried), **picks,
    }
    if outcome.failed:
        run.errors.append(_failure_message(outcome))
    _finish(
        run, "completed", "; ".join(filter(None, [
            _outcome_summary(outcome), no_location, nearby_species.picks_summary(picks["location_picks"]),
        ])),
        progress={"current": len(outcome.checked) + len(outcome.failed), "total": total},
        error_count=len(outcome.failed),
    )
