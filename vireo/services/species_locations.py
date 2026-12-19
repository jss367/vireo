"""Nearby-species checks: has iNaturalist recorded a predicted species near the photo?

For each photo with a location and a prediction, Vireo keeps iNaturalist's
list of the species with research-grade observations around the photo's grid
cell (``location_cells``: the position rounded to half a degree, so no photo's
coordinates are sent), one list per taxon group its predictions belong to.
The lists are in ``location_checklists`` (``db.location_checklists``).

Which group a prediction is in is decided in one place, ``TaxonGroups.place``:
by the class and kingdom stored on the prediction, and when those place it
nowhere (a row stored without them, or a custom label whose stored ranks are
a guess), by the class and kingdom of its taxon in the catalog's ``taxa``
tree. ``survey`` and ``NearbySpecies`` both call it with the prediction's
row, so a page never names a group the Process run would not fetch.

Three callers, each with its own part:

- ``survey`` says which lists a set of photos calls for and which of those
  are missing or older than ``MAX_AGE_DAYS``. It reads the catalog only. The
  Process plan describes it with ``plan_entry``.
- ``run_checks`` fetches the owed lists. It is the only function here that
  makes a request, and only the Process stage
  (``pipeline_stages.location_checks``) calls it.
- ``NearbySpecies`` answers, for a prediction, ``recorded_nearby``,
  ``not_recorded_nearby`` or ``unknown`` with the reason, from the stored
  lists. A ``not_recorded_nearby`` answer also names the species of the same
  genus that are on the list (``nearby_relatives``). Opening Review or a
  photo reaches only this.

The ``species_location_checks`` setting (global, with a workspace override)
turns all of it off: no request, and no nearby-species result on a page.

A result is context. Nothing here orders, hides, relabels or accepts a
prediction, and "not recorded" never excludes a species. It has two effects
outside the evidence it is shown in. One is a review reason:
``services.prediction_evidence`` gives a pending prediction that is
``not_recorded_nearby`` the reason ``nearby_species.NOT_RECORDED_REASON``,
which lists its card under Review's Questionable detections. The other is a
location pick (``services.location_picks``): where two models disagree on a
region, the stored results can decide which model's species Highlights and
the pages sharing its pick show, under a setting of its own.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode

import nearby_species
from config import config_value
from labels import SpeciesCountsUnavailable, fetch_species_near
from location_cells import RADIUS_KM, Cell, cell_for
from repositories.location_checklists import PREDICTION_KIND_COLUMNS
from species_identity import SpeciesResolver, resolved_prediction_taxonomy

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict
    from species_identity import SpeciesIdentity

log = logging.getLogger(__name__)

SETTING = "species_location_checks"
#: A stored list older than this is fetched again by the next Process run.
MAX_AGE_DAYS = 90
#: Wait between requests to iNaturalist, which asks clients to stay near one a second.
REQUEST_PAUSE_SECONDS = 1.0
#: Failed requests in a row after which a run stops asking: iNaturalist or the
#: network is down, and each further request would wait out its own retries.
STOP_AFTER_FAILURES = 2


def checks_enabled(config: Mapping[str, Any] | None) -> bool:
    """Whether the effective settings allow asking iNaturalist about locations."""
    return bool(config_value(config, SETTING))


@dataclass(frozen=True, order=True)
class Check:
    """One list a photo calls for: a grid cell and a taxon group."""

    cell: Cell
    group: str


@dataclass(frozen=True)
class Survey:
    """What a set of photos needs checked.

    ``photos`` counts the photos with a prediction, ``no_location`` those of
    them with no usable position. ``checks`` are the lists the others call
    for and ``owed`` the ones not stored or older than ``MAX_AGE_DAYS``.
    """

    photos: int = 0
    no_location: int = 0
    checks: tuple[Check, ...] = ()
    owed: tuple[Check, ...] = ()

    @property
    def locations(self) -> int:
        return len({check.cell for check in self.checks})

    @property
    def owed_locations(self) -> int:
        return len({check.cell for check in self.owed})


def _is_owed(state: Mapping[str, Any] | None, now: datetime) -> bool:
    if state is None or not state["fetched_at"]:
        return True
    try:
        fetched = datetime.fromisoformat(state["fetched_at"])
    except ValueError:
        return True
    if fetched.tzinfo is None:
        fetched = fetched.replace(tzinfo=UTC)
    return now - fetched > timedelta(days=MAX_AGE_DAYS)


def _kind(row: Mapping[str, Any]) -> tuple[Any, ...]:
    """The values of a prediction row that decide its taxon group.

    A catalog row names its model ``classifier_model``; the prediction
    listings name it ``model``.
    """
    return (
        row.get("species"), row.get("scientific_name"), row.get("source_taxon_id"),
        row.get("labels_fingerprint"), row.get("classifier_model", row.get("model")),
        row.get("taxonomy_class"), row.get("taxonomy_kingdom"),
    )


class TaxonGroups:
    """The taxon group of a prediction, decided the same way for every caller.

    The class and kingdom a reader may show for the row
    (``resolved_prediction_taxonomy``) decide first. When they name nothing
    (``group_unknown``), the prediction's taxon is found in the ``taxa``
    tree, by iNaturalist taxon id and then by ``nearby_species.lineage_names``,
    and its class and kingdom decide. A name that belongs to taxa of
    different kinds decides nothing.

    ``prepare`` reads the lineages of a whole set of rows in one statement;
    ``place`` on a row that was not prepared reads its own.
    """

    def __init__(self, db: Database, resolver: SpeciesResolver) -> None:
        self._db = db
        self._resolver = resolver
        self._placed: dict[tuple[Any, ...], nearby_species.Placement] = {}
        self._by_id: dict[int, nearby_species.Placement] = {}
        self._by_name: dict[str, set[nearby_species.Placement]] = {}
        self._asked: set[int | str] = set()

    def prepare(self, rows: Iterable[Mapping[str, Any]]) -> None:
        """Decide the group of every row, with one lineage read for those that need it."""
        pending: dict[tuple[Any, ...], tuple[int | None, tuple[str, ...]]] = {}
        for row in rows:
            kind = _kind(row)
            if kind in self._placed or kind in pending:
                continue
            taxonomy = resolved_prediction_taxonomy(row, self._resolver)
            stored = nearby_species.place(taxonomy.get("taxonomy_class"), taxonomy.get("taxonomy_kingdom"))
            if stored.reason != "group_unknown":
                self._placed[kind] = stored
                continue
            identity = self._resolver.prediction(row)
            pending[kind] = identity.taxon_id, nearby_species.lineage_names(identity.scientific_name)
        if not pending:
            return
        self._read_lineages(pending.values())
        for kind, (taxon_id, names) in pending.items():
            self._placed[kind] = self._from_lineage(taxon_id, names)

    def place(self, row: Mapping[str, Any]) -> nearby_species.Placement:
        """The group ``row`` is checked in, or why it is in none."""
        kind = _kind(row)
        if kind not in self._placed:
            self.prepare([row])
        return self._placed[kind]

    def _read_lineages(self, wanted: Iterable[tuple[int | None, tuple[str, ...]]]) -> None:
        ids: set[int] = set()
        names: set[str] = set()
        for taxon_id, taxon_names in wanted:
            if taxon_id is not None:
                ids.add(taxon_id)
            names.update(taxon_names)
        ids -= self._asked
        names -= self._asked
        if not ids and not names:
            return
        self._asked |= ids | names
        for row in self._db.taxa.lineages(ids, names):
            placement = nearby_species.place(row["class_name"], row["kingdom_name"])
            if row["taxon_id"] is not None:
                self._by_id[row["taxon_id"]] = placement
            self._by_name.setdefault(row["scientific_name"], set()).add(placement)

    def _from_lineage(self, taxon_id: int | None, names: tuple[str, ...]) -> nearby_species.Placement:
        unknown = nearby_species.Placement(None, "group_unknown")
        if taxon_id is not None and taxon_id in self._by_id:
            return self._by_id[taxon_id]
        for name in names:
            found = self._by_name.get(name)
            if found:
                # Two taxa share the name: only an answer they agree on is one.
                return next(iter(found)) if len(found) == 1 else unknown
        return unknown


def survey(db: Database, photo_ids: Iterable[int], now: datetime | None = None) -> Survey:
    """Which lists the photos' predictions call for, and which are owed. No request is made."""
    kinds = db.location_checklists.prediction_kinds(photo_ids)
    rows = [dict(zip(PREDICTION_KIND_COLUMNS, kind, strict=True)) for kind in kinds]
    taxon_groups = TaxonGroups(db, SpeciesResolver(db=db))
    taxon_groups.prepare(rows)
    groups: dict[int, set[str]] = {}
    for row, photos in zip(rows, kinds.values(), strict=True):
        group = taxon_groups.place(row).group
        for photo_id in photos:
            found = groups.setdefault(photo_id, set())
            if group is not None:
                found.add(group)
    positions = db.locations.effective_coordinates(groups)
    checks: set[Check] = set()
    no_location = 0
    for photo_id, photo_groups in groups.items():
        position = positions.get(photo_id)
        cell = cell_for(*position) if position else None
        if cell is None:
            no_location += 1
            continue
        checks.update(Check(cell, group) for group in photo_groups)
    states = db.location_checklists.states({check.cell.key for check in checks})
    moment = now or datetime.now(UTC)
    ordered = tuple(sorted(checks))
    owed = tuple(
        check for check in ordered if _is_owed(states.get((check.cell.key, check.group)), moment)
    )
    return Survey(photos=len(groups), no_location=no_location, checks=ordered, owed=owed)


def _plural(count: int, noun: str = "location") -> str:
    return f"{count:,} {noun}{'' if count == 1 else 's'}"


def no_location_note(count: int) -> str:
    """The sentence for photos left out because they have no position, or ''."""
    if not count:
        return ""
    verb = "has" if count == 1 else "have"
    return f"{_plural(count, 'photo')} with predictions {verb} no location and cannot be checked."


#: What the stage does with the stored lists once it has them, by whether
#: location picks are on. No count: the lists the run fetches decide it.
PICKS_PLAN_NOTES = {
    True: (
        "The stored lists then decide which species Highlights shows for a subject whose models "
        "disagree, where the higher-scored species is not on the list and the other one is; "
        "that step sends nothing."
    ),
    False: "The lists will not decide between models: that setting is off.",
}


def plan_entry(found: Survey | None, *, classify_will_run: bool, picks: bool | None = None) -> JsonDict:
    """The Process plan's entry: what the run's location-check stage will do.

    ``found`` is ``survey`` of the run's photos, or None when the checks are
    off. A run that classifies first changes which lists are needed, so its
    entry gives the count for the predictions stored so far and says so.
    ``picks`` says whether location picks are on, which adds one sentence
    about what the stage does with the lists (``PICKS_PLAN_NOTES``).
    """
    if found is None:
        return {
            "state": "will-skip",
            "summary": "Off: Species location checks are off in Settings. Nothing is sent to iNaturalist.",
        }
    entry = _checks_plan_entry(found, classify_will_run=classify_will_run)
    if picks is not None:
        entry["summary"] = f"{entry['summary']} {PICKS_PLAN_NOTES[picks]}"
    return entry


def _checks_plan_entry(found: Survey, *, classify_will_run: bool) -> JsonDict:
    """The entry for the requests alone: which lists the run will ask for."""
    detail = {
        "locations": found.owed_locations, "requests": len(found.owed),
        "no_location": found.no_location,
    }
    note = no_location_note(found.no_location)
    asks = "ask iNaturalist which species have research-grade observations near"
    if classify_will_run:
        # The lists needed are known only once the run has classified, so
        # this says which locations will be asked about, not how many.
        summary = (
            f"After classification, will {asks} each photo location not checked in the last "
            f"{MAX_AGE_DAYS} days, rounded to a half-degree grid."
        )
        so_far = (
            f"The predictions stored so far need {_plural(found.owed_locations)} checked; "
            "this run's classification can change that."
            if found.owed else
            "The predictions stored so far need none; this run's classification can change that."
        )
        return {"state": "will-run", "summary": " ".join(filter(None, [summary, so_far, note])), "detail": detail}
    if found.owed:
        groups = ", ".join(sorted({check.group for check in found.owed}))
        summary = (
            f"Will {asks} the photos' locations, each rounded to a half-degree grid: "
            f"{_plural(found.owed_locations)} to check ({groups})."
        )
        return {"state": "will-run", "summary": " ".join(filter(None, [summary, note])), "detail": detail}
    if not found.checks:
        summary = (
            "Nothing to check: no photo here has both a location and a prediction for a kind of "
            "animal or plant Vireo checks."
        )
        return {"state": "will-skip", "summary": " ".join(filter(None, [summary, note])), "detail": detail}
    summary = (
        f"Nothing to ask iNaturalist: the {_plural(found.locations)} these photos need "
        f"{'was' if found.locations == 1 else 'were'} checked in the last {MAX_AGE_DAYS} days."
    )
    return {"state": "done-prior", "summary": " ".join(filter(None, [summary, note])), "detail": detail}


@dataclass
class Outcome:
    """What ``run_checks`` did with the owed lists."""

    owed: tuple[Check, ...] = ()
    checked: list[Check] = field(default_factory=list)
    failed: list[Check] = field(default_factory=list)
    not_tried: list[Check] = field(default_factory=list)
    species: int = 0
    last_error: str = ""
    cancelled: bool = False

    @property
    def locations(self) -> int:
        return len({check.cell for check in self.owed})

    @property
    def locations_checked(self) -> int:
        """Locations every owed list of which arrived."""
        missed = {check.cell for check in (*self.failed, *self.not_tried)}
        return len({check.cell for check in self.checked} - missed)

    @property
    def locations_not_checked(self) -> int:
        return self.locations - self.locations_checked


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _fetch_and_store(
    db: Database, check: Check, outcome: Outcome, on_stored: Callable[[Check], None] | None,
) -> bool:
    """Fetch one list and store it, or store why it could not be fetched.

    ``on_stored(check)`` runs in the transaction that stores a complete
    answer, so what a caller derives from the list changes with it or not at
    all.
    """
    cell = check.cell
    asked = {"latitude": cell.latitude, "longitude": cell.longitude, "radius_km": RADIUS_KM}
    try:
        species = fetch_species_near(
            cell.latitude, cell.longitude, RADIUS_KM, check.group,
            pause_seconds=REQUEST_PAUSE_SECONDS,
        )
    except SpeciesCountsUnavailable as error:
        log.warning("Nearby-species list for %s (%s) was not fetched: %s", cell.key, check.group, error)
        with db.transaction():
            db.location_checklists.record_failure(
                cell.key, check.group, error=str(error), attempted_at=_now(), **asked,
            )
        outcome.failed.append(check)
        outcome.last_error = str(error)
        return False
    with db.transaction():
        db.location_checklists.store(cell.key, check.group, species=species, fetched_at=_now(), **asked)
        if on_stored is not None:
            on_stored(check)
    outcome.checked.append(check)
    outcome.species += len(species)
    return True


def run_checks(
    db: Database, owed: Iterable[Check], *, should_stop: Callable[[], bool],
    on_progress: Callable[[int, int], None], on_stored: Callable[[Check], None] | None = None,
) -> Outcome:
    """Fetch the owed lists from iNaturalist, one request sequence per list.

    A list that cannot be fetched whole is recorded as failed and the run
    goes on; after ``STOP_AFTER_FAILURES`` failures in a row it stops asking
    and the rest are ``not_tried``. ``should_stop`` is read before each list
    (a cancelled run); ``on_progress(done, total)`` after each.
    ``on_stored(check)`` runs inside the transaction that stores each
    complete answer: a list read again and the stored location picks it no
    longer supports change together, whether or not the run reaches its end.
    """
    outcome = Outcome(owed=tuple(owed))
    failures_in_a_row = 0
    for index, check in enumerate(outcome.owed):
        if should_stop():
            outcome.cancelled = True
        if outcome.cancelled or failures_in_a_row >= STOP_AFTER_FAILURES:
            outcome.not_tried = list(outcome.owed[index:])
            break
        if index and REQUEST_PAUSE_SECONDS:
            time.sleep(REQUEST_PAUSE_SECONDS)
        failures_in_a_row = 0 if _fetch_and_store(db, check, outcome, on_stored) else failures_in_a_row + 1
        on_progress(index + 1, len(outcome.owed))
    return outcome


def _checked_url(state: Mapping[str, Any], group: str, taxon_id: int | None) -> str:
    """iNaturalist's own page for the request Vireo made, for one taxon or the whole list."""
    query: dict[str, Any] = {
        "lat": state["latitude"], "lng": state["longitude"], "radius": state["radius_km"],
        "quality_grade": "research",
        "taxon_id": taxon_id if taxon_id is not None else nearby_species.TAXON_GROUPS[group]["id"],
    }
    if taxon_id is None:
        query["view"] = "species"
    return "https://www.inaturalist.org/observations?" + urlencode(query)


def _unknown(reason: str, **words: str) -> JsonDict:
    return {
        "state": nearby_species.UNKNOWN, "reason": reason,
        "explanation": nearby_species.explain_unknown(reason, **words),
    }


def _relatives_fields(relatives: nearby_species.Relatives) -> JsonDict:
    """A not-recorded result's ``nearby_relatives``, with the total when the list holds more."""
    fields: JsonDict = {"nearby_relatives": [{
        "taxon_id": entry.get("taxon_id"), "scientific_name": entry["scientific_name"],
        "common_name": entry.get("common_name"), "observation_count": entry["count"],
    } for entry in relatives.species]}
    if relatives.total > len(relatives.species):
        fields["nearby_relatives_total"] = relatives.total
    return fields


class NearbySpecies:
    """What the stored lists say about a page of prediction rows.

    Built once for the page: one read of the photos' positions, one of the
    stored lists' states, one of the lineages ``TaxonGroups`` needs for the
    located photos' rows, and one of each list a prediction is read against.
    It makes no request.

    ``predictions`` holds every row ``result`` will be asked about: the
    page's rows and the other models' candidates for their regions, which are
    on the same photos and so add no read of positions or states.
    """

    def __init__(
        self, db: Database, predictions: Iterable[Mapping[str, Any]],
        config: Mapping[str, Any] | None, resolver: SpeciesResolver,
    ) -> None:
        self._db = db
        self._resolver = resolver
        self.enabled = checks_enabled(config)
        rows = list(predictions)
        ids = list(dict.fromkeys(row["photo_id"] for row in rows))
        self._positions: dict[int, JsonDict] = (
            db.locations.get_effective(ids, verify_workspace=False) if ids else {}
        )
        self._cells = {
            photo_id: cell for photo_id, position in self._positions.items()
            if (cell := cell_for(position["latitude"], position["longitude"])) is not None
        }
        self._states = (
            db.location_checklists.states({cell.key for cell in self._cells.values()})
            if self.enabled else {}
        )
        self._checked_cells = {cell for cell, _group in self._states}
        self._groups = TaxonGroups(db, resolver)
        if self.enabled:
            self._groups.prepare(row for row in rows if row["photo_id"] in self._cells)
        self._lists: dict[tuple[str, str], nearby_species.Checklist | None] = {}
        self._results: dict[tuple[Cell, SpeciesIdentity, nearby_species.Placement], JsonDict] = {}

    def position(self, photo_id: int) -> JsonDict | None:
        """The photo's effective position (``db.locations.get_effective``), or None."""
        return self._positions.get(photo_id)

    def cell(self, photo_id: int) -> Cell | None:
        """The grid cell the photo's lists are stored under, or None without a position."""
        return self._cells.get(photo_id)

    def result(self, prediction: Mapping[str, Any]) -> JsonDict | None:
        """The nearby-species result for one prediction row of the page.

        With the checks off the answer is ``checks_off`` for every photo,
        located or not. Otherwise None means the photo has no position.
        """
        if not self.enabled:
            return _unknown("checks_off")
        cell = self._cells.get(prediction["photo_id"])
        if cell is None:
            return None
        key = cell, self._resolver.prediction(prediction), self._groups.place(prediction)
        cached = self._results.get(key)
        if cached is None:
            cached = self._results[key] = self._assess(*key)
        return cached

    def _checklist(self, cell: Cell, group: str) -> nearby_species.Checklist | None:
        key = (cell.key, group)
        if key not in self._lists:
            species = self._db.location_checklists.species(*key)
            self._lists[key] = None if species is None else nearby_species.Checklist(species)
        return self._lists[key]

    def _assess(self, cell: Cell, identity: SpeciesIdentity, placement: nearby_species.Placement) -> JsonDict:
        group = placement.group
        if group is None:
            return _unknown(placement.reason, named=placement.named)
        state = self._states.get((cell.key, group))
        checklist = self._checklist(cell, group) if state and state["fetched_at"] else None
        if state is None or (state["fetched_at"] and checklist is None):
            reason = "group_not_checked" if cell.key in self._checked_cells else "not_checked"
            return {**_unknown(reason, group=group), "taxon_group": group}
        if checklist is None:
            failed = _unknown(
                "fetch_failed", group=group, date=nearby_species.local_date(state["attempted_at"]),
            )
            return {**failed, "taxon_group": group, "attempted_at": state["attempted_at"]}
        finding = checklist.find(identity)
        relatives = checklist.relatives(identity) if finding.state == nearby_species.NOT_RECORDED else None
        return self._found(finding, state, group, relatives)

    def _found(
        self, finding: nearby_species.Finding, state: Mapping[str, Any], group: str,
        relatives: nearby_species.Relatives | None = None,
    ) -> JsonDict:
        """The result for a prediction read against a stored list.

        ``relatives`` is what the list holds of a not-recorded prediction's
        genus; its species go into the result and its sentence into the
        explanation.
        """
        entry = finding.entry
        result: JsonDict = {
            "state": finding.state, "reason": finding.reason, "taxon_group": group,
            "checked_at": state["fetched_at"], "species_listed": state["species_count"],
            "checked": {
                "latitude": state["latitude"], "longitude": state["longitude"],
                "radius_km": state["radius_km"], "taxon_group": group, "quality_grade": "research",
            },
            "checked_url": _checked_url(state, group, entry["taxon_id"] if entry else None),
        }
        if finding.state == nearby_species.UNKNOWN:
            result["explanation"] = nearby_species.explain_unknown(
                finding.reason or "species_unresolved", name=finding.subject, rank=finding.rank,
            )
            return result
        result["explanation"] = nearby_species.explain(
            finding, group=group, species_count=state["species_count"],
            place=nearby_species.where(state["latitude"], state["longitude"], state["radius_km"]),
            checked=nearby_species.local_date(state["fetched_at"]), relatives=relatives,
        )
        if relatives is not None:
            result.update(_relatives_fields(relatives))
        if entry is not None:
            result["observation_count"] = entry["count"]
            result["matched_by"] = finding.matched_by
            result["matched_taxon"] = {
                key: entry.get(key) for key in ("taxon_id", "scientific_name", "common_name", "rank")
            }
        return result
