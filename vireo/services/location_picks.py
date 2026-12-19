"""Location picks: letting the nearby-species lists decide between a region's models.

When the classifier models of one region name different species, the
highest-scored guess is not on iNaturalist's list for the photo's grid cell
and exactly one of the species they name is, the workspace shows the species
on the list. The rule is ``nearby_species.decide_pick``; this module applies
it to stored rows and keeps the answers in ``location_picks``
(``db.location_picks``), which the readers that show one species for a region
order by (``repositories.location_picks``). It makes no request: it reads the
lists ``services.species_locations`` stored.

- ``decide`` decides the picks of a set of photos in the active workspace,
  replacing the ones they had. The Process stage ``location_checks`` calls it
  after the lists are fetched, and the standalone classify job at its end.
- ``revalidate`` re-reads the picks of every workspace that were decided from
  lists a run just fetched again, and removes the ones the rule no longer
  gives.
- ``assess`` says, for a page of regions, what the rule gives now without
  storing anything, so Review can say when the score floor withheld a pick.

Two settings govern it (``repositories.location_picks``): a pick is in force
only while ``species_location_checks`` and ``species_location_picks`` are both
on, which every reader checks at read time, and
``species_location_pick_min_score`` is the lowest score a guess on the list
needs. With either of the first two off ``decide`` stores nothing and leaves
the stored picks alone, so turning them back on shows the same picks.

A pick never outlives its inputs: catalog triggers delete it when a
prediction of its region, a review of one, the photo's position or its
species keywords change (``canonical_schema.location_pick_triggers``).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import nearby_species
from config import config_value
from repositories.location_picks import MIN_SCORE_SETTING, picks_in_force
from services import species_locations
from species_identity import SpeciesResolver
from sql_chunks import chunked

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict

#: Photos read at a time: a run can cover a whole catalog.
_PHOTO_CHUNK = 2000
#: The lists are read whatever a workspace's settings say; its readers apply them.
_CHECKS_ON = {species_locations.SETTING: True}


def min_score(config: Mapping[str, Any] | None) -> float:
    """The lowest score a guess on the list needs, from the effective settings."""
    return float(config_value(config, MIN_SCORE_SETTING))


class _Region:
    """One region's model guesses and where its photo's lists are stored."""

    def __init__(self, photo_id: int, cell: str, settled: bool) -> None:
        self.photo_id = photo_id
        self.cell = cell
        self.settled = settled
        self.candidates: list[nearby_species.PickCandidate] = []
        self.rows: dict[int, JsonDict] = {}

    def decision(self, floor: float) -> nearby_species.PickDecision | None:
        return nearby_species.decide_pick(self.candidates, floor, settled=self.settled)


def _regions(
    db: Database, workspace_id: int, photo_ids: Iterable[int], detector_floor: float = 0.0,
    nearby: species_locations.NearbySpecies | None = None, resolver: SpeciesResolver | None = None,
) -> dict[int, _Region]:
    """``{detection_id: region}`` for the located photos' regions whose models disagree.

    ``detector_floor`` leaves out the regions the workspace's readers hide.
    ``nearby`` and ``resolver`` are a page's own, already holding the photos'
    positions and lists; without them they are read here.
    """
    rows = db.location_picks.candidates(workspace_id, photo_ids, detector_floor)
    if not rows:
        return {}
    resolver = resolver or SpeciesResolver(db=db)
    nearby = nearby or species_locations.NearbySpecies(db, rows, _CHECKS_ON, resolver)
    regions: dict[int, _Region] = {}
    for row in rows:
        cell = nearby.cell(row["photo_id"])
        if cell is None:
            continue
        result = nearby.result(row) or {}
        region = regions.setdefault(
            row["detection_id"], _Region(row["photo_id"], cell.key, bool(row["settled"])),
        )
        region.rows[row["id"]] = row
        region.candidates.append(nearby_species.PickCandidate(
            prediction_id=row["id"], species=resolver.prediction(row).key,
            score=float(row["confidence"] or 0.0),
            state=result.get("state", nearby_species.UNKNOWN), group=result.get("taxon_group"),
        ))
    return regions


def decide(db: Database, photo_ids: Iterable[int]) -> int:
    """Decide the active workspace's picks for the photos; returns how many they now have.

    A region the rule no longer decides loses its pick, and one it decides
    the same way keeps the pick it has. Regions under the workspace's
    detector floor, and ones the reviewer rejected, are not decided. With
    the settings off nothing is read or written.
    """
    config = db.effective_config()
    if not picks_in_force(config):
        return 0
    workspace_id = db.require_workspace_id()
    floor = min_score(config)
    detector_floor = float(config_value(config, "detector_confidence"))
    decided_at = datetime.now(UTC).isoformat(timespec="seconds")
    stored = 0
    for chunk in chunked(sorted(set(photo_ids)), _PHOTO_CHUNK):
        picks = []
        # The writer lock is held from the read to the write: a position,
        # prediction or review change that commits in between would delete
        # nothing, and the pick decided from the older values would be stored
        # after it. The block reads the catalog only, so the lock is short.
        with db.transaction(immediate=True, retry_busy=True):
            for detection_id, region in _regions(db, workspace_id, chunk, detector_floor).items():
                decision = region.decision(floor)
                if decision is None or decision.withheld or decision.chosen.group is None:
                    continue
                picks.append({
                    "detection_id": detection_id, "photo_id": region.photo_id,
                    "prediction_id": decision.chosen.prediction_id,
                    "displaced_prediction_id": decision.displaced.prediction_id,
                    "cell": region.cell, "taxon_group": decision.chosen.group,
                    "min_score": floor, "decided_at": decided_at,
                })
            db.location_picks.replace(workspace_id, chunk, picks)
        stored += len(picks)
    return stored


def revalidate(db: Database, checks: Iterable[species_locations.Check]) -> int:
    """Remove the picks the lists just fetched again no longer support; returns how many.

    Every workspace's picks in those lists' cells are read against the rule
    again, each with the score floor it was decided under: a third model's
    guess in another taxon group is part of the decision, so a list of any
    group at the cell can end a pick. A pick stays only when the rule still
    chooses the same guess over the same one. Nothing is added: a workspace
    gains picks at its own run.
    """
    stored = db.location_picks.in_cells({check.cell.key for check in checks})
    by_workspace: dict[int, list[JsonDict]] = {}
    for pick in stored:
        by_workspace.setdefault(pick["workspace_id"], []).append(pick)
    gone: list[tuple[int, int]] = []
    for workspace_id, picks in by_workspace.items():
        for chunk in chunked(picks, _PHOTO_CHUNK):
            regions = _regions(db, workspace_id, {pick["photo_id"] for pick in chunk})
            for pick in chunk:
                region = regions.get(pick["detection_id"])
                decision = region.decision(pick["min_score"]) if region is not None else None
                if (
                    decision is None or decision.withheld
                    or decision.chosen.prediction_id != pick["prediction_id"]
                    or decision.displaced.prediction_id != pick["displaced_prediction_id"]
                ):
                    gone.append((workspace_id, pick["detection_id"]))
    if gone:
        with db.transaction():
            db.location_picks.delete(gone)
    return len(gone)


def row_sentence(row: Any) -> str | None:  # a ``sqlite3.Row`` or a dict
    """The sentence for a reader's row that a pick chose, or None for any other row.

    ``row`` comes from a reader that selects
    ``repositories.location_picks.displaced_columns``: its ``species``,
    ``confidence`` and model, and the guess it was shown in place of.
    """
    if row is None or row["displaced_species"] is None:
        return None
    keys = row.keys()
    model = row["classifier_model"] if "classifier_model" in keys else row["model"]
    return nearby_species.explain_pick(
        nearby_species.PickGuess(str(row["species"]), str(model), float(row["confidence"] or 0.0)),
        nearby_species.PickGuess(
            str(row["displaced_species"]), str(row["displaced_model"]),
            float(row["displaced_confidence"] or 0.0),
        ),
    )


def _guess(row: Mapping[str, Any]) -> nearby_species.PickGuess:
    return nearby_species.PickGuess(
        str(row["species"]), str(row.get("classifier_model", row.get("model"))),
        float(row["confidence"] or 0.0),
    )


def assess(
    db: Database, photo_ids: Iterable[int], config: Mapping[str, Any] | None,
    nearby: species_locations.NearbySpecies | None = None, resolver: SpeciesResolver | None = None,
) -> dict[int, JsonDict]:
    """``{detection_id: withheld}`` for the regions whose pick the score floor withholds.

    What the rule gives now for the active workspace, read and not stored:
    only the regions where everything but the score holds, each with the two
    guesses as ``nearby_species.PickGuess`` (``chosen``, ``displaced``) and
    the floor (``min_score``). Empty with the settings off. ``nearby`` and
    ``resolver`` are the page's own, built for these photos.
    """
    if not picks_in_force(config):
        return {}
    floor = min_score(config)
    withheld: dict[int, JsonDict] = {}
    regions = _regions(
        db, db.require_workspace_id(), photo_ids, float(config_value(config, "detector_confidence")),
        nearby, resolver,
    )
    for detection_id, region in regions.items():
        decision = region.decision(floor)
        if decision is not None and decision.withheld:
            withheld[detection_id] = {
                "chosen": _guess(region.rows[decision.chosen.prediction_id]),
                "displaced": _guess(region.rows[decision.displaced.prediction_id]),
                "min_score": floor,
            }
    return withheld
