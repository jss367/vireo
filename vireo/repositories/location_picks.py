"""Persistence for location picks: where nearby-species lists decide between models.

Owns ``location_picks``: one row per (workspace, detection) saying that the
workspace shows ``prediction_id``, a species on iNaturalist's list for the
photo's grid cell, in place of ``displaced_prediction_id``, the higher-scored
guess of another classifier model whose species is not on that list. The rule
is ``nearby_species.decide_pick``; ``services.location_picks`` applies it.

A stored pick is never read against inputs newer than itself: triggers
(``canonical_schema.location_pick_triggers``) delete it when a prediction of
its region, a review status of one, the photo's position or the photo's
species keywords change, and a Process run decides again.

Every reader that shows one species for a region orders its candidates with
the two fragments here, so they all name the same one:

    f'''... FROM predictions pr ...
        {location_pick_join('pr.detection_id')}
        ...
        ORDER BY {location_pick_order('pr')}'''

``location_pick_join`` binds ``(in force, workspace id)`` at its two ``?``
(one, the first, when the workspace is a column of a correlated query);
``picks_in_force(effective config)`` gives the first, so a workspace with
either setting off reads confidence order at once, with no run.
``DISPLACED_COLUMNS`` adds what a caller needs to say what happened: the
displaced prediction's species, score and model, NULL on every row that is
not a pick.

What stays elsewhere: the rule and its sentences (``nearby_species``), and
deciding when to compute (``services.location_picks``).

No method here commits: the caller owns the transaction.
"""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Iterable, Mapping
from typing import Any

from repositories.prediction_review import prediction_review_join, prediction_review_status
from repositories.retained_regions import retained_region_sql
from settings_source import config_value

CHECKS_SETTING = "species_location_checks"
PICKS_SETTING = "species_location_picks"
MIN_SCORE_SETTING = "species_location_pick_min_score"


def picks_in_force(config: Mapping[str, Any] | None) -> bool:
    """Whether the effective settings let a stored pick decide what is shown.

    Both must be on: the checks (no list is read with them off) and the picks.
    """
    return bool(config_value(config, CHECKS_SETTING)) and bool(config_value(config, PICKS_SETTING))


def _identifier(value: str, *, parts: int = 1) -> str:
    pieces = value.split(".")
    if len(pieces) != parts or any(re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", piece) is None for piece in pieces):
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return value


def location_pick_join(
    detection: str, alias: str = "lp", *, workspace: str = "?", displaced: bool = True,
) -> str:
    """LEFT JOIN the workspace's pick for a detection column, with the displaced prediction.

    Binds ``(in force, workspace id)``; ``workspace`` may instead name a
    qualified column of a correlated query, which leaves the one ``?``. The
    displaced prediction joins as ``<alias>_displaced`` unless ``displaced``
    is False (a reader that only orders by the pick).
    """
    detection = _identifier(detection, parts=2)
    alias = _identifier(alias)
    if workspace != "?":
        workspace = _identifier(workspace, parts=2)
    join = (
        f"LEFT JOIN location_picks {alias} ON ? AND {alias}.workspace_id = {workspace} "
        f"AND {alias}.detection_id = {detection}"
    )
    if displaced:
        join += f" LEFT JOIN predictions {alias}_displaced ON {alias}_displaced.id = {alias}.displaced_prediction_id"
    return join


def location_pick_order(prediction: str = "pr", alias: str = "lp") -> str:
    """ORDER BY terms putting a region's pick first, then the highest score.

    Without a pick (or with the settings off, when the join matches nothing)
    this is the order every reader had: score, then the newer row.
    """
    prediction = _identifier(prediction)
    alias = _identifier(alias)
    return f"({alias}.prediction_id IS {prediction}.id) DESC, {prediction}.confidence DESC, {prediction}.id DESC"


def displaced_columns(prediction: str = "pr", alias: str = "lp") -> str:
    """Select-list columns naming what a pick displaced, NULL on any other row."""
    prediction = _identifier(prediction)
    alias = _identifier(alias)
    chosen = f"{alias}.prediction_id IS {prediction}.id"
    return (
        f"CASE WHEN {chosen} THEN {alias}_displaced.species END AS displaced_species, "
        f"CASE WHEN {chosen} THEN {alias}_displaced.confidence END AS displaced_confidence, "
        f"CASE WHEN {chosen} THEN {alias}_displaced.classifier_model END AS displaced_model"
    )


#: The columns ``displaced_columns`` adds to a reader's rows.
DISPLACED_COLUMNS: tuple[str, ...] = ("displaced_species", "displaced_confidence", "displaced_model")

_SPECIES_KEYWORD = "(k.is_species = 1 OR k.type = 'taxonomy')"


_PICK_WITH_GUESSES = """SELECT lp.detection_id, lp.photo_id, lp.prediction_id, lp.displaced_prediction_id,
                      lp.min_score, lp.decided_at,
                      pr.species, pr.confidence, pr.classifier_model AS model,
                      displaced.species AS displaced_species,
                      displaced.confidence AS displaced_confidence,
                      displaced.classifier_model AS displaced_model
               FROM location_picks lp
               JOIN predictions pr ON pr.id = lp.prediction_id
               JOIN predictions displaced ON displaced.id = lp.displaced_prediction_id"""


def _json_list(values: Iterable[Any]) -> str:
    return json.dumps(list(dict.fromkeys(values)))


class LocationPickRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def candidates(
        self, workspace_id: int, photo_ids: Iterable[int], detector_floor: float = 0.0,
    ) -> list[dict[str, Any]]:
        """Each classifier model's top guess for the regions whose models disagree.

        For every detection of the photos a reader would show (the whole
        frame, or a region at or above ``detector_floor`` the reviewer has
        not rejected): the highest-scored prediction of
        each classifier model that ``workspace_id`` has not rejected, from
        that model's newest label set for the detection (ties to the newer
        row, as every reader breaks them). Only detections whose models name
        more than one species are returned. Rows carry the prediction's
        columns, ``photo_id``, ``status``, and ``settled``: 1 when the
        workspace accepted a prediction of the region or the photo carries a
        species keyword, so the user has already said what it is.
        """
        rows = self.conn.execute(
            f"""WITH region AS (
                   SELECT pr.*, d.photo_id, {prediction_review_status()} AS status,
                          MAX({prediction_review_status()} = 'accepted') OVER (
                              PARTITION BY pr.detection_id
                          ) AS accepted
                   FROM detections d
                   JOIN predictions pr ON pr.detection_id = d.id
                   {prediction_review_join('pr')}
                   WHERE d.photo_id IN (SELECT value FROM json_each(?))
                     AND (d.detector_model = 'full-image'
                          OR ({retained_region_sql('d')}))
               ), current AS (
                   SELECT region.*,
                          ROW_NUMBER() OVER (
                              PARTITION BY region.detection_id, region.classifier_model
                              ORDER BY region.confidence DESC, region.id DESC
                          ) AS model_rank
                   FROM region
                   WHERE region.species IS NOT NULL
                     AND region.status != 'rejected'
                     AND region.labels_fingerprint = (
                         SELECT pr2.labels_fingerprint FROM predictions pr2
                         WHERE pr2.detection_id = region.detection_id
                           AND pr2.classifier_model = region.classifier_model
                         ORDER BY pr2.created_at DESC, pr2.id DESC
                         LIMIT 1
                     )
               ), tops AS (SELECT * FROM current WHERE model_rank = 1)
               SELECT tops.*,
                      (tops.accepted OR EXISTS (
                           SELECT 1 FROM photo_keywords pk
                           JOIN keywords k ON k.id = pk.keyword_id
                           WHERE pk.photo_id = tops.photo_id AND {_SPECIES_KEYWORD}
                       )) AS settled
               FROM tops
               WHERE tops.detection_id IN (
                   SELECT detection_id FROM tops GROUP BY detection_id HAVING COUNT(DISTINCT species) > 1
               )
               ORDER BY tops.detection_id, tops.confidence DESC, tops.id DESC""",
            (workspace_id, _json_list(int(photo_id) for photo_id in photo_ids), detector_floor),
        ).fetchall()
        return [dict(row) for row in rows]

    def replace(self, workspace_id: int, photo_ids: Iterable[int], picks: Iterable[Mapping[str, Any]]) -> None:
        """Make ``picks`` the workspace's picks for the photos, removing their others.

        Each pick names ``detection_id``, ``photo_id``, ``prediction_id``,
        ``displaced_prediction_id``, ``cell``, ``taxon_group``, ``min_score``
        and ``decided_at``. A stored pick that is decided the same way again
        is left as it is, with the date it was first decided, so a run that
        changes nothing writes nothing (and marks no stored ranking).
        """
        wanted = [(
            pick["detection_id"], pick["photo_id"], pick["prediction_id"], pick["displaced_prediction_id"],
            pick["cell"], pick["taxon_group"], pick["min_score"], pick["decided_at"],
        ) for pick in picks]
        self.conn.execute(
            """DELETE FROM location_picks
               WHERE workspace_id = ? AND photo_id IN (SELECT value FROM json_each(?))
                 AND NOT EXISTS (
                     SELECT 1 FROM json_each(?) AS new
                     WHERE json_extract(new.value, '$[0]') = location_picks.detection_id
                       AND json_extract(new.value, '$[2]') = location_picks.prediction_id
                       AND json_extract(new.value, '$[3]') = location_picks.displaced_prediction_id
                       AND json_extract(new.value, '$[4]') = location_picks.cell
                       AND json_extract(new.value, '$[5]') = location_picks.taxon_group
                       AND json_extract(new.value, '$[6]') = location_picks.min_score
                 )""",
            (workspace_id, _json_list(int(photo_id) for photo_id in photo_ids), json.dumps(wanted)),
        )
        self.conn.executemany(
            """INSERT INTO location_picks
                   (workspace_id, detection_id, photo_id, prediction_id, displaced_prediction_id,
                    cell, taxon_group, min_score, decided_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(workspace_id, detection_id) DO NOTHING""",
            [(workspace_id, *pick) for pick in wanted],
        )

    def in_cells(self, cells: Iterable[str]) -> list[dict[str, Any]]:
        """Every workspace's picks of photos in the given cells.

        ``workspace_id``, ``detection_id``, ``photo_id``, the two prediction
        ids and the ``min_score`` each was decided under, so a caller can
        read them against a list that was fetched again. A pick depends on
        the list of every taxon group its region's guesses are in, not only
        the one it names, so the cell alone selects it.
        """
        rows = self.conn.execute(
            """SELECT workspace_id, detection_id, photo_id, prediction_id,
                      displaced_prediction_id, min_score
               FROM location_picks
               WHERE cell IN (SELECT value FROM json_each(?))
               ORDER BY workspace_id, detection_id""",
            (_json_list(cells),),
        ).fetchall()
        return [dict(row) for row in rows]

    def delete(self, picks: Iterable[tuple[int, int]]) -> None:
        """Remove the picks named by ``(workspace id, detection id)``."""
        self.conn.executemany(
            "DELETE FROM location_picks WHERE workspace_id = ? AND detection_id = ?", list(picks),
        )

    def for_photo(self, workspace_id: int, photo_id: int) -> list[dict[str, Any]]:
        """The workspace's picks on one photo's regions, in ``for_detections``' shape."""
        rows = self.conn.execute(
            f"{_PICK_WITH_GUESSES} WHERE lp.workspace_id = ? AND lp.photo_id = ?",
            (workspace_id, photo_id),
        ).fetchall()
        return [dict(row) for row in rows]

    def for_detections(self, workspace_id: int, detection_ids: Iterable[int]) -> dict[int, dict[str, Any]]:
        """``{detection_id: pick}`` for the workspace, each with both guesses.

        The pick's two prediction ids, and each one's ``species``, score and
        ``model`` (``displaced_species``, ``displaced_confidence``,
        ``displaced_model`` for the one replaced). The caller checks
        ``picks_in_force`` first.
        """
        rows = self.conn.execute(
            f"""{_PICK_WITH_GUESSES}
               WHERE lp.workspace_id = ? AND lp.detection_id IN (SELECT value FROM json_each(?))""",
            (workspace_id, _json_list(int(detection_id) for detection_id in detection_ids)),
        ).fetchall()
        return {row["detection_id"]: dict(row) for row in rows}

    def count(self, workspace_id: int) -> int:
        """How many regions of the workspace have a stored pick."""
        return int(self.conn.execute(
            "SELECT COUNT(*) FROM location_picks WHERE workspace_id = ?", (workspace_id,),
        ).fetchone()[0])
