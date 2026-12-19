"""Persistence for nearby-species checklists: what iNaturalist listed near a grid cell.

Owns ``location_checklists``: one row per (grid cell, taxon group) holding the
species iNaturalist listed with research-grade observations around the cell's
center, as a JSON list of ``{taxon_id, scientific_name, common_name, rank,
count}``. ``fetched_at`` is the time of the last complete answer and is NULL
until there is one, so a failed request is never read as "nothing recorded":
``record_failure`` writes ``error`` and ``attempted_at`` and leaves any earlier
answer in place, and ``store`` clears ``error``.

Catalog-wide: an answer describes a place, not a workspace. It is a copy of
what a network service said, kept so pages read it without a request; a
Process run fetches it again when it is old.

``prediction_kinds`` is the one read of other tables: for a set of photos, the
distinct values of the prediction columns that decide a prediction's taxon
group (``PREDICTION_KIND_COLUMNS``) and the photos carrying each, which
decides the taxon groups a photo's cell is checked for.

What stays elsewhere: the grid (``location_cells``), matching a prediction to
an entry (``nearby_species``), and deciding what to fetch and when
(``services.species_locations``).

No method here commits: the caller owns the transaction.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from typing import Any

#: The ``predictions`` columns that decide which taxon group a prediction is
#: in: its stored class and kingdom, and what ``SpeciesResolver.prediction``
#: reads to name its taxon.
PREDICTION_KIND_COLUMNS: tuple[str, ...] = (
    "species", "scientific_name", "source_taxon_id", "labels_fingerprint",
    "classifier_model", "taxonomy_class", "taxonomy_kingdom",
)


def _json_list(values: Iterable[Any]) -> str:
    return json.dumps(list(values))


class LocationChecklistRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def states(self, cells: Iterable[str]) -> dict[tuple[str, str], dict[str, Any]]:
        """``{(cell, taxon_group): row}`` without the species lists, for many cells at once."""
        rows = self.conn.execute(
            """SELECT cell, taxon_group, latitude, longitude, radius_km, species_count,
                      fetched_at, attempted_at, error
               FROM location_checklists
               WHERE cell IN (SELECT value FROM json_each(?))""",
            (_json_list(dict.fromkeys(cells)),),
        ).fetchall()
        return {(row["cell"], row["taxon_group"]): dict(row) for row in rows}

    def species(self, cell: str, taxon_group: str) -> list[dict[str, Any]] | None:
        """The species of one complete answer, or None when there is none."""
        row = self.conn.execute(
            """SELECT species FROM location_checklists
               WHERE cell = ? AND taxon_group = ? AND fetched_at IS NOT NULL""",
            (cell, taxon_group),
        ).fetchone()
        return json.loads(row["species"]) if row else None

    def store(
        self, cell: str, taxon_group: str, *, latitude: float, longitude: float,
        radius_km: int, species: list[dict[str, Any]], fetched_at: str,
    ) -> None:
        """Replace the cell's answer for one taxon group with a complete one."""
        self.conn.execute(
            """INSERT INTO location_checklists
                   (cell, taxon_group, latitude, longitude, radius_km, species,
                    species_count, fetched_at, attempted_at, error)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
               ON CONFLICT(cell, taxon_group) DO UPDATE SET
                   latitude = excluded.latitude, longitude = excluded.longitude,
                   radius_km = excluded.radius_km, species = excluded.species,
                   species_count = excluded.species_count, fetched_at = excluded.fetched_at,
                   attempted_at = excluded.attempted_at, error = NULL""",
            (cell, taxon_group, latitude, longitude, radius_km, json.dumps(species),
             len(species), fetched_at, fetched_at),
        )

    def record_failure(
        self, cell: str, taxon_group: str, *, latitude: float, longitude: float,
        radius_km: int, error: str, attempted_at: str,
    ) -> None:
        """Note a request that gave no complete answer, keeping any earlier answer."""
        self.conn.execute(
            """INSERT INTO location_checklists
                   (cell, taxon_group, latitude, longitude, radius_km, attempted_at, error)
               VALUES (?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(cell, taxon_group) DO UPDATE SET
                   attempted_at = excluded.attempted_at, error = excluded.error""",
            (cell, taxon_group, latitude, longitude, radius_km, attempted_at, error),
        )

    def prediction_kinds(self, photo_ids: Iterable[int]) -> dict[tuple[Any, ...], set[int]]:
        """``{kind: photo ids}`` for the photos' stored predictions.

        A kind is one combination of ``PREDICTION_KIND_COLUMNS``, in that
        order. Every stored prediction counts, whatever its label set, review
        status or workspace, so the kinds read here cover the predictions any
        reader of those photos is shown. A catalog repeats a few thousand
        kinds over hundreds of thousands of rows, so the caller decides a
        group once per kind.
        """
        kinds: dict[tuple[Any, ...], set[int]] = {}
        cursor = self.conn.execute(
            f"""SELECT d.photo_id, {", ".join("pr." + column for column in PREDICTION_KIND_COLUMNS)}
                FROM detections d
                JOIN predictions pr ON pr.detection_id = d.id
                WHERE d.photo_id IN (SELECT value FROM json_each(?))""",
            (_json_list(int(photo_id) for photo_id in photo_ids),),
        )
        for row in cursor:
            kinds.setdefault(row[1:], set()).add(row[0])
        return kinds
