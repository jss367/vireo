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

``prediction_taxa`` is the one read of other tables: the class and kingdom of
every stored prediction of a set of photos, which decides the taxon groups a
photo's cell is checked for.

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

    def prediction_taxa(self, photo_ids: Iterable[int]) -> list[sqlite3.Row]:
        """Distinct ``(photo_id, taxonomy_class, taxonomy_kingdom)`` of the photos' predictions.

        Every stored prediction counts, whatever its label set, review status
        or workspace, so the groups read here cover the groups any reader of
        those predictions derives.
        """
        return self.conn.execute(
            """SELECT DISTINCT d.photo_id, pr.taxonomy_class, pr.taxonomy_kingdom
               FROM detections d
               JOIN predictions pr ON pr.detection_id = d.id
               WHERE d.photo_id IN (SELECT value FROM json_each(?))""",
            (_json_list(int(photo_id) for photo_id in photo_ids),),
        ).fetchall()
