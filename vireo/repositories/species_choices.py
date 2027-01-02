"""Persistence for species choices: how a species' highlights were ordered.

Owns ``species_choices``, ``species_choice_losers`` and
``species_choice_winners``. A choice is one decision about one photo of a
species, with who decided (``source``) and why (``reason``). Its loser rows
are the photos it was placed ahead of and its winner rows the photos it was
placed behind; each row is one comparison. A choice with neither records
only who highlighted the photo and why.

Catalog-wide, like ``species_representatives`` (the highlights themselves):
a choice is about the photos, not about the library it was made in.
``species`` holds the spelling the highlight rows use
(``KeywordTaxonRepository.resolve_species_display``), which the caller
resolves before writing.

A comparison belongs to its choice's species. The same photos can have
opposite orders for different species. Deleting a photo cascades.

What stays elsewhere: which photos are highlights at all
(``species_representatives``, in ``repositories.species_curation``), the
ranking the comparisons imply (``species_preference``) and the write workflow
that removes contradicted comparisons (``services.species_choices``).

No method here commits: the caller owns the transaction.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from species_preference import Comparison, split_contradictions


class SpeciesChoiceRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def record(
        self, species: str, photo_id: int, loser_ids: Iterable[int] = (),
        source: str | None = None, reason: str | None = None,
        *, winner_ids: Iterable[int] = (),
    ) -> int:
        """Record one choice about ``photo_id``; return its id.

        The photo is placed ahead of ``loser_ids`` and behind ``winner_ids``.
        """
        cur = self.conn.execute(
            """INSERT INTO species_choices (species, photo_id, source, reason)
               VALUES (?, ?, ?, ?)""",
            (species, photo_id, source, reason),
        )
        choice_id = int(cur.lastrowid or 0)
        losers = {int(pid) for pid in loser_ids} - {int(photo_id)}
        winners = {int(pid) for pid in winner_ids} - {int(photo_id)} - losers
        self.conn.executemany(
            "INSERT INTO species_choice_losers (choice_id, photo_id) VALUES (?, ?)",
            [(choice_id, pid) for pid in sorted(losers)],
        )
        self.conn.executemany(
            "INSERT INTO species_choice_winners (choice_id, photo_id) VALUES (?, ?)",
            [(choice_id, pid) for pid in sorted(winners)],
        )
        return choice_id

    def comparisons(self, species: str) -> list[Comparison]:
        """One species' comparisons, oldest choice first."""
        return self.comparisons_by_species(species).get(species, [])

    def comparisons_by_species(self, species: str | set[str] | None = None) -> dict[str, list[Comparison]]:
        """Read both sides of each choice in one query, keeping orders independent."""
        if isinstance(species, set):
            where = "WHERE c.species IN (SELECT value FROM json_each(?))"
            species = json.dumps(sorted(species))
        else:
            where = "WHERE c.species = ?" if species is not None else ""
        rows = self.conn.execute(
            f"""SELECT c.species, c.id, c.photo_id, l.photo_id
                FROM species_choices c
                JOIN species_choice_losers l ON l.choice_id = c.id
                {where}
                UNION ALL
                SELECT c.species, c.id, w.photo_id, c.photo_id
                FROM species_choices c
                JOIN species_choice_winners w ON w.choice_id = c.id
                {where}
                ORDER BY 2, 3, 4""",
            (species, species) if species is not None else (),
        )
        result: dict[str, list[Comparison]] = {}
        for name, choice_id, better, worse in rows:
            result.setdefault(name, []).append(Comparison(choice_id, better, worse))
        return result

    def notes(self) -> dict[int, list[dict[str, Any]]]:
        """``{photo_id: [note, ...]}``: each highlight's choices, oldest
        first, each with ``species``, ``source``, ``reason`` and
        ``chosen_at``. Read one with ``species_preference.choice_note``."""
        result: dict[int, list[dict[str, Any]]] = {}
        for row in self.conn.execute(
            """SELECT species, photo_id, source, reason, created_at
               FROM species_choices
               ORDER BY id"""
        ):
            result.setdefault(row["photo_id"], []).append({
                "species": row["species"],
                "source": row["source"],
                "reason": row["reason"],
                "chosen_at": row["created_at"],
            })
        return result

    def delete_comparisons(self, comparisons: Sequence[Comparison]) -> int:
        """Remove single comparisons, keeping the choices they belonged to.

        A comparison is a loser row when its better photo is the choice's
        own, and a winner row otherwise; the other statement matches nothing.
        """
        losers = self.conn.executemany(
            "DELETE FROM species_choice_losers WHERE choice_id = ? AND photo_id = ?",
            [(c.choice_id, c.worse) for c in comparisons],
        )
        winners = self.conn.executemany(
            "DELETE FROM species_choice_winners WHERE choice_id = ? AND photo_id = ?",
            [(c.choice_id, c.better) for c in comparisons],
        )
        return losers.rowcount + winners.rowcount

    def forget_photo(self, species: str, photo_id: int) -> None:
        """Drop ``photo_id`` from the comparisons made for ``species``.

        Within this species' highlights, every photo recorded ahead of it is
        first recorded ahead of the photos it was itself ahead of, so removing
        the middle of a chain (first over second over third) leaves first over
        third instead of an unsettled pair. Then its own choices for the species
        and the comparisons other choices for the species made with it are deleted,
        so nothing revives if the photo is highlighted again.
        """
        ahead: set[int] = set()
        behind: set[int] = set()
        highlights = {
            row["photo_id"] for row in self.conn.execute(
                "SELECT photo_id FROM species_representatives WHERE species = ?",
                (species,),
            )
        }
        kept, _ = split_contradictions(self.comparisons(species))
        for comparison in kept:
            better, worse = comparison.better, comparison.worse
            if better not in highlights or worse not in highlights:
                continue
            if worse == photo_id:
                ahead.add(better)
            elif better == photo_id:
                behind.add(worse)
        if behind:
            for better in sorted(ahead):
                self.record(species, better, behind)
        for table in ("species_choice_losers", "species_choice_winners"):
            self.conn.execute(
                f"""DELETE FROM {table}
                    WHERE photo_id = ?
                      AND choice_id IN (SELECT id FROM species_choices WHERE species = ?)""",
                (photo_id, species),
            )
        self.conn.execute(
            "DELETE FROM species_choices WHERE photo_id = ? AND species = ?",
            (photo_id, species),
        )

    def remap_photos(self, mapping: Mapping[int, int | None]) -> None:
        """Carry highlights and their choices onto surviving catalog photos."""
        comparisons_changed = False
        for source, target in mapping.items():
            if target is None or source == target:
                continue
            self.conn.execute(
                """INSERT INTO species_representatives
                       (species, photo_id, selected_order, created_at, updated_at)
                   SELECT species, ?, selected_order, created_at, updated_at
                   FROM species_representatives WHERE photo_id = ?
                   ON CONFLICT(species, photo_id) DO UPDATE SET
                       selected_order = excluded.selected_order,
                       updated_at = excluded.updated_at
                   WHERE excluded.selected_order > species_representatives.selected_order""",
                (target, source),
            )
            self.conn.execute(
                """UPDATE photo_preferences SET photo_id = ? WHERE photo_id = ?
                   AND purpose IN ('species_representative', 'life_list', 'highlights')""",
                (target, source),
            )
            changed = self.conn.execute(
                "UPDATE species_choices SET photo_id = ? WHERE photo_id = ?",
                (target, source),
            ).rowcount
            for table in ("species_choice_losers", "species_choice_winners"):
                changed += self.conn.execute(
                    f"UPDATE OR IGNORE {table} SET photo_id = ? WHERE photo_id = ?",
                    (target, source),
                ).rowcount
                self.conn.execute(
                    f"DELETE FROM {table} WHERE photo_id = ?", (source,),
                )
            comparisons_changed |= bool(changed)

        if comparisons_changed:
            # Folding two photo IDs can create self-comparisons and cycles.
            # Resolve them by the same newest-choice rule as a new decision.
            dropped = {pid for pid, target in mapping.items() if target is None}
            for comparisons in self.comparisons_by_species().values():
                surviving = (
                    c for c in comparisons if c.better not in dropped and c.worse not in dropped
                )
                _, contradicted = split_contradictions(surviving)
                self.delete_comparisons(contradicted)

    def move_photo(self, source: int, target: int) -> None:
        """Move highlights and choices from ``source`` to ``target``; both photos stay."""
        self.remap_photos({source: target})
        self.conn.execute("DELETE FROM species_representatives WHERE photo_id = ?", (source,))

    def relabel_plan(
        self, species: str, moving: set[int],
    ) -> dict[int, list[dict[str, Any]]]:
        """Capture just the choices that move and the comparisons that cannot.

        A choice can name several photos. Only comparisons within the group
        being relabeled travel with its notes. Save the other endpoints for
        undo, keyed by the original choice ID so replay cannot move a later
        choice or one that already belonged to the destination.
        """
        by_photo: dict[int, list[dict[str, Any]]] = {}
        by_id = {}
        for choice_id, pid in self.conn.execute(
            """SELECT c.id, c.photo_id FROM species_choices c
               JOIN species_representatives r ON r.species = c.species AND r.photo_id = c.photo_id
               WHERE c.species = ?""", (species,),
        ):
            if pid in moving:
                choice = {"id": choice_id, "species": species}
                by_photo.setdefault(pid, []).append(choice)
                by_id[choice_id] = choice
        if by_id:
            for edge in self.comparisons(species):
                choice = by_id.get(edge.choice_id)
                if choice is None:
                    continue
                if edge.better not in moving:
                    choice.setdefault("winners", []).append(edge.better)
                if edge.worse not in moving:
                    choice.setdefault("losers", []).append(edge.worse)
        return by_photo

    def apply_relabel(
        self, photo_id: int, species: str, choices: Iterable[dict[str, Any]], *, undo: bool = False,
    ) -> None:
        """Move the captured choices, restoring detached comparisons on undo."""
        for choice in choices:
            old, new = choice["species"], species
            if undo:
                old, new = new, old
            changed = self.conn.execute(
                "UPDATE species_choices SET species = ? WHERE id = ? AND species = ? AND photo_id = ?",
                (new, choice["id"], old, photo_id),
            )
            if not changed.rowcount:
                continue
            for side in ("winners", "losers"):
                if side not in choice:
                    continue
                # A photo compared before the edit may since have been deleted.
                sql = (
                    f"INSERT OR IGNORE INTO species_choice_{side} (choice_id, photo_id) "
                    "SELECT ?, id FROM photos WHERE id = ?" if undo else
                    f"DELETE FROM species_choice_{side} WHERE choice_id = ? AND photo_id = ?"
                )
                self.conn.executemany(sql, [(choice["id"], pid) for pid in choice[side]])

    def rename(self, old_species: str, new_species: str) -> int:
        """Carry a full species rename through its order and choice notes."""
        if not old_species or not new_species or old_species == new_species:
            return 0
        cur = self.conn.execute(
            "UPDATE species_choices SET species = ? WHERE species = ?",
            (new_species, old_species),
        )
        return cur.rowcount

    def clear_for_representatives_of(self, species: str) -> int:
        """Forget only this species' choices, including comparisons to future highlights."""
        return self.conn.execute(
            "DELETE FROM species_choices WHERE species = ?", (species,),
        ).rowcount
