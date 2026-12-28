"""Persistence for the stored Highlights ranking of each workspace.

Owns ``highlight_rankings`` (what a workspace's ranking was computed for and
whether it still matches the catalog), ``highlight_ranking_sections`` and
``highlight_ranking_photos`` (each section's summary and its photos in order)
and the three dirty tables. A section is a species row, named by the species,
or an ``other`` row under the species rows, named by its key: the two are
kept apart, so a row's key is never read as a species name.

The catalog marks a ranking itself: the triggers of
``canonical_schema.HIGHLIGHT_RANKING_INPUTS`` fire on every write to a table
the ranking reads, whichever code or connection makes it. They set ``stale``
when the whole ranking must be computed again, or list the photo or species
whose sections changed, or the photos a changed comparison names. A ranking is current when it is not stale, no full
ranking is in progress (``rebuild_token``) and both lists are empty.

What stays elsewhere: computing a ranking (``highlights_payload``) and
deciding when and how much to compute again (``services.highlight_rankings``).

No method here commits: the caller owns the transaction.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from repositories.repeated_background import MAX_LABEL_LEAD, neighbor_sql
from repositories.retained_regions import retained_region_sql
from species_memberships import SECONDARY_SUBJECT_FLOOR

#: One stored section: whether it is a row under the species rows, its name
#: (the species, or that row's key), its summary and its photos' card rows,
#: in order.
type StoredSection = tuple[bool, str, Mapping[str, Any], Sequence[Sequence[Any]]]


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"))


def _ids_json(values: Iterable[Any]) -> str:
    return json.dumps(list(values))


class HighlightRankingRepository:
    def __init__(self, conn: sqlite3.Connection, resolve_workspace_id: Callable[[], int]) -> None:
        self.conn = conn
        self._resolve_workspace_id = resolve_workspace_id

    @property
    def workspace_id(self) -> int:
        """The fixed catalog key for library queries."""
        return self._resolve_workspace_id()

    def state(self) -> dict[str, Any] | None:
        """The workspace's ranking row with its dirty counts, or None."""
        row = self.conn.execute(
            """SELECT r.params, r.fingerprint, r.stale, r.rebuild_token, r.summary, r.ranked_at,
                      (SELECT COUNT(*) FROM highlight_ranking_dirty_photos d
                       WHERE d.workspace_id = r.workspace_id) AS dirty_photos,
                      (SELECT COUNT(*) FROM highlight_ranking_dirty_species d
                       WHERE d.workspace_id = r.workspace_id) AS dirty_species,
                      (SELECT COUNT(*) FROM highlight_ranking_dirty_comparisons d
                       WHERE d.workspace_id = r.workspace_id) AS dirty_comparisons
               FROM highlight_rankings r WHERE r.workspace_id = ?""",
            (self.workspace_id,),
        ).fetchone()
        return dict(row) if row else None

    def workspaces_with_ranking(self) -> list[int]:
        return [row[0] for row in self.conn.execute(
            "SELECT workspace_id FROM highlight_rankings ORDER BY workspace_id"
        )]

    def begin_rebuild(self, params: str, fingerprint: str, token: str) -> None:
        """Claim a full ranking: from here on the catalog lists what changes.

        The lists are emptied and ``stale`` cleared before the ranking is
        computed, so a write made while it is being computed is still on a
        list when it is stored.
        """
        ws = self.workspace_id
        self.conn.execute(
            """INSERT INTO highlight_rankings (workspace_id, params, fingerprint, stale, rebuild_token)
               VALUES (?, ?, ?, 0, ?)
               ON CONFLICT(workspace_id) DO UPDATE SET
                   params = excluded.params, fingerprint = excluded.fingerprint,
                   stale = 0, rebuild_token = excluded.rebuild_token""",
            (ws, params, fingerprint, token),
        )
        self.clear_dirty()

    def finish_rebuild(self, token: str, sections: Sequence[StoredSection]) -> bool:
        """Store a full ranking if ``token`` is still the one in progress."""
        ws = self.workspace_id
        row = self.conn.execute(
            "SELECT rebuild_token FROM highlight_rankings WHERE workspace_id = ?", (ws,),
        ).fetchone()
        if row is None or row["rebuild_token"] != token:
            return False
        self.conn.execute("DELETE FROM highlight_ranking_photos WHERE workspace_id = ?", (ws,))
        self.conn.execute("DELETE FROM highlight_ranking_sections WHERE workspace_id = ?", (ws,))
        self._insert_sections(sections)
        self.conn.execute(
            "UPDATE highlight_rankings SET rebuild_token = NULL WHERE workspace_id = ?", (ws,),
        )
        return True

    def store_summary(self, summary: Mapping[str, Any], ranked_at: str) -> None:
        """Store what the page shows beside the sections, and when it was ranked."""
        self.conn.execute(
            "UPDATE highlight_rankings SET summary = ?, ranked_at = ? WHERE workspace_id = ?",
            (_json(summary), ranked_at, self.workspace_id),
        )

    def replace_sections(
        self, species: Iterable[str], others: bool, sections: Sequence[StoredSection],
    ) -> None:
        """Replace the species rows ``species`` and, with ``others``, every
        row under the species rows, by ``sections``. A replaced row left out
        of ``sections`` no longer has photos."""
        ws = self.workspace_id
        chosen = _ids_json(species)
        for table in ("highlight_ranking_photos", "highlight_ranking_sections"):
            self.conn.execute(
                f"DELETE FROM {table} WHERE workspace_id = ? AND ("
                "(other = 0 AND section IN (SELECT value FROM json_each(?))) OR (other = 1 AND ?))",
                (ws, chosen, int(others)),
            )
        self._insert_sections(sections)

    def _insert_sections(self, sections: Sequence[StoredSection]) -> None:
        ws = self.workspace_id
        self.conn.executemany(
            "INSERT INTO highlight_ranking_sections (workspace_id, other, section, summary) VALUES (?, ?, ?, ?)",
            [(ws, int(other), name, _json(summary)) for other, name, summary, _rows in sections],
        )
        self.conn.executemany(
            "INSERT INTO highlight_ranking_photos (workspace_id, other, section, position, photo_id, card) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                (ws, int(other), name, position, row[0], _json(row))
                for other, name, _summary, rows in sections
                for position, row in enumerate(rows)
            ),
        )

    def dirty_photo_ids(self) -> list[int]:
        return [row[0] for row in self.conn.execute(
            "SELECT photo_id FROM highlight_ranking_dirty_photos WHERE workspace_id = ? ORDER BY photo_id",
            (self.workspace_id,),
        )]

    def affected_neighbors(self, ids: list[int]) -> list[int]:
        """Photos whose possible second species may depend on another frame."""
        return [row[0] for row in self.conn.execute(
            f"""SELECT DISTINCT n.id FROM photos p CROSS JOIN photos n ON {neighbor_sql('p')}
                WHERE p.id IN (SELECT value FROM json_each(?))
                  AND EXISTS (SELECT 1 FROM detections d
                              JOIN classifier_match_scores m ON m.detection_id = d.id
                              WHERE d.photo_id = n.id AND {retained_region_sql('d')}
                                AND m.score_kind = 'cosine' AND m.max_match_score - m.background_score <= ?)""",
            (_ids_json(ids), SECONDARY_SUBJECT_FLOOR, MAX_LABEL_LEAD),
        )]

    def dirty_species(self) -> list[str]:
        return [row[0] for row in self.conn.execute(
            "SELECT species FROM highlight_ranking_dirty_species WHERE workspace_id = ? ORDER BY species",
            (self.workspace_id,),
        )]

    def clear_dirty(self) -> None:
        ws = self.workspace_id
        self.conn.execute("DELETE FROM highlight_ranking_dirty_photos WHERE workspace_id = ?", (ws,))
        self.conn.execute("DELETE FROM highlight_ranking_dirty_species WHERE workspace_id = ?", (ws,))
        self.conn.execute("DELETE FROM highlight_ranking_dirty_comparisons WHERE workspace_id = ?", (ws,))

    def highlight_species_of(self, photo_ids: Iterable[int]) -> set[str]:
        """The species that hold one of ``photo_ids`` as a highlight."""
        return {row[0] for row in self.conn.execute(
            "SELECT DISTINCT species FROM species_representatives "
            "WHERE photo_id IN (SELECT value FROM json_each(?))", (_ids_json(photo_ids),),
        )}

    def section_names(self) -> list[str]:
        """The species that have a row."""
        return [row[0] for row in self.conn.execute(
            "SELECT section FROM highlight_ranking_sections WHERE workspace_id = ? AND other = 0",
            (self.workspace_id,),
        )]

    def sections_holding(self, photo_ids: Iterable[int]) -> tuple[set[str], bool]:
        """The species whose rows hold one of ``photo_ids``, and whether a
        row under the species rows holds one."""
        species: set[str] = set()
        others = False
        for other, section in self.conn.execute(
            """SELECT DISTINCT other, section FROM highlight_ranking_photos
               WHERE workspace_id = ? AND photo_id IN (SELECT value FROM json_each(?))""",
            (self.workspace_id, _ids_json(photo_ids)),
        ):
            if other:
                others = True
            else:
                species.add(section)
        return species, others

    def photo_ids_in(self, species: Iterable[str], others: bool = False) -> set[int]:
        """The photos in the species rows ``species`` and, with ``others``,
        in every row under the species rows."""
        return {row[0] for row in self.conn.execute(
            """SELECT photo_id FROM highlight_ranking_photos
               WHERE workspace_id = ? AND (
                   (other = 0 AND section IN (SELECT value FROM json_each(?))) OR (other = 1 AND ?))""",
            (self.workspace_id, _ids_json(species), int(others)),
        )}

    def photo_count(self) -> int:
        """Distinct photos across every section."""
        return self.conn.execute(
            "SELECT COUNT(DISTINCT photo_id) FROM highlight_ranking_photos WHERE workspace_id = ?",
            (self.workspace_id,),
        ).fetchone()[0]

    def offline_photo_count(self) -> int:
        """Distinct ranked photos whose folder is not reachable. A folder's
        status changing marks the ranking stale, so the stored count is of
        the cards that say offline."""
        return self.conn.execute(
            """SELECT COUNT(DISTINCT r.photo_id)
               FROM folders f
               JOIN photos p ON p.folder_id = f.id
               JOIN highlight_ranking_photos r ON r.workspace_id = ? AND r.photo_id = p.id
               WHERE f.status IS NULL OR f.status NOT IN ('ok', 'partial')""",
            (self.workspace_id,),
        ).fetchone()[0]

    def summaries(self, *, other: bool = False) -> dict[str, dict[str, Any]]:
        """``{name: summary}`` of the species rows, or with ``other`` of the
        rows under them."""
        return {row[0]: json.loads(row[1]) for row in self.conn.execute(
            "SELECT section, summary FROM highlight_ranking_sections WHERE workspace_id = ? AND other = ?",
            (self.workspace_id, int(other)),
        )}

    def first_rows(self, limit: int, *, other: bool = False) -> dict[str, list[list[Any]]]:
        """The first ``limit`` card rows of every species row, or with
        ``other`` of every row under them."""
        rows: dict[str, list[list[Any]]] = {}
        for section, card in self.conn.execute(
            """SELECT p.section, p.card
               FROM highlight_ranking_sections s
               JOIN highlight_ranking_photos p
                 ON p.workspace_id = s.workspace_id AND p.other = s.other
                AND p.section = s.section AND p.position < ?
               WHERE s.workspace_id = ? AND s.other = ?
               ORDER BY p.section, p.position""",
            (limit, self.workspace_id, int(other)),
        ):
            rows.setdefault(section, []).append(json.loads(card))
        return rows

    def rows(
        self, name: str, offset: int = 0, limit: int | None = None, *, other: bool = False,
    ) -> list[list[Any]]:
        """One section's card rows from ``offset``, all of them without ``limit``."""
        return [json.loads(row[0]) for row in self.conn.execute(
            """SELECT card FROM highlight_ranking_photos
               WHERE workspace_id = ? AND other = ? AND section = ? AND position >= ?
               ORDER BY position LIMIT ?""",
            (self.workspace_id, int(other), name, offset, -1 if limit is None else limit),
        )]
