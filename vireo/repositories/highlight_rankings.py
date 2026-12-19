"""Persistence for the stored Highlights ranking of each workspace.

Owns ``highlight_rankings`` (what a workspace's ranking was computed for and
whether it still matches the catalog), ``highlight_ranking_sections`` and
``highlight_ranking_photos`` (each species' summary and its photos in order;
the section ``''`` holds the unidentified photos) and the three dirty tables.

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

#: The section that holds the photos no species claims.
UNIDENTIFIED = ""

#: One stored section: its summary and its photos' card rows, in order.
type StoredSection = tuple[Mapping[str, Any], Sequence[Sequence[Any]]]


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
        """The active workspace id, resolved at each read (raises if none)."""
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

    def finish_rebuild(self, token: str, sections: Mapping[str, StoredSection]) -> bool:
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

    def replace_sections(self, names: Iterable[str], sections: Mapping[str, StoredSection]) -> None:
        """Replace the sections ``names`` with ``sections``; a name left out
        of ``sections`` no longer has photos."""
        ws = self.workspace_id
        chosen = _ids_json(names)
        self.conn.execute(
            "DELETE FROM highlight_ranking_photos WHERE workspace_id = ? "
            "AND section IN (SELECT value FROM json_each(?))", (ws, chosen),
        )
        self.conn.execute(
            "DELETE FROM highlight_ranking_sections WHERE workspace_id = ? "
            "AND section IN (SELECT value FROM json_each(?))", (ws, chosen),
        )
        self._insert_sections(sections)

    def _insert_sections(self, sections: Mapping[str, StoredSection]) -> None:
        ws = self.workspace_id
        self.conn.executemany(
            "INSERT INTO highlight_ranking_sections (workspace_id, section, summary) VALUES (?, ?, ?)",
            [(ws, name, _json(summary)) for name, (summary, _rows) in sections.items()],
        )
        self.conn.executemany(
            "INSERT INTO highlight_ranking_photos (workspace_id, section, position, photo_id, card) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                (ws, name, position, row[0], _json(row))
                for name, (_summary, rows) in sections.items()
                for position, row in enumerate(rows)
            ),
        )

    def dirty_photo_ids(self) -> list[int]:
        return [row[0] for row in self.conn.execute(
            "SELECT photo_id FROM highlight_ranking_dirty_photos WHERE workspace_id = ? ORDER BY photo_id",
            (self.workspace_id,),
        )]

    def dirty_species(self) -> list[str]:
        return [row[0] for row in self.conn.execute(
            "SELECT species FROM highlight_ranking_dirty_species WHERE workspace_id = ? ORDER BY species",
            (self.workspace_id,),
        )]

    def dirty_comparison_photo_ids(self) -> list[int]:
        """The photos named by a comparison recorded or removed since the
        ranking was stored."""
        return [row[0] for row in self.conn.execute(
            "SELECT photo_id FROM highlight_ranking_dirty_comparisons WHERE workspace_id = ? ORDER BY photo_id",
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
        return [row[0] for row in self.conn.execute(
            "SELECT section FROM highlight_ranking_sections WHERE workspace_id = ?",
            (self.workspace_id,),
        )]

    def sections_holding(self, photo_ids: Iterable[int]) -> set[str]:
        return {row[0] for row in self.conn.execute(
            """SELECT DISTINCT section FROM highlight_ranking_photos
               WHERE workspace_id = ? AND photo_id IN (SELECT value FROM json_each(?))""",
            (self.workspace_id, _ids_json(photo_ids)),
        )}

    def photo_ids_in(self, names: Iterable[str]) -> set[int]:
        return {row[0] for row in self.conn.execute(
            """SELECT photo_id FROM highlight_ranking_photos
               WHERE workspace_id = ? AND section IN (SELECT value FROM json_each(?))""",
            (self.workspace_id, _ids_json(names)),
        )}

    def photo_count(self) -> int:
        """Distinct photos across every section."""
        return self.conn.execute(
            "SELECT COUNT(DISTINCT photo_id) FROM highlight_ranking_photos WHERE workspace_id = ?",
            (self.workspace_id,),
        ).fetchone()[0]

    def summaries(self) -> dict[str, dict[str, Any]]:
        return {row[0]: json.loads(row[1]) for row in self.conn.execute(
            "SELECT section, summary FROM highlight_ranking_sections WHERE workspace_id = ?",
            (self.workspace_id,),
        )}

    def first_rows(self, limit: int) -> dict[str, list[list[Any]]]:
        """The first ``limit`` card rows of every section."""
        rows: dict[str, list[list[Any]]] = {}
        for section, card in self.conn.execute(
            """SELECT p.section, p.card
               FROM highlight_ranking_sections s
               JOIN highlight_ranking_photos p
                 ON p.workspace_id = s.workspace_id AND p.section = s.section AND p.position < ?
               WHERE s.workspace_id = ?
               ORDER BY p.section, p.position""",
            (limit, self.workspace_id),
        ):
            rows.setdefault(section, []).append(json.loads(card))
        return rows

    def rows(self, name: str, offset: int = 0, limit: int | None = None) -> list[list[Any]]:
        """One section's card rows from ``offset``, all of them without ``limit``."""
        return [json.loads(row[0]) for row in self.conn.execute(
            """SELECT card FROM highlight_ranking_photos
               WHERE workspace_id = ? AND section = ? AND position >= ?
               ORDER BY position LIMIT ?""",
            (self.workspace_id, name, offset, -1 if limit is None else limit),
        )]
