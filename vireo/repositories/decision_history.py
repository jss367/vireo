"""Rows owned by species decisions. Callers hold the decision's write transaction."""

from __future__ import annotations

import json
import sqlite3
from typing import TYPE_CHECKING, Any

from repositories.prediction_review import prediction_review_join
from sql_chunks import chunked

if TYPE_CHECKING:
    from collections.abc import Sequence

# Within a photo, key each row by its stable identity. A choice includes its
# edges because deleting the parent also deletes those comparisons.
type State = dict[int, dict[str, dict[str, Any]]]


class DecisionHistoryRepository:
    def __init__(self, conn: sqlite3.Connection, workspace_id: int) -> None:
        self.conn = conn
        self.workspace_id = workspace_id

    def photo_state(self, photo_ids: Sequence[int]) -> State:
        state: State = {pid: {} for pid in photo_ids}
        for ids in chunked(photo_ids):
            marks = ",".join("?" for _ in ids)
            for row in self.conn.execute(
                f"""SELECT pk.photo_id, pk.keyword_id, k.name, pk.source, pk.species_provenance
                    FROM photo_keywords pk JOIN keywords k ON k.id=pk.keyword_id
                    WHERE pk.photo_id IN ({marks})""", ids,
            ):
                state[row["photo_id"]][f'keyword:{row["keyword_id"]}'] = dict(row)
            # Keep a missing review distinct from an explicit pending review.
            for row in self.conn.execute(
                f"""SELECT d.photo_id, p.id AS prediction_id, i.instance_id, r.status, r.reviewed_at,
                           r.individual, r.group_id, r.vote_count, r.total_votes
                    FROM detections d JOIN predictions p ON p.detection_id=d.id
                    LEFT JOIN prediction_history_instances i ON i.prediction_id=p.id
                    {prediction_review_join('p', 'r')}
                    WHERE d.photo_id IN ({marks})""", (self.workspace_id, *ids),
            ):
                state[row["photo_id"]][f'review:{row["prediction_id"]}'] = dict(row)
        return state

    def curation(self, *, species: str | None = None, photo_ids: Sequence[int] = ()) -> State:
        """Highlights can change any comparison in the species. A replacement
        only moves representatives, preferences and choices owned by its photos.
        """
        state: State = {}
        if species is not None:
            self._read_curation(state, "species = ?", [species])
        else:
            for ids in chunked(photo_ids):
                self._read_curation(state, "photo_id IN (" + ",".join("?" for _ in ids) + ")", ids)
        return state

    def _read_curation(self, state: State, where: str, params: Sequence[int | str]) -> None:
        for row in self.conn.execute(
            f"SELECT * FROM photo_preferences WHERE workspace_id=? AND {where}", (self.workspace_id, *params),
        ):
            key = f'preference:{row["purpose"]}:{row["species"]}'
            state.setdefault(row["photo_id"], {})[key] = dict(row)
        for row in self.conn.execute(f"SELECT * FROM species_representatives WHERE {where}", params):
            state.setdefault(row["photo_id"], {})[f'representative:{row["id"]}'] = dict(row)
        choices = {}
        for row in self.conn.execute(f"SELECT * FROM species_choices WHERE {where}", params):
            choice = dict(row, winners=[], losers=[])
            choices[row["id"]] = choice
            state.setdefault(row["photo_id"], {})[f'choice:{row["id"]}'] = choice
        for ids in chunked(list(choices)):
            marks = ",".join("?" for _ in ids)
            for side in ("winners", "losers"):
                for choice_id, pid in self.conn.execute(
                    f"SELECT choice_id, photo_id FROM species_choice_{side} "
                    f"WHERE choice_id IN ({marks}) ORDER BY photo_id", ids,
                ):
                    choices[choice_id][side].append(pid)

    def flag_notes(self, edit_id: int, *, undo: bool) -> dict[int, dict[str, Any] | None]:
        """Notes expected at the current cursor, including any keeper remaps."""
        field = "new_state" if undo else "old_state"
        return {
            pid: json.loads(note) if note is not None else None
            for pid, note in self.conn.execute(
                f"SELECT photo_id, {field} FROM flag_attribution_history WHERE edit_id=?", (edit_id,),
            )
        }

    def restore_review(self, row: dict[str, Any]) -> None:
        if row["status"] is None:
            self.conn.execute(
                "DELETE FROM prediction_review WHERE prediction_id=? AND workspace_id=?",
                (row["prediction_id"], self.workspace_id),
            )
            return
        self.conn.execute(
            """INSERT INTO prediction_review
               (prediction_id, workspace_id, status, reviewed_at, individual, group_id, vote_count, total_votes)
               VALUES (:prediction_id, :workspace_id, :status, :reviewed_at, :individual, :group_id, :vote_count, :total_votes)
               ON CONFLICT(prediction_id, workspace_id) DO UPDATE SET
                 status=excluded.status, reviewed_at=excluded.reviewed_at, group_id=excluded.group_id""",
            dict(row, workspace_id=self.workspace_id),
        )

    def remove_curation(self, kind: str, row: dict[str, Any]) -> None:
        if kind == "choice":
            self.conn.execute("DELETE FROM species_choices WHERE id=:id", row)
        elif kind == "representative":
            self.conn.execute("DELETE FROM species_representatives WHERE id=:id", row)
        elif kind == "preference":
            self.conn.execute(
                "DELETE FROM photo_preferences WHERE workspace_id=:workspace_id AND purpose=:purpose AND species=:species",
                row,
            )
        else:
            raise ValueError(f"Unknown curation row {kind}")

    def insert_curation(self, kind: str, row: dict[str, Any]) -> None:
        if kind == "choice":
            self.conn.execute(
                """INSERT INTO species_choices (id, species, photo_id, source, reason, created_at)
                   VALUES (:id, :species, :photo_id, :source, :reason, :created_at)""", row,
            )
            for side in ("winners", "losers"):
                self.conn.executemany(
                    f"INSERT INTO species_choice_{side} (choice_id, photo_id) VALUES (?, ?)",
                    [(row["id"], pid) for pid in row[side]],
                )
        elif kind == "representative":
            self.conn.execute(
                """INSERT INTO species_representatives (id, species, photo_id, selected_order, created_at, updated_at)
                   VALUES (:id, :species, :photo_id, :selected_order, :created_at, :updated_at)""", row,
            )
        elif kind == "preference":
            self.conn.execute(
                """INSERT INTO photo_preferences (workspace_id, purpose, species, photo_id, created_at, updated_at)
                   VALUES (:workspace_id, :purpose, :species, :photo_id, :created_at, :updated_at)""", row,
            )
        else:
            raise ValueError(f"Unknown curation row {kind}")
