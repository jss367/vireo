"""Reviewed photo regions and decisions, independent of replaceable analysis rows."""

from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any  # Serialized identification evidence and history snapshots.


class SubjectKeywordConflict(RuntimeError):
    """A whole-photo action would silently discard a subject's species."""


def protect_confirmations(conn: sqlite3.Connection, keyword_id: int, photo_id: int | None = None) -> None:
    query = "SELECT 1 FROM subject_identifications WHERE keyword_id=?"
    if photo_id is not None:
        query += " AND photo_id=?"
    if conn.execute(query, (keyword_id,) if photo_id is None else (keyword_id, photo_id)).fetchone():
        raise SubjectKeywordConflict(
            "This species is confirmed on a subject. Change its identification before removing the keyword."
        )


class SubjectObservationsRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def create(self, photo_id: int, detection_id: int, frame_id: str, box: dict[str, float]) -> str:
        oid = uuid.uuid4().hex
        self.conn.execute(
            """INSERT INTO subject_observations
               (id, photo_id, original_detection_id, frame_id, box, change_token)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (oid, photo_id, detection_id, frame_id, json.dumps(box, sort_keys=True), uuid.uuid4().hex),
        )
        return oid

    def for_photo(self, photo_id: int) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """SELECT o.id AS observation_id, o.original_detection_id, o.frame_id, o.box,
                      o.change_token, i.status, i.revision, i.keyword_id, i.details, k.name AS species,
                      k.taxon_id, k.source_taxon_id
               FROM subject_observations o
               LEFT JOIN subject_identifications i ON i.observation_id=o.id
               LEFT JOIN keywords k ON k.id=i.keyword_id
               WHERE o.photo_id=? ORDER BY o.rowid""", (photo_id,))
        return [{**dict(row), "box": json.loads(row["box"]), "details": json.loads(row["details"] or "{}"),
                 "status": row["status"] or "unreviewed"} for row in rows]

    def set_decision(self, photo_id: int, oid: str, decision: dict[str, Any]) -> None:
        # History restores the decision's revision, but a form opened before
        # an undo must still fail even when the same decision is visible again.
        changed = self.conn.execute(
            "UPDATE subject_observations SET change_token=? WHERE photo_id=? AND id=?",
            (uuid.uuid4().hex, photo_id, oid),
        )
        if not changed.rowcount:
            raise ValueError("Unknown subject observation")
        if decision["revision"] is None:
            self.conn.execute("DELETE FROM subject_identifications WHERE observation_id=?", (oid,))
            return
        self.conn.execute(
            """INSERT INTO subject_identifications (photo_id, observation_id, status, keyword_id, revision, details)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(observation_id) DO UPDATE SET status=excluded.status,
               keyword_id=excluded.keyword_id, revision=excluded.revision, details=excluded.details""",
            (photo_id, oid, decision["status"], decision["keyword_id"], decision["revision"],
             json.dumps(decision["details"], sort_keys=True)),
        )

    def mark_projection(self, photo_id: int, keyword_id: int) -> None:
        self.conn.execute("INSERT INTO subject_keyword_projections (photo_id, keyword_id) VALUES (?, ?)",
                          (photo_id, keyword_id))

    def removable(self, photo_id: int, keyword_id: int) -> bool:
        """Only the last subject can withdraw an exclusively subject-supplied tag."""
        return self.conn.execute(
            """SELECT 1 FROM subject_keyword_projections p
               JOIN photo_keywords pk USING (photo_id, keyword_id)
               WHERE p.photo_id=? AND p.keyword_id=? AND pk.species_provenance IS NULL
               AND NOT EXISTS (SELECT 1 FROM subject_identifications i
                               WHERE i.photo_id=p.photo_id AND i.keyword_id=p.keyword_id)""",
            (photo_id, keyword_id),
        ).fetchone() is not None
