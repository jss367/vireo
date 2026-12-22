"""Local, workspace-scoped review measurements. Writers own the transaction."""

from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING

from repositories.photo_visibility import photo_visible_in_workspace_sql

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Sequence


def _visible() -> str:
    """Only members admitted by a recorded library import get library visibility."""
    return f"""({photo_visible_in_workspace_sql("m.photo_id")} OR (m.library=1 AND
        (m.photo_id IN (SELECT photo_id FROM library_photos) OR EXISTS (
            SELECT 1 FROM photos lp JOIN library_folders lf ON lf.folder_id=lp.folder_id
            WHERE lp.id=m.photo_id))))"""


class ImportReviewRepository:
    def __init__(self, conn: sqlite3.Connection, workspace_id: int) -> None:
        self.conn = conn
        self.workspace_id = workspace_id

    def find(self, key: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM import_reviews WHERE workspace_id=? AND run_key=?",
            (self.workspace_id, key),
        ).fetchone()

    def recent(self, before: int, limit: int) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM import_reviews WHERE workspace_id=? AND id<? ORDER BY id DESC LIMIT ?",
            (self.workspace_id, before, limit),
        ).fetchall()

    def start(
        self, key: str, scope: str, ids: set[int], version: str, build_commit: str | None, library: set[int],
    ) -> None:
        review_id = self.conn.execute(
            "INSERT INTO import_reviews(workspace_id,run_key,scope,photo_count,app_version,build_commit) "
            "VALUES(?,?,?,?,?,?)", (self.workspace_id, key, scope, len(ids), version, build_commit),
        ).lastrowid
        self.conn.executemany(
            "INSERT INTO import_review_members(review_id,photo_id,library) VALUES(?,?,?)",
            ((review_id, pid, pid in library) for pid in ids),
        )

    def library_import(self, collection: int) -> set[int]:
        return {row[0] for row in self.conn.execute("""
            SELECT m.photo_id FROM library_review_members m JOIN collections c ON c.id=m.collection_id
            JOIN photos p ON p.id=m.photo_id
            WHERE c.workspace_id=? AND c.id=? AND c.import_recorded_at IS NOT NULL
              AND (p.id IN (SELECT photo_id FROM library_photos)
                   OR p.folder_id IN (SELECT folder_id FROM library_folders))
        """, (self.workspace_id, collection))}

    def visible(self, review_id: int, ids: Sequence[int]) -> set[int]:
        """Deleted members cannot be reported against a new photo reusing the ID."""
        visible = _visible()
        slots = ",".join("?" for _ in ids)
        return {r[0] for r in self.conn.execute(
            f"SELECT m.photo_id FROM import_review_members m JOIN import_reviews r ON m.review_id=r.id "
            f"WHERE r.workspace_id=? AND r.id=? AND m.photo_id IN ({slots}) AND {visible}",
            (self.workspace_id, review_id, *ids, self.workspace_id, self.workspace_id),
        )}

    def receipt(self, review_id: int, request_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT b.revision,b.digest FROM import_review_reports b JOIN import_reviews r ON b.review_id=r.id "
            "WHERE r.workspace_id=? AND r.id=? AND b.request_id=?",
            (self.workspace_id, review_id, request_id),
        ).fetchone()

    def revision(self, review_id: int) -> int:
        return self.conn.execute(
            "SELECT COALESCE(MAX(revision),0) FROM import_review_reports WHERE review_id=? "
            "AND review_id IN (SELECT id FROM import_reviews WHERE workspace_id=? AND id=?)",
            (review_id, self.workspace_id, review_id),
        ).fetchone()[0]

    def append(
        self, review_id: int, revision: int, request_id: str, digest: str,
        task: str, actor: str, activity: str, ids: Iterable[int],
    ) -> None:
        result = self.conn.execute(
            "INSERT INTO import_review_reports(review_id,revision,request_id,digest,task,actor,activity) "
            "SELECT id,?,?,?,?,?,? FROM import_reviews WHERE workspace_id=? AND id=?",
            (revision, request_id, digest, task, actor, activity, self.workspace_id, review_id),
        )
        if result.rowcount != 1:
            raise LookupError("Review run not found in this workspace")
        self.conn.executemany(
            "INSERT INTO import_review_events(review_id,revision,photo_id) VALUES(?,?,?)",
            ((review_id, revision, pid) for pid in ids),
        )

    def events(self, review_id: int) -> Iterator[sqlite3.Row]:
        """Retain effort even after photo removal. Historical IDs stay internal."""
        yield from self.conn.execute(
            "SELECT b.revision,b.task,b.actor,b.activity,e.photo_id,c.decision,c.location FROM import_reviews r "
            "JOIN import_review_reports b ON b.review_id=r.id "
            "JOIN import_review_events e ON e.review_id=r.id AND e.revision=b.revision "
            "LEFT JOIN import_review_checks c ON c.review_id=e.review_id AND c.revision=e.revision "
            "AND c.photo_id=e.photo_id WHERE r.workspace_id=? AND r.id=? ORDER BY b.revision",
            (self.workspace_id, review_id),
        )

    def checks(self, review_id: int, revision: int, rows: Iterable[tuple[int, str, str]]) -> None:
        self.conn.executemany(
            "INSERT INTO import_review_checks(review_id,revision,photo_id,decision,location) VALUES(?,?,?,?,?)",
            ((review_id, revision, *row) for row in rows),
        )

    def catalog(self, review_id: int, ids: Sequence[int] | None = None) -> Iterator[sqlite3.Row]:
        """One row per linked label, or a single row for an unlabeled photo."""
        selected = f" AND m.photo_id IN ({','.join('?' for _ in ids)})" if ids else ""
        visible = _visible()
        yield from self.conn.execute(
            "SELECT p.id,p.flag,p.rating,p.latitude,p.longitude,g.latitude AS lat,g.longitude AS lon,"
            "l.fingerprint,k.id AS keyword_id,k.type,k.is_species,k.name,k.source_taxon_id,k.taxon_id,k.parent_id,"
            "k.latitude AS place_lat,k.longitude AS place_lon,"
            "a.source AS flag_source,a.reason AS flag_reason,a.keeper_photo_id,"
            "pk.source,pk.species_provenance,f.status AS folder_status,"
            "p.id IN (SELECT photo_id FROM pending_changes) AS pending "
            "FROM import_review_members m JOIN import_reviews r ON m.review_id=r.id "
            "JOIN photos p ON p.id=m.photo_id JOIN folders f ON f.id=p.folder_id "
            "LEFT JOIN reviewed_gps g ON g.photo_id=p.id LEFT JOIN location_gps_reviews l ON l.photo_id=p.id "
            "LEFT JOIN current_flag_attribution a ON a.photo_id=p.id "
            "LEFT JOIN photo_keywords pk ON pk.photo_id=p.id LEFT JOIN keywords k ON k.id=pk.keyword_id "
            f"WHERE r.workspace_id=? AND r.id=? AND {visible}{selected} ORDER BY m.photo_id,k.id",
            (self.workspace_id, review_id, self.workspace_id, self.workspace_id, *(ids or [])),
        )

    def archives(self, collections: Sequence[int]) -> list[sqlite3.Row]:
        slots = ",".join("?" for _ in collections)
        return self.conn.execute(
            "SELECT a.id,a.collection_id,a.state, a.error != '' AS has_error FROM pending_archives a "
            "JOIN collections c ON c.id=a.collection_id AND c.workspace_id=a.workspace_id "
            f"WHERE a.workspace_id=? AND c.id IN ({slots}) ORDER BY a.created_at",
            (self.workspace_id, *collections),
        ).fetchall()

    def imports(self, collections: Sequence[int]) -> list[sqlite3.Row]:
        """Return copy and verification counts without loading job paths or manifests."""
        slots = ",".join("?" for _ in collections)
        return self.conn.execute(
            "SELECT j.id,j.status,c.id AS collection_id,json_extract(j.result,'$.verified') AS verified,"
            "json_extract(j.result,'$.copied') AS copied,json_extract(j.result,'$.failed') AS failed,"
            "json_extract(j.result,'$.unverified_duplicate') AS unverified_duplicate,"
            "CASE WHEN json_valid(j.config) THEN json_extract(j.config,'$.parent_import_job_id') END AS retry_of "
            "FROM job_history j JOIN collections c ON c.workspace_id=j.workspace_id "
            "AND c.id=CASE WHEN json_valid(j.result) THEN json_extract(j.result,'$.collection_id') END "
            f"WHERE j.workspace_id=? AND j.type='import' AND c.id IN ({slots}) ORDER BY j.started_at",
            (self.workspace_id, *collections),
        ).fetchall()

    def journal(self, review_id: int) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT j.* FROM import_review_journal j JOIN import_reviews r ON r.id=j.review_id "
            "WHERE r.workspace_id=? AND j.review_id=? ORDER BY j.id", (self.workspace_id, review_id),
        ).fetchall()

    def save_event(self, review_id: int, action: str, event: str, token: str, payload: str) -> None:
        result = self.conn.execute(
            "INSERT INTO import_review_journal(review_id,action,event,token,payload) "
            "SELECT id,?,?,?,? FROM import_reviews WHERE workspace_id=? AND id=?",
            (action, event, token, payload, self.workspace_id, review_id),
        )
        if result.rowcount != 1:
            raise LookupError("Review not found")

    def protected(self, review_id: int) -> set[int]:
        """Conservatively leave prior edits, including explicit clears and undo, to the reviewer."""
        return {r[0] for r in self.conn.execute(
            "SELECT m.photo_id FROM import_review_members m JOIN import_reviews r ON m.review_id=r.id "
            "WHERE r.workspace_id=? AND r.id=? AND m.photo_id IN ("
            "SELECT photo_id FROM edit_history_items UNION SELECT photo_id FROM current_flag_attribution "
            "UNION SELECT photo_id FROM species_choices UNION SELECT photo_id FROM species_choice_winners "
            "UNION SELECT photo_id FROM species_choice_losers UNION SELECT photo_id FROM photo_keywords)",
            (self.workspace_id, review_id),
        )}
