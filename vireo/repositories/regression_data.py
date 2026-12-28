"""Read one catalog snapshot, or reconstruct frozen inputs in a separate memory database."""

import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from vireo.repositories.photo_visibility import photo_visible_in_workspace_sql


@contextmanager
def snapshot(path: Path) -> Iterator[sqlite3.Connection]:
    uri = path.expanduser().resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        yield db


def collection(db: sqlite3.Connection, workspace: int, cid: int) -> sqlite3.Row:
    row = db.execute(
        """SELECT name, rules, visual_json, original_import_count
           FROM collections WHERE workspace_id=? AND id=?""",
        (workspace, cid),
    ).fetchone()
    if row is None:
        raise ValueError("Missing test collection in this library")
    return row


def hashes(db: sqlite3.Connection, ids: set[int]) -> dict[int, str]:
    return dict(
        db.execute(
            "SELECT id, file_hash FROM photos WHERE id IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(ids)),),
        )
    )


def photo(db: sqlite3.Connection, workspace: int, pid: int) -> sqlite3.Row:
    row = db.execute(
        f"""SELECT p.filename, p.file_hash, p.flag, p.rating, s.detection_id,
                   COALESCE(s.min_conf, 0.2) AS floor, s.refresh_pending
            FROM photos p LEFT JOIN photo_subject_state s ON s.photo_id=p.id
            WHERE p.id=? AND {photo_visible_in_workspace_sql("p.id")}""",
        (pid, workspace, workspace),
    ).fetchone()
    if row is None:
        raise ValueError(f"Photo {pid} is missing from this library")
    if row["refresh_pending"]:
        raise ValueError(f"Subject refresh pending for {row['filename']}")
    return row


def keywords(db: sqlite3.Connection, pid: int) -> list[str]:
    return [
        r[0]
        for r in db.execute(
            """SELECT k.name FROM photo_keywords pk JOIN keywords k ON pk.keyword_id=k.id
           WHERE pk.photo_id=? AND k.is_species=1 ORDER BY k.name""",
            (pid,),
        )
    ]


def detections(db: sqlite3.Connection, pid: int) -> list[sqlite3.Row]:
    return db.execute("SELECT * FROM detections WHERE photo_id=?", (pid,)).fetchall()


def _identifier(name: str) -> str:
    if not name.isidentifier():
        raise ValueError("Invalid frozen table or column name")
    return f'"{name}"'


def load_frozen(db: sqlite3.Connection, tables: dict, *, context: bool) -> dict[int, int]:
    """Restore the original guesses without the observer's later dismissals."""
    if any(row[2] for row in db.execute("PRAGMA database_list")):
        raise ValueError("Replays require a separate in-memory database")
    for name, table in tables.items():
        columns = [_identifier(c) for c in table["columns"]]
        db.execute(f"CREATE TABLE {_identifier(name)} ({','.join(columns)})")
        params = ",".join("?" for _ in columns)
        db.executemany(f"INSERT INTO {_identifier(name)} VALUES ({params})", table["rows"])
    targets = db.execute("SELECT photo_id,id FROM detections WHERE subject_verdict='not_animal'").fetchall()
    if not targets or len(dict(targets)) != len(targets):
        raise ValueError("Expected one frozen background target per test photo")
    if not context:
        db.execute("""DELETE FROM photos WHERE id NOT IN
                      (SELECT photo_id FROM detections WHERE subject_verdict='not_animal')""")
    db.execute("UPDATE detections SET subject_verdict=NULL")
    return dict(targets)


def ranked_predictions(db: sqlite3.Connection, rank_sql: str) -> list[sqlite3.Row]:
    """Use the rank expression from the checkout under test."""
    return db.execute(f"""
        WITH ranked AS (SELECT d.*, {rank_sql} AS subject_rank FROM detections d)
        SELECT d.photo_id, d.id AS detection_id, pr.id AS prediction_id, d.subject_rank,
               0 AS subject_chosen, pr.species, pr.confidence, d.detector_confidence, d.detector_model,
               d.box_x, d.box_y, d.box_w, d.box_h, m.max_match_score, m.background_score, m.score_kind
        FROM ranked d JOIN classifier_match_scores m ON d.id=m.detection_id
        JOIN predictions pr ON pr.detection_id=d.id AND pr.species=m.top_species
         AND pr.classifier_model=m.classifier_model AND pr.labels_fingerprint=m.labels_fingerprint
        ORDER BY d.photo_id,d.subject_rank""").fetchall()
