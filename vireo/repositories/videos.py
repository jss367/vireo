"""Workspace-scoped clip index. Clips never enter the photo processing queue."""

import json
from pathlib import Path


def index_clip(db, path, digest, stat, metadata, review):
    db.conn.execute("""
        INSERT INTO videos(workspace_id, path, digest, size, modified_ns, metadata, review)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(workspace_id, path) DO UPDATE SET
            analysis = CASE WHEN digest = excluded.digest THEN analysis END,
            digest = excluded.digest, size = excluded.size, modified_ns = excluded.modified_ns,
            metadata = excluded.metadata, review = excluded.review
    """, (db.require_workspace_id(), str(path), digest, stat.st_size, stat.st_mtime_ns,
          json.dumps(metadata), json.dumps(review)))


def get_clip(db, clip_id):
    return db.conn.execute(
        "SELECT * FROM videos WHERE workspace_id=? AND id=?", (db.require_workspace_id(), clip_id)
    ).fetchone()


def list_clips(db):
    rows = db.conn.execute(
        "SELECT id,path,metadata,review,digest FROM videos WHERE workspace_id=? ORDER BY id DESC",
        (db.require_workspace_id(),),
    )
    return [{"id": row["id"], "name": Path(row["path"]).name, "path": row["path"],
             "version": row["digest"], **json.loads(row["metadata"]), **json.loads(row["review"])}
            for row in rows]


def update_review(db, row, review):
    db.conn.execute("UPDATE videos SET review=? WHERE workspace_id=? AND id=? AND digest=?",
                    (json.dumps(review), db.require_workspace_id(), row["id"], row["digest"]))


def publish_analysis(db, row, evidence):
    cursor = db.conn.execute(
        "UPDATE videos SET analysis=? WHERE workspace_id=? AND id=? AND digest=?",
        (json.dumps(evidence, allow_nan=False), db.require_workspace_id(), row["id"], row["digest"]),
    )
    if cursor.rowcount != 1:
        raise ValueError("This clip changed during analysis. Scan again.")
