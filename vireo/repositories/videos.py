"""Library-scoped clip index. Clips never enter the photo processing queue."""

import json
from collections import defaultdict
from pathlib import Path


def index_clip(db, path, digest, stat, metadata, review):
    db.conn.execute("""
        INSERT INTO videos(workspace_id, path, digest, size, modified_ns, metadata, review)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(workspace_id, path) DO UPDATE SET
            analysis = CASE WHEN digest = excluded.digest THEN analysis END,
            digest = excluded.digest, size = excluded.size, modified_ns = excluded.modified_ns,
            metadata = excluded.metadata, review = excluded.review
    """, (db.catalog_key, str(path), digest, stat.st_size, stat.st_mtime_ns,
          json.dumps(metadata), json.dumps(review)))


def get_clip(db, clip_id):
    return db.conn.execute(
        "SELECT * FROM videos WHERE workspace_id=? AND id=?", (db.catalog_key, clip_id)
    ).fetchone()


def list_clips(db):
    sightings = clip_sightings(db)
    rows = db.conn.execute(
        "SELECT id,path,size,metadata,review,digest FROM videos WHERE workspace_id=? ORDER BY id DESC",
        (db.catalog_key,),
    )
    return [{"id": row["id"], "name": Path(row["path"]).name, "path": row["path"], "file_size": row["size"],
             "sightings": sightings.get(row["id"], []), "version": row["digest"],
             **json.loads(row["metadata"]), **json.loads(row["review"])}
            for row in rows]


def clip_ids_with_text(db, term, texts):
    """The ids of the clips with a value matching a word search.

    ``texts`` holds ``(clip id, value, is the filename)``. As for a photo, a
    bare word may start anywhere in a filename but only at a word elsewhere.
    """
    named = "text LIKE ? ESCAPE '\\'" if term.op == "word" else "0"
    params = [term.like] if term.op == "word" else []
    return {row[0] for row in db.conn.execute(f"""
        SELECT id FROM (SELECT json_extract(value,'$[0]') AS id, json_extract(value,'$[1]') AS text,
                               json_extract(value,'$[2]') AS filename FROM json_each(?))
        WHERE (filename AND {named}) OR {term.text_sql("text")}
    """, [json.dumps(texts), *params, *term.text_params])}


def update_review(db, row, review):
    db.conn.execute("UPDATE videos SET review=? WHERE workspace_id=? AND id=? AND digest=?",
                    (json.dumps(review), db.catalog_key, row["id"], row["digest"]))


def publish_analysis(db, row, evidence):
    cursor = db.conn.execute(
        "UPDATE videos SET analysis=? WHERE workspace_id=? AND id=? AND digest=?",
        (json.dumps(evidence, allow_nan=False), db.catalog_key, row["id"], row["digest"]),
    )
    if cursor.rowcount != 1:
        raise ValueError("This clip changed during analysis. Scan again.")


def sighting_rows(db, clip_id=None, *, accepted_only=False):
    """Read confirmations only for the current bytes of each workspace clip."""
    return db.conn.execute("""
        SELECT s.id, s.video_id, s.digest, s.offset_us, s.species,
               v.path, json_extract(v.metadata, '$.captured') AS captured
        FROM videos v JOIN video_sightings s ON s.video_id=v.id AND s.digest=v.digest
        WHERE v.workspace_id=? AND (? IS NULL OR v.id=?)
          AND (?=0 OR COALESCE(json_extract(v.review, '$.flag'), 'none') != 'rejected')
        ORDER BY v.id, s.offset_us, s.id
    """, (db.catalog_key, clip_id, clip_id, accepted_only)).fetchall()


def confirm_sighting(db, row, species, offset_us):
    cursor = db.conn.execute("""
        INSERT INTO video_sightings(video_id, digest, offset_us, species, species_key)
        SELECT id, digest, ?, ?, ? FROM videos WHERE workspace_id=? AND id=? AND digest=?
        ON CONFLICT(video_id, digest, offset_us, species_key) DO NOTHING
    """, (offset_us, species, species.casefold(), db.catalog_key, row["id"], row["digest"]))
    return cursor.rowcount


def remove_sighting(db, row, sighting_id):
    return db.conn.execute("""
        DELETE FROM video_sightings WHERE id=? AND video_id=? AND digest=?
        AND EXISTS (SELECT 1 FROM videos v WHERE v.id=video_sightings.video_id
                    AND v.digest=video_sightings.digest AND v.workspace_id=?)
    """, (sighting_id, row["id"], row["digest"], db.catalog_key)).rowcount


def clip_sightings(db, clip_id=None):
    grouped = defaultdict(list)
    for row in sighting_rows(db, clip_id):
        grouped[row["video_id"]].append({
            "id": row["id"], "species": row["species"], "seconds": row["offset_us"] / 1_000_000,
        })
    return grouped
