"""Region and review columns for minimal, in-memory catalog fixtures."""

import sqlite3


def add_region_evidence(conn: sqlite3.Connection) -> None:
    columns = {r[1] for r in conn.execute("PRAGMA table_info(detections)")}
    for name in ("id", "photo_id", "detector_model", "runtime_fingerprint", "frame_id", "category",
                 "box_x", "box_y", "box_w", "box_h"):
        if name not in columns:
            conn.execute(f"ALTER TABLE detections ADD COLUMN {name}")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS photo_subject_choices(photo_id, detection_id);
        CREATE TABLE IF NOT EXISTS predictions(id, detection_id);
        CREATE TABLE IF NOT EXISTS prediction_review(prediction_id, status, individual);
        CREATE TABLE IF NOT EXISTS detection_evidence_reviews(detection_id, decision);
        CREATE TABLE IF NOT EXISTS identified_regions(detection_id);
    """)
