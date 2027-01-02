"""The catalog's SQL policy agrees with the in-memory detector handoff."""

import itertools
import sqlite3

from region_schema import add_region_evidence
from repositories.retained_regions import retained_region_sql
from retained_regions import clears_floor


def test_floor_and_verdict_can_be_bound_independently():
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE detections(detector_confidence, kept_subject, subject_verdict, min_conf)")
        add_region_evidence(conn)
        for score, kept, verdict, review in itertools.product((.1, .2, .3), (0, 1), (None, "not_animal"), (True, False)):
            conn.execute("DELETE FROM detections")
            conn.execute("INSERT INTO detections(detector_confidence, kept_subject, subject_verdict, min_conf) "
                         "VALUES (?, ?, ?, .2)", (score, kept, verdict))
            row = conn.execute("SELECT * FROM detections").fetchone()
            expected = clears_floor(row, .2) and (review or verdict is None)
            predicate = retained_region_sql(include_rejected=review)
            assert bool(conn.execute(f"SELECT {predicate} FROM detections", (.2,)).fetchone()[0]) == expected
            scoped = retained_region_sql("d", floor="d.min_conf", include_rejected=review)
            assert bool(conn.execute(f"SELECT {scoped} FROM detections d").fetchone()[0]) == expected


def test_measurement_accepts_a_kept_box_with_or_without_burst_rescue():
    from repositories.subject_order import measured_subject_sql

    with sqlite3.connect(":memory:") as conn:
        conn.executescript("""
            CREATE TABLE detections(photo_id, detector_model, category, detector_confidence, kept_subject, subject_verdict);
            CREATE TABLE photo_subject_state(photo_id, detector_model, min_conf);
            INSERT INTO photo_subject_state VALUES(2, 'megadetector-v6', .12), (3, 'megadetector-v6', .12);
            INSERT INTO detections VALUES
                (1, 'megadetector-v6', 'animal', .10, 1, NULL),
                (2, 'megadetector-v6', 'animal', .13, 0, NULL),
                (3, 'megadetector-v6', 'animal', .13, 1, 'not_animal'),
                (4, 'megadetector-v6', 'animal', .19, 0, NULL),
                (5, 'full-image', 'animal', 1, 0, NULL);
        """)
        add_region_evidence(conn)
        for rescue, expected in [(False, [1]), (True, [1, 2])]:
            sql = f"SELECT photo_id FROM detections WHERE {measured_subject_sql(rescue=rescue)} ORDER BY photo_id"
            assert [r[0] for r in conn.execute(sql, (.2,))] == expected
