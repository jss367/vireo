"""The catalog's SQL policy agrees with the in-memory detector handoff."""

import itertools
import sqlite3

from repositories.retained_regions import retained_region_sql
from retained_regions import clears_floor


def test_floor_and_verdict_can_be_bound_independently():
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE detections(detector_confidence, kept_subject, subject_verdict, min_conf)")
        for score, kept, verdict, review in itertools.product((.1, .2, .3), (0, 1), (None, "not_animal"), (True, False)):
            conn.execute("DELETE FROM detections")
            conn.execute("INSERT INTO detections VALUES (?, ?, ?, .2)", (score, kept, verdict))
            row = conn.execute("SELECT * FROM detections").fetchone()
            expected = clears_floor(row, .2) and (review or verdict is None)
            predicate = retained_region_sql(include_rejected=review)
            assert bool(conn.execute(f"SELECT {predicate} FROM detections", (.2,)).fetchone()[0]) == expected
            scoped = retained_region_sql("d", floor="d.min_conf", include_rejected=review)
            assert bool(conn.execute(f"SELECT {scoped} FROM detections d").fetchone()[0]) == expected
