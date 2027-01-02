"""A kept region is retained at every detector-confidence floor.

``detections.kept_subject`` marks a region a classifier or the reviewer keeps
as an animal subject. Every reader that applies the confidence floor accepts
it in place of the comparison via ``retained_region_sql`` in SQL or
``retained_regions.clears_floor`` in Python.
"""
import re
import sqlite3
from pathlib import Path

import misses
import pytest
import retained_regions
import schema
import weak_detections
from canonical_schema import SCHEMA_VERSION
from db import Database
from services import detection_store, photo_ingest, workspace_folders

FLOOR = 0.2
HIGH_FLOOR = 0.6
BOX = {"x": 0.1, "y": 0.2, "w": 0.5, "h": 0.6}
VIREO = Path(__file__).resolve().parent.parent

# A comparison of a region's detector confidence that is not a retention
# floor, by file: the source text of the comparison and why a kept region
# takes no part in it.
NOT_A_FLOOR = {
    "background_match.py": {
        "detector_confidence) >= CONFIDENT_DETECTION":
            "asks whether the detector alone is sure enough to relax the background gate",
    },
    "focus_crop.py": {
        'detector_confidence"] < CONFIDENT_DETECTION':
            "decides whether an inspection crop may follow the camera focus hint; kept regions are excluded",
    },
    "repositories/animal_parts.py": {
        "detector_confidence < {CONFIDENT_DETECTION}":
            "a strong direct animal box cannot be a body part",
        "detector_confidence >= {part}.detector_confidence / 2":
            "another box inside a potential parent argues against grouping the pair",
    },
    "repositories/candidate_subjects.py": {
        "detector_confidence < 0.20":
            "limits the strongest unretained candidate to the measured iNat21 band",
    },
    "repositories/subject_order.py": {
        "detector_confidence >= {CONFIDENT_DETECTION}":
            "weighs direct animal evidence against a larger recovered box while retaining both",
        "detector_confidence < {CONFIDENT_DETECTION}":
            "orders a photo's regions by the detector's own evidence",
    },
    "repositories/detections.py": {
        'detector_confidence"] > previous["detector_confidence"]':
            "finds the strongest raw box to show beside a miss",
    },
    "subject_framing.py": {
        'detector_confidence"] >= primary["detector_confidence"] / 4':
            "compares two regions of one photo with each other",
    },
    "services/subject_search.py": {
        'detector_confidence"] < .5':
            "decides which found regions a subject search proposes",
    },
    "services/subject_verdicts.py": {
        'detector_confidence"] or 0) < floor':
            "limits which person/vehicle regions a reviewer may keep",
    },
}

_COMPARISON = re.compile(r"detector_confidence[\"'\])]*\s*(?:>=|<=|<|>)(?!=)[^\n]*")


@pytest.fixture
def db(tmp_path, monkeypatch):
    import config as cfg

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    database = Database(str(tmp_path / "test.db"))
    ws = database.catalog_key
    database.commit()
    database.verify_catalog_key(ws)
    database.folder_id = workspace_folders.add_folder(database, str(tmp_path), name="p")
    yield database
    database.close()


def _photo(db, name):
    pid = photo_ingest.add_photo(
        db, db.folder_id, name, extension=".jpg", file_size=100, file_mtime=1.0,
    )
    db.commit()
    return pid


def _kept_region(db, photo_id, category="person", confidence=0.4):
    (detection_id,) = detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6",
        [{"box": BOX, "confidence": confidence, "category": category}],
        runtime_fingerprint="rt1",
    )
    db.candidate_subjects.record(
        detection_id,
        {"classifier_model": "BioCLIP", "labels_fingerprint": "fp1", "detector_category": category},
        promoted=True,
    )
    db.commit()
    return detection_id


def _production_sources():
    for path in sorted(VIREO.rglob("*.py")):
        relative = path.relative_to(VIREO).as_posix()
        if relative.startswith(("tests/", "testing/")):
            continue
        yield relative, path.read_text(encoding="utf-8")


def test_every_detector_confidence_floor_accepts_a_kept_region():
    """A floor comparison that leaves out ``kept_subject`` drops kept subjects there."""
    unexplained = []
    for relative, source in _production_sources():
        allowed = NOT_A_FLOOR.get(relative, {})
        for match in _COMPARISON.finditer(source):
            following = source[match.start():match.end() + 120]
            if relative == "repositories/retained_regions.py" and "kept_subject = 1" in following:
                continue
            if any(text in match.group(0) for text in allowed):
                continue
            line = source.count("\n", 0, match.start()) + 1
            unexplained.append(f"{relative}:{line}: {match.group(0).strip()}")
    assert not unexplained, (
        "These compare detector_confidence without accepting a kept region. Write the "
        "SQL with repositories.retained_regions.retained_region_sql, call "
        "retained_regions.clears_floor in Python, or list the comparison in NOT_A_FLOOR "
        "with the reason it is not a retention floor:\n" + "\n".join(unexplained)
    )


def test_every_listed_exception_still_exists():
    sources = dict(_production_sources())
    stale = [
        f"{relative}: {text}"
        for relative, entries in NOT_A_FLOOR.items()
        for text in entries
        if text not in sources.get(relative, "")
    ]
    assert not stale, "Remove these NOT_A_FLOOR entries; the comparison is gone:\n" + "\n".join(stale)


@pytest.mark.parametrize(("region", "floor", "expected"), [
    ({"detector_confidence": 0.3}, 0.2, True),
    ({"detector_confidence": 0.1}, 0.2, False),
    ({"confidence": 0.1, "kept_subject": 1}, 0.2, True),
    ({"detection_confidence": 0.1, "kept_subject": False}, 0.2, False),
    ({"detection_conf": None, "kept_subject": 0}, 0.2, False),
    ({"detection_conf": None, "kept_subject": 1}, 0.2, True),
    ({}, 0.2, False),
    ({"detector_confidence": 0.5, "confidence": 0.01}, 0.2, True),
])
def test_clears_floor_reads_each_shape_that_carries_a_region(region, floor, expected):
    assert retained_regions.clears_floor(region, floor) is expected


def test_clears_floor_reads_a_catalog_row(db):
    detection_id = _kept_region(db, _photo(db, "duck.jpg"))
    row = db.conn.execute("SELECT * FROM detections WHERE id = ?", (detection_id,)).fetchone()

    assert retained_regions.clears_floor(row, HIGH_FLOOR)
    assert retained_regions.detector_confidence(row) == pytest.approx(0.4)


def test_a_kept_region_stays_a_subject_when_the_floor_rises_above_it(db):
    photo_id = _photo(db, "duck.jpg")
    detection_id = _kept_region(db, photo_id)

    rows = detection_store.get_detections(db, photo_id, min_conf=HIGH_FLOOR)
    by_photo = detection_store.get_detections_for_photos(db, [photo_id], min_conf=HIGH_FLOOR)

    assert [row["id"] for row in rows] == [detection_id]
    assert rows[0]["detector_confidence"] == pytest.approx(0.4)
    assert [(d["id"], d["category"], d["kept_subject"]) for d in by_photo[photo_id]] == [
        (detection_id, "animal", 1),
    ]
    assert db.detections.subject_group_counts([photo_id], HIGH_FLOOR)["with_animal"] == 1
    assert db.candidate_subjects.person_vehicle_only([photo_id], HIGH_FLOOR) == {}


def test_an_unkept_region_below_the_floor_is_still_left_out(db):
    photo_id = _photo(db, "car.jpg")
    detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6",
        [{"box": BOX, "confidence": 0.4, "category": "animal"}], runtime_fingerprint="rt1",
    )
    db.commit()

    assert detection_store.get_detections(db, photo_id, min_conf=HIGH_FLOOR) == []
    assert db.detections.subject_group_counts([photo_id], HIGH_FLOOR)["with_animal"] == 0


def test_a_kept_region_the_reviewer_rejects_is_not_retained(db):
    photo_id = _photo(db, "stump.jpg")
    detection_id = _kept_region(db, photo_id)
    db.detections.set_subject_verdict(detection_id, "not_animal")
    db.commit()

    assert detection_store.get_detections(db, photo_id, min_conf=FLOOR) == []


def _kept_flag(db, detection_id):
    return db.conn.execute(
        "SELECT kept_subject FROM detections WHERE id = ?", (detection_id,),
    ).fetchone()[0]


def test_a_rejected_region_is_not_kept_until_the_verdict_is_withdrawn(db):
    """Readers that hold only the flag must not retain a rejected region by it."""
    photo_id = _photo(db, "stump.jpg")
    detection_id = _kept_region(db, photo_id)

    db.detections.set_subject_verdict(detection_id, "not_animal")
    db.commit()

    assert _kept_flag(db, detection_id) == 0
    assert db.detections.kept_ids(photo_id) == set()
    assert [row["kept"] for row in db.detections.confidence_summary([photo_id])] == [0]

    db.detections.set_subject_verdict(detection_id, None)
    db.commit()

    assert db.detections.kept_ids(photo_id) == {detection_id}
    assert [row["id"] for row in detection_store.get_detections(db, photo_id, min_conf=HIGH_FLOOR)] == [detection_id]


def test_a_check_that_recognizes_an_animal_does_not_keep_a_rejected_region(db):
    photo_id = _photo(db, "stump.jpg")
    (detection_id,) = detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6",
        [{"box": BOX, "confidence": 0.4, "category": "person"}], runtime_fingerprint="rt1",
    )
    db.detections.set_subject_verdict(detection_id, "not_animal")
    db.candidate_subjects.record(
        detection_id,
        {"classifier_model": "BioCLIP", "labels_fingerprint": "fp1", "detector_category": "person"},
        promoted=True,
    )
    db.commit()

    assert _kept_flag(db, detection_id) == 0

    db.detections.set_subject_verdict(detection_id, None)
    db.commit()

    assert _kept_flag(db, detection_id) == 1


def test_a_new_detector_runtime_leaves_a_rejected_kept_region_rejected(db):
    photo_id = _photo(db, "stump.jpg")
    detection_id = _kept_region(db, photo_id)
    db.detections.set_subject_verdict(detection_id, "not_animal")
    db.commit()

    detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6",
        [{"box": BOX, "confidence": 0.4, "category": "person"}], runtime_fingerprint="rt2",
    )
    db.commit()

    assert _kept_flag(db, detection_id) == 0
    assert detection_store.get_detections(db, photo_id, min_conf=FLOOR) == []

    db.detections.set_subject_verdict(detection_id, None)
    db.commit()

    assert db.detections.kept_ids(photo_id) == {detection_id}


def test_withdrawing_the_reviewers_keep_ends_the_exemption(db):
    photo_id = _photo(db, "goose.jpg")
    (detection_id,) = detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6",
        [{"box": BOX, "confidence": 0.4, "category": "person"}], runtime_fingerprint="rt1",
    )
    db.candidate_subjects.keep_by_reviewer(detection_id)
    db.commit()
    assert db.detections.kept_ids(photo_id) == {detection_id}

    db.candidate_subjects.withdraw_reviewer(detection_id)
    db.commit()

    assert db.detections.kept_ids(photo_id) == set()
    assert [row["category"] for row in detection_store.get_detections(db, photo_id, min_conf=FLOOR)] == ["person"]
    assert detection_store.get_detections(db, photo_id, min_conf=HIGH_FLOOR) == []


def test_the_same_detector_output_written_again_leaves_the_region_kept(db):
    photo_id = _photo(db, "duck.jpg")
    detection_id = _kept_region(db, photo_id)

    detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6",
        [{"box": BOX, "confidence": 0.4, "category": "person"}], runtime_fingerprint="rt1",
    )
    db.commit()

    assert db.detections.kept_ids(photo_id) == {detection_id}


def test_a_new_detector_runtime_that_reproduces_the_region_leaves_it_kept(db):
    photo_id = _photo(db, "duck.jpg")
    detection_id = _kept_region(db, photo_id)

    detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6",
        [{"box": BOX, "confidence": 0.4, "category": "person"}], runtime_fingerprint="rt2",
    )
    db.commit()

    assert db.detections.kept_ids(photo_id) == {detection_id}


def test_a_photo_with_a_kept_weak_box_anchors_a_run_and_is_not_bridged():
    def photo(photo_id, second):
        return {"id": photo_id, "folder_id": 1, "timestamp": f"2026-01-01T10:00:{second:02d}"}

    def box(confidence, kept=0):
        return [{"confidence": confidence, "category": "animal",
                 "detector_model": "megadetector-v6", "kept_subject": kept}]

    photos = [photo(1, 0), photo(2, 1), photo(3, 2)]
    weak_middle = {1: box(0.9), 2: box(0.15), 3: box(0.9)}
    kept_middle = {1: box(0.9), 2: box(0.15, kept=1), 3: box(0.9)}
    kept_anchor = {1: box(0.15, kept=1), 2: box(0.15), 3: box(0.9)}

    assert [run["photo_ids"] for run in weak_detections.contextual_weak_runs(photos, weak_middle)] == [[2]]
    assert weak_detections.contextual_weak_runs(photos, kept_middle) == []
    assert [run["photo_ids"] for run in weak_detections.contextual_weak_runs(photos, kept_anchor)] == [[2]]


def test_a_photo_whose_subject_is_a_kept_weak_region_is_not_a_no_subject_miss():
    config = {"miss_det_confidence": 0.2, "miss_det_confidence_burst": 0.12}
    row = {"detection_conf": 0.14, "subject_size": 0.2, "crop_complete": 1.0,
           "subject_tenengrad": 5.0, "bg_tenengrad": 1.0, "burst_id": None}

    assert misses.classify_miss({**row, "kept_subject": 0}, [], config)["no_subject"] is True
    assert misses.classify_miss({**row, "kept_subject": 1}, [], config)["no_subject"] is False


def test_an_older_catalog_gains_the_column_and_marks_its_kept_regions(tmp_path, monkeypatch):
    import config as cfg

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    db_path = str(tmp_path / "vireo.db")
    with Database(db_path) as db:
        ws = db.catalog_key
        db.commit()
        db.verify_catalog_key(ws)
        db.folder_id = workspace_folders.add_folder(db, str(tmp_path), name="p")
        kept = _kept_region(db, _photo(db, "duck.jpg"))
        rejected = _kept_region(db, _photo(db, "stump.jpg"))
        db.detections.set_subject_verdict(rejected, "not_animal")
        (plain,) = detection_store.write_detection_batch(
            db, _photo(db, "heron.jpg"), "megadetector-v6",
            [{"box": BOX, "confidence": 0.9, "category": "animal"}], runtime_fingerprint="rt1",
        )
        db.commit()
        db.conn.execute("ALTER TABLE detections DROP COLUMN kept_subject")
        db.conn.execute("PRAGMA user_version = 65")
        db.commit()

    schema.ensure_schema(db_path)

    with sqlite3.connect(db_path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert dict(conn.execute("SELECT id, kept_subject FROM detections")) == {
            kept: 1, rejected: 0, plain: 0,
        }
