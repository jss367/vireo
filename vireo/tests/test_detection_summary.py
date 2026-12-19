"""The detect step's sentences count photos and say which photos they count.

Covers the pure sentence builder, the Process detect stage's read of the
three groups from the catalog, and the standalone classify job's detect
step, which reports its own candidate counts.
"""

from types import SimpleNamespace

import classify_job.detection as classify_detection
import classify_job.job_run as job_run
import config as cfg
import detection_summary
import pytest
from classify_job.detection import DetectionHandoff, _detect_subjects
from classify_job.job_run import _ClassifyJobRun
from db import Database
from pipeline_stages.detection import _DetectPass
from services import photo_ingest, workspace_folders


@pytest.fixture(autouse=True)
def isolated_config(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))


# -- the sentences -----------------------------------------------------------


def test_each_group_is_a_sentence_about_photos():
    counts = {"with_animal": 4107, "person_or_vehicle_only": 86, "nothing_detected": 730}
    assert detection_summary.group_sentences(counts, 4923, 0.2) == [
        "Animal found in 4,107 of 4,923 photos",
        "86 have only a person or vehicle",
        "730 have nothing at or above the detector confidence setting (0.20)",
    ]


def test_one_photo_is_singular_and_a_zero_group_is_left_out():
    assert detection_summary.group_sentences({"with_animal": 1}, 1, 0.2) == ["Animal found in 1 of 1 photo"]
    assert detection_summary.group_sentences(
        {"with_animal": 0, "person_or_vehicle_only": 1, "nothing_detected": 1}, 2, 0.35,
    ) == [
        "Animal found in 0 of 2 photos",
        "1 has only a person or vehicle",
        "1 has nothing at or above the detector confidence setting (0.35)",
    ]


def test_a_new_group_is_one_table_entry(monkeypatch):
    monkeypatch.setattr(detection_summary, "FOLLOWING_GROUPS", (
        *detection_summary.FOLLOWING_GROUPS, ("made_up", "is made up", "are made up"),
    ))
    assert detection_summary.group_sentences({"with_animal": 2, "made_up": 3}, 5) == [
        "Animal found in 2 of 5 photos", "3 are made up",
    ]


def test_photos_phrase():
    assert detection_summary.photos_phrase(0) == "0 photos"
    assert detection_summary.photos_phrase(1) == "1 photo"
    assert detection_summary.photos_phrase(12345) == "12,345 photos"


# -- the Process detect stage reads the groups from the catalog --------------


def _detection(db, photo_id, conf, category="animal", x=0.0):
    cur = db.conn.execute(
        """INSERT INTO detections
             (photo_id, detector_model, runtime_fingerprint,
              box_x, box_y, box_w, box_h, detector_confidence, category)
           VALUES (?, 'megadetector-v6', 'legacy', ?, 0.0, 0.5, 0.5, ?, ?)""",
        (photo_id, x, conf, category),
    )
    return cur.lastrowid


def test_stage_counts_the_examined_photos_at_the_workspace_floor(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    folder_id = workspace_folders.add_folder(db, str(tmp_path / "photos"))
    animal, faint, person, empty, unexamined = (
        photo_ingest.add_photo(db, folder_id, f"{i}.jpg", ".jpg", 1, 1.0) for i in range(5)
    )
    _detection(db, animal, 0.9)
    _detection(db, faint, 0.3)
    _detection(db, person, 0.8, category="person")
    _detection(db, unexamined, 0.9)
    db.commit()

    detect = _DetectPass(
        SimpleNamespace(), filter_excluded=None, source_offline_reason=None,
        computation_cache_dir=None, detect_state={}, effective_vireo_dir="", loaded_models={},
    )
    detect.thread_db = db
    detect.photos = [{"id": pid} for pid in (animal, faint, person, empty, unexamined)]
    # The detector never finished ``unexamined``, so it is in no group.
    detect.processed_ids = {animal, faint, person, empty}

    assert detect._subject_groups() == (
        {"with_animal": 2, "person_or_vehicle_only": 1, "nothing_detected": 1}, 0.2,
    )
    # A workspace that raised its detector confidence reads the faint region as nothing.
    db.workspaces.update(db.active_workspace_id, config_overrides={"detector_confidence": 0.5})
    assert detect._subject_groups() == (
        {"with_animal": 1, "person_or_vehicle_only": 1, "nothing_detected": 2}, 0.5,
    )
    db.close()


# -- the standalone classify job ----------------------------------------------


class _Runner:
    def __init__(self, cancelled=False):
        self.cancelled = cancelled
        self.steps = {}

    def update_step(self, job_id, step_id, **fields):
        self.steps.setdefault(step_id, {}).update(fields)

    def push_event(self, job_id, event_type, data):
        pass

    def is_cancelled(self, job_id):
        return self.cancelled


def _classify_run(runner, *, total, handoff):
    run = object.__new__(_ClassifyJobRun)
    run.job = {"id": "job", "progress": {}, "errors": []}
    run.runner = runner
    run.params = SimpleNamespace(reclassify=False)
    run.photos, run.folders, run.vireo_dir = [], {}, None
    # Once detection has run, the job reads which photos are blank frames.
    run.db = SimpleNamespace(model_runs=SimpleNamespace(blank_frame_ids=lambda _ids: set()))
    run.detect_handoff = handoff
    run.total = total
    return run


def test_standalone_detect_step_counts_photos_with_a_classifier_candidate(monkeypatch):
    handoff = DetectionHandoff(non_animal_ids={7, 8})
    runner = _Runner()
    monkeypatch.setattr(job_run, "_detect_subjects", lambda **_k: ({1: [], 2: [], 3: []}, 3))

    assert _classify_run(runner, total=4066, handoff=handoff).detect_subjects() is None

    assert runner.steps["detect"] == {
        "status": "completed",
        "summary": "Animal found in 3 of 4,066 photos. 2 have only a person or vehicle",
    }


def test_standalone_cancelled_detect_step_counts_photos(monkeypatch):
    runner = _Runner(cancelled=True)
    monkeypatch.setattr(job_run, "_detect_subjects", lambda **_k: ({1: []}, 1))

    result = _classify_run(runner, total=9, handoff=DetectionHandoff()).detect_subjects()

    assert runner.steps["detect"] == {
        "status": "cancelled", "summary": "Cancelled (animal found in 1 photo so far)",
    }
    assert result["detected"] == 1


def test_standalone_detect_step_reports_no_finding_when_the_detector_did_not_run(monkeypatch):
    runner = _Runner()
    monkeypatch.setattr(job_run, "_detect_subjects", lambda **_k: ({}, 0))

    _classify_run(runner, total=12, handoff=DetectionHandoff(detection_ran=False)).detect_subjects()

    assert runner.steps["detect"]["summary"] == "Detection did not run"


def test_an_unavailable_detector_is_recorded_on_the_handoff(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "test.db"))
    job = {"id": "job", "progress": {}, "errors": []}

    monkeypatch.setattr(classify_detection, "detect_animals", None)
    missing = DetectionHandoff()
    assert _detect_subjects([], {}, _Runner(), job, False, db, handoff=missing) == ({}, 0)
    assert missing.detection_ran is False
    assert job["errors"]

    monkeypatch.setattr(classify_detection, "detect_animals", lambda *_a, **_k: [])
    monkeypatch.setattr(classify_detection, "get_primary_detection", lambda _dets: None)
    ran = DetectionHandoff(detection_ran=False)
    assert _detect_subjects([], {}, _Runner(), dict(job, errors=[]), False, db, handoff=ran) == ({}, 0)
    assert ran.detection_ran is True
    db.close()
