"""The detect step counts photos, and says which photos each number counts.

Every photo in scope falls under exactly one sentence: it holds an animal
region, only a person or vehicle, or nothing at the detector confidence
setting, or the detector never examined it. A source volume that drops
mid-run makes every decode fail; a summary that then reported "0 of 217"
would read as the detector's answer, so that run reports only the photos it
could not read, and why.
"""

import json
import os
from types import SimpleNamespace

import classifier as classifier_mod
import classify_job
import detector
import numpy as np
from pipeline_job import PipelineParams, run_pipeline_job
from pipeline_stages.detection import _DetectPass
from services import photo_ingest, workspace_folders
from test_pipeline_job import (
    FakeRunner,
    _drop_jpeg,
    _make_job,
    _open_db,
    _setup_fake_downloaded_model,
)


class _StepRunner:
    def __init__(self):
        self.steps = {}

    def update_step(self, job_id, step_id, **fields):
        self.steps.setdefault(step_id, {}).update(fields)


def _groups(with_animal=0, person_or_vehicle_only=0, nothing_detected=0):
    return {
        "with_animal": with_animal,
        "person_or_vehicle_only": person_or_vehicle_only,
        "nothing_detected": nothing_detected,
    }


def _finished(photo_ids, processed_ids, *, offline=None, groups=None, stopped_early=False, missing_folders=None):
    """Finish a detect pass over ``photo_ids`` and return its step and result.

    ``groups`` stands in for the catalog's count of the examined photos
    (``_groups(...)``); the pipeline-run tests below read the real one.
    With ``missing_folders`` the result also carries the run's ``errors``.
    """
    probes = []

    def source_offline_reason(folder_path, image_path):
        probes.append((folder_path, image_path))
        return offline

    runner = _StepRunner()
    run = SimpleNamespace(
        job={"id": "job"}, runner=runner,
        stages={"detect": {}}, result={"stages": {}}, errors=[],
    )
    detect = _DetectPass(
        run, filter_excluded=None, source_offline_reason=source_offline_reason,
        computation_cache_dir=None, detect_state={}, effective_vireo_dir="",
        loaded_models={},
    )
    detect.photos = [{"id": pid, "folder_id": 7, "filename": f"DSC_{pid}.NEF"} for pid in photo_ids]
    detect.folders = {7: "/Volumes/NAS/Raw"}
    detect.total = len(photo_ids)
    detect.processed_ids = set(processed_ids)
    detect._subject_groups = lambda: (groups or _groups(), 0.2)
    detect.stopped_early = stopped_early
    detect.missing_folders = missing_folders or {}
    detect._finish()
    result = run.result["stages"]["detect"]
    if missing_folders:
        result = {**result, "errors": run.errors}
    return runner.steps["detect"], result, probes


def test_every_photo_read_is_counted_in_one_of_three_groups():
    step, result, probes = _finished(
        [1, 2, 3, 4, 5, 6], [1, 2, 3, 4, 5, 6], groups=_groups(3, 1, 2),
    )
    assert step == {"status": "completed", "summary": (
        "Animal found in 3 of 6 photos. 1 has only a person or vehicle. "
        "2 have nothing at or above the detector confidence setting (0.20)"
    )}
    assert result == {
        "total": 6, "with_animal": 3, "person_or_vehicle_only": 1, "nothing_detected": 2,
        "detector_confidence": 0.2, "processed": 6,
        "reused": 0, "rebuilt": 6, "failed": 0,
        "verification": {"reads": 0, "bytes": 0},
    }
    assert probes == []


def test_a_group_with_no_photos_gets_no_sentence():
    step, _, _ = _finished([1, 2, 3], [1, 2, 3], groups=_groups(with_animal=3))
    assert step["summary"] == "Animal found in 3 of 3 photos"
    step, _, _ = _finished([1], [1], groups=_groups(nothing_detected=1))
    assert step["summary"] == (
        "Animal found in 0 of 1 photo. "
        "1 has nothing at or above the detector confidence setting (0.20)"
    )


def test_the_finished_step_hands_classify_the_photos_with_an_animal():
    """``stages.classify.detected`` reads this count, so it means the same thing."""
    state = {}
    detect = _DetectPass(
        SimpleNamespace(
            job={"id": "job"}, runner=_StepRunner(),
            stages={"detect": {}}, result={"stages": {}}, errors=[],
        ),
        filter_excluded=None, source_offline_reason=lambda *_a: None,
        computation_cache_dir=None, detect_state=state, effective_vireo_dir="",
        loaded_models={},
    )
    detect.photos, detect.folders, detect.total = [{"id": 1, "folder_id": 7, "filename": "a.NEF"}], {}, 1
    detect.processed_ids = {1}
    detect._subject_groups = lambda: (_groups(with_animal=1), 0.2)
    detect._finish()
    assert state["total_detected"] == 1


def test_offline_source_is_named_as_the_reason():
    step, result, probes = _finished(
        [1, 2, 3], [], offline=("mount", "volume /Volumes/NAS is not mounted"),
    )
    assert step["summary"] == "3 photos could not be read: volume /Volumes/NAS is not mounted"
    assert result == {
        "total": 3, "with_animal": 0, "person_or_vehicle_only": 0, "nothing_detected": 0,
        "detector_confidence": 0.2, "processed": 0,
        "reused": 0, "rebuilt": 0, "failed": 3,
        "verification": {"reads": 0, "bytes": 0},
        "unexamined": 3, "unexamined_reason": "volume /Volumes/NAS is not mounted",
    }
    assert probes == [("/Volumes/NAS/Raw", os.path.join("/Volumes/NAS/Raw", "DSC_1.NEF"))]


def test_one_bad_file_on_a_reachable_source_is_counted_without_blaming_the_volume():
    step, result, _ = _finished([1, 2, 3], [1, 3], groups=_groups(with_animal=1, nothing_detected=1))
    assert step["summary"] == (
        "Animal found in 1 of 3 photos. "
        "1 has nothing at or above the detector confidence setting (0.20). "
        "1 photo could not be examined; the log names each one"
    )
    assert result["unexamined"] == 1
    assert result["unexamined_reason"] is None


def test_a_stopped_run_says_how_many_photos_it_never_reached():
    step, result, probes = _finished([1, 2, 3], [1], groups=_groups(with_animal=1), stopped_early=True)
    assert step["summary"] == (
        "Animal found in 1 of 3 photos. 2 photos were not examined before the run stopped"
    )
    assert "unexamined" not in result
    assert probes == []
    step, _, _ = _finished([1, 2], [1], groups=_groups(person_or_vehicle_only=1), stopped_early=True)
    assert step["summary"] == (
        "Animal found in 0 of 2 photos. 1 has only a person or vehicle. "
        "1 photo was not examined before the run stopped"
    )
    step, _, _ = _finished([1, 2], [], stopped_early=True)
    assert step["summary"] == "2 photos were not examined before the run stopped"


def test_reused_animals_are_not_counted_as_photos_detected_again():
    """Two reused animal photos beside a new animal and a new empty scene: one new mask is owed."""
    animals = {1, 2, 3}
    stages = {"detect": {}}
    run = SimpleNamespace(
        job={"id": "job"}, runner=_StepRunner(), stages=stages, abort=None, emit_progress=lambda *_a, **_k: None,
        params=SimpleNamespace(reclassify=False, repair=None),
        control=SimpleNamespace(should_abort=lambda _abort: False),
    )
    detect = _DetectPass(
        run, filter_excluded=None, source_offline_reason=None, computation_cache_dir=None,
        detect_state={"detections": {}, "processed_ids": set()}, effective_vireo_dir="", loaded_models={},
    )
    detect.photos, detect.folders, detect.total, detect.batch_size = [{"id": n} for n in (1, 2, 3, 4)], {}, 4, 2
    detect.already_detected = {1, 2}
    detect.thread_db = SimpleNamespace(
        get_effective_config=lambda config: config,
        detections=SimpleNamespace(
            subject_group_counts=lambda ids, floor: _groups(with_animal=len(animals & set(ids)))),
    )
    detect.detect_batch = lambda batch, *_a, **_k: ({}, 0, {photo["id"] for photo in batch})
    detect._detect_batches()
    assert stages["detect"] == {"count": 4, "total": 4, "rebuilt": 2, "rebuilt_with_animal": 1}


def test_no_photos_keeps_its_own_summary():
    step, _, _ = _finished([], [])
    assert step["summary"] == "No photos to detect"


def test_pipeline_run_reports_a_photo_whose_image_would_not_load(tmp_path, monkeypatch):
    db_path, db, ws_id = _open_db(tmp_path)
    folder_path = str(tmp_path / "photos")
    os.makedirs(folder_path, exist_ok=True)
    folder_id = workspace_folders.add_folder(db, folder_path)
    photo_id = photo_ingest.add_photo(db, folder_id, "bird.jpg", ".jpg", 100, 1_000_000.0)
    _drop_jpeg(folder_path, "bird.jpg")
    collection_id = db.collections.add(
        "Unreadable", json.dumps([{"field": "photo_ids", "value": [photo_id]}]),
    )
    db.commit()
    _setup_fake_downloaded_model(tmp_path, monkeypatch)
    monkeypatch.setattr(detector, "ensure_megadetector_weights", lambda **_k: None)
    # ``None`` is the detector's answer for an image that did not decode.
    monkeypatch.setattr(classify_job.detection, "detect_animals", lambda _path: None)
    monkeypatch.setattr(classify_job.detection, "get_primary_detection", lambda _dets: None)
    class FakeClassifier:
        def __init__(self, *args, **kwargs):
            pass

        def classify_batch_with_embedding(self, images, threshold=0):
            return [
                ([{"species": "Robin", "score": 0.9}], np.zeros(512, dtype=np.float32))
                for _ in images
            ]

    monkeypatch.setattr(classifier_mod, "Classifier", FakeClassifier)
    runner = FakeRunner()

    result = run_pipeline_job(
        _make_job(), runner, db_path, ws_id,
        PipelineParams(
            collection_id=collection_id, model_id="bioclip-vit-b-16",
            skip_extract_masks=True, skip_regroup=True,
        ),
    )

    summaries = [
        fields["summary"] for _job_id, step_id, fields in runner.step_updates
        if step_id == "detect" and "summary" in fields
    ]
    # The folder is a readable local one, so the real probe blames no volume.
    assert summaries == ["1 photo could not be examined; the log names each one"]
    assert result["stages"]["detect"] == {
        "total": 1, "with_animal": 0, "person_or_vehicle_only": 0, "nothing_detected": 0,
        "detector_confidence": 0.2, "processed": 0,
        "reused": 0, "rebuilt": 0, "failed": 1,
        "verification": {"reads": 0, "bytes": 0},
        "unexamined": 1, "unexamined_reason": None,
    }
