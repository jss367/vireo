"""A blank frame is recognized, recorded, and left out of detection and classification.

A camera can save a frame with no picture in it: a flat gray raster. The
detector recognizes one on the frame it already decodes and does not run the
model, the run row records why, and neither classify path gives the frame a
whole-frame species guess.
"""

import io
from unittest.mock import MagicMock

import numpy as np
import pytest
from blank_frame import (
    BLANK_FRAME_EXPLANATION,
    BLANK_FRAME_MAX_RANGE,
    BLANK_FRAME_REASON,
    BlankFrameDetections,
    is_blank_frame,
    luminance_range,
    retired_guesses_note,
)
from PIL import Image
from services import detection_store, photo_ingest, review_decisions, workspace_folders

# The detector's first-pass frame: 1280 px on the long side, 3:2.
WIDTH, HEIGHT = 1280, 853


def _image(pixels):
    return Image.fromarray(np.clip(np.rint(pixels), 0, 255).astype(np.uint8))


def _through_jpeg(image, quality=85):
    buffer = io.BytesIO()
    image.save(buffer, "JPEG", quality=quality)
    buffer.seek(0)
    return Image.open(buffer)


def _constant(value):
    return np.full((HEIGHT, WIDTH, 3), value, dtype=np.float64)


def _noise(sigma, seed=7):
    return np.random.default_rng(seed).normal(0, sigma, (HEIGHT, WIDTH, 1)).repeat(3, axis=2)


def _gradient(span):
    row = np.linspace(128, 128 + span, WIDTH)
    return np.tile(row[None, :, None], (HEIGHT, 1, 3))


def _fog_with_blob(depth, radius):
    yy, xx = np.mgrid[0:HEIGHT, 0:WIDTH]
    blob = depth * np.exp(-((xx - 600) ** 2 + (yy - 400) ** 2) / (2 * radius ** 2))
    return 200 - blob[..., None].repeat(3, axis=2) + _noise(0.5)


def _blown_sky_with_bird(size):
    sky = _constant(255)
    sky[400:400 + size, 600:600 + size] = 60
    return sky


def _stars_on_black():
    sky = _constant(0)
    rng = np.random.default_rng(3)
    for _ in range(40):
        y, x = rng.integers(5, HEIGHT - 5), rng.integers(5, WIDTH - 5)
        sky[y:y + 2, x:x + 2] = 255
    return sky


# -- the measure --------------------------------------------------------------


@pytest.mark.parametrize("value", [0, 3, 128, 221, 255])
def test_a_constant_raster_is_blank(value):
    assert luminance_range(_image(_constant(value))) == 0
    assert is_blank_frame(_image(_constant(value)))


@pytest.mark.parametrize("quality", [30, 60, 85, 95])
def test_a_constant_raster_through_jpeg_is_blank(quality):
    """The real blank frames are JPEG working copies of a flat gray raster."""
    decoded = _through_jpeg(_image(_constant(221)), quality)
    assert luminance_range(decoded) == 0
    assert is_blank_frame(decoded)


def test_a_constant_tinted_raster_is_blank():
    tinted = np.zeros((HEIGHT, WIDTH, 3))
    tinted[:] = (200, 120, 40)
    assert is_blank_frame(_through_jpeg(_image(tinted)))


@pytest.mark.parametrize("pixels", [
    pytest.param(_constant(221) + _noise(1.0), id="constant raster with pixel noise"),
    pytest.param(np.abs(_noise(3.0)) + 2, id="dark frame with sensor noise"),
    pytest.param(_gradient(4), id="smooth gradient spanning 4 levels"),
    pytest.param(_gradient(64), id="smooth gradient spanning 64 levels"),
    pytest.param(_fog_with_blob(6, 80), id="fog with a blob 6 levels darker"),
    pytest.param(_blown_sky_with_bird(2), id="blown sky with a 2 px bird"),
    pytest.param(_stars_on_black(), id="stars on a black sky"),
])
def test_a_frame_with_any_content_is_not_blank(pixels):
    """Strict on purpose: low contrast, darkness and blown highlights are not blankness."""
    for image in (_image(pixels), _through_jpeg(_image(pixels))):
        assert luminance_range(image) > BLANK_FRAME_MAX_RANGE
        assert not is_blank_frame(image)


def test_the_limit_allows_one_level_of_rounding_and_no_more():
    one_level = _constant(100)
    one_level[:, : WIDTH // 2] = 101
    two_levels = _constant(100)
    two_levels[:, : WIDTH // 2] = 102
    assert is_blank_frame(_image(one_level))
    assert not is_blank_frame(_image(two_levels))


def test_the_note_for_removed_guesses():
    assert retired_guesses_note(0) == ""
    assert retired_guesses_note(1) == (
        "1 whole-frame species guess from an earlier run was removed from a blank frame"
    )
    assert retired_guesses_note(3) == (
        "3 whole-frame species guesses from an earlier run were removed from blank frames"
    )


def test_blank_frames_are_one_group_of_the_detect_summary():
    import detection_summary

    assert detection_summary.group_sentences(
        {"with_animal": 3, "nothing_detected": 2, "blank_frames": 7}, 12, 0.2,
    ) == [
        "Animal found in 3 of 12 photos",
        "2 have nothing at or above the detector confidence setting (0.20)",
        "7 are blank frames, so detection was not run on them",
    ]
    assert detection_summary.group_sentences({"blank_frames": 1}, 1)[1:] == [
        "1 is a blank frame, so detection was not run on it",
    ]


# -- the detector -------------------------------------------------------------


def _save(tmp_path, name, pixels):
    path = str(tmp_path / name)
    _image(pixels).save(path, "JPEG", quality=90)
    return path


def test_the_detector_answers_a_blank_frame_without_running_the_model(tmp_path, monkeypatch):
    import detector

    monkeypatch.setattr(detector, "_get_session", lambda: MagicMock())
    monkeypatch.setattr(
        detector, "_infer_array",
        lambda *_a, **_k: pytest.fail("the model must not run on a blank frame"),
    )

    detections = detector.detect_animals(_save(tmp_path, "blank.jpg", _constant(221)))

    assert isinstance(detections, BlankFrameDetections)
    assert detections == []


def test_the_detector_runs_the_model_on_a_frame_with_content(tmp_path, monkeypatch):
    import detector

    calls = []
    monkeypatch.setattr(detector, "_get_session", lambda: MagicMock())
    monkeypatch.setattr(detector, "_infer_array", lambda *_a, **_k: calls.append(1) or [])
    monkeypatch.setattr(detector, "_tiled_fallback", lambda *_a, **_k: [])
    monkeypatch.setattr(detector, "_clipped_subjects", lambda *_a, **_k: [])

    detections = detector.detect_animals(_save(tmp_path, "sky.jpg", _gradient(64)))

    assert detections == []
    assert not isinstance(detections, BlankFrameDetections)
    assert calls


def test_frame_is_blank_reads_the_frame_the_detector_would(tmp_path):
    import detector

    assert detector.frame_is_blank(_save(tmp_path, "blank.jpg", _constant(221))) is True
    assert detector.frame_is_blank(_save(tmp_path, "sky.jpg", _gradient(64))) is False
    assert detector.frame_is_blank(str(tmp_path / "missing.jpg")) is None


# -- the catalog --------------------------------------------------------------


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    import config as cfg
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    db = Database(str(tmp_path / "test.db"))
    db.set_active_workspace(db.ensure_default_workspace())
    folder_path = tmp_path / "photos"
    folder_path.mkdir()
    folder_id = workspace_folders.add_folder(db, str(folder_path))
    db.commit()
    yield db, folder_id, folder_path
    db.close()


def _add_photo(db, folder_id, folder_path, name, pixels):
    _image(pixels).save(str(folder_path / name), "JPEG", quality=90)
    photo_id = photo_ingest.add_photo(db, folder_id, name, ".jpg", 100, 1.0)
    db.commit()
    return photo_id


def _blank_flag(db, photo_id):
    row = db.conn.execute(
        "SELECT blank_frame FROM detector_runs WHERE photo_id = ? AND detector_model = 'megadetector-v6'",
        (photo_id,),
    ).fetchone()
    return row["blank_frame"] if row else "no run"


def _whole_frame_guess(db, photo_id, species="Vaux's Swift"):
    """The synthetic full-image detection and prediction an earlier run left."""
    detection_id = detection_store.write_detection_batch(
        db, photo_id, "full-image",
        [{"box": {"x": 0, "y": 0, "w": 1, "h": 1}, "confidence": 0, "category": "animal"}],
    )[0]
    db.predictions.add(
        detection_id, species=species, confidence=0.017, model="BioCLIP", labels_fingerprint="fp",
    )
    db.commit()
    prediction_id = db.conn.execute(
        "SELECT id FROM predictions WHERE detection_id = ?", (detection_id,),
    ).fetchone()["id"]
    return detection_id, prediction_id


def test_a_run_row_carries_its_own_blank_frame_check(catalog):
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "a.jpg", _constant(221))

    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [], blank_frame=True)
    assert _blank_flag(db, photo_id) == 1
    assert db.model_runs.blank_frame_ids([photo_id]) == {photo_id}
    assert db.model_runs.unchecked_empty_frame_ids([photo_id]) == set()

    # A later run on changed pixels replaces the answer; it never inherits it.
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [], blank_frame=False)
    assert _blank_flag(db, photo_id) == 0
    assert db.model_runs.blank_frame_ids([photo_id]) == set()

    # A run recorded without a check (an imported result) is unchecked again.
    with db.transaction():
        db.model_runs.record_detector_run(photo_id, "megadetector-v6", box_count=0)
    assert _blank_flag(db, photo_id) is None
    assert db.model_runs.unchecked_empty_frame_ids([photo_id]) == {photo_id}

    with db.transaction():
        db.model_runs.record_frame_check(photo_id, True)
    assert _blank_flag(db, photo_id) == 1


def test_only_a_run_without_boxes_is_left_to_check(catalog):
    db, folder_id, folder_path = catalog
    empty = _add_photo(db, folder_id, folder_path, "empty.jpg", _gradient(64))
    bird = _add_photo(db, folder_id, folder_path, "bird.jpg", _gradient(64))
    never = _add_photo(db, folder_id, folder_path, "never.jpg", _gradient(64))
    detection_store.write_detection_batch(db, empty, "megadetector-v6", [])
    detection_store.write_detection_batch(db, bird, "megadetector-v6", [
        {"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.3}, "confidence": 0.9, "category": "animal"},
    ])

    assert db.model_runs.unchecked_empty_frame_ids([empty, bird, never]) == {empty}


def test_an_upgraded_catalog_gets_the_column(tmp_path):
    import sqlite3

    import schema
    from db import Database

    path = str(tmp_path / "old.db")
    Database(path).close()
    conn = sqlite3.connect(path)
    conn.execute("ALTER TABLE detector_runs DROP COLUMN blank_frame")
    conn.execute("PRAGMA user_version = 63")
    conn.commit()
    conn.close()

    schema.ensure_schema(path)

    conn = sqlite3.connect(path)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(detector_runs)")}
        assert "blank_frame" in columns
        assert conn.execute("PRAGMA user_version").fetchone()[0] >= 64
    finally:
        conn.close()


# -- the detect step shared by Process and the standalone classify job ---------


def _job():
    return {"id": "job-1", "progress": {}, "errors": [], "_start_time": 1.0}


def _runner():
    runner = MagicMock()
    runner.is_cancelled.return_value = False
    return runner


def _detect(db, photo_ids, folder_id, folder_path, monkeypatch, *, detect=None, already=(), job=None):
    import classify_job.detection as detection

    monkeypatch.setattr(detection, "detect_animals", detect or (lambda _path: BlankFrameDetections()))
    monkeypatch.setattr(detection, "get_primary_detection", lambda _dets: None)
    photos = [db.photos.get(pid) for pid in photo_ids]
    job = job if job is not None else _job()
    result = detection._detect_batch(
        photos, {folder_id: str(folder_path)}, _runner(), job, False, db,
        already_detected_ids=set(already),
    )
    return result, job


def test_detection_records_a_blank_frame_and_stores_no_boxes(catalog, monkeypatch):
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))

    (detection_map, detected, processed), _job_dict = _detect(
        db, [photo_id], folder_id, folder_path, monkeypatch,
    )

    assert detection_map == {}
    assert detected == 0
    assert processed == {photo_id}
    assert _blank_flag(db, photo_id) == 1
    assert detection_store.get_detections(db, photo_id, min_conf=0) == []


def test_detection_records_that_a_frame_with_content_was_checked(catalog, monkeypatch):
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "sky.jpg", _gradient(64))

    _detect(db, [photo_id], folder_id, folder_path, monkeypatch, detect=lambda _path: [])

    assert _blank_flag(db, photo_id) == 0
    assert db.model_runs.unchecked_empty_frame_ids([photo_id]) == set()


def test_a_blank_frame_is_not_published_as_detector_output(catalog, monkeypatch):
    """The model never ran, so there is no detector result to share."""
    import classify_job.detection as detection

    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    published = []
    monkeypatch.setattr(
        detection._DetectBatchRun, "_portable_identity", lambda *_a: ("i" * 64, "h" * 64),
    )
    monkeypatch.setattr(
        detection._DetectBatchRun, "_publish_portable_result", lambda *_a: published.append(1),
    )

    _detect(db, [photo_id], folder_id, folder_path, monkeypatch)

    assert _blank_flag(db, photo_id) == 1
    assert published == []


def test_an_earlier_empty_run_is_checked_once_and_its_guess_removed(catalog, monkeypatch):
    """A blank frame processed before the check existed is recognized on the next run."""
    import classify_job.detection as detection

    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [])
    detection_id, _prediction_id = _whole_frame_guess(db, photo_id)
    checks = []
    real_check = detection.frame_is_blank
    monkeypatch.setattr(detection, "frame_is_blank", lambda path: checks.append(path) or real_check(path))
    never_detect = lambda _path: pytest.fail("a reused run is not detected again")  # noqa: E731

    _result, job = _detect(
        db, [photo_id], folder_id, folder_path, monkeypatch, detect=never_detect, already={photo_id},
    )

    assert _blank_flag(db, photo_id) == 1
    assert detection_store.get_detections(db, photo_id, detector_model="full-image", min_conf=0) == []
    assert db.conn.execute(
        "SELECT COUNT(*) FROM predictions WHERE detection_id = ?", (detection_id,),
    ).fetchone()[0] == 0
    assert job["_blank_frames_retired"] == 1
    assert len(checks) == 1

    # The check is stored, so the next run does not decode the photo again.
    _detect(db, [photo_id], folder_id, folder_path, monkeypatch, detect=never_detect, already={photo_id})
    assert len(checks) == 1


def test_an_earlier_empty_run_with_content_keeps_its_guess(catalog, monkeypatch):
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "sky.jpg", _gradient(64))
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [])
    detection_id, _prediction_id = _whole_frame_guess(db, photo_id)

    _result, job = _detect(
        db, [photo_id], folder_id, folder_path, monkeypatch, detect=lambda _path: [], already={photo_id},
    )

    assert _blank_flag(db, photo_id) == 0
    assert [d["id"] for d in detection_store.get_detections(
        db, photo_id, detector_model="full-image", min_conf=0,
    )] == [detection_id]
    assert "_blank_frames_retired" not in job


def test_a_guess_the_user_reviewed_stays_on_a_blank_frame(catalog, monkeypatch):
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [])
    detection_id, prediction_id = _whole_frame_guess(db, photo_id)
    review_decisions.set_review_status(db, prediction_id, db.active_workspace_id, "accepted")
    db.commit()

    _result, job = _detect(
        db, [photo_id], folder_id, folder_path, monkeypatch, detect=lambda _path: [], already={photo_id},
    )

    assert _blank_flag(db, photo_id) == 1
    assert [d["id"] for d in detection_store.get_detections(
        db, photo_id, detector_model="full-image", min_conf=0,
    )] == [detection_id]
    assert db.conn.execute(
        "SELECT status FROM prediction_review WHERE prediction_id = ?", (prediction_id,),
    ).fetchone()["status"] == "accepted"
    assert "_blank_frames_retired" not in job


def test_an_unchecked_empty_run_keeps_the_classify_job_off_its_cached_only_path(catalog):
    """A cached whole-frame guess must not let the classify job skip the pending check."""
    from classify_job.cache_coverage import _all_photos_cache_satisfied

    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [])
    detection_id, _prediction_id = _whole_frame_guess(db, photo_id)
    db.model_runs.record_classifier_run(detection_id, "BioCLIP", "fp", prediction_count=1)
    db.commit()

    assert db.model_runs.unchecked_empty_frame_ids([photo_id]) == {photo_id}
    assert _all_photos_cache_satisfied(db, [photo_id]) is False

    with db.transaction():
        db.model_runs.record_frame_check(photo_id, False)
    assert _all_photos_cache_satisfied(db, [photo_id]) is True


def test_an_unreadable_photo_stays_unchecked(catalog, monkeypatch):
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "gone.jpg", _constant(221))
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [])
    (folder_path / "gone.jpg").unlink()

    _detect(db, [photo_id], folder_id, folder_path, monkeypatch, detect=lambda _path: [], already={photo_id})

    assert _blank_flag(db, photo_id) is None
    assert db.model_runs.unchecked_empty_frame_ids([photo_id]) == {photo_id}


# -- classification skips a blank frame ----------------------------------------


def _classifier():
    clf = MagicMock()
    clf.classify_batch_with_embedding.return_value = [
        ([{"species": "Vaux's Swift", "score": 0.017, "taxonomy": None}], None),
    ]
    return clf


def _classify_standalone(db, photo_id, folder_id, folder_path, clf):
    from unittest.mock import patch

    from classify_job.classify_pass import ClassifierModel, _classify_photos

    with patch("classify_job.classify_pass._prepare_image",
               return_value=(MagicMock(), str(folder_path), "p")):
        return _classify_photos(
            photos=[{"id": photo_id, "filename": "a.jpg", "folder_id": folder_id, "timestamp": None}],
            folders={folder_id: str(folder_path)},
            detection_map={},
            model=ClassifierModel(
                clf=clf, model_type="bioclip", model_name="BioCLIP", labels_fingerprint="fp",
            ),
            runner=_runner(), job=_job(), db=db, reclassify=False,
        )


def test_the_classify_job_gives_a_blank_frame_no_whole_frame_guess(catalog):
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "a.jpg", _constant(221))
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [], blank_frame=True)
    clf = _classifier()

    raw_results, failed, _skipped = _classify_standalone(db, photo_id, folder_id, folder_path, clf)

    assert raw_results == []
    assert failed == 0
    clf.classify_batch_with_embedding.assert_not_called()
    assert detection_store.get_detections(db, photo_id, detector_model="full-image", min_conf=0) == []


def test_the_classify_job_still_classifies_an_empty_frame_with_content(catalog):
    """The control for the test above: only the blank-frame record skips the photo."""
    db, folder_id, folder_path = catalog
    photo_id = _add_photo(db, folder_id, folder_path, "a.jpg", _gradient(64))
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [], blank_frame=False)
    clf = _classifier()

    raw_results, _failed, _skipped = _classify_standalone(db, photo_id, folder_id, folder_path, clf)

    assert [r["prediction"] for r in raw_results] == ["Vaux's Swift"]
    assert len(detection_store.get_detections(db, photo_id, detector_model="full-image", min_conf=0)) == 1


def test_the_classify_job_anchors_no_blank_frame(catalog):
    from classify_job.job_run import _ClassifyJobRun

    db, folder_id, folder_path = catalog
    blank = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    empty = _add_photo(db, folder_id, folder_path, "empty.jpg", _gradient(64))
    detection_store.write_detection_batch(db, blank, "megadetector-v6", [], blank_frame=True)
    detection_store.write_detection_batch(db, empty, "megadetector-v6", [], blank_frame=False)
    run = _ClassifyJobRun.__new__(_ClassifyJobRun)
    run.db = db
    run.photos = [{"id": blank}, {"id": empty}]
    run.detection_map = {}

    run._anchor_empty_scene_photos("full-runtime", lambda _hash, _kind: ({}, None))

    def anchors(photo_id):
        return detection_store.get_detections(db, photo_id, detector_model="full-image", min_conf=0)

    assert anchors(blank) == []
    assert len(anchors(empty)) == 1


def test_the_plan_counts_no_fallback_for_a_blank_frame(catalog):
    """A blank frame is never classified, so the Process plan owes it nothing."""
    from services import stage_counts

    db, folder_id, folder_path = catalog
    blank = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    empty = _add_photo(db, folder_id, folder_path, "empty.jpg", _gradient(64))
    detection_store.write_detection_batch(db, blank, "megadetector-v6", [], blank_frame=True)
    detection_store.write_detection_batch(db, empty, "megadetector-v6", [], blank_frame=False)
    ids = [blank, empty]

    assert stage_counts.count_full_image_fallback_photos(db, ids) == 1
    assert stage_counts.count_full_image_classify_pending_pairs(db, "BioCLIP", "fp", ids) == 1
    from services import classify_preflight
    assert classify_preflight.get_unclassifiable_photos(db, ids) == {blank}


# -- what the user sees ---------------------------------------------------------


def test_readiness_names_a_blank_frame():
    from subject_readiness import subject_analysis_readiness

    readiness = subject_analysis_readiness({"analysis_provenance": {
        "detection": {"status": "complete", "no_qualifying_subject": True, "blank_frame": True},
        "segmentation": {},
    }})

    # ``no_qualifying_subject`` is also true of a blank frame and keeps its readers working.
    assert readiness == {
        "status": "complete", "reasons": [BLANK_FRAME_REASON, "no_qualifying_subject"], "eligible": False,
    }


def test_a_stale_detection_is_reported_before_its_blank_frame():
    """A changed file is detected again, so its old blank verdict is not shown as current."""
    from subject_readiness import subject_analysis_readiness

    readiness = subject_analysis_readiness({"analysis_provenance": {
        "detection": {"status": "complete", "current": False, "blank_frame": True},
        "segmentation": {},
    }})

    assert readiness["reasons"] == ["detection_stale"]


def test_the_readiness_explanation_says_why_nothing_ran(catalog):
    import config as cfg
    from services import analysis_retry

    db, folder_id, folder_path = catalog
    blank = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    empty = _add_photo(db, folder_id, folder_path, "empty.jpg", _gradient(64))
    detection_store.write_detection_batch(db, blank, "megadetector-v6", [], blank_frame=True)
    detection_store.write_detection_batch(db, empty, "megadetector-v6", [], blank_frame=False)

    explained = analysis_retry.explain_selected(db, [blank, empty], db.get_effective_config(cfg.load()))
    by_id = {photo["photo_id"]: photo for photo in explained["photos"]}

    assert by_id[blank]["status"] == "complete"
    assert by_id[blank]["reasons"] == [BLANK_FRAME_REASON, "no_qualifying_subject"]
    assert by_id[blank]["explanation"] == BLANK_FRAME_EXPLANATION
    assert by_id[empty]["reasons"] == ["no_qualifying_subject"]
    assert "blank frame" not in by_id[empty]["explanation"]


def test_the_detect_step_counts_blank_frames_in_a_group_of_their_own(catalog):
    from types import SimpleNamespace

    from pipeline_stages.detection import _DetectPass
    from test_pipeline_detect_summary import _StepRunner

    db, folder_id, folder_path = catalog
    blank_ids = [
        _add_photo(db, folder_id, folder_path, f"blank{n}.jpg", _constant(221)) for n in range(2)
    ]
    empty = _add_photo(db, folder_id, folder_path, "empty.jpg", _gradient(64))
    bird = _add_photo(db, folder_id, folder_path, "bird.jpg", _gradient(64))
    for pid in blank_ids:
        detection_store.write_detection_batch(db, pid, "megadetector-v6", [], blank_frame=True)
    detection_store.write_detection_batch(db, empty, "megadetector-v6", [], blank_frame=False)
    detection_store.write_detection_batch(db, bird, "megadetector-v6", [{
        "box": {"x": 0.2, "y": 0.2, "w": 0.4, "h": 0.4}, "confidence": 0.9, "category": "animal",
    }], blank_frame=False)
    photo_ids = [*blank_ids, empty, bird]
    runner = _StepRunner()
    run = SimpleNamespace(
        job={"id": "job", "_blank_frames_retired": 2}, runner=runner,
        stages={"detect": {}}, result={"stages": {}}, errors=[],
    )
    detect = _DetectPass(
        run, filter_excluded=None, source_offline_reason=lambda *_a: None,
        computation_cache_dir=None, detect_state={}, effective_vireo_dir="", loaded_models={},
    )
    detect.photos = [{"id": pid, "folder_id": folder_id, "filename": f"DSC_{pid}.NEF"} for pid in photo_ids]
    detect.folders = {folder_id: str(folder_path)}
    detect.total = 4
    detect.processed_ids = set(photo_ids)
    detect.stopped_early = False
    detect.missing_folders = {}
    detect.thread_db = db
    detect._finish()

    # Every photo is in exactly one sentence: the blank frames are not also
    # among the photos with nothing above the setting.
    assert runner.steps["detect"]["summary"] == (
        "Animal found in 1 of 4 photos. "
        "1 has nothing at or above the detector confidence setting (0.20). "
        "2 are blank frames, so detection was not run on them. "
        "2 whole-frame species guesses from an earlier run were removed from blank frames"
    )
    result = run.result["stages"]["detect"]
    assert (result["with_animal"], result["person_or_vehicle_only"]) == (1, 0)
    assert (result["nothing_detected"], result["blank_frames"]) == (1, 2)
    assert result["blank_frames_retired"] == 2


def test_the_classify_job_reports_blank_frames(catalog, monkeypatch):
    from types import SimpleNamespace

    import classify_job.job_run as job_run
    from classify_job.detection import DetectionHandoff

    db, folder_id, folder_path = catalog
    blank = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    empty = _add_photo(db, folder_id, folder_path, "empty.jpg", _gradient(64))
    detection_store.write_detection_batch(db, blank, "megadetector-v6", [], blank_frame=True)
    detection_store.write_detection_batch(db, empty, "megadetector-v6", [], blank_frame=False)
    monkeypatch.setattr(job_run, "_detect_subjects", lambda **_k: ({}, 0))
    steps = {}
    runner = SimpleNamespace(
        update_step=lambda _job_id, step, **fields: steps.setdefault(step, {}).update(fields),
        is_cancelled=lambda _job_id: False,
    )
    run = job_run._ClassifyJobRun.__new__(job_run._ClassifyJobRun)
    run.job = {"id": "job-1", "_blank_frames_retired": 1}
    run.runner = runner
    run.params = SimpleNamespace(reclassify=False)
    run.db = db
    run.vireo_dir = None
    run.folders = {folder_id: str(folder_path)}
    run.photos = [{"id": blank}, {"id": empty}]
    run.total = 2
    run.detect_handoff = DetectionHandoff()

    assert run.detect_subjects() is None

    assert steps["detect"]["summary"] == (
        "Animal found in 0 of 2 photos. "
        "1 is a blank frame, so detection was not run on it. "
        "1 whole-frame species guess from an earlier run was removed from a blank frame"
    )
    assert run.blank_frame_counts == {"blank_frames": 1, "blank_frames_retired": 1}


def test_the_classify_job_adds_nothing_without_a_blank_frame(catalog, monkeypatch):
    from types import SimpleNamespace

    import classify_job.job_run as job_run
    from classify_job.detection import DetectionHandoff

    db, folder_id, folder_path = catalog
    empty = _add_photo(db, folder_id, folder_path, "empty.jpg", _gradient(64))
    detection_store.write_detection_batch(db, empty, "megadetector-v6", [], blank_frame=False)
    monkeypatch.setattr(job_run, "_detect_subjects", lambda **_k: ({}, 0))
    steps = {}
    run = job_run._ClassifyJobRun.__new__(job_run._ClassifyJobRun)
    run.job = {"id": "job-1"}
    run.runner = SimpleNamespace(
        update_step=lambda _job_id, step, **fields: steps.setdefault(step, {}).update(fields),
        is_cancelled=lambda _job_id: False,
    )
    run.params = SimpleNamespace(reclassify=False)
    run.db = db
    run.vireo_dir = None
    run.folders = {folder_id: str(folder_path)}
    run.photos = [{"id": empty}]
    run.total = 1
    run.detect_handoff = DetectionHandoff()

    assert run.detect_subjects() is None

    assert steps["detect"]["summary"] == "Animal found in 0 of 1 photo"
    assert run.blank_frame_counts == {}


# -- a whole Process run --------------------------------------------------------


def test_a_process_run_skips_a_blank_frame_and_says_so(tmp_path, monkeypatch):
    import json
    import os

    import classifier as classifier_mod
    import classify_job
    import detector
    from pipeline_job import PipelineParams, run_pipeline_job
    from test_pipeline_job import FakeRunner, _make_job, _open_db, _setup_fake_downloaded_model

    db_path, db, ws_id = _open_db(tmp_path)
    folder_path = tmp_path / "photos"
    os.makedirs(folder_path, exist_ok=True)
    folder_id = workspace_folders.add_folder(db, str(folder_path))
    blank = _add_photo(db, folder_id, folder_path, "blank.jpg", _constant(221))
    sky = _add_photo(db, folder_id, folder_path, "sky.jpg", _gradient(64))
    collection_id = db.collections.add(
        "Card", json.dumps([{"field": "photo_ids", "value": [blank, sky]}]),
    )
    db.commit()
    _setup_fake_downloaded_model(tmp_path, monkeypatch)
    monkeypatch.setattr(detector, "ensure_megadetector_weights", lambda **_k: None)
    # What the detector answers: a blank frame without the model, and an
    # empty scene for the frame with content.
    monkeypatch.setattr(
        classify_job.detection, "detect_animals",
        lambda path: BlankFrameDetections() if path.endswith("blank.jpg") else [],
    )
    monkeypatch.setattr(classify_job.detection, "get_primary_detection", lambda _dets: None)
    classified = []

    class FakeClassifier:
        def __init__(self, *args, **kwargs):
            pass

        def classify_batch_with_embedding(self, images, threshold=0):
            classified.extend(images)
            return [
                ([{"species": "Robin", "score": 0.9}], np.zeros(512, dtype=np.float32))
                for _ in images
            ]

    monkeypatch.setattr(classifier_mod, "Classifier", FakeClassifier)
    params = PipelineParams(
        collection_id=collection_id, model_id="bioclip-vit-b-16",
        skip_extract_masks=True, skip_regroup=True,
    )

    def run():
        runner = FakeRunner()
        result = run_pipeline_job(_make_job(), runner, db_path, ws_id, params)
        summaries = [
            fields["summary"] for _job_id, step_id, fields in runner.step_updates
            if step_id == "detect" and "summary" in fields
        ]
        return result, summaries

    def whole_frame_rows(photo_id):
        return detection_store.get_detections(db, photo_id, detector_model="full-image", min_conf=0)

    result, summaries = run()

    assert len(summaries) == 1
    assert summaries[0] == (
        "Animal found in 0 of 2 photos. "
        "1 has nothing at or above the detector confidence setting (0.20). "
        "1 is a blank frame, so detection was not run on it"
    )
    assert result["stages"]["detect"]["blank_frames"] == 1
    assert result["stages"]["detect"]["nothing_detected"] == 1
    assert "blank_frames_retired" not in result["stages"]["detect"]
    # The frame with content still gets its whole-frame attempt; the blank one gets nothing.
    assert len(classified) == 1
    assert _blank_flag(db, blank) == 1
    assert _blank_flag(db, sky) == 0
    assert whole_frame_rows(blank) == []
    assert len(whole_frame_rows(sky)) == 1
    assert db.conn.execute(
        "SELECT COUNT(*) FROM predictions p JOIN detections d ON d.id = p.detection_id WHERE d.photo_id = ?",
        (blank,),
    ).fetchone()[0] == 0

    # A second run reuses the stored verdict: still skipped, still counted, nothing classified.
    result, summaries = run()

    assert summaries[0].endswith(". 1 is a blank frame, so detection was not run on it")
    assert result["stages"]["detect"]["blank_frames"] == 1
    assert len(classified) == 1
    assert whole_frame_rows(blank) == []


# -- the photo's pipeline inspector ----------------------------------------------


def test_the_pipeline_inspector_names_a_blank_frame(app_and_db):
    app, db = app_and_db
    blank, other = [row["id"] for row in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 2")]
    detection_store.write_detection_batch(db, blank, "megadetector-v6", [], blank_frame=True)
    detection_store.write_detection_batch(db, other, "megadetector-v6", [], blank_frame=False)
    client = app.test_client()

    assert client.get(f"/api/photos/{blank}/pipeline").get_json()["classification_diagnostics"]["blank_frame"] is True
    assert client.get(f"/api/photos/{other}/pipeline").get_json()["classification_diagnostics"]["blank_frame"] is False

    readiness = client.post("/api/photos/analysis-readiness", json={"photo_ids": [blank]}).get_json()
    assert readiness["photos"][0]["reasons"][0] == BLANK_FRAME_REASON
    assert readiness["photos"][0]["explanation"] == BLANK_FRAME_EXPLANATION
