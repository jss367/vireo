"""Process can retain one faint animal while keeping detector scores and review decisions."""

import sqlite3
from unittest.mock import MagicMock

import pytest
from classify_job.candidate_subjects import examine_candidates
from classify_job.classify_pass import ClassifierModel
from faint_regions import INAT21_ID
from services import detection_store, stage_counts, subject_verdicts
from test_candidate_subjects import FLOOR, _crop, _detect, _photo, _region, _spec_pass, _stage_pass
from test_candidate_subjects import db as catalog

db = catalog
MODEL = "iNat21 (EVA-02 Large)"


def _classifier(score=.5, animal_class="Aves"):
    clf = MagicMock()
    clf.classify.return_value = [{
        "species": "Wood Duck", "taxonomy": {"class": animal_class},
        "score": score, "raw_score": 15.4,
    }]
    return clf


def _check(db, photos, clf, **kwargs):
    return examine_candidates(
        db, photos, ClassifierModel(clf, "timm", MODEL, "fp"),
        min_conf=FLOOR, prepare_crop=lambda p, d: _crop(d["id"]), faint=True, **kwargs,
    )


@pytest.mark.parametrize(("score", "group", "kept"), [
    (.5, "Aves", True), (.51, "Mammalia", True), (.8, "Amphibia", True),
    (.9, "Reptilia", True), (.4999, "Aves", False), (.99, "Insecta", False),
    (.99, "Magnoliopsida", False), (.99, None, False),
])
def test_only_top_vertebrate_probability_keeps_the_box(db, score, group, kept):
    photo = _photo(db, "faint.jpg")
    (rid,) = _detect(db, photo, [_region("animal", .1)])
    clf = _classifier(score, group)
    outcome = _check(db, [photo], clf)
    assert outcome.examined == 1
    assert bool(outcome.kept_photo_ids) is kept
    record = db.candidate_subjects.evidence([rid])[rid]
    assert record["top_species"] == "Wood Duck"
    assert record["faint_score"] == score and record["faint_class"] == group
    assert record["max_match_score"] == 15.4
    assert bool(record["promoted"]) is kept
    assert db.detections.row(rid)["detector_confidence"] == .1
    assert bool(detection_store.get_detections(db, photo["id"])) is kept
    assert _check(db, [photo], clf).examined == 0
    clf.classify.assert_called_once()


def test_refusal_does_not_expose_weaker_box_and_another_label_set_can_retry(db):
    photo = _photo(db, "two.jpg")
    a, b = _detect(db, photo, [
        _region("animal", .14), _region("animal", .16, {"x": .1, "y": .1, "w": .2, "h": .3}),
    ])
    clf = _classifier(.2)
    _check(db, [photo], clf)
    assert set(db.candidate_subjects.evidence([a, b])) == {b}
    assert _check(db, [photo], clf).examined == 0
    assert [r["id"] for r in db.candidate_subjects.faint_regions(
        [photo["id"]], FLOOR, examiner=(MODEL, "different"))] == [b]
    assert not db.candidate_subjects.faint_regions([photo["id"]], .15)
    assert not db.candidate_subjects.faint_regions([photo["id"]], .1)


def test_skip_strong_rejected_and_below_band_regions(db):
    photos = [_photo(db, f"{i}.jpg") for i in range(4)]
    _detect(db, photos[0], [_region("animal", .099)])
    _detect(db, photos[1], [_region("animal", .2)])
    _detect(db, photos[2], [
        _region("animal", .14), _region("animal", .4, {"x": .1, "y": .1, "w": .2, "h": .3}),
    ])
    (rid,) = _detect(db, photos[3], [_region("animal", .15)])
    subject_verdicts.set_subject_verdict(db, rid, "not_animal")
    clf = _classifier()
    assert not _check(db, photos, clf).examined
    assert not db.candidate_subjects.faint_regions([p["id"] for p in photos], .3)
    clf.classify.assert_not_called()


def test_unreadable_or_cancelled_regions_stay_pending(db):
    photo = _photo(db, "unreadable.jpg")
    _detect(db, photo, [_region("animal", .16)])
    clf = _classifier()
    assert not _check(db, [photo], clf, should_stop=lambda: True).examined
    clf.classify.side_effect = RuntimeError("unavailable")
    assert _check(db, [photo], clf).unread == 1
    assert _check(db, [photo], _classifier()).examined == 1


@pytest.mark.parametrize("fresh", [True, False])
def test_process_classifies_the_kept_region_on_fresh_and_filtered_detector_caches(db, fresh, tmp_path):
    from PIL import Image
    from pipeline_job import _cached_classify_detections

    Image.new("RGB", (64, 48), "green").save(tmp_path / "duck.jpg")
    photo = _photo(db, "duck.jpg")
    pid = photo["id"]
    (rid,) = _detect(db, photo, [_region("animal", .14)])
    spec = _spec_pass(0, MODEL, _classifier(), "timm")
    spec.spec["id"] = INAT21_ID
    stage = _stage_pass(db, [photo], [spec.spec])
    stage.pipeline_cfg = {"check_faint_regions": False}
    stage.cached_classify_detections = _cached_classify_detections
    stage.cached_detections = {pid: [dict(db.detections.row(rid))] if fresh else []}
    assert not stage._keep_recognized_candidates(spec).examined
    stage.pipeline_cfg = {}
    assert stage._keep_recognized_candidates(spec).kept_photo_ids == {pid}
    score = db.subjects.analysis(rid)["quality_score"]
    assert score > 0
    assert db.photos.get(pid)["quality_score"] == score
    assert db.subjects.primary_state(pid)["detection_id"] == rid
    targets, fallback = stage._detections_to_classify(spec, photo)
    assert not fallback and [r["id"] for r in targets] == [rid]
    stage.run.result = {"stages": {"classify": {}}}
    stage._report_faint_regions()
    assert stage.run.result["stages"]["classify"]["faint_regions"] == {"examined": 1, "kept": 1, "unread": 0}
    assert not stage._keep_recognized_candidates(spec).examined
    spec.clf.classify.assert_called_once()


def test_kept_region_reaches_analysis_grouping_inspector_and_undo(db):
    import subjects
    from pipeline import load_photo_features
    from services.edit_history import undo_last_edit
    from web.pipeline import _inspector_regions

    photo = _photo(db, "duck.jpg")
    pid = photo["id"]
    (rid,) = _detect(db, photo, [_region("animal", .14)])
    _check(db, [photo], _classifier(.91))
    db.predictions.add(rid, "Wood Duck", .91, MODEL)
    db.commit()
    assert stage_counts.count_photos_pending_masks(db, [pid], min_conf=.2)["pending"] == 1
    assert db.detections.subject_group_counts([pid], .2)["with_animal"] == 1
    features = load_photo_features(db, photo_ids=[pid])[0]
    assert features["species_top5"][0][0] == "Wood Duck"
    assert features["detection_box"]["x"] == .1
    assert db.predictions.get_rows(photo_ids=[pid])[0]["species"] == "Wood Duck"
    region = subjects.payload(db, pid)["subjects"][0]
    assert "0.14" in region["faint_reason"] and "Wood Duck (0.91)" in region["faint_reason"]
    inspector = _inspector_regions(db, pid, detection_store.get_detections(db, pid), [], FLOOR)
    assert inspector[0]["faint_reason"] == region["faint_reason"]
    subject_verdicts.set_subject_verdict(db, rid, "not_animal")
    assert not subjects.retained(db, pid)
    assert not db.predictions.get_rows(photo_ids=[pid])
    assert not db.candidate_subjects.faint_regions([pid], FLOOR)
    assert undo_last_edit(db)
    assert subjects.payload(db, pid)["primary_detection_id"] == rid


def test_redetection_and_portable_evidence_preserve_a_keep(db):
    from computation_cache import CacheFormatError, _subject_for_detection, _validate_box_subject

    photo = _photo(db, "bird.jpg")
    box = _region("animal", .13)
    (rid,) = _detect(db, photo, [box])
    _check(db, [photo], _classifier())
    assert _detect(db, photo, [box], runtime="rt2") == [rid]
    (row,) = detection_store.get_detections(db, photo["id"])
    assert row["kept_subject"] and row["detector_confidence"] == .13
    portable = _subject_for_detection("region", row, db, rid)
    _validate_box_subject(portable)
    assert portable["candidate_subject"]["faint_score"] == .5
    portable["candidate_subject"]["faint_score"] = .4
    with pytest.raises(CacheFormatError):
        _validate_box_subject(portable)


def test_upgrade_preserves_existing_rows_and_adds_no_keeps():
    import schema

    with sqlite3.connect(":memory:") as conn:
        conn.executescript("""
            CREATE TABLE detections (id INTEGER PRIMARY KEY, detector_confidence REAL, kept_subject INTEGER);
            CREATE TABLE subject_candidates (detection_id INTEGER, promoted INTEGER);
            INSERT INTO detections VALUES (1, .12, 0);
            INSERT INTO subject_candidates VALUES (1, 1);
            PRAGMA user_version = 67;
        """)
        schema._apply_pending(conn)
        schema._apply_pending(conn)
        assert conn.execute("SELECT detector_confidence, kept_subject FROM detections").fetchone() == (.12, 0)
        assert conn.execute("SELECT promoted, faint_class, faint_score FROM subject_candidates").fetchone() == (1, None, None)


def test_plan_and_run_agree_on_pending_checks(tmp_path, monkeypatch):
    from labels_fingerprint import TOL_SENTINEL
    from pipeline_plan import compute_plan
    from test_pipeline_plan import _add_photo_with_detection, _make_db, _params

    db, folder = _make_db(tmp_path)
    _, rid = _add_photo_with_detection(db, folder, "faint.jpg", conf=.19)
    _add_photo_with_detection(db, folder, "noise.jpg", conf=.09)
    monkeypatch.setattr("models.get_models", lambda: [
        {"id": INAT21_ID, "name": MODEL, "model_type": "timm", "downloaded": True,
         "model_str": "hf-hub:timm/eva02_large_patch14_clip_336.merged2b_ft_inat21"},
    ])
    monkeypatch.setattr("labels.get_active_labels", lambda: [])
    monkeypatch.setattr("labels.get_saved_labels", lambda: [])
    monkeypatch.setattr("computation_cache.megadetector_runtime_fingerprint", lambda: "current-runtime")

    def plan():
        return compute_plan(db, _params(model_ids=[INAT21_ID]), str(tmp_path / "test.db"))["stages"]["Classify"]

    preview = plan()
    assert preview["state"] == "will-run"
    assert preview["detail"]["faint_regions"] == 1
    assert preview["detail"]["without_subject"] == 2
    assert "strongest faint region on 1" in preview["summary"]
    db.candidate_subjects.record(rid, {
        "detector_category": "animal", "classifier_model": MODEL, "labels_fingerprint": TOL_SENTINEL,
        "faint_class": "Insecta", "faint_score": .87,
    }, promoted=False)
    db.commit()
    assert "faint_regions" not in plan()["detail"]
    db.close()


def test_bioclip_only_reports_skip_when_a_faint_region_exists(db):
    photo = _photo(db, "duck.jpg")
    _detect(db, photo, [_region("animal", .16)])
    spec = _spec_pass(0, "BioCLIP", _classifier())
    stage = _stage_pass(db, [photo], [spec.spec])
    stage.pipeline_cfg = {}
    stage.faint = None
    stage.run.result = {"stages": {"classify": {}}}
    stage._keep_recognized_candidates(spec)
    stage._report_faint_regions()
    assert "iNat21 did not run" in stage.run.result["stages"]["classify"]["faint_notice"]
    spec.clf.classify.assert_not_called()


def test_reviewer_rejection_during_inference_wins(db):
    photo = _photo(db, "bird.jpg")
    (rid,) = _detect(db, photo, [_region("animal", .11)])
    clf = _classifier()

    def reject(*args, **kwargs):
        subject_verdicts.set_subject_verdict(db, rid, "not_animal")
        return clf.classify.return_value

    clf.classify.side_effect = reject
    assert not _check(db, [photo], clf).kept_photo_ids
    assert not db.candidate_subjects.evidence([rid])
    assert not db.detections.row(rid)["kept_subject"]


def test_eligibility_recheck_holds_the_writer_lock(db, monkeypatch):
    from repositories.candidate_subjects import CandidateSubjectRepository

    photo = _photo(db, "bird.jpg")
    _detect(db, photo, [_region("animal", .11)])
    locked = []
    original = CandidateSubjectRepository.faint_regions

    def spy(self, *args, **kwargs):
        locked.append(db.conn.in_transaction)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(CandidateSubjectRepository, "faint_regions", spy)
    assert _check(db, [photo], _classifier()).kept_photo_ids
    # The selection runs before inference; the recheck must already hold
    # the lock, so a reviewer's subject cannot land before the keep.
    assert locked[-1] is True


def test_standalone_classify_checks_a_faint_box_before_using_the_whole_photo(db, tmp_path, monkeypatch):
    from test_candidate_subjects import _job_run

    photo = _photo(db, "faint.jpg")
    (rid,) = _detect(db, photo, [_region("animal", .15)])
    run = _job_run(db, [photo], set(), _classifier(), tmp_path)
    run.active_model = {"id": INAT21_ID}
    run.model_type, run.model_name = "timm", MODEL
    monkeypatch.setattr("classify_job.classify_pass._prepare_image", lambda *args: (_crop(rid), "", ""))
    assert run.keep_recognized_candidates() is None
    assert run.detection_map[photo["id"]][0]["id"] == rid
    assert "1 faint region kept" in run.faint_notice


def test_inat21_sends_a_faint_subject_back_to_bioclip_once(db):
    duck = _photo(db, "duck.jpg")
    (rid,) = _detect(db, duck, [_region("animal", .14)])
    spec = _spec_pass(1, MODEL, _classifier(), "timm")
    spec.spec["id"] = INAT21_ID
    stage = _stage_pass(db, [duck], [{"id": "bioclip-2", "name": "BioCLIP"}, spec.spec])
    stage.pipeline_cfg = {}
    stage.cached_detections = {duck["id"]: []}
    stage._keep_recognized_candidates(spec)
    stage._keep_recognized_candidates(spec)
    assert stage.late_regions == {0: {rid}}
    assert stage.late_photos == {duck["id"]}
    assert [d["id"] for d in stage.cached_detections[duck["id"]]] == [rid]
