"""Photos left without a subject because the detector found only a person or vehicle.

MegaDetector labels some animals "person" or "vehicle". A finished run says
how many photos that left without a subject and whether a classifier looked
at them, Browse can filter to them, and a reviewer can keep such a region as
an animal subject in one Undo step.
"""
from unittest.mock import MagicMock

import pytest
from classify_job.candidate_subjects import (
    PersonVehicleOnly,
    person_vehicle_only,
    with_person_vehicle_only,
)
from job_summaries import describe_result
from repositories.candidate_subjects import REVIEWER_CHECK
from repositories.prediction_review import AUTO_MATCH_REVIEW_MARKER
from services import detection_store, photo_ingest, stage_counts, subject_verdicts, workspace_folders
from services.edit_history import redo_last_undo, undo_last_edit
from subjects import payload

FLOOR = 0.2
BOX = {"x": 0.1, "y": 0.2, "w": 0.5, "h": 0.6}
OTHER_BOX = {"x": 0.65, "y": 0.1, "w": 0.3, "h": 0.5}
BROWSE_HINT = (
    'To see these photos, filter Browse by "Only a person or vehicle region". '
    'Where the detector was wrong, open the photo and choose "This is an animal" '
    "in its Subjects panel."
)


@pytest.fixture
def db(tmp_path, monkeypatch):
    import config as cfg
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    database = Database(str(tmp_path / "test.db"))
    ws = database.ensure_default_workspace()
    database.commit()
    database.set_active_workspace(ws)
    database.folder_id = workspace_folders.add_folder(database, str(tmp_path), name="p")
    return database


def _photo(db, name):
    pid = photo_ingest.add_photo(
        db, db.folder_id, name, extension=".jpg", file_size=100, file_mtime=1.0,
    )
    db.commit()
    return pid


def _detect(db, photo_id, detections):
    ids = detection_store.write_detection_batch(db, photo_id, "megadetector-v6", detections)
    db.commit()
    return ids


def _region(category, confidence, box=BOX):
    return {"box": box, "confidence": confidence, "category": category}


def _check(db, detection_id, *, promoted, model="BioCLIP"):
    db.candidate_subjects.record(detection_id, {
        "detector_category": "person", "classifier_model": model,
        "labels_fingerprint": "fp1", "top_species": "Wood Duck",
        "max_match_score": 0.3, "background_score": 0.25, "background_prompt": "water",
    }, promoted=promoted)
    db.commit()


def _category(db, detection_id):
    return db.detections.row(detection_id)["category"]


@pytest.fixture
def scene(db):
    """Six photos, one per way a person/vehicle region can stand."""
    unchecked = _photo(db, "unchecked.jpg")
    (unchecked_region,) = _detect(db, unchecked, [_region("person", 0.44)])
    not_recognized = _photo(db, "not_recognized.jpg")
    (examined,) = _detect(db, not_recognized, [_region("vehicle", 0.6)])
    _check(db, examined, promoted=False)
    kept = _photo(db, "kept.jpg")
    (kept_region,) = _detect(db, kept, [_region("person", 0.5)])
    _check(db, kept_region, promoted=True)
    with_animal = _photo(db, "with_animal.jpg")
    _detect(db, with_animal, [_region("person", 0.5), _region("animal", 0.7, OTHER_BOX)])
    below_floor = _photo(db, "below_floor.jpg")
    _detect(db, below_floor, [_region("person", 0.1)])
    empty = _photo(db, "empty.jpg")
    _detect(db, empty, [])
    return {
        "unchecked": unchecked, "unchecked_region": unchecked_region,
        "not_recognized": not_recognized, "kept": kept, "with_animal": with_animal,
        "below_floor": below_floor, "empty": empty,
        "all": [unchecked, not_recognized, kept, with_animal, below_floor, empty],
    }


# -- the count ----------------------------------------------------------


def test_only_photos_whose_retained_regions_are_all_people_or_vehicles_count(db, scene):
    found = db.candidate_subjects.person_vehicle_only(scene["all"], FLOOR)
    assert found == {scene["unchecked"]: False, scene["not_recognized"]: True}
    assert person_vehicle_only(db, scene["all"], FLOOR) == PersonVehicleOnly(
        not_checked=1, not_recognized=1,
    )
    # Scoped to the photos asked about.
    assert person_vehicle_only(db, [scene["kept"], scene["empty"]], FLOOR).total == 0


def test_a_rejected_person_region_no_longer_counts(db, scene):
    subject_verdicts.set_subject_verdict(db, scene["unchecked_region"], "not_animal")
    assert scene["unchecked"] not in db.candidate_subjects.person_vehicle_only(scene["all"], FLOOR)


@pytest.mark.parametrize(("found", "kwargs", "expected"), [
    (PersonVehicleOnly(), {"ran_check": True}, None),
    (
        PersonVehicleOnly(not_checked=86),
        {"ran_check": False, "unable": ["iNat21 (EVA-02 Large)"]},
        "86 photos have no subject because the detector found only a person or vehicle in them. "
        "They were not checked for an animal, because iNat21 (EVA-02 Large) cannot run that check. "
        + BROWSE_HINT,
    ),
    (
        PersonVehicleOnly(not_recognized=1),
        {"ran_check": True},
        "1 photo has no subject because the detector found only a person or vehicle in it. "
        "The classifier recognized no animal in it. " + BROWSE_HINT,
    ),
    (
        PersonVehicleOnly(not_checked=1, not_recognized=12),
        {"ran_check": True},
        "13 photos have no subject because the detector found only a person or vehicle in them. "
        "The classifier recognized no animal in 12 of them. "
        "1 of them was not checked for an animal, because the region could not be read "
        "or the run stopped first. " + BROWSE_HINT,
    ),
    (
        PersonVehicleOnly(not_checked=2),
        {"ran_check": False},
        "2 photos have no subject because the detector found only a person or vehicle in them. "
        "They were not checked for an animal, because no classifier that can run that check ran. "
        + BROWSE_HINT,
    ),
    (
        PersonVehicleOnly(not_checked=2),
        {"ran_check": False, "unable": ["A", "B", "C"]},
        "2 photos have no subject because the detector found only a person or vehicle in them. "
        "They were not checked for an animal, because A, B and C cannot run that check. "
        + BROWSE_HINT,
    ),
])
def test_the_sentence_says_whether_a_classifier_looked(found, kwargs, expected):
    assert found.describe(**kwargs) == expected


# -- the run results ----------------------------------------------------


def test_standalone_result_names_the_classifier_that_cannot_check(db, scene):
    result = with_person_vehicle_only(
        {"total": 6}, db, scene["all"], FLOOR,
        model_name="iNat21 (EVA-02 Large)", model_type="timm", ran=True,
    )
    assert result["person_vehicle_only"] == {"not_checked": 1, "not_recognized": 1}
    assert "1 of them was not checked for an animal, because iNat21 (EVA-02 Large) cannot run that check." in (
        result["person_vehicle_only_notice"]
    )
    described = describe_result("classify", {**result, "classified": 4})
    assert result["person_vehicle_only_notice"] in described["details"]
    assert described["summary"].startswith("4 of 6 photos classified")


def test_standalone_result_has_no_sentence_when_every_photo_has_a_subject(db, scene):
    result = with_person_vehicle_only(
        {"total": 2}, db, [scene["kept"], scene["with_animal"]], FLOOR,
        model_name="BioCLIP", model_type="bioclip", ran=True,
    )
    assert result == {"total": 2, "person_vehicle_only": {"not_checked": 0, "not_recognized": 0}}


def test_a_cached_only_run_says_no_classifier_ran(db, scene):
    result = with_person_vehicle_only(
        {}, db, [scene["unchecked"]], FLOOR, model_name="BioCLIP", model_type="bioclip", ran=False,
    )
    assert "because no classifier that can run that check ran" in result["person_vehicle_only_notice"]


def _stage(db, photo_ids, check_models, *, weak=()):
    from pipeline_stages.classification import _ClassifyPass

    stage = object.__new__(_ClassifyPass)
    stage.thread_db = db
    stage.photos = [{"id": pid} for pid in photo_ids]
    stage.detector_confidence = FLOOR
    stage.contextual_weak_ids = set(weak)
    stage.candidate_check_models = check_models
    stage.stand_in_report = None
    stage.run = MagicMock()
    stage.run.control.should_abort.return_value = False
    stage.run.result = {"stages": {"classify": {}}}
    return stage


def test_process_notes_photos_no_classifier_could_check(db, scene):
    stage = _stage(db, scene["all"], {"iNat21 (EVA-02 Large)": False})
    stage._report_person_vehicle_only()
    assert stage.run.result["stages"]["classify"]["person_vehicle_only"] == {
        "not_checked": 1, "not_recognized": 1,
    }
    (message,), _ = stage.run.note.call_args
    assert message.startswith("[person_vehicle_only] 2 photos have no subject")
    assert "because iNat21 (EVA-02 Large) cannot run that check" in message
    assert "person_vehicle_only_notice" not in stage.run.result


def test_process_reports_unrecognized_regions_as_a_detail_not_a_note(db, scene):
    stage = _stage(db, [scene["not_recognized"], scene["kept"]], {"BioCLIP": True})
    stage._report_person_vehicle_only()
    stage.run.note.assert_not_called()
    notice = stage.run.result["person_vehicle_only_notice"]
    assert notice.startswith("1 photo has no subject")
    # The Jobs panel shows the sentence as a detail line of the run.
    assert notice in describe_result("pipeline", stage.run.result)["details"]


def test_process_leaves_weak_rescue_photos_and_aborted_runs_out(db, scene):
    stage = _stage(db, scene["all"], {"BioCLIP": True}, weak=[scene["unchecked"]])
    stage._report_person_vehicle_only()
    assert stage.run.result["stages"]["classify"]["person_vehicle_only"] == {
        "not_checked": 0, "not_recognized": 1,
    }
    aborted = _stage(db, scene["all"], {"BioCLIP": True})
    aborted.run.control.should_abort.return_value = True
    aborted._report_person_vehicle_only()
    assert aborted.run.result == {"stages": {"classify": {}}}


# -- the Browse filter --------------------------------------------------


def _matching(db, op, value):
    rule = {"field": "person_vehicle_region", "op": op, "value": value}
    return {row["id"] for row in db.collections.query_photos([rule], per_page=100)}


def test_browse_filter_finds_exactly_the_counted_photos(db, scene):
    assert _matching(db, "is", "not_checked") == {scene["unchecked"]}
    assert _matching(db, "is", "not_recognized") == {scene["not_recognized"]}
    both = _matching(db, "in", ["not_checked", "not_recognized"])
    assert both == set(db.candidate_subjects.person_vehicle_only(scene["all"], FLOOR))
    assert _matching(db, "not_in", ["not_checked", "not_recognized"]) == set(scene["all"]) - both
    assert _matching(db, "is not", "not_checked") == set(scene["all"]) - {scene["unchecked"]}
    assert _matching(db, "in", []) == set()


def test_keeping_the_region_takes_the_photo_out_of_the_filter(db, scene):
    subject_verdicts.set_subject_verdict(db, scene["unchecked_region"], "animal")
    assert _matching(db, "in", ["not_checked", "not_recognized"]) == {scene["not_recognized"]}


# -- "This is an animal" ------------------------------------------------


def test_keeping_a_person_region_makes_it_a_subject_and_keeps_the_detectors_label(db, scene):
    photo_id, region = scene["unchecked"], scene["unchecked_region"]
    before = payload(db, photo_id)
    assert before["subjects"] == []
    assert [(r["id"], r["category"], r["checked_by"]) for r in before["person_vehicle_regions"]] == [
        (region, "person", None),
    ]

    result = subject_verdicts.set_subject_verdict(db, region, "animal", source="reviewer", reason="a duck")
    assert result["changed"] and result["verdict"] == "animal" and result["previous_verdict"] is None
    assert _category(db, region) == "animal"
    assert db.candidate_subjects.reviewer_kept(region)
    # Every reader of retained animal regions sees it.
    assert [d["id"] for d in detection_store.get_detections(db, photo_id)] == [region]
    after = payload(db, photo_id)
    (subject,) = after["subjects"]
    assert subject["id"] == region and subject["is_primary"]
    assert subject["detector_category"] == "person" and subject["kept_by"] == "reviewer"
    assert after["primary_detection_id"] == region
    assert after["person_vehicle_regions"] == []
    # It reads like a classifier's keep to the readers that share that model.
    (kept,) = db.candidate_subjects.kept_regions([photo_id])[photo_id]
    assert kept["detector_category"] == "person"
    check = db.candidate_subjects.evidence([region])[region]
    assert check["classifier_model"] == REVIEWER_CHECK and check["promoted"]


def test_a_kept_region_is_pending_work_for_the_next_process_run(db, scene):
    photo_id, region = scene["unchecked"], scene["unchecked_region"]
    assert stage_counts.count_classify_pending_pairs(db, "BioCLIP", "fp1", [photo_id], FLOOR) == 0
    subject_verdicts.set_subject_verdict(db, region, "animal")
    assert stage_counts.count_classify_pending_pairs(db, "BioCLIP", "fp1", [photo_id], FLOOR) == 1
    assert stage_counts.count_photos_pending_masks(db, [photo_id], FLOOR)["pending"] == 1
    # No classifier examines it as a candidate again: it is an animal region now.
    assert stage_counts.candidate_subject_ids(db, [photo_id], FLOOR) == set()


def test_keeping_is_one_undo_step_and_redo_keeps_it_again(db, scene):
    photo_id, region = scene["unchecked"], scene["unchecked_region"]
    result = subject_verdicts.set_subject_verdict(db, region, "animal", source="reviewer", reason="a duck")
    (entry,) = db.edit_history.list_recent()
    assert entry["id"] == result["edit_id"] and entry["action_type"] == "subject_verdict"
    assert entry["description"] == "Kept a person/vehicle region as an animal subject — reviewer: a duck"

    undo_last_edit(db)
    assert _category(db, region) == "person"
    assert not db.candidate_subjects.reviewer_kept(region)
    assert payload(db, photo_id)["subjects"] == []
    assert [r["id"] for r in payload(db, photo_id)["person_vehicle_regions"]] == [region]

    redo_last_undo(db)
    assert _category(db, region) == "animal"
    assert [s["id"] for s in payload(db, photo_id)["subjects"]] == [region]


def test_a_redetect_that_finds_the_same_region_does_not_undo_the_keep(db, scene):
    photo_id, region = scene["unchecked"], scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    assert _detect(db, photo_id, [_region("person", 0.44)]) == [region]
    assert _category(db, region) == "animal"
    assert db.candidate_subjects.reviewer_kept(region)
    # A new detector runtime retires the rows and restores the ones it reproduces.
    detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6", [_region("person", 0.44)], runtime_fingerprint="rt-2",
    )
    db.commit()
    assert _category(db, region) == "animal"
    assert [d["id"] for d in detection_store.get_detections(db, photo_id)] == [region]


def test_taking_the_verdict_back_returns_the_region_to_the_detectors_label(db, scene):
    photo_id, region = scene["unchecked"], scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    back = subject_verdicts.set_subject_verdict(db, region, None)
    assert back["changed"] and back["previous_verdict"] == "animal"
    assert _category(db, region) == "person"
    assert payload(db, photo_id)["subjects"] == []
    assert db.edit_history.list_recent()[0]["description"] == "Returned region to the detector's label"
    assert subject_verdicts.set_subject_verdict(db, region, None)["changed"] is False


def test_rejecting_a_kept_region_withdraws_the_keep_and_undo_restores_it(db, scene):
    photo_id, region = scene["unchecked"], scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    rejected = subject_verdicts.set_subject_verdict(db, region, "not_animal")
    assert rejected["previous_verdict"] == "animal"
    assert db.detections.row(region)["subject_verdict"] == "not_animal"
    assert _category(db, region) == "person"
    assert [r["id"] for r in payload(db, photo_id)["rejected"]] == [region]

    undo_last_edit(db)
    assert db.detections.row(region)["subject_verdict"] is None
    assert _category(db, region) == "animal"
    assert [s["id"] for s in payload(db, photo_id)["subjects"]] == [region]


def _classify(db, region):
    """What a Process run stores for a kept region: a run, its match summary and two guesses."""
    db.predictions.add(region, "Wood Duck", 0.8, "BioCLIP", labels_fingerprint="fp1")
    # A runner-up is stored as an alternative, which is not a review decision.
    db.predictions.add(
        region, "Mandarin Duck", 0.1, "BioCLIP", labels_fingerprint="fp1", status="alternative",
    )
    db.model_runs.record_classifier_run(region, "BioCLIP", "fp1", 2)
    db.model_runs.record_classifier_match_score(region, "BioCLIP", "fp1", 0.3)
    db.commit()
    return {
        species: db.predictions.id_for_key(region, "BioCLIP", "fp1", species)
        for species in ("Wood Duck", "Mandarin Duck")
    }


def _species(db, region):
    return sorted(
        species for species in ("Wood Duck", "Mandarin Duck")
        if db.predictions.id_for_key(region, "BioCLIP", "fp1", species) is not None
    )


ONE_REMOVED = (
    "Removed 1 unreviewed species prediction from this region, which is no longer an "
    "animal subject. Keeping it as an animal again does not bring them back: run "
    "Process to identify it."
)
TWO_REMOVED = ONE_REMOVED.replace("1 unreviewed species prediction", "2 unreviewed species predictions")


def test_taking_a_keep_back_removes_the_predictions_nobody_reviewed(db, scene):
    photo_id, region = scene["unchecked"], scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    ids = _classify(db, region)
    db.predictions.set_review_status(ids["Wood Duck"], db.require_workspace_id(), "accepted")
    db.commit()
    assert stage_counts.count_classify_pending_pairs(db, "BioCLIP", "fp1", [photo_id], FLOOR) == 0

    back = subject_verdicts.set_subject_verdict(db, region, None)

    assert back["predictions_removed"] == 1
    assert back["notice"] == ONE_REMOVED
    # The accepted prediction is the user's decision and stays.
    assert _species(db, region) == ["Wood Duck"]
    assert not db.model_runs.has_classifier_match_score(region, "BioCLIP", "fp1")
    # Kept again, the region is work for the next run, not taken as classified.
    subject_verdicts.set_subject_verdict(db, region, "animal")
    assert stage_counts.count_classify_pending_pairs(db, "BioCLIP", "fp1", [photo_id], FLOOR) == 1


def test_a_species_the_run_matched_to_a_tag_is_not_a_review_decision(db, scene):
    region = scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    # The classify job accepts a species already tagged on the photo itself.
    db.predictions.add(
        region, "Wood Duck", 0.8, "BioCLIP", labels_fingerprint="fp1", category="match",
        status="accepted", individual=AUTO_MATCH_REVIEW_MARKER,
    )
    db.commit()

    back = subject_verdicts.set_subject_verdict(db, region, None)

    assert back["predictions_removed"] == 1
    assert _species(db, region) == []


def test_a_matched_species_the_user_rejected_stays(db, scene):
    region = scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    db.predictions.add(
        region, "Wood Duck", 0.8, "BioCLIP", labels_fingerprint="fp1", category="match",
        status="accepted", individual=AUTO_MATCH_REVIEW_MARKER,
    )
    wood_duck = db.predictions.id_for_key(region, "BioCLIP", "fp1", "Wood Duck")
    db.predictions.set_review_status(wood_duck, db.require_workspace_id(), "rejected")
    db.commit()

    back = subject_verdicts.set_subject_verdict(db, region, None)

    assert back["predictions_removed"] == 0
    assert _species(db, region) == ["Wood Duck"]


def test_undoing_a_keep_removes_its_predictions_and_says_so(db, scene):
    region = scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    _classify(db, region)

    undone = undo_last_edit(db)

    assert _category(db, region) == "person"
    assert _species(db, region) == []
    assert undone["notice"] == TWO_REMOVED
    # Redo keeps the region again; only a Process run identifies it.
    redone = redo_last_undo(db)
    assert _category(db, region) == "animal"
    assert _species(db, region) == []
    assert "notice" not in redone


def test_rejecting_a_kept_region_removes_its_unreviewed_predictions(db, scene):
    region = scene["unchecked_region"]
    subject_verdicts.set_subject_verdict(db, region, "animal")
    _classify(db, region)

    rejected = subject_verdicts.set_subject_verdict(db, region, "not_animal")

    assert rejected["predictions_removed"] == 2 and rejected["notice"] == TWO_REMOVED
    undo_last_edit(db)
    assert _category(db, region) == "animal"
    assert _species(db, region) == []


def test_a_region_a_classifier_also_keeps_keeps_its_predictions(db, scene):
    (region,) = [d["id"] for d in detection_store.get_detections(db, scene["kept"])]
    assert db.candidate_subjects.keep_by_reviewer(region)
    db.commit()
    _classify(db, region)

    back = subject_verdicts.set_subject_verdict(db, region, None)

    assert back["changed"] and back["predictions_removed"] == 0 and "notice" not in back
    assert _category(db, region) == "animal"
    assert _species(db, region) == ["Mandarin Duck", "Wood Duck"]


def test_restoring_a_rejected_animal_region_deletes_nothing(db, scene):
    (region,) = [
        d["id"] for d in detection_store.get_detections(db, scene["with_animal"])
        if d["category"] == "animal"
    ]
    _classify(db, region)
    rejected = subject_verdicts.set_subject_verdict(db, region, "not_animal")
    restored = subject_verdicts.set_subject_verdict(db, region, None)

    assert rejected["predictions_removed"] == 0 and restored["predictions_removed"] == 0
    assert _species(db, region) == ["Mandarin Duck", "Wood Duck"]
    assert db.model_runs.has_classifier_match_score(region, "BioCLIP", "fp1")


def test_withdrawing_the_reviewers_keep_leaves_a_classifiers_keep(db, scene):
    photo_id = scene["kept"]
    (region,) = [d["id"] for d in detection_store.get_detections(db, photo_id)]
    assert db.candidate_subjects.keep_by_reviewer(region)
    db.candidate_subjects.withdraw_reviewer(region)
    db.commit()
    assert _category(db, region) == "animal"
    assert payload(db, photo_id)["subjects"][0]["kept_by"] == "classifier"


def test_only_a_retained_person_or_vehicle_region_can_be_kept(db, scene):
    (animal,) = [d["id"] for d in detection_store.get_detections(db, scene["with_animal"])
                 if d["category"] == "animal"]
    with pytest.raises(subject_verdicts.SubjectVerdictError, match="already an animal subject") as raised:
        subject_verdicts.set_subject_verdict(db, animal, "animal")
    assert raised.value.status == 400
    (weak,) = [d["id"] for d in detection_store.get_detections(db, scene["below_floor"], min_conf=0)]
    with pytest.raises(subject_verdicts.SubjectVerdictError, match="at or above the detector confidence threshold"):
        subject_verdicts.set_subject_verdict(db, weak, "animal")
    assert _category(db, weak) == "person"
    assert db.edit_history.list_recent() == []


def test_the_panel_names_the_classifier_that_recognized_no_animal(db, scene):
    (region,) = payload(db, scene["not_recognized"])["person_vehicle_regions"]
    assert region["category"] == "vehicle" and region["checked_by"] == "BioCLIP"
    assert region["detector_confidence"] == pytest.approx(0.6)
    assert {key: region[key] for key in "xywh"} == BOX


# -- routes -------------------------------------------------------------


def test_route_keeps_a_person_region_and_undoes_it(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    photo_id = db.photos.list_page()[0]["id"]
    (region,) = detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6", [_region("person", 0.44)],
    )
    db.commit()
    listed = client.get(f"/api/photos/{photo_id}/subjects").json
    assert [r["id"] for r in listed["person_vehicle_regions"]] == [region]
    # The panel shows the region's crop next to the button: the crop route
    # accepts the region (this fixture's photo has no file to decode).
    crop = client.get(f"/photos/{photo_id}/crop", query_string={"detection_id": region})
    assert crop.status_code == 500 and b"Subject not found" not in crop.data

    bad = client.post(f"/api/detections/{region}/subject-verdict", json={"verdict": "maybe"})
    assert bad.status_code == 400 and "'animal'" in bad.json["error"]

    response = client.post(f"/api/detections/{region}/subject-verdict", json={"verdict": "animal"})
    assert response.status_code == 200, response.json
    body = response.json
    assert body["changed"] and body["verdict"] == "animal" and body["previous_verdict"] is None
    (subject,) = body["subjects"]["subjects"]
    assert subject["id"] == region and subject["kept_by"] == "reviewer"
    assert subject["detector_category"] == "person"
    assert body["subjects"]["person_vehicle_regions"] == []
    assert client.get("/api/undo/status").json["count"] == 1

    again = client.post(f"/api/detections/{region}/subject-verdict", json={"verdict": "animal"})
    assert again.status_code == 200 and again.json["changed"] is False

    assert client.post("/api/undo").status_code == 200
    assert _category(db, region) == "person"
    assert client.get(f"/api/photos/{photo_id}/subjects").json["subjects"] == []
    assert client.post("/api/redo").status_code == 200
    assert _category(db, region) == "animal"


def test_route_and_undo_say_when_a_withdrawn_keep_removed_predictions(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    photo_id = db.photos.list_page()[0]["id"]
    (region,) = detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6", [_region("person", 0.44)],
    )
    db.commit()
    url = f"/api/detections/{region}/subject-verdict"

    assert client.post(url, json={"verdict": "animal"}).status_code == 200
    _classify(db, region)
    undone = client.post("/api/undo").json
    assert undone["ok"] and undone["notice"] == TWO_REMOVED
    assert "notice" not in client.post("/api/redo").json

    _classify(db, region)
    back = client.post(url, json={"verdict": None}).json
    assert back["predictions_removed"] == 2 and back["notice"] == TWO_REMOVED
    # Nothing is left for a reader to list as this region's species.
    assert [r for r in db.predictions.get_rows(photo_ids=[photo_id]) if r["detection_id"] == region] == []


def test_route_refuses_to_keep_an_animal_region(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    photo_id = db.photos.list_page()[0]["id"]
    (animal,) = detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6", [_region("animal", 0.9)],
    )
    db.commit()
    response = client.post(f"/api/detections/{animal}/subject-verdict", json={"verdict": "animal"})
    assert response.status_code == 400
    assert response.json["error"] == "This region is already an animal subject"
    assert client.get("/api/undo/status").json["count"] == 0


def test_filter_registry_offers_the_field_with_labels(app_and_db):
    app, _ = app_and_db
    fields = {f["key"]: f for f in app.test_client().get("/api/filters/fields").json["fields"]}
    field = fields["person_vehicle_region"]
    assert field["label"] == "Only a person or vehicle region"
    assert field["values"] == ["not_checked", "not_recognized"]
    assert field["labels"]["not_checked"] == "Not checked for an animal"


def test_inspector_says_who_kept_the_region(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    photo_id = db.photos.list_page()[0]["id"]
    (region,) = detection_store.write_detection_batch(
        db, photo_id, "megadetector-v6", [_region("person", 0.44)],
    )
    db.commit()
    assert client.post(f"/api/detections/{region}/subject-verdict", json={"verdict": "animal"}).status_code == 200
    inspected = client.get(f"/api/photos/{photo_id}/pipeline").json
    (listed,) = inspected["regions"]
    assert listed["detector_category"] == "person" and listed["kept_by"] == "reviewer"
