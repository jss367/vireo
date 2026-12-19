"""The person/vehicle check for a run whose classifiers are all timm models.

A timm classifier cannot say whether a person or vehicle region holds an
animal. A run of timm classifiers alone borrows one installed embedding model
for that check, hands it back, and then classifies the regions it kept.
"""
from unittest.mock import MagicMock

import pytest
from classify_job import candidate_checker
from classify_job.candidate_checker import StandInReport
from classify_job.candidate_subjects import PersonVehicleOnly, with_person_vehicle_only
from job_summaries import describe_result
from labels_fingerprint import compute_fingerprint
from test_candidate_subjects import (
    FLOOR,
    _category,
    _clf,
    _crop,
    _detect,
    _job_run,
    _photo,
    _region,
    _spec_pass,
    _stage_pass,
    db,  # noqa: F401  (fixture)
)

TIMM = {
    "id": "timm-inat21-eva02-l", "name": "iNat21 (EVA-02 Large)",
    "model_str": "hf-hub:timm/eva02", "model_type": "timm",
    "weights_path": "/models/timm", "downloaded": True,
}
LABELS = ["Mallard", "Wood Duck"]
FP = compute_fingerprint(LABELS)


def _embedding(model_id, name, *, downloaded=True, **extra):
    return {
        "id": model_id, "name": name, "model_str": f"hf-hub:imageomics/{model_id}",
        "model_type": "bioclip", "weights_path": f"/models/{model_id}",
        "downloaded": downloaded, **extra,
    }


BIOCLIP = _embedding("bioclip-vit-b-16", "BioCLIP")
BIOCLIP_2 = _embedding("bioclip-2", "BioCLIP-2")
BIOCLIP_25 = _embedding("bioclip-2.5-vith14", "BioCLIP-2.5")


@pytest.fixture
def installed(monkeypatch):
    """Set the models on disk and let every embedding model use the species list."""
    import classify_job.label_loading as label_loading
    import models

    def install(*specs, unusable=()):
        monkeypatch.setattr(models, "get_models", lambda: list(specs))

        def load(*, model_str, **_kwargs):
            if model_str in {spec["model_str"] for spec in unusable}:
                raise RuntimeError("no Tree of Life files")
            return list(LABELS), False, []

        monkeypatch.setattr(label_loading, "_load_labels", load)

    return install


# -- which model is borrowed ------------------------------------------------


def test_the_newest_installed_built_in_embedding_model_is_preferred():
    custom = _embedding("my-clip", "My CLIP")
    missing = {**BIOCLIP_25, "downloaded": False}

    candidates = candidate_checker.stand_in_candidates(
        [TIMM], [BIOCLIP, custom, TIMM, missing, BIOCLIP_2],
    )

    assert [spec["name"] for spec in candidates] == ["BioCLIP-2", "BioCLIP"]
    assert [
        spec["name"]
        for spec in candidate_checker.stand_in_candidates([TIMM], [BIOCLIP, BIOCLIP_2, BIOCLIP_25])
    ] == ["BioCLIP-2.5", "BioCLIP-2", "BioCLIP"]


def test_a_run_with_an_embedding_model_borrows_nothing():
    assert candidate_checker.stand_in_candidates([TIMM, BIOCLIP], [BIOCLIP, BIOCLIP_2]) == []
    assert not candidate_checker.needs_stand_in([BIOCLIP])
    assert not candidate_checker.needs_stand_in([])
    assert candidate_checker.needs_stand_in([TIMM])


def test_the_first_candidate_that_can_use_the_species_list_is_chosen(db, installed):  # noqa: F811
    installed(BIOCLIP, BIOCLIP_2, unusable=[BIOCLIP_2])

    stand_in = candidate_checker.choose_stand_in(
        [BIOCLIP_2, BIOCLIP], db, labels_file=None, labels_files=None,
    )

    assert stand_in.name == "BioCLIP"
    assert stand_in.labels_fingerprint == FP
    assert stand_in.labels == LABELS


def test_no_usable_candidate_is_reported_with_its_reason(db, installed):  # noqa: F811
    installed(BIOCLIP, unusable=[BIOCLIP])
    assert candidate_checker.choose_stand_in(
        [BIOCLIP], db, labels_file=None, labels_files=None,
    ) is None

    none_installed = candidate_checker.no_stand_in_report([])
    assert none_installed.problem == "no BioCLIP model is installed to run it"
    assert none_installed.remedy == "Install one in Settings › Models and run again."
    assert none_installed.step_summary() == "Not run: no BioCLIP model is installed to run it"

    unusable = candidate_checker.no_stand_in_report([BIOCLIP_2, BIOCLIP])
    assert unusable.problem == "BioCLIP-2 and BioCLIP cannot use the selected species list"
    assert unusable.remedy == "Check the list in Settings › Labels."


@pytest.mark.parametrize(("report", "expected"), [
    (StandInReport(model="BioCLIP-2"), "No person or vehicle regions to check"),
    (
        StandInReport(model="BioCLIP-2", examined=1, kept=1),
        "BioCLIP-2 examined 1 person/vehicle region, kept 1 as subject",
    ),
    (
        StandInReport(model="BioCLIP-2", examined=3, kept=0, unread=2),
        "BioCLIP-2 examined 3 person/vehicle regions, kept 0 as subjects, 2 could not be read",
    ),
])
def test_the_step_summary_counts_what_the_check_did(report, expected):
    assert report.step_summary() == expected
    assert report.result()["summary"] == expected


@pytest.mark.parametrize(("report", "expected"), [
    (StandInReport(model="BioCLIP-2"), "Skipped (cancelled)"),
    (
        StandInReport(model="BioCLIP-2", examined=1, kept=1),
        "BioCLIP-2 examined 1 person/vehicle region, kept 1 as subject, stopped early",
    ),
    (
        StandInReport(model="BioCLIP-2", unread=1),
        "BioCLIP-2 examined 0 person/vehicle regions, kept 0 as subjects, "
        "1 could not be read, stopped early",
    ),
])
def test_a_cancelled_check_does_not_say_there_was_nothing_to_check(report, expected):
    assert report.stopped_summary() == expected


def test_an_unreadable_model_registry_costs_only_the_check(db, monkeypatch):  # noqa: F811
    import models as models_mod

    def unreadable():
        raise OSError("config.json: permission denied")

    monkeypatch.setattr(models_mod, "get_models", unreadable)

    stand_in, report = candidate_checker.select_stand_in(
        [TIMM], db, labels_file=None, labels_files=None,
    )

    assert stand_in is None
    assert report.step_summary() == "Not run: the list of installed models could not be read"
    assert report.remedy == "Open Settings › Models to check them, then run again."


def test_a_check_that_read_no_region_still_reaches_the_result_details():
    report = StandInReport(model="BioCLIP-2", unread=1)

    details = describe_result(
        "classify", {"total": 1, "classified": 0, "candidate_check": report.result()},
    )["details"]

    assert (
        "BioCLIP-2 examined 0 person/vehicle regions, kept 0 as subjects, 1 could not be read"
    ) in details
    quiet = describe_result(
        "classify",
        {"total": 1, "classified": 0, "candidate_check": StandInReport(model="BioCLIP-2").result()},
    )["details"]
    assert "No person or vehicle regions to check" not in quiet


# -- what the finished run says ---------------------------------------------


def test_the_sentence_names_the_model_that_ran_the_check():
    sentence = PersonVehicleOnly(not_recognized=2).describe(
        ran_check=True, unable=["iNat21 (EVA-02 Large)"],
        stand_in=StandInReport(model="BioCLIP-2", examined=3, kept=1),
    )
    assert sentence.startswith(
        "2 photos have no subject because the detector found only a person or vehicle in them. "
        "The classifier recognized no animal in any of them. "
        "BioCLIP-2 ran that check in this run because iNat21 (EVA-02 Large) cannot. "
    )


def test_the_sentence_says_why_nothing_was_borrowed_and_where_to_install_one():
    sentence = PersonVehicleOnly(not_checked=1).describe(
        ran_check=False, unable=["iNat21 (EVA-02 Large)"],
        stand_in=candidate_checker.no_stand_in_report([]),
    )
    assert sentence.startswith(
        "1 photo has no subject because the detector found only a person or vehicle in it. "
        "It was not checked for an animal, because iNat21 (EVA-02 Large) cannot run that "
        "check and no BioCLIP model is installed to run it. "
        "Install one in Settings › Models and run again. "
    )


def test_the_standalone_result_carries_the_checks_counts(db):  # noqa: F811
    car = _photo(db, "car.jpg")
    (region,) = _detect(db, car, [_region("vehicle", 0.9)])
    with db.transaction():
        db.candidate_subjects.record(
            region,
            {"detector_category": "vehicle", "classifier_model": "BioCLIP-2",
             "labels_fingerprint": FP, "max_match_score": 0.37, "background_score": 0.26},
            promoted=False,
        )
    report = StandInReport(model="BioCLIP-2", examined=1, kept=0)

    result = with_person_vehicle_only(
        {"total": 1, "classified": 0}, db, [car["id"]], FLOOR,
        model_name="iNat21 (EVA-02 Large)", model_type="timm", ran=True, stand_in=report,
    )

    assert result["candidate_check"] == {
        "model": "BioCLIP-2", "examined": 1, "kept": 0, "unread": 0, "problem": None,
        "summary": "BioCLIP-2 examined 1 person/vehicle region, kept 0 as subjects",
    }
    assert result["person_vehicle_only"] == {"not_checked": 0, "not_recognized": 1}
    assert "BioCLIP-2 ran that check in this run because iNat21 (EVA-02 Large) cannot." in (
        result["person_vehicle_only_notice"]
    )
    details = describe_result("classify", result)["details"]
    assert "BioCLIP-2 examined 1 person/vehicle region, kept 0 as subjects" in details


# -- the pipeline stage ------------------------------------------------------


def _timm_stage(db, photos, clf, events):  # noqa: F811
    """A classify pass for a timm-only run whose first model is preloaded."""
    stage = _stage_pass(db, photos, [TIMM])
    stage.run.control.should_abort.return_value = False
    stage.run.control.cancellation_requested.return_value = False
    stage.run.params.labels_file = None
    stage.run.params.labels_files = None
    stage.run.params.reclassify = False
    stage.run.params.raw_subject_analysis = False
    stage.run.result = {"stages": {"classify": {}}}
    del stage._uses_cache
    stage.tax = None
    stage.raw_session = object()
    stage.offline_reason = None
    stage.total_failed = 0
    stage.model_timings = {}
    stage.completed_step_ids = set()
    stage.failed_step_ids = set()
    stage.stand_in_report = None
    stage.skipped_model_names = []
    preloaded = MagicMock()
    preloaded.release.side_effect = lambda: events.append("release iNat21 (EVA-02 Large)")
    stage.loaded_models = {"clf": object(), "model_type": "timm", "_cache_handle": preloaded}

    def release(loaded):
        handle = loaded.pop("_cache_handle", None)
        loaded.pop("clf", None)
        if handle is not None:
            handle.release()

    def load(spec, tax, thread_db, progress_step=None):
        from onnx_runtime import _installed_files_only

        # A borrowed model loads from the files on disk, with no repair download.
        assert _installed_files_only.get()
        events.append(f"load {spec['name']}")
        handle = MagicMock()
        handle.release.side_effect = lambda: events.append(f"release {spec['name']}")
        return {
            "clf": clf, "model_type": spec["model_type"], "model_name": spec["name"],
            "labels_fingerprint": FP, "_cache_handle": handle,
        }

    stage.release_classifier_cache_handle = release
    stage.load_model_bundle = load
    return stage


def _step_updates(stage):
    return [
        kwargs for args, kwargs in stage.run.runner.update_step.call_args_list
        if args[1] == candidate_checker.CHECK_STEP_ID
    ]


def test_a_timm_run_borrows_a_model_and_then_classifies_the_kept_region(db, installed):  # noqa: F811
    installed(BIOCLIP, BIOCLIP_2, TIMM)
    duck, car = _photo(db, "duck.jpg"), _photo(db, "car.jpg")
    (duck_region,) = _detect(db, duck, [_region("person", 0.44)])
    (car_region,) = _detect(db, car, [_region("vehicle", 0.9)])
    events = []
    stage = _timm_stage(
        db, [duck, car], _clf({duck["id"]: (0.55, 0.20), car["id"]: (0.37, 0.26)}), events,
    )

    stage._check_with_stand_in()

    # One model at a time: the preloaded classifier goes back first, and the
    # borrowed one is handed back before the timm pass loads anything.
    assert events == ["release iNat21 (EVA-02 Large)", "load BioCLIP-2", "release BioCLIP-2"]
    assert "clf" not in stage.loaded_models
    assert _category(db, duck_region) == "animal"
    assert _category(db, car_region) == "vehicle"
    assert stage.stand_in_report.result() == {
        "model": "BioCLIP-2", "examined": 2, "kept": 1, "unread": 0, "problem": None,
        "summary": "BioCLIP-2 examined 2 person/vehicle regions, kept 1 as subject",
    }
    assert stage.total_candidates_kept == 1
    updates = _step_updates(stage)
    assert updates[0] == {"status": "running"}
    assert {"label": "Check person/vehicle regions with BioCLIP-2"} in updates
    assert updates[-1] == {
        "status": "completed",
        "summary": "BioCLIP-2 examined 2 person/vehicle regions, kept 1 as subject",
    }
    assert "candidate_check:bioclip-2" in stage.model_timings

    # The timm pass examines nothing itself and takes the kept region as its target.
    timm = _spec_pass(0, TIMM["name"], MagicMock(), model_type="timm")
    stage._keep_recognized_candidates(timm)
    stage.weak_detection_confidence = 0.05
    targets, fallback = stage._detections_to_classify(timm, duck)
    assert [d["id"] for d in targets] == [duck_region]
    assert not fallback
    stage._has_confident_non_animal = lambda photo_id: True
    assert stage._detections_to_classify(timm, car) is None

    stage._report_person_vehicle_only()
    classify = stage.run.result["stages"]["classify"]
    assert classify["candidate_check"]["kept"] == 1
    assert classify["person_vehicle_only"] == {"not_checked": 0, "not_recognized": 1}
    assert "BioCLIP-2 ran that check in this run because iNat21 (EVA-02 Large) cannot." in (
        stage.run.result["person_vehicle_only_notice"]
    )


def test_nothing_waiting_means_the_stand_in_is_never_loaded(db, installed):  # noqa: F811
    installed(BIOCLIP_2, TIMM)
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    events = []
    first = _timm_stage(db, [duck], _clf({duck["id"]: (0.37, 0.26)}), events)
    first._check_with_stand_in()
    assert events == ["release iNat21 (EVA-02 Large)", "load BioCLIP-2", "release BioCLIP-2"]

    events.clear()
    second = _timm_stage(db, [duck], _clf({}), events)
    second._check_with_stand_in()

    # The first run's answer is recorded under BioCLIP-2 and this label set,
    # so the second keeps its preloaded classifier and loads nothing.
    assert events == []
    assert "clf" in second.loaded_models
    assert second.stand_in_report.result()["examined"] == 0
    assert _step_updates(second)[-1] == {
        "status": "completed", "summary": "No person or vehicle regions to check",
    }


def test_a_reviewer_kept_region_is_not_examined(db, installed):  # noqa: F811
    from services import subject_verdicts

    installed(BIOCLIP_2, TIMM)
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    subject_verdicts.set_subject_verdict(db, region, "animal")
    events = []
    stage = _timm_stage(db, [duck], _clf({}), events)

    stage._check_with_stand_in()

    assert events == []
    assert _category(db, region) == "animal"


def test_no_installed_stand_in_leaves_the_regions_unchecked_and_says_so(db, installed):  # noqa: F811
    installed(TIMM)
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    events = []
    stage = _timm_stage(db, [duck], _clf({}), events)

    stage._check_with_stand_in()
    stage._keep_recognized_candidates(_spec_pass(0, TIMM["name"], MagicMock(), model_type="timm"))
    stage._report_person_vehicle_only()

    assert events == []
    assert _category(db, region) == "person"
    classify = stage.run.result["stages"]["classify"]
    assert classify["candidate_check"]["problem"] == "no BioCLIP model is installed to run it"
    (message,), _ = stage.run.note.call_args
    assert (
        "It was not checked for an animal, because iNat21 (EVA-02 Large) cannot run that "
        "check and no BioCLIP model is installed to run it. "
        "Install one in Settings › Models and run again."
    ) in message


def test_a_stand_in_that_fails_to_load_fails_only_its_step(db, installed):  # noqa: F811
    installed(BIOCLIP_2, TIMM)
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    stage = _timm_stage(db, [duck], _clf({}), [])

    def broken(spec, tax, thread_db, progress_step=None):
        raise RuntimeError("weights are corrupt")

    stage.load_model_bundle = broken

    stage._check_with_stand_in()

    assert _category(db, region) == "person"
    assert stage.stand_in_report.problem == "BioCLIP-2 failed to load"
    assert stage.skipped_model_names == []
    assert candidate_checker.CHECK_STEP_ID in stage.failed_step_ids
    assert _step_updates(stage)[-1]["status"] == "failed"
    assert db.candidate_subjects.pending([duck["id"]], FLOOR, "BioCLIP-2", FP)


def test_the_checks_counts_stay_on_the_result_when_a_classifier_then_stops_the_run(db, installed):  # noqa: F811
    installed(BIOCLIP_2, TIMM)
    car = _photo(db, "car.jpg")
    _detect(db, car, [_region("vehicle", 0.9)])
    stage = _timm_stage(db, [car], _clf({car["id"]: (0.37, 0.26)}), [])
    stage._check_with_stand_in()
    # The source dies under the timm classifier, which aborts the run.
    stage.run.control.should_abort.return_value = True

    stage._report_person_vehicle_only()

    classify = stage.run.result["stages"]["classify"]
    assert classify["candidate_check"]["examined"] == 1
    assert "person_vehicle_only" not in classify


def test_a_cancelled_run_and_a_run_with_an_embedding_model_borrow_nothing(db, installed):  # noqa: F811
    installed(BIOCLIP_2, TIMM)
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    events = []
    cancelled = _timm_stage(db, [duck], _clf({}), events)
    cancelled.run.control.should_abort.return_value = True
    cancelled._check_with_stand_in()
    assert events == []
    assert _step_updates(cancelled) == [{"status": "completed", "summary": "Skipped (cancelled)"}]

    mixed = _timm_stage(db, [duck], _clf({}), events)
    mixed.specs = [BIOCLIP, TIMM]
    mixed._check_with_stand_in()
    assert events == []
    assert mixed.stand_in_report is None
    assert _step_updates(mixed) == []


def test_the_pipeline_lists_the_check_step_only_when_a_model_can_be_borrowed(installed):
    from pipeline_job import _candidate_check_step_defs

    installed(BIOCLIP_2, TIMM)
    assert _candidate_check_step_defs([TIMM], None) == [
        {"id": "candidate_check", "label": "Check person/vehicle regions for animals"},
    ]
    assert _candidate_check_step_defs([TIMM, BIOCLIP_2], None) == []
    assert _candidate_check_step_defs([TIMM], "models could not be resolved") == []
    installed(TIMM)
    assert _candidate_check_step_defs([TIMM], None) == []


# -- the standalone classify job ---------------------------------------------


def _timm_job(db, photos, tmp_path, clf, events):  # noqa: F811
    run = _job_run(db, photos, {p["id"] for p in photos}, MagicMock(name="timm clf"), tmp_path)
    run.model_type, run.model_name = "timm", TIMM["name"]
    run.active_model = TIMM
    run.labels, run.use_tol = None, False
    run.tax = None
    run.total = len(photos)
    run.params.labels_file = None
    run.params.labels_files = None
    run.stand_in_report = None
    run.unread_candidates = 0
    run.classifier_identity = None
    own = MagicMock()
    own.release.side_effect = lambda: events.append(f"release {TIMM['name']}")
    run.classifier_cache_handle = own
    own_clf = run.clf

    def acquire(target):
        from onnx_runtime import _installed_files_only

        name = target.spec["name"]
        # Only the borrowed model is held to the files on disk.
        assert _installed_files_only.get() is (target.spec is not TIMM)
        # The run holds no classifier while another one loads, so the cache
        # can free the one it handed back.
        assert run.clf is None
        events.append(f"load {name}")
        handle = MagicMock()
        handle.release.side_effect = lambda: events.append(f"release {name}")
        return handle, (own_clf if target.spec is TIMM else clf)

    run._acquire_classifier = acquire
    run._emb_progress = lambda current, total: None
    return run


@pytest.fixture
def crops(monkeypatch):
    import classify_job.classify_pass as classify_pass

    monkeypatch.setattr(
        classify_pass, "_prepare_image",
        lambda photo, folders, detection, vireo_dir=None: (_crop(photo["id"]), "", ""),
    )


def test_the_classify_job_borrows_a_model_for_a_timm_classifier(db, tmp_path, installed, crops):  # noqa: F811
    installed(BIOCLIP_2, TIMM)
    duck, car = _photo(db, "duck.jpg"), _photo(db, "car.jpg")
    (duck_region,) = _detect(db, duck, [_region("person", 0.44)])
    _detect(db, car, [_region("vehicle", 0.9)])
    events = []
    run = _timm_job(
        db, [duck, car], tmp_path,
        _clf({duck["id"]: (0.55, 0.20), car["id"]: (0.37, 0.26)}), events,
    )
    own_clf = run.clf

    assert run.keep_recognized_candidates() is None

    assert events == [
        "release iNat21 (EVA-02 Large)", "load BioCLIP-2", "release BioCLIP-2",
        "load iNat21 (EVA-02 Large)",
    ]
    assert run.clf is own_clf
    # The kept photo is now a target of the timm classify pass.
    assert run.detect_handoff.non_animal_ids == {car["id"]}
    assert [d["id"] for d in run.detection_map[duck["id"]]] == [duck_region]
    assert run.detection_map[duck["id"]][0]["category"] == "animal"
    result = run._with_person_vehicle_only({"total": 2, "classified": 1})
    assert result["candidate_check"]["examined"] == 2
    assert result["candidate_check"]["kept"] == 1
    assert result["person_vehicle_only"] == {"not_checked": 0, "not_recognized": 1}
    run.runner.update_step.assert_any_call(
        "classify-test", "candidate_check", status="completed",
        summary="BioCLIP-2 examined 2 person/vehicle regions, kept 1 as subject",
    )

    # A second run has nothing new to ask, so it keeps its own classifier.
    events.clear()
    again = _timm_job(db, [duck, car], tmp_path, _clf({}), events)
    assert again.keep_recognized_candidates() is None
    assert events == []
    assert duck["id"] in again.detection_map


def test_the_classify_job_says_when_no_model_can_be_borrowed(db, tmp_path, installed, crops):  # noqa: F811
    installed(TIMM)
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    events = []
    run = _timm_job(db, [duck], tmp_path, _clf({}), events)

    assert run.keep_recognized_candidates() is None

    assert events == []
    assert run.detection_map == {}
    notice = run._with_person_vehicle_only({"total": 1})["person_vehicle_only_notice"]
    assert (
        "because iNat21 (EVA-02 Large) cannot run that check and no BioCLIP model is "
        "installed to run it. Install one in Settings › Models and run again."
    ) in notice


def test_a_cancel_before_the_first_region_is_not_reported_as_nothing_to_check(db, tmp_path, installed, crops):  # noqa: F811
    installed(BIOCLIP_2, TIMM)
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    run = _timm_job(db, [duck], tmp_path, _clf({duck["id"]: (0.55, 0.20)}), [])
    borrowed = run._acquire_classifier

    def acquire(target):
        loaded = borrowed(target)
        # The cancel lands once the borrowed model is in memory.
        run.runner.is_cancelled.return_value = True
        return loaded

    run._acquire_classifier = acquire

    run.keep_recognized_candidates()

    run.runner.update_step.assert_any_call(
        "classify-test", "candidate_check", status="completed", summary="Skipped (cancelled)",
    )
    assert db.candidate_subjects.pending([duck["id"]], FLOOR, "BioCLIP-2", FP)


def test_the_run_is_stamped_with_what_the_retaken_classifier_read(db, tmp_path, installed, crops):  # noqa: F811
    from computation_cache import LABEL_DESCRIPTIONS_IDENTITY_KEY

    installed(BIOCLIP_2, TIMM)
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    run = _timm_job(db, [duck], tmp_path, _clf({duck["id"]: (0.37, 0.26)}), [])
    run.classifier_identity = {"id": "timm", LABEL_DESCRIPTIONS_IDENTITY_KEY: "before-heal"}
    run.job["_classifier_model_identity"] = run.classifier_identity
    # The cache rebuilt the classifier, which read the healed file.
    run.clf.label_descriptions_identity = "after-heal"

    assert run.keep_recognized_candidates() is None

    assert run.classifier_identity[LABEL_DESCRIPTIONS_IDENTITY_KEY] == "after-heal"
    assert run.job["_classifier_model_identity"] is run.classifier_identity


def test_a_cancel_while_the_job_retakes_its_classifier_ends_the_run(db, tmp_path, installed, crops):  # noqa: F811
    from classify_job.common import ClassificationCancelled

    installed(BIOCLIP_2, TIMM)
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    events = []
    run = _timm_job(db, [duck], tmp_path, _clf({duck["id"]: (0.37, 0.26)}), events)
    borrowed = run._acquire_classifier

    def acquire(target):
        if target.spec is TIMM:
            raise ClassificationCancelled("classification cancelled")
        return borrowed(target)

    run._acquire_classifier = acquire

    result = run.keep_recognized_candidates()

    assert result is not None
    assert result["total"] == 1
    assert events == ["release iNat21 (EVA-02 Large)", "load BioCLIP-2", "release BioCLIP-2"]
    assert run.classifier_cache_handle is None


def test_the_classify_job_lists_the_check_step_only_when_it_may_borrow(db, tmp_path, monkeypatch):  # noqa: F811
    import classify_job.job_run as job_run

    run = _job_run(db, [], set(), MagicMock(), tmp_path)
    run.params.model_id = TIMM["id"]
    step = [{"id": "candidate_check", "label": "Check person/vehicle regions for animals"}]

    monkeypatch.setattr(job_run, "get_models", lambda: [TIMM, BIOCLIP_2])
    assert run.stand_in_step_defs() == step
    run.params.model_id = BIOCLIP_2["id"]
    assert run.stand_in_step_defs() == []
    run.params.model_id = TIMM["id"]
    monkeypatch.setattr(job_run, "get_models", lambda: [TIMM])
    assert run.stand_in_step_defs() == []


def test_an_unreached_check_step_is_closed(db, tmp_path):  # noqa: F811
    run = _job_run(db, [], set(), MagicMock(), tmp_path)
    run.job["steps"] = [{"id": "candidate_check", "status": "pending"}]

    run.close_unreached_check_step()

    run.runner.update_step.assert_called_once_with(
        "classify-test", "candidate_check", status="completed",
        summary="Skipped: the run ended before this check",
    )


# -- the Process plan ---------------------------------------------------------


def _plan_scene(tmp_path, monkeypatch, *, stand_in_installed, detected=True, category="person"):
    import labels as labels_mod
    import models as models_mod
    from services import photo_ingest
    from test_pipeline_plan import _make_db, _tol_weights

    plan_db, folder_id = _make_db(tmp_path)
    photo_id = photo_ingest.add_photo(
        plan_db, folder_id=folder_id, filename="duck.jpg", extension=".jpg",
        file_size=100, file_mtime=1.0,
    )
    if detected:
        plan_db.detections.save(
            photo_id,
            [{"box": {"x": 0.1, "y": 0.1, "w": 0.5, "h": 0.5},
              "confidence": 0.7, "category": category}],
            detector_model="megadetector-v6",
        )
        plan_db.model_runs.record_detector_run(photo_id, "megadetector-v6", box_count=1)
    plan_db.commit()
    installed_models = [{
        "id": "inat", "name": "iNat21 (EVA-02 Large)", "model_type": "timm",
        "model_str": "hf-hub:timm/eva02_large_patch14_clip_336.merged2b_ft_inat21",
        "downloaded": True,
    }]
    if stand_in_installed:
        installed_models.append({
            **BIOCLIP_2, "model_str": "hf-hub:imageomics/bioclip-2",
            "weights_path": _tol_weights(tmp_path),
        })
    monkeypatch.setattr(models_mod, "get_models", lambda: installed_models)
    monkeypatch.setattr(labels_mod, "get_active_labels", lambda: [])
    monkeypatch.setattr(labels_mod, "get_saved_labels", lambda: [])
    monkeypatch.setattr(
        "computation_cache.megadetector_runtime_fingerprint", lambda: "current-runtime",
    )
    return plan_db, photo_id


def _classify_plan(plan_db, tmp_path, **params):
    from pipeline_plan import compute_plan
    from test_pipeline_plan import _params

    plan = compute_plan(
        plan_db, _params(model_ids=["inat"], **params), str(tmp_path / "test.db"),
    )
    return plan["stages"]["Classify"]


def test_the_plan_names_the_borrowed_model_and_counts_its_photos(tmp_path, monkeypatch):
    from labels_fingerprint import TOL_SENTINEL

    plan_db, photo_id = _plan_scene(tmp_path, monkeypatch, stand_in_installed=True)

    waiting = _classify_plan(plan_db, tmp_path)

    assert waiting["state"] == "will-run"
    assert waiting["summary"].endswith(
        ". Will load BioCLIP-2 first to check 1 photo where the detector found "
        "only a person or vehicle"
    )
    assert waiting["detail"]["candidate_check"] == {
        "model": "BioCLIP-2", "photos": 1, "after_detection": False,
    }
    assert waiting["detail"]["per_model"] == {"iNat21 (EVA-02 Large)": 1}

    # The run records its answer under the borrowed model and label set; the
    # plan then reads the region as settled and promises no model load.
    (region,) = plan_db.candidate_subjects.pending([photo_id], 0.2, "BioCLIP-2", TOL_SENTINEL)
    with plan_db.transaction():
        plan_db.candidate_subjects.record(
            region["id"],
            {"detector_category": "person", "classifier_model": "BioCLIP-2",
             "labels_fingerprint": TOL_SENTINEL, "max_match_score": 0.36,
             "background_score": 0.30},
            promoted=False,
        )

    settled = _classify_plan(plan_db, tmp_path)

    assert settled["state"] == "done-prior"
    assert "Will load" not in settled["summary"]
    assert settled["detail"]["candidate_check"] == {
        "model": "BioCLIP-2", "photos": 0, "after_detection": False,
    }


def test_the_plan_promises_nothing_when_no_model_can_be_borrowed(tmp_path, monkeypatch):
    plan_db, _photo_id = _plan_scene(tmp_path, monkeypatch, stand_in_installed=False)

    classify = _classify_plan(plan_db, tmp_path)

    assert classify["state"] == "done-prior"
    assert "candidate_check" not in classify["detail"]
    assert "Will load" not in classify["summary"]


def test_the_plan_says_the_model_may_load_when_detection_has_photos_to_read(tmp_path, monkeypatch):
    plan_db, _photo_id = _plan_scene(
        tmp_path, monkeypatch, stand_in_installed=True, detected=False,
    )

    classify = _classify_plan(plan_db, tmp_path)

    assert classify["detail"]["candidate_check"] == {
        "model": "BioCLIP-2", "photos": 0, "after_detection": True,
    }
    assert classify["state"] == "will-run"
    assert classify["summary"] == (
        "Will run — no detections cached yet (MegaDetector will run first). "
        "Will load BioCLIP-2 if detection finds a photo with only a person or vehicle"
    )


def test_a_reclassify_detects_again_so_the_model_may_still_load(tmp_path, monkeypatch):
    plan_db, _photo_id = _plan_scene(
        tmp_path, monkeypatch, stand_in_installed=True, category="animal",
    )

    classify = _classify_plan(plan_db, tmp_path, reclassify=True)

    # Nothing is waiting today, but the run reads every photo again.
    assert classify["detail"]["candidate_check"] == {
        "model": "BioCLIP-2", "photos": 0, "after_detection": True,
    }
    assert classify["summary"].endswith(
        "Will load BioCLIP-2 if detection finds a photo with only a person or vehicle"
    )


# -- a borrowed model never asks the network about its files --------------------


def _bundle_load(tmp_path):
    from pipeline_stages.models import _BundleLoad

    load = _BundleLoad.__new__(_BundleLoad)
    load.active_model = {**BIOCLIP_2, "hf_subdir": "bioclip-2"}
    load.weights_path = str(tmp_path)
    load.model_name = BIOCLIP_2["name"]
    load.model_is_custom = False
    load.incomplete_model_message = lambda name, _custom: f"{name} is incomplete"
    return load


def test_a_model_loaded_from_installed_files_is_not_compared_with_published_hashes(tmp_path, monkeypatch):
    import model_verify
    from onnx_runtime import installed_files_only

    calls = []
    monkeypatch.setattr(model_verify, "verify_if_needed", lambda *a, **k: calls.append(a))
    load = _bundle_load(tmp_path)

    with installed_files_only():
        load.verify_weights_lazily()
    assert calls == []

    # A model the user selected is still verified.
    load.verify_weights_lazily()
    assert len(calls) == 1


def test_a_failed_load_from_installed_files_fetches_no_hashes(tmp_path, monkeypatch):
    import model_verify
    from onnx_runtime import installed_files_only

    monkeypatch.setattr(
        model_verify, "verify_model",
        lambda *a, **k: pytest.fail("the published hashes are not fetched for a borrowed model"),
    )
    load = _bundle_load(tmp_path)

    with installed_files_only(), pytest.raises(RuntimeError, match="failed to load from its installed files"):
        load.raise_incomplete_model(ValueError("INVALID_PROTOBUF"))

    # Nothing confirmed the files are bad, so the install is not marked for repair.
    assert not (tmp_path / model_verify.VERIFY_FAILED_SENTINEL).exists()

    # A model the user selected is marked when its failure cannot be verified.
    monkeypatch.setattr(
        model_verify, "verify_model",
        lambda *a, **k: (_ for _ in ()).throw(model_verify.VerifyError("offline")),
    )
    with pytest.raises(RuntimeError, match="BioCLIP-2 is incomplete"):
        load.raise_incomplete_model(ValueError("INVALID_PROTOBUF"))
    assert (tmp_path / model_verify.VERIFY_FAILED_SENTINEL).exists()
