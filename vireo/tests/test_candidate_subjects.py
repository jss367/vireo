"""Person/vehicle detector regions the classifier recognizes as animals.

MegaDetector labels some animals "person" or "vehicle". On a photo with no
retained animal region, classification examines the strongest such region
once per (model, label set) and keeps it as an animal subject when the
classifier clearly recognizes a listed species in it.
"""
from unittest.mock import MagicMock

import background_match
import pytest
from classify_job.candidate_subjects import (
    examine_candidates,
    kept_regions,
    mark_kept_regions,
)
from classify_job.classify_pass import ClassifierModel
from services import detection_store, photo_ingest, workspace_folders

FLOOR = 0.2
PERSON_BOX = {"x": 0.1, "y": 0.2, "w": 0.5, "h": 0.6}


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
    return {"id": pid, "filename": name, "folder_id": db.folder_id, "timestamp": None}


def _detect(db, photo, detections, runtime="rt1"):
    ids = detection_store.write_detection_batch(
        db, photo["id"], "megadetector-v6", detections, runtime_fingerprint=runtime,
    )
    db.commit()
    return ids


def _region(category, confidence, box=PERSON_BOX):
    return {"box": box, "confidence": confidence, "category": category}


def _clf(answers):
    """A classifier whose answer per crop is looked up by the crop's tag."""
    clf = MagicMock()

    def classify(images, threshold=0):
        out = []
        for img in images:
            match, background = answers[img.tag]
            out.append(([
                {"species": "Wood Duck", "score": 0.9, "raw_score": match,
                 "background_score": background, "background_prompt": "water"},
                {"species": "Mallard", "score": 0.1, "raw_score": match - 0.2},
            ], None))
        return out

    clf.classify_batch_with_embedding.side_effect = classify
    return clf


def _crop(tag):
    img = MagicMock()
    img.tag = tag
    return img


def _model(clf, fp="fp1", model_type="bioclip"):
    return ClassifierModel(
        clf=clf, model_type=model_type, model_name="BioCLIP", labels_fingerprint=fp,
    )


def _category(db, detection_id):
    return db.conn.execute(
        "SELECT category FROM detections WHERE id = ?", (detection_id,),
    ).fetchone()["category"]


# -- the rule ----------------------------------------------------------


@pytest.mark.parametrize(("match", "background", "expected"), [
    (0.55, 0.20, True),    # a Wood Duck on plain water
    (0.46, 0.18, True),    # exactly at both thresholds
    (0.45, 0.10, False),   # below the match score, however wide the gap
    (0.37, 0.26, False),   # a car: no species fits
    (0.50, 0.25, False),   # a trunk named as the warbler that lives on it
    (0.55, None, False),   # no background prompts measured
    (None, 0.20, False),
])
def test_recognized_animal_needs_a_strong_match_and_a_wide_gap(match, background, expected):
    assert background_match.is_recognized_animal(match, background) is expected


def test_recognized_animal_needs_cosine_scores():
    assert not background_match.is_recognized_animal(0.9, 0.1, "logit")


@pytest.mark.parametrize(("taxon_class", "genus", "expected"), [
    ("Aves", "Aix", True),
    ("Mammalia", "Lynx", True),
    ("Amphibia", "Hyla", True),
    ("Squamata", "Anolis", True),     # the Tree of Life gives a reptile's order
    ("Testudines", "Trachemys", True),
    ("Mammalia", "Homo", False),      # "person" is the right label for a human
    ("Insecta", "Danaus", False),
    ("Magnoliopsida", "Quercus", False),
    (None, "Acanthodes", False),      # a label with no class recorded
])
def test_land_vertebrates_are_the_animals_the_detector_looks_for(taxon_class, genus, expected):
    assert background_match.is_land_vertebrate(taxon_class, genus) is expected


@pytest.mark.parametrize(("land_vertebrate", "match", "other", "expected"), [
    (True, 0.62, 0.40, True),     # a tanager among every label of the tree
    (True, 0.58, 0.44, True),     # at the match threshold, just past the gap
    (True, 0.70, 0.60, False),    # a strong label with a rival close behind
    (True, 0.57, 0.30, False),    # floodlights named as a starling
    (True, 0.62, 0.55, False),    # a wall: a plant label scores nearly as well
    (False, 0.70, 0.70, False),   # the best label is a flower
    (True, 0.62, None, False),    # nothing to compare with
    (True, None, 0.40, False),
])
def test_tree_of_life_recognition_needs_a_land_vertebrate_well_ahead(
    land_vertebrate, match, other, expected,
):
    assert background_match.is_recognized_in_tree_of_life(
        land_vertebrate, match, other,
    ) is expected


def test_tree_of_life_recognition_needs_cosine_scores():
    assert not background_match.is_recognized_in_tree_of_life(True, 0.9, 0.1, "logit")


# -- which regions are candidates --------------------------------------


def test_the_strongest_person_or_vehicle_region_is_the_candidate(db):
    photo = _photo(db, "duck.jpg")
    weak, strong, _noise = _detect(db, photo, [
        _region("vehicle", 0.31, {"x": 0, "y": 0, "w": 0.2, "h": 0.2}),
        _region("person", 0.44),
        _region("animal", 0.02, {"x": 0.5, "y": 0.6, "w": 0.1, "h": 0.1}),
    ])

    pending = db.candidate_subjects.pending([photo["id"]], FLOOR, "BioCLIP", "fp1")

    assert [row["id"] for row in pending] == [strong]
    assert pending[0]["category"] == "person"
    assert weak != strong


def test_a_photo_with_a_retained_animal_region_has_no_candidate(db):
    photo = _photo(db, "heron.jpg")
    _detect(db, photo, [
        _region("person", 0.9),
        _region("animal", 0.3, {"x": 0.5, "y": 0.5, "w": 0.2, "h": 0.2}),
    ])

    assert db.candidate_subjects.pending([photo["id"]], FLOOR, "BioCLIP", "fp1") == []


def test_a_region_below_the_floor_or_rejected_by_the_reviewer_is_not_a_candidate(db):
    faint = _photo(db, "faint.jpg")
    _detect(db, faint, [_region("person", 0.15)])
    rejected = _photo(db, "rejected.jpg")
    (rejected_id,) = _detect(db, rejected, [_region("person", 0.8)])
    db.detections.set_subject_verdict(rejected_id, "not_animal")
    db.commit()

    assert db.candidate_subjects.pending(
        [faint["id"], rejected["id"]], FLOOR, "BioCLIP", "fp1",
    ) == []


# -- examining them ----------------------------------------------------


def test_a_recognized_region_becomes_an_animal_region_and_a_car_does_not(db):
    duck, car = _photo(db, "duck.jpg"), _photo(db, "car.jpg")
    (duck_region,) = _detect(db, duck, [_region("person", 0.44)])
    (car_region,) = _detect(db, car, [_region("vehicle", 0.9)])
    clf = _clf({duck["id"]: (0.55, 0.20), car["id"]: (0.37, 0.26)})

    outcome = examine_candidates(
        db, [duck, car], _model(clf), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
    )

    assert outcome.examined == 2
    assert outcome.kept_photo_ids == {duck["id"]}
    assert _category(db, duck_region) == "animal"
    assert _category(db, car_region) == "vehicle"
    # The duck's region now reads like any animal region the detector kept.
    assert [d["id"] for d in detection_store.get_detections(db, duck["id"], min_conf=FLOOR)
            if d["category"] == "animal"] == [duck_region]
    evidence = db.candidate_subjects.evidence([duck_region, car_region])
    assert evidence[duck_region]["detector_category"] == "person"
    assert evidence[duck_region]["promoted"] == 1
    assert evidence[duck_region]["top_species"] == "Wood Duck"
    assert evidence[car_region]["promoted"] == 0


def test_an_examined_region_is_not_read_again_until_the_label_set_changes(db):
    car = _photo(db, "car.jpg")
    _detect(db, car, [_region("vehicle", 0.9)])
    clf = _clf({car["id"]: (0.37, 0.26)})
    crops = []

    def prepare(photo, region):
        crops.append(region["id"])
        return _crop(photo["id"])

    for _ in range(2):
        examine_candidates(db, [car], _model(clf), min_conf=FLOOR, prepare_crop=prepare)
    assert len(crops) == 1

    examine_candidates(db, [car], _model(clf, fp="fp2"), min_conf=FLOOR, prepare_crop=prepare)
    assert len(crops) == 2

    examine_candidates(
        db, [car], _model(clf, fp="fp2"), min_conf=FLOOR, prepare_crop=prepare, recheck=True,
    )
    assert len(crops) == 3


def test_an_unreadable_crop_leaves_the_region_pending(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])

    outcome = examine_candidates(
        db, [duck], _model(_clf({})), min_conf=FLOOR,
        prepare_crop=lambda photo, region: None,
    )

    assert (outcome.examined, outcome.unread) == (0, 1)
    assert [r["id"] for r in db.candidate_subjects.pending(
        [duck["id"]], FLOOR, "BioCLIP", "fp1",
    )] == [region]


def test_a_classifier_without_raw_scores_keeps_nothing(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    clf = MagicMock()
    clf.classify_batch_with_embedding.side_effect = lambda images, threshold=0: [
        ([{"species": "Wood Duck", "score": 0.99}], None) for _ in images
    ]

    outcome = examine_candidates(
        db, [duck], _model(clf), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
    )

    assert outcome.kept_photo_ids == set()
    assert _category(db, region) == "person"
    assert db.candidate_subjects.evidence([region]) == {}


def test_a_timm_classifier_examines_nothing(db):
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    clf = MagicMock()

    outcome = examine_candidates(
        db, [duck], _model(clf, model_type="timm"), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
    )

    assert outcome.examined == 0
    clf.classify_batch.assert_not_called()


def test_stop_ends_the_pass_between_regions(db):
    photos = [_photo(db, f"p{i}.jpg") for i in range(3)]
    for photo in photos:
        _detect(db, photo, [_region("person", 0.44)])
    clf = _clf({photo["id"]: (0.55, 0.20) for photo in photos})
    seen = []

    outcome = examine_candidates(
        db, photos, _model(clf), min_conf=FLOOR,
        prepare_crop=lambda photo, region: seen.append(photo["id"]) or _crop(photo["id"]),
        should_stop=lambda: len(seen) >= 1,
    )

    assert outcome.examined == 1


# -- a kept region survives the detector writing it again ---------------


def _keep(db, photo, region_id):
    examine_candidates(
        db, [photo], _model(_clf({photo["id"]: (0.55, 0.20)})), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
    )
    assert _category(db, region_id) == "animal"


def test_the_same_detector_output_written_again_keeps_the_region_an_animal(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    _keep(db, duck, region)

    assert _detect(db, duck, [_region("person", 0.44)]) == [region]

    assert _category(db, region) == "animal"


def test_a_new_detector_runtime_that_reproduces_the_region_keeps_it(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    _keep(db, duck, region)

    assert _detect(db, duck, [_region("person", 0.47)], runtime="rt2") == [region]

    assert _category(db, region) == "animal"
    assert db.candidate_subjects.evidence([region])[region]["promoted"] == 1


def test_a_new_detector_runtime_that_moves_the_region_asks_again(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    _keep(db, duck, region)

    moved = {"x": 0.12, "y": 0.2, "w": 0.5, "h": 0.6}
    (new_region,) = _detect(db, duck, [_region("person", 0.44, moved)], runtime="rt2")

    assert new_region != region
    assert _category(db, new_region) == "person"
    assert [r["id"] for r in db.candidate_subjects.pending(
        [duck["id"]], FLOOR, "BioCLIP", "fp1",
    )] == [new_region]


def test_a_later_check_that_disagrees_does_not_withdraw_a_kept_region(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    _keep(db, duck, region)

    with db.transaction():
        db.candidate_subjects.record(
            region,
            {"detector_category": "person", "classifier_model": "BioCLIP",
             "labels_fingerprint": "fp2", "max_match_score": 0.3,
             "background_score": 0.3},
            promoted=False,
        )

    assert db.candidate_subjects.evidence([region])[region]["promoted"] == 1
    assert _category(db, region) == "animal"


# -- the detect phase's in-memory boxes ---------------------------------


def test_kept_regions_replace_the_detectors_category_in_a_detect_phase_copy(db):
    duck, car = _photo(db, "duck.jpg"), _photo(db, "car.jpg")
    (duck_region,) = _detect(db, duck, [_region("person", 0.44)])
    (car_region,) = _detect(db, car, [_region("vehicle", 0.9)])
    examine_candidates(
        db, [duck, car],
        _model(_clf({duck["id"]: (0.55, 0.20), car["id"]: (0.37, 0.26)})),
        min_conf=FLOOR, prepare_crop=lambda photo, region: _crop(photo["id"]),
    )
    fresh = {
        duck["id"]: [{"id": duck_region, "category": "person"}],
        car["id"]: [{"id": car_region, "category": "vehicle"}],
    }

    mark_kept_regions(db, fresh)

    assert fresh[duck["id"]][0]["category"] == "animal"
    assert fresh[car["id"]][0]["category"] == "vehicle"
    kept = kept_regions(db, [duck["id"], car["id"]])
    assert list(kept) == [duck["id"]]
    assert kept[duck["id"]][0]["id"] == duck_region
    assert kept[duck["id"]][0]["confidence"] == pytest.approx(0.44)


# -- the standalone classify job ----------------------------------------


def _job_run(db, photos, non_animal_ids, clf, tmp_path):
    from classify_job.detection import DetectionHandoff
    from classify_job.job_run import _ClassifyJobRun

    run = object.__new__(_ClassifyJobRun)
    run.db = db
    run.runner = MagicMock()
    run.runner.is_cancelled.return_value = False
    run.job = {"id": "classify-test"}
    run.photos = photos
    run.folders = {db.folder_id: str(tmp_path)}
    run.vireo_dir = None
    run.params = MagicMock(reclassify=False)
    run.clf, run.model_type, run.model_name, run.fp = clf, "bioclip", "BioCLIP", "fp1"
    run.detect_handoff = DetectionHandoff(non_animal_ids=set(non_animal_ids))
    run.detection_map = {}
    return run


def test_the_classify_job_moves_a_kept_photo_out_of_its_skip_set(db, tmp_path, monkeypatch):
    import classify_job.classify_pass as classify_pass

    duck, car = _photo(db, "duck.jpg"), _photo(db, "car.jpg")
    (duck_region,) = _detect(db, duck, [_region("person", 0.44)])
    _detect(db, car, [_region("vehicle", 0.9)])
    monkeypatch.setattr(
        classify_pass, "_prepare_image",
        lambda photo, folders, detection, vireo_dir=None: (_crop(photo["id"]), "", ""),
    )
    run = _job_run(
        db, [duck, car], {duck["id"], car["id"]},
        _clf({duck["id"]: (0.55, 0.20), car["id"]: (0.37, 0.26)}), tmp_path,
    )

    run.keep_recognized_candidates()

    assert run.detect_handoff.non_animal_ids == {car["id"]}
    assert [d["id"] for d in run.detection_map[duck["id"]]] == [duck_region]
    assert run.detection_map[duck["id"]][0]["category"] == "animal"
    assert car["id"] not in run.detection_map


# -- the portable computation cache -------------------------------------


def test_the_portable_cache_reads_a_kept_regions_detector_category(db):
    """An artifact's box maps back to its detection id through the category,
    and the id was derived from the detector's own label."""
    from detection_id import detection_id

    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    _keep(db, duck, region)

    (box,) = db.computation_cache.run_detection_boxes(duck["id"], "megadetector-v6", "rt1")
    identity = db.computation_cache.promotable_detection(region)

    assert box["category"] == "person"
    assert identity["category"] == "person"
    assert detection_id(
        duck["id"], "megadetector-v6",
        (box["box_x"], box["box_y"], box["box_w"], box["box_h"]), box["category"],
    ) == region


# -- RAW+JPEG pairing ----------------------------------------------------


def test_pairing_moves_a_kept_region_to_the_primary_and_keeps_it_kept(db):
    """Pairing re-keys the JPEG's detections onto the RAW. A kept region's
    new id derives from the detector's own label, so the detector writing
    the same box on the RAW lands on that row and leaves it a subject."""
    from detection_id import detection_id
    from scanner.companions import _pair_raw_jpeg_companions

    jpeg = _photo(db, "IMG_1.jpg")
    raw_id = photo_ingest.add_photo(
        db, db.folder_id, "IMG_1.cr3", extension=".cr3", file_size=1, file_mtime=1.0,
    )
    db.commit()
    (region,) = _detect(db, jpeg, [_region("person", 0.44)])
    _keep(db, jpeg, region)

    _pair_raw_jpeg_companions(db)
    db.commit()

    box = PERSON_BOX
    moved = detection_id(
        raw_id, "megadetector-v6", (box["x"], box["y"], box["w"], box["h"]), "person",
    )
    rows = db.conn.execute(
        "SELECT id, category FROM detections WHERE photo_id = ?", (raw_id,),
    ).fetchall()
    assert [(row["id"], row["category"]) for row in rows] == [(moved, "animal")]
    assert db.candidate_subjects.evidence([moved])[moved]["promoted"] == 1

    raw = {"id": raw_id, "filename": "IMG_1.cr3", "folder_id": db.folder_id}
    assert _detect(db, raw, [_region("person", 0.44)]) == [moved]
    assert _category(db, moved) == "animal"


# -- one check per (region, model, label set) ----------------------------


def _reject(db, region, model="BioCLIP", fp="fp1", category="vehicle"):
    with db.transaction():
        assert db.candidate_subjects.record(
            region,
            {"detector_category": category, "classifier_model": model,
             "labels_fingerprint": fp, "max_match_score": 0.3,
             "background_score": 0.2},
            promoted=False,
        )


def test_alternating_models_and_label_sets_each_keep_their_own_check(db):
    """Model A's answer survives model B's, so a multi-model run or a user
    switching label sets does not read the region again every time."""
    car = _photo(db, "car.jpg")
    (region,) = _detect(db, car, [_region("vehicle", 0.8)])

    _reject(db, region)
    _reject(db, region, model="OtherClassifier")
    _reject(db, region, fp="fp2")

    for model, fp in (("BioCLIP", "fp1"), ("OtherClassifier", "fp1"), ("BioCLIP", "fp2")):
        assert db.candidate_subjects.pending([car["id"]], FLOOR, model, fp) == []
    assert [r["id"] for r in db.candidate_subjects.pending(
        [car["id"]], FLOOR, "OtherClassifier", "fp2",
    )] == [region]


def test_evidence_reports_the_check_that_kept_the_region(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    _keep(db, duck, region)
    _reject(db, region, model="OtherClassifier", category="person")

    check = db.candidate_subjects.evidence([region])[region]

    assert check["promoted"] == 1
    assert check["classifier_model"] == "BioCLIP"
    assert check["detector_category"] == "person"


def test_a_rejected_check_survives_a_new_detector_runtime_that_reproduces_the_region(db):
    car = _photo(db, "car.jpg")
    (region,) = _detect(db, car, [_region("vehicle", 0.8)])
    _reject(db, region)

    assert _detect(db, car, [_region("vehicle", 0.8)], runtime="rt2") == [region]

    assert db.candidate_subjects.pending([car["id"]], FLOOR, "BioCLIP", "fp1") == []
    assert _category(db, region) == "vehicle"


def test_a_region_retired_during_inference_is_not_recorded(db):
    car = _photo(db, "car.jpg")
    (region,) = _detect(db, car, [_region("vehicle", 0.8)])

    def prepare(photo, detection):
        with db.transaction():
            db.detections.clear(photo["id"], detector_model="megadetector-v6")
        return _crop(photo["id"])

    outcome = examine_candidates(
        db, [car], _model(_clf({car["id"]: (0.55, 0.20)})), min_conf=FLOOR,
        prepare_crop=prepare,
    )

    assert outcome.examined == 0
    assert outcome.kept_photo_ids == set()
    assert db.candidate_subjects.evidence([region]) == {}


def test_stop_while_waiting_for_an_inference_slot_ends_the_pass_quietly(db, monkeypatch):
    import classify_job.candidate_subjects as candidates
    from resource_ledger import ResourceWaitCancelled

    car = _photo(db, "car.jpg")
    (region,) = _detect(db, car, [_region("vehicle", 0.8)])

    def stopped(*args, **kwargs):
        raise ResourceWaitCancelled("stop")

    monkeypatch.setattr(candidates, "_classify_batch_images", stopped)
    crop = _crop(car["id"])

    outcome = examine_candidates(
        db, [car], _model(_clf({})), min_conf=FLOOR,
        prepare_crop=lambda photo, region: crop,
    )

    assert (outcome.examined, outcome.unread) == (0, 0)
    crop.close.assert_called_once()
    assert [r["id"] for r in db.candidate_subjects.pending(
        [car["id"]], FLOOR, "BioCLIP", "fp1",
    )] == [region]


# -- a kept region the reviewer rejects ----------------------------------


def test_a_kept_region_the_reviewer_rejects_is_no_longer_a_classify_target(db, tmp_path, monkeypatch):
    """The photo also has a retained vehicle region, so it is in the skip
    set; the rejected region must not pull it back out."""
    import classify_job.classify_pass as classify_pass

    duck = _photo(db, "duck.jpg")
    kept, _other = _detect(db, duck, [
        _region("person", 0.44),
        _region("vehicle", 0.30, {"x": 0.7, "y": 0.7, "w": 0.2, "h": 0.2}),
    ])
    _keep(db, duck, kept)
    db.detections.set_subject_verdict(kept, "not_animal")
    db.commit()
    monkeypatch.setattr(
        classify_pass, "_prepare_image",
        lambda photo, folders, detection, vireo_dir=None: (_crop("other"), "", ""),
    )
    run = _job_run(db, [duck], {duck["id"]}, _clf({"other": (0.37, 0.26)}), tmp_path)

    run.keep_recognized_candidates()

    assert kept_regions(db, [duck["id"]]) == {}
    assert run.detect_handoff.non_animal_ids == {duck["id"]}
    assert run.detection_map == {}


def test_the_classify_job_counts_a_region_it_could_not_read(db, tmp_path, monkeypatch):
    import classify_job.classify_pass as classify_pass

    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    monkeypatch.setattr(
        classify_pass, "_prepare_image",
        lambda photo, folders, detection, vireo_dir=None: (None, "", ""),
    )
    run = _job_run(db, [duck], {duck["id"]}, _clf({}), tmp_path)

    run.keep_recognized_candidates()

    assert run.unread_candidates == 1
    assert run.detect_handoff.non_animal_ids == {duck["id"]}


# -- pairing onto a primary that already holds the region -----------------


@pytest.mark.parametrize("primary_checked", [False, True])
def test_pairing_onto_a_primary_that_holds_the_same_region_keeps_it_kept(db, primary_checked):
    """The RAW already has the same person/vehicle box, with a rejecting
    check of its own or none. The JPEG's kept region must still end up a
    subject on the RAW."""
    from scanner.companions import _pair_raw_jpeg_companions

    jpeg = _photo(db, "IMG_1.jpg")
    raw_id = photo_ingest.add_photo(
        db, db.folder_id, "IMG_1.cr3", extension=".cr3", file_size=1, file_mtime=1.0,
    )
    db.commit()
    (primary,) = _detect(db, {"id": raw_id}, [_region("vehicle", 0.8)])
    if primary_checked:
        _reject(db, primary)
    (companion,) = _detect(db, jpeg, [_region("vehicle", 0.8)])
    _keep(db, jpeg, companion)

    _pair_raw_jpeg_companions(db)
    db.commit()

    assert _category(db, primary) == "animal"
    assert db.candidate_subjects.evidence([primary])[primary]["promoted"] == 1
    assert db.candidate_subjects.evidence([companion]) == {}


# -- the portable computation cache carries a kept region -----------------


def test_a_kept_regions_portable_subject_carries_the_check_that_kept_it(db):
    from computation_cache import _subject_for_detection

    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    _keep(db, duck, region)

    subject = _subject_for_detection(
        "d0", db.computation_cache.promotable_detection(region), db, region,
    )

    assert subject["category"] == "person"
    assert subject["candidate_subject"]["detector_category"] == "person"
    assert subject["candidate_subject"]["max_match_score"] == pytest.approx(0.55)


def test_a_rejected_regions_portable_subject_carries_no_check(db):
    from computation_cache import _subject_for_detection

    car = _photo(db, "car.jpg")
    (region,) = _detect(db, car, [_region("vehicle", 0.8)])
    _reject(db, region)

    subject = _subject_for_detection(
        "d0", db.computation_cache.promotable_detection(region), db, region,
    )

    assert "candidate_subject" not in subject


def test_importing_a_kept_regions_classification_keeps_it_in_a_fresh_catalog(tmp_path):
    """The artifact names the detector's category so the box maps to its
    detection id; the check it carries makes the region a subject again."""
    from computation_cache import classification_input, materialize_artifacts
    from test_computation_cache import (
        CLASSIFIER_RUNTIME,
        PHOTO_HASH,
        RUNTIME,
        _database_with_photo,
        classification_artifact,
        detection_artifact,
    )

    destination, _, photo = _database_with_photo(tmp_path / "import.db", "cached.jpg")
    detection = detection_artifact()
    detection["subjects"][0]["category"] = "person"
    classification = classification_artifact(match={
        "max_match_score": 0.55, "background_score": 0.19,
        "background_prompt": "water", "score_kind": "cosine",
        "top_species": "Robin",
    })
    classification["subjects"][0]["category"] = "person"
    classification["subjects"][0]["candidate_subject"] = {
        "detector_category": "person", "classifier_model": "BioCLIP",
        "labels_fingerprint": "fp1", "max_match_score": 0.55,
        "background_score": 0.19, "top_species": "Robin",
    }
    classification["input"], classification["input_fingerprint"] = classification_input(
        PHOTO_HASH, RUNTIME, classification["subjects"],
    )

    result = materialize_artifacts(
        destination, [detection, classification], known_runtimes={RUNTIME},
        known_classifier_runtimes={CLASSIFIER_RUNTIME},
    )

    assert result["classifier_runs_applied"] == 1
    row = destination.conn.execute(
        "SELECT id, category FROM detections WHERE photo_id = ?", (photo,),
    ).fetchone()
    assert row["category"] == "animal"
    assert destination.candidate_subjects.evidence([row["id"]])[row["id"]]["promoted"] == 1


# -- the pipeline stage with more than one model ---------------------------


def _stage_pass(db, photos, specs):
    from pipeline_stages.classification import _ClassifyPass

    stage = object.__new__(_ClassifyPass)
    stage.thread_db = db
    stage.photos = photos
    stage.specs = specs
    stage.contextual_weak_ids = set()
    stage.detector_confidence = FLOOR
    stage.cached_detections = {}
    stage.total_candidates_kept = 0
    stage.candidate_check_models = {}
    stage.run = MagicMock()
    stage._read_image = lambda spec, photo, region: (_crop(photo["id"]), "", "", False)
    stage._should_stop = lambda: False
    stage._uses_cache = lambda: True
    return stage


def _spec_pass(index, name, clf, model_type="bioclip"):
    from pipeline_stages.classification import _SpecPass

    return _SpecPass(
        index=index, spec={"id": name, "name": name}, step_id=f"classify:{name}",
        clf=clf, model_type=model_type, model_name=name, fp="fp1",
        common_names_notice=None,
    )


def test_a_region_kept_by_a_later_model_is_noted_for_the_models_that_ran_first(db):
    """The earlier model's pass is not reopened, so the run says the region
    still needs it; the first model to run has nobody before it to name."""
    duck = _photo(db, "duck.jpg")
    _detect(db, duck, [_region("person", 0.44)])
    specs = [{"id": "a", "name": "Model A"}, {"id": "b", "name": "Model B"}]
    stage = _stage_pass(db, [duck], specs)

    stage._keep_recognized_candidates(
        _spec_pass(0, "Model A", _clf({duck["id"]: (0.37, 0.26)})),
    )
    stage.run.note.assert_not_called()

    second = _spec_pass(1, "Model B", _clf({duck["id"]: (0.55, 0.20)}))
    stage._keep_recognized_candidates(second)

    assert second.candidates_kept == 1
    assert stage.total_candidates_kept == 1
    (message,), _ = stage.run.note.call_args
    assert message == (
        "[kept_regions] Model B kept 1 person/vehicle region as subjects after "
        "Model A had run. Run Process again to classify it with Model A."
    )


def test_af_candidate_gets_checked_with_a_bystander_in_frame(db):
    photo = _photo(db, "duck.NEF")
    db.conn.execute("""UPDATE photos SET exif_data='{"MakerNotes":{"AFImageWidth":100,"AFImageHeight":100,
        "AFAreaXPosition":50,"AFAreaYPosition":50}}' WHERE id=?""", (photo["id"],))
    bystander, candidate = _detect(db, photo, [
        _region("animal", .9, {"x": .1, "y": .1, "w": .2, "h": .2}),
        _region("person", .5, {"x": .4, "y": .4, "w": .2, "h": .2}),
    ])
    rows = db.candidate_subjects.pending([photo["id"]], FLOOR, "BioCLIP", "fp1")
    assert [row["id"] for row in rows] == [candidate]
    assert db.detections.get(photo["id"], FLOOR)[0]["id"] == bystander


# -- Tree of Life mode --------------------------------------------------

TREE = [
    {"species": "Aix sponsa", "common_name": "Wood Duck", "class": "Aves", "genus": "Aix"},
    {"species": "Homo sapiens", "common_name": "Human", "class": "Mammalia", "genus": "Homo"},
    {"species": "Typha latifolia", "common_name": "Broadleaf Cattail",
     "class": "Liliopsida", "genus": "Typha"},
    {"species": "Danaus plexippus", "common_name": "Monarch", "class": "Insecta",
     "genus": "Danaus"},
]


def _tree_of_life(scores_by_tag, classes=TREE):
    """A Tree of Life ``Classifier`` whose labels score ``scores_by_tag[img.tag]``.

    Label ``i`` is unit vector ``i``, so an image's embedding is its row of
    cosines. Ranking every label is the slow path the check must not take.
    """
    np = pytest.importorskip("numpy")
    from classifier import Classifier

    clf = Classifier.__new__(Classifier)
    clf._mode = "tol"
    clf._tol_classes = classes
    clf._txt_embeddings = np.eye(len(classes), dtype=np.float32)
    clf._get_image_embedding = lambda img: np.array([scores_by_tag[img.tag]], dtype=np.float32)
    clf._build_tol_results = MagicMock(side_effect=AssertionError("ranked every label"))
    return clf


def _examine_tree(db, photo, scores):
    return examine_candidates(
        db, [photo], _model(_tree_of_life({photo["id"]: scores}), fp="tol"), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
    )


def test_tree_of_life_keeps_a_region_whose_best_label_is_a_bird(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])

    outcome = _examine_tree(db, duck, [0.62, 0.30, 0.41, 0.20])

    assert outcome.kept_photo_ids == {duck["id"]}
    assert _category(db, region) == "animal"
    check = db.candidate_subjects.evidence([region])[region]
    assert (check["top_species"], check["promoted"]) == ("Wood Duck", 1)
    assert check["max_match_score"] == pytest.approx(0.62)
    # The best label of another kind is recorded where a species list
    # records its best background prompt.
    assert check["background_prompt"] == "Broadleaf Cattail"
    assert check["background_score"] == pytest.approx(0.41)


@pytest.mark.parametrize("scores", [
    [0.55, 0.30, 0.20, 0.20],   # a bird label, but a weak one
    [0.62, 0.30, 0.55, 0.20],   # a plant label scores nearly as well
    [0.62, 0.52, 0.20, 0.20],   # so does the human label
    [0.40, 0.70, 0.20, 0.20],   # the best label is a human
    [0.40, 0.20, 0.70, 0.20],   # the best label is a plant
    [0.40, 0.20, 0.20, 0.70],   # the best label is an insect
])
def test_tree_of_life_refuses_a_region_without_a_clear_land_vertebrate(db, scores):
    hiker = _photo(db, "hiker.jpg")
    (region,) = _detect(db, hiker, [_region("person", 0.9)])

    outcome = _examine_tree(db, hiker, scores)

    assert (outcome.examined, outcome.kept_photo_ids) == (1, set())
    assert _category(db, region) == "person"
    assert db.candidate_subjects.evidence([region])[region]["promoted"] == 0
    assert db.candidate_subjects.pending([hiker["id"]], FLOOR, "BioCLIP", "tol") == []


def test_tree_of_life_with_nothing_but_land_vertebrates_decides_nothing(db):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    clf = _tree_of_life({duck["id"]: [0.62, 0.30]}, classes=TREE[:1] * 2)

    outcome = examine_candidates(
        db, [duck], _model(clf, fp="tol"), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
    )

    assert (outcome.examined, outcome.unread) == (0, 1)
    assert db.candidate_subjects.evidence([region]) == {}


@pytest.mark.parametrize(("match", "rival"), [
    (0.62, None), (None, 0.41), (float("nan"), 0.41),
    (float("-inf"), 0.41), (0.62, float("inf")),
])
def test_a_check_without_two_finite_scores_is_asked_again(db, match, rival):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("person", 0.44)])
    with db.transaction():
        db.candidate_subjects.record(
            region,
            {"detector_category": "person", "classifier_model": "BioCLIP",
             "labels_fingerprint": "tol", "top_species": "Wood Duck",
             "max_match_score": match, "background_score": rival},
            promoted=False,
        )

    assert [r["id"] for r in db.candidate_subjects.pending(
        [duck["id"]], FLOOR, "BioCLIP", "tol",
    )] == [region]
    assert db.candidate_subjects.person_vehicle_only([duck["id"]], FLOOR) == {duck["id"]: False}
    (listed,) = db.candidate_subjects.unkept_regions(duck["id"], FLOOR)
    assert listed["classifier_model"] is None

    outcome = _examine_tree(db, duck, [0.62, 0.30, 0.41, 0.20])

    assert outcome.kept_photo_ids == {duck["id"]}
    assert _category(db, region) == "animal"


@pytest.mark.parametrize(("match", "rival"), [
    (float("inf"), 0.3), (0.62, float("-inf")), (float("nan"), 0.3), (0.62, float("nan")),
])
@pytest.mark.parametrize("tree", [True, False])
def test_invalid_scores_neither_keep_nor_settle_a_candidate(db, match, rival, tree):
    duck = _photo(db, "duck.jpg")
    (region,) = _detect(db, duck, [_region("vehicle", 0.44)])
    clf = _clf({duck["id"]: (match, rival)})
    if tree:
        clf.in_tree_of_life_mode = True
        clf.tree_of_life_check.return_value.classify_batch_with_embedding.return_value = [([{
            "species": "Wood Duck", "score": 0.9, "raw_score": match,
            "land_vertebrate": True, "other_score": rival, "other_label": "Cattail",
        }], None)]
    outcome = examine_candidates(
        db, [duck], _model(clf), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
    )
    assert (outcome.examined, outcome.unread) == (0, 1)
    assert _category(db, region) == "vehicle"
    assert db.candidate_subjects.evidence([region]) == {}


def test_promoted_person_is_scored_on_the_first_pass(db, tmp_path):
    from PIL import Image

    Image.new("RGB", (80, 60), "gray").save(tmp_path / "bird.jpg")
    photo = _photo(db, "bird.jpg")
    (bird,) = _detect(db, photo, [_region("person", .8)])
    _keep(db, photo, bird)
    score = db.subjects.analysis(bird)["quality_score"]
    assert score > 0
    assert db.photos.get(photo["id"])["quality_score"] == score


def test_cancel_after_promotion_skips_analysis_and_stops_the_pass(db, monkeypatch):
    photos = [_photo(db, name) for name in ("one.jpg", "two.jpg")]
    for photo in photos:
        _detect(db, photo, [_region("vehicle", .7)])
    analyze = MagicMock()
    monkeypatch.setattr("subjects.analyze_photo", analyze)
    outcome = examine_candidates(
        db, photos, _model(_clf({p["id"]: (.55, .20) for p in photos})), min_conf=FLOOR,
        prepare_crop=lambda photo, region: _crop(photo["id"]),
        should_stop=lambda: bool(db.candidate_subjects.kept_regions([p["id"] for p in photos])),
    )
    assert outcome.examined == len(outcome.kept_photo_ids) == 1
    analyze.assert_not_called()


def _focused_vehicle(db, animal_box, confidence=.85, vehicle_box=None, *, reviewer=False):
    photo = _photo(db, "perch.jpg")
    pid = photo["id"]
    db.conn.execute("""UPDATE photos SET exif_data='{"MakerNotes":{"AFImageWidth":100,"AFImageHeight":100,
        "AFAreaXPosition":50,"AFAreaYPosition":50}}' WHERE id=?""", (pid,))
    animal, vehicle = _detect(db, photo, [
        _region("animal", confidence, animal_box),
        _region("vehicle", .94, vehicle_box or {"x": .2, "y": .2, "w": .7, "h": .6}),
    ])
    if reviewer:
        with db.transaction():
            db.candidate_subjects.keep_by_reviewer(vehicle)
    else:
        _keep(db, photo, vehicle)
    return pid, animal, vehicle


def test_tight_bird_at_boat_edge_beats_promoted_boat_unless_chosen(db):
    from subjects import select_primary

    # The boat covers just over half the bird and contains the AF point.
    pid, bird, boat = _focused_vehicle(db, {"x": .42, "y": .71, "w": .06, "h": .16})
    assert db.detections.get(pid, FLOOR)[0]["id"] == boat
    db.predictions.add(bird, "Gull", .89, "iNat21")
    db.commit()
    assert db.detections.get(pid, FLOOR)[0]["id"] == bird
    assert db.detections.get_for_photos([pid], FLOOR)[pid][0]["id"] == bird
    assert db.subjects.primary_reason(bird, boat).startswith("Tighter animal")
    select_primary(db, pid, boat)
    assert db.detections.get(pid, FLOOR)[0]["id"] == boat
    select_primary(db, pid, None)
    assert db.subjects.primary_state(pid)["detection_id"] == bird
    assert db.detections.get(pid, .9)[0]["id"] == boat


@pytest.mark.parametrize(("animal", "confidence", "expected"), [
    ({"x": .55, "y": .45, "w": .06, "h": .10}, .9, "animal"),
    ({"x": .55, "y": .45, "w": .06, "h": .10}, .3, "vehicle"),
    ({"x": .01, "y": .47, "w": .10, "h": .10}, .9, "vehicle"),
    ({"x": .21, "y": .21, "w": .04, "h": .04}, .6, "vehicle"),
])
def test_only_supported_animal_boxes_inside_the_promotion_get_preference(db, animal, confidence, expected):
    pid, bird, vehicle = _focused_vehicle(db, animal, confidence)
    assert db.detections.get(pid, FLOOR)[0]["id"] == (bird if expected == "animal" else vehicle)


@pytest.mark.parametrize("reviewer", [True, False])
def test_compact_or_manually_kept_autofocus_subject_has_no_penalty(db, reviewer):
    bird_box = {"x": .55, "y": .45, "w": .06, "h": .10}
    pid, _, vehicle = _focused_vehicle(
        db, bird_box, reviewer=reviewer,
        vehicle_box=None if reviewer else {"x": .4, "y": .4, "w": .25, "h": .2},
    )
    assert db.detections.get(pid, FLOOR)[0]["id"] == vehicle
