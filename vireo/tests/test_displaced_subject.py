"""A frame whose subject is not where its neighbors have it leaves the ranking."""

from pathlib import Path

from best_batch import _best_batch_reasons
from burst_evidence import assess_ambiguity
from mask_consistency import (
    NON_SUBJECT_REGIONS_FIELD,
    displaced_subject_candidates,
    flag_displaced_subjects,
    flag_small_masks,
)
from pipeline import _clear_derived_scores, load_photo_features, run_selected_batch_review, serialize_results
from repositories.masks_features import MaskQuality
from scoring import score_encounter
from selection import triage_encounters
from services import photo_ingest
from subject_readiness import (
    MASK_OUTLIER_FIELD,
    SCORE_FIELDS,
    SUBJECT_DISPLACED_FIELD,
    SUBJECT_DISPLACED_REASON,
    subject_analysis_readiness,
)

# A perched bird, and a patch of lichen in the corner of the same frames.
BIRD = {"x": .35, "y": .30, "w": .19, "h": .46}
LICHEN = {"x": .84, "y": .79, "w": .07, "h": .13}


def region(box, category="animal", confidence=.8):
    return dict(box, category=category, confidence=confidence)


def frame(photo_id, box=BIRD, seconds=None, regions=None, **overrides):
    seconds = photo_id * .05 if seconds is None else seconds
    photo = {
        "id": photo_id, "filename": f"DSC_{photo_id}.NEF", "mask_path": "/mask.png",
        "timestamp": f"2026-12-14T16:57:{10 + seconds:06.3f}", "detection_box": dict(box),
        "subject_tenengrad": 500., "bg_tenengrad": 50., "subject_clip_high": 0.,
        "subject_clip_low": 0., "subject_y_median": 115., "crop_complete": .95,
        "bg_separation": 10., "subject_size": box["w"] * box["h"] * .5,
        "analysis_provenance": {"detection": {"status": "complete", "current": True},
                                "segmentation": {"status": "complete", "current": True}},
    }
    if regions is not None:
        photo[NON_SUBJECT_REGIONS_FIELD] = regions
    photo.update(overrides)
    return photo


def on_lichen(photo_id, bird=("person", .8), **overrides):
    """The detector called the bird a person here, so the lichen became the subject."""
    return frame(photo_id, LICHEN, regions=[region(BIRD, *bird)], **overrides)


def flagged_ids(photos):
    return [p["id"] for p in flag_displaced_subjects(photos)]


def test_a_frame_measured_somewhere_else_than_the_frames_around_it_is_marked():
    photos = [frame(1), frame(2), on_lichen(3), frame(4), frame(5)]

    assert flagged_ids(photos) == [3]
    assert photos[2][SUBJECT_DISPLACED_FIELD] == {
        "neighbors": 4, "agreeing": 0,
        "neighbor_region": region(BIRD, "person"),
        "message": (
            "Not ranked: the 4 frames around this one have the subject in another part of the "
            "picture. In this frame the detector labeled that region a person, so the "
            "measurements here probably describe something else."
        ),
    }
    assert subject_analysis_readiness(photos[2]) == {
        "status": "complete", "reasons": [SUBJECT_DISPLACED_REASON], "eligible": False,
    }
    assert subject_analysis_readiness(photos[1])["eligible"]


def test_the_sentence_says_when_the_region_is_an_animal_below_the_confidence_floor():
    photos = [frame(1), on_lichen(2, bird=("animal", .15)), frame(3)]

    assert flagged_ids(photos) == [2]
    assert photos[1][SUBJECT_DISPLACED_FIELD]["message"] == (
        "Not ranked: the 2 frames around this one have the subject in another part of the "
        "picture. In this frame the detector found only a faint region there, so the "
        "measurements here probably describe something else."
    )


def test_an_animal_that_moved_is_not_marked():
    # A bird in flight: the frames around it agree with each other, but this
    # frame's detector found nothing where they have it.
    elsewhere = {"x": .05, "y": .05, "w": .2, "h": .2}
    flown = [frame(1), frame(2, elsewhere, regions=[region(LICHEN, confidence=.05)]), frame(3)]

    assert flagged_ids(flown) == []
    assert [p["id"] for p in displaced_subject_candidates(flown)] == [2]


def test_a_frame_without_loaded_regions_is_never_marked():
    photos = [frame(1), frame(2, LICHEN), frame(3)]

    assert flagged_ids(photos) == []
    assert flagged_ids([frame(1), frame(2, LICHEN, regions=[]), frame(3)]) == []
    assert [p["id"] for p in displaced_subject_candidates(photos)] == [2]


def test_the_frames_around_it_must_agree_and_share_no_area_with_it():
    other = {"x": .05, "y": .05, "w": .2, "h": .2}
    assert flagged_ids([frame(1), on_lichen(2), frame(3, other)]) == []

    touching = {"x": .50, "y": .70, "w": .40, "h": .25}
    regions = [region(BIRD, "person")]
    assert flagged_ids([frame(1), frame(2, touching, regions=regions), frame(3)]) == []


def test_the_frames_before_and_after_are_at_most_half_a_second_apart():
    assert flagged_ids([frame(1, seconds=0), on_lichen(2, seconds=.2), frame(3, seconds=.5)]) == [2]
    assert flagged_ids([frame(1, seconds=0), on_lichen(2, seconds=.2), frame(3, seconds=.6)]) == []
    assert flagged_ids([frame(1, seconds=0), on_lichen(2, seconds=.2)]) == []


def test_two_more_neighbors_must_have_the_subject_there_than_here():
    # Half of the run is on each region: either half may be the wrong one.
    split = [frame(1), on_lichen(2), frame(3), on_lichen(4), on_lichen(5)]
    assert flagged_ids(split) == []

    # One more frame on the bird within three seconds makes the lichen the exception.
    assert flagged_ids([*split[:3], frame(4), on_lichen(5), frame(6), frame(7)]) == [2, 5]


def test_neighbors_more_than_three_seconds_away_do_not_vote():
    # Two frames on the bird and one other on the lichen: a majority of one.
    photos = [frame(1, seconds=0), on_lichen(2, seconds=.1), frame(3, seconds=.2),
              on_lichen(4, seconds=.3), frame(5, seconds=3.2)]

    assert flagged_ids(photos) == []
    assert flagged_ids([*photos[:4], frame(5, seconds=3.0)]) == [2]


def test_a_mask_the_reviewer_accepted_is_never_marked():
    photos = [frame(1), on_lichen(2, subject_mask_reviewed=True), frame(3)]

    assert flagged_ids(photos) == []


def test_a_frame_without_complete_analysis_is_left_out():
    for missing in ({"timestamp": None}, {"detection_box": None}, {"mask_path": None}, {"bg_separation": None}):
        assert flagged_ids([frame(1), on_lichen(2, **missing), frame(3)]) == [], missing
        assert flagged_ids([frame(1, **missing), on_lichen(2), frame(3)]) == [], missing


def test_a_mark_is_cleared_when_the_photo_is_compared_again_without_neighbors():
    photos = [frame(1), on_lichen(2), frame(3)]
    flag_displaced_subjects(photos)

    assert flagged_ids(photos[:2]) == []
    assert SUBJECT_DISPLACED_FIELD not in photos[1]
    assert subject_analysis_readiness(photos[1])["eligible"]


def test_a_fragment_mask_still_says_where_the_subject_is():
    photos = [frame(1), on_lichen(2), frame(3), frame(4)]
    photos[0]["subject_size"] = photos[2]["subject_size"] * .01
    assert [p["id"] for p in flag_small_masks(photos)] == [1]

    # Marked as a fragment, the first frame is still the one before the lichen frame.
    assert flagged_ids(photos) == [2]
    assert photos[0][MASK_OUTLIER_FIELD]


def test_a_displaced_subject_does_not_size_its_neighbors_masks():
    lichen_size = LICHEN["w"] * LICHEN["h"]
    photos = [frame(1), on_lichen(2, subject_size=lichen_size), on_lichen(3, subject_size=lichen_size * .01),
              frame(4), frame(5), on_lichen(6, subject_size=lichen_size), frame(7), frame(8)]

    assert flagged_ids(photos) == [2, 3, 6]
    # Frame 3's mask is a hundredth of the other lichen masks, but none of
    # the three is a subject any more.
    assert flag_small_masks(photos) == []


def test_scoring_leaves_the_displaced_frame_unscored_and_says_why():
    photos = [frame(1), frame(2), on_lichen(3, subject_tenengrad=9000.), frame(4)]
    encounter = {"photos": photos, "bursts": [photos]}

    score_encounter(encounter)
    _, labeled = triage_encounters([encounter])

    lichen = photos[2]
    assert lichen["selection_eligible"] is False
    assert lichen["analysis_status"] == "complete"
    assert lichen["analysis_reasons"] == [SUBJECT_DISPLACED_REASON]
    assert all(lichen[field] is None for field in SCORE_FIELDS)
    assert lichen["label"] == "REVIEW"
    assert _best_batch_reasons(lichen, labeled) == [lichen[SUBJECT_DISPLACED_FIELD]["message"]]
    assert sorted(p["id"] for p in photos if p["selection_eligible"]) == [1, 2, 4]


def test_serialized_results_carry_the_mark_and_rescoring_keeps_the_regions():
    results = serialize_results(run_selected_batch_review([frame(1), on_lichen(2), frame(3)]))
    by_id = {p["id"]: p for p in results["photos"]}

    assert by_id[2][SUBJECT_DISPLACED_FIELD]["neighbors"] == 2
    assert SUBJECT_DISPLACED_FIELD not in by_id[1]

    _clear_derived_scores(results["photos"])
    assert all(SUBJECT_DISPLACED_FIELD not in p for p in results["photos"])
    # The regions are loaded evidence, so the next scoring marks it again.
    assert by_id[2][NON_SUBJECT_REGIONS_FIELD]


def test_a_burst_with_a_displaced_frame_says_so():
    cards = [
        {"filename": "DSC_1.NEF", "label": "REVIEW", "sharpness": 900., "selection_eligible": True},
        {"filename": "DSC_2.NEF", "label": "REVIEW", "selection_eligible": False,
         "analysis_reasons": [SUBJECT_DISPLACED_REASON]},
        {"filename": "DSC_3.NEF", "label": "REVIEW", "sharpness": 400., "selection_eligible": True},
    ]
    coverage = {"photos": 3, "with_detection": 3, "with_mask": 3, "with_quality": 3, "with_eye": 0}

    verdict = assess_ambiguity(cards, coverage, eye_detect_enabled=False)

    assert verdict["needs_review"]
    assert {"code": SUBJECT_DISPLACED_REASON,
            "detail": "DSC_2.NEF: the frames around it have the subject in another part of the picture",
            } in verdict["reasons"]


def _measured_photo(db, folder_id, number, regions):
    """A fully analyzed photo; ``regions`` are (box, category, confidence), the subject first."""
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename=f"DSC_{number}.jpg", extension=".jpg",
        file_size=1000 + number, file_mtime=float(number),
        timestamp=f"2024-03-01T12:00:00.{number % 10}00000",
    )
    box = regions[0][0]
    size = box["w"] * box["h"] * .5
    quality = MaskQuality(subject_tenengrad=50 + number, bg_tenengrad=5, crop_complete=1, bg_separation=0,
                          subject_clip_high=0, subject_clip_low=0, subject_y_median=115,
                          subject_size=size, noise_estimate=1)
    db.conn.execute(
        """UPDATE photos SET mask_path = 'mask.png', subject_tenengrad = ?, bg_tenengrad = 5,
               crop_complete = 1, bg_separation = 0, subject_clip_high = 0, subject_clip_low = 0,
               subject_y_median = 115, subject_size = ?, noise_estimate = 1 WHERE id = ?""",
        (50 + number, size, photo_id),
    )
    mask_path = Path(db.conn.execute("PRAGMA database_list").fetchone()[2]).parent / f"ready-mask-{photo_id}.png"
    mask_path.write_bytes(b"scratch-mask")
    db.detections.save(
        photo_id,
        [{"box": dict(region_box), "confidence": confidence, "category": category}
         for region_box, category, confidence in regions],
        detector_model="megadetector-v6",
    )
    db.commit()
    db.masks_features.upsert_mask(
        photo_id, "sam2-small", str(mask_path), "megadetector-v6",
        (box["x"], box["y"], box["w"], box["h"]), quality,
    )
    db.masks_features.set_active_variant(photo_id, "sam2-small", .2)
    db.commit()
    return photo_id


def test_the_loader_reads_regions_for_candidates_and_best_batch_leaves_the_frame_unranked(app_and_db):
    app, db = app_and_db
    folder_id = db.conn.execute("SELECT id FROM folders WHERE path = ?", ("/photos/2024",)).fetchone()["id"]
    bird = [(BIRD, "animal", .9)]
    # The bird is a "person" to the detector in the third frame, so the
    # lichen is the only animal region and becomes the subject.
    ids = [
        _measured_photo(db, folder_id, 4071, bird),
        _measured_photo(db, folder_id, 4072, bird),
        _measured_photo(db, folder_id, 4073, [(LICHEN, "animal", .4), (BIRD, "person", .8)]),
        _measured_photo(db, folder_id, 4074, bird),
    ]
    lichen = ids[2]

    features = {p["id"]: p for p in load_photo_features(db, photo_ids=ids)}

    assert [pid for pid in ids if NON_SUBJECT_REGIONS_FIELD in features[pid]] == [lichen]
    # The lichen is this frame's animal subject, so only the bird's region is listed.
    assert features[lichen][NON_SUBJECT_REGIONS_FIELD] == [region(BIRD, "person")]

    data = app.test_client().get(f"/api/photos/{ids[0]}/best-batch").get_json()

    cards = {card["id"]: card for card in data["cards"]}
    assert cards[lichen]["rank"] is None and cards[lichen]["role"] == "review"
    assert cards[lichen]["selection_eligible"] is False
    assert cards[lichen]["analysis_reasons"] == [SUBJECT_DISPLACED_REASON]
    assert cards[lichen]["quality"] is None
    assert cards[lichen]["reasons"][0] == (
        "Not ranked: the 3 frames around this one have the subject in another part of the "
        "picture. In this frame the detector labeled that region a person, so the "
        "measurements here probably describe something else."
    )
    assert data["ranked_candidate_id"] != lichen
    assert lichen not in data["suggested_reject_ids"]
    assert sorted(card["id"] for card in data["cards"] if card["rank"] is not None) == sorted(set(ids) - {lichen})


def test_a_frame_whose_subject_is_the_other_of_two_animals_is_not_marked(app_and_db):
    _, db = app_and_db
    folder_id = db.conn.execute("SELECT id FROM folders WHERE path = ?", ("/photos/2024",)).fetchone()["id"]
    other = {"x": .70, "y": .40, "w": .15, "h": .30}
    first = [(BIRD, "animal", .91), (other, "animal", .90)]
    ids = [
        _measured_photo(db, folder_id, 5071, first),
        _measured_photo(db, folder_id, 5072, first),
        # Both birds are subjects here too; the detector scored the other one higher.
        _measured_photo(db, folder_id, 5073, [(other, "animal", .91), (BIRD, "animal", .90)]),
        _measured_photo(db, folder_id, 5074, first),
    ]

    photos = load_photo_features(db, photo_ids=ids)
    features = {p["id"]: p for p in photos}

    assert features[ids[2]]["detection_box"] == other
    assert features[ids[2]][NON_SUBJECT_REGIONS_FIELD] == []
    assert flag_displaced_subjects(photos) == []
