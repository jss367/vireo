"""A mask far smaller than its neighbors' is a fragment and leaves the ranking."""

from pathlib import Path

import pytest
from best_batch import _best_batch_reasons
from mask_consistency import flag_small_masks
from pipeline import _clear_derived_scores, run_selected_batch_review, serialize_results
from repositories.masks_features import MaskQuality
from scoring import score_encounter
from selection import triage_encounters
from services import photo_ingest
from subject_ranking import SubjectComparison, score_subject_comparison
from subject_readiness import MASK_OUTLIER_FIELD, MASK_OUTLIER_REASON, SCORE_FIELDS, subject_analysis_readiness

BOX = {"x": .43, "y": .49, "w": .09, "h": .24}
BOX_AREA = BOX["w"] * BOX["h"]
# Share of the box each mask covered in a real four-frame burst of one perched
# bird. The first and third masks were speckle on the head.
BURST_FILL = (.043, .497, .083, .362)


def frame(photo_id, size, seconds=0.0, box=BOX, **overrides):
    photo = {
        "id": photo_id, "filename": f"DSC_{photo_id}.NEF", "mask_path": "/mask.png",
        "timestamp": f"2026-12-14T16:57:{seconds:06.3f}", "detection_box": dict(box),
        "subject_tenengrad": 500., "bg_tenengrad": 50., "subject_clip_high": 0.,
        "subject_clip_low": 0., "subject_y_median": 115., "crop_complete": .95,
        "bg_separation": 10., "subject_size": size,
        "analysis_provenance": {"detection": {"status": "complete", "current": True},
                                "segmentation": {"status": "complete", "current": True}},
    }
    photo.update(overrides)
    return photo


def burst(fills=BURST_FILL):
    return [frame(i, fill * BOX_AREA, seconds=18 + i * .05) for i, fill in enumerate(fills, 1)]


def flagged_ids(photos):
    return [p["id"] for p in flag_small_masks(photos)]


def test_fragment_masks_in_a_burst_are_marked_with_what_they_were_compared_to():
    photos = burst()

    assert flagged_ids(photos) == [1, 3]
    mark = photos[0][MASK_OUTLIER_FIELD]
    assert mark["neighbors"] == 3
    assert mark["neighbor_median"] == pytest.approx(.362 * BOX_AREA)
    assert mark["subject_size"] == pytest.approx(.043 * BOX_AREA)
    assert mark["message"] == (
        "Not ranked: the subject mask is 12% the size of the masks in the 3 neighboring "
        "frames, so it probably covers only part of the animal."
    )
    assert subject_analysis_readiness(photos[0]) == {
        "status": "complete", "reasons": [MASK_OUTLIER_REASON], "eligible": False,
    }
    assert subject_analysis_readiness(photos[1])["eligible"]


def test_a_mask_between_a_quarter_and_a_half_of_its_neighbors_stays_ranked():
    # The neighbors' masks are as often the wrong ones in this range.
    assert flagged_ids(burst((.30, 1., 1., 1.))) == []
    assert flagged_ids(burst((.24, 1., 1., 1.))) == [1]


def test_one_neighbor_cannot_say_which_mask_is_wrong():
    assert flagged_ids(burst((.04, .5))) == []


def test_one_oversized_mask_does_not_unrank_the_frames_around_it():
    # Only one neighbor of each small mask is larger; it may be the wrong one.
    assert flagged_ids(burst((.04, .04, .8))) == []
    assert flagged_ids(burst((.04, .04, .04, .8, .8))) == []
    # More than half of the small mask's neighbors are over four times its size.
    assert flagged_ids(burst((.04, .8, .8))) == [1]
    assert flagged_ids(burst((.04, .04, .8, .8, .8))) == [1, 2]


def test_frames_seconds_apart_or_with_another_region_are_not_compared():
    late = [frame(1, .0005), frame(2, .01, seconds=4), frame(3, .01, seconds=4.1)]
    assert flagged_ids(late) == []

    elsewhere = {"x": .7, "y": .1, "w": .09, "h": .24}
    moved = [frame(1, .0005), frame(2, .01, .05, box=elsewhere), frame(3, .01, .1, box=elsewhere)]
    assert flagged_ids(moved) == []


def test_a_frame_without_a_capture_time_region_or_complete_analysis_is_left_out():
    photos = burst((.04, .5, .5, .5))
    for missing in ({"timestamp": None}, {"timestamp": "not a time"}, {"detection_box": None},
                    {"mask_path": None}, {"bg_separation": None}):
        candidate = [dict(photos[0], **missing), *photos[1:]]
        assert flagged_ids(candidate) == [], missing

    # Unanalyzed neighbors are no evidence of the subject's size either.
    unmeasured = [photos[0], photos[1], *(dict(p, crop_complete=None) for p in photos[2:])]
    assert flagged_ids(unmeasured) == []


def test_a_mask_the_reviewer_accepted_is_never_marked_but_still_counts_as_a_neighbor():
    photos = burst((.04, .05, .5, .5, .5))
    photos[0]["subject_mask_reviewed"] = True

    assert flagged_ids(photos) == [2]


def test_a_mark_is_cleared_when_the_photo_is_compared_again_without_neighbors():
    photos = burst()
    flag_small_masks(photos)

    assert flagged_ids(photos[:1]) == []
    assert MASK_OUTLIER_FIELD not in photos[0]
    assert subject_analysis_readiness(photos[0])["eligible"]


def test_scoring_ranks_the_whole_masks_and_leaves_the_fragments_unscored():
    photos = burst()
    # A fragment on the head measures sharper than a whole body.
    for photo, sharp in zip(photos, (14214., 6220., 15141., 13050.), strict=True):
        photo["subject_tenengrad"] = sharp
    encounter = {"photos": photos, "bursts": [photos]}

    score_encounter(encounter)
    _, labeled = triage_encounters([encounter])

    for photo in (photos[0], photos[2]):
        assert photo["selection_eligible"] is False
        assert photo["analysis_status"] == "complete"
        assert photo["analysis_reasons"] == [MASK_OUTLIER_REASON]
        assert all(photo[field] is None for field in SCORE_FIELDS)
        assert photo["label"] == "REVIEW"
        assert _best_batch_reasons(photo, labeled) == [photo[MASK_OUTLIER_FIELD]["message"]]
    ranked = sorted((p for p in photos if p["selection_eligible"]),
                    key=lambda p: p["quality_composite"], reverse=True)
    assert [p["id"] for p in ranked] == [4, 2]
    # The focus percentile is taken over the ranked frames only.
    assert encounter["focus_cohorts"]["subject"]["photo_ids"] == [2, 4]


def test_serialized_results_carry_the_mark_and_rescoring_starts_clean():
    results = serialize_results(run_selected_batch_review(burst()))
    by_id = {p["id"]: p for p in results["photos"]}

    assert by_id[1][MASK_OUTLIER_FIELD]["neighbors"] == 3
    assert MASK_OUTLIER_FIELD not in by_id[2]

    _clear_derived_scores(results["photos"])
    assert all(MASK_OUTLIER_FIELD not in p for p in results["photos"])


def test_other_readiness_reasons_keep_their_wording():
    photo = frame(1, .01, mask_path=None)
    score_encounter({"photos": [photo]})

    assert _best_batch_reasons(photo, [photo]) == ["Subject analysis needs review: missing subject mask"]


def _card(photo):
    return {"id": photo["id"], "filename": photo["filename"], "rank": None, "role": "review", "label": "REVIEW",
            "flag": "none", "evidence_status": "ready", "has_quality": True, "has_eye": False,
            "comparison_evidence": {"status": "selected_current"}, "reasons": []}


def test_subject_comparison_lists_a_fragment_unranked_without_asking_for_analysis():
    photos = [dict(p, subject_mask_available=True) for p in burst((.04, .5, .5, .4))]
    cards = [_card(p) for p in photos]

    result = score_subject_comparison(1, [p["id"] for p in photos], SubjectComparison(), {}, cards, photos)

    fragment = next(c for c in result["cards"] if c["id"] == 1)
    assert fragment["rank"] is None and fragment["role"] == "review"
    assert fragment["selection_eligible"] is False and fragment["has_quality"] is False
    assert fragment["analysis_reasons"] == [MASK_OUTLIER_REASON]
    assert fragment["reasons"] == [photos[0][MASK_OUTLIER_FIELD]["message"]]
    # "subject_analysis_missing" would offer an analysis run that changes nothing.
    assert fragment["evidence_status"] == "ready"
    assert fragment["comparison_evidence"] == {"status": "selected_current"}
    assert [c["id"] for c in result["cards"] if c["rank"] is not None] != []
    assert result["best_photo_id"] != 1 and 1 not in result["alternate_ids"]


def _measured_photo(db, folder_id, number, size, sharpness):
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename=f"DSC_{number}.jpg", extension=".jpg",
        file_size=1000 + number, file_mtime=float(number),
        timestamp=f"2024-03-01T12:00:00.{number % 10}00000",
    )
    quality = MaskQuality(subject_tenengrad=sharpness, bg_tenengrad=5, crop_complete=1, bg_separation=0,
                          subject_clip_high=0, subject_clip_low=0, subject_y_median=115,
                          subject_size=size, noise_estimate=1)
    db.conn.execute(
        """UPDATE photos SET mask_path = 'mask.png', subject_tenengrad = ?, bg_tenengrad = 5,
               crop_complete = 1, bg_separation = 0, subject_clip_high = 0, subject_clip_low = 0,
               subject_y_median = 115, subject_size = ?, noise_estimate = 1 WHERE id = ?""",
        (sharpness, size, photo_id),
    )
    mask_path = Path(db.conn.execute("PRAGMA database_list").fetchone()[2]).parent / f"ready-mask-{photo_id}.png"
    mask_path.write_bytes(b"scratch-mask")
    db.detections.save(photo_id, [{"box": {"x": .1, "y": .1, "w": .2, "h": .2},
                                   "confidence": .9, "category": "animal"}], detector_model="MDV6")
    db.commit()
    db.masks_features.upsert_mask(photo_id, "sam2-small", str(mask_path), "MDV6", (.1, .1, .2, .2), quality)
    db.masks_features.set_active_variant(photo_id, "sam2-small", .2)
    db.commit()
    return photo_id


def test_best_batch_does_not_lead_with_the_sharpest_fragment(app_and_db):
    app, db = app_and_db
    folder_id = db.conn.execute("SELECT id FROM folders WHERE path = ?", ("/photos/2024",)).fetchone()["id"]
    fragment = _measured_photo(db, folder_id, 3069, .0005, 900)
    whole = [_measured_photo(db, folder_id, 3070 + i, .02, sharp) for i, sharp in enumerate((40, 80, 30))]

    data = app.test_client().get(f"/api/photos/{whole[0]}/best-batch").get_json()

    cards = {card["id"]: card for card in data["cards"]}
    assert data["ranked_candidate_id"] == whole[1]
    assert cards[fragment]["rank"] is None and cards[fragment]["role"] == "review"
    assert cards[fragment]["selection_eligible"] is False
    assert cards[fragment]["analysis_reasons"] == [MASK_OUTLIER_REASON]
    assert cards[fragment]["quality"] is None
    assert cards[fragment]["reasons"][0] == (
        "Not ranked: the subject mask is 2% the size of the masks in the 3 neighboring "
        "frames, so it probably covers only part of the animal."
    )
    assert fragment not in data["suggested_reject_ids"]
    assert sorted(card["id"] for card in data["cards"] if card["rank"] is not None) == sorted(whole)
