"""A photo scored on a background-like region does not lead its species.

The rows follow a real burst of a swallowtail butterfly on a flowering
vine. The detector boxed the butterfly in none of the 60 frames above the
0.2 confidence floor, so 59 have no mask and no quality score. In the one
remaining frame it boxed a leaf at 0.31; the classifier named that region
Spectacled Thrush at 0.26 and matched it to the "plant" background prompt
(0.411) about as well as to any species (0.418). That frame was the only
one with a score, so it led the species the user had tagged on all 60.
"""

import pytest
from highlights_payload import (
    BACKGROUND_REGION_REASON,
    HighlightsQuery,
    _scored_region_is_background,
    build_highlights_payload,
)
from services import keyword_tagging

LEAF_BOX = {"x": 0.054, "y": 0.797, "w": 0.046, "h": 0.145}


def _folder(db):
    folder_id = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES ('/vine', 'vine', 'ok')",
    ).lastrowid
    db.conn.execute(
        "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
        (db._ws_id(), folder_id),
    )
    return folder_id


def _photo(db, folder_id, name, second, species, quality=None):
    photo_id = db.conn.execute(
        "INSERT INTO photos (folder_id, filename, timestamp, quality_score, flag) "
        "VALUES (?, ?, ?, ?, 'none')",
        (folder_id, name, f"2026-12-08T09:00:{second:02d}", quality),
    ).lastrowid
    keyword_tagging.tag_photo(db, photo_id, db.keywords.add(species, is_species=True))
    return photo_id


def _scored_region(db, photo_id, species, *, detector=0.311, match=0.418, background=0.411):
    """Give the photo one detector region, its classification and the
    measurements a mask of it produced."""
    (detection_id,) = db.detections.save(
        photo_id, [{"box": LEAF_BOX, "confidence": detector, "category": "animal"}],
        detector_model="megadetector-v6",
    )
    db.predictions.add(detection_id, species, 0.264, "BioCLIP-2.5", labels_fingerprint="fp")
    db.model_runs.record_classifier_match_score(
        detection_id, "BioCLIP-2.5", "fp", match, score_kind="cosine",
        background_score=background, background_prompt="plant",
    )
    db.conn.execute(
        "UPDATE photos SET subject_tenengrad = 6714.4, bg_tenengrad = 5210.0, "
        "subject_size = 0.0027, crop_complete = 1.0, subject_y_median = 61.0, "
        "subject_clip_high = 0.0, subject_clip_low = 0.0 WHERE id = ?",
        (photo_id,),
    )


def _burst(db, tagged, region_species, **region):
    """Four frames tagged ``tagged``; only the third has a detector region,
    which the classifier named ``region_species``."""
    folder_id = _folder(db)
    ids = {
        "a": _photo(db, folder_id, "a.jpg", 0, tagged),
        "b": _photo(db, folder_id, "b.jpg", 1, tagged),
        "boxed": _photo(db, folder_id, "boxed.jpg", 2, tagged, quality=0.6512),
        "c": _photo(db, folder_id, "c.jpg", 3, tagged),
    }
    _scored_region(db, ids["boxed"], region_species, **region)
    db.commit()
    return folder_id, ids


def _best(app):
    data = app.test_client().get(
        "/api/species-best", query_string={"per_species": 4},
    ).get_json()
    (entry,) = data["species"]
    return entry


def test_frame_scored_on_a_leaf_does_not_lead_the_tagged_frames(app_and_db):
    app, db = app_and_db
    folder_id, ids = _burst(db, "Papilionidae", "Spectacled Thrush")

    entry = _best(app)
    photos = entry["photos"]
    # Nothing measured the butterfly in any frame, so the order is capture
    # order and the decision says so.
    assert [p["id"] for p in photos] == [ids["a"], ids["b"], ids["boxed"], ids["c"]]
    assert entry["decision"]["kind"] == "unanalyzed"
    assert entry["decision"]["photo_id"] == ids["a"]

    boxed = photos[2]
    assert boxed["scored_region_is_background"] is True
    assert boxed["is_analyzed"] is False
    assert boxed["reasons"] == [BACKGROUND_REGION_REASON]
    assert boxed["highlight_score"] == 0.0
    # The stored score is still reported; it is just not ranked on.
    assert boxed["quality_score"] == pytest.approx(0.6512)
    assert all(p["scored_region_is_background"] is False for p in photos if p is not boxed)
    assert photos[0]["reasons"] == ["not analyzed"]

    payload = build_highlights_payload(db, HighlightsQuery(folder_id=folder_id))
    (bucket,) = payload["buckets"]
    assert bucket["unanalyzed_count"] == 4
    assert bucket["best_score"] == 0.0


def test_measured_frame_leads_before_its_quality_score_is_written(app_and_db):
    app, db = app_and_db
    _, ids = _burst(db, "Papilionidae", "Papilionidae", detector=0.9)
    db.conn.execute("UPDATE photos SET quality_score = NULL")
    db.commit()

    entry = _best(app)
    assert [p["id"] for p in entry["photos"]] == [ids["boxed"], ids["a"], ids["b"], ids["c"]]
    assert entry["decision"]["kind"] == "score"
    assert entry["photos"][0]["is_analyzed"] is True
    assert entry["photos"][1]["is_analyzed"] is False


def test_frame_with_a_located_animal_leads_the_unmeasured_ones(app_and_db):
    app, db = app_and_db
    _, ids = _burst(db, "Papilionidae", "Papilionidae", detector=0.9)
    db.conn.execute("UPDATE photos SET quality_score = NULL, subject_tenengrad = NULL")
    db.commit()

    entry = _best(app)
    assert [p["id"] for p in entry["photos"]] == [ids["boxed"], ids["a"], ids["b"], ids["c"]]
    assert entry["decision"]["kind"] == "unanalyzed"
    # The box counts before a classifier has read it.
    db.conn.execute("DELETE FROM predictions")
    db.commit()
    assert _best(app)["photos"][0]["id"] == ids["boxed"]


def test_region_the_classifier_named_as_the_tagged_species_keeps_its_score(app_and_db):
    """The same weak region, named as the species the user tagged, is
    supported by the classifier and ranks on its score."""
    app, db = app_and_db
    _folder_id, ids = _burst(db, "Spectacled Thrush", "Spectacled Thrush")

    entry = _best(app)
    assert entry["photos"][0]["id"] == ids["boxed"]
    assert entry["photos"][0]["is_analyzed"] is True
    assert entry["photos"][0]["scored_region_is_background"] is False
    assert entry["decision"]["kind"] == "score"


def test_region_that_is_not_background_like_keeps_its_score(app_and_db):
    """A region that matched a species well clear of every background
    prompt is an animal the user identified against the model."""
    app, db = app_and_db
    _folder_id, ids = _burst(
        db, "Papilionidae", "Spectacled Thrush", match=0.49, background=0.09,
    )

    entry = _best(app)
    assert entry["photos"][0]["id"] == ids["boxed"]
    assert entry["decision"]["kind"] == "score"


def test_region_the_detector_was_confident_about_keeps_its_score(app_and_db):
    app, db = app_and_db
    _folder_id, ids = _burst(db, "Papilionidae", "Spectacled Thrush", detector=0.62)

    entry = _best(app)
    assert entry["photos"][0]["id"] == ids["boxed"]
    assert entry["decision"]["kind"] == "score"


def _row(**subject):
    """A candidate row with one classified region, shaped like the leaf's."""
    region = {
        "detection_id": 1, "prediction_id": 1, "species": "Spectacled Thrush",
        "confidence": 0.2644, "detector_confidence": 0.3113,
        "detector_model": "megadetector-v6", "max_match_score": 0.4179,
        "background_score": 0.4113, "score_kind": "cosine", "subject_rank": 1,
        "subject_chosen": False, "box_x": 0.054, "box_y": 0.797,
        "box_w": 0.046, "box_h": 0.145,
    }
    return {"id": 1, "quality_score": 0.6512, "subject_predictions": [{**region, **subject}]}


@pytest.mark.parametrize("box, size, model, scenery", [
    ((0, .07, 1, .93), .86, "megadetector-v6", True),   # a murre far out on open water
    ((0, 0, 1, 1), .55, "megadetector-v6", True),       # brush behind a small bird
    ((.1, .1, .8, .8), .45, "megadetector-v6", False),  # an animal filling its box as animals do
    ((.1, .1, .5, .6), .29, "megadetector-v6", True),   # a wall that fills the box
    ((.4, .4, .02, .03), .0006, "megadetector-v6", False),  # a few pixels, too coarse to judge
    ((0, 0, 1, 1), .55, "reviewer-selected", False),    # a box a person drew
])
@pytest.mark.parametrize("tagged", [True, False])
def test_outline_of_the_scenery_does_not_lead(db, box, size, model, scenery, tagged):
    folder_id = _folder(db)
    near = _photo(db, folder_id, "near.jpg", 0, "Common murre", quality=.4)
    far = _photo(db, folder_id, "far.jpg", 1, "Common murre", quality=.9)
    for photo_id, prompt, share, detector, sharp in (
        (near, (.4, .4, .2, .2), .02, "megadetector-v6", 900.), (far, box, size, model, 9000.),
    ):
        x, y, w, h = prompt
        db.detections.save(photo_id, [{"box": {"x": x, "y": y, "w": w, "h": h}, "confidence": .9,
                                       "category": "animal"}], detector_model=detector)
        db.conn.execute(
            "INSERT INTO photo_masks (photo_id, variant, path, created_at, detector_model, "
            "prompt_x, prompt_y, prompt_w, prompt_h, subject_size) VALUES (?, 'sam2', ?, 0, ?, ?, ?, ?, ?, ?)",
            (photo_id, f"/m{photo_id}.png", detector, x, y, w, h, share),
        )
        db.conn.execute(
            "UPDATE photos SET active_mask_variant='sam2', mask_path=?, subject_size=?, subject_tenengrad=?, "
            "bg_tenengrad=100, crop_complete=1, subject_y_median=115 WHERE id=?",
            (f"/m{photo_id}.png", share, sharp, photo_id),
        )
    if not tagged:
        db.conn.execute("DELETE FROM photo_keywords")
    db.conn.commit()
    data = build_highlights_payload(db, HighlightsQuery(scope="workspace"))
    [section] = data["buckets"] if tagged else [data["unidentified"]]
    assert section["photos"][0]["id"] == (near if scenery else far)
    [entry] = [p for p in section["photos"] if p["id"] == far]
    assert entry["scored_region_is_background"] is scenery
    assert (entry["reasons"] == [BACKGROUND_REGION_REASON]) is scenery


def test_scored_region_is_background_follows_the_region():
    assert _scored_region_is_background(_row(), "Papilionidae") is True
    # Named as the tagged species, through the canonical name too.
    assert _scored_region_is_background(_row(), "Spectacled Thrush") is False
    assert _scored_region_is_background(
        _row(species="Turdus nudigenis"), "Spectacled Thrush",
        lambda name: "Spectacled Thrush" if name == "Turdus nudigenis" else name,
    ) is False
    # The user chose the region as the subject.
    assert _scored_region_is_background(_row(subject_chosen=True), "Papilionidae") is False
    # A second real row: a sliver of a martin at the frame edge, boxed at
    # 0.42, matched 0.415 against 0.285 for background. Inside the margin
    # and named as another species, so its score is not ranked on either.
    assert _scored_region_is_background(
        _row(species="White-tipped Swift", detector_confidence=0.42,
             max_match_score=0.415, background_score=0.285),
        "Brown-Chested Martin",
    ) is True
    # Scores never recorded: an unmeasured region is not called background.
    assert _scored_region_is_background(
        _row(max_match_score=None, background_score=None), "Papilionidae",
    ) is False


def test_whole_frame_classification_is_not_a_scored_region():
    """A photo with no detector region has no mask to have scored."""
    row = _row(detector_model="full-image", detector_confidence=0.0,
               box_x=0.0, box_y=0.0, box_w=1.0, box_h=1.0)
    assert _scored_region_is_background(row, "Papilionidae") is False
    assert _scored_region_is_background({"id": 2, "subject_predictions": []}, "Papilionidae") is False
