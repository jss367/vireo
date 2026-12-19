"""A subject mask with no pixels is not a finished analysis.

The rows follow a photo found in a real catalog: the detector boxed a small
region at 0.23, SAM returned a mask that covers nothing, and the mask row
stored ``subject_size`` 0 with zero-valued quality measurements. The photo
kept the quality score its box got at detection time, read as analyzed and
was ranked against photos whose subject was measured.
"""

import pytest
from best_batch import _best_batch_reasons
from culling import _load_photo_signals
from highlights_payload import EMPTY_MASK_REASON, _highlight_score_bucket
from job_summaries import describe_result
from pipeline import run_triage
from repositories.masks_features import MaskQuality
from selection import mmr_select
from services import keyword_tagging, photo_ingest, stage_counts, subject_masks, workspace_folders
from subject_readiness import (
    EMPTY_SUBJECT_MASK,
    EMPTY_SUBJECT_MASK_TEXT,
    SCORE_FIELDS,
    analysis_reason_text,
    mark_analysis_readiness,
    subject_analysis_readiness,
)

BOX = {"x": 0.7, "y": 0.8, "w": 0.1, "h": 0.1}
MEASURED = MaskQuality(
    subject_size=0.15, subject_tenengrad=500.0, bg_tenengrad=50.0, crop_complete=0.95,
    subject_clip_high=0.0, subject_clip_low=0.0, subject_y_median=115.0, bg_separation=10.0,
    subject_detail=40.0, subject_detail_px=900.0,
)
# What both bulk writers stored for a mask without pixels.
EMPTY = MaskQuality(
    subject_size=0.0, subject_tenengrad=0.0, bg_tenengrad=50.0, crop_complete=0.0,
    subject_clip_high=0.0, subject_clip_low=0.0, subject_y_median=0.0, bg_separation=0.0,
    subject_detail=0.0, subject_detail_px=0.0,
)


def _ready_photo(**overrides):
    photo = {
        "id": 1, "mask_path": "/mask.png", "subject_tenengrad": 500., "bg_tenengrad": 50.,
        "subject_clip_high": 0., "subject_clip_low": 0., "subject_y_median": 115.,
        "crop_complete": .95, "bg_separation": 10., "subject_size": .15,
        "analysis_provenance": {"detection": {"status": "complete", "current": True},
                                "segmentation": {"status": "complete", "current": True}},
    }
    photo.update(overrides)
    return photo


def _photo(db, folder_id, name, second, quality, mask):
    """A tagged photo with one detector region and that region's active mask."""
    photo_id = photo_ingest.add_photo(
        db, folder_id, name, ".jpg", 100, 1.0, timestamp=f"2026-12-08T09:00:{second:02d}",
    )
    db.detections.save(
        photo_id, [{"box": BOX, "confidence": 0.23, "category": "animal"}],
        detector_model="megadetector-v6",
    )
    db.masks_features.upsert_mask(
        photo_id, "sam2-small", f"/masks/{name}.png", "megadetector-v6",
        tuple(BOX[k] for k in "xywh"), mask,
    )
    subject_masks.set_active_mask_variant(db, photo_id, "sam2-small")
    # The detection stage scores the box and writes the box's share of the
    # frame over ``photos.subject_size``; the mask row keeps its own value.
    db.conn.execute(
        "UPDATE photos SET quality_score=?, subject_size=? WHERE id=?",
        (quality, BOX["w"] * BOX["h"], photo_id),
    )
    keyword_tagging.tag_photo(db, photo_id, db.keywords.add("Black Phoebe", is_species=True))
    return photo_id


@pytest.fixture
def catalog(app_and_db, tmp_path):
    """Two photos of one species; the empty-mask one has the higher box score."""
    app, db = app_and_db
    db.workspaces.update(db.require_workspace_id(), config_overrides={"detector_confidence": 0.2})
    folder_id = workspace_folders.add_folder(db, str(tmp_path / "phoebes"))
    measured = _photo(db, folder_id, "measured.jpg", 0, 0.50, MEASURED)
    empty = _photo(db, folder_id, "empty.jpg", 1, 0.90, EMPTY)
    db.commit()
    return app, db, measured, empty


# -- readiness ---------------------------------------------------------------


def test_stored_zero_size_mask_is_not_ready():
    photo = _ready_photo(subject_size=0.0, crop_complete=0.0, subject_tenengrad=0.0)
    assert subject_analysis_readiness(photo) == {
        "status": "incomplete", "reasons": [EMPTY_SUBJECT_MASK], "eligible": False,
    }


def test_empty_active_mask_is_not_ready_when_the_photo_row_holds_the_box_size():
    photo = _ready_photo()
    photo["analysis_provenance"]["segmentation"]["empty_mask"] = True
    assert subject_analysis_readiness(photo)["reasons"] == [EMPTY_SUBJECT_MASK]


def test_small_nonzero_mask_is_still_ready():
    photo = _ready_photo(subject_size=1e-6)
    assert subject_analysis_readiness(photo) == {"status": "complete", "reasons": [], "eligible": True}


def test_stale_segmentation_is_reported_before_its_empty_mask():
    photo = _ready_photo(subject_size=0.0)
    photo["analysis_provenance"]["segmentation"]["current"] = False
    assert subject_analysis_readiness(photo)["reasons"] == ["segmentation_stale"]


def test_empty_mask_photo_is_unscored_and_never_selected():
    photo = _ready_photo(subject_size=0.0, quality_composite=0.9, focus_score=0.9, label="KEEP")
    peer = _ready_photo(id=2)
    assert mark_analysis_readiness(dict(photo)) is False

    _, photos = run_triage([{"photos": [photo, peer], "bursts": [[photo, peer]]}])

    assert photo["analysis_reasons"] == [EMPTY_SUBJECT_MASK]
    assert photo["label"] == "REVIEW" and photo["reject_reasons"] == []
    assert all(photo[field] is None for field in SCORE_FIELDS)
    assert peer["quality_composite"] is not None
    assert [p["id"] for p in mmr_select(photos, .85, 3)] == [2]


# -- ranking and comparison readers ------------------------------------------


def test_highlights_does_not_rank_an_empty_mask_photo(catalog):
    app, db, measured, empty = catalog

    data = app.test_client().get("/api/species-best", query_string={"per_species": 2}).get_json()

    (entry,) = data["species"]
    first, second = entry["photos"]
    # The empty-mask photo carries the higher stored score and is still last.
    assert (first["id"], second["id"]) == (measured, empty)
    assert entry["decision"]["kind"] == "score"
    assert first["is_analyzed"] is True
    assert second["is_analyzed"] is False
    assert second["reasons"] == [EMPTY_MASK_REASON]
    assert second["highlight_score"] == 0.0
    assert second["quality_score"] == pytest.approx(0.90)


def test_highlight_bucket_leaves_an_empty_mask_photo_out_of_the_ranks():
    base = {"quality_score": 0.5, "subject_tenengrad": 500.0, "crop_complete": 0.9,
            "subject_size": 0.15, "subject_detail": 40.0, "flag": "none"}
    photos = [
        {**base, "id": 1},
        {**base, "id": 2, "subject_detail": 20.0},
        {**base, "id": 3, "quality_score": 0.9, "subject_tenengrad": 0.0, "crop_complete": 0.0,
         "subject_size": 0.0, "subject_detail": 0.0, "empty_subject_mask": True},
    ]

    measured_only = [dict(photos[0]), dict(photos[1])]
    _highlight_score_bucket(measured_only, picked_first=True)

    _highlight_score_bucket(photos, picked_first=True)

    assert [p["id"] for p in photos] == [1, 2, 3]
    assert photos[2]["reasons"] == [EMPTY_MASK_REASON]
    assert photos[2]["highlight_score"] == 0.0
    # The empty mask's zeroes are not measurements: the two measured photos
    # score exactly as they do without it in the bucket.
    assert [p["highlight_score"] for p in photos[:2]] == [p["highlight_score"] for p in measured_only]


def test_burst_coverage_does_not_count_an_empty_mask_as_quality(catalog):
    _app, db, measured, empty = catalog

    rows = db.photos.analysis_evidence_rows([measured, empty], 0.2)

    assert (rows[measured]["has_quality"], rows[empty]["has_quality"]) == (1, 0)


def test_cull_ranks_an_empty_mask_photo_on_frame_sharpness(catalog):
    _app, db, measured, empty = catalog
    db.conn.execute("UPDATE photos SET sharpness=120.0 WHERE id IN (?, ?)", (measured, empty))
    db.commit()

    assert db.culling.photo_signals(empty)["empty_subject_mask"] == 1
    signals = _load_photo_signals(db, [measured, empty], {}, None)

    assert signals[1] == {measured: 0.50, empty: 0.12}


# -- the next Process run ----------------------------------------------------


def test_plan_counts_an_empty_mask_as_a_mask_to_extract(catalog):
    _app, db, _measured, _empty = catalog

    assert stage_counts.count_photos_pending_masks(db, sam2_variant="sam2-small") == {
        "eligible": 2, "pending": 1,
    }
    assert stage_counts.count_photos_pending_masks(db) == {"eligible": 2, "pending": 1}
    assert stage_counts.count_extract_stale(db, "sam2-small") == 0
    # The empty row is pending, so it is not also a cached mask to measure.
    db.conn.execute("UPDATE photo_masks SET subject_detail=NULL")
    db.commit()
    assert stage_counts.count_mask_detail_pending(db, "sam2-small") == 1


# -- what the job says -------------------------------------------------------


def test_extract_job_summary_names_the_empty_mask_photos():
    result = {"masked": 4, "skipped": 1, "empty_masks": 2, "empty_mask_photo_ids": [7, 9],
              "failed": 0, "ok": True, "errors": []}

    described = describe_result("extract-masks", result, {})
    summary, details = described["summary"], described["details"]

    assert summary == "4 masks extracted, 1 skipped, 2 with no subject found by segmentation"
    assert details == [
        "2 photos with no subject found by segmentation (no mask or subject measurement stored):",
        "Photo 7", "Photo 9",
    ]


def test_process_summary_counts_and_names_the_empty_mask_photos():
    outcomes = {"counts": {"completed": 3, "sam_empty_mask": 1, "sam_no_mask": 1},
                "samples": {"sam_empty_mask": [{"photo_id": 7}], "sam_no_mask": [{"photo_id": 8}]}}
    result = {"stages": {"extract_masks": {"outcomes": outcomes}}, "errors": []}

    described = describe_result("pipeline", result, {})
    summary, details = described["summary"], described["details"]

    assert summary == "Subject masks for 3 of 5 photos · 2 with no subject found by segmentation"
    assert details[-3:] == [
        "2 photos with no subject found by segmentation (no mask or subject measurement stored):",
        "Photo 7", "Photo 8",
    ]


def test_ranking_cards_say_what_an_empty_mask_means():
    """A burst card names the cause, not the reason code with spaces."""
    photo = _ready_photo(subject_size=0.0)
    assert not mark_analysis_readiness(photo)

    assert "no subject" in EMPTY_SUBJECT_MASK_TEXT and "no pixels" in EMPTY_SUBJECT_MASK_TEXT
    assert analysis_reason_text(EMPTY_SUBJECT_MASK, photo) == EMPTY_SUBJECT_MASK_TEXT
    assert _best_batch_reasons(photo, [photo]) == [EMPTY_SUBJECT_MASK_TEXT]
    # Other reasons keep their wording.
    assert analysis_reason_text("missing_subject_mask", photo) == (
        "Subject analysis needs review: missing subject mask"
    )


def test_saved_miss_with_no_mask_excludes_box_score_and_explains_retry(catalog):
    from services import analysis_retry
    from subject_readiness import SEGMENTATION_NO_SUBJECT, SEGMENTATION_NO_SUBJECT_TEXT
    from subjects import sync_primary

    app, db, measured, pid = catalog
    db.conn.execute("DELETE FROM photo_masks WHERE photo_id=?", (pid,))
    db.conn.execute("UPDATE photos SET mask_path=NULL, active_mask_variant=NULL, sharpness=120 WHERE id=?", (pid,))
    sync_primary(db, pid, min_conf=.2)
    did = db.subjects.primary_state(pid)["detection_id"]
    db.masks_features.record_segmentation_miss(pid, did, "sam2-small", None)
    db.commit()

    data = app.test_client().get("/api/species-best", query_string={"per_species": 2}).get_json()
    first, second = data["species"][0]["photos"]
    assert (first["id"], second["id"]) == (measured, pid)
    assert second["quality_score"] == .90 and second["is_analyzed"] is False
    assert second["highlight_score"] == 0 and second["reasons"] == [EMPTY_MASK_REASON]
    assert _load_photo_signals(db, [measured, pid], {}, None)[1][pid] == .12
    assert db.photos.analysis_evidence_rows([pid], .2)[pid]["has_quality"] == 0
    config = {"detector_confidence": .2, "pipeline": {"sam2_variant": "sam2-small"}}
    result = analysis_retry.explain_selected(db, [pid], config)["photos"][0]
    assert result["reasons"] == [SEGMENTATION_NO_SUBJECT]
    assert result["status"] == "incomplete" and not result["eligible"]
    assert result["explanation"].startswith(SEGMENTATION_NO_SUBJECT_TEXT)
    assert result["required_stages"] == ["segmentation", "quality"]
    config["pipeline"]["sam2_variant"] = "sam2-large"
    assert analysis_retry.explain_selected(db, [pid], config)["photos"][0]["reasons"] == ["segmentation_incomplete"]


def test_new_answer_supersedes_old_mask_without_erasing_it(catalog):
    from subjects import sync_primary

    _app, db, pid, _other = catalog
    sync_primary(db, pid, min_conf=.2)
    did = db.subjects.primary_state(pid)["detection_id"]
    before = db.masks_features.get_mask(pid, "sam2-small")
    db.masks_features.record_segmentation_miss(pid, did, "sam2-small", None)
    assert db.masks_features.get_mask(pid, "sam2-small") == before
    assert db.culling.photo_signals(pid)["empty_subject_mask"] == 1
    db.masks_features.set_active_variant(pid, "sam2-small", .2)
    assert db.masks_features.segmentation_miss(pid, did, "sam2-small") is None
    assert db.culling.photo_signals(pid)["empty_subject_mask"] == 0
