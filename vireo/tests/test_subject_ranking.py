"""Species intent must choose the pixels, not merely filter photo keywords."""
import io
import os

import numpy as np
import pytest
from PIL import Image
from reviewer_helpers import original_frame_detections
from services import detection_store, keyword_tagging, photo_ingest, review_decisions, workspace_folders
from subject_analysis import analyze_detection
from subject_ranking import SubjectComparison, parse_comparison, resolve_subject

TARGET = "Vermilion Flycatcher"
OTHER = "Sparrow"


@pytest.fixture
def comparison_library(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Species comparison")
    photo_ids, detections = [], {}
    # The soft flycatcher and sharp sparrow are spatially separate. The next
    # two photographs have successively sharper flycatchers and softer sparrows.
    for index, (target_contrast, other_contrast) in enumerate(((0, 120), (45, 20), (100, 0))):
        pixels = np.full((160, 320, 3), 120, np.uint8)
        pattern = (np.indices((120, 100)).sum(axis=0) // 3 % 2) * 2 - 1
        for left, contrast in ((20, target_contrast), (200, other_contrast)):
            pixels[20:140, left:left + 100] = (120 + pattern * contrast)[..., None]
        path = tmp_path / f"DSC_{index:04d}.png"
        Image.fromarray(pixels).save(path)
        photo_id = photo_ingest.add_photo(db, folder_id=folder, filename=path.name, extension=".png",
                                         file_size=path.stat().st_size, file_mtime=path.stat().st_mtime)
        ids = detection_store.write_detection_batch(db, photo_id, "megadetector-v6", original_frame_detections(path, [
            {"box": {"x": .06, "y": .12, "w": .32, "h": .76}, "confidence": .9, "category": "animal"},
            {"box": {"x": .62, "y": .12, "w": .32, "h": .76}, "confidence": .95, "category": "animal"},
        ]))
        for did, species in zip(ids, (TARGET, OTHER), strict=True):
            db.predictions.add(did, species, .95, "test", status="accepted")
            db.commit()
        # Deliberately poison every legacy projection with the wrong bird.
        db.subjects.set_choice(photo_id, ids[1])
        db.subjects.set_primary_state(photo_id, ids[1])
        db.conn.execute("UPDATE photos SET subject_tenengrad=?, bg_tenengrad=1, eye_x=.8, eye_y=.5, eye_tenengrad=? WHERE id=?",
                        (100000 - index * 10000, 100000, photo_id))
        detections[photo_id] = ids
        photo_ids.append(photo_id)
    db.commit()

    def mask_for_box(image, box, variant):
        from masking import sam_generation
        image.info["vireo_sam_generation"] = sam_generation(variant)
        mask = np.zeros((image.height, image.width), bool)
        x, y, w, h = (box[k] for k in "xywh")
        mask[int(y * image.height):int((y + h) * image.height),
             int(x * image.width):int((x + w) * image.width)] = True
        return mask

    monkeypatch.setattr("masking.generate_mask", mask_for_box)
    return app, db, photo_ids, detections


def _analyze(db, photo_ids, comparison, config=None):
    effective = db.get_effective_config(config or {})
    for pid in photo_ids:
        photo = db.photos.get(pid)
        detection, _ = resolve_subject(db, pid, comparison)
        analyze_detection(db, photo, detection, effective, lambda: None)


def _pack(app, photo_ids, **context):
    response = app.test_client().post("/api/v1/photos/burst-evidence", json={"photo_ids": photo_ids, **context},
        headers={"X-Vireo-Token": app.config["API_TOKEN"]})
    assert response.status_code == 200, response.get_json()
    return response.get_json()


def test_sharp_other_species_never_promotes_soft_target(comparison_library):
    app, db, pids, detections = comparison_library
    import config as cfg
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    pack = _pack(app, pids, requested_species=TARGET)
    assert pack["scored"]
    assert pack["ranked_candidate_id"] == pids[2], [(c["id"], c["sharpness"], c["reject_reasons"]) for c in pack["cards"]]
    soft = next(c for c in pack["cards"] if c["id"] == pids[0])
    assert pack["best_photo_id"] is None
    assert pack["ranking_status"] == "provisional"
    assert pack["suggested_reject_ids"] == pack["alternate_ids"] == []
    assert soft["rank"] == 3 and soft["sharpness"] == 0
    # The comparison measures the fixed-scale subject detail, so every card is ranked on it.
    assert soft["focus_evidence"]["basis"] == "detail"
    assert soft["focus_evidence"]["measurement"] == soft["subject_detail"] == 0
    assert soft["focus_evidence"]["separation_measurement"] == soft["sharpness"]
    assert soft["focus_evidence"]["absolute_status"] == "not_validated"
    assert set(pack["focus_cohorts"]["detail"]["photo_ids"]) == set(pids)
    assert pack["focus_cohorts"]["subject"]["photo_ids"] == []
    assert soft["label"] == "REVIEW" and soft["id"] not in pack["suggested_reject_ids"]
    assert not any(reason.startswith(("out_of_focus", "eye_soft")) for reason in soft["reject_reasons"])
    for card in pack["cards"]:
        did = detections[card["id"]][0]
        assert card["subject"]["detection_id"] == did
        assert card["subject"]["selection"] == "confirmed"
        assert card["eye_x"] is None and card["eye_tenengrad"] is None
        assert all(f"detection_id={did}" in card[k] for k in ("crop_url", "focus_crop_url", "mask_url", "focus_crop_mask_url"))
        assert db.subjects.choice(card["id"])["detection_id"] == detections[card["id"]][1]


def test_missing_analysis_is_review_and_does_not_enter_percentiles(comparison_library):
    app, db, pids, _ = comparison_library
    pack = _pack(app, pids, requested_species=TARGET)
    assert not pack["scored"] and pack["best_photo_id"] is None
    assert pack["suggested_reject_ids"] == []
    assert pack["coverage"]["with_quality"] == 0
    assert all(c["rank"] is None and c["quality"] is None and not c["has_eye"] for c in pack["cards"])
    assert "subject_analysis_missing" in {r["code"] for r in pack["ambiguity"]["reasons"]}
    import config as cfg
    _analyze(db, pids[1:], SubjectComparison(TARGET), cfg.load())
    partial = _pack(app, pids, requested_species=TARGET)
    complete = _pack(app, pids[1:], requested_species=TARGET)
    assert [(c["id"], c["quality"]) for c in partial["cards"] if c["rank"]] == [(c["id"], c["quality"]) for c in complete["cards"]]
    assert next(c for c in partial["cards"] if c["id"] == pids[0])["rank"] is None


def test_same_species_subjects_require_explicit_choice(comparison_library):
    app, db, pids, ids = comparison_library
    db.predictions.add(ids[pids[0]][1], TARGET, .9, "another-model", status="accepted")
    db.commit()
    # Remove its old accepted sparrow identity: now genuinely two target birds.
    row = db.conn.execute("SELECT id FROM predictions WHERE detection_id=? AND species=?", (ids[pids[0]][1], OTHER)).fetchone()
    review_decisions.update_prediction_status(db, row["id"], "rejected")
    db.commit()
    pack = _pack(app, pids, requested_species=TARGET)
    card = next(c for c in pack["cards"] if c["id"] == pids[0])
    assert card["evidence_status"] == "multiple_matching_subjects" and card["subject"]["detection_id"] is None
    selected = _pack(app, pids, requested_species=TARGET, subject_overrides={str(pids[0]): ids[pids[0]][0]})
    card = next(c for c in selected["cards"] if c["id"] == pids[0])
    assert card["subject"]["detection_id"] == ids[pids[0]][0] and card["subject"]["selection"] == "selected"


def test_photo_keyword_and_pending_top_prediction_do_not_confirm_subject(comparison_library):
    app, db, pids, ids = comparison_library
    for row in db.conn.execute("SELECT id FROM predictions WHERE detection_id=?", (ids[pids[0]][0],)).fetchall():
        review_decisions.update_prediction_status(db, row["id"], "pending")
        db.commit()
    keyword = db.keywords.add(TARGET, is_species=True)
    keyword_tagging.tag_photo(db, pids[0], keyword)
    db.commit()
    pack = _pack(app, pids, requested_species=TARGET)
    card = next(c for c in pack["cards"] if c["id"] == pids[0])
    assert card["evidence_status"] == "subject_identity_uncertain"
    assert card["subject"]["detection_id"] is None and card["crop_url"] is None
    assert len(card["subject"]["candidates"]) == 2


def test_conflicting_override_is_review_and_foreign_detection_is_rejected(comparison_library):
    app, _, pids, ids = comparison_library
    pack = _pack(app, pids, requested_species=TARGET, subject_overrides={str(pids[0]): ids[pids[0]][1]})
    card = next(c for c in pack["cards"] if c["id"] == pids[0])
    assert card["evidence_status"] == "subject_identity_conflict" and card["rank"] is None
    response = app.test_client().post("/api/photos/burst-evidence", json={"photo_ids": pids,
        "subject_overrides": {str(pids[0]): ids[pids[1]][0]}})
    assert response.status_code == 400


@pytest.mark.parametrize("analyzed", [False, True])
def test_selected_subject_cards_preserve_only_confirmed_decisions(comparison_library, analyzed):
    from services.photo_review import PhotoReviewService

    app, db, pids, _ = comparison_library
    if analyzed:
        import config as cfg
        _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    db.photo_review.flag_ranked_candidate(pids[0])
    db.commit()
    service = PhotoReviewService(db)
    service.set_flag(pids[1], "flagged")
    service.set_flag(pids[2], "rejected")
    pack = _pack(app, pids, requested_species=TARGET)
    cards = {c["id"]: c for c in pack["cards"]}
    assert [cards[pid]["label"] for pid in pids] == ["REVIEW", "KEEP", "REJECT"]
    assert [cards[pid]["flag_confirmation_status"] for pid in pids] == ["unverified", "confirmed", "confirmed"]
    service.set_flag(pids[1], "none")
    pack = _pack(app, pids, requested_species=TARGET)
    cards = {c["id"]: c for c in pack["cards"]}
    assert cards[pids[1]]["label"] == "REVIEW"
    assert cards[pids[1]]["role"] == "review"


def test_single_subject_frames_and_existing_decisions(comparison_library):
    app, db, pids, ids = comparison_library
    for pid in pids:
        detection_store.delete_detections_by_ids(db, [ids[pid][1]])
    db.conn.execute("UPDATE photos SET flag='flagged', rating=5 WHERE id=?", (pids[0],))
    db.conn.execute("UPDATE photos SET flag='rejected', rating=1 WHERE id=?", (pids[1],))
    db.commit()
    import config as cfg
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    pack = _pack(app, pids, requested_species=TARGET)
    assert all(c["subject"]["selection"] == "confirmed" and c["detection_count"] == 1 for c in pack["cards"])
    assert [(db.photos.get(pid)["flag"], db.photos.get(pid)["rating"]) for pid in pids[:2]] == [("flagged", 5), ("rejected", 1)]
    assert not set(pids[:2]) & set(pack["suggested_reject_ids"])


@pytest.mark.parametrize("center", ["", "&center=.25,.5"])
def test_selected_mask_focus_and_measurements_share_generation(comparison_library, center):
    app, db, pids, ids = comparison_library
    import config as cfg
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    pack = _pack(app, pids, requested_species=TARGET)
    card = pack["cards"][0]
    from subject_ranking import source_path
    with Image.open(source_path(db, db.photos.get(card["id"]))) as image:
        subject_pixel = image.getpixel((70, 80))[0]
        background_pixel = image.getpixel((240, 80))[0]
    client = app.test_client()
    mask = client.get(card["mask_url"])
    assert mask.status_code == 200
    pixels = np.asarray(Image.open(io.BytesIO(mask.data)))
    assert pixels[80, 70] == 255 and pixels[80, 240] == 0
    focus = client.get(card["focus_crop_mask_url"] + center)
    assert focus.status_code == 200
    assert focus.headers["X-Vireo-Detection-Id"] == str(ids[card["id"]][0])
    assert focus.headers["X-Vireo-Focus-Basis"] == ("point" if center else "subject")
    assert focus.headers["X-Vireo-Focus-Mask"] == "1"
    assert focus.headers["X-Vireo-Analysis-Key"] == card["subject"]["analysis_key"]
    crop = np.asarray(Image.open(io.BytesIO(focus.data)))
    assert abs(int(crop[80, 70, 0]) - subject_pixel) < 15
    assert abs(int(crop[80, 240, 0]) - background_pixel * .35) < 15
    assert focus.headers["X-Vireo-Focus-Detection-Id"] == str(ids[card["id"]][0])
    assert focus.headers["X-Vireo-Focus-Eye-Status"] == "disabled"
    manual = client.get(card["focus_crop_mask_url"] + "&center=.5,.5")
    assert manual.headers["X-Vireo-Analysis-Key"] == card["subject"]["analysis_key"]
    assert manual.headers["X-Vireo-Focus-Mask"] == "1"
    crop = Image.open(io.BytesIO(manual.data))
    assert abs(crop.getpixel((70, 80))[0] - subject_pixel) < 15
    assert abs(crop.getpixel((240, 80))[0] - background_pixel * .35) < 15
    # A current generation alone cannot authorize an overlay with a stale mask.
    url = card["focus_crop_mask_url"] + center
    assert "mask_digest=" in url
    stale = client.get(url.replace("mask_digest=", "mask_digest=wrong"))
    assert stale.status_code == 404
    assert "mask changed" in stale.get_json()["error"]
    # Foreign detection ids and a different generation cannot borrow the primary mask.
    assert client.get(card["mask_url"].replace(card["subject"]["analysis_key"], "wrong")).status_code == 404
    assert client.get(card["focus_crop_url"].replace(f"detection_id={ids[card['id']][0]}", f"detection_id={ids[pids[0]][1]}&unused=1")).status_code == 404


def test_source_and_configuration_changes_invalidate_analysis(comparison_library):
    app, db, pids, _ = comparison_library
    import config as cfg
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    before = _pack(app, pids, requested_species=TARGET)
    old = next(c for c in before["cards"] if c["id"] == pids[0])
    from subject_ranking import source_path
    path = source_path(db, db.photos.get(pids[0]))
    Image.new("RGB", (320, 160), "black").save(path)
    after = _pack(app, pids, requested_species=TARGET)
    assert next(c for c in after["cards"] if c["id"] == pids[0])["evidence_status"] == "subject_analysis_missing"
    assert app.test_client().get(old["mask_url"]).status_code == 404
    from subject_ranking import cached_analysis
    photo = db.photos.get(pids[1])
    detection, _ = resolve_subject(db, pids[1], SubjectComparison(TARGET))
    effective = db.get_effective_config(cfg.load())
    changed = {**effective, "pipeline": {**effective.get("pipeline", {}), "eye_detect_enabled": True}}
    assert cached_analysis(db, photo, detection, changed)[1] is None


def test_a_keypoint_version_change_invalidates_only_analyses_that_measured_an_eye(comparison_library, monkeypatch):
    """An analysis made with eye detection off holds no keypoint output, so a
    new keypoint version must not send every analyzed subject back to Process."""
    import catalog_stamps
    import config as cfg
    from subject_ranking import analysis_key, source_path

    _, db, pids, _ = comparison_library
    path = source_path(db, db.photos.get(pids[0]))
    detection, _ = resolve_subject(db, pids[0], SubjectComparison(TARGET))
    effective = db.get_effective_config(cfg.load())
    eye_off = {**effective, "pipeline": {**effective.get("pipeline", {}), "eye_detect_enabled": False}}
    eye_on = {**effective, "pipeline": {**effective.get("pipeline", {}), "eye_detect_enabled": True}}
    before_off, before_on = analysis_key(path, detection, eye_off), analysis_key(path, detection, eye_on)

    monkeypatch.setattr(catalog_stamps, "EYE_KP_FINGERPRINT_VERSION", "next")

    assert analysis_key(path, detection, eye_off) == before_off
    assert analysis_key(path, detection, eye_on) != before_on


def test_an_analysis_made_under_an_earlier_recipe_is_analysed_again(comparison_library, monkeypatch):
    """A stored feature that is now measured another way (the rendering the
    subject detail is read from) must not keep ranking a comparison: the
    recipe version is part of every analysis key."""
    import config as cfg
    import subject_ranking

    app, db, pids, _ = comparison_library
    current = subject_ranking.ANALYSIS_RECIPE_VERSION
    monkeypatch.setattr(subject_ranking, "ANALYSIS_RECIPE_VERSION", current - 1)
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    earlier = {c["id"]: c for c in _pack(app, pids, requested_species=TARGET)["cards"]}
    assert earlier[pids[0]]["evidence_status"] == "ready"

    monkeypatch.setattr(subject_ranking, "ANALYSIS_RECIPE_VERSION", current)
    stale = {c["id"]: c for c in _pack(app, pids, requested_species=TARGET)["cards"]}
    assert {c["evidence_status"] for c in stale.values()} == {"subject_analysis_missing"}
    assert all(c["comparison_evidence"]["selected_cache"] == "stale" for c in stale.values())
    assert app.test_client().get(earlier[pids[0]]["mask_url"]).status_code == 404

    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    fresh = {c["id"]: c for c in _pack(app, pids, requested_species=TARGET)["cards"]}
    assert fresh[pids[0]]["evidence_status"] == "ready"
    assert fresh[pids[0]]["subject"]["analysis_key"] != earlier[pids[0]]["subject"]["analysis_key"]


def test_eye_measurements_are_selected_and_mask_gated(comparison_library, monkeypatch):
    _, db, pids, _ = comparison_library
    import keypoints as kp
    import pipeline
    from subject_analysis import measure_eye
    detection, _ = resolve_subject(db, pids[0], SubjectComparison(TARGET))
    monkeypatch.setattr(pipeline, "_resolve_keypoint_model", lambda *args: "superanimal-bird")
    monkeypatch.setattr("subject_analysis.os.path.isfile", lambda *args: True)
    monkeypatch.setattr(kp, "detect_keypoints", lambda *args: [
        {"name": "left_eye", "x": 70, "y": 80, "conf": .9},
        {"name": "bill", "x": 45, "y": 85, "conf": .9},
        {"name": "crown", "x": 240, "y": 80, "conf": .99},
        {"name": "right_eye", "x": 240, "y": 80, "conf": .99}])
    image = Image.new("RGB", (320, 160), "white")
    mask = np.zeros((160, 320), bool)
    mask[:, :120] = True
    result = measure_eye(db, pids[0], detection, image, mask, {"pipeline": {"eye_detect_enabled": True}})
    assert result["head_landmarks"] == {"bill": [45 / 320, 85 / 160]}
    assert result["eye_x"] == 70 / 320 and result["eye_conf"] == .9
    left, top, width, height = result["eye_measurement_box"]
    assert width * 320 == height * 160 >= 8
    assert (left + width / 2, top + height / 2) == (70 / 320, 80 / 160)


def test_analysis_cancellation_and_deleted_detection_publish_nothing(comparison_library):
    _, db, pids, _ = comparison_library
    from web.background_jobs import JobCancelled
    photo = db.photos.get(pids[0])
    detection, _ = resolve_subject(db, pids[0], SubjectComparison(TARGET))
    def cancel():
        raise JobCancelled("cancelled")
    with pytest.raises(JobCancelled):
        analyze_detection(db, photo, detection, {}, cancel)
    assert db.conn.execute("SELECT COUNT(*) FROM subject_ranking_analysis").fetchone()[0] == 0
    detection_store.delete_detections_by_ids(db, [detection["id"]])
    db.subjects.save_ranking_analysis(detection["id"], "late", {}, b"png")
    assert db.conn.execute("SELECT COUNT(*) FROM subject_ranking_analysis").fetchone()[0] == 0


@pytest.mark.parametrize("body", [{"requested_species": ""}, {"requested_species": []},
    {"subject_overrides": []}, {"subject_overrides": {"1": True}}, {"subject_overrides": {"bad": 1}},
    {"subject_overrides": {"1": "2"}}, {"subject_overrides": "bad"}])
def test_comparison_validation(body):
    with pytest.raises(ValueError):
        parse_comparison(body)


def test_background_analysis_is_scoped_and_reports_unresolved_frames(comparison_library):
    app, db, pids, ids = comparison_library
    from vireo.tests.wait import wait_for_job_via_client
    # An unconfirmed bird must not silently analyze its sharp neighbour.
    row = db.conn.execute("SELECT id FROM predictions WHERE detection_id=?", (ids[pids[0]][0],)).fetchone()
    review_decisions.update_prediction_status(db, row["id"], "pending")
    db.commit()
    client = app.test_client()
    launched = _pack(app, pids, requested_species=TARGET, analyze=True)
    job = wait_for_job_via_client(client, launched["job_id"], wait_for_history=True)
    assert job["status"] == "completed"
    assert job["result"]["analyzed"] == 2
    assert job["result"]["unresolved"] == [{"photo_id": pids[0], "reason": "subject_identity_uncertain"}]
    assert job["result"]["errors"] == []
    assert job["progress"]["current"] == 3
    pack = _pack(app, pids, requested_species=TARGET)
    assert pack["ranked_candidate_id"] == pids[2]
    assert db.subjects.choice(pids[0])["detection_id"] == ids[pids[0]][1]


def test_background_analysis_surfaces_decode_errors(comparison_library, monkeypatch):
    app, _, pids, _ = comparison_library
    from vireo.tests.wait import wait_for_job_via_client
    monkeypatch.setattr("image_loader.load_image", lambda *args, **kwargs: None)
    launched = _pack(app, pids, requested_species=TARGET, analyze=True)
    job = wait_for_job_via_client(app.test_client(), launched["job_id"])
    assert len(job["result"]["errors"]) == len(pids)
    assert all("Could not decode" in e["error"] for e in job["result"]["errors"])
    assert not _pack(app, pids, requested_species=TARGET)["scored"]


def test_all_ranking_entrypoints_preserve_subject_context(comparison_library):
    app, db, pids, _ = comparison_library
    import config as cfg
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    client = app.test_client()
    for endpoint in ("best-batch", "burst-evidence"):
        get = client.get(f"/api/photos/{pids[0]}/{endpoint}", query_string={"requested_species": TARGET})
        post = client.post(f"/api/photos/{endpoint}", json={"photo_ids": pids, "requested_species": TARGET})
        assert get.status_code == post.status_code == 200
        assert get.get_json()["ranked_candidate_id"] == post.get_json()["ranked_candidate_id"] == pids[2]
        assert get.get_json()["comparison"] == post.get_json()["comparison"]


def test_classification_change_during_inference_does_not_publish_stale_eyes(comparison_library, monkeypatch):
    _, db, pids, ids = comparison_library
    photo = db.photos.get(pids[0])
    detection, _ = resolve_subject(db, pids[0], SubjectComparison(TARGET))
    def reclassify(*args):
        db.predictions.add(ids[pids[0]][0], "Another species", .99, "replacement", status="accepted")
        db.commit()
        return {"eye_x": None, "eye_y": None, "eye_conf": None, "eye_tenengrad": None}
    monkeypatch.setattr("subject_analysis.measure_eye", reclassify)
    with pytest.raises(ValueError, match="inputs changed"):
        analyze_detection(db, photo, detection, {}, lambda: None)
    assert db.conn.execute("SELECT COUNT(*) FROM subject_ranking_analysis").fetchone()[0] == 0


def test_analysis_generations_are_immutable_and_cascade_with_detection(comparison_library):
    _, db, pids, ids = comparison_library
    did = ids[pids[0]][0]
    db.subjects.save_ranking_analysis(did, "generation", {"eye_x": .2}, b"first")
    db.subjects.save_ranking_analysis(did, "generation", {"eye_x": .8}, b"replacement")
    assert db.subjects.ranking_analysis(did, "generation") == {"features": {"eye_x": .2}, "mask_png": b"first"}
    detection_store.delete_detections_by_ids(db, [did])
    assert db.subjects.ranking_analysis(did, "generation") is None


def test_focus_refuses_source_replaced_while_decoding(comparison_library, monkeypatch):
    app, db, pids, _ = comparison_library
    import config as cfg
    from subject_ranking import source_path
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    card = _pack(app, pids, requested_species=TARGET)["cards"][0]
    def replacing_decoder(*args):
        Image.new("RGB", (320, 160), "black").save(source_path(db, db.photos.get(card["id"])))
        return Image.new("RGB", (320, 160), "black"), "original"
    monkeypatch.setattr("web.media_crops._focus_source_image", replacing_decoder)
    response = app.test_client().get(card["focus_crop_mask_url"])
    assert response.status_code == 404
    assert "stale" in response.get_json()["error"]


@pytest.mark.parametrize("clean_candidate", [False, True])
def test_mixed_species_confirmations_block_automatic_subject_selection(comparison_library, clean_candidate):
    app, db, pids, ids = comparison_library
    # The right bird carries conflicting accepted identities, one of them the target.
    db.predictions.add(ids[pids[0]][1], TARGET, .9, "conflicting-model", status="accepted")
    db.commit()
    if not clean_candidate:
        row = db.conn.execute("SELECT id FROM predictions WHERE detection_id=?", (ids[pids[0]][0],)).fetchone()
        review_decisions.update_prediction_status(db, row["id"], "pending")
        db.commit()
    pack = _pack(app, pids, requested_species=TARGET)
    card = next(c for c in pack["cards"] if c["id"] == pids[0])
    assert card["evidence_status"] == "subject_identity_conflict"
    assert card["subject"]["detection_id"] is None
    assert card["rank"] is None and card["quality"] is None
    assert card["id"] not in pack["suggested_reject_ids"]
    assert "subject_identity_conflict" in {r["code"] for r in pack["ambiguity"]["reasons"]}
    # An explicit choice of the non-conflicting subject still resolves the intended animal.
    selected = _pack(app, pids, requested_species=TARGET, subject_overrides={str(pids[0]): ids[pids[0]][0]})
    card = next(c for c in selected["cards"] if c["id"] == pids[0])
    assert card["subject"]["detection_id"] == ids[pids[0]][0]


@pytest.mark.parametrize("taxon_id", ["0", "-1", "not-a-number", str(2**63), "999999999999999999999999"])
def test_invalid_explicit_taxon_ids_return_400_for_all_comparison_routes(comparison_library, taxon_id):
    app, _, pids, _ = comparison_library
    client = app.test_client()
    for endpoint in ("best-batch", "burst-evidence"):
        get = client.get(f"/api/photos/{pids[0]}/{endpoint}", query_string={"requested_species": "taxon:" + taxon_id})
        post = client.post(f"/api/photos/{endpoint}", json={"photo_ids": pids, "requested_species": "taxon:" + taxon_id})
        assert get.status_code == post.status_code == 400
        assert "taxon id" in get.get_json()["error"]
        assert "taxon id" in post.get_json()["error"]


def test_largest_supported_explicit_taxon_id_is_valid(comparison_library):
    app, _, pids, _ = comparison_library
    pack = _pack(app, pids, requested_species=f"taxon:{2**63 - 1}")
    assert not pack["scored"]
    assert all(c["subject"]["requested_species_key"] == f"taxon:{2**63 - 1}" for c in pack["cards"])


@pytest.mark.parametrize("selection", ["primary", "explicit"])
def test_subject_only_comparisons_report_conflicting_confirmations(comparison_library, selection):
    app, db, pids, ids = comparison_library
    # The default primary is on the right; the explicit choice below is on the left.
    did = ids[pids[0]][1 if selection == "primary" else 0]
    db.predictions.add(did, "Mule Deer", .9, "conflicting-mammal-model", status="accepted")
    db.commit()
    context = {"compare_subjects": True}
    if selection == "explicit":
        context["subject_overrides"] = {str(pids[0]): did}
    pack = _pack(app, pids, **context)
    card = next(c for c in pack["cards"] if c["id"] == pids[0])
    assert card["evidence_status"] == "subject_identity_conflict"
    assert card["subject"]["detection_id"] is None
    assert card["subject"]["analysis_key"] is None
    assert card["rank"] is None and card["quality"] is None
    assert card["eye_tenengrad"] is None
    assert card["subject"]["requested_species_key"] is None


def test_background_analysis_continues_after_selected_detection_disappears(comparison_library, monkeypatch):
    app, _, pids, ids = comparison_library
    import subject_analysis

    from vireo.tests.wait import wait_for_job_via_client
    original = subject_analysis.resolve_subject
    removed = False
    def remove_before_resolving(db, photo_id, comparison):
        nonlocal removed
        if photo_id == pids[0] and not removed:
            # Request validation already succeeded; the worker's selection is now stale.
            detection_store.delete_detections_by_ids(db, [ids[photo_id][0]])
            db.commit()
            removed = True
        return original(db, photo_id, comparison)
    monkeypatch.setattr(subject_analysis, "resolve_subject", remove_before_resolving)
    launched = _pack(app, pids, requested_species=TARGET,
                    subject_overrides={str(pids[0]): ids[pids[0]][0]}, analyze=True)
    job = wait_for_job_via_client(app.test_client(), launched["job_id"], wait_for_history=True)
    assert job["status"] == "completed"
    assert job["result"]["analyzed"] == 2
    assert job["result"]["unresolved"] == []
    assert len(job["result"]["errors"]) == 1
    assert job["result"]["errors"][0]["photo_id"] == pids[0]
    assert "not a retained animal" in job["result"]["errors"][0]["error"]
    assert job["progress"]["current"] == len(pids)



def test_previously_returned_media_rejects_a_new_identity_conflict(comparison_library, monkeypatch):
    app, db, pids, _ = comparison_library
    import config as cfg
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    card = _pack(app, pids, requested_species=TARGET)["cards"][0]
    db.predictions.add(card["subject"]["detection_id"], "Mule Deer", .9, "conflicting-model", status="accepted")
    db.commit()
    def never_decode(*args):
        raise AssertionError("Conflicted subject must be rejected before loading pixels")
    monkeypatch.setattr("web.media_crops._focus_source_image", never_decode)
    client = app.test_client()
    for url in (card["focus_crop_url"], card["focus_crop_mask_url"], card["mask_url"]):
        response = client.get(url)
        assert response.status_code == 404
        assert "identity is unresolved" in response.get_json()["error"]



def test_publishing_a_new_analysis_prunes_only_that_detections_old_generations(comparison_library):
    _, db, pids, ids = comparison_library
    did, other = ids[pids[0]]
    db.subjects.save_ranking_analysis(other, "other-subject", {"eye_x": .8}, b"other")
    for index in range(5):
        key = f"generation-{index}"
        db.subjects.save_ranking_analysis(did, key, {"eye_x": index / 10}, b"latest")
        db.commit()
        assert db.conn.execute("SELECT COUNT(*) FROM subject_ranking_analysis WHERE detection_id=?", (did,)).fetchone()[0] == 1
        assert db.subjects.ranking_analysis(did, key)["features"]["eye_x"] == index / 10
        if index:
            assert db.subjects.ranking_analysis(did, f"generation-{index - 1}") is None
    assert db.subjects.ranking_analysis(other, "other-subject")["mask_png"] == b"other"


def test_new_analysis_insert_and_pruning_roll_back_together(comparison_library):
    _, db, pids, ids = comparison_library
    did = ids[pids[0]][0]
    db.subjects.save_ranking_analysis(did, "first", {"eye_x": .2}, b"first")
    db.commit()
    db.subjects.save_ranking_analysis(did, "second", {"eye_x": .8}, b"second")
    assert db.subjects.ranking_analysis(did, "first") is None
    db.rollback()
    assert db.subjects.ranking_analysis(did, "second") is None
    assert db.subjects.ranking_analysis(did, "first")["mask_png"] == b"first"

def test_explicit_subject_can_recover_a_weak_detection_without_changing_primary(comparison_library):
    app, db, pids, ids = comparison_library
    pid, did = pids[0], ids[pids[0]][0]
    db.conn.execute('UPDATE detections SET detector_confidence=.052 WHERE id=?', (did,))
    db.commit()
    automatic = _pack(app, pids, requested_species=TARGET)
    card = next(c for c in automatic['cards'] if c['id'] == pid)
    assert card['subject']['detection_id'] is None
    assert any(c['detection_id'] == did for c in card['subject']['candidates'])
    explicit = _pack(app, pids, requested_species=TARGET, subject_overrides={str(pid): did})
    card = next(c for c in explicit['cards'] if c['id'] == pid)
    assert card['subject']['detection_id'] == did
    assert card['evidence_status'] == 'subject_analysis_missing'
    assert db.subjects.choice(pid)['detection_id'] == ids[pid][1]
    assert app.test_client().get(card['crop_url']).status_code == 200


def test_focus_eye_uses_detection_generation_and_rejects_changed_identity(comparison_library, monkeypatch):
    app, db, pids, ids = comparison_library
    import config as cfg
    monkeypatch.setattr('subject_analysis.measure_eye', lambda *args: {
        'eye_x': .2, 'eye_y': .5, 'eye_conf': .9, 'eye_tenengrad': 123, 'eye_status': 'measured',
    })
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    card = _pack(app, pids, requested_species=TARGET)['cards'][0]
    url = card['focus_crop_url'] + '&basis=eye'
    response = app.test_client().get(url)
    assert response.status_code == 200
    assert response.headers['X-Vireo-Focus-Basis'] == 'eye'
    assert response.headers['X-Vireo-Focus-Eye-Status'] == 'located'
    assert response.headers['X-Vireo-Focus-Center'] == '0.2000,0.5000'
    prediction = db.conn.execute('SELECT id FROM predictions WHERE detection_id=?', (ids[card['id']][0],)).fetchone()
    review_decisions.update_prediction_status(db, prediction['id'], 'rejected')
    db.commit()
    assert app.test_client().get(url).status_code == 404


def test_selected_generation_provenance_and_unavailable_ranking_policy(comparison_library, monkeypatch):
    app, db, pids, _ = comparison_library
    import config as cfg
    import scoring
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    original = scoring.score_encounter
    def readiness_policy(encounter, config):
        for photo in encounter['photos']:
            assert photo['analysis_provenance'] == {
                'detection': {'status': 'complete', 'current': True, 'no_qualifying_subject': False},
                'segmentation': {'status': 'complete', 'current': True},
            }
            assert photo['subject_mask_available']
        original(encounter, config=config)
        unavailable = next(p for p in encounter['photos'] if p['id'] == pids[2])
        unavailable.update(selection_eligible=False, quality_composite=None, focus_score=None,
                           analysis_status='incomplete', analysis_reasons=['missing_subject_tenengrad'])
    monkeypatch.setattr(scoring, 'score_encounter', readiness_policy)
    pack = _pack(app, pids, requested_species=TARGET)
    unavailable = next(c for c in pack['cards'] if c['id'] == pids[2])
    assert unavailable['rank'] is None and unavailable['role'] == 'review'
    assert unavailable['quality'] is None and not unavailable['has_quality']
    assert unavailable['reasons'][0] == 'Subject analysis needs review: missing subject tenengrad'
    assert pids[2] not in [pack['best_photo_id'], *pack['alternate_ids'], *pack['suggested_reject_ids']]


def test_weak_identity_conflicts_do_not_block_a_clean_retained_target(comparison_library):
    app, db, pids, ids = comparison_library
    pid = pids[0]
    target_id, weak_id = ids[pid]
    db.predictions.add(weak_id, TARGET, .9, 'conflicting-model', status='accepted')
    db.commit()
    db.conn.execute('UPDATE detections SET detector_confidence=.052 WHERE id=?', (weak_id,))
    db.commit()
    selected, selection = resolve_subject(db, pid, SubjectComparison(TARGET))
    assert selected is not None and selected['id'] == target_id
    assert selection['selection'] == 'confirmed'
    weak = next(candidate for candidate in selection['candidates'] if candidate['detection_id'] == weak_id)
    assert weak['detector_confidence'] == .052 and len(weak['confirmed_keys']) == 2
    explicit, explicit_selection = resolve_subject(db, pid, SubjectComparison(TARGET, {pid: weak_id}))
    assert explicit is None and explicit_selection['selection'] == 'subject_identity_conflict'
    import config as cfg
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    pack = _pack(app, pids, requested_species=TARGET)
    card = next(card for card in pack['cards'] if card['id'] == pid)
    assert card['evidence_status'] == 'ready' and card['rank'] is not None
    assert card['subject']['detection_id'] == target_id
    assert f'detection_id={target_id}' in card['focus_crop_url']
    # Once it qualifies for automatic selection, the same conflicting identity blocks it.
    db.conn.execute('UPDATE detections SET detector_confidence=.3 WHERE id=?', (weak_id,))
    db.commit()
    selected, selection = resolve_subject(db, pid, SubjectComparison(TARGET))
    assert selected is None and selection['selection'] == 'subject_identity_conflict'
    assert db.subjects.choice(pid)['detection_id'] == weak_id

def test_partial_selected_generation_stays_unranked_and_out_of_peer_scores(comparison_library, monkeypatch):
    import config as cfg
    import subject_ranking

    app, db, pids, _ = comparison_library
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    reference = _pack(app, pids[1:], requested_species=TARGET)
    cached_analysis = subject_ranking.cached_analysis

    def partial_analysis(reader, photo, detection, effective_cfg):
        key, analysis = cached_analysis(reader, photo, detection, effective_cfg)
        if photo["id"] == pids[0] and analysis:
            analysis = {**analysis, "features": {**analysis["features"], "subject_clip_low": None}}
        return key, analysis

    monkeypatch.setattr(subject_ranking, "cached_analysis", partial_analysis)
    pack = _pack(app, pids, requested_species=TARGET)
    unavailable = next(card for card in pack["cards"] if card["id"] == pids[0])
    assert unavailable["label"] == "REVIEW" and unavailable["rank"] is None
    assert unavailable["quality"] is None and unavailable["has_quality"] is False
    assert unavailable["evidence_status"] == "subject_analysis_missing"
    assert unavailable["analysis_reasons"] == ["missing_subject_clip_low"]
    assert pids[0] not in pack["suggested_reject_ids"] + pack["alternate_ids"]
    assert [(card["id"], card["quality"]) for card in pack["cards"] if card["rank"]] == [
        (card["id"], card["quality"]) for card in reference["cards"]]
    # A single complete subject still cannot satisfy comparison's two-subject minimum.
    too_few = _pack(app, pids[:2], requested_species=TARGET)
    assert too_few["scored"] is False and too_few["best_photo_id"] is None


@pytest.mark.parametrize("requested_species", [True, False])
def test_selected_subject_provisional_ranking_requires_review(comparison_library, requested_species):
    import config as cfg
    from keep_safety import KEEP_REVIEW_MESSAGE

    app, db, pids, detections = comparison_library
    overrides = {pid: detections[pid][0] for pid in pids}
    comparison = SubjectComparison(TARGET) if requested_species else SubjectComparison(subject_overrides=overrides)
    _analyze(db, pids, comparison, cfg.load())
    context = {"requested_species": TARGET} if requested_species else {
        "compare_subjects": True, "subject_overrides": overrides,
    }
    pack = _pack(app, pids, **context)
    assert pack["scored"] is True
    assert pack["ranked_candidate_id"] == pids[2]
    assert pack["ranking_status"] == "provisional" and pack["best_photo_id"] is None
    assert pack["ambiguity"]["needs_review"] is True
    assert pack["ambiguity"]["reasons"] == [{
        "code": "positive_keep_not_validated", "detail": KEEP_REVIEW_MESSAGE,
    }]


def test_one_photo_repair_returns_the_selected_generation(comparison_library, monkeypatch):
    from vireo.tests.wait import wait_for_job_via_client

    app, db, pids, ids = comparison_library
    pid = pids[0]
    did = ids[pid][0]
    client = app.test_client()
    scope = {"subject_overrides": {str(pid): did}}
    assert client.post("/api/photos/burst-evidence", json={"photo_ids": [], **scope}).status_code == 400
    launched = client.post(f"/api/photos/{pid}/subjects/analyze", json={"detection_id": did}).get_json()
    job = wait_for_job_via_client(client, launched["job_id"])
    assert job["progress"]["current"] == job["progress"]["total"] == 1
    outcome, = job["result"]["photos"]
    assert outcome["status"] == "analyzed"
    card, = _pack(app, [pid], **scope)["cards"]
    key = card["subject"]["analysis_key"]
    assert card["subject"]["detection_id"] == did and key == outcome["analysis_key"]
    assert card["evidence_status"] == "ready" and card["rank"] is None
    assert card["analysis"]["source"] == "original"
    saved = db.subjects.ranking_analysis(did, key)
    assert card["sharpness"] == saved["features"]["subject_tenengrad"]
    assert client.get(card["mask_url"]).data == saved["mask_png"]
    with Image.open(io.BytesIO(saved["mask_png"])) as mask:
        assert mask.getbbox() == (19, 19, 121, 140)
    monkeypatch.setattr("masking.generate_mask", lambda *a, **kw: pytest.fail("compatible mask recomputed"))
    cached = _pack(app, [pid], analyze=True, **scope)
    second = wait_for_job_via_client(client, cached["job_id"])
    assert second["result"]["photos"] == [{**outcome, "status": "cached"}]


def test_cached_subject_changed_during_readback_is_reported_failed(comparison_library, monkeypatch):
    import subject_analysis

    from vireo.tests.wait import wait_for_job_via_client

    app, db, pids, ids = comparison_library
    pid = pids[0]
    scope = {"compare_subjects": True}
    client = app.test_client()
    first = _pack(app, [pid], analyze=True, **scope)
    assert wait_for_job_via_client(client, first["job_id"])["result"]["analyzed"] == 1
    original = subject_analysis.analyze_detection

    def change_primary_after_cache_hit(*args, **kwargs):
        changed = original(*args, **kwargs)
        assert not changed
        db.subjects.set_choice(pid, ids[pid][0])
        db.commit()
        return changed

    monkeypatch.setattr(subject_analysis, "analyze_detection", change_primary_after_cache_hit)
    second = _pack(app, [pid], analyze=True, **scope)
    result = wait_for_job_via_client(client, second["job_id"])["result"]
    assert result["cached"] == result["analyzed"] == 0
    assert result["photos"][0]["status"] == "failed"
    assert "changed" in result["errors"][0]["error"]
    assert _pack(app, [pid], **scope)["cards"][0]["evidence_status"] == "subject_analysis_missing"


def test_review_excludes_only_exact_mask_and_retains_evidence_after_refinement(comparison_library):
    import config as cfg
    app, db, pids, ids = comparison_library
    pid = pids[0]
    client = app.test_client()
    headers = {"X-Vireo-Token": app.config["API_TOKEN"]}
    _analyze(db, pids, SubjectComparison(TARGET), cfg.load())
    before = next(c for c in _pack(app, pids, requested_species=TARGET)["cards"] if c["id"] == pid)
    original = client.get(before["mask_url"]).data
    binding = {"detection_id": ids[pid][0], "analysis_key": before["subject"]["analysis_key"],
               "mask_digest": before["mask_review"]["mask_digest"]}
    url = f"/api/v1/photos/{pid}/mask-review"
    assert before["mask_review"]["verdict"] == "unreviewed"
    for verdict in ("invalid", "valid", "invalid"):
        response = client.put(url, json={**binding, "verdict": verdict, "expected_revision": before["mask_review"]["revision"]}, headers=headers)
        assert response.status_code == 200, response.get_json()
        pack = _pack(app, pids, requested_species=TARGET)
        card = next(c for c in pack["cards"] if c["id"] == pid)
        assert card["evidence_status"] == "ready" and pack["coverage"]["with_quality"] == 3
        before = card
        assert card["mask_review"]["verdict"] == verdict
        assert (card["rank"] is None) == (verdict == "invalid")
        assert (pid in pack["focus_cohorts"]["detail"]["photo_ids"]) == (verdict == "valid")
        assert client.get(card["focus_crop_mask_url"]).status_code == 200
    assert client.put(url, json={**binding, "mask_digest": "stale", "verdict": "valid", "expected_revision": before["mask_review"]["revision"]}, headers=headers).status_code == 409

    token = client.get(f"/photos/{pid}/preview?view=subject&size=1920").headers["X-Vireo-Subject-Frame"]
    saved = client.put(f"/api/photos/{pid}/subjects/reviewer-box", json={
        "frame_token": token, "box": {"x": .10, "y": .2, "w": .15, "h": .5}}, headers=headers)
    assert saved.status_code == 200, saved.get_json()
    refined = saved.get_json()["primary_detection_id"]
    overrides = {pid: refined}
    _analyze(db, [pid], SubjectComparison(subject_overrides=overrides), cfg.load())
    after = _pack(app, [pid], subject_overrides=overrides)["cards"][0]
    assert after["mask_review"]["verdict"] == "unreviewed"
    assert after["flag"] == before["flag"] and after["rating"] == before["rating"]
    previous, = after["mask_review"]["history"]
    assert previous["verdict"] == "invalid" and previous["detection_id"] == binding["detection_id"]
    assert client.get(previous["url"]).data == original
    assert client.get(after["mask_url"]).data != original


def test_primary_measurements_shared_only_with_the_measured_animal(comparison_library, monkeypatch, tmp_path):
    import json
    from pathlib import Path

    from vireo.tests.wait import wait_for_job_via_client

    app, db, pids, ids = comparison_library
    client = app.test_client()
    for model_file in ("image_encoder.onnx", "mask_decoder.onnx"):
        (tmp_path / model_file).write_bytes(b"test generation")
    monkeypatch.setattr("masking._sam2_model_dir", lambda variant: str(tmp_path))
    monkeypatch.setattr("dino_embed.embed_batch", lambda images, **kw: np.zeros((len(images), 384), np.float32))
    launched = client.post("/api/jobs/extract-masks", json={}).get_json()
    job = wait_for_job_via_client(client, launched["job_id"])
    assert job["status"] == "completed", job
    default = {c["id"]: c for c in _pack(app, pids)["cards"]}
    selected = _pack(app, pids, compare_subjects=True)
    for card in selected["cards"]:
        pid = card["id"]
        assert card["evidence_status"] == "ready", card["evidence_reason"]
        assert card["evidence_owner"] == default[pid]["evidence_owner"]
        assert card["evidence_owner"]["detection_id"] == ids[pid][1]
        assert card["sharpness"] == default[pid]["sharpness"]
        assert card["eye_tenengrad"] is None
        assert client.get(card["mask_url"]).status_code == 200
        focus = client.get(card["focus_crop_url"])
        assert focus.status_code == 200, focus.get_json()
        assert focus.headers["X-Vireo-Analysis-Key"] == card["subject"]["analysis_key"]
    monkeypatch.setattr("masking.generate_mask", lambda *a, **kw: pytest.fail("compatible primary recomputed"))
    reused = _pack(app, pids, compare_subjects=True, analyze=True)
    assert wait_for_job_via_client(client, reused["job_id"])["result"]["cached"] == len(pids)
    assert db.conn.execute("SELECT COUNT(*) FROM subject_ranking_analysis").fetchone()[0] == 0

    target = _pack(app, pids, requested_species=TARGET)
    assert not target["scored"]
    assert all("another animal" in c["evidence_reason"] and c["sharpness"] is None for c in target["cards"])
    assert all(db.subjects.choice(pid)["detection_id"] == ids[pid][1] for pid in pids)
    pid = pids[0]
    row = db.masks_features.active_measurements([pid])[pid]
    proof = json.loads(row["comparison_inputs"])
    for replacement, status in [
        (None, "primary_unverified"),
        (json.dumps({**proof, "size": [80, 40]}), "scale_mismatch"),
        (json.dumps({**proof, "sam_generation": "old"}), "model_config_changed"),
    ]:
        db.conn.execute("UPDATE photo_masks SET comparison_inputs=? WHERE photo_id=?", (replacement, pid))
        db.commit()
        pending, = _pack(app, [pid], compare_subjects=True)["cards"]
        assert pending["comparison_evidence"]["status"] == status
        assert pending["sharpness"] is None
    db.conn.execute("UPDATE photo_masks SET comparison_inputs=? WHERE photo_id=?", (row["comparison_inputs"], pid))
    db.commit()
    photo = db.photos.get(pid)
    Path(db.folders.get(photo["folder_id"])["path"], photo["filename"]).touch()
    changed, = _pack(app, [pid], compare_subjects=True)["cards"]
    assert "original has changed" in changed["evidence_reason"]
    assert changed["sharpness"] is None
    original = next(c for c in selected["cards"] if c["id"] == pid)
    assert client.get(original["mask_url"]).status_code == 404


def test_head_inspection_uses_only_current_selected_subject_and_rendition(comparison_library, monkeypatch):
    import config as cfg
    import image_loader

    app, db, pids, ids = comparison_library
    pid = pids[0]
    monkeypatch.setattr('subject_analysis.measure_eye', lambda *args: {
        'eye_x': .2, 'eye_y': .5, 'eye_status': 'measured', 'eye_tenengrad': 22,
        'head_landmarks': {'bill': [.1, .5]}, 'eye_measurement_box': [.18, .48, .04, .04],
    })
    _analyze(db, [pid], SubjectComparison(TARGET), cfg.load())
    client = app.test_client()
    url = f'/photos/{pid}/focus-crop?basis=head&size=128&detection_id={ids[pid][0]}'
    result = client.get(url)
    assert result.status_code == 200, result.get_json()
    assert result.headers['X-Vireo-Focus-Basis'] == 'head'
    assert result.headers['X-Vireo-Focus-Center'] == '0.1500,0.5000'
    eye = client.get(url + '&anchor=eye')
    assert eye.headers['X-Vireo-Focus-Center'] == '0.2000,0.5000'
    assert eye.headers['X-Vireo-Focus-Eye-Detail'] == '22'
    assert eye.headers['X-Vireo-Focus-Eye-Box'] == '0.18,0.48,0.04,0.04'
    assert result.headers['X-Vireo-Detection-Id'] == str(ids[pid][0])
    assert Image.open(io.BytesIO(result.data)).size == (128, 128)
    pinned = url.replace('basis=head&', '') + '&analysis_key=' + result.headers['X-Vireo-Analysis-Key']
    assert client.get(pinned).headers['X-Vireo-Focus-Basis'] == 'head'
    assert client.get(url + '&analysis_key=stale').status_code == 404
    other = client.get(f'/photos/{pid}/focus-crop?basis=head&detection_id={ids[pid][1]}')
    assert other.headers['X-Vireo-Focus-Basis'] == 'subject'
    assert other.headers['X-Vireo-Focus-Eye-Status'] == 'unbound'
    monkeypatch.setattr(image_loader, 'load_image', lambda *args, **kw: Image.new('RGB', (320, 160)))
    mismatch = client.get(url)
    assert mismatch.status_code == 404 and 'rendition' in mismatch.get_json()['error']


@pytest.mark.parametrize("network", [False, True])
def test_verified_move_reuses_the_exact_selected_animal(comparison_library, tmp_path, monkeypatch, network):
    import shutil

    import move
    from subject_analysis import analyze_selected_subject
    from subject_ranking import source_path

    app, db, ids, detections = comparison_library
    pid = ids[0]
    photo = db.photos.get(pid)
    source = tmp_path / "before"
    source.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(source), name="before")
    shutil.move(source_path(db, photo), source / photo["filename"])
    with db.transaction():
        db.moves_merge.batch_update_photo_folder([pid], fid)
    photo = db.photos.get(pid)
    path = source_path(db, photo)
    from image_loader import RAW_DECODE_ALIGNED, load_image
    with load_image(path, raw_decode=RAW_DECODE_ALIGNED) as image, db.transaction():
        db.conn.execute("UPDATE detections SET frame_id=? WHERE photo_id=?", (image.info["vireo_subject_frame_id"], pid))
    comparison = SubjectComparison(subject_overrides={pid: detections[pid][0]})
    import config as cfg
    effective = db.get_effective_config(cfg.load())
    first = analyze_selected_subject(db, photo, comparison, effective, lambda: None)
    assert first["status"] == "analyzed"
    # Production only trusts a local root device, so pin which side is local.
    local_source = os.path.normcase(os.path.realpath(source))
    monkeypatch.setattr("move.analysis._local", lambda path, roots: not network or (
        os.path.normcase(os.path.realpath(path)) == local_source))
    result = move.move_folder(db=db, folder_id=fid, destination=str(archive))
    assert result["analysis_moves"]["pending" if network else "bound"] == 1
    monkeypatch.setattr("masking.generate_mask", lambda *a, **k: pytest.fail("Repeated inference"))
    current = db.photos.get(pid)
    second = analyze_selected_subject(db, current, comparison, effective, lambda: None)
    assert second == {**first, "status": "cached"}
    assert second["detection_id"] == detections[pid][0]
    if network:
        from vireo.tests.wait import wait_for_job_via_client
        context = {"subject_overrides": {str(pid): detections[pid][0]}}
        assert _pack(app, [pid], **context)["verification"]["photos"] == 1
        started = _pack(app, [pid], analyze=True, **context)
        client = app.test_client()
        report = wait_for_job_via_client(client, started["job_id"])["result"]
        assert report["verification"]["reads"] == 1 and report["cached"] == 1
        card = report["verified_comparison"]["cards"][0]
        assert card["subject"]["analysis_key"] == first["analysis_key"]
        assert client.get(card["mask_url"]).status_code == 200
        assert client.get(card["focus_crop_mask_url"]).status_code == 200


@pytest.mark.parametrize("changed", [False, True])
def test_repair_rechecks_choice_after_inference(comparison_library, monkeypatch, changed):
    import classify_job.detection as detector
    from analysis_moves import failure_details
    from detection_id import AutomaticFrameError
    from frame_repair import Repair, revisions
    from masking import require_original_reviewer_frame
    from subject_ranking import source_path

    _, db, ids, detections = comparison_library
    pid = ids[0]
    photo = db.photos.get(pid)
    with db.transaction():
        db.conn.execute("UPDATE detections SET frame_id=? WHERE photo_id=?", ("a" * 64, pid))
    path = source_path(db, photo)
    with pytest.raises(AutomaticFrameError) as error:
        require_original_reviewer_frame(path, "detector-frame-v1:" + "a" * 64 + ":legacy",
                                        detector_model="megadetector-v6")
    details = failure_details(error.value)
    assert details["reason"] == "automatic_frame_failure"
    guard = Repair(revisions(db, [pid]), {str(pid): details["source_generation"]})
    folders = {photo["folder_id"]: db.folders.get(photo["folder_id"])["path"]}
    run = detector._DetectBatchRun([photo], folders, {}, True, db, .1, set(), {})
    run.repair = guard

    def infer(*args, **kwargs):
        if changed:
            db.subjects.set_choice(pid, detections[pid][0])
            db.commit()
        return []

    monkeypatch.setattr(detector, "detect_animals", infer)
    guard.detect(run, photo)
    if changed:
        assert guard.skipped == {str(pid): "review_or_subject_changed"}
        assert len(db.model_runs.reviewed_predictions([pid])) == 2
    else:
        assert guard.detected == {pid}
        assert not db.model_runs.reviewed_predictions([pid])


def test_saved_measurement_preview_reuses_current_generations_without_editing(comparison_library):
    import config as cfg
    from services.saved_comparison import preview
    app, db, ids, detections = comparison_library
    _analyze(db, ids, SubjectComparison(TARGET), cfg.load())
    group = dict(photo_ids=ids, grouped=True, partial=False, offline_ids=[])
    frames = [dict(id=pid, has_quality=i > 0) for i, pid in enumerate(ids)]
    # Temporary scoring tables may change. The catalog must remain byte-identical.
    before = db.conn.serialize()
    result = preview(db, group, frames, {})
    assert result["complete"] and result["eligible"] == 3 and result["baseline"] == 2, result
    assert db.conn.serialize() == before
    assert all(f["saved"] and "mask_digest=" in f["focus_crop_mask_url"] for f in result["frames"])
    assert all(app.test_client().get(f["focus_crop_mask_url"]).status_code == 200 for f in result["frames"])
    for change in (dict(grouped=False), dict(partial=True), dict(offline_ids=ids[:1])):
        with pytest.raises(ValueError):
            preview(db, {**group, **change}, frames, {})
    with pytest.raises(ValueError):
        preview(db, group, frames, {ids[0]: detections[ids[1]][0]})
    _analyze(db, ids[:1], SubjectComparison(OTHER), cfg.load())
    assert preview(db, group, frames, {})["undecided"] == ids[:1]
    assert preview(db, group, frames, {ids[0]: detections[ids[0]][0]})["complete"]
    from subject_ranking import source_path
    Image.new("RGB", (320, 160)).save(source_path(db, db.photos.get(ids[1])))
    stale = preview(db, group, frames, {ids[0]: detections[ids[0]][0]})
    assert not stale["complete"] and stale["leader"] is None and stale["eligible"] == 2
