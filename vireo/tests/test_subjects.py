import numpy as np
import pytest
from PIL import Image
from reviewer_helpers import confirmed_reviewer_box, original_frame_detections
from services import detection_store, photo_ingest, stage_counts, subject_masks, workspace_folders
from subjects import analyze_photo, payload, select_primary, visible_payload


@pytest.fixture
def subject_photo(db, tmp_path):
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Subjects")
    path = tmp_path / "pair.jpg"
    pixels = np.full((160, 320, 3), 90, dtype=np.uint8)
    # A sharp, lower-confidence animal on the right; blurry animal on left.
    pixels[:, 160:] = np.where((np.indices((160, 160)).sum(axis=0) // 4 % 2)[..., None], 160, 60)
    Image.fromarray(pixels).save(path)
    photo_id = photo_ingest.add_photo(db, folder_id=folder, filename=path.name, extension=".jpg", file_size=path.stat().st_size, file_mtime=1)
    ids = detection_store.write_detection_batch(db, photo_id, "megadetector-v6", original_frame_detections(path, [
        {"box": {"x": .05, "y": .1, "w": .35, "h": .8}, "confidence": .95, "category": "animal"},
        {"box": {"x": .6, "y": .1, "w": .35, "h": .8}, "confidence": .7, "category": "animal"},
        {"box": {"x": 0, "y": 0, "w": 1, "h": 1}, "confidence": .05, "category": "animal"},
        {"box": {"x": 0, "y": 0, "w": 1, "h": 1}, "confidence": .99, "category": "person"},
    ]))
    # The sharp animal's crop matches its species label better than the
    # blurry one's, which is what makes it the primary subject.
    _match_score(db, ids[0], 0.40)
    _match_score(db, ids[1], 0.55)
    return photo_id, ids, path


def _match_score(db, detection_id, score, background=0.10):
    db.conn.execute(
        "INSERT INTO classifier_match_scores (detection_id, classifier_model, labels_fingerprint, "
        "max_match_score, background_score, score_kind) VALUES (?, 'BioCLIP-2.5', 'fp', ?, ?, 'cosine')",
        (detection_id, score, background),
    )
    db.commit()


def test_analyzes_every_retained_subject_and_selects_best_label_match(db, subject_photo):
    photo_id, ids, path = subject_photo
    assert analyze_photo(db, photo_id, path) == 2
    result = payload(db, photo_id)
    assert len(result["subjects"]) == 2
    assert result["primary_detection_id"] == ids[1]
    assert detection_store.get_detections(db, photo_id)[0]["id"] == ids[1]
    assert detection_store.get_detections_for_photos(db, [photo_id])[photo_id][0]["id"] == ids[1]
    for subject in result["subjects"]:
        analysis = subject["analysis"]
        assert 0 <= analysis["quality_score"] <= 1
        assert -2 <= analysis["exposure_ev"] <= 2
        assert analysis["crop"]["w"] > 0
    assert analyze_photo(db, photo_id, path) == 0


def test_manual_choice_survives_reprocessing_and_preserves_edits(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    recipe = db.set_photo_edit_recipe(photo_id, {"crop": {"x": .2, "y": .2, "w": .5, "h": .5}, "adjustments": {"exposure": 1.1}})
    db.commit()
    select_primary(db, photo_id, ids[0])
    analyze_photo(db, photo_id, path, force=True)
    assert payload(db, photo_id)["primary_detection_id"] == ids[0]
    assert db.get_photo_edit_recipe(photo_id) == recipe
    select_primary(db, photo_id, None)
    assert payload(db, photo_id)["primary_detection_id"] == ids[1]
    assert db.get_photo_edit_recipe(photo_id) == recipe


def test_selection_rejects_hidden_nonanimal_and_foreign_detections(db, subject_photo):
    photo_id, ids, path = subject_photo
    for value in [ids[2], ids[3], True, str(ids[0]), -1]:
        with pytest.raises(ValueError):
            select_primary(db, photo_id, value)
    assert payload(db, photo_id)["selection"] == "automatic"


def test_analysis_invalidated_by_source_change(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    Image.new("RGB", (320, 160), (240, 240, 240)).save(path)
    with pytest.raises(ValueError, match="frame changed"):
        analyze_photo(db, photo_id, path)
    rows = detection_store.get_detections(db, photo_id, min_conf=0)
    detection_store.write_detection_batch(db, photo_id, "megadetector-v6", original_frame_detections(path, [
        {"box": {k: row["box_" + k] for k in "xywh"}, "confidence": row["detector_confidence"], "category": row["category"]}
        for row in rows]))
    assert analyze_photo(db, photo_id, path) == 2
    assert all(s["analysis"]["exposure_ev"] < 0 for s in payload(db, photo_id)["subjects"])


def test_switch_clears_other_subjects_features(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    db.conn.execute("UPDATE photos SET mask_path='old.png', eye_x=.7, dino_subject_embedding=X'01' WHERE id=?", (photo_id,))
    select_primary(db, photo_id, ids[0])
    photo = db.conn.execute("SELECT * FROM photos WHERE id=?", (photo_id,)).fetchone()
    assert photo["mask_path"] is None
    assert photo["eye_x"] is None
    assert photo["dino_subject_embedding"] is None


def test_choice_remembered_when_detection_temporarily_disappears(db, subject_photo):
    photo_id, ids, path = subject_photo
    select_primary(db, photo_id, ids[0])
    original = dict(detection_store.get_detections(db, photo_id)[0])
    db.detections.clear(photo_id)
    db.commit()
    assert payload(db, photo_id)["choice_unavailable"]
    detection_store.write_detection_batch(db, photo_id, original["detector_model"], [{
        "box": {k: original["box_" + k] for k in "xywh"}, "confidence": .95, "category": "animal"}])
    assert payload(db, photo_id)["primary_detection_id"] == ids[0]
    assert not payload(db, photo_id)["choice_unavailable"]


def test_subject_api_workspace_and_validation(app_and_db):
    app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    ids = detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [{"box": {"x": .1, "y": .2, "w": .3, "h": .4}, "confidence": .9, "category": "animal"}])
    client = app.test_client()
    assert client.get(f"/api/photos/{photo_id}/subjects").get_json()["primary_detection_id"] == ids[0]
    response = client.put(f"/api/photos/{photo_id}/primary-subject", json={"detection_id": ids[0]})
    assert response.status_code == 200
    assert response.get_json()["selection"] == "manual"
    assert client.put(f"/api/photos/{photo_id}/primary-subject", json={}).status_code == 400
    assert client.put(f"/api/photos/{photo_id}/primary-subject", json={"detection_id": True}).status_code == 400
    assert client.get("/api/photos/999999/subjects").status_code == 404


def test_stale_masks_follow_selected_subject(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    det = detection_store.get_detections(db, photo_id)[0]
    db.conn.execute("""INSERT INTO photo_masks(photo_id,variant,path,created_at,detector_model,prompt_x,prompt_y,prompt_w,prompt_h)
        VALUES (?,'test','mask.png',1,?,?,?,?,?)""", (photo_id,det["detector_model"],*(det["box_" + k] for k in "xywh")))
    assert db.masks_features.find_stale() == []
    select_primary(db, photo_id, ids[0])
    assert len(db.masks_features.find_stale()) == 1
    assert stage_counts.count_extract_stale(db, "test") == 0


def test_unanalyzed_choice_does_not_inherit_previous_subject_score(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    db.conn.execute("DELETE FROM detection_subjects WHERE detection_id=?", (ids[0],))
    select_primary(db, photo_id, ids[0])
    photo = db.conn.execute("SELECT quality_score, subject_size FROM photos WHERE id=?", (photo_id,)).fetchone()
    assert photo['quality_score'] is None
    assert photo['subject_size'] is None


def test_offline_source_does_not_poison_analysis_cache(db, subject_photo):
    photo_id, ids, path = subject_photo
    path.unlink()
    with pytest.raises(ValueError, match='reconnect the original'):
        analyze_photo(db, photo_id, path)
    assert all(s['analysis'] is None for s in payload(db, photo_id)['subjects'])


def test_cancelled_analysis_publishes_nothing(db, subject_photo):
    photo_id, ids, path = subject_photo
    from web.background_jobs import JobCancelled

    def cancel():
        raise JobCancelled('Cancelled')

    with pytest.raises(JobCancelled):
        analyze_photo(db, photo_id, path, checkpoint=cancel)
    assert all(s['analysis'] is None for s in payload(db, photo_id)['subjects'])


def test_purging_old_detection_projects_remaining_primary(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    select_primary(db, photo_id, ids[1])
    detection_store.delete_detections_by_ids(db, [ids[1]])
    result = payload(db, photo_id)
    assert result['primary_detection_id'] == ids[0]
    assert result['choice_unavailable']
    score = db.conn.execute('SELECT quality_score FROM photos WHERE id=?', (photo_id,)).fetchone()[0]
    assert score == result['subjects'][0]['analysis']['quality_score']


def test_subject_routes_do_not_expose_other_workspaces(app_and_db):
    app, db = app_and_db
    photo_id = db.photos.list_page()[0]['id']
    client = app.test_client()
    other = db.create_workspace('Empty workspace')
    db.commit()
    response = client.post(f'/api/workspaces/{other}/activate')
    assert response.status_code == 200
    assert client.get(f'/api/photos/{photo_id}/subjects').status_code == 404
    assert client.put(f'/api/photos/{photo_id}/primary-subject', json={'detection_id': None}).status_code == 404
    assert client.post(f'/api/photos/{photo_id}/subjects/analyze').status_code == 404


def test_predictions_stay_attached_to_each_subject_and_respect_review(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    db.predictions.add(ids[0], 'American Robin', .9, 'bioclip', labels_fingerprint='old')
    db.predictions.add(ids[0], 'House Finch', .85, 'bioclip', labels_fingerprint='current')
    db.predictions.add(ids[1], 'Blue Jay', .95, 'bioclip', status='rejected')
    db.predictions.add(ids[1], 'Steller’s Jay', .8, 'bioclip')
    db.commit()
    result = payload(db, photo_id)
    by_id = {s['id']: s for s in result['subjects']}
    assert [p['species'] for p in by_id[ids[0]]['predictions']] == ['House Finch']
    assert [p['species'] for p in by_id[ids[1]]['predictions']] == ["Steller's Jay"]
    select_primary(db, photo_id, ids[0])
    assert payload(db, photo_id)['subjects'][0]['predictions'][0]['species'] == 'House Finch'


def test_cannot_reactivate_mask_from_previous_primary(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    det = detection_store.get_detections(db, photo_id)[0]
    db.conn.execute("""INSERT INTO photo_masks(photo_id,variant,path,created_at,detector_model,prompt_x,prompt_y,prompt_w,prompt_h)
        VALUES (?,'test','mask.png',1,?,?,?,?,?)""", (photo_id, det['detector_model'], *(det['box_' + k] for k in 'xywh')))
    subject_masks.set_active_mask_variant(db, photo_id, 'test')
    db.commit()
    select_primary(db, photo_id, ids[0])
    with pytest.raises(ValueError, match='another subject'):
        subject_masks.set_active_mask_variant(db, photo_id, 'test')
        db.commit()


def test_activate_mask_survives_floor_change_without_state_sync(db, subject_photo):
    """The guard checks the current effective primary, not the cached
    ``photo_subject_state``: a workspace-level ``detector_confidence``
    raise (or a peer workspace running with a different floor) can flip
    the primary before subject analysis or selection has a chance to
    refresh the cache. Both mask-extraction paths resolve the primary
    using the current floor, so the freshly written mask must be
    activatable even while the cached state still names the previous
    subject.
    """
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    # Initial primary is ids[1] (sharp/higher-quality subject). Insert a
    # mask matching it and activate; photo_subject_state now names ids[1].
    det_hi = next(d for d in detection_store.get_detections(db, photo_id) if d['id'] == ids[1])
    db.conn.execute(
        "INSERT INTO photo_masks(photo_id,variant,path,created_at,"
        "detector_model,prompt_x,prompt_y,prompt_w,prompt_h) "
        "VALUES (?,'test','mask.png',1,?,?,?,?,?)",
        (photo_id, det_hi['detector_model'],
         *(det_hi['box_' + k] for k in 'xywh')),
    )
    subject_masks.set_active_mask_variant(db, photo_id, 'test')
    db.commit()
    # Raise the workspace's detector_confidence above ids[1]'s 0.7 so the
    # current effective primary flips to ids[0] (0.95) WITHOUT syncing
    # photo_subject_state, which still names ids[1].
    db.catalog_settings.update(db._ws_id(), config_overrides={'detector_confidence': 0.8})
    db.commit()
    det_lo = next(d for d in detection_store.get_detections(db, photo_id, min_conf=0.8)
                  if d['id'] == ids[0])
    # A re-extraction under the new floor would rewrite the mask row with
    # the new primary's prompt; activating that mask must not raise even
    # though the cached state still points at the previous subject.
    db.masks_features.upsert_mask(
        photo_id=photo_id, variant='test', path='mask.png',
        detector_model=det_lo['detector_model'],
        prompt=(det_lo['box_x'], det_lo['box_y'], det_lo['box_w'], det_lo['box_h']),
    )
    subject_masks.set_active_mask_variant(db, photo_id, 'test')
    db.commit()


def test_eye_predictions_use_primary_even_when_other_detection_is_more_confident(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    for index, detection_id in enumerate(ids[:2]):
        db.predictions.add(detection_id, f'Bird {index}', .9, 'bioclip',
                          taxonomy={'class': 'Aves', 'scientific_name': 'Test bird'})
        db.commit()
    # A production photo has ``mask_path`` set only through
    # ``set_active_mask_variant``, which requires a matching photo_masks
    # row for the current primary. The stale-mask predicate now insists
    # on the same invariant.
    primary_det = next(d for d in detection_store.get_detections(db, photo_id)
                       if d['category'] == 'animal'
                       and d['detector_model'] != 'full-image')
    db.conn.execute(
        "INSERT INTO photo_masks(photo_id,variant,path,created_at,"
        "detector_model,prompt_x,prompt_y,prompt_w,prompt_h) "
        "VALUES (?,'test','mask.png',1,?,?,?,?,?)",
        (photo_id, primary_det['detector_model'],
         *(primary_det['box_' + k] for k in 'xywh')),
    )
    subject_masks.set_active_mask_variant(db, photo_id, 'test')
    db.commit()
    rows = subject_masks.list_photos_for_eye_keypoint_stage(db, [photo_id])
    assert len(rows) == 1
    assert rows[0]['box_x'] == .6


def test_eye_stage_survives_floor_change_without_state_sync(db, subject_photo):
    """The eye-stage predicate resolves the primary against the current
    ``detector_confidence`` floor, not the cached ``photo_subject_state``.
    A workspace raising the floor above the stored subject — or a peer
    workspace sharing the photo writing that state at a different floor —
    would otherwise exclude every detection: the stored subject fails
    the confidence join and the current above-floor primary fails the
    state-ID check. Both mask-extraction paths already re-resolve the
    primary at the current floor, so the eye stage must too or it would
    never compute eye focus for the new primary until analysis or
    selection refreshed the cache. A stale mask (belonging to the
    previous primary) still excludes the photo — the Process pipeline
    regenerates masks first, and the standalone eye stage must wait
    until that regeneration lands so it doesn't stamp an eye result
    against a wrong-subject mask.
    """
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    for detection_id in ids[:2]:
        db.predictions.add(detection_id, 'Test', .9, 'bioclip',
                          taxonomy={'class': 'Aves', 'scientific_name': 'Test bird'})
        db.commit()
    det_hi = next(d for d in detection_store.get_detections(db, photo_id) if d['id'] == ids[1])
    db.conn.execute(
        "INSERT INTO photo_masks(photo_id,variant,path,created_at,"
        "detector_model,prompt_x,prompt_y,prompt_w,prompt_h) "
        "VALUES (?,'test','mask.png',1,?,?,?,?,?)",
        (photo_id, det_hi['detector_model'],
         *(det_hi['box_' + k] for k in 'xywh')),
    )
    subject_masks.set_active_mask_variant(db, photo_id, 'test')
    db.commit()
    # Baseline: cached state names ids[1] (initial primary at floor 0.2);
    # eye stage surfaces the photo on ids[1]'s box.
    baseline = subject_masks.list_photos_for_eye_keypoint_stage(db, [photo_id])
    assert len(baseline) == 1 and baseline[0]['box_x'] == .6
    # Raise the workspace's floor above ids[1]'s 0.7. ids[0] (0.95) is
    # now the effective primary, but photo_subject_state still names
    # ids[1] — which now falls below the confidence join. Under the old
    # predicate every detection would be excluded; under the fix, ids[0]
    # surfaces once the mask has been regenerated for it.
    db.catalog_settings.update(db._ws_id(), config_overrides={'detector_confidence': 0.8})
    db.commit()
    # Before regeneration the cached mask still points at ids[1]'s
    # prompt, so the stale-mask predicate excludes the photo — the eye
    # stage will not run keypoint inference against a wrong-subject
    # mask.
    assert subject_masks.list_photos_for_eye_keypoint_stage(db, [photo_id]) == []
    # Regenerate the mask against the new primary (as extract_masks_stage
    # would). photo_subject_state is intentionally not touched — the eye
    # stage must resolve the primary at the current floor.
    det_lo = next(d for d in detection_store.get_detections(db, photo_id, min_conf=0.8)
                  if d['id'] == ids[0])
    db.masks_features.upsert_mask(
        photo_id=photo_id, variant='test', path='mask.png',
        detector_model=det_lo['detector_model'],
        prompt=(det_lo['box_x'], det_lo['box_y'], det_lo['box_w'], det_lo['box_h']),
    )
    subject_masks.set_active_mask_variant(db, photo_id, 'test')
    db.commit()
    rows = subject_masks.list_photos_for_eye_keypoint_stage(db, [photo_id])
    assert len(rows) == 1
    assert rows[0]['box_x'] == .05


def test_empty_redetection_clears_previous_subject_quality(db, subject_photo):
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    db.detections.clear(photo_id)
    db.commit()
    assert analyze_photo(db, photo_id, path) == 0
    assert db.conn.execute('SELECT quality_score FROM photos WHERE id=?', (photo_id,)).fetchone()[0] is None


@pytest.mark.parametrize("cancel_during_detection", [False, True])
@pytest.mark.parametrize("replacement", [False, True])
def test_reclassify_cancellation_clears_previous_subject(db, subject_photo, monkeypatch,
                                                       cancel_during_detection, replacement):
    from types import SimpleNamespace

    import classify_job
    from resource_ledger import ResourceWaitCancelled

    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    db.conn.execute("UPDATE photos SET mask_path='old.png', eye_x=.7, dino_subject_embedding=X'01' WHERE id=?", (photo_id,))
    db.conn.commit()
    # Standalone Classify clears immediately before entering _detect_batch.
    db.detections.clear(photo_id)
    db.commit()

    def detect(_path):
        if cancel_during_detection:
            raise ResourceWaitCancelled("Stopped")
        return ([{"box": {"x": .1, "y": .1, "w": .2, "h": .2},
                  "confidence": .9, "category": "animal"}] if replacement else [])

    monkeypatch.setattr(classify_job.detection, "detect_animals", detect)
    monkeypatch.setattr(classify_job.detection, "get_primary_detection", lambda detections: None)
    monkeypatch.setattr("subjects.analyze_image", lambda *args: pytest.fail("Stop must not start analysis"))
    runner = SimpleNamespace(is_cancelled=lambda _: True)
    photo = dict(db.conn.execute("SELECT * FROM photos WHERE id=?", (photo_id,)).fetchone())
    with pytest.raises(ResourceWaitCancelled):
        classify_job._detect_batch([photo], {photo["folder_id"]: str(path.parent)},
                                   runner, {"id": 1}, True, db, det_conf_threshold=.2)
    state = db.conn.execute("SELECT detection_id FROM photo_subject_state WHERE photo_id=?", (photo_id,)).fetchone()
    if replacement and not cancel_during_detection:
        assert state["detection_id"] == detection_store.get_detections(db, photo_id)[0]["id"]
    else:
        assert state is None
    row = db.conn.execute("SELECT * FROM photos WHERE id=?", (photo_id,)).fetchone()
    for column in ("mask_path", "eye_x", "eye_kp_fingerprint", "dino_subject_embedding", "quality_score"):
        assert row[column] is None


@pytest.mark.parametrize("manual", [False, True])
def test_live_misses_preview_uses_primary_and_keeps_maximum_confidence(db, subject_photo, manual):
    from misses import _attach_primary_detections

    photo_id, ids, path = subject_photo
    if manual:
        select_primary(db, photo_id, ids[1])
    else:
        analyze_photo(db, photo_id, path)
    rows = [{"id": photo_id}]
    _attach_primary_detections(db, rows, .2)
    assert rows[0]["detection_conf"] == .7
    assert rows[0]["raw_detection_conf"] == .95
    import json
    assert json.loads(rows[0]["detection_box"])["x"] == .6
    _attach_primary_detections(db, rows, .8)
    assert rows[0]["detection_conf"] == .95
    _attach_primary_detections(db, rows, .99)
    assert rows[0]["detection_box"] is None
    assert rows[0]["raw_detection_conf"] == .95


@pytest.mark.parametrize("empty, known_run", [(False, False), (False, True), (True, True)])
def test_detectorless_cached_run_clears_ineligible_primary(db, subject_photo, monkeypatch, empty, known_run):
    import classify_job

    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    db.conn.execute("UPDATE photos SET mask_path='old.png', eye_x=.7, dino_subject_embedding=X'01' WHERE id=?", (photo_id,))
    if empty:
        db.detections.clear(photo_id)
        db.commit()
        detection_store.write_detection_batch(db, photo_id, "megadetector-v6", [])
    else:
        db.conn.execute("UPDATE detections SET detector_confidence=.1 WHERE photo_id=?", (photo_id,))
    db.conn.commit()
    path.unlink()  # Cleanup requires no source read or detector module.
    monkeypatch.setattr(classify_job.detection, "detect_animals", None)
    photo = dict(db.conn.execute("SELECT * FROM photos WHERE id=?", (photo_id,)).fetchone())
    classify_job._detect_batch([photo], {photo["folder_id"]: str(path.parent)},
        None, {"id": 1}, False, db, det_conf_threshold=.2,
        already_detected_ids=db.model_runs.get_detector_run_photo_ids("megadetector-v6") if known_run else set())
    row = db.conn.execute("SELECT * FROM photos WHERE id=?", (photo_id,)).fetchone()
    for column in ("mask_path", "eye_x", "dino_subject_embedding", "quality_score"):
        assert row[column] is None
    assert db.conn.execute("SELECT 1 FROM photo_subject_state WHERE photo_id=?", (photo_id,)).fetchone() is None


def test_reviewer_region_keeps_fallback_separate_and_retries_only_that_box(db, subject_photo):
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    fallback = detection_store.write_detection_batch(db, photo_id, 'full-image', [
        {'box': dict(x=0, y=0, w=1, h=1), 'confidence': 1, 'category': 'animal'}])[0]
    db.predictions.add(fallback, 'Unlocalized guess', .9, 'bioclip')
    db.commit()
    old = dict(db.subjects.analysis(ids[1]))
    chosen = select_reviewer_box(db, photo_id, dict(x=.1, y=.2, w=.1, h=.2))
    result = payload(db, photo_id)
    assert result['primary_detection_id'] == chosen
    assert result['subjects'][0]['evidence_basis'] == 'reviewer_box'
    assert result['subjects'][0]['predictions'] == []
    assert result['subjects'][0]['analysis'] is None
    assert result['full_image_predictions'][0]['species'] == 'Unlocalized guess'
    photo = db.photos.get(photo_id)
    assert photo['quality_score'] is None
    assert photo['subject_sharpness'] is None
    assert photo['eye_x'] is None
    assert analyze_photo(db, photo_id, path, detection_id=chosen, force=True) == 1
    assert dict(db.subjects.analysis(ids[1])) == old
    assert payload(db, photo_id)['subjects'][0]['analysis']['basis'] == 'detection_box'
    # The explicit region survives a fresh, empty detector batch.
    detection_store.write_detection_batch(db, photo_id, 'megadetector-v6', [])
    assert payload(db, photo_id)['primary_detection_id'] == chosen


@pytest.mark.parametrize('box', [None, {}, dict(x=True, y=0, w=.1, h=.1),
    dict(x=0, y=0, w=float('nan'), h=.1), dict(x=.9, y=0, w=.2, h=.1),
    dict(x=0, y=0, w=0, h=.1), dict(x=-.1, y=0, w=.2, h=.1),
    dict(x=10**400, y=0, w=.1, h=.1), dict(x=0, y=0, w=-(10**400), h=.1)])
def test_invalid_reviewer_box_preserves_previous_analysis(db, subject_photo, box):
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    before = payload(db, photo_id)
    with pytest.raises(ValueError):
        select_reviewer_box(db, photo_id, box)
    assert payload(db, photo_id) == before


@pytest.mark.parametrize('scoped', [False, True])
@pytest.mark.parametrize('replacement_x', [.7, .10001])
def test_replaced_reviewer_box_rejects_inflight_analysis(db, subject_photo, monkeypatch, replacement_x, scoped):
    import subjects
    photo_id, ids, path = subject_photo
    chosen = confirmed_reviewer_box(db, photo_id, dict(x=.1, y=.1, w=.1, h=.1))
    original = subjects.analyze_image
    def replace(image, detections):
        results = original(image, detections)
        replacement = confirmed_reviewer_box(db, photo_id, dict(x=replacement_x, y=.1, w=.1, h=.1), edit=chosen)
        if replacement_x == .10001:
            assert replacement == chosen
        return results
    monkeypatch.setattr(subjects, 'analyze_image', replace)
    if scoped:
        with pytest.raises(ValueError, match='changed during analysis'):
            analyze_photo(db, photo_id, path, detection_id=chosen)
    else:
        assert analyze_photo(db, photo_id, path) == 2
        assert all(s['analysis'] is not None for s in payload(db, photo_id)['subjects'][1:])
    assert payload(db, photo_id)['subjects'][0]['analysis'] is None
    assert db.photos.get(photo_id)['quality_score'] is None

    monkeypatch.setattr(subjects, 'analyze_image', original)
    current_id = payload(db, photo_id)['primary_detection_id']
    assert analyze_photo(db, photo_id, path, detection_id=current_id) == 1
    assert payload(db, photo_id)['subjects'][0]['analysis'] is not None
    assert db.photos.get(photo_id)['quality_score'] is not None


def test_reviewer_box_api_validates_scope_and_subject(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    client = app.test_client()
    url = f'/api/photos/{pid}/subjects/reviewer-box'
    assert client.put(url, json={'box': dict(x=0, y=0, w=2, h=1)}).status_code == 400
    for coordinate in 'xywh':
        for huge in [10**400, -(10**400)]:
            box = dict(x=.1, y=.1, w=.1, h=.1)
            box[coordinate] = huge
            assert client.put(url, json={'box': box}).status_code == 400
    result = client.put(url, json={'box': dict(x=.1, y=.1, w=.1, h=.1)})
    assert result.status_code == 200
    assert result.get_json()['subjects'][0]['evidence_basis'] == 'reviewer_box'
    assert client.post(f'/api/photos/{pid}/subjects/analyze', json={'detection_id': True}).status_code == 400
    other = db.create_workspace('Hidden photo')
    db.commit()
    client.post(f'/api/workspaces/{other}/activate')
    assert client.put(url, json={'box': dict(x=.1, y=.1, w=.1, h=.1)}).status_code == 404


@pytest.mark.parametrize('coordinate_delta', [0, .00001])
@pytest.mark.parametrize('source_changed', [False, True])
def test_resaving_reviewer_box_invalidates_only_its_cached_measurements(
        db, subject_photo, coordinate_delta, source_changed):
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    photo_id, ids, path = subject_photo
    analyze_photo(db, photo_id, path)
    sibling = dict(db.subjects.analysis(ids[0]))
    box = dict(x=.1, y=.2, w=.1, h=.2)
    chosen = select_reviewer_box(db, photo_id, box)
    assert analyze_photo(db, photo_id, path, detection_id=chosen) == 1
    old_source_key = db.subjects.analysis(chosen)['source_key']
    db.predictions.add(chosen, 'Ruby-crowned Kinglet', .9, 'bioclip', status='accepted')
    recipe = db.set_photo_edit_recipe(photo_id, {'adjustments': {'exposure': .5}})
    db.commit()
    predictions = payload(db, photo_id)['subjects'][0]['predictions']
    if source_changed:
        Image.new('RGB', (320, 160), (240, 240, 240)).save(path)
    # Even a subpixel edit changes the inputs to the analysis.
    box['x'] += coordinate_delta
    assert select_reviewer_box(db, photo_id, box, edit=chosen) == chosen
    if not coordinate_delta and not source_changed:
        assert db.subjects.analysis(chosen)["source_key"] == old_source_key
        assert analyze_photo(db, photo_id, path, detection_id=chosen) == 0
        return
    result = payload(db, photo_id)
    assert result['primary_detection_id'] == chosen
    assert result['subjects'][0]['analysis'] is None
    assert db.subjects.analysis(chosen) is None
    photo = db.conn.execute('SELECT * FROM photos WHERE id=?', (photo_id,)).fetchone()
    for field in ('quality_score', 'subject_sharpness', 'subject_size',
                  'subject_clip_high', 'subject_clip_low', 'subject_y_median', 'eye_x'):
        assert photo[field] is None
    assert dict(db.subjects.analysis(ids[0])) == sibling
    assert result['subjects'][0]['predictions'] == predictions
    assert db.get_photo_edit_recipe(photo_id) == recipe
    assert analyze_photo(db, photo_id, path, detection_id=chosen) == 1
    assert payload(db, photo_id)['subjects'][0]['analysis'] is not None
    if source_changed:
        assert db.subjects.analysis(chosen)['source_key'] != old_source_key


def test_reviewer_box_resave_response_has_no_cached_analysis(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    client = app.test_client()
    url = f'/api/photos/{pid}/subjects/reviewer-box'
    box = dict(x=.1, y=.1, w=.2, h=.2)
    chosen = client.put(url, json={'box': box}).get_json()['primary_detection_id']
    db.subjects.save_analyses('stale-source', [{
        'detection_id': chosen, 'crop': box, 'quality_score': .99, 'exposure_ev': 1,
        'features': dict(subject_sharpness=999, subject_size=.04,
                         subject_clip_high=0, subject_clip_low=0, subject_y_median=100),
    }])
    db.commit()
    revision = payload(db, pid)['subjects'][0]['revision']
    response = client.put(url, json={'box': dict(box, x=.3), 'operation': 'edit',
                                    'revision': revision, 'detection_id': chosen})
    assert response.status_code == 200
    assert response.get_json()['primary_detection_id'] == chosen
    assert response.get_json()['subjects'][0]['analysis'] is None
    assert db.photos.get(pid)['quality_score'] is None
    assert db.photos.get(pid)['subject_sharpness'] is None


def test_oversized_box_api_preserves_catalog_and_history(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    client = app.test_client()
    url = f'/api/photos/{pid}/subjects/reviewer-box'
    assert client.put(url, json={'box': dict(x=.1, y=.1, w=.2, h=.2)}).status_code == 200
    assert client.put(f'/api/photos/{pid}/edit-recipe', json={
        'recipe': {'adjustments': {'exposure': .5}},
    }).status_code == 200
    assert client.post('/api/undo').status_code == 200
    before = tuple(db.conn.iterdump())
    for coordinate in 'xywh':
        for huge in [10**400, -(10**400)]:
            box = dict(x=.1, y=.1, w=.1, h=.1)
            box[coordinate] = huge
            assert client.put(url, json={'box': box}).status_code == 400
            assert tuple(db.conn.iterdump()) == before


def test_classification_publication_blocks_reviewer_redraw(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    client = app.test_client()
    url = f'/api/photos/{pid}/subjects/reviewer-box'
    chosen = client.put(url, json={'box': dict(x=.1, y=.1, w=.2, h=.2)}).json['primary_detection_id']
    entries = [{'photo': {'id': pid}, 'detection_id': chosen, '_reviewer_box': (.1, .1, .2, .2, 'reviewer-v1')}]
    with detection_store.guard_reviewer_results(db, entries):
        assert len(entries) == 1
        assert client.put(url, json={'box': dict(x=.6, y=.1, w=.2, h=.2)}).status_code == 409
    assert client.put(url, json={'box': dict(x=.6, y=.1, w=.2, h=.2)}).status_code == 200


@pytest.mark.parametrize('replacement_x', [.10001, .6])
def test_reviewer_redraw_invalidates_classifier_embeddings(db, subject_photo, replacement_x):
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    pid, automatic_ids, _ = subject_photo
    chosen = select_reviewer_box(db, pid, dict(x=.1, y=.1, w=.2, h=.2))
    with db.transaction():
        for variant in ('', f'det:{chosen}', f'det:{automatic_ids[0]}'):
            db.masks_features.upsert_embedding(pid, 'BioCLIP', b'old-crop', variant)
        db.masks_features.upsert_embedding(pid, 'Unrelated model', b'other')
        db.masks_features.upsert_embedding(pid, 'Second classifier', b'sibling')
        db.masks_features.upsert_embedding(pid, 'Second classifier', b'old-crop', f'det:{chosen}')
    select_reviewer_box(db, pid, dict(x=replacement_x, y=.1, w=.2, h=.2), edit=chosen)
    assert db.masks_features.get_embedding(pid, 'BioCLIP') is None
    assert db.masks_features.get_embedding(pid, 'BioCLIP', f'det:{chosen}') is None
    assert db.masks_features.get_embedding(pid, 'BioCLIP', f'det:{automatic_ids[0]}') == b'old-crop'
    assert db.masks_features.get_embedding(pid, 'Unrelated model') == b'other'
    assert db.masks_features.get_embedding(pid, 'Second classifier') == b'sibling'


@pytest.mark.parametrize('decision', ['not_enough_evidence', 'invalid_subject', 'subject_valid'])
def test_reviewer_redraw_retires_crop_evidence_review(db, subject_photo, decision):
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    pid, _, _ = subject_photo
    chosen = select_reviewer_box(db, pid, dict(x=.1, y=.1, w=.2, h=.2))
    with db.transaction():
        db.predictions.set_evidence_review(chosen, decision)
    assert db.predictions.evidence_review(chosen)['decision'] == decision
    select_reviewer_box(db, pid, dict(x=.6, y=.1, w=.2, h=.2), edit=chosen)
    assert db.predictions.evidence_review(chosen)['decision'] == 'unreviewed'


@pytest.mark.parametrize('replacement_x', [.10001, .6])
def test_cached_only_reviewer_results_reject_redraw(db, subject_photo, monkeypatch, replacement_x):
    from classify_job import cached_only
    from classify_job.store_predictions import _store_grouped_predictions
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    pid, _, _ = subject_photo
    chosen = select_reviewer_box(db, pid, dict(x=.1, y=.1, w=.2, h=.2))
    db.predictions.add(chosen, 'Robin', .8, 'BioCLIP')
    db.commit()
    monkeypatch.setattr(cached_only, '_cached_only_identity', lambda *a: ('BioCLIP', 'legacy'))
    detections = detection_store.get_detections(db, pid, min_conf=0, detector_model='reviewer-selected')
    raw, _, _ = cached_only._cached_only_raw_results(
        db, [db.photos.get(pid)], {}, {pid: detections}, 'BioCLIP', 'legacy')
    assert len(raw) == 1
    assert raw[0]['_reviewer_box'] == (.1, .1, .2, .2, detections[0]['runtime_fingerprint'])
    select_reviewer_box(db, pid, dict(x=replacement_x, y=.1, w=.2, h=.2), edit=chosen)
    before = tuple(db.conn.iterdump())
    result = _store_grouped_predictions(raw, 'cached', 'BioCLIP', 10, .85, None, db)
    assert result['predictions_stored'] == 0
    assert raw == []
    assert tuple(db.conn.iterdump()) == before


def test_subject_selection_and_replaced_box_roundtrip_through_undo(app_and_db):
    app, db = app_and_db
    from pipeline_locks import acquire_photo_mask

    pid = db.photos.list_page()[0]['id']
    ids = detection_store.write_detection_batch(db, pid, 'megadetector-v6', [
        {'box': dict(x=.1, y=.1, w=.2, h=.2), 'confidence': .9},
        {'box': dict(x=.6, y=.1, w=.2, h=.2), 'confidence': .7},
    ])
    client = app.test_client()
    choice_url = f'/api/photos/{pid}/primary-subject'
    box_url = f'/api/photos/{pid}/subjects/reviewer-box'
    selected = client.put(choice_url, json={'detection_id': ids[1], 'source': 'gpt-6.1-sol'})
    assert selected.status_code == 200 and selected.json['edit_id']
    assert client.post('/api/undo').status_code == 200
    assert payload(db, pid)['selection'] == 'automatic'
    assert client.post('/api/redo').status_code == 200
    assert payload(db, pid)['primary_detection_id'] == ids[1]
    first = client.put(box_url, json={'box': dict(x=.3, y=.4, w=.1, h=.1)}).json
    second = client.put(box_url, json={'box': dict(x=.4, y=.4, w=.1, h=.1)}).json
    assert first['primary_detection_id'] != second['primary_detection_id']
    lock = acquire_photo_mask(pid)
    assert lock.acquire(blocking=False)
    try:
        assert client.post('/api/undo').status_code == 409
        assert client.put(choice_url, json={'detection_id': None}).status_code == 409
        assert payload(db, pid)['primary_detection_id'] == second['primary_detection_id']
    finally:
        lock.release()
    assert client.post('/api/undo').status_code == 200
    assert payload(db, pid)['primary_detection_id'] == first['primary_detection_id']
    assert client.post('/api/undo').status_code == 200
    assert payload(db, pid)['primary_detection_id'] == ids[1]
    assert client.post('/api/redo').status_code == 200
    assert payload(db, pid)['primary_detection_id'] == first['primary_detection_id']
    assert client.post('/api/redo').status_code == 200
    assert payload(db, pid)['primary_detection_id'] == second['primary_detection_id']


def test_legacy_reviewer_history_restores_original_id_and_rejects_conflicting_redraw(app_and_db):
    import json

    from subjects import REVIEWER_MODEL, sync_primary

    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]["id"]
    box = dict(x=.4, y=.2, w=.3, h=.4)
    with db.transaction():
        did, = db.detections.upsert_rows(pid, REVIEWER_MODEL, [{"box": box, "confidence": 1}], "reviewer-v1")
        db.subjects.set_choice(pid, did)
        sync_primary(db, pid)
        # Older history identified the region by its content-addressed coordinates.
        old = json.dumps({"choice": None, "boxes": []})
        new = json.dumps({"choice": did, "boxes": [{"box": box, "verdict": None}]})
        db.record_edit("subject_selection", "Selected animal region", new,
                       [{"photo_id": pid, "old_value": old, "new_value": new}])
    assert client.post("/api/undo").status_code == 200
    assert db.detections.row(did) is None
    assert client.post("/api/redo").status_code == 200
    assert payload(db, pid)["primary_detection_id"] == did
    with db.transaction():
        db.detections.update_reviewer_region(did, dict(box, x=.35), "reviewer-v1", None)
    assert client.post("/api/undo").status_code == 409
    assert db.detections.row(did)["box_x"] == .35


def test_inspection_inventory_includes_filtered_regions_and_tracks_generation(db, subject_photo):
    photo_id, ids, _ = subject_photo

    def inventory():
        return visible_payload(db, photo_id, coverage=True)["inspection"]

    first = inventory()
    assert {row["id"]: row["inspection_reason"] for row in first["additional"]} == {
        ids[2]: "Below detector confidence threshold", ids[3]: "Detector category: person",
    }
    select_primary(db, photo_id, ids[0])
    assert inventory()["generation"] == first["generation"]
    db.conn.execute("UPDATE detections SET subject_verdict='not_animal' WHERE id=?", (ids[1],))
    changed = inventory()
    assert changed["generation"] != first["generation"]
    assert any(r["id"] == ids[1] and r["inspection_reason"] == "Catalog verdict: background"
               for r in changed["additional"])
    db.detections.clear(photo_id)
    assert inventory()["additional"] == []
    assert inventory()["generation"] != changed["generation"]


@pytest.mark.parametrize("restoring", [False, True])
def test_inspection_payload_uses_one_catalog_snapshot(db, subject_photo, monkeypatch, restoring):
    import sqlite3

    import subjects

    photo_id, ids, _ = subject_photo
    target = ids[1]
    before = "not_animal" if restoring else None
    after = None if restoring else "not_animal"
    db.conn.execute("UPDATE detections SET subject_verdict=? WHERE id=?", (before, target))
    db.commit()
    expected_generation = visible_payload(db, photo_id, coverage=True)["inspection"]["generation"]
    path = db.conn.execute("PRAGMA database_list").fetchone()[2]
    original = subjects.retained
    writes = []

    def racing_retained(*args, **kwargs):
        rows = original(*args, **kwargs)
        if not writes:
            with sqlite3.connect(path) as writer:
                writer.execute("UPDATE detections SET subject_verdict=? WHERE id=?", (after, target))
            writes.append(True)
        return rows

    monkeypatch.setattr(subjects, "retained", racing_retained)
    result = visible_payload(db, photo_id, coverage=True)
    assert result["inspection"]["generation"] == expected_generation
    subjects_ids = {r["id"] for r in result["subjects"]}
    additional_ids = {r["id"] for r in result["inspection"]["additional"]}
    assert (target in subjects_ids) is not restoring
    assert (target in additional_ids) is restoring
    assert not subjects_ids & additional_ids
    assert not db.conn.in_transaction
    fresh = visible_payload(db, photo_id, coverage=True)
    assert (target in {r["id"] for r in fresh["subjects"]}) is restoring
    assert fresh["inspection"]["generation"] != result["inspection"]["generation"]


def test_source_replacement_and_visibility_lookup_share_inspection_snapshot(db, subject_photo, monkeypatch):
    import sqlite3

    from repositories.subjects import SubjectsRepository

    photo_id, ids, _ = subject_photo
    def generation():
        return visible_payload(db, photo_id, coverage=True)["inspection"]["generation"]

    db.conn.execute("UPDATE photos SET file_hash='first' WHERE id=?", (photo_id,))
    db.commit()
    first = generation()
    db.conn.execute("UPDATE photos SET file_hash='second' WHERE id=?", (photo_id,))
    db.commit()
    second = generation()
    assert first != second

    path = db.conn.execute("PRAGMA database_list").fetchone()[2]
    lookup = SubjectsRepository.visible_inspection_source

    def racing_lookup(self, workspace_id, pid):
        source = lookup(self, workspace_id, pid)
        with sqlite3.connect(path) as writer:
            writer.execute("UPDATE photos SET file_hash='third' WHERE id=?", (pid,))
            writer.execute("UPDATE detections SET subject_verdict='not_animal' WHERE id=?", (ids[0],))
        return source

    with monkeypatch.context() as patch:
        patch.setattr(SubjectsRepository, "visible_inspection_source", racing_lookup)
        during = visible_payload(db, photo_id, coverage=True)
    assert during["inspection"]["generation"] == second
    assert ids[0] in {row["id"] for row in during["subjects"]}
    after = visible_payload(db, photo_id, coverage=True)
    assert after["inspection"]["generation"] != second
    assert ids[0] in {row["id"] for row in after["inspection"]["additional"]}


def test_inspection_neighbor_respects_photo_only_workspace_grants(db, subject_photo):
    previous, ids, _ = subject_photo
    folder = db.photos.get(previous)["folder_id"]
    db.conn.execute("UPDATE photos SET timestamp='2026-01-01 10:00:00.100' WHERE id=?", (previous,))
    current = photo_ingest.add_photo(db, folder_id=folder, filename="next.jpg", extension=".jpg",
                                     file_size=100, file_mtime=1, timestamp="2026-01-01 10:00:00.200")
    select_primary(db, previous, ids[1])
    detection_store.write_detection_batch(db, current, "megadetector-v6", [
        {"box": {"x": .02, "y": .1, "w": .1, "h": .2}, "confidence": .95, "category": "animal"},
    ])
    workspace = db.create_workspace("Selected frames")
    db.conn.execute("INSERT INTO workspace_photos(workspace_id, photo_id) VALUES (?, ?)", (workspace, current))
    db.commit()
    db.verify_catalog_key(workspace)

    result = visible_payload(db, current, coverage=True)
    inspection = result["inspection"]
    assert inspection["previous_photo_id"] is None
    assert inspection["previous_generation"] is None
    assert inspection["previous_primary"] is None
    assert inspection["previous_regions"] == []
    assert not result["possible_subject_switch"]

    db.conn.execute("INSERT INTO workspace_photos(workspace_id, photo_id) VALUES (?, ?)", (workspace, previous))
    db.commit()
    result = visible_payload(db, current, coverage=True)
    inspection = result["inspection"]
    assert inspection["previous_photo_id"] == previous
    assert inspection["previous_primary"] == ids[1]
    assert {r["id"] for r in inspection["previous_regions"]} == set(ids)
    assert result["possible_subject_switch"]
    reviewed = visible_payload(db, previous, coverage=True)["inspection"]["generation"]
    assert inspection["previous_generation"] == reviewed
    db.conn.execute("UPDATE detections SET subject_verdict='not_animal' WHERE id=?", (ids[1],))
    db.commit()
    updated = visible_payload(db, current, coverage=True)["inspection"]
    assert ids[1] in {r["id"] for r in updated["previous_regions"]}
    assert updated["previous_primary"] != ids[1]
    assert updated["previous_generation"] != reviewed
    assert updated["previous_generation"] == visible_payload(db, previous, coverage=True)["inspection"]["generation"]
