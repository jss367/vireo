"""Selected analysis recovery uses scratch inputs, real jobs and isolated model fakes."""

import threading
from pathlib import Path

import numpy as np
import pytest
from PIL import Image
from reviewer_helpers import confirmed_reviewer_box, original_frame_detections
from services import photo_ingest, review_decisions, workspace_folders
from services.analysis_retry import explain_selected, run_retry
from testing.waits import synchronization_timeout
from web.background_jobs import JobCancelled


@pytest.fixture
def retry_library(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Selected analysis")
    ids = []
    for i in range(3):
        path = tmp_path / f"duck-{i}.jpg"
        Image.new("RGB", (100, 80), (100, 160, 80)).save(path)
        ids.append(photo_ingest.add_photo(db, folder, path.name, ".jpg", path.stat().st_size, path.stat().st_mtime))
    for filename in ("image_encoder.onnx", "mask_decoder.onnx"):
        (tmp_path / filename).write_bytes(b"test SAM weights")
    monkeypatch.setattr("masking._sam2_model_dir", lambda variant: str(tmp_path))
    calls = {"detection": [], "segmentation": []}

    def detect(path):
        calls["detection"].append(Path(path).name)
        return original_frame_detections(path, [{"box": {"x": .1, "y": .1, "w": .7, "h": .7}, "confidence": .9, "category": "animal"}])

    def mask(image, box, variant):
        from masking import sam_generation
        image.info["vireo_sam_generation"] = sam_generation(variant)
        calls["segmentation"].append(variant)
        pixels = np.zeros((image.height, image.width), bool)
        pixels[8:64, 10:80] = True
        return pixels

    monkeypatch.setattr("detector.detect_animals", detect)
    monkeypatch.setattr("computation_cache.megadetector_runtime_fingerprint", lambda: "legacy")
    monkeypatch.setattr("masking.generate_mask", mask)
    monkeypatch.setattr("subject_analysis.measure_eye", lambda *a: {})
    return app, db, ids, calls


class Context:
    def __init__(self, db, cancel=None):
        self.db = db
        self.cancel = cancel

    def thread_db(self):
        from db import Database
        worker = Database(self.db.job_history.catalog_file())
        worker.set_active_workspace(self.db.require_workspace_id())
        return worker

    def checkpoint(self, job):
        if self.cancel and self.cancel():
            raise JobCancelled("Job cancelled")

    check_cancelled = checkpoint


def execute(db, ids, directory, *, cancel=None):
    effective = db.get_effective_config({"pipeline": {"sam2_variant": "sam2-small", "eye_detect_enabled": False}})
    job = {"id": "scratch-retry", "progress": {}, "errors": []}
    result = run_retry(Context(db, cancel), job, ids, effective, str(directory))
    return result, job


def test_success_scope_and_saved_review_refresh(retry_library, tmp_path):
    from pipeline import load_results_raw, save_results_raw

    _, db, ids, calls = retry_library
    cache = {"photos": [{"id": pid, "flag": "none", "rating": 0, "label": "REJECT"} for pid in ids],
             "encounters": [{"photo_ids": ids, "bursts": [{"photo_ids": ids}], "species_confirmed": True}], "summary": {}}
    save_results_raw(cache, str(tmp_path), db.require_workspace_id())
    result, job = execute(db, ids[:2], tmp_path)
    assert result["ok"] and job["progress"]["current"] == 2
    assert calls["detection"] == ["duck-0.jpg", "duck-1.jpg"]
    assert len(calls["segmentation"]) == 2
    assert all(photo["status"] == "complete" for photo in result["photos"])
    assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[2],)).fetchone()[0] is None
    saved = load_results_raw(str(tmp_path), db.require_workspace_id())
    assert saved["encounters"][0]["photo_ids"] == ids and saved["encounters"][0]["species_confirmed"]
    assert saved["summary"]["reject_count"] == 0
    assert next(p for p in saved["photos"] if p["id"] == ids[2])["label"] == "REVIEW"


def test_retry_recomputes_incomplete_cached_quality_without_detection_or_segmentation(retry_library, tmp_path, monkeypatch):
    _, db, ids, calls = retry_library
    execute(db, [ids[0]], tmp_path)
    db.conn.execute("UPDATE photos SET subject_clip_low=NULL WHERE id=?", (ids[0],))
    db.commit()
    report = explain_selected(db, [ids[0]], db.get_effective_config({}))
    assert report["photos"][0]["required_stages"] == ["quality"]
    calls["detection"].clear()
    calls["segmentation"].clear()
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["photos"][0]["status"] == "complete"
    assert result["photos"][0]["stages_run"] == ["quality"]
    assert calls == {"detection": [], "segmentation": []}
    assert db.conn.execute("SELECT subject_clip_low FROM photos WHERE id=?", (ids[0],)).fetchone()[0] is not None


def _empty_the_stored_mask(db, pid):
    """Leave the photo as both bulk writers left a mask without pixels."""
    db.conn.execute("UPDATE photo_masks SET subject_size=0, subject_tenengrad=0, crop_complete=0 "
                    "WHERE photo_id=?", (pid,))
    db.commit()


def test_stored_empty_mask_is_not_ready_and_retry_segments_again(retry_library, tmp_path):
    from services.analysis_retry import EMPTY_SUBJECT_MASK_EXPLANATION

    _, db, ids, calls = retry_library
    execute(db, [ids[0]], tmp_path)
    _empty_the_stored_mask(db, ids[0])
    # The photo row still holds a nonzero size: the mask row is what is read.
    assert db.conn.execute("SELECT subject_size FROM photos WHERE id=?", (ids[0],)).fetchone()[0] > 0

    (report,) = explain_selected(db, [ids[0]], db.get_effective_config({}))["photos"]

    assert (report["status"], report["reasons"], report["eligible"]) == ("incomplete", ["empty_subject_mask"], False)
    assert report["explanation"] == EMPTY_SUBJECT_MASK_EXPLANATION
    assert report["required_stages"] == ["segmentation", "quality"]

    calls["detection"].clear()
    calls["segmentation"].clear()
    result, _ = execute(db, [ids[0]], tmp_path)

    assert result["photos"][0]["status"] == "complete"
    assert result["photos"][0]["stages_run"] == ["segmentation", "quality"]
    assert (calls["detection"], len(calls["segmentation"])) == ([], 1)
    assert db.conn.execute("SELECT subject_size FROM photo_masks WHERE photo_id=?", (ids[0],)).fetchone()[0] > 0


def test_retry_that_finds_no_subject_again_fails_and_keeps_the_reason(retry_library, tmp_path, monkeypatch):
    _, db, ids, _ = retry_library
    execute(db, [ids[0]], tmp_path)
    _empty_the_stored_mask(db, ids[0])
    monkeypatch.setattr("masking.generate_mask", lambda image, box, variant: np.zeros((image.height, image.width), bool))

    result, _ = execute(db, [ids[0]], tmp_path)

    assert not result["ok"]
    assert result["photos"][0]["status"] == "failed"
    assert result["photos"][0]["error"] == "No subject mask was produced"
    assert result["readiness"]["photos"][0]["reasons"] == ["empty_subject_mask"]


def test_persistent_failure_is_review_and_leaves_prior_mask_generation(retry_library, tmp_path, monkeypatch):
    from pipeline import load_photo_features, run_triage

    _, db, ids, _ = retry_library
    execute(db, [ids[0]], tmp_path)
    old_path = db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0]
    before = Path(old_path).read_bytes()
    db.conn.execute("UPDATE photo_masks SET prompt_x=.5 WHERE photo_id=?", (ids[0],))
    db.commit()
    monkeypatch.setattr("masking.generate_mask", lambda *a, **k: None)
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["ok"] is False and "No subject mask" in result["errors"][0]["error"]
    assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0] == old_path and Path(old_path).read_bytes() == before
    photos = load_photo_features(db, photo_ids=[ids[0]])
    run_triage([{"photos": photos}])
    assert photos[0]["label"] == "REVIEW"


def test_completed_negative_reruns_detection_and_explains_review(retry_library, tmp_path, monkeypatch):
    _, db, ids, calls = retry_library
    db.model_runs.record_detector_run(ids[0], "megadetector-v6", 0)
    db.commit()
    report = explain_selected(db, [ids[0]], db.get_effective_config({}))
    assert "Detection completed" in report["photos"][0]["explanation"]
    monkeypatch.setattr("detector.detect_animals", lambda path: calls["detection"].append(path) or [])
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["ok"] and len(calls["detection"]) == 1 and not calls["segmentation"]
    assert result["photos"][0]["status"] == "review"
    assert result["photos"][0]["stages_run"] == ["detection"]
    assert result["photos"][0]["analysis"]["reasons"] == ["no_qualifying_subject"]


def test_concurrent_flag_and_rating_survive_inference_and_refresh(retry_library, tmp_path, monkeypatch):
    from db import Database
    _, db, ids, _ = retry_library
    entered, release = threading.Event(), threading.Event()
    original = __import__("masking").generate_mask

    def gated(*args, **kwargs):
        entered.set()
        assert release.wait(synchronization_timeout(5))
        return original(*args, **kwargs)

    monkeypatch.setattr("masking.generate_mask", gated)
    path, ws = db.job_history.catalog_file(), db.require_workspace_id()
    result = []

    def worker():
        own = Database(path)
        own.set_active_workspace(ws)
        try:
            result.append(execute(own, [ids[0]], tmp_path)[0])
        finally:
            own.close()

    thread = threading.Thread(target=worker)
    thread.start()
    try:
        assert entered.wait(synchronization_timeout(5))
        db.photo_review.set_flag(ids[0], "flagged")
        db.commit()
        db.photo_review.set_rating(ids[0], 5)
        db.commit()
    finally:
        release.set()
        thread.join(synchronization_timeout(5))
    assert not thread.is_alive() and result[0]["ok"]
    assert (db.photos.get(ids[0])["flag"], db.photos.get(ids[0])["rating"]) == ("flagged", 5)


@pytest.mark.parametrize("endpoint", ["analysis-readiness", "analysis-retry"])
def test_api_rejects_malformed_and_foreign_selection(retry_library, endpoint):
    app, db, ids, _ = retry_library
    client = app.test_client()
    for values in ([], [True], ["1"], [10**12], [2**64]):
        assert client.post(f"/api/photos/{endpoint}", json={"photo_ids": values}).status_code == 400
    other = db.create_workspace("Foreign")
    db.commit()
    assert client.post(f"/api/workspaces/{other}/activate").status_code == 200
    assert client.post(f"/api/photos/{endpoint}", json={"photo_ids": ids}).status_code == 400


def test_large_selection_retries_as_one_job_with_batched_readiness(retry_library, monkeypatch):
    from services import analysis_retry
    from wait import wait_for_job_via_client

    app, db, ids, _ = retry_library
    folder = db.photos.get(ids[0])["folder_id"]
    ids = [photo_ingest.add_photo(db, folder, f"bird-{i}.jpg", ".jpg", 1, 1)
           for i in range(analysis_retry.MAX_READINESS_IDS + 1)]
    db.commit()
    client = app.test_client()
    assert client.post("/api/photos/analysis-readiness", json={"photo_ids": ids}).status_code == 400

    # Avoid model work while exercising the job, visibility checks and final report.
    monkeypatch.setattr(analysis_retry, "required_stages", lambda photo: [])
    calls = []
    current = analysis_retry._current

    def load(db, batch, effective):
        if len(batch) > 1:
            calls.append(batch)
        return current(db, batch, effective)

    monkeypatch.setattr(analysis_retry, "_current", load)
    launch = client.post("/api/photos/analysis-retry", json={"photo_ids": ids + ids[:1]})
    assert launch.status_code == 200 and launch.json["photo_ids"] == ids
    job = wait_for_job_via_client(client, launch.json["job_id"], wait_for_history=True)
    assert job["status"] == "completed"
    assert [row["photo_id"] for row in job["result"]["photos"]] == ids
    assert {row["photo_id"] for row in job["result"]["readiness"]["photos"]} == set(ids)
    assert calls == [ids[:-1]]


def test_cancel_before_publication_leaves_no_new_active_generation(retry_library, tmp_path, monkeypatch):
    _, db, ids, _ = retry_library
    cancelled = []
    original = __import__("masking").generate_mask

    def cancel_mask(*args, **kwargs):
        result = original(*args, **kwargs)
        cancelled.append(True)
        return result

    monkeypatch.setattr("masking.generate_mask", cancel_mask)
    with pytest.raises(JobCancelled):
        execute(db, [ids[0]], tmp_path, cancel=lambda: bool(cancelled))
    assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0] is None
    assert not list((tmp_path / "masks").glob("*.png"))


def test_api_job_failure_persists_explanation_and_workspace_guard(retry_library, monkeypatch):
    from wait import wait_for_job_via_client
    app, db, ids, _ = retry_library
    client = app.test_client()
    workspace = db.require_workspace_id()
    headers = {"X-Vireo-Token": "test-token-123"}
    assert client.post("/api/v1/photos/analysis-retry", headers=headers,
                       json={"photo_ids": [ids[0]], "expected_workspace_id": workspace + 1}).status_code == 409
    preview = client.post("/api/v1/photos/analysis-readiness", headers=headers, json={"photo_ids": [ids[0]]})
    assert preview.status_code == 200 and preview.json["workspace_id"] == workspace
    monkeypatch.setattr("masking.generate_mask", lambda *a, **k: None)
    response = client.post("/api/v1/photos/analysis-retry", headers=headers,
                           json={"photo_ids": [ids[0]], "expected_workspace_id": workspace})
    assert response.status_code == 200 and response.json["workspace_id"] == workspace
    job = wait_for_job_via_client(client, response.json["job_id"], wait_for_history=True)
    assert job["status"] == "failed" and job["result"]["errors"][0]["photo_id"] == ids[0]
    after = client.post("/api/photos/analysis-readiness", json={"photo_ids": [ids[0]]}).json["photos"][0]
    assert after["last_attempt"]["status"] == "failed" and "No subject mask" in after["explanation"]


def test_expected_primary_detection_id_pins_retry_to_the_clicked_subject(retry_library, tmp_path):
    """A primary subject change between click and lock acquisition must not publish measurements for a different box."""
    from services.analysis_retry import run_retry
    from subjects import payload as subjects_payload

    _, db, ids, _ = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)  # populate detection, mask and quality on the current primary
    detection_id = subjects_payload(db, pid)["primary_detection_id"]
    assert detection_id is not None
    db.conn.execute("UPDATE photos SET subject_clip_low=NULL WHERE id=?", (pid,))  # force only retry_features to re-run
    db.commit()
    effective = db.get_effective_config({"pipeline": {"sam2_variant": "sam2-small", "eye_detect_enabled": False}})
    mismatched = run_retry(Context(db), {"id": "scratch-mismatch", "progress": {}, "errors": []},
                           [pid], effective, str(tmp_path), results_dir=str(tmp_path),
                           expected_primary_detection_id=detection_id + 777)
    outcomes = {photo["photo_id"]: photo for photo in mismatched["photos"]}
    assert outcomes[pid]["status"] == "failed"
    assert "Primary subject changed before analysis started" in outcomes[pid]["error"]
    matched = run_retry(Context(db), {"id": "scratch-ok", "progress": {}, "errors": []},
                        [pid], effective, str(tmp_path), results_dir=str(tmp_path),
                        expected_primary_detection_id=detection_id)
    assert matched["ok"]
    assert matched["photos"][0]["status"] == "complete"
    # The Subjects panel's box quality and exposure come from the box analysis,
    # so a retry of the chosen subject must leave it populated.
    chosen = next(subject for subject in subjects_payload(db, pid)["subjects"] if subject["id"] == detection_id)
    assert chosen["analysis"] is not None


def test_analysis_retry_route_rejects_invalid_expected_primary_detection_id(retry_library):
    app, _db, ids, _ = retry_library
    client = app.test_client()
    assert client.post("/api/photos/analysis-retry", json={
        "photo_ids": [ids[0]], "expected_primary_detection_id": "not-an-int"}).status_code == 400
    assert client.post("/api/photos/analysis-retry", json={
        "photo_ids": [ids[0]], "expected_primary_detection_id": 0}).status_code == 400


def test_source_changed_during_inference_never_publishes_active_mask(retry_library, tmp_path, monkeypatch):
    _, db, ids, _ = retry_library
    original = __import__("masking").generate_mask
    def mutate_source(*args, **kwargs):
        result = original(*args, **kwargs)
        with (tmp_path / "duck-0.jpg").open("ab") as file:
            file.write(b"changed")
        return result
    monkeypatch.setattr("masking.generate_mask", mutate_source)
    result, _ = execute(db, [ids[0]], tmp_path)
    assert not result["ok"] and "changed" in result["errors"][0]["error"]
    assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0] is None


def test_weak_context_anchors_are_read_without_becoming_retry_targets(retry_library, tmp_path):
    from services import detection_store
    from services.analysis_retry import _current
    _, db, ids, calls = retry_library
    for index, pid in enumerate(ids):
        db.conn.execute("UPDATE photos SET timestamp=? WHERE id=?", (f"2026-10-21T10:00:0{index}", pid))
        did = detection_store.write_detection_batch(db, pid, "megadetector-v6", original_frame_detections(tmp_path / db.photos.get(pid)["filename"], [
            {"box": {"x": .1, "y": .1, "w": .7, "h": .7}, "confidence": .15 if index == 1 else .9, "category": "animal"}]))[0]
        if index != 1:
            db.predictions.add(did, "Mandarin Duck", .95, "inat21", category="match")
    db.commit()
    effective = db.get_effective_config({})
    selected = _current(db, [ids[1]], effective)
    assert len(selected) == 1 and selected[0]["subject_uncertain"]
    result, _ = execute(db, [ids[1]], tmp_path)
    assert result["ok"] and result["photos"][0]["status"] == "complete"
    assert calls["detection"] == [] and len(calls["segmentation"]) == 1
    assert result["requested_photo_ids"] == [ids[1]]

    # The same burst still qualifies for contextual rescue after the reviewer
    # replaces the weak box. Activate the mask against the new manual primary.
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    pid = ids[1]
    box = {"x": .482, "y": .07, "w": .083, "h": .433}
    select_reviewer_box(db, pid, box)
    did = db.subjects.choice(pid)["detection_id"]
    db.commit()
    job = {"id": "manual-primary-in-weak-burst", "progress": {}, "errors": []}
    repaired = run_retry(Context(db), job, [pid], effective, str(tmp_path), expected_primary_detection_id=did)
    assert repaired["ok"], repaired["errors"]
    assert repaired["photos"][0]["status"] == "complete", repaired["photos"][0]
    mask = db.masks_features.get_mask(pid, "sam2-small")
    assert mask["detector_model"] == "reviewer-selected"
    assert {k: mask["prompt_" + k] for k in "xywh"} == box


def test_readiness_is_the_same_alone_and_within_its_encounter(retry_library, tmp_path):
    """A full-image-rescued dropout frame must not read as "no subject" when asked about alone.

    Its anchors carry normal boxes and a species; it carries only a merely
    positive box plus a full-image classification. The pipeline rescues it from
    the anchors, so readiness has to load them whatever the request contains.
    """
    from pipeline import edge_rescue_runs
    from services import detection_store
    from weak_detections import rescue_scope_photo_ids
    _, db, ids, calls = retry_library
    box = {"x": .1, "y": .1, "w": .7, "h": .7}
    for index, pid in enumerate(ids):
        db.conn.execute("UPDATE photos SET timestamp=? WHERE id=?", (f"2026-10-21T10:00:0{index}", pid))
        did = detection_store.write_detection_batch(db, pid, "megadetector-v6", original_frame_detections(tmp_path / db.photos.get(pid)["filename"], [
            {"box": box, "confidence": .05 if index == 1 else .9, "category": "animal"}]))[0]
        if index == 1:
            did = db.detections.save(pid, [{"box": {"x": 0, "y": 0, "w": 1, "h": 1}, "confidence": 0.0,
                                            "category": "animal"}], "full-image")[0]
            db.commit()
        db.predictions.add(did, "Mandarin Duck", .95, "inat21", category="match")
    db.commit()
    effective = db.get_effective_config({})
    assert rescue_scope_photo_ids(edge_rescue_runs(db, [ids[1]], effective)) == set(ids)
    alone = explain_selected(db, [ids[1]], effective)["photos"][0]
    together = next(photo for photo in explain_selected(db, ids, effective)["photos"] if photo["photo_id"] == ids[1])
    assert (alone["status"], alone["reasons"]) == (together["status"], together["reasons"])
    assert alone["reasons"] == ["segmentation_incomplete"] and alone["required_stages"] == ["segmentation", "quality"]
    result, _ = execute(db, [ids[1]], tmp_path)
    assert result["ok"] and result["photos"][0]["status"] == "complete"
    assert calls["detection"] == [] and len(calls["segmentation"]) == 1


def test_visibility_removed_during_inference_never_publishes(retry_library, tmp_path, monkeypatch):
    _, db, ids, _ = retry_library
    original = __import__("masking").generate_mask
    folder_id = db.photos.get(ids[0])["folder_id"]
    def hide_during_analysis(*args, **kwargs):
        pixels = original(*args, **kwargs)
        workspace_folders.remove_workspace_folder(db, db.require_workspace_id(), folder_id)
        return pixels
    monkeypatch.setattr("masking.generate_mask", hide_during_analysis)
    result, _ = execute(db, [ids[0]], tmp_path)
    assert not result["ok"] and "visible" in result["errors"][0]["error"]
    assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0] is None
    assert result["readiness"]["photos"] == []


def test_job_captures_submission_workspace_even_after_switch(retry_library, monkeypatch):
    from wait import wait_for_job_via_client
    app, db, ids, calls = retry_library
    client = app.test_client()
    original = __import__("detector").detect_animals
    entered, release = threading.Event(), threading.Event()
    def gated(path):
        entered.set()
        assert release.wait(synchronization_timeout(5))
        return original(path)
    monkeypatch.setattr("detector.detect_animals", gated)
    workspace = db.require_workspace_id()
    response = client.post("/api/photos/analysis-retry", json={"photo_ids": [ids[0]], "expected_workspace_id": workspace})
    try:
        assert entered.wait(synchronization_timeout(5))
        other = db.create_workspace("Other tab")
        db.commit()
        assert client.post(f"/api/workspaces/{other}/activate").status_code == 200
    finally:
        release.set()
    job = wait_for_job_via_client(client, response.json["job_id"], wait_for_history=True)
    assert job["status"] == "completed" and job["workspace_id"] == workspace
    assert job["result"]["readiness"]["workspace_id"] == workspace
    assert calls["detection"] == ["duck-0.jpg"]
    assert client.get("/api/pipeline/page-init").json["workspace_id"] == other


def _damage_cached_quality(db, pid, *, invalid=True):
    import json

    from subject_readiness import REQUIRED_QUALITY_FIELDS
    row = db.conn.execute("SELECT a.* FROM subject_ranking_analysis a JOIN detections d ON d.id=a.detection_id WHERE d.photo_id=?", (pid,)).fetchone()
    features = json.loads(row["features"])
    if invalid:
        features["subject_clip_low"] = None
    else:
        # Zero is a valid measurement for every field but subject_size: a
        # mask with pixels never measures zero size, and a zero there reads
        # as an empty mask that the retry segments again.
        zero_fields = [f for f in REQUIRED_QUALITY_FIELDS if f != "subject_size"]
        features.update(dict.fromkeys(zero_fields, 0.0))
        for optional in ("eye_x", "eye_y", "eye_conf", "eye_tenengrad", "noise_estimate"):
            features.pop(optional, None)
    encoded = json.dumps(features)
    db.conn.execute("UPDATE subject_ranking_analysis SET features=? WHERE detection_id=? AND source_key=?", (encoded, row["detection_id"], row["source_key"]))
    db.conn.execute("UPDATE photos SET subject_clip_low=NULL WHERE id=?", (pid,))
    db.commit()
    return row["detection_id"], row["source_key"], encoded, row["mask_png"]


@pytest.mark.parametrize("damage", ["quality", "mask", "json"])
def test_incomplete_ranking_generation_is_repaired_with_active_publication(retry_library, tmp_path, damage):
    import json
    _, db, ids, calls = retry_library
    execute(db, [ids[0]], tmp_path)
    did, key, damaged, _ = _damage_cached_quality(db, ids[0])
    if damage == "mask":
        db.conn.execute("UPDATE subject_ranking_analysis SET mask_png=? WHERE detection_id=?", (b"not a PNG", did))
    elif damage == "json":
        db.conn.execute("UPDATE subject_ranking_analysis SET features=? WHERE detection_id=?", ("corrupt JSON", did))
    db.commit()
    calls["segmentation"].clear()
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["ok"] and result["photos"][0]["status"] == "complete"
    repaired = db.subjects.ranking_analysis(did, key)
    assert repaired["features"]["subject_clip_low"] is not None
    assert repaired["features"] != json.loads(damaged)
    assert calls["segmentation"] == []  # the current valid mask supplies quality only


def test_valid_zero_generation_and_optional_fallbacks_remain_immutable(retry_library, tmp_path):
    _, db, ids, _ = retry_library
    execute(db, [ids[0]], tmp_path)
    did, key, encoded, png = _damage_cached_quality(db, ids[0], invalid=False)
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["ok"]
    row = db.conn.execute("SELECT features,mask_png FROM subject_ranking_analysis WHERE detection_id=? AND source_key=?", (did, key)).fetchone()
    assert tuple(row) == (encoded, png)


@pytest.mark.parametrize("failure", ["inference", "cancel", "publication", "inputs"])
def test_invalid_generation_survives_failed_cancelled_or_rolled_back_repair(retry_library, tmp_path, monkeypatch, failure):
    _, db, ids, _ = retry_library
    execute(db, [ids[0]], tmp_path)
    did, key, encoded, png = _damage_cached_quality(db, ids[0])
    old_path = db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0]
    cancelled = []
    original = __import__("quality").compute_all_quality_features
    def fail_quality(*args, **kwargs):
        if failure == "inference":
            raise ValueError("quality retry failed")
        pixels = original(*args, **kwargs)
        if failure == "inputs":
            db.predictions.add(did, "Mallard", .9, "inat21", category="match")
            db.commit()
        cancelled.append(True)
        return pixels
    monkeypatch.setattr("quality.compute_all_quality_features", fail_quality)
    if failure == "publication":
        def late_failure(*args, **kwargs):
            raise ValueError("late active publication failed")
        # This runs after cached retirement+insert, and before commit.
        monkeypatch.setattr("db.Database.commit_with_retry", late_failure)
    if failure == "cancel":
        with pytest.raises(JobCancelled):
            execute(db, [ids[0]], tmp_path, cancel=lambda: bool(cancelled))
    else:
        result, _ = execute(db, [ids[0]], tmp_path)
        assert not result["ok"]
    row = db.conn.execute("SELECT features,mask_png FROM subject_ranking_analysis WHERE detection_id=? AND source_key=?", (did, key)).fetchone()
    assert tuple(row) == (encoded, png)
    assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0] == old_path
    assert Path(old_path).read_bytes() == png


@pytest.mark.parametrize("quality_only", [True, False])
def test_quality_only_preserves_mask_and_embeddings_while_remask_invalidates(retry_library, tmp_path, quality_only):
    _, db, ids, calls = retry_library
    execute(db, [ids[0]], tmp_path)
    old_path = db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0]
    subject = np.arange(768, dtype=np.float32).tobytes()
    background = np.arange(768, dtype=np.float32)[::-1].tobytes()
    db.masks_features.update_embeddings(ids[0], subject, background, variant="vit-b14")
    db.commit()
    if quality_only:
        db.conn.execute("UPDATE photos SET subject_clip_low=NULL WHERE id=?", (ids[0],))
    else:
        db.conn.execute("UPDATE photo_masks SET prompt_x=.4 WHERE photo_id=?", (ids[0],))
    db.commit()
    calls["segmentation"].clear()
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["ok"]
    row = db.conn.execute("SELECT mask_path,dino_subject_embedding,dino_global_embedding,dino_embedding_variant FROM photos WHERE id=?", (ids[0],)).fetchone()
    if quality_only:
        assert tuple(row) == (old_path, subject, background, "vit-b14")
        assert calls["segmentation"] == []
    else:
        assert row["mask_path"] != old_path and tuple(row)[1:] == (None, None, None)
        assert len(calls["segmentation"]) == 1


def test_detector_runtime_change_during_inference_publishes_nothing(retry_library, monkeypatch):
    from services.analysis_retry import retry_detection
    from services.detection_store import write_detection_batch
    _, db, ids, _ = retry_library
    pid = ids[0]
    write_detection_batch(db, pid, "megadetector-v6", [
        {"box": {"x": .1, "y": .1, "w": .7, "h": .7}, "confidence": .9, "category": "animal"}], "before")
    before_run = tuple(db.conn.execute("SELECT * FROM detector_runs WHERE photo_id=?", (pid,)).fetchone())
    before_boxes = [tuple(row) for row in db.conn.execute("SELECT * FROM detections WHERE photo_id=?", (pid,))]
    runtime = ["before"]
    monkeypatch.setattr("computation_cache.megadetector_runtime_fingerprint", lambda: runtime[0])
    def changed_model(path):
        runtime[0] = "after"
        return []  # must not erase the old boxes or stamp an old result with the new runtime
    monkeypatch.setattr("detector.detect_animals", changed_model)
    with pytest.raises(ValueError, match="runtime changed"):
        retry_detection(db, pid, lambda: None)
    assert tuple(db.conn.execute("SELECT * FROM detector_runs WHERE photo_id=?", (pid,)).fetchone()) == before_run
    assert [tuple(row) for row in db.conn.execute("SELECT * FROM detections WHERE photo_id=?", (pid,))] == before_boxes


@pytest.mark.parametrize("installed", [True, False])
def test_detector_first_use_prepares_identity_before_inference(retry_library, monkeypatch, installed):
    from services.analysis_retry import retry_detection
    _, db, ids, calls = retry_library
    runtime = [None]
    prepared = []
    monkeypatch.setattr("computation_cache.megadetector_runtime_fingerprint", lambda: runtime[0])
    def prepare():
        prepared.append(True)
        if installed:
            runtime[0] = "freshly-installed"
    monkeypatch.setattr("detector.ensure_megadetector_weights", prepare)
    if installed:
        retry_detection(db, ids[0], lambda: None)
        assert db.model_runs.detector_runtime_fingerprint(ids[0], "megadetector-v6") == "freshly-installed"
        assert calls["detection"] == ["duck-0.jpg"]
    else:
        with pytest.raises(ValueError, match="identity is unavailable"):
            retry_detection(db, ids[0], lambda: None)
        assert calls["detection"] == []
        assert db.model_runs.detector_runtime_fingerprint(ids[0], "megadetector-v6") is None
    assert prepared == [True]


def test_api_refreshes_database_results_when_thumbnail_cache_is_elsewhere(retry_library, tmp_path):
    import os

    from pipeline import load_results_raw, save_results_raw
    from wait import wait_for_job_via_client
    app, db, ids, _ = retry_library
    results_dir = os.path.dirname(db.job_history.catalog_file())
    masks_dir = tmp_path / "external-media-cache"
    app.config["THUMB_CACHE_DIR"] = str(masks_dir / "thumbnails")
    cache = {"photos": [{"id": pid, "flag": "none", "rating": 0, "label": "REJECT"} for pid in ids],
             "encounters": [{"photo_ids": ids, "bursts": [{"photo_ids": ids}]}], "summary": {}}
    save_results_raw(cache, results_dir, db.require_workspace_id())
    client = app.test_client()
    response = client.post("/api/photos/analysis-retry", json={"photo_ids": [ids[0]]})
    job = wait_for_job_via_client(client, response.json["job_id"], wait_for_history=True)
    assert job["status"] == "completed"
    saved = load_results_raw(results_dir, db.require_workspace_id())
    assert saved["summary"]["reject_count"] == 0
    assert next(photo for photo in saved["photos"] if photo["id"] == ids[0])["selection_eligible"]
    path = db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0]
    assert Path(path).parent == masks_dir / "masks"
    assert load_results_raw(str(masks_dir), db.require_workspace_id()) is None


@pytest.mark.parametrize("failed", [False, True])
def test_remask_cleans_only_committed_predecessor(retry_library, tmp_path, monkeypatch, failed):
    _, db, ids, _ = retry_library
    execute(db, [ids[0]], tmp_path)
    old_path = Path(db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0])
    original = old_path.read_bytes()
    db.conn.execute("UPDATE photo_masks SET prompt_x=.4 WHERE photo_id=?", (ids[0],))
    db.commit()
    if failed:
        def fail_commit(*args, **kwargs):
            raise ValueError("late remask commit failed")
        monkeypatch.setattr("db.Database.commit_with_retry", fail_commit)
    result, _ = execute(db, [ids[0]], tmp_path)
    current = Path(db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (ids[0],)).fetchone()[0])
    assert result["ok"] is not failed and current.exists()
    assert sorted((tmp_path / "masks").glob("*.png")) == [current]
    if failed:
        assert current == old_path and old_path.read_bytes() == original
    else:
        assert current != old_path and not old_path.exists()


def test_cancel_during_regroup_wait_finishes_without_waiting_for_holder(retry_library, tmp_path, monkeypatch):
    from db import Database
    from pipeline import load_results_raw, save_results_raw
    from pipeline_locks import acquire_workspace_regroup
    from services import analysis_retry
    _, db, ids, _ = retry_library
    execute(db, [ids[0]], tmp_path)
    cache = {"photos": [{"id": ids[0]}], "encounters": [{"photo_ids": [ids[0]]}], "summary": {"sentinel": True}}
    save_results_raw(cache, str(tmp_path), db.require_workspace_id())
    entered, cancelled = threading.Event(), threading.Event()
    original_refresh = analysis_retry._refresh_review
    def refresh(*args, **kwargs):
        entered.set()
        return original_refresh(*args, **kwargs)
    monkeypatch.setattr(analysis_retry, "_refresh_review", refresh)
    path, ws = db.job_history.catalog_file(), db.require_workspace_id()
    outcomes = []
    def worker():
        own = Database(path)
        own.set_active_workspace(ws)
        try:
            execute(own, [ids[0]], tmp_path, cancel=cancelled.is_set)
        except Exception as error:
            outcomes.append(error)
        finally:
            own.close()
    lock = acquire_workspace_regroup(ws)
    lock.acquire()
    thread = threading.Thread(target=worker)
    thread.start()
    try:
        assert entered.wait(synchronization_timeout(5))
        cancelled.set()
        thread.join(synchronization_timeout(5))
        assert not thread.is_alive() and len(outcomes) == 1 and isinstance(outcomes[0], JobCancelled)
        assert load_results_raw(str(tmp_path), ws) == cache
    finally:
        lock.release()
        thread.join(synchronization_timeout(5))


@pytest.mark.parametrize("eye_status", ["measured", "not_located", "disabled", "identity_unavailable", "model_unavailable"])
def test_eye_fingerprint_records_model_attempts_without_stamping_skips(retry_library, tmp_path, monkeypatch, eye_status):
    from pipeline import EYE_KP_FINGERPRINT_VERSION
    from services import stage_counts
    from services.detection_store import write_detection_batch
    _, db, ids, _ = retry_library
    pid = ids[0]
    did = write_detection_batch(db, pid, "megadetector-v6", original_frame_detections(tmp_path / db.photos.get(pid)["filename"], [
        {"box": {"x": .1, "y": .1, "w": .7, "h": .7}, "confidence": .9, "category": "animal"}]), "legacy")[0]
    db.predictions.add(did, "Mandarin Duck", .95, "inat21", category="match", taxonomy={"class": "Aves"})
    db.commit()
    eye = {"eye_status": eye_status, "eye_x": None, "eye_y": None, "eye_conf": None, "eye_tenengrad": None}
    if eye_status == "measured":
        eye.update(eye_x=.3, eye_y=.4, eye_conf=.99, eye_tenengrad=123.)
    monkeypatch.setattr("subject_analysis.measure_eye", lambda *args: eye)
    effective = db.get_effective_config({"pipeline": {"sam2_variant": "sam2-small", "eye_detect_enabled": eye_status != "disabled"}})
    result = run_retry(Context(db), {"id": "eye-retry", "progress": {}, "errors": []}, [pid], effective, str(tmp_path))
    assert result["ok"]
    row = db.conn.execute("SELECT eye_kp_fingerprint,eye_tenengrad FROM photos WHERE id=?", (pid,)).fetchone()
    attempted = eye_status in ("measured", "not_located")
    assert row["eye_kp_fingerprint"] == (EYE_KP_FINGERPRINT_VERSION if attempted else None)
    assert row["eye_tenengrad"] == eye["eye_tenengrad"]
    assert db.pipeline_features.count_eye_keypoint_attempts(db.require_workspace_id(), .2, EYE_KP_FINGERPRINT_VERSION) == int(attempted)
    assert stage_counts.count_eye_keypoint_stale(db, photo_ids=[pid]) == 0


@pytest.mark.parametrize("race_read", [1, 2])
def test_visibility_lost_between_validation_and_feature_read_does_not_abort_batch(retry_library, tmp_path, monkeypatch, race_read):
    from services import analysis_retry
    _, db, ids, calls = retry_library
    removed_folder = workspace_folders.add_folder(db, str(tmp_path / "removable"), name="Removed during read")
    db.conn.execute("UPDATE photos SET folder_id=? WHERE id=?", (removed_folder, ids[0]))
    db.commit()
    original = analysis_retry._current
    reads = []
    def hide_during_read(worker, selected, effective):
        if selected == [ids[0]]:
            reads.append(True)
            if len(reads) == race_read:
                workspace_folders.remove_workspace_folder(db, db.require_workspace_id(), removed_folder)
        return original(worker, selected, effective)
    monkeypatch.setattr(analysis_retry, "_current", hide_during_read)
    # The original source remains a scratch image even if the race occurs after detection.
    if race_read == 2:
        folder = tmp_path / "removable"
        folder.mkdir()
        Image.new("RGB", (100, 80), (100, 160, 80)).save(folder / "duck-0.jpg")
    result, job = execute(db, ids[:2], tmp_path)
    assert not result["ok"] and job["progress"]["current"] == 2
    assert [photo["status"] for photo in result["photos"]] == ["failed", "complete"]
    assert "no longer visible" in result["photos"][0]["error"]
    assert calls["detection"].count("duck-1.jpg") == 1
    assert [photo["photo_id"] for photo in result["readiness"]["photos"]] == [ids[1]]


@pytest.mark.parametrize("pinned", [True, False])
def test_changed_source_with_same_runtime_never_remasks_retained_reviewed_boxes(retry_library, tmp_path, pinned):
    from computation_cache import source_input
    from services.detection_store import write_detection_batch
    _, db, ids, calls = retry_library
    pid = ids[0]
    previous_input = source_input("a" * 64, "vireo-detector-source-v1")[1]
    current_input = source_input("b" * 64, "vireo-detector-source-v1")[1]
    did = write_detection_batch(db, pid, "megadetector-v6", [
        {"box": {"x": .2, "y": .2, "w": .5, "h": .5}, "confidence": .9, "category": "animal"}], "legacy", previous_input)[0]
    db.predictions.add(did, "Mandarin Duck", .95, "inat21", category="match")
    db.commit()
    pred_id = db.conn.execute("SELECT id FROM predictions WHERE detection_id=?", (did,)).fetchone()[0]
    if pinned:
        review_decisions.set_review_status(db, pred_id, db.require_workspace_id(), "accepted")
    db.photo_review.set_flag(pid, "rejected")
    db.commit()
    db.photo_review.set_rating(pid, 2)
    db.commit()
    before_boxes = [tuple(row) for row in db.conn.execute("SELECT * FROM detections WHERE photo_id=?", (pid,))]
    db.conn.execute("UPDATE photos SET file_hash=? WHERE id=?", ("b" * 64, pid))
    db.commit()
    result, _ = execute(db, [pid], tmp_path)
    stored = db.model_runs.detector_run_identity(pid, "megadetector-v6")
    assert calls["detection"] == ["duck-0.jpg"] and stored["runtime_fingerprint"] == "legacy"
    assert (db.photos.get(pid)["flag"], db.photos.get(pid)["rating"]) == ("rejected", 2)
    if pinned:
        assert not result["ok"] and result["errors"][0]["stage"] == "detection"
        assert "reviewed detector result was retained" in result["errors"][0]["error"]
        assert calls["segmentation"] == [] and stored["input_fingerprint"] == previous_input
        assert [tuple(row) for row in db.conn.execute("SELECT * FROM detections WHERE photo_id=?", (pid,))] == before_boxes
        assert db.conn.execute("SELECT status FROM prediction_review WHERE prediction_id=? AND workspace_id=?", (pred_id, db.require_workspace_id())).fetchone()[0] == "accepted"
        assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (pid,)).fetchone()[0] is None
        assert result["readiness"]["photos"][0]["reasons"] == ["detection_stale"]
    else:
        assert result["ok"] and len(calls["segmentation"]) == 1
        assert stored["input_fingerprint"] == current_input
        assert result["photos"][0]["status"] == "complete"


def _stale_review(ids, mode="quality"):
    return {"review_mode": mode, "photos": [{"id": pid, "flag": "none", "rating": 0,
        "label": "REVIEW", "mask_path": None, "subject_tenengrad": None, "analysis_status": "incomplete"} for pid in ids],
        "encounters": [{"photo_ids": ids, "bursts": [{"photo_ids": ids}], "species_confirmed": True}], "summary": {}}


def _cancel_after_first(db, job, ids, directory):
    effective = db.get_effective_config({"pipeline": {"sam2_variant": "sam2-small", "eye_detect_enabled": False}})
    return run_retry(Context(db, cancel=lambda: job["progress"].get("current", 0) >= 1), job, ids, effective, str(directory))


def test_cancel_after_committed_photo_refreshes_saved_analysis(retry_library, tmp_path):
    from pipeline import load_results_raw, save_results_raw
    from services.review_refresh import pending_refresh
    _, db, ids, calls = retry_library
    save_results_raw(_stale_review(ids), str(tmp_path), db.require_workspace_id())
    job = {"id": "partial-cancel", "progress": {}, "errors": []}
    with pytest.raises(JobCancelled):
        _cancel_after_first(db, job, ids[:2], tmp_path)
    saved = load_results_raw(str(tmp_path), db.require_workspace_id())
    assert job["result"]["review_refresh"] == {"status": "complete", "photo_ids": [ids[0]]}
    first = next(photo for photo in saved["photos"] if photo["id"] == ids[0])
    assert first["selection_eligible"] and first["mask_path"] and first["subject_tenengrad"] is not None
    assert saved["encounters"][0]["photo_ids"] == ids and saved["encounters"][0]["species_confirmed"]
    assert calls["detection"] == ["duck-0.jpg"] and len(calls["segmentation"]) == 1
    assert pending_refresh(str(tmp_path), db.require_workspace_id()) == {}


def test_partial_cancel_defers_busy_regroup_and_next_read_repairs_species_cache(retry_library, tmp_path):
    from db import Database
    from pipeline import load_results, load_results_raw, save_results_raw
    from pipeline_locks import acquire_workspace_regroup
    from services.review_refresh import pending_refresh
    _, db, ids, calls = retry_library
    ws, path = db.require_workspace_id(), db.job_history.catalog_file()
    original = _stale_review(ids, mode="species")
    save_results_raw(original, str(tmp_path), ws)
    job = {"id": "deferred-cancel", "progress": {}, "errors": []}
    outcomes = []
    def worker():
        own = Database(path)
        own.set_active_workspace(ws)
        try:
            _cancel_after_first(own, job, ids[:2], tmp_path)
        except Exception as error:
            outcomes.append(error)
        finally:
            own.close()
    lock = acquire_workspace_regroup(ws)
    lock.acquire()
    thread = threading.Thread(target=worker)
    thread.start()
    try:
        thread.join(synchronization_timeout(5))
        assert not thread.is_alive() and len(outcomes) == 1 and isinstance(outcomes[0], JobCancelled)
        assert job["result"]["review_refresh"] == {"status": "deferred", "photo_ids": [ids[0]]}
        assert load_results_raw(str(tmp_path), ws) == original
        assert set(pending_refresh(str(tmp_path), ws)) == {str(ids[0])}
    finally:
        lock.release()
        thread.join(synchronization_timeout(5))
    db.photo_review.set_flag(ids[0], "rejected")
    db.commit()
    db.photo_review.set_rating(ids[0], 2)
    db.commit()
    refreshed = load_results(str(tmp_path), ws, db=db)
    first = next(photo for photo in refreshed["photos"] if photo["id"] == ids[0])
    assert first["selection_eligible"] and first["analysis_status"] == "complete" and first["mask_path"]
    assert (first["flag"], first["rating"]) == ("rejected", 2)
    assert refreshed["encounters"][0]["photo_ids"] == ids and refreshed["encounters"][0]["species_confirmed"]
    assert next(photo for photo in refreshed["photos"] if photo["id"] == ids[1])["mask_path"] is None
    assert pending_refresh(str(tmp_path), ws) == {}
    assert load_results_raw(str(tmp_path), ws)["photos"][0]["mask_path"]
    assert calls["detection"] == ["duck-0.jpg"] and len(calls["segmentation"]) == 1


def test_failed_refresh_marker_is_explicit_and_noop_retry_repairs_cache(retry_library, tmp_path, monkeypatch):
    from pipeline import load_results_raw, save_results_raw
    from services import review_refresh
    _, db, ids, calls = retry_library
    save_results_raw(_stale_review(ids), str(tmp_path), db.require_workspace_id())
    job = {"id": "marker-failure", "progress": {}, "errors": []}
    def fail_marker(*args):
        raise OSError("refresh marker not writable")
    with monkeypatch.context() as patch:
        patch.setattr(review_refresh, "queue_refresh", fail_marker)
        with pytest.raises(JobCancelled):
            _cancel_after_first(db, job, ids[:2], tmp_path)
    assert job["result"]["ok"] is False and job["result"]["review_refresh"]["status"] == "failed"
    assert "not writable" in job["result"]["review_refresh"]["error"]
    assert load_results_raw(str(tmp_path), db.require_workspace_id())["photos"][0]["mask_path"] is None
    calls["detection"].clear()
    calls["segmentation"].clear()
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["ok"] and result["review_refresh"] == {"status": "complete", "photo_ids": [ids[0]]}
    assert calls == {"detection": [], "segmentation": []}
    assert load_results_raw(str(tmp_path), db.require_workspace_id())["photos"][0]["selection_eligible"]


def test_read_refresh_keeps_a_new_generation_queued_during_publication(retry_library, tmp_path, monkeypatch):
    from pipeline import load_results_raw
    from pipeline_locks import acquire_workspace_regroup
    from services import review_refresh, saved_review
    _, db, ids, _ = retry_library
    ws = db.require_workspace_id()
    review_refresh.queue_refresh(str(tmp_path), ws, [ids[0]])
    before = review_refresh.pending_refresh(str(tmp_path), ws)
    runs = []
    def refresh(reader, data, photo_ids, effective):
        runs.append(photo_ids)
        data["refreshed"] = len(runs)
        if len(runs) == 1:
            review_refresh.queue_refresh(str(tmp_path), ws, [ids[0]])
    monkeypatch.setattr(saved_review, "refresh_selected_suggestions", refresh)
    data = _stale_review(ids)
    with acquire_workspace_regroup(ws):
        review_refresh.refresh_pending(db, data, str(tmp_path), {})
        queued = review_refresh.pending_refresh(str(tmp_path), ws)
        assert queued and queued != before
        review_refresh.refresh_pending(db, data, str(tmp_path), {})
    assert runs == [[ids[0]], [ids[0]]]
    assert load_results_raw(str(tmp_path), ws)["refreshed"] == 2
    assert review_refresh.pending_refresh(str(tmp_path), ws) == {}


def test_pause_during_segmentation_releases_photo_lock_before_waiting(retry_library, monkeypatch):
    import masking
    from pipeline_locks import acquire_photo_mask
    from wait import wait_for_job_via_client

    app, db, ids, calls = retry_library
    client = app.test_client()
    original = masking.generate_mask

    def pause_once(*args, **kwargs):
        monkeypatch.setattr(masking, "generate_mask", original)
        job = next(j for j in app._job_runner.list_jobs() if j["type"] == "analysis-retry")
        assert app._job_runner.pause_job(job["id"])
        return original(*args, **kwargs)

    monkeypatch.setattr(masking, "generate_mask", pause_once)
    job_id = client.post("/api/photos/analysis-retry", json={"photo_ids": ids[:2]}).json["job_id"]
    try:
        paused = wait_for_job_via_client(client, job_id, terminal=("paused",), timeout=10)
        assert paused["progress"]["current"] == 1
        assert len(calls["detection"]) == 1
        lock = acquire_photo_mask(ids[0])
        assert lock.acquire(blocking=False)
        lock.release()
        assert app._job_runner.resume_job(job_id)
        assert wait_for_job_via_client(client, job_id)["status"] == "completed"
        assert len(calls["detection"]) == 2
    finally:
        app._job_runner.cancel_job(job_id)


def test_api_partial_cancel_persists_refreshed_outcomes(retry_library, tmp_path, monkeypatch):
    from pipeline import load_results_raw, save_results_raw
    from services import analysis_retry
    from wait import wait_for_job_via_client
    app, db, ids, _ = retry_library
    save_results_raw(_stale_review(ids), str(tmp_path), db.require_workspace_id())
    entered, release = threading.Event(), threading.Event()
    original = analysis_retry.retry_detection
    def gate_second(reader, pid, checkpoint, **kwargs):
        if pid == ids[1]:
            entered.set()
            assert release.wait(synchronization_timeout(5))
            checkpoint()
        return original(reader, pid, checkpoint, **kwargs)
    monkeypatch.setattr(analysis_retry, "retry_detection", gate_second)
    client = app.test_client()
    response = client.post("/api/photos/analysis-retry", json={"photo_ids": ids[:2]})
    job_id = response.json["job_id"]
    try:
        assert entered.wait(synchronization_timeout(5))
        assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    finally:
        release.set()
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    assert job["status"] == "cancelled"
    assert job["result"]["review_refresh"] == {"status": "complete", "photo_ids": [ids[0]]}
    saved = load_results_raw(str(tmp_path), db.require_workspace_id())
    assert saved["photos"][0]["selection_eligible"] and saved["photos"][0]["mask_path"]
    assert saved["photos"][1]["mask_path"] is None


def test_refresh_only_write_failure_is_explicit_for_another_no_inference_retry(retry_library, tmp_path, monkeypatch):
    from pipeline import load_results_raw, save_results_raw
    from services import saved_review
    _, db, ids, calls = retry_library
    execute(db, [ids[0]], tmp_path)
    save_results_raw(_stale_review(ids), str(tmp_path), db.require_workspace_id())
    job = {"id": "refresh-only-failure", "progress": {}, "errors": []}
    effective = db.get_effective_config({"pipeline": {"sam2_variant": "sam2-small", "eye_detect_enabled": False}})
    def fail_refresh(*args):
        raise OSError("saved suggestions not writable")
    calls["detection"].clear()
    calls["segmentation"].clear()
    with monkeypatch.context() as patch:
        patch.setattr(saved_review, "refresh_selected_suggestions", fail_refresh)
        with pytest.raises(OSError, match="suggestions not writable"):
            run_retry(Context(db), job, [ids[0]], effective, str(tmp_path))
    assert job["result"]["ok"] is False
    assert job["result"]["review_refresh"] == {"status": "failed", "photo_ids": [ids[0]], "error": "saved suggestions not writable"}
    result, _ = execute(db, [ids[0]], tmp_path)
    assert result["ok"] and result["review_refresh"]["status"] == "complete"
    assert calls == {"detection": [], "segmentation": []}
    assert load_results_raw(str(tmp_path), db.require_workspace_id())["photos"][0]["selection_eligible"]


def test_wrong_trunk_correction_reanalyzes_only_corrected_animal_and_is_undoable(retry_library, tmp_path, monkeypatch):
    """DSC_5284 regression: a retained trunk must not score a manually located bird."""
    from services import detection_store
    from subjects import payload

    app, db, ids, calls = retry_library
    pid, sibling = ids[:2]
    trunk_box = dict(x=.00049, y=.35610, w=.36484, h=.64185)
    bird_box = dict(x=.43, y=.34, w=.09, h=.12)
    trunk, weak_bird = detection_store.write_detection_batch(db, pid, "megadetector-v6", original_frame_detections(tmp_path / db.photos.get(pid)["filename"], [
        {"box": trunk_box, "confidence": .2207, "category": "animal"},
        {"box": bird_box, "confidence": .05, "category": "animal"},
    ]))
    assert payload(db, pid)["primary_detection_id"] == trunk
    execute(db, [pid], tmp_path)
    original = dict(db.conn.execute('SELECT * FROM photos WHERE id=?', (pid,)).fetchone())
    assert original['mask_path'] is not None
    from pipeline import load_results_raw, save_results_raw
    results_dir = str(Path(db.job_history.catalog_file()).parent)
    save_results_raw({'photos': [{'id': photo_id, 'flag': 'none', 'rating': 0,
                                'label': 'REJECT', 'subject_tenengrad': 999} for photo_id in ids],
                      'encounters': [{'photo_ids': ids, 'bursts': [{'photo_ids': ids}],
                                      'species_confirmed': True}], 'summary': {}},
                     results_dir, db.require_workspace_id())
    client = app.test_client()
    frame_token = client.get(f'/photos/{pid}/preview?view=subject&size=1920').headers['X-Vireo-Subject-Frame']
    response = client.put(f'/api/photos/{pid}/subjects/reviewer-box', json={
        "box": bird_box, "source": "gpt-6.1-sol", "reason": "The retained trunk does not contain the bird",
        "frame_token": frame_token,
    })
    assert response.status_code == 200
    saved = load_results_raw(results_dir, db.require_workspace_id())
    cached = next(photo for photo in saved['photos'] if photo['id'] == pid)
    assert cached['label'] == 'REVIEW' and cached['subject_tenengrad'] is None
    assert saved['encounters'][0]['species_confirmed']
    selected = response.json['primary_detection_id']
    assert selected not in (trunk, weak_bird)
    assert response.json['selection'] == 'manual'
    corrected = db.conn.execute('SELECT * FROM photos WHERE id=?', (pid,)).fetchone()
    assert corrected['mask_path'] is None and corrected['subject_tenengrad'] is None
    assert corrected['eye_x'] is None and corrected['quality_score'] is None
    assert explain_selected(db, [pid], db.get_effective_config({}))['photos'][0]['eligible'] is False
    prompts = []

    def corrected_mask(image, box, variant):
        prompts.append(box)
        pixels = np.zeros((image.height, image.width), bool)
        pixels[27:37, 43:52] = True
        return pixels

    monkeypatch.setattr('masking.generate_mask', corrected_mask)
    result, _ = execute(db, [pid], tmp_path)
    assert result['photos'][0]['status'] == 'complete'
    assert result['photos'][0]['stages_run'] == ['segmentation', 'quality']
    assert prompts == [bird_box] and calls['detection'] == []
    mask = db.masks_features.get_mask(pid, 'sam2-small')
    assert mask['detector_model'] == 'reviewer-selected'
    assert {key: mask['prompt_' + key] for key in 'xywh'} == bird_box
    assert db.conn.execute('SELECT mask_path FROM photos WHERE id=?', (sibling,)).fetchone()[0] is None
    assert db.photos.get(pid)['flag'] == original['flag']
    assert db.photos.get(pid)['rating'] == original['rating']
    assert client.post('/api/undo').status_code == 200
    assert payload(db, pid)['primary_detection_id'] == trunk
    assert db.conn.execute('SELECT mask_path FROM photos WHERE id=?', (pid,)).fetchone()[0] is None  # never project the bird mask onto the trunk
    assert client.post('/api/redo').status_code == 200
    assert payload(db, pid)['primary_detection_id'] == selected
    assert explain_selected(db, [pid], db.get_effective_config({}))['photos'][0]['eligible'] is False
    result, _ = execute(db, [pid], tmp_path)
    assert result['photos'][0]['status'] == 'complete'
    assert prompts == [bird_box, bird_box]


@pytest.mark.parametrize("changed", [False, True])
def test_selected_retry_checks_click_identity_after_lock(retry_library, tmp_path, monkeypatch, changed):
    from contextlib import contextmanager

    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    from services import analysis_retry

    _, db, ids, calls = retry_library
    pid = ids[0]
    select_reviewer_box(db, pid, {"x": .1, "y": .1, "w": .2, "h": .2})
    expected = db.subjects.choice(pid)["detection_id"]
    db.commit()
    original = analysis_retry._photo_lock

    @contextmanager
    def queued_lock(photo_id, checkpoint):
        if changed:
            select_reviewer_box(db, pid, {"x": .6, "y": .1, "w": .2, "h": .2})
            db.commit()
        with original(photo_id, checkpoint):
            yield

    monkeypatch.setattr(analysis_retry, "_photo_lock", queued_lock)
    job = {"id": "selected-retry", "progress": {}, "errors": []}
    effective = db.get_effective_config({"pipeline": {"eye_detect_enabled": False}})
    result = run_retry(Context(db), job, [pid], effective, str(tmp_path), expected_primary_detection_id=expected)
    assert not calls["detection"]
    if changed:
        assert not result["ok"]
        assert "Primary subject changed" in result["photos"][0]["error"]
        assert not calls["segmentation"]
        assert db.conn.execute("SELECT mask_path FROM photos WHERE id=?", (pid,)).fetchone()[0] is None
    else:
        assert result["ok"]
        assert len(calls["segmentation"]) == 1




def test_selected_retry_rejects_complete_replacement(retry_library, tmp_path):
    from reviewer_helpers import confirmed_reviewer_box as select_reviewer_box
    from services.analysis_retry import _selected_detection

    _, db, ids, calls = retry_library
    pid = ids[0]
    effective = db.get_effective_config({"pipeline": {"eye_detect_enabled": False}})
    select_reviewer_box(db, pid, {"x": .1, "y": .1, "w": .2, "h": .2})
    clicked = _selected_detection(db, pid, effective)["id"]
    select_reviewer_box(db, pid, {"x": .6, "y": .1, "w": .2, "h": .2})
    db.commit()
    assert execute(db, [pid], tmp_path)[0]["ok"]
    assert explain_selected(db, [pid], effective)["photos"][0]["required_stages"] == []
    before = dict(db.conn.execute("SELECT * FROM photos WHERE id=?", (pid,)).fetchone())
    calls["detection"].clear()
    calls["segmentation"].clear()
    result = run_retry(Context(db), {"id": "stale-complete", "progress": {}, "errors": []},
                       [pid], effective, str(tmp_path), expected_primary_detection_id=clicked)
    assert result["photos"][0]["status"] == "failed"
    assert "Primary subject changed" in result["photos"][0]["error"]
    assert calls == {"detection": [], "segmentation": []}
    assert dict(db.conn.execute("SELECT * FROM photos WHERE id=?", (pid,)).fetchone()) == before


def test_selected_retry_missing_subject_does_not_run_replacement_detection(retry_library, tmp_path):
    _, db, ids, calls = retry_library
    effective = db.get_effective_config({})
    result = run_retry(Context(db), {"id": "missing-subject", "progress": {}, "errors": []},
                       ids[:1], effective, str(tmp_path), expected_primary_detection_id=123)
    assert result["photos"][0]["status"] == "failed"
    assert calls == {"detection": [], "segmentation": []}


def test_cancel_inside_box_refresh_tracks_already_published_features(retry_library, tmp_path, monkeypatch):
    from pipeline import load_results_raw, save_results_raw
    from services.review_refresh import pending_refresh
    from subjects import payload

    _, db, ids, _ = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)
    expected = payload(db, pid)["primary_detection_id"]
    save_results_raw(_stale_review(ids), str(tmp_path), db.require_workspace_id())
    cancelled = False

    def cancel_box_analysis(worker, photo_id, path, *, detection_id, force, checkpoint, validate_publication):
        nonlocal cancelled
        assert photo_id == pid and detection_id == expected and force
        assert worker.masks_features.get_mask(pid, "sam2-small") is not None
        assert not worker.in_transaction
        cancelled = True
        checkpoint()

    monkeypatch.setattr("subjects.analyze_photo", cancel_box_analysis)
    effective = db.get_effective_config({"pipeline": {"sam2_variant": "sam2-small", "eye_detect_enabled": False}})
    job = {"id": "cancel-box-refresh", "progress": {}, "errors": []}
    with pytest.raises(JobCancelled):
        run_retry(Context(db, cancel=lambda: cancelled), job, [pid], effective, str(tmp_path),
                  expected_primary_detection_id=expected)
    assert job["result"]["review_refresh"] == {"status": "complete", "photo_ids": [pid]}
    saved = load_results_raw(str(tmp_path), db.require_workspace_id())
    first = next(photo for photo in saved["photos"] if photo["id"] == pid)
    assert first["selection_eligible"] and first["mask_path"] and first["subject_tenengrad"] is not None
    assert pending_refresh(str(tmp_path), db.require_workspace_id()) == {}


@pytest.mark.parametrize("change", ["primary", "visibility"])
def test_box_refresh_rechecks_pinned_subject_and_visibility_at_publication(retry_library, tmp_path, monkeypatch, change):
    import subjects

    _, db, ids, _ = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)
    expected = subjects.payload(db, pid)["primary_detection_id"]
    before = db.subjects.analysis(expected)
    original = subjects.analyze_image

    def measure_then_change(image, detections):
        results = original(image, detections)
        if change == "primary":
            confirmed_reviewer_box(db, pid, {"x": .6, "y": .1, "w": .2, "h": .2})
            db.commit()
        else:
            folder_id = db.photos.get(pid)["folder_id"]
            workspace_folders.remove_workspace_folder(db, db.require_workspace_id(), folder_id)
        return results

    monkeypatch.setattr(subjects, "analyze_image", measure_then_change)
    effective = db.get_effective_config({"pipeline": {"sam2_variant": "sam2-small", "eye_detect_enabled": False}})
    job = {"id": "changed-during-box-measurement", "progress": {}, "errors": []}
    result = run_retry(Context(db), job, [pid], effective, str(tmp_path),
                       expected_primary_detection_id=expected)
    assert not result["ok"]
    message = "Primary subject changed" if change == "primary" else "no longer visible"
    assert message in result["photos"][0]["error"]
    assert db.subjects.analysis(expected) == before


def test_analyze_subjects_without_boxes_explains_skip(retry_library):
    from vireo.tests.wait import wait_for_job_via_client

    app, _, ids, _ = retry_library
    pid = ids[0]
    client = app.test_client()
    launched = client.post(f"/api/photos/{pid}/subjects/analyze", json={}).get_json()
    job = wait_for_job_via_client(client, launched["job_id"])
    assert job["progress"]["current"] == job["progress"]["total"] == 1
    assert job["result"]["photos"] == [{"photo_id": pid, "status": "skipped", "reason": "no_retained_subjects"}]


def test_quality_only_work_rechecks_mask_owner(retry_library, tmp_path):
    from services.analysis_retry import retry_features

    _, db, ids, calls = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)
    before = db.masks_features.get_mask(pid, "sam2-small")
    db.conn.execute("UPDATE photo_masks SET detector_model='other-subject' WHERE photo_id=?", (pid,))
    db.commit()
    calls["segmentation"].clear()
    retry_features(db, pid, db.get_effective_config({}), str(tmp_path), lambda: None, quality_only=True)
    after = db.masks_features.get_mask(pid, "sam2-small")
    assert calls["segmentation"] == ["sam2-small"]
    assert after["path"] != before["path"] and after["detector_model"] == before["detector_model"]


def test_quality_retry_replaces_a_mask_with_different_framing(retry_library, tmp_path):
    from services.analysis_retry import retry_features

    _, db, ids, calls = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)
    previous = db.masks_features.get_mask(pid, "sam2-small")["path"]
    Image.new("L", (100, 56), 255).save(previous)
    calls["segmentation"].clear()

    retry_features(db, pid, db.get_effective_config({}), str(tmp_path), lambda: None, quality_only=True)
    current = db.masks_features.get_mask(pid, "sam2-small")["path"]
    assert current != previous
    assert calls["segmentation"] == ["sam2-small"]
    with Image.open(current) as mask:
        assert mask.size == (100, 80)
        assert mask.info["vireo_mask_frame"] == "camera_rendered"


@pytest.mark.parametrize("count", [2, 3])
def test_overlapping_reviewer_regions_keep_independent_evidence(retry_library, tmp_path, monkeypatch, count):
    from subjects import analyze_photo

    app, db, photos, _ = retry_library
    pid = photos[0]
    source = tmp_path / "duck-0.jpg"
    effective = db.get_effective_config({"pipeline": {"eye_detect_enabled": True}})
    monkeypatch.setattr("subject_analysis.measure_eye", lambda db, pid, detection, *args:
                        {"eye_status": "measured", "eye_x": detection["box_x"] + .05, "eye_y": .3,
                         "eye_conf": .9, "eye_tenengrad": 50.})
    client = app.test_client()
    url = f"/api/photos/{pid}/subjects/reviewer-box"
    token = client.get(f"/photos/{pid}/preview?view=subject&size=1920").headers["X-Vireo-Subject-Frame"]
    def segment(image, box, variant):
        mask = np.zeros((image.height, image.width), bool)
        left = round(image.width * box["x"])
        mask[16:55, left:left + 28] = True
        return mask

    monkeypatch.setattr("masking.generate_mask", segment)
    keys = {}
    region_ids = []
    evidence = {}
    for index in range(count):
        box = dict(x=.1 + index * .15, y=.2, w=.35, h=.5)
        result = client.put(url, json={"box": box, "frame_token": token, "source": "field-review"})
        assert result.status_code == 200
        did = result.json["primary_detection_id"]
        region_ids.append(did)
        job = {"id": "reviewer-retry", "progress": {}, "errors": []}
        report = run_retry(Context(db), job, [pid], effective, str(tmp_path), expected_primary_detection_id=did)
        assert report["ok"], report["errors"]
        keys[did], = db.conn.execute("SELECT source_key FROM subject_ranking_analysis WHERE detection_id=?", (did,)).fetchone()
        measured = db.subjects.ranking_analysis(did, keys[did])
        assert measured["mask_png"].startswith(b"\x89PNG")
        assert measured["features"]["eye_x"] == box["x"] + .05
        evidence[did] = dict(db.subjects.analysis(did)), measured

    def reload():
        return {s["id"]: s for s in client.get(f"/api/photos/{pid}/subjects").json["subjects"]}

    assert set(reload()) == set(region_ids)
    assert len({analysis["mask_png"] for _, analysis in evidence.values()}) == count
    chosen, edited = region_ids[:2]
    assert client.put(f"/api/photos/{pid}/primary-subject", json={"detection_id": chosen}).status_code == 200
    assert client.post("/api/undo").status_code == 200
    assert reload()[region_ids[-1]]["is_primary"]
    assert client.post("/api/redo").status_code == 200
    for did in region_ids:
        assert (dict(db.subjects.analysis(did)), db.subjects.ranking_analysis(did, keys[did])) == evidence[did]

    edit = dict(operation="edit", detection_id=edited, revision=reload()[edited]["revision"],
                box=dict(x=.3, y=.24, w=.36, h=.5), frame_token=token)
    assert client.put(url, json=edit).json["edit_id"]
    assert client.put(url, json=edit).status_code == 409
    assert reload()[chosen]["is_primary"]
    current = reload()[edited]
    assert client.put(f"/api/photos/{pid}/primary-subject", json={"detection_id": edited}).status_code == 200
    stale = run_retry(Context(db), {"id": "stale-box", "progress": {}, "errors": []}, [pid], effective,
                      str(tmp_path), expected_primary_detection_id=edited, expected_reviewer_revision=edit["revision"])
    assert not stale["ok"] and "box changed" in stale["errors"][0]["error"]
    assert current["revision"] != edit["revision"]
    assert client.post("/api/undo").status_code == 200
    assert db.subjects.ranking_analysis(edited, keys[edited]) is None
    assert analyze_photo(db, pid, str(source)) == 1
    remove = dict(operation="remove", detection_id=edited, revision=reload()[edited]["revision"])
    assert client.put(url, json=remove).json["edit_id"]
    assert set(reload()) == set(region_ids) - {edited}
    assert client.put(url, json=remove).status_code == 409
    assert client.post("/api/undo").status_code == 200
    assert reload()[edited]["box_x"] == edit["box"]["x"]
    assert client.post("/api/undo").status_code == 200
    assert reload()[edited]["box_x"] == .25
    assert set(reload()) == set(region_ids)
    assert analyze_photo(db, pid, str(source)) == 1
    for did in set(region_ids) - {edited}:
        assert (dict(db.subjects.analysis(did)), db.subjects.ranking_analysis(did, keys[did])) == evidence[did]


@pytest.mark.parametrize("legacy", [True, False])
def test_quality_retry_requires_original_weights_for_comparison(retry_library, tmp_path, legacy):
    _, db, ids, calls = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)
    if legacy:
        db.conn.execute("UPDATE photo_masks SET comparison_inputs=NULL WHERE photo_id=?", (pid,))
    else:
        (tmp_path / "mask_decoder.onnx").write_bytes(b"replacement model weights")
    db.conn.execute("DELETE FROM subject_ranking_analysis")
    db.conn.execute("UPDATE photos SET subject_clip_low=NULL WHERE id=?", (pid,))
    db.commit()
    calls["segmentation"].clear()
    result, _ = execute(db, [pid], tmp_path)
    assert result["ok"] and not calls["segmentation"]
    assert db.masks_features.get_mask(pid, "sam2-small")["comparison_inputs"] is None
    assert not db.conn.execute("SELECT 1 FROM subject_ranking_analysis").fetchone()


@pytest.mark.parametrize("error", [SyntaxError, Image.DecompressionBombError])
def test_selected_cache_decoder_failure_is_unusable(retry_library, tmp_path, monkeypatch, error):
    from subject_readiness import usable_selected_analysis

    _, db, ids, _ = retry_library
    execute(db, [ids[0]], tmp_path)
    did, key, _, _ = _damage_cached_quality(db, ids[0], invalid=False)
    analysis = db.subjects.ranking_analysis(did, key)

    def fail_decode(*args, **kwargs):
        raise error("unreadable cached PNG")

    monkeypatch.setattr(Image, "open", fail_decode)
    assert not usable_selected_analysis(analysis)


def test_pinned_quality_retry_publishes_selected_evidence_with_legacy_mask(retry_library, tmp_path):
    from services.analysis_retry import retry_features
    from subject_readiness import usable_selected_analysis

    _, db, ids, calls = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)
    did, key = db.conn.execute("SELECT detection_id,source_key FROM subject_ranking_analysis").fetchone()
    db.conn.execute("DELETE FROM subject_ranking_analysis")
    db.conn.execute("UPDATE photo_masks SET comparison_inputs=NULL WHERE photo_id=?", (pid,))
    db.commit()
    calls["segmentation"].clear()
    retry_features(db, pid, db.get_effective_config({}), str(tmp_path), lambda: None,
                   quality_only=True, expected_primary_detection_id=did)
    assert calls["segmentation"] == ["sam2-small"]
    assert usable_selected_analysis(db.subjects.ranking_analysis(did, key))


def test_explicit_retry_replaces_a_saved_no_subject_result(retry_library, tmp_path):
    _, db, ids, calls = retry_library
    pid = ids[0]
    execute(db, [pid], tmp_path)
    did = db.subjects.primary_state(pid)["detection_id"]
    db.masks_features.record_segmentation_miss(pid, did, "sam2-small", None)
    db.commit()
    calls["detection"].clear()
    calls["segmentation"].clear()

    result, _ = execute(db, [pid], tmp_path)

    assert result["photos"][0]["stages_run"] == ["segmentation", "quality"]
    assert calls == {"detection": [], "segmentation": ["sam2-small"]}
    assert result["readiness"]["photos"][0]["eligible"]
    assert db.masks_features.segmentation_miss(pid, did, "sam2-small") is None


def test_retry_from_import_queue_only_processes_the_selected_missing_frame(retry_library):
    import pipeline
    from wait import wait_for_job_via_client

    app, db, ids, calls = retry_library
    client = app.test_client()
    ws = db.require_workspace_id()
    collection = db.collections.add_import("Queue", ids)
    db.commit()
    pipeline.save_results_raw({"photos": [{"id": pid, "label": "REVIEW"} for pid in ids],
                               "encounters": [{"photo_ids": ids, "bursts": [{"photo_ids": ids}]}], "summary": {}},
                              str(Path(db._db_path).parent), ws)
    scope = {"expected_workspace_id": ws, "run_key": "queue"}
    endpoint = "/api/review/imports"
    assert client.post(endpoint, json={**scope, "collection_ids": [collection], "tasks": ["quality"]}).status_code == 200
    query = {**scope, "task": "quality"}
    group, = client.get(endpoint + "/queue", query_string=query).json["groups"]
    evidence = client.get(endpoint + "/queue", query_string={**query, "group_key": group["key"]}).json["evidence"]
    assert set(evidence["retryable_ids"]) == set(ids)
    request = {"photo_ids": ids[1:2], "expected_workspace_id": ws, "import_review": {
        "run_key": "queue", "task": "quality", "group_key": group["key"], "evidence_version": evidence["version"]}}
    response = client.post("/api/photos/analysis-retry", json=request)
    assert response.status_code == 200, response.data
    job = wait_for_job_via_client(client, response.json["job_id"], wait_for_history=True)
    assert job["status"] == "completed", job["result"]
    assert calls["detection"] == ["duck-1.jpg"]
    assert client.post("/api/photos/analysis-retry", json=request).status_code == 409
    current = client.get(endpoint + "/queue", query_string=query).json
    assert current["counts"]["missing_subjects"] == 2 and current["revision"] == 0
    assert all(db.photos.get(pid)["flag"] == "none" for pid in ids)


def test_queue_reports_a_provisional_leader_only_for_a_complete_comparison(retry_library, tmp_path):
    import pipeline

    app, db, ids, _ = retry_library
    client = app.test_client()
    ws = db.require_workspace_id()
    selected = ids[:2]
    collection = db.collections.add_import("Selection", selected)
    db.commit()
    result, _ = execute(db, selected, tmp_path)
    assert result["ok"]
    scope = {"expected_workspace_id": ws, "run_key": "compare"}
    endpoint = "/api/review/imports"
    response = client.post(endpoint, json={**scope, "collection_ids": [collection], "tasks": ["quality", "species"]})
    assert response.status_code == 200

    def compare(members, task="quality"):
        pipeline.save_results_raw({"encounters": [{"photo_ids": ids, "bursts": [{"photo_ids": members}]}]},
                                  str(Path(db._db_path).parent), ws)
        query = {**scope, "task": task}
        group, = client.get(endpoint + "/queue", query_string=query).json["groups"]
        data = client.get(endpoint + "/queue", query_string={**query, "group_key": group["key"]})
        assert data.status_code == 200, data.data
        assert [frame["id"] for frame in data.json["evidence"]["frames"]] == selected
        return data.json["evidence"]

    whole = compare(selected)
    assert whole["incomplete_ids"] == []
    assert whole["comparison"]["ranking_status"] == "provisional"
    assert whole["comparison"]["ranked_candidate_id"] in selected
    assert all(f["focus_crop_mask_url"] for f in compare(selected, "species")["frames"])
    part = compare(ids)
    assert part["comparison"]["incomplete"]
    assert part["comparison"]["ranked_candidate_id"] is None
    assert all(db.photos.get(pid)["flag"] == "none" for pid in ids)
