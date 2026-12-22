"""Burst and point proposals use camera coordinates and require explicit review."""

from contextlib import nullcontext

import numpy as np
import pytest
import subject_discovery as discovery
from library_setup import unlink_library_folders
from PIL import Image
from reviewer_helpers import confirmed_reviewer_box, original_frame_detections
from services import detection_store, photo_ingest, workspace_folders
from subject_tracking import track
from subjects import payload, retained
from wait import wait_for_job_via_client

BOX = {"x": .25, "y": .25, "w": .2, "h": .4}


def frame(offset=0):
    pixels = np.zeros((120, 240), np.uint8)
    pixels[30:78, 60+offset:108+offset] = np.random.default_rng(42).integers(0, 255, (48, 48))
    return pixels


def test_reversible_motion_and_distractors():
    seed = frame()
    assert track(seed, frame(24), BOX) == pytest.approx(dict(BOX, x=.35))
    assert track(seed, frame(-24), BOX) == pytest.approx(dict(BOX, x=.15))
    assert track(seed, np.zeros_like(seed), BOX) is None
    assert track(seed, seed.T, BOX) is None
    assert track(seed, np.maximum(frame(25), frame(-25)), BOX) is None
    # Identical surroundings with the interior gone cannot carry a proposal.
    gone = seed.copy()
    gone[42:66, 72:96] = 0
    assert track(seed, gone, BOX) is None


@pytest.fixture
def burst(app_and_db, tmp_path):
    app, db = app_and_db
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Birds")
    ids = []
    for index, (offset, ms) in enumerate([(-24, 0), (0, 50), (24, 100), (12, 800)]):
        path = tmp_path / f"f{index}.png"
        Image.fromarray(frame(offset)).convert("RGB").save(path)
        ids.append(photo_ingest.add_photo(db, folder, path.name, ".png", path.stat().st_size,
            path.stat().st_mtime, timestamp=f"2026-10-01T10:00:00.{ms:03d}"))
    confirmed_reviewer_box(db, ids[1], BOX)
    db.commit()
    return app.test_client(), db, ids


def run(client, db, pid, mode="burst", **overrides):
    body = {"mode": mode, "workspace_id": db.catalog_key}
    if mode == "burst":
        subject = payload(db, pid)["subjects"][0]
        body.update(detection_id=subject["id"], revision=subject.get("revision"))
    response = client.post(f"/api/photos/{pid}/subjects/search", json={**body, **overrides})
    assert response.status_code == 200, response.json
    return wait_for_job_via_client(client, response.json["job_id"])


def test_both_directions_gap_preview_confirmation_and_undo(burst):
    client, db, (earlier, seed, later, distant) = burst
    job = run(client, db, seed)
    assert job["status"] == "completed", job["errors"]
    result = job["result"]
    assert result["checked"] == 2 and not result["skipped"]
    first, second = result["proposals"]
    assert [first["photo_id"], second["photo_id"]] == [earlier, later]
    assert first["box"] == pytest.approx(dict(BOX, x=.15))
    assert all(not retained(db, pid) for pid in (earlier, later, distant))
    original = client.get(f"/photos/{earlier}/preview?view=subject&size=1920")
    assert original.headers["X-Vireo-Subject-Frame-Id"] == first["frame_id"]
    request = dict(box=first["box"], expected_subject_state=first["subject_state"],
                   frame_token=original.headers["X-Vireo-Subject-Frame"])
    url = f"/api/photos/{earlier}/subjects/reviewer-box"
    assert client.put(url, json=request).status_code == 200
    assert client.put(url, json=request).status_code == 409
    assert len(retained(db, earlier)) == 1
    assert [p["photo_id"] for p in run(client, db, seed)["result"]["proposals"]] == [later]
    assert client.post("/api/undo").status_code == 200
    assert not retained(db, earlier)


def test_stale_anchor_wrong_workspace_and_offline_neighbor(burst, tmp_path):
    client, db, (earlier, seed, later, _) = burst
    url = f"/api/photos/{seed}/subjects/search"
    for data in (None, {}, {"mode": "burst", "workspace_id": db.catalog_key, "detection_id": True}):
        assert client.post(url, json=data).status_code == 400
    assert client.post(url, json={"mode": "photo", "workspace_id": -1}).status_code == 409
    assert run(client, db, seed, revision="edited")["status"] == "failed"
    (tmp_path / "f0.png").unlink()
    result = run(client, db, seed)["result"]
    assert result["skipped"][0]["photo_id"] == earlier
    assert result["checked"] == 1 and result["proposals"][0]["photo_id"] == later
    Image.new("RGB", (240, 120), "blue").save(tmp_path / "f1.png")
    assert run(client, db, seed)["status"] == "failed"


def test_search_from_detector_and_find_secondary_without_replacing_primary(burst, tmp_path, monkeypatch):
    client, db, (_, seed, later, _) = burst
    extra = dict(BOX, x=.70)
    detection_store.write_detection_batch(db, later, "megadetector-v6", original_frame_detections(
        tmp_path / "f2.png", [{"box": extra, "confidence": .9, "category": "animal"}]))
    monkeypatch.setattr(discovery, "discover", lambda *args: [extra, dict(BOX, x=.35)])
    primary = retained(db, later)[0]["id"]
    result = run(client, db, later, mode="photo")["result"]
    assert len(result["proposals"]) == 1
    assert result["proposals"][0]["method"] == "burst"
    assert retained(db, later)[0]["id"] == primary
    assert len(retained(db, seed)) == 1
    assert run(client, db, later)["status"] == "completed"


def test_discovery_deduplicates_masks_ranks_against_background_and_caches(monkeypatch, tmp_path):
    import classifier
    import classifier_cache
    import masking
    import models
    from focus_point import FocusArea

    calls = []
    model = dict(model_type="bioclip", model_str="test", weights_path=str(tmp_path))
    monkeypatch.setattr(models, "get_active_model", lambda: model)
    monkeypatch.setattr(masking, "sam_generation", lambda variant: "local")
    monkeypatch.setattr(classifier, "_embedding_is_cached", lambda *args: True)
    monkeypatch.setattr(discovery, "_point_boxes", lambda *args: [
        (.9, BOX), (.88, dict(BOX, x=.26)), (.72, dict(BOX, x=.7))])

    class Classifier:
        def classify(self, image, threshold):
            calls.append(image.size)
            return [dict(raw_score=.6, background_score=.59 if len(calls) % 2 else .22)]

    monkeypatch.setattr(classifier_cache, "acquire_cached_classifier", lambda **kwargs: nullcontext(Classifier()))
    image = Image.new("RGB", (120, 80))
    def search(identity, labels=None):
        return discovery.discover(image, identity, None, "sam2-small", lambda: None, lambda: False, labels, lambda *args: None)
    assert search("frame") == [dict(BOX, x=.7)]
    assert search("frame") == [dict(BOX, x=.7)]
    assert len(calls) == 2
    search("changed")
    search("changed", ["other"])
    assert len(calls) == 6
    assert len(discovery._prompts(None)) == 9
    assert len(discovery._prompts(FocusArea(.25, .25, .1, .1))) == 18
    assert discovery._mask_box(np.zeros((100, 100))) is None
    assert discovery._mask_box(frame()) is not None


def test_never_cross_hidden_frame(burst):
    from services.subject_search import _neighbors

    _, db, (first, _, last, _) = burst
    unlink_library_folders(db)
    workspace = db.catalog_key
    db.conn.executemany("INSERT INTO workspace_photos(workspace_id, photo_id) VALUES (?, ?)",
                        [(workspace, first), (workspace, last)])
    db.commit()
    db.verify_catalog_key(workspace)
    assert list(_neighbors(db, first, True)) == []
    assert list(_neighbors(db, last, False)) == []


def test_nearby_recovery_without_models_and_rejected_box(burst, monkeypatch):
    import models
    from services import subject_verdicts

    client, db, (_, seed, later, _) = burst
    monkeypatch.setattr(models, "get_active_model", lambda: None)
    result = run(client, db, later, mode="photo")["result"]
    assert "BioCLIP" in result["warning"]
    assert result["proposals"][0]["method"] == "burst"
    confirmed_reviewer_box(db, later, result["proposals"][0]["box"])
    subject_verdicts.set_subject_verdict(db, retained(db, later)[0]["id"], "not_animal")
    db.commit()
    assert later not in [p["photo_id"] for p in run(client, db, seed)["result"]["proposals"]]


def test_search_encodes_once_and_cancels_between_point_queries(monkeypatch):
    from types import SimpleNamespace

    import masking
    import onnx_runtime
    import pipeline_locks

    calls = []
    encoder = SimpleNamespace(get_inputs=lambda: [SimpleNamespace(name="image")],
                              run=lambda *args: calls.append("encode"))
    def decode(outputs, inputs):
        calls.append("decode")
        return [frame()[None, None, :, :], np.array([[.9]])]

    decoder = SimpleNamespace(run=decode)
    monkeypatch.setattr(masking, "_get_sam2_sessions", lambda variant: (encoder, decoder, "generation"))
    monkeypatch.setattr(masking, "_sam2_decoder_inputs", lambda *args: {})
    monkeypatch.setattr(onnx_runtime, "preprocess_image", lambda *args, **kwargs: None)
    monkeypatch.setattr(pipeline_locks, "acquire_inference_resources", lambda session: nullcontext())

    def checkpoint():
        if calls.count("decode") == 3:
            raise InterruptedError

    with pytest.raises(InterruptedError):
        discovery._point_boxes(Image.new("RGB", (240, 120)), discovery._prompts(None),
                               "sam2-small", checkpoint, lambda *args: None)
    assert calls == ["encode", "decode", "decode", "decode"]
