"""Description search can index photos without a classifier run."""

import threading

import classifier
import image_loader
import models
import numpy as np
import pytest
import text_encoder
from PIL import Image
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client

SETUP = "/api/visual-search/setup"
START = "/api/jobs/visual-index"
VIEW = {"version": 1, "source": {"kind": "library"}, "visual": {"prompt": "bird"}}
VECTOR = np.array([1, 0], dtype=np.float32)


@pytest.fixture
def library(app_and_db, monkeypatch):
    app, db = app_and_db
    installed = [{"id": models.DEFAULT_MODEL_ID, "model_type": "timm", "name": "iNat21", "downloaded": True}]
    downloads = []

    def download(model_id, progress_callback):
        progress_callback("image_encoder.onnx", current=1, total=6)
        downloads.append(model_id)
        installed.append({"id": model_id, "name": "BioCLIP", "model_str": "ViT-B-16",
                          "downloaded": True, "weights_path": "test"})

    monkeypatch.setattr(models, "get_models", lambda: installed)
    monkeypatch.setattr(models, "download_model", download)
    monkeypatch.setattr(image_loader, "load_working_image", lambda *a, **kw: Image.new("RGB", (20, 20)))
    monkeypatch.setattr(classifier.ImageEncoder, "__init__", lambda self, path: None)
    monkeypatch.setattr(classifier.ImageEncoder, "encode", lambda self, image: VECTOR.tobytes())
    monkeypatch.setattr(text_encoder, "encode_text", lambda *a, **kw: VECTOR)
    return app.test_client(), db, downloads


def run_setup(client):
    plan = client.get(SETUP).json
    response = client.post(START, json=plan)
    assert response.status_code == 200, response.json
    return wait_for_job_via_client(client, response.json["job_id"])


def test_one_action_downloads_and_makes_photos_searchable(library):
    client, db, downloads = library
    assert client.post("/api/library/resolve", json={"view": VIEW}).json["code"] == "visual_setup_required"
    plan = client.get(SETUP).json
    assert plan["download_mb"] == 605 and plan["pending"] == 3 and not downloads
    for change in ({"catalog": "old"}, {"download_mb": 0}, {"model_id": "other"}, {"pending": 1}):
        assert client.post(START, json={**plan, **change}).status_code == 409
    assert not downloads
    job = run_setup(client)
    assert job["status"] == "completed", job
    assert job["progress"]["current"] == job["progress"]["total"] == 3
    assert job["result"]["indexed"] == 3
    assert downloads == ["bioclip-vit-b-16"]
    assert models.get_active_model()["name"] == "iNat21"
    assert db.masks_features.get_embedding(1, "BioCLIP") is None
    assert db.masks_features.get_embedding(1, "BioCLIP", "visual") == VECTOR.tobytes()
    assert db.conn.execute("SELECT count(*) FROM predictions").fetchone()[0] == 0
    assert client.get(SETUP).json["pending"] == client.get(SETUP).json["download_mb"] == 0
    assert client.post("/api/library/resolve", json={"view": VIEW}).json["coverage"]["indexed"] == 3
    assert client.get("/api/photos/search?q=bird").json["total_matches"] == 3
    rules = [{"field": "has_visual_index", "op": "is", "value": 1}]
    assert client.post("/api/photos/query", json={"rules": rules, "visual": VIEW["visual"]}).json["total"] == 3

    # A later species run supplies a subject vector. Never score both for one photo.
    with db.transaction():
        db.masks_features.upsert_embedding(1, "BioCLIP", np.array([0, 1], dtype=np.float32).tobytes())
    data = client.post("/api/library/resolve", json={"view": VIEW}).json
    assert data["coverage"]["indexed"] == 3
    assert {p["id"] for p in data["photos"]} == {2, 3}
    assert client.get("/api/photos/search?q=bird").json["total_matches"] == 2


def test_index_skips_existing_and_offline_photos_and_retries_unreadable(library, monkeypatch):
    client, db, downloads = library
    with db.transaction():
        db.masks_features.upsert_embedding(1, "BioCLIP", b"preserve")
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=2)")
    plan = client.get(SETUP).json
    assert (plan["offline"], plan["pending"]) == (1, 1)
    with monkeypatch.context() as patch:
        patch.setattr(image_loader, "load_working_image", lambda *a, **kw: None)
        job = run_setup(client)
        assert job["status"] == "failed"
        assert job["result"]["failed"] == 1 and "bird3.jpg" in job["errors"][0]
    assert run_setup(client)["result"]["indexed"] == 1
    assert db.masks_features.get_embedding(1, "BioCLIP") == b"preserve"
    assert db.masks_features.get_embedding(2, "BioCLIP", "visual") is None
    assert downloads == ["bioclip-vit-b-16"]


def test_cancel_and_rejoin_preserve_completed_work(library, monkeypatch):
    client, _, downloads = library
    busy, release = threading.Event(), threading.Event()

    calls = 0

    def encode(self, image):
        nonlocal calls
        calls += 1
        if calls == 2:
            busy.set()
            assert release.wait(synchronization_timeout(10))
        return VECTOR.tobytes()

    with monkeypatch.context() as patch:
        patch.setattr(classifier.ImageEncoder, "encode", encode)
        job_id = client.post(START, json=client.get(SETUP).json).json["job_id"]
        try:
            assert busy.wait(synchronization_timeout(10))
            assert client.get(SETUP).json["job_id"] == job_id
            assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
        finally:
            release.set()
        assert wait_for_job_via_client(client, job_id)["status"] == "cancelled"
    assert client.get(SETUP).json["pending"] == 2
    assert run_setup(client)["result"]["indexed"] == 2
    assert downloads == ["bioclip-vit-b-16"]


def test_index_discards_changed_sources_and_concurrent_classifications(library):
    _, db, _ = library
    rows = db.library.visual_index_batch("BioCLIP", 0, 3)
    with db.transaction():
        db.conn.execute("UPDATE photos SET file_mtime=file_mtime+1 WHERE id=1")
        db.masks_features.upsert_embedding(2, "BioCLIP", b"subject")
        assert not db.library.save_visual_vector(rows[0], "BioCLIP", b"stale")
        assert not db.library.save_visual_vector(rows[1], "BioCLIP", b"redundant")


def test_two_setup_requests_share_one_download(library, monkeypatch):
    client, _, downloads = library
    busy, release = threading.Event(), threading.Event()
    real_download = models.download_model

    def wait_for_second_window(model_id, progress_callback):
        busy.set()
        assert release.wait(synchronization_timeout(10))
        real_download(model_id, progress_callback)

    monkeypatch.setattr(models, "download_model", wait_for_second_window)
    plan = client.get(SETUP).json
    job_id = client.post(START, json=plan).json["job_id"]
    try:
        assert busy.wait(synchronization_timeout(10))
        assert client.post(START, json=plan).json == {"job_id": job_id, "joined": True}
    finally:
        release.set()
    assert wait_for_job_via_client(client, job_id)["status"] == "completed"
    assert downloads == ["bioclip-vit-b-16"]


def test_download_failure_does_not_start_indexing(library, monkeypatch):
    client, db, _ = library

    def unavailable(*args, **kwargs):
        raise RuntimeError("Model download unavailable")

    monkeypatch.setattr(models, "download_model", unavailable)
    job = run_setup(client)
    assert job["status"] == "failed"
    assert "Model download unavailable" in str(job["errors"])
    assert not db.library.has_visual_index("BioCLIP")
    assert client.get(SETUP).json["pending"] == 3


def test_index_waits_for_missing_drive_before_marking_photos_failed(library, photo_share, monkeypatch):
    client, _, _ = library
    calls = []

    def read(photo, *args, **kwargs):
        calls.append(photo["id"])
        if len(calls) == 1:
            photo_share.online = False
            return None
        return Image.new("RGB", (20, 20))

    monkeypatch.setattr(image_loader, "load_working_image", read)
    job_id = client.post(START, json=client.get(SETUP).json).json["job_id"]
    job = wait_for_job_via_client(client, job_id, terminal={"paused", "failed", "completed"})
    assert job["status"] == "paused" and len(calls) == 1
    photo_share.online = True
    assert client.post(f"/api/jobs/{job_id}/resume").status_code == 200
    finished = wait_for_job_via_client(client, job_id)
    assert finished["result"]["indexed"] == 3 and finished["result"]["failed"] == 0
    assert calls[0] == calls[1]
