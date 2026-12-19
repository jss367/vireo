"""The Storage overview reuses a recent measurement only while the model folders are unchanged.

A visit to Storage may reuse the last measurement for five minutes, but a model
removed or installed from Settings must show on the next visit: the page's
"Models" figure would otherwise keep reporting gigabytes that are gone.
"""

import shutil

import pytest

VISIT = {"X-Vireo-Storage-Visit": "1"}


@pytest.fixture
def storage_app(app_and_db, tmp_path, monkeypatch):
    import models

    monkeypatch.setenv("HF_HUB_CACHE", str(tmp_path / "hub"))
    install = tmp_path / "vireo-models" / "bioclip-2"
    install.mkdir(parents=True)
    (install / "image_encoder.onnx").write_bytes(b"w" * 4096)
    assert str(tmp_path / "vireo-models") == models.DEFAULT_MODELS_DIR
    app, _db = app_and_db
    return app.test_client(), install


def test_a_visit_reuses_the_measurement_while_the_models_are_unchanged(storage_app):
    client, _install = storage_app
    first = client.get("/api/storage", headers=VISIT).get_json()
    second = client.get("/api/storage", headers=VISIT).get_json()
    assert second["measured_at"] == first["measured_at"]
    assert second["models"]["size"] == 4096


def test_a_removed_model_shows_on_the_next_visit(storage_app):
    client, install = storage_app
    assert client.get("/api/storage", headers=VISIT).get_json()["models"]["size"] == 4096
    shutil.rmtree(install)
    assert client.get("/api/storage", headers=VISIT).get_json()["models"]["size"] == 0


def test_a_file_added_inside_an_install_shows_on_the_next_visit(storage_app):
    client, install = storage_app
    assert client.get("/api/storage", headers=VISIT).get_json()["models"]["size"] == 4096
    (install / "tol_embeddings.npy").write_bytes(b"t" * 1000)
    assert client.get("/api/storage", headers=VISIT).get_json()["models"]["size"] == 5096


def test_tree_fingerprint_tracks_directories_two_levels_down(tmp_path):
    from services.storage_paths import tree_fingerprint

    (tmp_path / "a" / "b").mkdir(parents=True)
    before = tree_fingerprint(str(tmp_path))
    (tmp_path / "a" / "b" / "file").write_bytes(b"x")
    assert tree_fingerprint(str(tmp_path)) != before
    assert tree_fingerprint(str(tmp_path / "missing")) == ((str(tmp_path / "missing"), -1),)
