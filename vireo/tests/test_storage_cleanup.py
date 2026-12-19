"""Storage cleanup reviews are specific to the files the user saw."""

import hashlib
import json
from pathlib import Path

import pytest
from services import storage_cleanup


def entries(client):
    data = client.get("/api/storage").get_json()
    return {Path(item["path"]): item for group in data["other"]["categories"] for item in group["entries"]}


def cleanup(client, item, **overrides):
    return client.post("/api/storage/cleanup", json={
        "location": item["location"], "token": item["cleanup"]["token"], "confirm": True, **overrides,
    })


@pytest.fixture
def species(tmp_path, monkeypatch, app_and_db):
    root = tmp_path / "tol-artifacts"
    folder = root / "bioclip-2.5-vith14"
    folder.mkdir(parents=True)
    original = storage_cleanup.default_path
    monkeypatch.setattr(storage_cleanup, "default_path", lambda k: str(tmp_path) if k == "data" else original(k))
    contents = {"tol_classes.json": b"classes", "tol_embeddings.npy": b"embeddings"}
    for name, content in contents.items():
        (folder / name).write_bytes(content)
    monkeypatch.setattr(storage_cleanup, "_TOL_FILES", {
        name: (len(content), hashlib.sha256(content).hexdigest()) for name, content in contents.items()
    })
    return app_and_db[0].test_client(), root, folder


def test_species_cleanup_is_separate_from_safe_caches(species):
    client, root, folder = species
    item = entries(client)[root]
    assert item["cleanup"]["size"] == item["size"] == 17
    assert client.post("/api/storage/clear-safe").status_code == 200
    assert cleanup(client, item, confirm=False).status_code == 400
    assert cleanup(client, item, location=str(folder)).status_code == 409
    assert cleanup(client, item).status_code == 200
    assert not list(folder.iterdir())
    refreshed = client.get("/api/storage", headers={"X-Vireo-Storage-Visit": "1"}).get_json()
    assert all(group["name"] != "Unused species identification data" for group in refreshed["other"]["categories"])
    assert cleanup(client, item).status_code == 409


@pytest.mark.parametrize("change", ["content", "link", "extra", "registered", "linked-install"])
def test_species_cleanup_rechecks_both_files_before_removing_either(species, change, tmp_path):
    import models

    client, root, folder = species
    item = entries(client)[root]
    file = folder / "tol_embeddings.npy"
    if change == "content":
        file.write_bytes(b"x" * file.stat().st_size)
        item = entries(client)[root]  # A fresh review still requires the published digest on removal.
    elif change == "extra":
        (folder / "notes").write_text("keep me")
    elif change == "registered":
        Path(models.CONFIG_PATH).write_text(json.dumps({"models": [{"id": "custom", "weights_path": str(folder)}]}))
    else:
        try:
            if change == "link":
                target = tmp_path / "original"
                file.rename(target)
                file.symlink_to(target)
            else:
                installed = Path(models.DEFAULT_MODELS_DIR) / "bioclip-2.5-vith14"
                installed.mkdir(parents=True)
                (installed / file.name).symlink_to(file)
        except OSError:
            pytest.skip("Symlinks unavailable")
    assert cleanup(client, item).status_code == 409
    assert file.is_file() and (folder / "tol_classes.json").is_file()
    if change != "content":
        assert "cleanup" not in entries(client)[root]


def test_storage_only_trashes_reviewed_old_catalog(app_and_db, fake_trash):
    app, db = app_and_db
    client = app.test_client()
    old = Path(db._db_path + ".old-20260621")
    old.write_bytes(b"SQLite format 3\x00old catalog")
    item = entries(client)[old]
    wal = Path(str(old) + "-wal")
    wal.write_bytes(b"active")
    assert cleanup(client, item).status_code == 409
    wal.unlink()
    assert cleanup(client, item).status_code == 200
    assert fake_trash.trash_calls[0].paths == [str(old)]
    assert Path(db._db_path).is_file()


def test_storage_log_cleanup_rejects_rotation_and_keeps_current(app_and_db, tmp_path, monkeypatch):
    client = app_and_db[0].test_client()
    current = tmp_path / "vireo.log"
    old = tmp_path / "vireo.log.1"
    current.write_bytes(b"live")
    old.write_bytes(b"old")
    original = storage_cleanup.default_path
    monkeypatch.setattr(storage_cleanup, "default_path", lambda k: str(current) if k == "log" else original(k))
    report = entries(client)
    assert "cleanup" not in report[current]
    old.write_bytes(b"newer")
    assert cleanup(client, report[old]).status_code == 409
    assert cleanup(client, entries(client)[old]).status_code == 200
    assert not old.exists()
    assert current.read_bytes() == b"live"


def test_desktop_cleanup_only_clears_rotated_vireo_logs(tmp_path, monkeypatch):
    from types import SimpleNamespace

    folder = tmp_path / "com.vireo.app"
    folder.mkdir()
    for name in ("Vireo.log", "notes.log", "Vireo_2026-12-19_09-07-06.log"):
        (folder / name).write_bytes(b"diagnostics")
    monkeypatch.setattr(storage_cleanup, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setattr(storage_cleanup, "default_path", lambda key: str(folder))
    item = storage_cleanup.cleanup_for(str(folder), "catalog.db")
    assert item.kind == "logs" and item.size == len(b"diagnostics")
    storage_cleanup.remove(item, str(folder), "catalog.db", None)
    assert {p.name for p in folder.iterdir()} == {"Vireo.log", "notes.log"}


def test_other_files_reveal_only_server_selected_paths(app_and_db, tmp_path, monkeypatch):
    import export

    notes = tmp_path / "notes.txt"
    notes.write_bytes(b"keep")
    client = app_and_db[0].test_client()
    item = entries(client)[notes]
    assert "cleanup" not in item
    revealed = []
    monkeypatch.setattr(export, "reveal_exported_files", lambda paths: revealed.extend(paths) or True)
    assert client.post("/api/storage/open-folder", json={"location": str(notes)}).status_code == 400
    assert client.post("/api/storage/open-folder", json={"location": item["location"]}).get_json()["ok"]
    assert revealed == [str(notes)]
