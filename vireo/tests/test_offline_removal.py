"""Catalog-only removals must not silently discard the last offline files."""

from pathlib import Path

import pytest
from offline_cache import cache_photo_original
from services import photo_ingest
from test_release_local_originals import cache_fixture
from wait import wait_for_job_via_client


@pytest.mark.parametrize("route", [
    "/api/batch/delete", "/api/jobs/batch-delete", "/api/photos/missing/remove", "folder",
])
def test_warning_before_any_removal(client_with_photo, route):
    app, db, pid = client_with_photo
    base, source, row = cache_fixture(client_with_photo, sidecars=True)
    original = source.read_bytes()
    source.unlink()
    client = app.test_client()
    payload = {"photo_ids": [pid], "mode": "vireo", "delete_sidecars": True}
    method = client.post
    if route == "folder":
        route = f"/api/folders/{db.photos.get(pid)['folder_id']}"
        method = client.delete
    response = method(route, json=payload)
    assert response.status_code == 409
    warning = response.json
    assert warning["code"] == "offline_copies_at_risk"
    assert warning["photo_ids"] == [pid]
    assert warning["names"] == [source.name]
    assert db.photos.get(pid) is not None
    assert (base / row["original_path"]).read_bytes() == original
    assert source.with_suffix(".xmp").read_text() == "source metadata"
    assert client.get(f"/photos/{pid}/original").data == original

    # Simple boolean confirmation is not enough. Changing the cache also
    # invalidates a previous answer even if the photo ID stays the same.
    assert method(route, json={**payload, "offline_confirmation": True}).status_code == 409
    db.conn.execute("UPDATE offline_originals SET cached_at=cached_at+1 WHERE photo_id=?", (pid,))
    db.commit()
    retry = method(route, json={**payload, "offline_confirmation": warning["version"]})
    assert retry.status_code == 409 and retry.json["version"] != warning["version"]
    payload["delete_sidecars"] = False
    response = method(route, json={**payload, "offline_confirmation": retry.json["version"]})
    assert response.status_code == 200, response.json
    if "job_id" in response.json:
        assert wait_for_job_via_client(client, response.json["job_id"])["status"] == "completed"
    assert db.photos.get(pid) is None
    assert not (base / row["original_path"]).exists()


@pytest.mark.parametrize("missing", ["folder", "sidecar", "companion", "changed"])
def test_save_copies_without_deleting_or_overwriting(client_with_photo, tmp_path, missing):
    app, db, pid = client_with_photo
    base, source, row = cache_fixture(client_with_photo, sidecars=True)
    original = source.read_bytes()
    if missing == "folder":
        source.parent.rename(tmp_path / "unmounted")
    elif missing == "sidecar":
        source.with_suffix(".xmp").unlink()
    elif missing == "companion":
        source.with_name("companion.jpg").unlink()
    else:
        source.write_bytes(b"a different photo")
    client = app.test_client()
    warning = client.post("/api/batch/delete", json={"photo_ids": [pid]})
    assert warning.status_code == 409
    folder = tmp_path / "saved"
    folder.mkdir()
    (folder / source.name).write_bytes(b"existing")
    data = {"destination": str(folder), "photo_ids": [pid], "version": warning.json["version"]}
    response = client.post("/api/batch/save-offline", json=data)
    assert response.status_code == 200, response.json
    saved = Path(response.json["folder"])
    assert saved.parent == folder
    assert (saved / source.name).read_bytes() == original
    assert (saved / "test.xmp").read_text() == "source metadata"
    assert (saved / "companion.jpg").read_bytes() == b"companion image"
    assert (folder / source.name).read_bytes() == b"existing"
    assert db.photos.get(pid) is not None
    assert (base / row["original_path"]).read_bytes() == original


def test_mixed_batch_stops_together_and_saves_only_at_risk(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    _, source, _ = cache_fixture(client_with_photo)
    fid = db.photos.get(pid)["folder_id"]
    other = source.with_name("second.jpg")
    other.write_bytes(b"second")
    pid2 = photo_ingest.add_photo(db, folder_id=fid, filename=other.name, extension=".jpg",
                                  file_size=6, file_mtime=other.stat().st_mtime)
    db.commit()
    base = Path(app.config["THUMB_CACHE_DIR"]).parent
    cache_photo_original(db, db.photos.get(pid2), str(base), {fid: str(source.parent)})
    source.unlink()
    client = app.test_client()
    batch = {"photo_ids": [pid2, pid]}
    warning = client.post("/api/batch/delete", json=batch)
    assert warning.status_code == 409 and warning.json["photo_ids"] == [pid]
    assert db.photos.get(pid2) is not None
    other.unlink()
    newer = client.post("/api/batch/delete", json={**batch, "offline_confirmation": warning.json["version"]})
    assert newer.status_code == 409 and set(newer.json["photo_ids"]) == {pid, pid2}
    saved = client.post("/api/batch/save-offline", json={
        "destination": str(tmp_path), **batch, "version": newer.json["version"],
    })
    assert saved.status_code == 200
    assert (Path(saved.json["folder"]) / str(pid2) / other.name).read_bytes() == b"second"


def test_failed_save_preserves_catalog_and_copy(client_with_photo, tmp_path, monkeypatch):
    app, db, pid = client_with_photo
    base, source, row = cache_fixture(client_with_photo)
    source.unlink()
    client = app.test_client()
    warning = client.post("/api/batch/delete", json={"photo_ids": [pid]}).json
    data = {"destination": str(tmp_path), "photo_ids": [pid], "version": warning["version"]}

    def disk_full(*args):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("staged_copy.copy_via_temp", disk_full)
    response = client.post("/api/batch/save-offline", json=data)
    assert response.status_code == 409 and "No space" in response.json["error"]
    assert db.photos.get(pid) is not None and (base / row["original_path"]).is_file()


def test_unrelated_selection_cannot_save_offline_files(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    base, source, row = cache_fixture(client_with_photo)
    source.unlink()
    client = app.test_client()
    warning = client.post("/api/batch/delete", json={"photo_ids": [pid]}).json
    db.conn.execute("DELETE FROM workspace_folders")
    db.commit()
    response = client.post("/api/batch/save-offline", json={
        "photo_ids": [pid], "version": warning["version"], "destination": str(tmp_path),
    })
    assert response.status_code == 400
    assert (base / row["original_path"]).exists()


@pytest.mark.parametrize("mode", ["vireo", "disk_permanent"])
def test_normal_removal_unchanged(client_with_photo, mode):
    app, db, pid = client_with_photo
    base, source, row = cache_fixture(client_with_photo)
    response = app.test_client().post("/api/batch/delete", json={
        "photo_ids": [pid], "mode": mode, "confirm_permanent": True,
    })
    assert response.status_code == 200 and response.json["deleted"] == 1
    assert source.exists() == (mode == "vireo")
    assert not (base / row["original_path"]).exists()


def test_saved_copy_must_be_outside_cache(client_with_photo):
    app, db, pid = client_with_photo
    base, source, row = cache_fixture(client_with_photo)
    source.unlink()
    client = app.test_client()
    warning = client.post("/api/batch/delete", json={"photo_ids": [pid]}).json
    response = client.post("/api/batch/save-offline", json={
        "photo_ids": [pid], "version": warning["version"], "destination": str(base / "offline"),
    })
    assert response.status_code == 400
    assert (base / row["original_path"]).is_file() and db.photos.get(pid) is not None


def test_saving_rejects_a_symlink_outside_the_cache(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    base, source, row = cache_fixture(client_with_photo)
    source.unlink()
    client = app.test_client()
    warning = client.post("/api/batch/delete", json={"photo_ids": [pid]}).json
    cached = base / row["original_path"]
    outside = tmp_path / "unrelated"
    outside.write_bytes(b"unrelated")
    cached.unlink()
    try:
        cached.symlink_to(outside)
    except OSError:
        pytest.skip("Symlinks unavailable")
    response = client.post("/api/batch/save-offline", json={
        "photo_ids": [pid], "version": warning["version"], "destination": str(tmp_path),
    })
    assert response.status_code == 400
    assert not list(tmp_path.glob("Vireo recovered photos */test.jpg"))
    assert db.photos.get(pid) is not None
