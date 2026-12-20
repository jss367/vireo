"""Browsing cleanup and secondary copies on isolated catalog and storage roots."""

import hashlib
import os
from pathlib import Path

import pytest
from services import catalog_backups, secondary_backup
from wait import wait_for_job_via_client


def run_review(client, **data):
    response = client.post("/api/storage/review-cleanup", json=data)
    assert response.status_code == 200, response.get_json()
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed", job
    return job["result"]


@pytest.fixture
def library(app_and_db, tmp_path):
    app, db = app_and_db
    source = tmp_path / "archive"
    source.mkdir()
    photo = source / "bird1.jpg"
    photo.write_bytes(b"photograph")
    db.conn.execute("UPDATE folders SET path=? WHERE path='/photos/2024'", (str(source),))
    db.conn.execute("UPDATE photos SET file_size=?,file_mtime=?,file_hash=?,thumb_path=? WHERE id=1",
                    (photo.stat().st_size, photo.stat().st_mtime, hashlib.sha256(photo.read_bytes()).hexdigest(), "1.jpg"))
    db.commit()
    thumb = tmp_path / "thumbs" / "1.jpg"
    thumb.write_bytes(b"thumbnail")
    (thumb.parent / "2.jpg").write_bytes(b"offline")
    (thumb.parent / "readme.txt").write_text("keep")
    previews = tmp_path / "previews"
    previews.mkdir(exist_ok=True)
    (previews / "1_1920.jpg").write_bytes(b"preview")
    return app.test_client(), db, thumb, photo


def test_selective_cleanup_checks_sources_and_preserves_offline_files(library):
    client, db, thumb, photo = library
    report = client.get("/api/storage").get_json()
    assert sum(item["size"] for drive in report["volumes"] for item in drive.get("items", [])) == report["total"]
    plan = run_review(client)
    assert plan["kept"]["bytes"] == sum(p.stat().st_size for p in thumb.parent.glob("*.jpg") if p != thumb)
    selection = {"thumbnails": plan["groups"]["thumbnails"]["token"]}
    assert client.post("/api/storage/review-cleanup", json={"selection": selection}).status_code == 400
    result = run_review(client, selection=selection, confirm=True)
    assert result["freed_bytes"] == len(b"thumbnail")
    assert result["deleted"] == 1 and not thumb.exists()
    assert db.photos.get_with_folder_path(1)["thumb_path"] is None
    assert (thumb.parent / "2.jpg").exists() and (thumb.parent / "readme.txt").exists()
    assert (thumb.parent.parent / "previews/1_1920.jpg").exists()
    assert photo.read_bytes() == b"photograph"


@pytest.mark.parametrize("change", ["disconnect", "replace", "corrupt", "new"])
def test_cleanup_rechecks_before_removing(library, change):
    client, _db, thumb, photo = library
    group = run_review(client)["groups"]["thumbnails"]
    assert group["count"] == 1
    if change == "disconnect":
        photo.unlink()
    elif change == "corrupt":
        stamp = photo.stat()
        photo.write_bytes(b"x" * stamp.st_size)
        os.utime(photo, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    elif change == "new":
        thumb.rename(thumb.with_suffix(".old"))
        thumb.write_bytes(b"thumbnail")
    else:
        thumb.write_bytes(b"replacement")
    result = run_review(client, selection={"thumbnails": group["token"]}, confirm=True)
    assert thumb.exists()
    assert result.get("stale") or result["skipped"] == 1


def test_secondary_copies_include_workspace_results_and_survive_local_pruning(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    dest = tmp_path / "external"
    dest.mkdir()
    api = "/api/catalog-backups/secondary"
    assert client.post(api, json={"directory": str(dest)}).status_code == 400
    assert client.post(api, json={"confirm": True, "directory": str(tmp_path / "backups")}).status_code == 400
    state = client.post(api, json={"confirm": True, "directory": str(dest)}).get_json()
    folder = Path(state["directory"])
    (tmp_path / "pipeline_results_ws1.json").write_text("{}")
    assert client.post("/api/config", json={"catalog_backup_keep": 1}).status_code == 200
    for _ in range(2):
        job = client.post("/api/catalog-backups").get_json()
        assert wait_for_job_via_client(client, job["job_id"])["status"] == "completed"
        state = client.get("/api/catalog-backups").get_json()
        copy = folder / state["secondary"]["verified"]
        assert (copy / "catalog.db").read_bytes() == (Path(state["directory"]) / copy.name / "catalog.db").read_bytes()
        assert (copy / "pipeline_results_ws1.json").read_text() == "{}"
    assert len(state["backups"]) == 1 and len(list(folder.iterdir())) == 2
    assert client.post(api, json={"confirm": True, "directory": ""}).get_json() == {}
    assert len(list(folder.iterdir())) == 2


def test_offline_secondary_retries_latest_without_recreating_mount(app_and_db, tmp_path):
    app, db = app_and_db
    service = catalog_backups.CatalogBackups(db._db_path, lambda: None)
    dest = tmp_path / "external"
    dest.mkdir()
    folder = Path(service.configure_secondary(str(dest))["directory"])
    detached = tmp_path / "detached"
    dest.rename(detached)
    client = app.test_client()
    job = client.post("/api/catalog-backups").get_json()
    assert wait_for_job_via_client(client, job["job_id"])["status"] == "completed"
    status = client.get("/api/catalog-backups").get_json()
    assert status["secondary"]["error"] and not dest.exists()
    detached.rename(dest)
    service.schedule = lambda *_: None
    service._check()
    assert (folder / status["backups"][0]["name"] / "catalog.db").is_file()
    assert client.get("/api/catalog-backups").get_json()["secondary"]["error"] is None


def test_secondary_verification_failure_never_publishes_partial_folder(tmp_path, monkeypatch):
    src, dest = tmp_path / "catalog-1", tmp_path / "copies"
    src.mkdir()
    dest.mkdir()
    (src / "catalog.db").write_bytes(b"catalog")
    (src / "backup.json").write_text("{}")
    real_fsync = os.fsync

    def corrupt(fd):
        real_fsync(fd)
        os.write(fd, b"extra")

    monkeypatch.setattr(os, "fsync", corrupt)
    with pytest.raises(OSError, match="Verification failed"):
        secondary_backup.publish(src, dest, lambda: False, catalog_backups._check_secondary_contents)
    assert not list(dest.iterdir())


def test_secondary_checks_result_and_mask_inventory_before_publish(tmp_path):
    src, dest = tmp_path / "catalog-1", tmp_path / "copies"
    src.mkdir()
    dest.mkdir()
    (src / "catalog.db").write_bytes(b"catalog")
    (src / "backup.json").write_text('{"result_files": 1, "edit_masks": 1}')
    with pytest.raises(catalog_backups.BackupError, match="workspace results"):
        secondary_backup.publish(src, dest, lambda: False, catalog_backups._check_secondary_contents)
    assert not list(dest.iterdir())
    (src / "pipeline_results_ws1.json").write_text("{}")
    with pytest.raises(catalog_backups.BackupError, match="edit masks"):
        secondary_backup.publish(src, dest, lambda: False, catalog_backups._check_secondary_contents)
    assert not list(dest.iterdir())
    mask = Path("edit-masks", "1.0123456789ab.png")
    (src / mask).parent.mkdir()
    (src / mask).write_bytes(b"mask")
    secondary_backup.publish(src, dest, lambda: False, catalog_backups._check_secondary_contents)
    assert (dest / src.name / mask).read_bytes() == b"mask"


def test_paired_cleanup_requires_both_sources_and_an_exact_filename(library):
    client, db, thumb, photo = library
    folder = thumb.parent.parent / "previews" / "paired"
    folder.mkdir()
    image = folder / "1_1920_jpeg_0123456789abcdef.jpg"
    image.write_bytes(b"paired")
    other = folder / "1_1920_notes.jpg"
    other.write_bytes(b"leave")
    assert run_review(client)["groups"]["paired"]["count"] == 0

    companion = photo.with_name("companion.jpg")
    companion.write_bytes(b"second source")
    db.conn.execute("UPDATE photos SET companion_path=? WHERE id=1", (companion.name,))
    db.conn.execute("INSERT OR REPLACE INTO companion_identities "
                    "(photo_id, filename, file_size, file_mtime, file_hash) VALUES(1, ?, ?, ?, ?)",
                    (companion.name, companion.stat().st_size, companion.stat().st_mtime,
                     hashlib.sha256(companion.read_bytes()).hexdigest()))
    db.caches.paired_preview_insert(1, image.name, image.stat().st_size)
    db.commit()
    plan = run_review(client)["groups"]["paired"]
    assert plan["count"] == 1
    stamp = companion.stat()
    companion.write_bytes(b"broken source")
    os.utime(companion, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    result = run_review(client, selection={"paired": plan["token"]}, confirm=True)
    assert result["skipped"] == 1 and image.exists()
    companion.write_bytes(b"second source")
    os.utime(companion, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    result = run_review(client, selection={"paired": plan["token"]}, confirm=True)
    assert result["deleted"] == 1 and not image.exists()
    assert db.caches.paired_preview_get(image.name) is None
    assert other.exists() and thumb.exists()


def test_review_rejects_whole_selection_if_one_group_changed(library):
    client, _db, thumb, _photo = library
    groups = run_review(client)["groups"]
    selection = {key: groups[key]["token"] for key in ("thumbnails", "previews")}
    (thumb.parent.parent / "previews/1_1920.jpg").write_bytes(b"new preview")
    assert run_review(client, selection=selection, confirm=True)["stale"]
    assert thumb.exists()
