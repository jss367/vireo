"""Pending-transfer estimates describe cataloged originals without scanning disk."""
from services import photo_ingest, workspace_folders


def test_transfer_summary_counts_the_staging_tree_and_retains_rejected_photos(app_and_db, tmp_path):
    app, db = app_and_db
    staging = tmp_path / "staging" / "shoot"
    staging.mkdir(parents=True)
    root = workspace_folders.add_folder(db, str(staging))
    nested = workspace_folders.add_folder(db, str(staging / "day"))
    elsewhere = workspace_folders.add_folder(db, str(staging) + "-other")
    for folder, name, size in ((root, "keep.NEF", 2**30), (nested, "reject.NEF", 3 * 2**30),
                               (elsewhere, "unrelated.NEF", 10 * 2**30)):
        pid = photo_ingest.add_photo(db, folder, name, ".nef", size, 100)
        if name == "reject.NEF":
            db.photo_review.set_flag(pid, "rejected")
            db.commit()
    db.pending_archives.register("waiting", "/Volumes/NAS/Shoot", str(staging), {})
    db.conn.execute("UPDATE pending_archives SET created_at='2026-10-01 12:00:00' WHERE id='waiting'")
    db.commit()
    item, = app.test_client().get("/api/import/pending-archives").get_json()["items"]
    assert item["photo_count"] == 2
    assert item["cataloged_bytes"] == 4 * 2**30
    assert item["created_at"] == "2026-10-01 12:00:00"
    assert item["destination"] == "/Volumes/NAS/Shoot"
    assert item["source_available"] is True
    assert item["state"] == "ready"
    # The folder can be unavailable while the catalog estimate remains useful.
    staging.rmdir()
    item, = app.test_client().get("/api/import/pending-archives").get_json()["items"]
    assert item["source_available"] is False
    assert item["cataloged_bytes"] == 4 * 2**30


def test_transfer_estimates_are_scoped_to_the_active_workspaces_records(app_and_db, tmp_path):
    app, db = app_and_db
    active = db.require_workspace_id()
    db.pending_archives.register("mine", "/nas/mine", str(tmp_path / "mine"), {})
    db.set_active_workspace(db.create_workspace("Other"))
    db.commit()
    db.pending_archives.register("theirs", "/nas/theirs", str(tmp_path / "theirs"), {})
    db.set_active_workspace(active)
    items = app.test_client().get("/api/import/pending-archives").get_json()["items"]
    assert [item["id"] for item in items] == ["mine"]
    assert items[0]["photo_count"] == items[0]["cataloged_bytes"] == 0


def test_catalog_totals_deduplicate_and_chunk_folder_ids(db, tmp_path):
    import sqlite3

    folder = workspace_folders.add_folder(db, str(tmp_path))
    photo_ingest.add_photo(db, folder, "photo.jpg", ".jpg", 1234, 100)
    db.conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
    ids = [folder] * 10 + list(range(folder, folder + 1200))
    assert db.pending_archives.cataloged_photo_totals(ids) == (1, 1234)
    assert db.pending_archives.cataloged_photo_totals([]) == (0, 0)
    db.conn.execute("UPDATE photos SET file_size=NULL WHERE folder_id=?", (folder,))
    assert db.pending_archives.cataloged_photo_totals([folder]) == (1, None)


def test_browse_observes_auto_move_without_pending_archive(app_and_db, tmp_path):
    from move import move_folder

    app, db = app_and_db
    client = app.test_client()
    stage = tmp_path / "staging" / "import-now" / "Brazil"
    stage.mkdir(parents=True)
    (stage / "day.jpg").write_bytes(b"bird")
    folder = workspace_folders.add_folder(db, str(stage), name=stage.name)
    photo_ingest.add_photo(db, folder, "day.jpg", ".jpg", 4, 1)
    target = tmp_path / "NAS"
    target.mkdir()
    initial = client.get("/api/browse/init").get_json()
    assert initial["archive_version"] == 0
    assert next(row for row in initial["folders"] if row["id"] == folder)["is_staged"]

    result = move_folder(db, folder, str(target), merge=True, allow_tracked_merge=True)
    assert not result["errors"]
    assert "merge" not in result
    poll = client.get("/api/import/pending-archives").get_json()
    assert poll == {"workspace_id": db.require_workspace_id(), "items": [], "archive_version": 1}

    def snapshot(since):
        return client.get(f"/api/folders?with_workspace=1&archive_since={since}").get_json()

    refreshed = snapshot(0)
    assert refreshed["archive_version"] == 1
    row = next(row for row in refreshed["folders"] if row["id"] == folder)
    assert not row.get("is_staged")
    assert row["path"] == str(target / stage.name)
    assert row["archived_from"] == [str(stage)]
    assert all("archived_from" not in row for row in snapshot(1)["folders"])
    assert client.get("/api/browse/init").get_json()["archive_version"] == 1

    other = db.create_workspace("Unrelated")
    db.commit()
    workspace_folders.add_workspace_folder(db, other, folder)
    assert client.post(f"/api/workspaces/{other}/activate").status_code == 200
    assert client.get("/api/import/pending-archives").get_json()["archive_version"] == 0
    assert all("archived_from" not in row for row in snapshot(0)["folders"])


def test_archive_signal_rolls_back_and_catches_up_multiple_moves(db, tmp_path):
    import pytest
    from services import archive_changes

    destination = tmp_path / "archive"
    with pytest.raises(RuntimeError), db.transaction():
        archive_changes.record(db, "aborted", str(destination))
        raise RuntimeError("catalog commit failed")
    assert archive_changes.version(db) == 0
    for source in ("first", "second"):
        with db.transaction():
            archive_changes.record(db, str(tmp_path / source), str(destination))
    rows = [{"path": str(destination / "day")}, {"path": str(tmp_path / "archive-copy")}]
    archive_changes.annotate_destinations(db, rows, 0, archive_changes.version(db))
    assert rows[0]["archived_from"] == [str(tmp_path / source / "day") for source in ("first", "second")]
    assert "archived_from" not in rows[1]
