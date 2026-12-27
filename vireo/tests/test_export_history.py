"""Export history stays tied to finished files, independently of job retention."""

import hashlib
import sqlite3
import subprocess
from pathlib import Path
from unittest.mock import patch

import export
import pytest
from library_setup import unlink_library_folders
from metadata import _exiftool_command, find_exiftool
from repositories.photo_row_deletion import photo_row_deletion
from services import photo_ingest
from wait import wait_for_job_via_client


def _export(client, pid, directory, **options):
    response = client.post(
        "/api/jobs/export",
        json={
            "photo_ids": [pid],
            "destination": str(directory),
            **options,
        },
    )
    assert response.status_code == 200, response.get_json()
    job = wait_for_job_via_client(client, response.get_json()["job_id"], wait_for_history=True)
    assert job["status"] == "completed", job
    return job["result"]


def _rows(client, pid):
    response = client.get(f"/api/photos/{pid}/exports")
    assert response.status_code == 200, response.get_json()
    return response.get_json()["exports"]


def test_records_final_names_settings_dimensions_and_photo_filter(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    client = app.test_client()
    out = tmp_path / "exports"
    options = dict(
        max_size=400,
        quality=77,
        preset_name="Main",
        naming_template="{date}/{original}",
        export_to_subfolder=True,
        subfolder_name="Birds",
    )
    original = tmp_path / "photos" / "test.jpg"
    before = original.read_bytes()
    assert _rows(client, pid) == []
    _export(client, pid, out, **options)
    _export(client, pid, out, **options)
    with db.transaction():
        db.conn.execute("DELETE FROM job_history WHERE type='export'")
    second, first = _rows(client, pid)
    assert first["id"] != second["id"]
    assert first["preset"] == "Main"
    assert Path(first["source_path"]) == original
    download = client.get(f"/api/photos/{pid}/exports?download=1")
    assert "attachment" in download.headers["Content-Disposition"]
    assert download.get_json()["exports"] == [second, first]
    assert first["settings"] == dict(
        destination=str(out),
        format="jpg",
        metadata_fields=[],
        reveal_after_export=False,
        **{k: v for k, v in options.items() if k != "preset_name"},
    )
    assert (second["width"], second["height"]) == (400, 300)
    assert Path(second["path"]) == out / "Birds" / "unknown-date" / "test_2.jpg"
    assert second["sha256"] == hashlib.sha256(Path(second["path"]).read_bytes()).hexdigest()
    assert second["edit_status"] == "current"
    assert b"xmp.iid:" not in Path(second["path"]).read_bytes()
    assert original.read_bytes() == before
    assert db.photos.get(pid)["companion_path"] is None
    for value, total in [(True, 1), (False, 0)]:
        rules = [{"field": "has_exports", "op": "is", "value": value}]
        assert db.collections.count_photos_for_rules(rules) == total
        resolved = client.post(
            "/api/library/resolve",
            json={
                "view": {"version": 1, "source": {"kind": "library"}, "rules": rules},
            },
        )
        assert resolved.get_json()["total"] == total
    with db.transaction():
        db.set_photo_edit_recipe(pid, {"rotation": 90})
    assert _rows(client, pid)[0]["edit_status"] == "changed"
    with db.transaction():
        db.clear_photo_edit_recipe(pid)
    assert _rows(client, pid)[0]["edit_status"] == "current"


def test_export_id_is_opt_in_and_fingerprint_includes_metadata(client_with_photo, tmp_path):
    tool = find_exiftool()
    if not tool:
        pytest.skip("ExifTool is required")
    app, db, pid = client_with_photo
    client = app.test_client()
    result = _export(client, pid, tmp_path, metadata_fields=["export_id", "location"])
    assert result["metadata"]["categories"]["export_id"]["written"] == 1
    assert result["metadata"]["categories"]["location"]["unavailable"] == 1
    (row,) = _rows(client, pid)
    output = subprocess.check_output([*_exiftool_command(tool), "-s3", "-XMP-xmpMM:InstanceID", row["path"]])
    assert output.decode().strip() == "xmp.iid:" + row["id"]
    for value, count in [(output.decode(), 1), (row["id"], 1), ("unknown", 0)]:
        rules = [{"field": "export_id", "op": "is", "value": value}]
        assert db.collections.count_photos_for_rules(rules) == count
    assert row["sha256"] == hashlib.sha256(Path(row["path"]).read_bytes()).hexdigest()


def test_relink_and_file_actions_verify_contents_and_access(client_with_photo, tmp_path, monkeypatch):
    app, db, pid = client_with_photo
    client = app.test_client()
    _export(client, pid, tmp_path)
    (row,) = _rows(client, pid)
    url = f"/api/photos/{pid}/exports/{row['id']}"
    calls = []
    monkeypatch.setattr(export, "open_with_default_app", lambda path: calls.append(path) or True)
    monkeypatch.setattr(export, "reveal_exported_files", lambda paths: calls.extend(paths) or True)
    assert client.post(url + "/open", json={"path": "ignored"}).status_code == 200
    file = Path(row["path"])
    moved = file.rename(tmp_path / "moved.jpeg")
    assert _rows(client, pid)[0]["file_status"] == "unavailable"
    assert client.post(url + "/open", json={}).status_code == 409
    file.write_bytes(b"a" * row["bytes"])
    assert client.post(url + "/reveal", json={}).status_code == 409
    payload = {"path": str(moved), "previous_path": str(file)}
    assert client.post(url + "/relink", json={**payload, "path": str(file)}).status_code == 409
    disguised = tmp_path / "bad.command"
    disguised.write_bytes(moved.read_bytes())
    assert client.post(url + "/relink", json={**payload, "path": str(disguised)}).status_code == 409
    assert client.post(url + "/relink", json=payload).status_code == 200
    assert client.post(url + "/relink", json=payload).status_code == 409
    (linked,) = _rows(client, pid)
    assert linked["original_path"] == str(file) and linked["path"] == str(moved)
    assert client.post(url + "/reveal", json={}).status_code == 200
    unlink_library_folders(db)
    assert client.get(f"/api/photos/{pid}/exports").status_code == 404
    assert client.post(url + "/open", json={}).status_code == 404
    assert client.post(url + "/relink", json=payload).status_code == 404
    assert calls == [str(file), str(moved)]


def test_finder_targets_distinguish_original_pair_and_latest_jpeg(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    client = app.test_client()
    targets = f"/api/photos/{pid}/reveal-targets"
    assert client.get(targets).get_json() == {"paired_jpeg": False, "jpeg_export": None}
    _export(client, pid, tmp_path)
    _export(client, pid, tmp_path)
    latest = _rows(client, pid)[0]
    _export(client, pid, tmp_path, format="png")
    assert client.get(targets).get_json() == {"paired_jpeg": False, "jpeg_export": latest["id"]}
    with db.transaction():
        db.conn.execute(
            "UPDATE photos SET filename='test.NEF', extension='.nef', companion_path='test.jpg' WHERE id=?",
            (pid,),
        )
    assert client.get(targets).get_json() == {"paired_jpeg": True, "jpeg_export": latest["id"]}
    paired = {"photo_id": pid, "target": "paired_jpeg"}
    with patch("web.system.sys.platform", "darwin"), patch("web.system.subprocess.run") as launch:
        launch.return_value.returncode = 0
        for body, expected in [({"photo_id": pid}, "test.NEF"), (paired, "test.jpg")]:
            assert client.post("/api/files/reveal", json=body).get_json()["ok"]
            assert launch.call_args.args[0] == ["open", "-R", "--", str(tmp_path / "photos" / expected)]
        url = f"/api/photos/{pid}/exports/{latest['id']}/reveal"
        assert client.post(url, json={}).get_json()["ok"]
        assert launch.call_args.args[0] == ["open", "-R", "--", latest["path"]]
        launch.reset_mock()
        for name in [None, "test.png", "../test.jpg", "/another/test.jpg"]:
            with db.transaction():
                db.conn.execute("UPDATE photos SET companion_path=? WHERE id=?", (name, pid))
            assert client.post("/api/files/reveal", json=paired).status_code == 404
        assert not launch.called
    unlink_library_folders(db)
    assert client.get(targets).status_code == 404
    assert client.post("/api/files/reveal", json=paired).status_code == 404


def test_export_of_virtual_copy_uses_its_own_edit(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    client = app.test_client()
    with db.transaction():
        copy = db.photo_versions.create(pid, {"rotation": 90}, "Portrait")
    _export(client, pid, tmp_path, version_id=copy["id"], version_revision=copy["revision"])
    (row,) = _rows(client, pid)
    assert row["version"]["name"] == "Portrait"
    assert (row["width"], row["height"]) == (600, 800)
    assert row["edit_status"] == "current"
    with db.transaction():
        current = db.photo_versions.put(pid, dict(copy, recipe=None))
    (row,) = _rows(client, pid)
    assert row["edit_status"] == "changed" and row["version_revision"] == current["revision"]
    assert row["version"]["revision"] == copy["revision"]
    with db.transaction():
        db.photo_versions.delete(pid, copy["id"])
    assert _rows(client, pid)[0]["edit_status"] == "version_missing"


def test_failed_and_skipped_files_do_not_get_history(client_with_photo, tmp_path, monkeypatch):
    app, db, pid = client_with_photo
    out = tmp_path / "out"

    def complete(jobs, **_):
        return 1, ["second metadata write failed"], [jobs[0][0]]

    monkeypatch.setattr(export, "_write_export_metadata_batch", complete)
    opts = {"metadata_fields": ["rating"]}
    export.preview_export(db, [pid], str(out), opts)
    assert not db.photo_exports.records(pid)
    result = export.export_photos(db, str(tmp_path), [pid, pid, 9999], str(out), opts)
    assert result["exported"] == 1 and len(result["errors"]) == 2
    (row,) = _rows(app.test_client(), pid)
    assert row["path"] == str(out / "test.jpg")
    export.export_photos(db, str(tmp_path), [pid], str(out), opts, cancel_check=lambda: True)
    assert len(db.photo_exports.records(pid)) == 1


def test_catalog_failure_keeps_the_rendered_file(client_with_photo, tmp_path, monkeypatch):
    _, db, pid = client_with_photo

    def fail(*args):
        raise sqlite3.OperationalError("Full disk")

    monkeypatch.setattr(export.export_history, "record", fail)
    result = export.export_photos(db, str(tmp_path), [pid], str(tmp_path))
    assert result["exported"] == 1 and "history could not be saved" in result["errors"][0]
    assert result["history_error_count"] == 1
    assert (tmp_path / "test.jpg").is_file()
    assert not db.photo_exports.records(pid)


def test_survives_merge_and_deletion_never_deletes_export(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    _export(app.test_client(), pid, tmp_path)
    folder = db.photos.get(pid)["folder_id"]
    survivor = photo_ingest.add_photo(db, folder, "primary.nef", ".nef", 100, 1.0)
    with db.transaction(), photo_row_deletion(db.conn) as deletion:
        deletion.delete({pid: survivor})
    (row,) = db.photo_exports.records(survivor)
    with db.transaction(), photo_row_deletion(db.conn) as deletion:
        deletion.delete({survivor: None})
    assert not db.photo_exports.records(survivor)
    assert Path(row["path"]).is_file()


def test_publication_receipts_keep_settings_and_destination_specific_ids(client_with_photo):
    app, db, pid = client_with_photo
    with db.transaction():
        db.photo_exports.publish("op", "Album", "2026-12-20T00:00:00Z", [
            dict(photo_id=pid, status="pending", details={"quality": 92, "album": "Birds"}),
        ])
        db.photo_exports.outcome("op", pid, "saved", {"media_id": "media-1"})
    event, = app.test_client().get(f"/api/photos/{pid}/exports").json["publications"]
    assert event["status"] == "saved"
    assert event["details"] == dict(quality=92, album="Birds", media_id="media-1")
