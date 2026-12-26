"""Folder policies use a disposable catalog and real image files."""

from PIL import Image
from wait import wait_for_job_via_client


def _setup(app_and_db, tmp_path):
    app, db = app_and_db
    app.config["REQUIRE_EXIFTOOL_FOR_IMPORT"] = False
    root = tmp_path / "Photography"
    for name in ("USA", "Exports"):
        (root / name).mkdir(parents=True)
        Image.new("RGB", (128, 96)).save(root / name / "bird.jpg")
    client = app.test_client()

    def call(action, **options):
        return client.post("/api/library/folders", json=dict(catalog=db.library.catalog(), action=action, **options))

    return root, client, call


def test_folder_review_and_stop_keep_originals(app_and_db, tmp_path):
    root, client, call = _setup(app_and_db, tmp_path)
    key = call("save", path=str(root), exclusions=["Exports"]).json["id"]
    assert call("save", path=str(root / "USA")).status_code == 400
    assert call("save", path=str(root), exclusions=["../escape"]).status_code == 400
    preview = call("check", id=key).json
    assert preview["count"] == 1, preview
    assert call("add", id=key, token="stale").status_code == 400
    receipt = call("add", id=key, token=preview["token"]).json
    job = wait_for_job_via_client(client, receipt["job"])
    assert job["status"] == "completed", job
    assert job["result"]["imported"] == 1
    assert call("check", id=key).json["count"] == 0
    assert call("stop", id=key, revision=1).status_code == 200
    assert client.get("/api/library/folders").json["sources"] == []
    assert (root / "USA" / "bird.jpg").exists()
    assert client.post("/api/library/resolve", json={"view":{"version":1,"source":{"kind":"library"}}}).json["total"] == 4


def test_auto_import_needs_stable_files_and_respects_pause(app_and_db, tmp_path):
    app, db = app_and_db
    root, client, call = _setup(app_and_db, tmp_path)
    Image.new("RGB", (64, 64)).save(root / "new.jpg")
    key = call("save", path=str(root), recursive=False, mode="auto").json["id"]
    manager = app.extensions["library_sources"]
    first = manager.check(db, key, automatic=True)
    assert first["waiting"] and first["count"] == 1, first
    rev, when, files = manager.previous[key]
    manager.previous[key] = (rev, when - 15, files)
    Image.new("RGB", (100, 100)).save(root / "new.jpg")
    assert manager.check(db, key, automatic=True)["waiting"]
    rev, when, files = manager.previous[key]
    manager.previous[key] = (rev, when - 15, files)
    job = manager.check(db, key, automatic=True)["job"]
    result = wait_for_job_via_client(client, job)
    assert result["status"] == "completed", result
    assert result["result"]["imported"] == 1
    assert call("save", id=key, revision=1, path=str(root), mode="paused").status_code == 200
    assert call("check", id=key).status_code == 400
    assert call("stop", id=key, revision=1).status_code == 400


def test_preview_is_read_only_and_approved_batch_never_grants_hidden_siblings(app_and_db, tmp_path, monkeypatch):
    from services import library_watcher, photo_ingest, workspace_folders

    root, client, call = _setup(app_and_db, tmp_path)
    app, db = app_and_db
    folder = workspace_folders.add_folder(db, str(root / "USA"), name="USA", link_to_workspace=False)
    # An entire batch of older, unlinked files must not starve the next new photo.
    monkeypatch.setattr(library_watcher, "BATCH", 1)
    Image.new("RGB", (128, 96)).save(root / "USA" / "absent.jpg")
    hidden = photo_ingest.add_photo(db, folder_id=folder, filename="absent.jpg", extension=".jpg",
                                    file_size=12, file_mtime=1)
    db.commit()
    draft = dict(path=str(root), mode="auto", exclusions=["Exports"])
    preview = call("preview", **draft).json
    assert preview["count"] == 1 and preview["existing"] == 0
    assert preview["sample"] == [str(root / "USA" / "bird.jpg")]
    assert "existing records need review" in preview["message"]
    assert db.library.sources() == []
    assert call("save", **draft, coverage="wrong").status_code == 400
    source = call("save", **draft, coverage=preview["coverage"]).json["id"]
    before = call("check", id=source).json
    job = call("add", id=source, token=before["token"]).json
    status = wait_for_job_via_client(client, job["job"])
    assert status["status"] == "completed", status
    assert not db.library.contains(hidden)
    assert db.photo_visibility.visible_photo_ids(status["result"]["photo_ids"]) == status["result"]["photo_ids"]
    assert status["result"]["collection_id"] in [row["id"] for row in db.library.imports()]
    assert call("preview", id=source, revision=1, **draft).json["existing"] == 1
    result = client.post("/api/library/navigation", json=dict(
        section="folders", view={"version":1, "source":{"kind":"library"}})).json
    assert any(row["path"] == str(root) for row in result["folders"]), result


def test_output_is_excluded_before_the_first_write(app_and_db, tmp_path):
    import pytest
    from services.library_sources import reserve_output

    _, db = app_and_db
    root, client, call = _setup(app_and_db, tmp_path)
    source = call("save", path=str(root)).json["id"]
    with pytest.raises(ValueError, match="separate"):
        reserve_output(db, str(root))
    reserve_output(db, str(root / "Exports"))
    assert call("check", id=source).json["count"] == 1


def test_automatic_import_defers_bad_images_and_detects_replaced_root(app_and_db, tmp_path):
    app, db = app_and_db
    root, client, call = _setup(app_and_db, tmp_path)
    (root / "broken.jpg").write_bytes(b"partial transfer")
    key = call("save", path=str(root), recursive=False, mode="auto").json["id"]
    manager = app.extensions["library_sources"]
    assert manager.check(db, key, automatic=True)["waiting"]
    rev, when, files = manager.previous[key]
    manager.previous[key] = (rev, when - 15, files)
    report = manager.check(db, key, automatic=True)
    assert "could not decode" in report["message"] and "job" not in report
    root.rename(tmp_path / "disconnected")
    root.mkdir()
    assert call("check", id=key).status_code == 400
    assert call("save", id=key, revision=1, path=str(root)).status_code == 400
    assert call("stop", id=key, revision=1).status_code == 200


def test_review_batch_fails_if_the_folder_was_paused_before_admission(app_and_db, tmp_path):
    import pytest
    from services.library_sources import stamp, validate_batch

    app, db = app_and_db
    root, client, call = _setup(app_and_db, tmp_path)
    key = call("save", path=str(root)).json["id"]
    selected = str(root / "USA" / "bird.jpg")
    batch = dict(id=key, revision=1, files={selected: stamp(selected)})
    assert call("save", id=key, revision=1, path=str(root), mode="paused").status_code == 200
    with pytest.raises(ValueError, match="paused"):
        validate_batch(db, batch, app.config["THUMB_CACHE_DIR"])


def _without_grant(db, photo_ids):
    """Keep photos in the library without a catalog grant, as an upgraded earlier import can.

    New imports and ``retain_photos`` grant visibility since workspaces were
    retired, so only data from before that change reaches review this way.
    """
    with db.transaction():
        for pid in photo_ids:
            db.conn.execute("DELETE FROM workspace_photos WHERE photo_id=?", (pid,))
            db.conn.execute("DELETE FROM workspace_folders WHERE folder_id=(SELECT folder_id FROM photos WHERE id=?)",
                            (pid,))
    assert all(db.library.contains(pid) for pid in photo_ids)
    assert db.photo_visibility.visible_photo_ids(photo_ids) == []


def test_folder_import_review_resumes_without_granting_workspace_access(app_and_db, tmp_path):
    _, db = app_and_db
    root, client, call = _setup(app_and_db, tmp_path)
    key = call("save", path=str(root), exclusions=["Exports"]).json["id"]
    receipt = call("add", id=key, token=call("check", id=key).json["token"]).json
    job = wait_for_job_via_client(client, receipt["job"])
    assert job["status"] == "completed", job
    result = job["result"]
    assert result["imported"] == 1
    assert client.post("/api/library/resolve", json={"view":{"version":1,"source":{"kind":"library"}}}).json["total"] == 4
    assert db.photo_visibility.visible_photo_ids(result["photo_ids"]) == result["photo_ids"]
    _without_grant(db, result["photo_ids"])
    response = client.post(
        "/api/review/imports",
        json=dict(
            expected_workspace_id=db.catalog_key,
            run_key="check",
            collection_ids=[result["collection_id"]],
            tasks=["quality", "species"],
        ),
    )
    assert response.status_code == 200, response.json
    pid, = result["photo_ids"]
    scope = dict(expected_workspace_id=db.catalog_key, run_key="check")
    assert client.get(f"/api/photos/{pid}").status_code == 404
    for task in ("quality", "species"):
        params = dict(scope, task=task)
        queue = client.get("/api/review/imports/queue", query_string=params)
        assert queue.status_code == 200 and not queue.json["unavailable"], queue.json
        group, = queue.json["groups"]
        assert group["photo_ids"] == [pid]
        assert client.get(group["thumbnail_url"]).status_code == 200
        details = client.get("/api/review/imports/queue", query_string=dict(params, group_key=group["key"]))
        assert details.status_code == 200, details.json
        frame, = details.json["evidence"]["frames"]
        assert frame["id"] == pid
        assert client.get(frame["preview_url"]).status_code == 200
        assert client.get(frame["preview_url"].replace(f"/{pid}/", "/1/")).status_code == 404
    report = dict(scope, task="quality", request_id="checked", actor="photographer", activity="decide",
                  expected_revision=0, photo_ids=[pid])
    assert client.post("/api/review/imports/activity", json=dict(report, photo_ids=[1])).status_code == 409
    assert client.post("/api/review/imports/activity", json=report).status_code == 200
    again = client.post("/api/review/imports", json=dict(scope, collection_ids=[result["collection_id"]],
                                                        tasks=["quality","species"]))
    assert again.json["revision"] == 1
    assert db.photo_visibility.visible_photo_ids(result["photo_ids"]) == []


def test_mixed_import_review_only_extends_access_for_the_recorded_library_members(app_and_db):
    from services import photo_ingest, workspace_folders

    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        folder = workspace_folders.add_folder(db, "/separate", name="Separate", link_to_workspace=False)
        approved, sibling = [
            photo_ingest.add_photo(db, folder_id=folder, filename=name, extension=".jpg", file_size=100, file_mtime=1)
            for name in ("approved.jpg", "sibling.jpg")
        ]
        db.library.retain_photos([approved, sibling])
    _without_grant(db, [approved, sibling])
    with db.transaction():
        cid = db.collections.add_import("Folder import", [approved])
        db.library.save_review(cid, "original", [approved])
        other = db.collections.add_import("One-time import", [1])
        unrelated = db.collections.add_import("Unrelated", [sibling])
    _without_grant(db, [approved, sibling])
    args = dict(expected_workspace_id=db.catalog_key, run_key="combined")
    body = dict(args, tasks=["quality"], collection_ids=[cid, other])
    assert client.post("/api/review/imports", json=dict(body, collection_ids=[cid, unrelated])).status_code == 409
    assert client.post("/api/review/imports", json=body).json["photo_count"] == 2
    with db.transaction():
        db.collections.delete(cid)
    queue = client.get("/api/review/imports/queue", query_string=dict(args, task="quality")).json
    assert {pid for group in queue["groups"] for pid in group["photo_ids"]} == {1, approved}
    assert db.photo_visibility.visible_photo_ids([approved, sibling]) == []


def test_manual_and_automatic_discovery(app_and_db, tmp_path):
    import threading

    app, db = app_and_db
    root, client, call = _setup(app_and_db, tmp_path)
    key = call("save", path=str(root), exclusions=["Exports"]).json["id"]
    reply = client.post("/api/jobs/library-discovery", json={"catalog": db.library.catalog(), "id": key})
    manual = wait_for_job_via_client(client, reply.json["job_id"])
    assert manual["status"] == "completed", manual
    manager = app.extensions["library_sources"]
    automatic = wait_for_job_via_client(client, manager.schedule(db.catalog_key, threading.Event()))
    assert automatic["result"]["noop"], automatic
    assert automatic["origin"] != manual["origin"]


def test_automatic_discovery_counts_a_queued_import_as_a_change(app_and_db, tmp_path):
    import threading

    app, db = app_and_db
    root, client, call = _setup(app_and_db, tmp_path)
    Image.new("RGB", (64, 64)).save(root / "new.jpg")
    key = call("save", path=str(root), recursive=False, mode="auto").json["id"]
    manager = app.extensions["library_sources"]
    first = wait_for_job_via_client(client, manager.schedule(db.catalog_key, threading.Event()))
    assert first["status"] == "completed", first
    rev, when, files = manager.previous[key]
    manager.previous[key] = (rev, when - 15, files)
    queued = wait_for_job_via_client(client, manager.schedule(db.catalog_key, threading.Event()))
    assert queued["status"] == "completed", queued
    assert not queued["result"]["noop"], queued
    assert "1 with new results" in queued["result"]["summary"], queued
    source = db.library.source_by_id(key)
    assert source["status"].startswith("Queued 1 photos"), source
    imported = wait_for_job_via_client(client, source["job"])
    assert imported["status"] == "completed", imported
    again = wait_for_job_via_client(client, manager.schedule(db.catalog_key, threading.Event()))
    assert again["result"]["noop"], again
    assert "0 with new results" in again["result"]["summary"], again
