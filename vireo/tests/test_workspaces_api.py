"""Library settings and folder operations."""

import pytest
from services import workspace_folders


def test_get_catalog(app_and_db):
    """GET /api/catalog returns the library and its folders."""
    app, db = app_and_db
    client = app.test_client()
    resp = client.get("/api/catalog")
    assert resp.status_code == 200
    data = resp.get_json()
    assert "id" in data
    assert "name" in data
    assert "folders" in data
    assert isinstance(data["folders"], list)


def test_catalog_identity_skips_folder_counts(app_and_db, monkeypatch):
    """Navigation can identify the catalog without counting photos."""

    app, db = app_and_db
    client = app.test_client()
    ws_id = db.catalog_key

    def fail_folder_lookup(*args, **kwargs):
        raise AssertionError("Catalog identity must not load folder photo counts")

    monkeypatch.setattr(workspace_folders, "get_workspace_folder_roots", fail_folder_lookup)
    resp = client.get("/api/catalog?include_folders=0")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["id"] == ws_id
    assert data["name"] == "Library"
    assert "folders" not in data


def test_catalog_folder_management(app_and_db):
    """Link a folder to the library, then remove it."""
    app, db = app_and_db
    client = app.test_client()

    # Grab a folder id
    folder = db.conn.execute("SELECT id FROM folders LIMIT 1").fetchone()
    fid = folder["id"]

    # Add folder
    add_resp = client.post("/api/catalog/folders", json={"folder_id": fid})
    assert add_resp.status_code == 200
    assert add_resp.get_json()["ok"] is True

    # Verify it's listed
    list_resp = client.get("/api/catalog/folders")
    assert list_resp.status_code == 200
    assert any(f["id"] == fid for f in list_resp.get_json())

    # Remove folder
    rm_resp = client.delete(f"/api/catalog/folders/{fid}")
    assert rm_resp.status_code == 200
    assert rm_resp.get_json()["ok"] is True

    # Verify it's gone
    list_resp2 = client.get("/api/catalog/folders")
    assert not any(f["id"] == fid for f in list_resp2.get_json())


def test_add_folder_missing_id(app_and_db):
    """POST folders without folder_id returns 400."""
    app, db = app_and_db
    client = app.test_client()

    resp = client.post("/api/catalog/folders", json={})
    assert resp.status_code == 400
    assert "error" in resp.get_json()


def test_add_unknown_folder_returns_not_found(app_and_db):
    app, _ = app_and_db
    response = app.test_client().post("/api/catalog/folders", json={"folder_id": 999999})
    assert response.status_code == 404
    assert "Folder" in response.get_json()["error"]


@pytest.mark.parametrize("invalid", [[], ["x"], "x", 5, True])
def test_catalog_config_rejects_non_object_updates(app_and_db, invalid):
    app, _ = app_and_db
    client = app.test_client()
    original = {"classification_threshold": 0.75}
    assert client.post("/api/catalog/config", json=original).status_code == 200
    assert client.post("/api/catalog/config", json=invalid).status_code == 400
    assert client.get("/api/catalog/config").get_json() == original


def test_catalog_update_validates_replacement_overrides(app_and_db):
    app, _ = app_and_db
    client = app.test_client()
    for bad in ([], "x", 5, True):
        response = client.put("/api/catalog", json={"config_overrides": bad})
        assert response.status_code == 400
    for overrides in ({"classification_threshold": 0.5}, None):
        response = client.put("/api/catalog", json={"config_overrides": overrides})
        assert response.status_code == 200
        assert client.get("/api/catalog/config").get_json() == (overrides or {})


def test_catalog_config_get_and_set(app_and_db):
    """GET config initially empty, POST sets overrides, GET reads them back."""
    app, db = app_and_db
    client = app.test_client()

    # Initial config should be empty (no overrides)
    resp = client.get("/api/catalog/config")
    assert resp.status_code == 200
    initial = resp.get_json()
    assert isinstance(initial, dict)
    # A new catalog has no overrides set
    assert len(initial) == 0

    # Set some overrides
    overrides = {
        "classification_threshold": 0.75,
        "grouping_window_seconds": 120,
    }
    set_resp = client.post("/api/catalog/config", json=overrides)
    assert set_resp.status_code == 200
    set_data = set_resp.get_json()
    assert set_data["ok"] is True
    assert set_data["overrides"]["classification_threshold"] == 0.75
    assert set_data["overrides"]["grouping_window_seconds"] == 120

    # Read them back
    get_resp = client.get("/api/catalog/config")
    assert get_resp.status_code == 200
    config = get_resp.get_json()
    assert config["classification_threshold"] == 0.75
    assert config["grouping_window_seconds"] == 120


def test_catalog_config_detector_confidence_override(app_and_db):
    """POST detector_confidence override is accepted by the API and reaches get_effective_config.

    Regression for #648: the API whitelist used to silently drop detector_confidence,
    so the read-time threshold filter promised in the #636 CHANGELOG was unreachable
    via the public API.
    """
    import config as cfg

    app, db = app_and_db
    client = app.test_client()

    resp = client.post("/api/catalog/config", json={"detector_confidence": 0.05})
    assert resp.status_code == 200
    stored = resp.get_json()["overrides"]
    assert stored["detector_confidence"] == 0.05

    effective = db.get_effective_config(cfg.load())
    assert effective["detector_confidence"] == 0.05

    # Clearing via null removes the override and reverts to the global default
    clear_resp = client.post("/api/catalog/config", json={"detector_confidence": None})
    assert clear_resp.status_code == 200
    assert "detector_confidence" not in clear_resp.get_json()["overrides"]
    assert db.get_effective_config(cfg.load())["detector_confidence"] == cfg.DEFAULTS["detector_confidence"]


def test_catalog_config_ignores_unknown_keys(app_and_db):
    """Only allowed keys are stored; unknown keys are silently ignored."""
    app, db = app_and_db
    client = app.test_client()

    payload = {
        "classification_threshold": 0.5,
        "similarity_threshold": 0.8,
        "grouping_window_seconds": 60,
        "unknown_key": "should_be_dropped",
        "api_key": "secret",
    }
    resp = client.post("/api/catalog/config", json=payload)
    assert resp.status_code == 200
    stored = resp.get_json()["overrides"]

    # Only allowed keys present
    assert "classification_threshold" in stored
    assert "similarity_threshold" in stored
    assert "grouping_window_seconds" in stored
    assert "unknown_key" not in stored
    assert "api_key" not in stored

def _mark_local(db, workspace_id):
    """Insert a fake local_workspaces row so has_local_workspace(db, ws) is True."""
    db.conn.execute(
        "INSERT OR REPLACE INTO local_workspaces (workspace_id, state, created_at) VALUES (?, 'active', 0)",
        (workspace_id,),
    )
    db.conn.commit()


def _stage_folder_locally(db, workspace_id, folder_id):
    """Simulate a locally-staged folder so ``folder_has_local_workspace`` is True."""
    _mark_local(db, workspace_id)
    db.conn.execute(
        """INSERT OR REPLACE INTO local_workspace_folders
           (workspace_id, folder_id, source_path, local_path, is_root, root_index)
           VALUES (?, ?, '/nas/src', '/local/dst', 1, 0)""",
        (workspace_id, folder_id),
    )
    db.conn.commit()


def test_add_folder_rejected_while_workspace_is_local(app_and_db):
    """A workspace working locally has its paths rebased into the managed copy;
    adding a folder here would leave it untracked by the manifest and local
    workspace folders, so the endpoint must refuse until sync or discard."""
    app, db = app_and_db
    client = app.test_client()
    ws_id = db.catalog_key
    folder = db.conn.execute("SELECT id FROM folders LIMIT 1").fetchone()
    fid = folder["id"]
    _mark_local(db, ws_id)
    resp = client.post("/api/catalog/folders", json={"folder_id": fid})
    assert resp.status_code == 409
    assert "working locally" in resp.get_json()["error"]


def test_remove_folder_rejected_while_workspace_is_local(app_and_db):
    """Removing a staged root while local work is active would leave the
    manifest and local_workspace_folders covering paths the UI no longer
    shows; the endpoint must refuse until sync or discard."""
    app, db = app_and_db
    client = app.test_client()
    ws_id = db.catalog_key
    folder = db.conn.execute("SELECT id FROM folders LIMIT 1").fetchone()
    fid = folder["id"]
    # Link the folder before the workspace is marked local.
    client.post("/api/catalog/folders", json={"folder_id": fid})
    _mark_local(db, ws_id)
    resp = client.delete(f"/api/catalog/folders/{fid}")
    assert resp.status_code == 409
    assert "working locally" in resp.get_json()["error"]


def test_folder_relocate_rejected_when_folder_is_locally_staged(app_and_db, tmp_path):
    """Relocating a folder that another workspace has staged locally would
    rebase the folders row out from under local_workspace_folders and the
    manifest, so a later sync/discard could not restore the source layout.
    The endpoint must refuse until that workspace's local copy is resolved."""
    app, db = app_and_db
    client = app.test_client()
    active = client.get("/api/catalog").get_json()
    folder = db.conn.execute("SELECT id FROM folders LIMIT 1").fetchone()
    fid = folder["id"]
    _stage_folder_locally(db, active["id"], fid)
    new_path = str(tmp_path / "somewhere-new")
    (tmp_path / "somewhere-new").mkdir()
    resp = client.post(f"/api/folders/{fid}/relocate", json={"path": new_path})
    assert resp.status_code == 409
    assert "staged locally" in resp.get_json()["error"]
    assert "workspace" not in resp.get_json()["error"].lower()


def test_folder_delete_rejected_when_folder_is_locally_staged(app_and_db):
    """Deleting a folder covered by a workspace's local_workspace_folders row
    removes the folders row the manifest depends on, leaving sync/discard
    unable to restore the catalog. The endpoint must refuse."""
    app, db = app_and_db
    client = app.test_client()
    active = client.get("/api/catalog").get_json()
    folder = db.conn.execute("SELECT id FROM folders LIMIT 1").fetchone()
    fid = folder["id"]
    _stage_folder_locally(db, active["id"], fid)
    resp = client.delete(f"/api/folders/{fid}")
    assert resp.status_code == 409
    assert "staged locally" in resp.get_json()["error"]
    assert "workspace" not in resp.get_json()["error"].lower()


def test_move_folder_job_rejected_when_folder_is_locally_staged(
    app_and_db, tmp_path,
):
    """POST /api/jobs/move-folder must refuse when the target folder is
    covered by any workspace's local_workspace_folders row. Without the
    guard the job runs move_folder(), which reaches db.moves_merge.move_folder_path()
    and rebases the folders row out from under local_workspace_folders and
    the manifest — the owning workspace's next status would fall into
    missing-local recovery and sync/discard could no longer restore the
    catalog."""
    app, db = app_and_db
    client = app.test_client()
    active = client.get("/api/catalog").get_json()
    folder = db.conn.execute("SELECT id FROM folders LIMIT 1").fetchone()
    fid = folder["id"]
    # Any workspace holding this folder in local_workspace_folders must
    # block the move — the folder's path is rebased into the managed copy,
    # not the value the job's move_folder would try to move.
    _stage_folder_locally(db, active["id"], fid)

    dst = str(tmp_path / "move_folder_dst")
    (tmp_path / "move_folder_dst").mkdir()
    resp = client.post("/api/jobs/move-folder", json={
        "folder_id": fid,
        "destination": dst,
    })
    assert resp.status_code == 409, resp.get_json()
    assert "staged locally" in resp.get_json()["error"]
    assert "workspace" not in resp.get_json()["error"].lower()


@pytest.mark.parametrize(("method", "path"), [
    ("GET", "/api/workspaces"), ("POST", "/api/workspaces"),
    ("POST", "/api/workspaces/1/activate"), ("DELETE", "/api/workspaces/1"),
    ("POST", "/api/library/transition"),
])
def test_retired_routes_cannot_change_the_library(app_and_db, method, path):
    app, db = app_and_db
    response = app.test_client().open(path, method=method, json={"name": "Other"})
    assert response.status_code in (404, 405)
    assert db.conn.execute("SELECT count(*) FROM catalog_settings").fetchone()[0] == 1
