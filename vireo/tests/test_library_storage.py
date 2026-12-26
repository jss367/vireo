"""Local storage jobs must act only on explicitly reviewed Library originals."""

from pathlib import Path

import pytest
from wait import wait_for_job_via_client

CACHE = "/api/jobs/offline-cache"
ESTIMATE = "/api/storage/release-preview"
RELEASE = "/api/jobs/release-local-originals"


def _targets(client, ids):
    view = {"version": 1, "source": {"kind": "library"}}
    result = client.post("/api/library/resolve", json={
        "view": view, "selection": ids, "browse_rules": True, "prepare": True,
    })
    assert result.status_code == 200, result.json
    return {"photo_ids": ids, "preparation_token": result.json["preparation_token"]}


@pytest.mark.parametrize("endpoint", [CACHE, ESTIMATE, RELEASE])
def test_storage_token_rejects_another_scope_and_stale_original(app_and_db, endpoint):
    app, db = app_and_db
    client = app.test_client()
    targets = _targets(client, [1, 2])
    for scope in [{"all_cached": True}, {"folder_id": 1}, {"collection_id": 1}]:
        body = {"preparation_token": targets["preparation_token"], **scope}
        assert client.post(endpoint, json=body).status_code == 400
    assert client.post(endpoint, json={**targets, "photo_ids": [1]}).status_code == 409
    db.conn.execute("UPDATE photos SET file_mtime=file_mtime+1 WHERE id=1")
    db.commit()
    assert client.post(endpoint, json=targets).status_code == 409


def test_storage_changed_after_estimate_keeps_cached_copy(client_with_photo):
    app, db, pid = client_with_photo
    client = app.test_client()
    targets = _targets(client, [pid])
    started = client.post(CACHE, json=targets)
    assert started.status_code == 200, started.json
    assert wait_for_job_via_client(client, started.json["job_id"])["status"] == "completed"
    cached = Path(app.config["THUMB_CACHE_DIR"]).parent / db.caches.offline_original_get(pid)["original_path"]
    assert client.post(ESTIMATE, json=targets).json["cached"] == 1
    db.conn.execute("UPDATE photos SET filename='new.jpg' WHERE id=?", (pid,))
    db.commit()
    assert client.post(RELEASE, json=targets).status_code == 409
    assert cached.is_file()


def test_queued_library_cache_rechecks_the_original(client_with_photo, monkeypatch):
    from web import job_launchers

    app, db, pid = client_with_photo
    client = app.test_client()
    targets = _targets(client, [pid])
    run = job_launchers._run_offline_cache

    def replace_before_work(ctx, job, thread_db, *args):
        with thread_db.transaction():
            thread_db.conn.execute("UPDATE photos SET file_mtime=file_mtime+1 WHERE id=?", (pid,))
        return run(ctx, job, thread_db, *args)

    monkeypatch.setattr(job_launchers, "_run_offline_cache", replace_before_work)
    started = client.post(CACHE, json=targets)
    assert started.status_code == 200, started.json
    job = wait_for_job_via_client(client, started.json["job_id"])
    assert job["status"] == "failed"
    assert any("selection changed" in message for message in job["errors"])
    assert db.caches.offline_original_get(pid) is None
