"""Reveal finished photo exports from live and retained job results."""

import export
import pytest
from wait import wait_for_job_via_client


def test_reveal_selects_the_numbered_copy_even_from_history(client_with_photo, tmp_path, monkeypatch):
    app, _, photo_id = client_with_photo
    client = app.test_client()
    calls = []
    monkeypatch.setattr(export, "reveal_exported_files", lambda paths: calls.append(paths) or True)
    job_id = client.post("/api/jobs/export", json={"photo_ids": [photo_id]}).get_json()["job_id"]
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    output = tmp_path / "photos" / "test_2.jpg"
    assert output.is_file()
    assert "files" not in job["result"]
    assert calls == []

    url = f"/api/jobs/{job_id}/reveal-export"
    assert client.post(url, json={"path": str(tmp_path / "photos" / "test.jpg")}).status_code == 200
    with app._job_runner._lock:
        app._job_runner._jobs.pop(job_id)
    assert client.post(url).status_code == 200
    assert calls == [[str(output)], [str(output)]]

    output.unlink()
    assert client.post(url).status_code == 409
    assert len(calls) == 2


@pytest.mark.parametrize(("override", "status"), [
    ({"type": "scan"}, 404),
    ({"workspace_id": -1}, 404),
    ({"status": "running"}, 409),
    ({"result": {"exported": 0}}, 409),
])
def test_reveal_requires_a_finished_export_in_this_library(app_and_db, monkeypatch, override, status):
    app, db = app_and_db
    job = {"type": "export", "workspace_id": db.catalog_key, "status": "completed",
           "result": {"exported": 1, "single_file": __file__}, **override}
    monkeypatch.setattr(app._job_runner, "get", lambda job_id: job)
    monkeypatch.setattr(export, "reveal_exported_files", lambda paths: pytest.fail("unexpected reveal"))
    assert app.test_client().post("/api/jobs/any/reveal-export").status_code == status
