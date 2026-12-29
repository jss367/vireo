"""Audit checks survive page navigation and respect fixed Library reviews."""

from threading import Event

import audit
import pytest
from repositories.audit_coverage import RULES
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client


def _review(client, ids):
    preview = client.post("/api/library/preview", json={
        "action": "collection", "view": {"version": 1, "source": {"kind": "library"}}, "selection": ids,
    })
    assert preview.status_code == 200, preview.json
    result = client.post("/api/library/collections", json={
        "action": "collection", "name": "Selected birds", "token": preview.json["token"],
    })
    assert result.status_code == 200, result.json
    return result.json["review"], result.json["collection"]


def _start(client, check, review=None):
    headers = {"X-Vireo-Review": review} if review else {}
    response = client.post("/api/jobs/audit", json={"check": check, "review": review}, headers=headers)
    assert response.status_code == 200, response.json
    return response.json["job_id"]


def _coverage(db):
    return dict(db.conn.execute("""
        SELECT photo_id, MAX(ran_at) FROM photo_audit_checks
        GROUP BY photo_id, scope HAVING COUNT(*)=?
    """, (len(RULES),)))


@pytest.mark.parametrize("fixed", [False, True])
def test_photo_checks_and_verification_are_separate_actions(app_and_db, tmp_path, fixed):
    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
        db.conn.execute("UPDATE folders SET path=? WHERE id=2", (str(tmp_path / "January"),))
        db.conn.execute("UPDATE photos SET file_size=5")
    (tmp_path / "January").mkdir()
    for name in ["bird1.jpg", "January/bird2.jpg", "bird3.jpg"]:
        (tmp_path / name).write_bytes(b"photo")
    review = _review(client, [1])[0] if fixed else None
    headers = {"X-Vireo-Review": review} if fixed else {}

    def summary():
        return client.get("/api/audit/summary", headers=headers).json

    def run(action):
        job_id = _start(client, action, review)
        job = wait_for_job_via_client(client, job_id, wait_for_history=True)
        assert job["status"] == "completed", job["errors"]
        return job

    total = 1 if fixed else 3
    assert summary()["actions"] == {"photos": {}, "integrity": {}}
    photos = run("photos")
    expected = set(audit.AUDIT_CHECKS) - {"integrity"}
    if fixed:
        expected -= {"untracked", "sidecars"}
    assert set(photos["result"]["counts"]) == expected
    assert photos["result"]["audit_timing"]["units"] == total
    first = summary()
    assert first["integrity"]["checked"] == 0
    assert first["integrity"]["file_bytes"] == total * 5
    assert first["actions"]["photos"]["ran_at"]
    coverage = {pid: first["actions"]["photos"]["ran_at"] for pid in ([1] if fixed else [1, 2, 3])}
    assert _coverage(db) == coverage
    assert first["actions"]["integrity"] == {}
    assert first["checks"]["integrity"] is None

    verified = run("integrity")
    assert [step["id"] for step in verified["steps"]] == ["integrity"]
    assert verified["result"]["audit_timing"]["units"] == total * 5
    second = summary()
    assert second["actions"]["photos"] == first["actions"]["photos"]
    assert second["actions"]["integrity"]["ran_at"]
    assert second["integrity"]["checked"] == total
    run("gps")
    assert summary()["actions"] == second["actions"]
    gps_time = db.audit.reports(review)["gps"]["ran_at"]
    assert _coverage(db) == dict.fromkeys(coverage, gps_time)
    run("photos")
    assert _coverage(db) == dict.fromkeys(coverage, summary()["actions"]["photos"]["ran_at"])
    assert summary()["actions"]["integrity"] == second["actions"]["integrity"]
    assert db.audit.reports(review)["integrity"]["job_id"] == verified["id"]
    if fixed:
        assert client.get("/api/audit/summary").json["actions"] == {"photos": {}, "integrity": {}}


def test_action_estimates_scale_with_photos_and_bytes_without_copying_review_dates(app_and_db):
    from services.audit_jobs import action_summary

    app, db = app_and_db
    client = app.test_client()
    review = _review(client, [1])[0]
    with db.transaction():
        for action, check, units in [("photos", "gps", 100), ("integrity", "integrity", 1000)]:
            db.conn.execute("""
                INSERT INTO job_history(id, type, workspace_id, status, config, result)
                VALUES (?, 'audit', ?, 'completed', json_object('check', ?),
                        json_object('audit_timing', json_object('units', ?, 'seconds', 10)))
            """, (action, db.catalog_key, action, units))
            db.audit.save_report(action, review, check, 0, b"")
    stats = {"total": 200, "file_bytes": 5000}
    assert action_summary(db, "another-review", stats) == {
        "photos": {"seconds": 20}, "integrity": {"seconds": 50},
    }
    assert action_summary(db, None, stats) == {"photos": {}, "integrity": {}}


def test_photo_coverage_excludes_offline_and_late_arrivals_and_survives_pruning(app_and_db, tmp_path, monkeypatch):
    from services import photo_ingest

    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
        db.conn.execute("UPDATE folders SET path=? WHERE id=2", (str(tmp_path / "offline"),))
    original = audit.check_orphans

    def import_during_run(worker_db, **kwargs):
        photo_ingest.add_photo(worker_db, folder_id=1, filename="late.jpg", extension=".jpg",
                               file_size=42, file_mtime=1, timestamp="2024-01-15T11:00:00")
        return original(worker_db, **kwargs)

    monkeypatch.setattr(audit, "check_orphans", import_during_run)
    job_id = _start(client, "all")
    assert wait_for_job_via_client(client, job_id, wait_for_history=True)["status"] == "completed"
    stamp = db.audit.reports(None)["gps"]["ran_at"]
    with db.transaction():
        db.conn.execute("DELETE FROM job_history WHERE id=?", (job_id,))
        db.conn.execute("DELETE FROM audit_reports WHERE job_id=?", (job_id,))
    assert _coverage(db) == {1: stamp, 3: stamp}


def test_all_checks_run_without_page_and_reopen_from_history(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    job_id = _start(client, "all")
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    assert job["status"] == "completed", job["errors"]
    assert job["type"] == "audit" and job["pausable"]
    assert [s["id"] for s in job["steps"]] == list(audit.AUDIT_CHECKS)
    assert all(s["status"] == "completed" for s in job["steps"])
    assert set(db.audit.get_runs()) == set(audit.AUDIT_CHECKS)
    assert job["result"]["counts"]["drift"] == 2
    assert "bird1.jpg" not in str(job["result"])
    reports = client.get("/api/audit/reports").json
    assert not reports["active"]
    assert set(reports["reports"]) == set(audit.AUDIT_CHECKS)
    actions = client.get("/api/audit/summary").json["actions"]
    assert actions["photos"] == {"ran_at": reports["reports"]["gps"]["ran_at"]}
    assert actions["integrity"] == {"ran_at": reports["reports"]["integrity"]["ran_at"]}
    second = _start(client, "drift")
    assert wait_for_job_via_client(client, second)["status"] == "completed"
    assert client.get("/api/audit/reports").json["reports"]["drift"]["job_id"] == second
    older = client.get(f"/api/audit/reports?job_id={job_id}").json["reports"]
    assert older["drift"]["job_id"] == job_id and older["drift"]["superseded"]
    assert not older["gps"]["superseded"]
    report = client.get(f"/api/audit/reports/{job_id}/drift").json
    assert {r["photo_id"] for r in report["rows"]} == {1, 2}
    assert report == client.get("/api/audit/drift?review=1").json


def test_fixed_review_never_publishes_archive_coverage(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
        db.audit.record_run("drift", 17)
    for filename in ("bird1.jpg", "bird3.jpg"):
        (tmp_path / filename).write_bytes(b"photo")
    before = db.audit.get_runs()
    review, collection = _review(client, [1])
    headers = {"X-Vireo-Review": review}
    url = f"/audit?library_review={review}&collection_id="
    assert client.get(url + str(collection)).status_code == 200
    assert client.get(url + "0").status_code == 409
    assert client.get("/api/audit/drift", headers=headers).status_code == 409
    assert client.post("/api/jobs/verify-hashes", headers=headers, json={}).status_code == 409
    job_id = _start(client, "all", review)
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    assert job["status"] == "completed", job["errors"]
    assert job["config"]["collection_name"] == "Selected birds"
    checks = set(audit.AUDIT_CHECKS) - {"untracked", "sidecars"}
    assert set(job["result"]["counts"]) == checks
    assert db.audit.get_runs() == before
    assert db.audit.get_integrity_stats()["checked"] == 1
    assert client.get("/api/audit/reports").json["reports"] == {}
    report_url = f"/api/audit/reports/{job_id}/drift"
    assert client.get(report_url).status_code == 404
    report = client.get(report_url, headers=headers).json
    assert [row["photo_id"] for row in report["rows"]] == [1]
    assert client.get("/api/audit/reports", headers=headers).json["name"] == "Selected birds"
    summary = client.get("/api/audit/summary", headers=headers).json
    assert set(summary["checks"]) == checks
    assert summary["checks"]["drift"]["problem_count"] == 1
    assert summary["integrity"]["total"] == 1
    assert client.post("/api/audit/accept-hash", headers=headers, json={"photo_ids": [3]}).status_code == 404
    for name in ("sidecars", "untracked"):
        assert client.post("/api/jobs/audit", headers=headers, json={"check": name, "review": review}).status_code == 400


def test_hash_recheck_refreshes_missing_originals_in_review(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
    photo = tmp_path / "bird1.jpg"
    photo.write_bytes(b"photo")
    review, _ = _review(client, [1])
    headers = {"X-Vireo-Review": review}
    first = _start(client, "all", review)
    assert wait_for_job_via_client(client, first)["result"]["counts"]["orphans"] == 0
    photo.unlink()
    second = _start(client, "integrity", review)
    job = wait_for_job_via_client(client, second)
    assert job["result"]["counts"] == {"integrity": 0, "orphans": 1}
    assert "1 finding" in job["result"]["summary"]
    assert "audit_timing" not in job["result"]
    assert client.get("/api/audit/summary", headers=headers).json["checks"]["orphans"]["problem_count"] == 1
    assert client.get(f"/api/audit/reports/{first}/orphans", headers=headers).json == []
    rows = client.get(f"/api/audit/reports/{second}/orphans", headers=headers).json
    assert [row["photo_id"] for row in rows] == [1]
    assert db.audit.get_runs() == {}


@pytest.mark.parametrize("body", [{}, {"check": "bogus"}, {"check": "all", "collection_id": 1},
                                  {"check": "gps", "review": "lost"}, {"check": "all", "review": ""}])
def test_bad_scope_cannot_start_whole_audit(app_and_db, body):
    app, _ = app_and_db
    client = app.test_client()
    assert client.post("/api/jobs/audit", json=body).status_code in (400, 409)
    assert client.get("/api/audit/reports").json["active"] is None


def test_pause_join_cancel_and_keep_completed_checks(app_and_db, monkeypatch, tmp_path):
    app, db = app_and_db
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
    client = app.test_client()
    entered, proceed = Event(), Event()
    original = audit.check_orphans

    def blocked(*args, **kwargs):
        entered.set()
        assert proceed.wait(synchronization_timeout(10))
        return original(*args, **kwargs)

    monkeypatch.setattr(audit, "check_orphans", blocked)
    job_id = _start(client, "all")
    try:
        assert entered.wait(synchronization_timeout(10))
        current = client.get("/api/audit/reports").json
        assert current["active"] == job_id
        assert list(current["reports"]) == ["drift"]
        assert _start(client, "all") == job_id
        assert client.post("/api/jobs/audit", json={"check": "gps"}).status_code == 409
        job = client.get(f"/api/jobs/{job_id}").json
        assert job["progress"]["check"] == "orphans"
        assert job["steps"][0]["progress"]["current"] == 3
        assert client.post(f"/api/jobs/{job_id}/pause").status_code == 200
    finally:
        proceed.set()
    wait_for_job_via_client(client, job_id, terminal=("paused",))
    assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    assert job["status"] == "cancelled"
    assert job["steps"][1]["status"] == "cancelled"
    assert list(db.audit.get_runs()) == ["drift"]
    assert list(db.audit.reports(None)) == ["drift"]
    assert not _coverage(db)
    assert db.audit.coverage.summary(None)["drift"]["current"] == 2


def test_camera_and_gps_reports_only_use_evidence_in_the_review(app_and_db, monkeypatch):
    import time_zones
    from services import workspace_folders
    from test_camera_clocks_audit import _add_shoot
    from test_gps_jumps import _add_outing

    monkeypatch.setattr(time_zones, "available", lambda: False)
    app, db = app_and_db
    client = app.test_client()
    clock_folder = workspace_folders.add_folder(db, "/clocks/in", name="in")
    clock_ids = list(_add_shoot(db, clock_folder).values())
    _add_shoot(db, workspace_folders.add_folder(db, "/clocks/out", name="out"))
    fixes = [(0, 32, -117), (100, 32.03, -117), (101, 32.03, -117), (106, 32, -117)]
    gps_folder, gps_ids = _add_outing(db, "selected", fixes)
    _add_outing(db, "excluded", fixes)
    token, _ = _review(client, clock_ids + gps_ids)
    headers = {"X-Vireo-Review": token}

    def report(check):
        job_id = _start(client, check, token)
        job = wait_for_job_via_client(client, job_id)
        assert job["status"] == "completed", job["errors"]
        return client.get(f"/api/audit/reports/{job_id}/{check}", headers=headers).json

    clock, = report("clocks")["findings"]
    assert clock["folder_id"] == clock_folder
    assert all(set(f["refs"]) <= set(clock_ids) for f in clock["fixes"])
    [pair] = clock["breaks"]
    assert (pair["before"]["id"], pair["after"]["id"]) == (clock_ids[11], clock_ids[12])
    # The separate correction job must also use the review's visibility.
    import capture_time

    def inspect_correction(worker_db, ids, **_kwargs):
        assert set(ids) <= set(clock_ids)
        assert worker_db.photo_visibility.visible_photo_ids([1, ids[0]]) == [ids[0]]
        return {"updated": 0}

    monkeypatch.setattr(capture_time, "adjust_capture_time", inspect_correction)
    fix = clock["fixes"][0]
    started = client.post("/api/jobs/capture-time", headers=headers, json={
        "photo_ids": fix["refs"], "expected_state": fix["expected_state"], "mode": "manual", "shift_minutes": 1,
    })
    assert started.status_code == 200
    assert wait_for_job_via_client(client, started.json["job_id"])["status"] == "completed"
    jump, = report("gps")
    assert jump["folder_id"] == gps_folder
    assert jump["ids"] == gps_ids[1:3]
    assert db.audit.get_runs() == {}
    assert client.post("/api/audit/gps-jumps", headers=headers, json={
        "key": jump["key"], "folder_id": gps_folder, "action": "apply",
    }).status_code == 200
    assert report("gps")[0]["reviewed"]


def test_day_trip_uses_only_the_photos_in_the_fixed_review(app_and_db, monkeypatch):
    from test_camera_clocks_audit import _add_day_trip

    app, db = app_and_db
    ids = _add_day_trip(db, monkeypatch)
    client = app.test_client()
    token, _ = _review(client, ids[:-1])
    headers = {"X-Vireo-Review": token}
    job_id = _start(client, "clocks", token)
    assert wait_for_job_via_client(client, job_id)["status"] == "completed"
    report = client.get(f"/api/audit/reports/{job_id}/clocks", headers=headers)
    [finding] = report.json["findings"]
    [option] = [f for f in finding["fixes"] if f.get("same_day")]
    assert option["refs"] == ids[:-1]
    body = {
        "photo_ids": option["refs"], "expected_state": option["expected_state"], "mode": "set_offset",
        "shift_minutes": option["shift_minutes"], "target_offset": option["target_offset"],
    }
    preview = client.post("/api/capture-time/preview", headers=headers, json=body)
    assert preview.status_code == 200
    assert preview.json["count"] == 4 and preview.json["shift_minutes"] == 180
    assert preview.json["samples"][0]["after_time"].startswith("2026-07-01 07:30:00")
    # A narrower correction has its own evidence token, even in the same review.
    body["photo_ids"] = ids[1:3]
    assert client.post("/api/jobs/capture-time", headers=headers, json=body).status_code == 409


def test_interrupted_drift_cannot_replace_last_good_report(app_and_db, monkeypatch):
    app, db = app_and_db
    client = app.test_client()
    first = _start(client, "drift")
    wait_for_job_via_client(client, first, wait_for_history=True)
    before = db.audit.get_runs()

    def failed_scan(_db, progress):
        progress(1, 3, "unreadable.jpg")
        raise OSError("Lost connection")

    monkeypatch.setattr(audit, "check_drift", failed_scan)
    job_id = _start(client, "drift")
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    assert job["status"] == "failed"
    assert job["steps"][0]["status"] == "failed"
    assert "Lost connection" in job["steps"][0]["error"]
    assert db.audit.get_runs() == before
    assert db.audit.reports(None)["drift"]["job_id"] == first
    assert not db.audit.reports(None, job_id)


def test_reports_migration_preserves_previous_workspace_summary(tmp_path):
    import schema
    from canonical_schema import SCHEMA_VERSION
    from db import Database

    path = str(tmp_path / "catalog.db")
    with Database(path) as db:
        with db.transaction():
            db.audit.record_run("gps", 4)
        previous = db.audit.get_runs()
        db.conn.execute("DROP TABLE audit_reports")
        db.conn.execute("PRAGMA user_version=84")
        schema._apply_pending(db.conn)
        assert db.conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert db.audit.get_runs() == previous
        assert db.audit.reports(None) == {}


def test_coverage_migration_requires_a_complete_known_review_scope(app_and_db):
    import json
    import zlib

    import schema

    app, db = app_and_db
    client = app.test_client()
    first, _ = _review(client, [1, 2])
    second, _ = _review(client, [2])
    checks = ["drift", "orphans", "subjects", "clocks", "gps"]
    with db.transaction():
        db.conn.execute("DROP TABLE photo_audit_coverage")
        db.conn.execute("PRAGMA user_version=89")
        for job, scope, steps, count, considered in [
            ("combined", first, [*checks, "integrity"], 2, 2),
            ("recent", second, checks, 1, 1),
            ("incomplete", first, checks[:-1], 2, 2),
            ("skipped", first, checks, 1, 1),
            ("whole", None, checks, 3, 3),
            # Drift saw both photos, but Orphans skipped an offline folder,
            # so its step kept no progress.
            ("offline", first, checks, 2, None),
        ]:
            orphans = {"current": considered, "total": considered} if considered is not None else {}
            tree = json.dumps([{"id": "drift", "progress": {"total": count, "current": count}},
                               {"id": "orphans", "progress": orphans}])
            db.conn.execute("INSERT INTO job_history(id, tree) VALUES (?, ?)", (job, tree))
            for step in steps:
                payload = zlib.compress(b'{"checked":2,"unreadable":0,"cancelled":false}') if step == "integrity" else b""
                db.audit.save_report(job, scope, step, 0, payload)
        db.conn.execute("DELETE FROM job_history WHERE id='combined'")
        db.conn.execute("UPDATE audit_reports SET ran_at='2025-10-02' WHERE job_id='combined'")
        db.conn.execute("UPDATE audit_reports SET ran_at='2025-10-03' WHERE job_id='recent'")
    schema._apply_pending(db.conn)
    assert dict(db.conn.execute("SELECT * FROM photo_audit_coverage")) == {1: "2025-10-02", 2: "2025-10-03"}
    assert not _coverage(db)
    for status in db.audit.coverage.summary(None).values():
        assert (status["legacy"], status["never"], status["current"]) == (2, 1, 0)
