"""Freshness, scope and incremental job behavior using the real catalog and runner."""

import audit
import pytest
from repositories.audit_coverage import RULES
from test_audit_jobs import _review, _start
from wait import wait_for_job_via_client


@pytest.fixture
def library(app_and_db, tmp_path):
    app, db = app_and_db
    root = tmp_path / "originals"
    root.mkdir()
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(root),))
        db.conn.execute("UPDATE folders SET path=? WHERE id=2", (str(root / "January"),))
    (root / "January").mkdir()
    for name in ("bird1.jpg", "January/bird2.jpg", "bird3.jpg"):
        (root / name).write_bytes(b"photo")
    return app.test_client(), db


def run(client, check="outstanding", review=None):
    job = wait_for_job_via_client(client, _start(client, check, review), wait_for_history=True)
    assert job["status"] == "completed", job
    return job["result"]["counts"]


def coverage(client, review=None):
    headers = {"X-Vireo-Review": review} if review else {}
    response = client.get("/api/audit/summary", headers=headers)
    assert response.status_code == 200
    return response.json["coverage"]


def calendar(client):
    response = client.post("/api/library/resolve", json={
        "view": {"version": 1, "source": {"kind": "library"}}, "calendar": True,
    })
    assert response.status_code == 200
    return response.json["audits"]


def test_version_change_is_visible_and_reruns_just_that_check(library, monkeypatch):
    client, db = library
    assert all(c["never"] == 3 for c in coverage(client).values())
    assert set(run(client)) == set(RULES)
    assert run(client) == {}
    assert all(day["audited"] == 1 for day in calendar(client).values())
    first = db.audit.reports(None)
    original_version = len(RULES["clocks"])
    assert first["clocks"]["version"] == original_version
    assert db.audit.get_runs()["clocks"]["version"] == original_version
    why = "Recognize clock resets across more than one folder."
    monkeypatch.setitem(RULES, "clocks", (*RULES["clocks"], why))
    pending = coverage(client)
    assert pending["clocks"]["changes"] == [why]
    assert pending["clocks"]["rules_changed"] == 3
    assert all(day["audited"] == 0 and day["last_audit"] for day in calendar(client).values())
    assert run(client) == {"clocks": 0}
    assert db.audit.reports(None)["clocks"]["version"] == original_version + 1
    assert db.audit.reports(None)["gps"] == first["gps"]
    assert db.audit.reports(None, first["clocks"]["job_id"])["clocks"]["version"] == original_version
    assert run(client) == {}
    assert all(day["audited"] == 1 for day in calendar(client).values())


def test_keyword_and_xmp_changes_preserve_other_findings(library, monkeypatch):
    client, db = library
    assert run(client)["drift"] == 2
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id=1")
        db.conn.execute("UPDATE photos SET rating=5 WHERE id=2")
        db.conn.execute("UPDATE photos SET xmp_mtime=5 WHERE id=3")
    assert coverage(client)["drift"]["evidence_changed"] == 2
    read = []
    original = audit._photo_drift

    def track(worker, photo, path):
        read.append(photo["id"])
        return original(worker, photo, path)

    monkeypatch.setattr(audit, "_photo_drift", track)
    assert run(client) == {"drift": 1}
    assert sorted(read) == [1, 3]
    job = db.audit.reports(None)["drift"]["job_id"]
    report = client.get(f"/api/audit/reports/{job}/drift").json
    assert [r["photo_id"] for r in report["rows"]] == [2]
    assert run(client) == {}


def test_recheck_missing_original_keeps_unaffected_report_and_dates(library, tmp_path):
    client, db = library
    (tmp_path / "originals" / "bird1.jpg").unlink()
    assert run(client)["orphans"] == 1
    before = dict(db.conn.execute("SELECT photo_id, ran_at FROM photo_audit_checks WHERE check_name='orphans'"))
    with db.transaction():
        db.conn.execute("UPDATE photos SET filename='renamed.jpg' WHERE id=2")
    assert coverage(client)["orphans"]["evidence_changed"] == 1
    assert run(client)["orphans"] == 2
    after = dict(db.conn.execute("SELECT photo_id, ran_at FROM photo_audit_checks WHERE check_name='orphans'"))
    assert after[1] == before[1] and after[2] != before[2] and after[3] == before[3]


def test_context_settings_and_noop_writes(library, monkeypatch):
    import config

    client, db = library
    run(client)
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp=timestamp, rating=3")
    assert run(client) == {}
    with db.transaction():
        db.conn.execute("UPDATE photos SET exif_data='{}' WHERE id=1")
    status = coverage(client)
    assert status["gps"]["evidence_changed"] == 2
    assert status["clocks"]["evidence_changed"] == 3
    assert set(run(client)) == {"gps", "clocks"}
    prior = config.load()
    monkeypatch.setattr(config, "load", lambda: {**prior, "detector_confidence": 0.88})
    assert coverage(client)["subjects"]["evidence_changed"] == 3
    assert set(run(client)) == {"subjects"}
    with db.transaction():
        db.conn.execute("UPDATE photos SET quality_score=1 WHERE id=1")
    assert run(client)["subjects"] == 1
    assert run(client) == {}


def test_clock_repair_token_inputs_invalidate_camera_clocks(library):
    client, db = library
    run(client)
    with db.transaction():
        db.conn.execute("UPDATE photos SET file_hash='abc' WHERE id=1")
    assert coverage(client)["clocks"]["evidence_changed"] == 3
    assert set(run(client)) == {"clocks"}
    with db.transaction():
        db.conn.execute("UPDATE photos SET file_mtime=99 WHERE id=1")
    assert coverage(client)["clocks"]["evidence_changed"] == 3
    assert "clocks" in set(run(client))
    assert run(client) == {}


def test_gps_incremental_reads_whole_affected_folder_and_preserves_other_jumps(library):
    from test_gps_jumps import _add_outing

    client, db = library
    changed, ids = _add_outing(db, "first", [(0, 32, -117), (1, 37, -117)])
    other, _ = _add_outing(db, "second", [(0, 38, -117), (1, 40, -117)])
    assert run(client, "gps") == {"gps": 2}
    with db.transaction():
        db.conn.execute("UPDATE photos SET exif_data=json_set(exif_data,'$.Composite.GPSLatitude',32) WHERE id=?",
                        (ids[1],))
    assert coverage(client)["gps"]["evidence_changed"] == 2
    assert run(client)["gps"] == 1
    job = db.audit.reports(None)["gps"]["job_id"]
    result = client.get(f"/api/audit/reports/{job}/gps").json
    assert [row["folder_id"] for row in result] == [other]
    assert changed != other


def test_new_frame_affects_neighbors_and_disappearing_frame_does_too(library):
    from services import photo_ingest

    client, db = library
    run(client)
    added = photo_ingest.add_photo(db, folder_id=1, filename="bird4.jpg", extension=".jpg",
                                   file_size=42, file_mtime=1, timestamp="2024-01-15T11:00:00")
    status = coverage(client)
    assert status["gps"]["never"] == 1 and status["gps"]["evidence_changed"] == 2
    assert status["clocks"]["evidence_changed"] == 3
    assert status["drift"]["current"] == 3
    run(client)
    with db.transaction():
        db.audit.remove_orphan_rows([added])
    assert coverage(client)["gps"]["evidence_changed"] == 2
    assert set(run(client)) == {"subjects", "clocks", "gps"}


def test_edit_while_scanning_never_certifies_new_evidence(library, monkeypatch):
    client, db = library
    original = audit.check_drift

    def edit(worker, progress):
        rows = original(worker, progress)
        with db.transaction():
            db.conn.execute("UPDATE photos SET xmp_mtime=3 WHERE id=1")
        return rows

    with monkeypatch.context() as patch:
        patch.setattr(audit, "check_drift", edit)
        run(client, "drift")
    assert coverage(client)["drift"]["current"] == 2
    assert set(run(client)) == set(RULES)
    assert run(client) == {}


def test_scoped_coverage_survives_history_pruning_and_excludes_unavailable(library, tmp_path):
    client, db = library
    token, _ = _review(client, [1, 2])
    root = tmp_path / "originals"
    (root / "January").rename(tmp_path / "disconnected")
    assert set(run(client, review=token)) == set(RULES)
    assert coverage(client, token)["orphans"]["current"] == 1
    assert coverage(client)["orphans"]["current"] == 0
    assert sum(d["audited"] for d in calendar(client).values()) == 1
    (tmp_path / "disconnected").rename(root / "January")
    assert set(run(client, review=token)) == {"drift", "orphans"}
    with db.transaction():
        db.conn.execute("DELETE FROM audit_reports")
        db.conn.execute("DELETE FROM job_history")
    assert run(client, review=token) == {}
    assert sum(d["audited"] for d in calendar(client).values()) == 2
    assert not db.audit.get_runs()


def test_disconnected_folder_after_a_successful_scan_needs_rechecking(library, tmp_path):
    client, _ = library
    run(client)
    january = tmp_path / "originals" / "January"
    disconnected = january.rename(tmp_path / "disconnected")
    run(client, "orphans")
    status = coverage(client)
    assert status["orphans"]["evidence_changed"] == status["drift"]["evidence_changed"] == 1
    assert status["gps"]["current"] == 3
    disconnected.rename(january)
    assert set(run(client)) == {"drift", "orphans"}
    assert run(client) == {}


def test_version_90_upgrade_does_not_certify_historical_records(library):
    import schema

    client, db = library
    with db.transaction():
        db.conn.execute("INSERT INTO photo_audit_coverage VALUES (1, '2026-12-05')")
        db.audit.record_run("gps", 4)
        db.audit.save_report("old", None, "gps", 4, b"report")
        db.conn.execute("ALTER TABLE audit_reports DROP COLUMN version")
        db.conn.execute("ALTER TABLE audit_runs DROP COLUMN version")
        triggers = db.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='trigger' AND name GLOB 'trg_audit_*'").fetchall()
        for trigger, in triggers:
            db.conn.execute(f'DROP TRIGGER "{trigger}"')
        db.conn.execute("DROP TABLE audit_evidence")
        db.conn.execute("DROP TABLE photo_audit_checks")
        db.conn.execute("PRAGMA user_version=90")
    schema._apply_pending(db.conn)
    assert db.audit.get_runs()["gps"]["version"] is None
    assert db.audit.reports(None)["gps"]["version"] is None
    assert db.audit.report(None, "old", "gps") == b"report"
    assert calendar(client)["2024-01-15"] == {"audited": 0, "last_audit": "2026-12-05"}
    assert coverage(client)["gps"]["legacy"] == 1
    assert coverage(client)["gps"]["never"] == 2
    run(client)
    assert coverage(client)["gps"]["current"] == 3
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2024-04-01' WHERE id=1")
    assert coverage(client)["gps"]["evidence_changed"] == 2


def test_photos_behind_counts_are_scoped_and_paginated(library, monkeypatch):
    client, db = library
    with db.transaction():
        db.conn.executemany(
            "INSERT INTO photos(folder_id, filename) VALUES (1, ?)", [(f"more-{i}.jpg",) for i in range(49)])
    token, _ = _review(client, [1, 2])
    headers = {"X-Vireo-Review": token}
    url = "/api/audit/outstanding/gps"
    assert client.get(url + "?after=-1").status_code == 400
    assert client.get("/api/audit/outstanding/integrity").status_code == 400
    page = client.get(url).json
    assert len(page["photos"]) == 50
    more = client.get(url + f"?after={page['next']}").json
    assert [p["id"] for p in more["photos"]] == [51, 52]
    assert more["next"] is None
    assert [p["id"] for p in client.get(url, headers=headers).json["photos"]] == [1, 2]
    run(client, review=token)
    with db.transaction():
        db.conn.execute("UPDATE photos SET quality_score=1, exif_data='{}' WHERE id=3")
    assert run(client, review=token) == {}
    assert client.get(url, headers=headers).json["photos"] == []
    with db.transaction():
        db.conn.execute("UPDATE photos SET exif_data='{}' WHERE id=1")
    row, = client.get(url, headers=headers).json["photos"]
    prior_version = len(RULES["gps"])
    assert row["id"] == 1 and row["version"] == prior_version and row["ran_at"]
    monkeypatch.setitem(RULES, "gps", (*RULES["gps"], "Detect more short trips."))
    assert [p["version"] for p in client.get(url, headers=headers).json["photos"]] == [prior_version] * 2


def test_direct_scans_advance_individual_checks_without_reusing_older_findings(library):
    client, db = library
    assert run(client)["drift"] == 2
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id=1")
    assert len(client.get("/api/audit/drift").json) == 1
    assert coverage(client)["drift"]["current"] == 3
    with db.transaction():
        db.conn.execute("UPDATE photos SET xmp_mtime=55 WHERE id=2")
    assert run(client) == {"drift": 1}
    for route in ("subjects", "camera-clocks", "gps-jumps", "orphans"):
        assert client.get(f"/api/audit/{route}").status_code == 200
    assert run(client) == {}


def test_keyword_rename_and_rollback(library):
    client, db = library
    run(client)
    with pytest.raises(ValueError), db.transaction():
        db.conn.execute("UPDATE keywords SET name='Swallow' WHERE name='Cardinal'")
        assert db.audit.coverage.summary(None)["drift"]["evidence_changed"] == 1
        raise ValueError("Cancel edit")
    assert run(client) == {}
    with db.transaction():
        db.conn.execute("UPDATE keywords SET name='Swallow' WHERE name='Cardinal'")
    assert set(run(client)) == {"drift"}


def test_old_rules_prevent_an_intact_banner_even_without_findings(library, monkeypatch):
    client, db = library
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords")
    assert not any(run(client, "all").values())
    assert client.get("/api/audit/summary").json["status"] == "intact"
    monkeypatch.setitem(RULES, "drift", (*RULES["drift"], "Also check embedded keywords."))
    status = client.get("/api/audit/summary").json
    assert status["status"] == "stale"
    assert status["problem_count"] == 0
    assert run(client) == {"drift": 0}
    assert client.get("/api/audit/summary").json["status"] == "intact"


def test_lost_report_rebuilds_one_check_without_dropping_findings(library):
    client, db = library
    assert run(client)["drift"] == 2
    with db.transaction():
        db.conn.execute("DELETE FROM audit_reports WHERE check_name='drift'")
        db.conn.execute("UPDATE photos SET xmp_mtime=3 WHERE id=3")
    assert run(client) == {"drift": 2}
    assert run(client) == {}
