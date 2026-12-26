"""The Audit's Camera Clocks check, its route, and the capture-time mode it uses."""

import json
import os
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from wait import wait_for_job_via_client


def _exif(captured, offset, shutter, gps_error=None, serial=3066996):
    data = {
        "EXIF": {
            "Make": "NIKON CORPORATION",
            "Model": "NIKON D850",
            "DateTimeOriginal": captured.strftime("%Y:%m:%d %H:%M:%S"),
            "SubSecTimeOriginal": 50,
            "OffsetTimeOriginal": offset,
        },
        "MakerNotes": {"SerialNumber": serial, "ShutterCount": shutter},
    }
    if gps_error is not None:
        sign = -1 if offset.startswith("-") else 1
        hours, minutes = offset[1:].split(":")
        offset_minutes = sign * (int(hours) * 60 + int(minutes))
        gps = captured - timedelta(minutes=offset_minutes + gps_error)
        data["Composite"] = {
            "GPSDateTime": gps.strftime("%Y:%m:%d %H:%M:%S.00Z"),
            "GPSLatitude": 32.85,
            "GPSLongitude": -117.0,
        }
    return data


def _add_shoot(db, folder_id):
    """A -05:00 run, then a -07:00 run whose clock is an hour behind GPS."""
    from services import photo_ingest

    ids = {}
    for i in range(12):
        captured = datetime(2026, 1, 25, 12, 53) + timedelta(seconds=20 * i)
        ids[f"_D85{9685 + i:04d}.NEF"] = (captured, "-05:00", 108497 + i, None)
    for i in range(20):
        captured = datetime(2026, 1, 25, 11, 21) + timedelta(seconds=30 * i)
        ids[f"_D85{16 + i:04d}.NEF"] = (captured, "-07:00", 108520 + i, -60)
    photo_ids = {}
    for name, (captured, offset, shutter, gps_error) in ids.items():
        pid = photo_ingest.add_photo(
            db, folder_id=folder_id, filename=name, extension=".nef", file_size=1,
            file_mtime=0.0, timestamp=captured.isoformat(),
        )
        db.conn.execute(
            "UPDATE photos SET exif_data = ? WHERE id = ?",
            (json.dumps(_exif(captured, offset, shutter, gps_error)), pid),
        )
        photo_ids[name] = pid
    db.conn.commit()
    return photo_ids


@pytest.fixture
def clocks_db(tmp_path):
    from db import Database
    from services import workspace_folders

    db = Database(str(tmp_path / "test.db"))
    ws = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws)
    folder_id = workspace_folders.add_folder(db, str(tmp_path / "2026-01-25"), name="2026-01-25")
    photo_ids = _add_shoot(db, folder_id)
    yield db, folder_id, photo_ids
    db.close()


def test_check_finds_the_zone_change_and_fixes_each_group(clocks_db, monkeypatch):
    import time_zones
    from services import camera_clocks

    db, folder_id, photo_ids = clocks_db
    monkeypatch.setattr(time_zones, "available", lambda: True)
    monkeypatch.setattr(camera_clocks.time_zones, "local_zone",
                        lambda lat, lon, utc: ("America/Los_Angeles", -480))

    result = camera_clocks.check_camera_clocks(db)

    assert result["location_available"] is True
    [finding] = result["findings"]
    assert finding["folder_id"] == folder_id
    assert finding["camera"] == "NIKON D850 #3066996"
    assert "time-zone setting changed" in finding["summary"]
    fixes = {f["recorded_offset"]: f for f in finding["fixes"]}
    assert fixes["-05:00"]["target_offset"] == "-08:00"
    assert fixes["-05:00"]["shift_minutes"] == -120
    assert sorted(fixes["-05:00"]["refs"]) == sorted(
        pid for name, pid in photo_ids.items() if name.startswith("_D859"))
    assert fixes["-07:00"]["target_offset"] == "-08:00"
    assert fixes["-07:00"]["shift_minutes"] == 0


def test_check_without_location_still_reports_shot_order(clocks_db, monkeypatch):
    import time_zones
    from services import camera_clocks

    db, _, _ = clocks_db
    monkeypatch.setattr(time_zones, "available", lambda: False)

    result = camera_clocks.check_camera_clocks(db)
    assert result["location_available"] is False
    [finding] = result["findings"]
    # Without a local zone, GPS still measures the clock (an hour behind).
    # The -05:00 frames, shot minutes before the -07:00 ones, are restated
    # in -07:00 as well, so both groups end up in shot order.
    fixes = {f["recorded_offset"]: f for f in finding["fixes"]}
    assert fixes["-07:00"]["target_offset"] is None
    assert fixes["-07:00"]["shift_minutes"] == 60
    assert fixes["-05:00"]["target_offset"] == "-07:00"
    assert fixes["-05:00"]["shift_minutes"] == -60


@pytest.mark.parametrize(
    "serial_tag,group",
    [("BodySerialNumber", "EXIF"), ("BodySerialNumber", "MakerNotes"),
     ("CameraSerialNumber", "EXIF"), ("CameraSerialNumber", "MakerNotes")],
)
def test_body_serial_tags_distinguish_two_bodies_of_one_model(
    tmp_path, serial_tag, group,
):
    """Some cameras record their body identity in ``BodySerialNumber`` or
    ``CameraSerialNumber`` (in ``EXIF`` or ``MakerNotes``) rather than
    ``SerialNumber``. Two bodies of the same model that use these tags must
    keep distinct ``serial`` values in the audit read, so
    ``check_camera_clocks`` does not merge their frames into one camera.
    """
    from db import Database
    from services import photo_ingest, workspace_folders

    db = Database(str(tmp_path / "test.db"))
    ws = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws)
    folder_id = workspace_folders.add_folder(
        db, str(tmp_path / "2026-01-25"), name="2026-01-25",
    )

    for serial in ("1111111", "2222222"):
        pid = photo_ingest.add_photo(
            db, folder_id=folder_id, filename=f"S{serial}.NEF",
            extension=".nef", file_size=1, file_mtime=0.0,
            timestamp=datetime(2026, 1, 25, 12, 53).isoformat(),
        )
        exif = {"EXIF": {"Make": "NIKON CORPORATION", "Model": "NIKON D850",
                         "DateTimeOriginal": "2026:01:25 12:53:59"},
                "MakerNotes": {"ShutterCount": 100}}
        exif[group][serial_tag] = serial
        db.conn.execute(
            "UPDATE photos SET exif_data = ? WHERE id = ?",
            (json.dumps(exif), pid),
        )
    db.conn.commit()

    rows = db.audit.camera_clock_rows()
    assert {str(r["serial"]) for r in rows} == {"1111111", "2222222"}
    db.close()


def test_route_records_the_run_for_the_summary(app_and_db, monkeypatch):
    import time_zones
    from services import workspace_folders

    app, db = app_and_db
    monkeypatch.setattr(time_zones, "available", lambda: False)
    folder_id = workspace_folders.add_folder(db, "/clocks/2026-01-25", name="2026-01-25")
    _add_shoot(db, folder_id)

    client = app.test_client()
    resp = client.get("/api/audit/camera-clocks")
    assert resp.status_code == 200
    body = resp.get_json()
    assert len(body["findings"]) == 1

    summary = client.get("/api/audit/summary").get_json()
    assert summary["checks"]["clocks"]["problem_count"] == 1


@pytest.mark.usefixtures("simulated_capture_verifier")
def test_set_offset_mode_keeps_clock_time_and_writes_offset(client_with_photo, monkeypatch):
    import capture_time

    app, db, photo_id = client_with_photo
    db.conn.execute(
        "UPDATE photos SET exif_data = ? WHERE id = ?",
        (json.dumps({"EXIF": {"DateTimeOriginal": "2026:01:25 11:21:57",
                              "OffsetTimeOriginal": "-07:00"}}), photo_id),
    )
    db.conn.commit()
    commands = []

    def fake_run(cmd, **_kwargs):
        commands.append(list(cmd))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(capture_time.shutil, "which", lambda name: "/usr/bin/exiftool")
    monkeypatch.setattr(capture_time.subprocess, "run", fake_run)
    monkeypatch.setattr(capture_time, "extract_metadata",
                        lambda paths: {paths[0]: {"EXIF": {"DateTimeOriginal": "2026:01:25 11:21:57",
                                                           "OffsetTimeOriginal": "-08:00"}}})

    client = app.test_client()
    preview = client.post("/api/capture-time/preview", json={
        "photo_ids": [photo_id], "mode": "set_offset", "target_offset": "-08:00", "shift_minutes": 0,
    }).get_json()
    assert preview["samples"][0]["after_time"] == preview["samples"][0]["before_time"]
    assert preview["samples"][0]["after_offset"] == "-08:00"

    resp = client.post("/api/jobs/capture-time", json={
        "photo_ids": [photo_id], "mode": "set_offset", "target_offset": "-08:00",
        "shift_minutes": 0, "keep_backups": False,
    })
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed"
    assert job["result"]["updated"] == 1
    cmd = next(c for c in commands if any(os.path.basename(a) == "exiftool" for a in c[:2]))
    assert "-OffsetTimeOriginal=-08:00" in cmd
    assert not any(arg.startswith("-AllDates") for arg in cmd)


def test_set_offset_mode_requires_a_target():
    import capture_time

    with pytest.raises(ValueError, match="target_offset"):
        capture_time._normalize_inputs("set_offset", None, 0)
    with pytest.raises(ValueError, match="shift_minutes"):
        capture_time._normalize_inputs("set_offset", "-08:00", True)
    assert capture_time._normalize_inputs("set_offset", "-08:00", -120) == (None, -120, "-08:00")


def test_reset_folder_does_not_rank_next_days_zone_choices(clocks_db, monkeypatch):
    from services import camera_clocks, photo_ingest, workspace_folders

    db, folder_id, _ = clocks_db
    # Both epochs now have the same offset, so the backward step is a reset.
    db.conn.execute(
        """UPDATE photos SET exif_data=json_set(exif_data, '$.EXIF.OffsetTimeOriginal', '-07:00')
           WHERE folder_id=?""", (folder_id,),
    )
    next_folder = workspace_folders.add_folder(db, "/clocks/2026-01-26", name="2026-01-26")
    captured = datetime(2026, 1, 26, 12)
    pid = photo_ingest.add_photo(db, folder_id=next_folder, filename="DSC_0090.NEF",
                                 extension=".nef", file_size=1, file_mtime=0, timestamp=captured.isoformat())
    db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (json.dumps(_exif(captured, "-07:00", 109000, 0)), pid))
    db.commit()
    monkeypatch.setattr(camera_clocks.time_zones, "available", lambda: True)
    monkeypatch.setattr(camera_clocks.time_zones, "local_zone", lambda *_: ("America/Los_Angeles", -480))

    findings = {f["folder_id"]: f for f in camera_clocks.check_camera_clocks(db)["findings"]}
    assert findings[folder_id]["jump_count"] == 1
    options = findings[next_folder]["fixes"]
    assert {option["shift_minutes"] for option in options} == {-60, 0}
    assert not any(option["recommended"] for option in options)


@pytest.mark.parametrize("primary,offset_time,minutes", [(True, "-09:00", -420), (False, "-09:00", -540), (False, "", -360)])
def test_clock_audit_uses_capture_time_tag_precedence(clocks_db, primary, offset_time, minutes):
    from services.camera_clocks import frame_from_row

    db, _, ids = clocks_db
    pid = next(iter(ids.values()))
    exif = {
        "CreateDate": "2026:01:25 13:20:10",
        "SubSecTime": "042",
        "OffsetTimeDigitized": "-06:00",
        "OffsetTime": offset_time,
    }
    if primary:
        exif.update(DateTimeOriginal="2026:01:25 12:20:10", SubSecTimeOriginal="15", OffsetTimeOriginal="-07:00")
    db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (json.dumps({"EXIF": exif}), pid))
    db.commit()
    row = next(row for row in db.audit.camera_clock_rows() if row["id"] == pid)
    frame = frame_from_row(row)
    assert frame is not None
    assert frame.captured == (datetime(2026, 1, 25, 12, 20, 10, 150000) if primary
                              else datetime(2026, 1, 25, 13, 20, 10, 42000))
    assert frame.offset_minutes == minutes


@pytest.fixture
def tagged_day(db, monkeypatch):
    """One camera, an eight-hour gap and a manual place with no coordinates."""
    import time_zones
    from services import photo_ingest, workspace_folders

    monkeypatch.setattr(time_zones, "available", lambda: True)
    monkeypatch.setattr(time_zones, "local_zone", lambda *_: ("America/Sao_Paulo", -180))
    folder = workspace_folders.add_folder(db, "/trip", name="Trip")
    place = db.conn.execute("INSERT INTO keywords(name,type) VALUES ('Beach','location')").lastrowid
    ids = []
    for i in range(5):
        morning = i < 2
        dt = datetime(2026, 12, 6, 2 if morning else 16, i + 30)
        pid = photo_ingest.add_photo(db, folder, f"DSC_{i+1:04}.NEF", ".nef", 1, 0, timestamp=dt.isoformat())
        ids.append(pid)
        data = _exif(dt, "-08:00" if morning else "-03:00", i + 1, None if morning else 0)
        db.conn.execute("UPDATE photos SET exif_data=?,flag='rejected' WHERE id=?", (json.dumps(data), pid))
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id,source) VALUES (?,?,'manual')", (pid, place))
    db.commit()
    return db, ids


@pytest.mark.parametrize("fallback", [False, True])
def test_untagged_clock_reset_invalidates_place_review(tagged_day, monkeypatch, fallback):
    from capture_time import capture_time_plan, guard_capture_time
    from services import photo_ingest
    from services.camera_clocks import check_camera_clocks

    if fallback:
        monkeypatch.setattr("services.camera_clocks._clock_place", lambda _: None)
    db, ids = tagged_day
    finding, = check_camera_clocks(db)["findings"]
    fix, = finding["fixes"]
    chosen, _, expected = capture_time_plan(db, fix["refs"], fix)
    folder = db.conn.execute("SELECT folder_id FROM photos WHERE id=?", (ids[0],)).fetchone()[0]
    dt = datetime(2026, 12, 6, 15)
    pid = photo_ingest.add_photo(db, folder, "DSC_0006.NEF", ".nef", 1, 0, timestamp=dt.isoformat())
    data = _exif(dt, "-03:00", 6, None)
    db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (json.dumps(data), pid))
    db.commit()
    with pytest.raises(RuntimeError, match="evidence"):
        capture_time_plan(db, fix["refs"], fix)
    with pytest.raises(ValueError, match="evidence"), guard_capture_time(db, chosen, expected):
        pass


def test_shared_manual_place_across_long_gap(tagged_day, monkeypatch):
    # Exercise the fallback independently of the general tagged-location detector.
    monkeypatch.setattr("services.camera_clocks._clock_place", lambda _: None)
    from capture_time import capture_time_plan, guard_capture_time
    from services.camera_clocks import check_camera_clocks

    db, ids = tagged_day
    finding, = check_camera_clocks(db)["findings"]
    fix, = finding["fixes"]
    assert "Beach" in fix["explanation"] and "no GPS" in fix["explanation"]
    assert "3 GPS fixes" in finding["evidence"][0]
    assert fix["refs"] == ids[:2]
    assert (fix["shift_minutes"], fix["target_offset"]) == (300, "-03:00")
    chosen, _, expected = capture_time_plan(db, fix["refs"], fix)
    with guard_capture_time(db, chosen, expected):
        pass
    # An anchor is not a correction target, but losing its place invalidates the review.
    db.conn.execute("DELETE FROM photo_keywords WHERE photo_id=?", (ids[-1],))
    with pytest.raises(RuntimeError, match="evidence"):
        capture_time_plan(db, fix["refs"], fix)
    with pytest.raises(ValueError, match="evidence"), guard_capture_time(db, chosen, expected):
        pass
    assert not check_camera_clocks(db)["findings"]


@pytest.mark.parametrize("case", ["implicit", "different day", "different body", "no serial",
                                  "conflicting zones", "stale GPS", "different place", "no lookup",
                                  "ambiguous place", "reviewed GPS", "offset changed during day"])
def test_place_requires_agreeing_evidence(tagged_day, case, monkeypatch):
    import time_zones
    from services.camera_clocks import check_camera_clocks

    db, ids = tagged_day
    if case == "implicit":
        db.conn.execute("UPDATE photo_keywords SET source='xmp'")
    elif case == "different place":
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id in (?,?)", ids[:2])
    elif case == "ambiguous place":
        other = db.conn.execute("INSERT INTO keywords(name,type) VALUES ('Airport','location')").lastrowid
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id,source) VALUES (?,?,'manual')",
                            [(pid, other) for pid in ids[:2]])
    elif case == "reviewed GPS":
        db.conn.execute("INSERT INTO reviewed_gps VALUES (?,32.85,-117,'reviewed')", (ids[-1],))
    elif case == "offset changed during day":
        monkeypatch.setattr(time_zones, "local_zone", lambda lat, lon, utc: ("A", -480 if utc.hour < 12 else -180))
    elif case == "no serial":
        db.conn.execute("UPDATE photos SET exif_data=json_remove(exif_data, '$.MakerNotes.SerialNumber')")
    elif case == "different day":
        db.conn.execute("UPDATE photos SET exif_data=replace(exif_data,'2026:12:06','2026:12:05') "
                        "WHERE id IN (?,?)", ids[:2])
    elif case == "different body":
        db.conn.execute("UPDATE photos SET exif_data=json_set(exif_data,'$.MakerNotes.SerialNumber',23) "
                        "WHERE id IN (?,?)", ids[:2])
    elif case == "conflicting zones":
        monkeypatch.setattr(time_zones, "local_zone",
                            lambda lat, lon, utc: ("A" if utc.minute == 32 else "B", -180))
    elif case == "stale GPS":
        db.conn.execute("UPDATE photos SET exif_data=json_set(exif_data,'$.Composite.GPSDateTime',"
                        "'2026:12:06 19:32:00.00Z') WHERE id>=?", (ids[2],))
    else:
        monkeypatch.setattr(time_zones, "available", lambda: False)
    assert not check_camera_clocks(db)["findings"]
