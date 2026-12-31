"""Audit excursion detection, reviewed GPS precedence and restoring original evidence."""

import json
from datetime import datetime, timedelta
from pathlib import Path

from services import gps_excursions, gps_jumps, gps_stuck, photo_ingest, workspace_folders


def _add_outing(db, name, fixes):
    """Catalog one photo per (seconds, latitude, longitude) camera fix, in shot order."""
    folder = workspace_folders.add_folder(db, f"/gps/{name}", name=name)
    ids = []
    for idx, (sec, lat, lon) in enumerate(fixes):
        captured = datetime(2026, 1, 1) + timedelta(seconds=sec)
        pid = photo_ingest.add_photo(
            db,
            folder_id=folder,
            filename=f"DSC_{1000 + idx}.NEF",
            extension=".nef",
            file_size=5,
            file_mtime=0,
            timestamp=captured.isoformat(),
        )
        exif = {
            "EXIF": {"DateTimeOriginal": captured.strftime("%Y:%m:%d %H:%M:%S"), "Model": "Camera"},
            "Composite": {"GPSLatitude": lat, "GPSLongitude": lon},
        }
        db.conn.execute(
            "UPDATE photos SET exif_data=?, latitude=?, longitude=? WHERE id=?", (json.dumps(exif), lat, lon, pid)
        )
        ids.append(pid)
    db.commit()
    return folder, ids


def test_review_gps_excursion(app_and_db):
    app, db = app_and_db
    folder, ids = _add_outing(
        db,
        "outing",
        [(sec, lat, -117) for sec, lat in
         [(0, 32), (100, 32.03), (101, 32.03), (106, 32), (120, 33), (130, 33), (1800, 32)]],
    )
    client = app.test_client()
    url = "/api/audit/gps-jumps"
    finding, jump = client.get(url).get_json()
    assert jump["kind"] == "jump" and jump["before"] == "DSC_1003.NEF"
    assert jump["ids"] == ids[3:5]
    assert finding["ids"] == ids[1:3]
    assert finding["filenames"] == ["DSC_1001.NEF", "DSC_1002.NEF"]
    assert finding["return_seconds"] == 5
    assert client.post(url, json={"folder_id": folder, "key": "stale", "action": "apply"}).status_code == 409
    for _ in range(2):
        assert client.post(url, json={"folder_id": folder, "key": finding["key"], "action": "apply"}).status_code == 200
    assert client.get(url).get_json()[0]["reviewed"]
    reviewed = db.locations.get_effective(ids)
    assert reviewed[ids[1]]["source"] == "reviewed_gps"
    assert reviewed[ids[2]]["latitude"] == 32
    assert reviewed[ids[0]]["source"] == "exif"
    assert any(
        row["latitude"] == 32 and row["coord_source"] == "reviewed_gps" for row in db.locations.get_geolocated_photos()
    )
    assert client.post(url, json={"folder_id": folder, "key": finding["key"], "action": "restore"}).status_code == 200
    assert db.locations.get_effective(ids)[ids[1]]["latitude"] == 32.03


# About 111 m of latitude per 0.001 degree: the away position is 830 m north.
HOME = (-27.5985, -48.5112)
AWAY = (-27.5910, -48.5112)


def test_short_excursion_too_fast_to_travel_is_flagged(app_and_db):
    """A fix 830 m away 12 s after the last frame, then back near the start.

    The camera cannot cover 830 m in 12 s (about 250 km/h), so the frames at
    the far position carry a wrong fix even though it is under a kilometer.
    """
    app, db = app_and_db
    _folder, ids = _add_outing(
        db,
        "city",
        [(0, *HOME), (12, *AWAY), (30, *AWAY), (55, *AWAY), (260, HOME[0] + 0.0006, HOME[1])],
    )
    findings = app.test_client().get("/api/audit/gps-jumps").get_json()
    assert [finding["kind"] for finding in findings] == ["excursion"]
    assert findings[0]["ids"] == ids[1:4]
    assert 800 < findings[0]["distance"] < 860
    assert findings[0]["suggested"]["latitude"] == HOME[0]
    assert [findings[0]["before_id"], findings[0]["after_id"]] == [ids[0], ids[-1]]
    assert findings[0]["before_point"] == findings[0]["suggested"]
    assert findings[0]["after_point"] == {"latitude": HOME[0] + 0.0006, "longitude": HOME[1]}


def test_out_and_back_the_camera_could_travel_is_not_flagged(app_and_db):
    """Driving 830 m and back within five minutes is real movement."""
    app, db = app_and_db
    _add_outing(db, "drive", [(0, *HOME), (60, *AWAY), (90, *AWAY), (150, *HOME)])
    assert app.test_client().get("/api/audit/gps-jumps").get_json() == []


def test_receiver_scatter_is_not_flagged(app_and_db):
    """A fix 220 m off for one second is below the excursion distance."""
    app, db = app_and_db
    _add_outing(db, "scatter", [(0, *HOME), (1, HOME[0] + 0.002, HOME[1]), (2, *HOME)])
    assert app.test_client().get("/api/audit/gps-jumps").get_json() == []


def test_audit_page_states_the_thresholds_the_check_uses():
    page = (Path(__file__).resolve().parents[1] / "templates" / "audit.html").read_text(encoding="utf-8")
    assert f"at least {gps_excursions.MIN_ROUTE_STAYS} stops at walking pace" in page
    assert f"{gps_excursions.MIN_METERS} meters or more off the walk" in page
    assert f"within {gps_excursions.REPEAT_METERS} meters of a listed position" in page
    assert f"at least {gps_jumps.EXCURSION_MIN_METERS} meters away" in page
    assert "within five minutes" in page and gps_jumps.EXCURSION_MAX_SECONDS == 300
    assert f"at {gps_jumps.EXCURSION_MIN_SPEED * 3.6:.0f} km/h or more" in page
    assert f"above {gps_jumps.JUMP_MIN_SPEED * 3.6:,.0f} km/h" in page
    assert f"more than {gps_stuck.STUCK_SECONDS // 60} minutes after their position was recorded" in page
    assert "still there within the hour" in page and gps_stuck.STILL_THERE_SECONDS == 3600
