"""Wrong phone positions in an outing on foot, judged against the walk as a whole."""

import json
from datetime import datetime, timedelta

from services import photo_ingest, workspace_folders

START = datetime(2026, 1, 1, 8)
# About 111 m of latitude per 0.001 degree.
LAT, LON = 32.0, -117.0


def _add_walk(db, readings, name="walk", offset="-08:00"):
    """Catalog bursts that share one phone reading, as a linked camera records them.

    Each reading is (minute, latitude, longitude): the phone's fix time. Five
    frames over 40 seconds follow it a minute later. Returns ids by reading.
    """
    folder = workspace_folders.add_folder(db, f"/gps/{name}", name=name)
    groups = []
    number = 1000
    for minute, lat, lon in readings:
        fixed = START + timedelta(minutes=minute)
        ids = []
        for shot in range(5):
            captured = fixed + timedelta(seconds=60 + 10 * shot)
            pid = photo_ingest.add_photo(
                db, folder_id=folder, filename=f"DSC_{number}.NEF", extension=".nef", file_size=5, file_mtime=0,
                timestamp=captured.isoformat(),
            )
            number += 1
            exif = {
                "EXIF": {"DateTimeOriginal": captured.strftime("%Y:%m:%d %H:%M:%S"), "Model": "Camera",
                         "OffsetTimeOriginal": offset},
                "Composite": {"GPSLatitude": lat, "GPSLongitude": lon,
                              "GPSDateTime": (fixed + timedelta(hours=8)).strftime("%Y:%m:%d %H:%M:%SZ")},
            }
            db.conn.execute("UPDATE photos SET exif_data=?, latitude=?, longitude=? WHERE id=?",
                            (json.dumps(exif), lat, lon, pid))
            ids.append(pid)
        groups.append(ids)
    db.commit()
    return groups


def _findings(app):
    return app.test_client().get("/api/audit/gps-jumps").get_json()


# A stroll of 55 m every three minutes.
STROLL = [(3 * i, LAT + 0.0005 * i, LON) for i in range(8)]


def _with_wrong(*wrong):
    """The stroll with (index, latitude) readings replaced."""
    readings = list(STROLL)
    for index, lat in wrong:
        readings[index] = (readings[index][0], lat, LON)
    return readings


def test_wrong_reading_at_a_running_pace_is_found(app_and_db):
    """440 m out and back in three minutes each way is far below any vehicle's
    speed, but it doesn't fit an outing that otherwise strolls."""
    app, db = app_and_db
    groups = _add_walk(db, _with_wrong((3, LAT + 0.006)))
    finding, = _findings(app)
    assert finding["kind"] == "excursion" and finding["ids"] == groups[3]
    assert [finding["before_id"], finding["after_id"]] == [groups[2][-1], groups[4][0]]
    assert finding["neighbor"] in (finding["before"], finding["after"])
    assert 8 <= finding["speed_kmh"] <= 20 and finding["repeats"] is None
    client = app.test_client()
    body = {"folder_id": finding["folder_id"], "key": finding["key"], "action": "apply"}
    assert client.post("/api/audit/gps-jumps", json=body).status_code == 200
    assert db.locations.get_effective(groups[3])[groups[3][0]]["source"] == "reviewed_gps"
    assert [f["reviewed"] for f in _findings(app)] == [True]


def test_several_wrong_readings_in_a_row_use_a_photo_on_the_walk(app_and_db):
    app, db = app_and_db
    groups = _add_walk(db, _with_wrong((3, LAT + 0.0065), (4, LAT - 0.0045)))
    first, second = _findings(app)
    assert (first["ids"], second["ids"]) == (groups[3], groups[4])
    for finding in (first, second):
        assert [finding["before_id"], finding["after_id"]] == [groups[2][-1], groups[5][0]]


def test_slow_return_to_a_flagged_spot_is_found(app_and_db):
    """The phone repeats the same wrong guess after a pause long enough to walk there."""
    app, db = app_and_db
    wrong = LAT + 0.006
    readings = [*_with_wrong((3, wrong)), (30, wrong, LON), (39, LAT + 0.004, LON), (42, LAT + 0.0035, LON)]
    groups = _add_walk(db, readings)
    flagged, repeated = _findings(app)
    assert flagged["ids"] == groups[3] and repeated["ids"] == groups[8]
    assert repeated["repeats"] == flagged["first"]


def test_the_same_slow_detour_alone_is_not_flagged(app_and_db):
    app, db = app_and_db
    _add_walk(db, [*STROLL, (30, LAT + 0.006, LON), (39, LAT + 0.004, LON), (42, LAT + 0.0035, LON)])
    assert _findings(app) == []


def test_plain_walk_and_receiver_scatter_are_not_flagged(app_and_db):
    app, db = app_and_db
    _add_walk(db, _with_wrong((3, STROLL[3][1] + 0.0009)))
    assert _findings(app) == []


def test_drive_between_two_walks_is_not_flagged(app_and_db):
    """The camera leaves for good, so neither walk makes the other wrong."""
    app, db = app_and_db
    second = [(40 + 3 * i, LAT + 0.2 + 0.0005 * i, LON) for i in range(8)]
    _add_walk(db, [*STROLL, *second])
    assert _findings(app) == []


def test_second_walk_can_start_where_the_first_had_a_wrong_reading(app_and_db):
    """A drive separates the walks, so the first says nothing about where the next one starts."""
    app, db = app_and_db
    wrong = LAT + 0.02
    second = [(27, wrong, LON), *((30 + 3 * i, wrong + 0.0015 + 0.0005 * i, LON) for i in range(7))]
    groups = _add_walk(db, [*_with_wrong((3, wrong)), *second])
    assert [f["ids"] for f in _findings(app)] == [groups[3]]


def test_second_walk_can_pass_through_the_firsts_wrong_reading(app_and_db):
    """The same slow detour is flagged within one walk, but a later walk can really go there."""
    app, db = app_and_db
    wrong = LAT + 0.04
    second = [(27 + 6 * i, wrong + 0.002 * (i - 3), LON) for i in range(8)]
    groups = _add_walk(db, [*_with_wrong((3, wrong)), *second])
    assert [f["ids"] for f in _findings(app)] == [groups[3]]


def test_drive_with_stops_is_not_judged_as_a_walk(app_and_db):
    """Out and back along a road, a kilometer or more between stops."""
    app, db = app_and_db
    _add_walk(db, [(3 * i, LAT + 0.015 * min(i, 7 - i), LON) for i in range(8)])
    assert _findings(app) == []


def test_track_or_pin_settles_a_wrong_position(app_and_db):
    """A photo placed by a track no longer needs its camera position checked."""
    app, db = app_and_db
    groups = _add_walk(db, _with_wrong((3, LAT + 0.006)))
    db.audit.apply_gps_review(groups[3], "gpx:track", LAT, LON)
    db.commit()
    assert [(f["kind"], f["ids"]) for f in _findings(app)] == [("saved", groups[3])]


def test_photos_without_a_recorded_zone_use_the_camera_clock(app_and_db):
    app, db = app_and_db
    groups = _add_walk(db, _with_wrong((3, LAT + 0.006)), offset="")
    finding, = _findings(app)
    assert finding["ids"] == groups[3]
