"""Photos that repeat a GPS position recorded long before they were taken, and choosing where they belong."""

import json
from datetime import datetime, timedelta

from services import photo_ingest, workspace_folders
from services.gps_stuck import STILL_THERE_SECONDS, STUCK_SECONDS

START = datetime(2026, 1, 1, 8)
OLD = (32.86, -117.2)
PARK = {"latitude": 32.77, "longitude": -117.21}
URL = "/api/audit/gps-jumps"


def _add_shoot(db, shots, *, name="shoot", offset="-08:00", clock=0):
    """Catalog one photo per (minute taken, minute its position was recorded, position).

    ``clock`` is how many minutes the camera's clock runs ahead of GPS time.
    """
    folder = workspace_folders.add_folder(db, f"/gps/{name}", name=name)
    ids = []
    for number, (minute, fixed, point) in enumerate(shots):
        captured = START + timedelta(minutes=minute + clock)
        pid = photo_ingest.add_photo(
            db, folder_id=folder, filename=f"DSC_{1000 + number}.NEF", extension=".nef", file_size=5, file_mtime=0,
            timestamp=captured.isoformat(),
        )
        exif = {"EXIF": {"DateTimeOriginal": captured.strftime("%Y:%m:%d %H:%M:%S"), "Model": "Camera",
                         "OffsetTimeOriginal": offset}}
        lat, lon = point or (None, None)
        if point:
            reading = START + timedelta(hours=8, minutes=fixed)
            exif["Composite"] = {"GPSLatitude": lat, "GPSLongitude": lon,
                                 "GPSDateTime": reading.strftime("%Y:%m:%d %H:%M:%SZ")}
        db.conn.execute("UPDATE photos SET exif_data=?, latitude=?, longitude=? WHERE id=?",
                        (json.dumps(exif), lat, lon, pid))
        ids.append(pid)
    db.commit()
    return folder, ids


def _findings(app):
    return app.test_client().get(URL).get_json()


# One reading before the drive to the park, then photos there for an hour and a half.
STUCK = [(20, 0, OLD), (60, 0, OLD), (110, 0, OLD)]


def test_one_position_for_a_whole_outing_is_reported(app_and_db):
    app, db = app_and_db
    folder, ids = _add_shoot(db, [*STUCK, (115, 0, None)])
    [finding] = _findings(app)
    assert finding["kind"] == "stuck" and finding["folder_id"] == folder
    assert finding["ids"] == ids[:3]
    assert finding["original"] == {"latitude": OLD[0], "longitude": OLD[1]}
    assert [finding["measured"], finding["start"], finding["end"]] == [
        "2026-01-01T08:00:00", "2026-01-01T08:20:00", "2026-01-01T09:50:00"]
    assert finding["suggested"] is None and finding["after"] is None
    assert not finding["reviewed"]


def test_only_photos_taken_well_after_the_reading_are_listed(app_and_db):
    app, db = app_and_db
    limit = STUCK_SECONDS // 60
    _folder, ids = _add_shoot(db, [(1, 0, OLD), (limit, 0, OLD), (limit + 1, 0, OLD), (limit + 9, 0, OLD),
                                (40, 39, (32.9, -117.2))])
    [finding] = _findings(app)
    assert finding["ids"] == ids[2:4]
    assert finding["after"] == "DSC_1004.NEF" and finding["after_id"] == ids[4]
    assert 4400 < finding["after_distance"] < 4500


def test_regular_readings_are_not_reported(app_and_db):
    app, db = app_and_db
    _add_shoot(db, [(minute, minute - 2, (32 + minute / 100_000, -117)) for minute in range(0, 90, 5)])
    assert _findings(app) == []


def test_next_reading_at_the_same_spot_vouches_for_the_old_one(app_and_db):
    app, db = app_and_db
    here = (OLD[0] + 0.0005, OLD[1])
    _add_shoot(db, [(1, 0, OLD), (40, 0, OLD), (60, 59, here)], name="blind")
    assert _findings(app) == []
    # Hours later, or carried by another old reading, it shows nothing about the first photos.
    late = 41 + STILL_THERE_SECONDS // 60
    _add_shoot(db, [(1, 0, OLD), (40, 0, OLD), (late, late - 1, here)], name="late")
    _add_shoot(db, [(1, 0, OLD), (40, 0, OLD), (60, 20, here)], name="stale")
    assert [f["folder"] for f in _findings(app) if f["first"] == "DSC_1001.NEF"] == ["/gps/late", "/gps/stale"]


def test_wrong_camera_clock_does_not_make_readings_look_old(app_and_db):
    """The clock error is measured from several readings. One reading only counts the time it was reused."""
    app, db = app_and_db
    fresh = [(minute, minute - 1, (32 + minute / 100_000, -117)) for minute in range(0, 50, 5)]
    _add_shoot(db, fresh, name="ahead", clock=60)
    _add_shoot(db, fresh, name="behind", clock=-60)
    _add_shoot(db, [(1, 0, OLD), (5, 0, OLD)], name="single", clock=60)
    assert _findings(app) == []


def _moved_forward(shots, start):
    """The same shots after the clock is set an hour ahead at shot ``start``: (minute, reading, position)."""
    return [(minute + 60 * (number >= start), fixed, point) for number, (minute, fixed, point) in enumerate(shots)]


def _walk(start, count, step=3):
    return [(start + step * i + 1, start + step * i, (32 + i / 10_000, -117)) for i in range(count)]


def test_clock_moved_forward_between_readings_is_not_a_stuck_position(app_and_db):
    app, db = app_and_db
    _add_shoot(db, _moved_forward(_walk(0, 6), 3))
    assert _findings(app) == []


def test_clock_changed_while_a_reading_was_in_use_is_not_a_stuck_position(app_and_db):
    """The readings that follow show that the clock moved, forward or back."""
    app, db = app_and_db
    shots = [(1, 0, OLD), (2, 0, OLD), (3, 0, OLD), *_walk(5, 5)]
    _add_shoot(db, _moved_forward(shots, 1), name="forward")
    _add_shoot(db, [(minute - 120 * (number >= 1), fixed, point)
                    for number, (minute, fixed, point) in enumerate(shots)], name="back", clock=60)
    assert [f for f in _findings(app) if f["kind"] == "stuck"] == []


def test_clock_changed_later_does_not_hide_an_earlier_stuck_position(app_and_db):
    app, db = app_and_db
    stuck = [(31, 30, OLD), (35, 30, OLD), (70, 30, OLD)]
    _folder, ids = _add_shoot(db, _moved_forward([*_walk(0, 5), *stuck, *_walk(80, 5)], 8), name="after-readings")
    _folder, first = _add_shoot(db, _moved_forward([*stuck, *_walk(80, 5)], 3), name="first-reading")
    found = {f["folder"]: f["ids"] for f in _findings(app) if f["kind"] == "stuck"}
    assert found == {"/gps/after-readings": ids[7:8], "/gps/first-reading": first[2:3]}


def test_unmeasured_clock_an_hour_ahead_lists_only_the_reused_photos(app_and_db):
    """The first photo's reading looks an hour old, as after a missed daylight-saving change."""
    app, db = app_and_db
    _folder, ids = _add_shoot(db, [(1, 0, OLD), (10, 0, OLD), (50, 0, OLD)], clock=60)
    [finding] = _findings(app)
    assert finding["ids"] == ids[2:]


def test_stuck_position_is_dated_by_the_clock_in_force(app_and_db):
    """After the clock moved forward, only the photos taken long after the reading are listed."""
    app, db = app_and_db
    shots = [*_walk(0, 5), (31, 30, OLD), (35, 30, OLD), (70, 30, OLD), *_walk(80, 5)]
    _folder, ids = _add_shoot(db, _moved_forward(shots, 3))
    [finding] = _findings(app)
    assert finding["ids"] == ids[7:8]
    assert finding["last_age"] == 40 * 60


def test_clock_behind_gps_still_shows_a_reused_reading(app_and_db):
    app, db = app_and_db
    _folder, ids = _add_shoot(db, [(1, 0, OLD), (10, 0, OLD), (50, 0, OLD)], clock=-60)
    [finding] = _findings(app)
    assert finding["ids"] == ids[2:]
    assert finding["last_age"] == 49 * 60


def test_photos_without_a_recorded_offset_count_from_the_first_photo(app_and_db):
    app, db = app_and_db
    _folder, ids = _add_shoot(db, STUCK, offset=None)
    [finding] = _findings(app)
    assert finding["ids"] == ids[1:]


def test_times_with_and_without_an_offset_are_not_compared(app_and_db):
    """A local time next to a UTC one looks eight hours away."""
    app, db = app_and_db

    def drop_offset(pid):
        db.conn.execute("UPDATE photos SET exif_data=json_remove(exif_data, '$.EXIF.OffsetTimeOriginal') WHERE id=?",
                        (pid,))
        db.commit()

    for dropped in (0, 1):
        _folder, ids = _add_shoot(db, [(1, 0, OLD), (2, 0, OLD)], name=f"fresh{dropped}")
        drop_offset(ids[dropped])
    assert _findings(app) == []
    _folder, ids = _add_shoot(db, [*STUCK, (111, 0, OLD)])
    drop_offset(ids[1])
    [finding] = _findings(app)
    assert finding["ids"] == [ids[0], *ids[2:]]


def test_choose_and_restore_a_location(app_and_db):
    app, db = app_and_db
    folder, ids = _add_shoot(db, STUCK)
    client = app.test_client()
    key = _findings(app)[0]["key"]
    choice = {"folder_id": folder, "key": key, "action": "apply"}
    for bad in ({}, {"latitude": 95, "longitude": 0}, {"latitude": "32", "longitude": 0},
                {"latitude": True, "longitude": 0}, {"latitude": 10**400, "longitude": 0}):
        assert client.post(URL, json={**choice, **bad}).status_code == 400
    assert db.locations.get_effective(ids)[ids[0]]["source"] == "exif"
    for _ in range(2):
        assert client.post(URL, json={**choice, **PARK}).status_code == 200
    assert client.post(URL, json={**choice, "latitude": 1, "longitude": 1}).status_code == 409
    [finding] = _findings(app)
    assert finding["reviewed"] and finding["suggested"] == PARK
    for position in db.locations.get_effective(ids).values():
        assert (position["source"], position["latitude"]) == ("reviewed_gps", PARK["latitude"])
    assert client.post(URL, json={**choice, "action": "restore"}).status_code == 200
    [finding] = _findings(app)
    assert not finding["reviewed"] and finding["suggested"] is None
    assert db.locations.get_effective(ids)[ids[0]]["latitude"] == OLD[0]


def test_keeping_the_camera_position_resolves_the_finding(app_and_db):
    app, db = app_and_db
    folder, _ids = _add_shoot(db, STUCK)
    [finding] = _findings(app)
    body = {"folder_id": folder, "key": finding["key"], "action": "apply", **finding["original"]}
    assert app.test_client().post(URL, json=body).status_code == 200
    [finding] = _findings(app)
    assert finding["reviewed"] and finding["suggested"] == finding["original"]


def test_tagged_places_are_offered_with_their_map_points(app_and_db):
    app, db = app_and_db
    folder, ids = _add_shoot(db, STUCK)
    pinned = db.conn.execute("INSERT INTO keywords(name, type, latitude, longitude) VALUES ('Park', 'location', ?, ?)",
                             (PARK["latitude"], PARK["longitude"])).lastrowid
    named = db.conn.execute("INSERT INTO keywords(name, type) VALUES ('Somewhere', 'location')").lastrowid
    db.conn.executemany("INSERT INTO photo_keywords(photo_id, keyword_id) VALUES (?, ?)",
                        [(ids[0], pinned), (ids[1], pinned), (ids[2], named)])
    db.commit()
    client = app.test_client()
    query = {"folder_id": folder, "key": _findings(app)[0]["key"]}
    assert client.get(URL + "/places", query_string=query).get_json() == [
        {"id": pinned, "name": "Park", "photos": 2, **PARK},
        {"id": named, "name": "Somewhere", "photos": 1, "latitude": None, "longitude": None},
    ]
    assert client.get(URL + "/places", query_string={**query, "key": "stale"}).status_code == 409
    assert client.get(URL + "/places", query_string={"key": query["key"]}).status_code == 400
