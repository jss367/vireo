import json
from datetime import datetime

import gpx
import pytest

TRACK = """<gpx xmlns="http://www.topografix.com/GPX/1/1"><trk><trkseg>
<trkpt lat="1" lon="179"><time>2024-01-15T17:59:59Z</time></trkpt>
<trkpt lat="3" lon="-179"><time>2024-01-15T18:00:01Z</time></trkpt>
</trkseg><trkseg><trkpt lat="0" lon="0"><time>2024-01-15T19:00:00Z</time></trkpt>
</trkseg></trk></gpx>"""


def test_track_segments_gaps_and_dateline():
    track = gpx.Track(TRACK)
    t = datetime.fromisoformat("2024-01-15T18:00:00Z").timestamp()
    assert track.position(t, 2) == ((2, -180), "interpolated")
    assert track.position(t, 1)[0] is None
    assert track.position(t + 1, 1) == ((3, -179), "exact")
    assert track.position(t + 5, 9999)[0] is None
    assert track.position(t - 2, 9999)[0] is None
    assert track.paths(2) == [[(1, 179), (3, -179)], [(0, 0)]]
    assert track.paths(1) == [[(1, 179)], [(3, -179)], [(0, 0)]]


@pytest.mark.parametrize("text", ["<gpx>", "<gpx/>", "<!DOCTYPE gpx><gpx/>",
                                   TRACK.replace('lat="1"', 'lat="nan"'), TRACK.replace("59Z", "59")])
def test_invalid_tracks(text):
    with pytest.raises(ValueError):
        gpx.Track(text)


def test_preview_apply_and_restore(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    url = "/api/location-review/gpx/"
    body = dict(track=TRACK, scope="all")
    assert not client.post(url + "preview", json=body).json["matches"]
    body["fallback_offset"] = "-08:00"
    result = client.post(url + "preview", json=body).json
    match, = result["matches"]
    pid = match["id"]
    assert match["filename"] == "bird1.jpg"
    assert match["captured"] == match["matched_at"]
    assert result["clock_shift_seconds"] == result["gained"] == result["lost"] == 0
    assert "before_shift" not in match
    assert pid not in db.locations.get_effective([pid])
    body.update(token=result["token"], selected=[pid])
    # The matched point is the same, but the route shown to the user changed.
    changed = TRACK.replace('lat="0"', 'lat="1"')
    assert client.post(url + "apply", json={**body, "track": changed}).status_code == 409
    assert client.post(url + "apply", json={**body, "token": "old"}).status_code == 409
    assert client.post(url + "apply", json=body).json == {"applied": 1}
    assert client.post(url + "apply", json=body).status_code == 409
    assert db.locations.get_effective([pid])[pid]["longitude"] == -180
    review_url = "/api/location-review/preview"
    assert client.post(review_url, json=dict(photo_ids=[pid], mode="time")).json["groups"] == []
    assert client.post(review_url, json=dict(photo_ids=[pid])).json["reviewable"] == 1
    finding, = client.get("/api/audit/gps-jumps").json
    restore = dict(action="restore", key=finding["key"], folder_id=finding["folder_id"])
    assert client.post("/api/audit/gps-jumps", json=restore).status_code == 200
    assert pid not in db.locations.get_effective([pid])


def test_embedded_offset_precedes_fallback(app_and_db):
    app, db = app_and_db
    db.conn.execute("""UPDATE photos SET exif_data='{"EXIF":{"OffsetTimeOriginal":"-08:00"}}'
                       WHERE filename='bird1.jpg'""")
    db.commit()
    result = app.test_client().post("/api/location-review/gpx/preview",
                                    json=dict(track=TRACK, scope="all", fallback_offset="+03:00")).json
    match, = result["matches"]
    assert match["captured"].endswith("-08:00")


def test_photo_selection_and_changed_evidence(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    url = "/api/location-review/gpx/"
    first, second = [row[0] for row in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 2")]
    db.conn.execute("UPDATE photos SET timestamp='2024-01-15T18:00:00Z' WHERE id IN (?,?)", (first, second))
    db.commit()
    body = dict(track=TRACK, photo_ids=[first])
    result = client.post(url + "preview", json=body).json
    assert [m["id"] for m in result["matches"]] == [first]
    assert client.post(url + "apply", json={**body, "token": result["token"], "selected": [second]}).status_code == 400
    db.conn.execute("UPDATE photos SET latitude=10, longitude=20 WHERE id=?", (first,))
    db.commit()
    assert client.post(url + "apply", json={**body, "token": result["token"], "selected": [first]}).status_code == 409
    assert db.locations.get_effective([first])[first]["source"] == "exif"


def test_refine_saved_place_and_restore_without_changing_keyword(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    url = "/api/location-review/gpx/"
    pid = db.conn.execute("SELECT id FROM photos WHERE filename='bird1.jpg'").fetchone()[0]
    place = db.get_or_create_text_location("Lagoon")
    db.conn.execute("UPDATE keywords SET latitude=2, longitude=179.99 WHERE id=?", (place,))
    db.set_photo_location(pid, place)
    db.commit()
    previous = db.locations.get_effective([pid])[pid]
    assert previous["source"] == "keyword"
    body = dict(track=TRACK, photo_ids=[pid], fallback_offset="-08:00")
    assert not client.post(url + "preview", json=body).json["matches"]
    assert client.post(url + "preview", json={**body, "include_assigned": "false"}).status_code == 400
    body["include_assigned"] = True
    preview = client.post(url + "preview", json=body).json
    match, = preview["matches"]
    assert match["assigned_place"] == {"id": place, "name": "Lagoon", "latitude": 2, "longitude": 179.99}
    assert match["method"] == "interpolated"
    assert db.locations.get_effective([pid])[pid] == previous
    body.update(token=preview["token"], selected=[pid])
    db.conn.execute("UPDATE keywords SET longitude=179.98 WHERE id=?", (place,))
    db.commit()
    assert client.post(url + "apply", json=body).status_code == 409
    body["token"] = client.post(url + "preview", json=body).json["token"]
    assert client.post(url + "apply", json=body).json == {"applied": 1}
    assert not client.post(url + "preview", json=body).json["matches"]
    detail = client.get(f"/api/photos/{pid}").json
    assert detail["location"]["name"] == "Lagoon"
    assert detail["gpx_position"] == {"latitude": 2, "longitude": -180}
    assert detail["latitude"] is None and detail["longitude"] is None
    marker = next(row for row in client.get("/api/photos/geo").json["photos"] if row["id"] == pid)
    assert marker["review_source"] == "gpx"
    assert marker["keyword_location_name"] == "Lagoon"
    assert marker["longitude"] == -180
    finding, = client.get("/api/audit/gps-jumps").json
    restore = dict(action="restore", key=finding["key"], folder_id=finding["folder_id"])
    assert client.post("/api/audit/gps-jumps", json=restore).status_code == 200
    assert db.locations.get_effective([pid])[pid] == {**previous, "longitude": 179.98}


def test_track_candidates_respect_visibility_and_original_or_reviewed_gps(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    first, second, third = [r[0] for r in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 3")]
    db.conn.execute("UPDATE photos SET timestamp='2024-01-15T18:00:00Z', latitude=NULL, longitude=NULL")
    db.conn.execute("UPDATE photos SET latitude=12, longitude=34 WHERE id=?", (first,))
    db.audit.apply_gps_review([second], "previous review", 0, 0)
    db.commit()
    body = dict(track=TRACK, include_assigned=True, photo_ids=[first, second, third])
    url = "/api/location-review/gpx/"
    preview = client.post(url + "preview", json=body).json
    assert [m["id"] for m in preview["matches"]] == [third]
    db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=?)",
                    (third,))
    db.commit()
    assert client.post(url + "apply", json={**body, "token": preview["token"], "selected": [third]}).status_code == 409
    assert not client.post(url + "preview", json=body).json["matches"]


def test_track_can_replace_camera_gps_and_restore_it(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    url = "/api/location-review/gpx/"
    photo, distant, reviewed = [r[0] for r in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 3")]
    db.conn.execute("UPDATE photos SET timestamp='2024-01-15T10:00:00', latitude=12, longitude=34")
    db.conn.execute("UPDATE photos SET timestamp='2024-01-20T10:00:00' WHERE id=?", (distant,))
    db.audit.apply_gps_review([reviewed], "pin:kept", 5, 6)
    db.commit()
    body = dict(track=TRACK, scope="all", fallback_offset="-08:00")
    assert not client.post(url + "preview", json=body).json["matches"]
    assert client.post(url + "preview", json={**body, "include_camera_gps": 1}).status_code == 400
    body["include_camera_gps"] = True
    preview = client.post(url + "preview", json=body).json
    match, = preview["matches"]
    assert match["id"] == photo and match["camera_point"] == {"latitude": 12, "longitude": 34}
    # A photo with camera GPS from another day isn't part of this track's review.
    assert preview["skipped"] == {}
    assert db.locations.get_effective([photo])[photo]["source"] == "exif"

    body.update(token=preview["token"], selected=[photo])
    db.conn.execute("UPDATE photos SET latitude=13 WHERE id=?", (photo,))
    db.commit()
    assert client.post(url + "apply", json=body).status_code == 409
    body["token"] = client.post(url + "preview", json=body).json["token"]
    assert client.post(url + "apply", json=body).json == {"applied": 1}
    point = db.locations.get_effective([photo])[photo]
    assert (point["source"], point["latitude"], point["longitude"]) == ("reviewed_gps", 2, -180)
    detail = client.get(f"/api/photos/{photo}").json
    assert detail["gpx_position"] == {"latitude": 2, "longitude": -180}
    assert (detail["latitude"], detail["longitude"]) == (13, 34)

    finding = next(f for f in client.get("/api/audit/gps-jumps").json if f.get("key", "").startswith("gpx:"))
    restore = dict(action="restore", key=finding["key"], folder_id=finding["folder_id"])
    assert client.post("/api/audit/gps-jumps", json=restore).status_code == 200
    point = db.locations.get_effective([photo])[photo]
    assert (point["source"], point["latitude"], point["longitude"]) == ("exif", 13, 34)
    assert db.locations.reviewed_position(reviewed)["evidence"] == "pin:kept"


@pytest.mark.parametrize(("stamp", "offset", "shift"), [
    ("2024-01-16T08:00:01", "+14:00", 0), ("2024-01-15T05:59:59", "-12:00", 0),
    ("2024-01-10T18:00:00Z", None, 5 * 86400), ("2024-01-20T18:00:00Z", None, -5 * 86400),
])
def test_camera_gps_bounds_allow_every_zone_and_clock_correction(app_and_db, stamp, offset, shift):
    app, db = app_and_db
    pid = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()[0]
    db.conn.execute("UPDATE photos SET timestamp=?, latitude=1, longitude=2 WHERE id=?", (stamp, pid))
    db.commit()
    result = app.test_client().post("/api/location-review/gpx/preview", json=dict(
        track=TRACK, photo_ids=[pid], fallback_offset=offset, clock_shift_seconds=shift,
        include_camera_gps=True)).json
    assert [m["id"] for m in result["matches"]] == [pid]


def test_clock_correction_counts_camera_gps_photos_it_moves_off_the_track(app_and_db):
    app, db = app_and_db
    pid = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()[0]
    db.conn.execute("UPDATE photos SET timestamp='2024-01-15T18:00:00Z', latitude=1, longitude=2 WHERE id=?", (pid,))
    db.commit()
    result = app.test_client().post("/api/location-review/gpx/preview", json=dict(
        track=TRACK, photo_ids=[pid], clock_shift_seconds=5 * 86400, include_camera_gps=True)).json
    assert (result["matches"], result["lost"]) == ([], 1)


def test_track_near_the_first_representable_date_does_not_overflow():
    track = gpx.Track(TRACK.replace("2024-01-15", "0001-01-01"))
    assert track.capture_windows(0) == [("", "~")]


def test_adjusted_times_across_midnight_preserve_capture_and_camera_identity(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    url = "/api/location-review/gpx/"
    ids = [r[0] for r in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 3")]
    for i, pid in enumerate(ids):
        exif = {"EXIF": {"Model": "D850", "BodySerialNumber": str(i + 1), "OffsetTimeOriginal": "+06:00"}}
        db.conn.execute("UPDATE photos SET timestamp=?, exif_data=? WHERE id=?",
                        ("2024-01-15T23:59:18.500000", json.dumps(exif), pid))
    db.commit()
    before = db.photos.capture_time_states(ids)
    body = dict(track=TRACK, photo_ids=ids, fallback_offset="-07:00", clock_shift_seconds=42)
    result = client.post(url + "preview", json=body).json
    assert result["track_range"] == ["2024-01-15T17:59:59+00:00", "2024-01-15T19:00:00+00:00"]
    assert (result["gained"], result["lost"]) == (3, 0)
    assert [r["camera"] for r in result["matches"]] == ["D850 #1", "D850 #2", "D850 #3"]
    match = result["matches"][0]
    assert match["captured"] == "2024-01-15T23:59:18.500000+06:00"
    assert match["matched_at"] == "2024-01-16T00:00:00.500000+06:00"
    assert match["before_shift"] is None
    assert (match["latitude"], match["longitude"], match["method"]) == (2.5, -179.5, "interpolated")
    body.update(selected=ids[:1], token=result["token"])
    assert client.post(url + "apply", json={**body, "clock_shift_seconds": 41}).status_code == 409
    assert not db.locations.get_effective(ids)
    assert client.post(url + "apply", json=body).json == {"applied": 1}
    positions = db.locations.get_effective(ids)
    assert list(positions) == ids[:1]
    assert positions[ids[0]]["latitude"] == 2.5
    assert db.photos.capture_time_states(ids) == before


def test_fast_clock_shows_previous_position_and_lost_matches(app_and_db):
    app, db = app_and_db
    ids = [row[0] for row in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 3")]
    for pid, time in zip(ids, ["18:00:01Z", "17:59:59Z", "18:00:02"], strict=True):
        db.conn.execute("UPDATE photos SET timestamp=? WHERE id=?", ("2024-01-15T" + time, pid))
    db.commit()
    client = app.test_client()
    url = "/api/location-review/gpx/"
    body = dict(track=TRACK, scope="all", clock_shift_seconds=-1, fallback_offset="+00:00")
    result = client.post(url + "preview", json=body).json
    assert result["gained"] == result["lost"] == 1
    assert result["skipped"] == {"Outside track": 1}
    moved, gained = result["matches"]
    assert moved["before_shift"] == dict(latitude=3, longitude=-179)
    assert (moved["latitude"], moved["longitude"]) == (2, -180)
    assert gained["before_shift"] is None and gained["method"] == "exact"
    assert gained["matched_at"] == "2024-01-15T18:00:01+00:00"
    assert client.post(url + "apply", json={**body, "token": result["token"], "selected": [ids[1]]}).status_code == 400
    db.conn.execute("UPDATE photos SET camera_model='Other body' WHERE id=?", (ids[0],))
    db.commit()
    assert client.post(url + "apply", json={**body, "token": result["token"], "selected": [ids[0]]}).status_code == 409


def test_shift_respects_gaps_offsets_and_segment_boundaries_even_with_no_match(app_and_db):
    app, db = app_and_db
    pid = db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 1").fetchone()[0]
    client = app.test_client()
    url = "/api/location-review/gpx/preview"
    body = dict(track=TRACK, photo_ids=[pid], clock_shift_seconds=1)
    missing = client.post(url, json=body).json
    assert missing["skipped"] == {"Missing or invalid camera UTC offset": 1}
    body["fallback_offset"] = "-08:00"
    db.conn.execute("UPDATE photos SET timestamp='2024-01-15T09:59:59' WHERE id=?", (pid,))
    db.commit()
    gap = client.post(url, json={**body, "max_gap_seconds": 1}).json
    assert not gap["matches"] and gap["lost"] == 1 and gap["skipped"] == {"Gap too long": 1}
    between = client.post(url, json={**body, "clock_shift_seconds": 3}).json
    assert between["lost"] == 1 and between["skipped"] == {"Between segments": 1}
    assert between["track_range"][0] == "2024-01-15T17:59:59+00:00"


@pytest.mark.parametrize("shift", [True, False, None, "-90", 1.5, 604801, -604801])
def test_clock_shift_must_be_bounded_whole_seconds(app_and_db, shift):
    app, _ = app_and_db
    response = app.test_client().post("/api/location-review/gpx/preview",
                                      json=dict(track=TRACK, scope="all", clock_shift_seconds=shift))
    assert response.status_code == 400


@pytest.mark.parametrize("marked", ["59Z", "01Z"])
def test_fallback_flag_exact_and_interpolated(marked):
    track = gpx.Track(TRACK.replace(marked + "</time>", marked + "</time><src>Wi-Fi and cell towers</src>"))
    t = datetime.fromisoformat("2024-01-15T18:00:00Z").timestamp()
    assert track.uses_approximate_source(t, track.position(t, 2)[1])
    for instant, suffix in [(t - 1, "59Z"), (t + 1, "01Z")]:
        assert track.uses_approximate_source(instant, "exact") == (marked == suffix)
    assert not track.uses_approximate_source(t, track.position(t, 1)[1])
    assert not track.uses_approximate_source(t + 5, track.position(t + 5, 9999)[1])


def test_duplicate_fix_retains_fallback_without_changing_route():
    first = '<trkpt lat="1" lon="179"><time>2024-01-15T17:59:59Z</time></trkpt>'
    duplicate = first.replace("</trkpt>", "<src>Wi-Fi and cell towers</src></trkpt>")
    track = gpx.Track(TRACK.replace(first, first + duplicate))
    t = datetime.fromisoformat("2024-01-15T17:59:59Z").timestamp()
    assert track.position(t, 1) == ((1, 179), "exact")
    assert track.uses_approximate_source(t, "exact")
    assert track.paths(2) == gpx.Track(TRACK).paths(2)


def test_fallback_preview_and_apply_preserve_review_semantics(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    ids = [row[0] for row in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 3")]
    for pid, seconds in zip(ids, ["17:59:59", "18:00:00", "18:00:01"], strict=True):
        db.conn.execute("UPDATE photos SET timestamp=?, latitude=NULL, longitude=NULL WHERE id=?",
                        ("2024-01-15T" + seconds + "Z", pid))
    db.commit()
    track = TRACK.replace("59Z</time>", "59Z</time><src>Wi-Fi and cell towers</src>").replace(
        "01Z</time>", "01Z</time><src>Other recorder</src>")
    body = dict(track=track, photo_ids=ids)
    url = "/api/location-review/gpx/"
    result = client.post(url + "preview", json=body).json
    matches = {m["id"]: m for m in result["matches"]}
    assert matches[ids[0]]["method"] == "exact" and matches[ids[0]]["approximate_source"]
    assert matches[ids[1]]["method"] == "interpolated" and matches[ids[1]]["approximate_source"]
    assert "approximate_source" not in matches[ids[2]]
    assert not db.locations.get_effective(ids)
    changed = track.replace("Wi-Fi and cell towers", "Other recorder")
    assert client.post(url + "apply", json={**body, "track": changed, "token": result["token"],
                                            "selected": [ids[0]]}).status_code == 409
    assert client.post(url + "apply", json={**body, "token": result["token"],
                                            "selected": [ids[0]]}).json == {"applied": 1}
    assert db.locations.get_effective([ids[0]])[ids[0]]["longitude"] == 179


RECORDER_NS = "https://github.com/jss367/simple-gps-recorder/gpx/1"


def with_radii(track, first, second):
    track = track.replace("<gpx ", f'<gpx xmlns:r="{RECORDER_NS}" ', 1)
    for suffix, value in [("59Z", first), ("01Z", second)]:
        if value is not None:
            extension = f"<extensions><r:horizontalAccuracyMeters>{value}</r:horizontalAccuracyMeters></extensions>"
            track = track.replace(suffix + "</time>", suffix + "</time>" + extension)
    return track


@pytest.mark.parametrize("value", ["", "NaN", "Infinity", "-1", "1e999", "1_000", "<r:nested/>"])
def test_invalid_reported_accuracy_leaves_position_valid(value):
    track = gpx.Track(with_radii(TRACK, value, None))
    t = datetime.fromisoformat("2024-01-15T17:59:59Z").timestamp()
    assert track.position(t, 2) == ((1, 179), "exact")
    assert track.accuracy_evidence(t, "exact") == [None]


def test_accuracy_extension_namespace_duplicates_and_gap():
    track = gpx.Track(with_radii(TRACK, "0", "12.5"))
    t = datetime.fromisoformat("2024-01-15T18:00:00Z").timestamp()
    assert track.accuracy_evidence(t - 1, "exact") == [0]
    assert track.accuracy_evidence(t, "interpolated") == [0, 12.5]
    assert track.accuracy_evidence(t + 1, "exact") == [12.5]
    assert track.accuracy_evidence(t, track.position(t, 1)[1]) == []
    assert track.accuracy_evidence(t + 5, track.position(t + 5, 9999)[1]) == []
    wrong = gpx.Track(with_radii(TRACK, "4", "5").replace(RECORDER_NS, "https://other.example"))
    assert wrong.accuracy_evidence(t, "interpolated") == [None, None]
    missing = gpx.Track(with_radii(TRACK, None, "5"))
    assert missing.accuracy_evidence(t, "interpolated") == [None, 5]
    marker = '<r:horizontalAccuracyMeters>4</r:horizontalAccuracyMeters>'
    multiple = gpx.Track(with_radii(TRACK, "4", None).replace(marker, marker + marker))
    assert multiple.accuracy_evidence(t - 1, "exact") == [None]


def test_duplicate_fix_accuracy_conflicts_are_unknown():
    xml = with_radii(TRACK, "3", "4")
    first = xml.split("<trkseg>", 1)[1].split("</trkpt>", 1)[0].strip() + "</trkpt>"
    t = datetime.fromisoformat("2024-01-15T17:59:59Z").timestamp()
    same = gpx.Track(xml.replace(first, first + first))
    conflict = gpx.Track(xml.replace(first, first + first.replace(">3</r:", ">8</r:")))
    missing = gpx.Track(xml.replace(first, first + first.split("<extensions>")[0] + "</trkpt>"))
    for track in (same, conflict, missing):
        assert track.position(t, 2) == ((1, 179), "exact")
    assert same.accuracy_evidence(t, "exact") == [3]
    assert conflict.accuracy_evidence(t, "exact") == [None]
    assert missing.accuracy_evidence(t, "exact") == [None]


def test_accuracy_preview_is_review_only_and_tracks_adjusted_time(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    ids = [row[0] for row in db.conn.execute("SELECT id FROM photos ORDER BY id LIMIT 3")]
    for pid, seconds in zip(ids, ["17:59:58", "17:59:59", "18:00:00"], strict=True):
        db.conn.execute("UPDATE photos SET timestamp=?, latitude=NULL, longitude=NULL WHERE id=?",
                        ("2024-01-15T" + seconds + "Z", pid))
    db.commit()
    xml = with_radii(TRACK, "4.5", None).replace("59Z</time>", "59Z</time><src>Wi-Fi and cell towers</src>")
    body = dict(track=xml, photo_ids=ids, clock_shift_seconds=1)
    url = "/api/location-review/gpx/"
    result = client.post(url + "preview", json=body).json
    matches = {m["id"]: m for m in result["matches"]}
    assert matches[ids[0]]["reported_accuracy_meters"] == 4.5
    assert matches[ids[0]]["approximate_source"]
    assert matches[ids[1]]["endpoint_accuracy_meters"] == [4.5, None]
    assert matches[ids[1]]["approximate_source"]
    assert "reported_accuracy_meters" not in matches[ids[1]]
    assert "reported_accuracy_meters" not in matches[ids[2]]
    assert "endpoint_accuracy_meters" not in matches[ids[2]]
    assert not db.locations.get_effective(ids)
    changed = xml.replace(">4.5</r:", ">6</r:")
    assert client.post(url + "apply", json={**body, "track": changed, "token": result["token"],
                                            "selected": [ids[0]]}).status_code == 409
    assert client.post(url + "apply", json={**body, "token": result["token"],
                                            "selected": [ids[0]]}).json == {"applied": 1}
    assert db.locations.get_effective([ids[0]])[ids[0]]["longitude"] == 179
