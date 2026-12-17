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
