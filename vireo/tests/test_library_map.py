"""Library positions use the same coordinate precedence as location-enabled exports."""

from services import photo_ingest, workspace_folders

PINS = "/api/location-review/pins/"


def scope(db, *ids):
    return {"view": {
        "version": 1, "catalog": db.library.catalog(), "source": {"kind": "library"},
        "rules": [{"field": "photo_ids", "value": list(ids)}],
    }}


def test_map_and_inspector_share_positions_and_accuracy(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    a, b, c = [row[0] for row in db.conn.execute("SELECT id FROM photos ORDER BY id")]
    place = db.get_or_create_text_location("Lagoon")
    db.conn.execute("UPDATE keywords SET latitude=0, longitude=-2, accuracy_m=50 WHERE id=?", (place,))
    for photo in [a, b, c]:
        db.set_photo_location(photo, place)
    db.conn.execute("UPDATE photos SET latitude=4 WHERE id=?", (a,))  # Incomplete EXIF falls back as a pair.
    db.conn.execute("UPDATE photos SET latitude=2, longitude=0 WHERE id IN (?, ?)", (b, c))
    db.audit.apply_gps_review([c], "gpx:canyon", 8, 9)
    db.commit()

    def mapped(*ids):
        result = client.post("/api/library/resolve", json={**scope(db, *ids), "tool": "map"})
        assert result.status_code == 200, result.json
        assert result.json["located"] == len(ids)
        return {p["id"]: p for p in result.json["points"]}

    assert set(mapped(a, c)) == {a, c}
    all_photos = scope(db, a, b, c)
    points = mapped(a, b, c)
    effective = db.locations.get_effective([a, b, c])
    for photo, source in [(a, "assigned"), (b, "camera"), (c, "gpx")]:
        point = points[photo]
        assert point["source"] == source
        assert point["lat"] == effective[photo]["latitude"]
        assert point["lng"] == effective[photo]["longitude"]
        assert point["accuracy_m"] == (50 if photo == a else None)
        assert point["place"] == "Lagoon"
        assert isinstance(point["species"], list)
        inspector = client.post("/api/library/inspector", json={**all_photos, "selection": [photo]}).json
        for key in ("lat", "lng", "source", "accuracy_m", "place"):
            assert inspector["gps"][key] == point[key]
    multiple = client.post("/api/library/inspector", json={**all_photos, "selection": [a, b]})
    assert multiple.json["gps"] is None

    body = {"photo_ids": [a, b, c], "library_scope": all_photos}
    response = client.post(PINS + "preview", json=body)
    assert [p["can_pin"] for p in response.json["photos"]] == [True, False, False]
    body.update(token=response.json["token"], selected=[a, b], latitude=5, longitude=6)
    assert client.post(PINS + "save", json=body).status_code == 400
    assert db.locations.get_effective([a, b, c]) == effective
    body["selected"] = [a]
    assert client.post(PINS + "save", json=body).json == {"applied": 1}
    point = mapped(a)[a]
    assert (point["source"], point["lat"], point["lng"], point["accuracy_m"]) == ("pin", 5, 6, None)
    assert client.post(PINS + "remove", json=body).status_code == 409


def test_library_pin_rechecks_view_and_independent_grants(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    folder = workspace_folders.add_folder(db, "/extras", name="Extras", link_to_workspace=False)
    photo, hidden = [
        photo_ingest.add_photo(
            db, folder_id=folder, filename=name, extension=".jpg", file_size=1,
            file_mtime=1, timestamp="2026-02-04T01:00:00",
        ) for name in ("extra.jpg", "hidden.jpg")
    ]
    with db.transaction():
        db.photo_visibility.grant(db.catalog_key, [photo])
        db.conn.execute("UPDATE library_photos SET independent=1 WHERE photo_id=?", (photo,))
        db.conn.execute("DELETE FROM workspace_photos WHERE photo_id=?", (photo,))

    assert client.post(PINS + "preview", json={"photo_ids": [photo]}).status_code == 404
    body = {"photo_ids": [photo], "library_scope": scope(db, photo, hidden)}
    assert client.post(PINS + "preview", json={**body, "photo_ids": [hidden]}).status_code == 409
    response = client.post(PINS + "preview", json=body)
    assert response.status_code == 200, response.json
    body.update(token=response.json["token"], selected=[photo], latitude=0, longitude=0)
    for wrong in [scope(db, 1), scope(db, photo), {"catalog": "stale", **body["library_scope"]}]:
        assert client.post(PINS + "save", json={**body, "library_scope": wrong}).status_code == 409
    assert client.post(PINS + "save", json=body).json == {"applied": 1}
    response = client.post(PINS + "preview", json=body)
    body["token"] = response.json["token"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (folder,))
    assert client.post(PINS + "remove", json=body).status_code == 409
    assert db.locations.get_effective([photo], verify_workspace=False)[photo]["latitude"] == 0
