"""Browse pins are explicit, reversible catalog positions."""

import pytest

URL = "/api/location-review/pins/"


@pytest.fixture
def pins(app_and_db):
    app, db = app_and_db
    ids = [r[0] for r in db.conn.execute("SELECT id FROM photos ORDER BY id")]
    return app.test_client(), db, ids


def review(client, ids):
    result = client.post(URL + "preview", json={"photo_ids": ids})
    assert result.status_code == 200
    return dict(photo_ids=ids, token=result.json["token"], selected=ids, latitude=0, longitude=-123.456)


def test_pin_move_and_remove_preserve_fallback_and_metadata(pins):
    client, db, ids = pins
    a, b, c = ids
    park = db.get_or_create_text_location("Canyon Park")
    db.conn.execute("UPDATE keywords SET latitude=1, longitude=2 WHERE id=?", (park,))
    db.set_photo_location(a, park)
    db.commit()
    before = db.locations.get_effective(ids)
    preview = client.post(URL + "preview", json={"photo_ids": ids}).json
    assert [p["source"] for p in preview["photos"]] == ["assigned", "none", "none"]
    assert preview["photos"][0]["center"] == dict(latitude=1, longitude=2)
    assert preview["photos"][0]["place"] == "Canyon Park"
    assert db.locations.get_effective(ids) == before
    body = {**review(client, ids), "selected": [a, b, a]}
    assert client.post(URL + "save", json=body).json == {"applied": 2}
    assert client.post(URL + "remove", json=body).status_code == 409
    detail = client.get(f"/api/photos/{a}").json
    assert detail["manual_position"] == dict(latitude=0, longitude=-123.456)
    assert detail["location"]["name"] == "Canyon Park"
    assert detail["latitude"] is None and detail["longitude"] is None
    assert c not in db.locations.get_effective(ids)
    marker = next(p for p in client.get("/api/photos/geo").json["photos"] if p["id"] == a)
    assert marker["review_source"] == "pin" and marker["keyword_location_name"] == "Canyon Park"
    assert marker["longitude"] == -123.456
    move = {**review(client, [a]), "latitude": -12.3, "longitude": 0}
    assert client.post(URL + "save", json=move).json == {"applied": 1}
    assert db.locations.get_effective(ids)[a]["latitude"] == -12.3
    assert db.locations.get_effective(ids)[b]["latitude"] == 0
    assert client.post(URL + "remove", json=move).status_code == 409
    db.conn.execute("UPDATE keywords SET longitude=4 WHERE id=?", (park,))
    db.commit()
    assert client.post(URL + "remove", json=review(client, [a])).json == {"applied": 1}
    assert db.locations.get_effective(ids)[a] == {**before[a], "longitude": 4}
    finding, = client.get("/api/audit/gps-jumps").json
    assert finding["ids"] == [b] and finding["key"].startswith("pin:")
    assert client.post("/api/audit/gps-jumps", json=dict(
        action="restore", folder_id=finding["folder_id"], key=finding["key"])).status_code == 200
    assert b not in db.locations.get_effective(ids)


def test_pin_overrides_camera_gps_until_removed(pins):
    client, db, ids = pins
    a, b, _ = ids
    db.conn.execute("UPDATE photos SET latitude=3, longitude=4 WHERE id IN (?, ?)", (a, b))
    db.commit()
    before = db.locations.get_effective(ids)
    photo, = client.post(URL + "preview", json={"photo_ids": [a]}).json["photos"]
    assert (photo["source"], photo["camera_gps"], photo["can_pin"]) == ("camera", True, True)
    assert photo["center"] == dict(latitude=3, longitude=4)
    assert client.post(URL + "save", json=review(client, [a])).json == {"applied": 1}
    after = db.locations.get_effective(ids)
    assert (after[a]["source"], after[a]["latitude"], after[a]["longitude"]) == ("reviewed_gps", 0, -123.456)
    assert after[b] == before[b]
    detail = client.get(f"/api/photos/{a}").json
    assert (detail["latitude"], detail["longitude"]) == (3, 4)
    photo, = client.post(URL + "preview", json={"photo_ids": [a]}).json["photos"]
    assert (photo["source"], photo["camera_gps"], photo["can_pin"]) == ("pin", True, True)
    assert client.post(URL + "remove", json=review(client, [a])).json == {"applied": 1}
    assert db.locations.get_effective(ids) == before


@pytest.mark.parametrize("evidence", ["gpx:previous", "correction"])
def test_mixed_selection_protects_other_sources_and_rejects_partial_writes(pins, evidence):
    client, db, ids = pins
    a, b, c = ids
    db.conn.execute("UPDATE photos SET latitude=0, longitude=0 WHERE id IN (?, ?)", (b, c))
    db.audit.apply_gps_review([c], evidence, 10, 11)
    db.commit()
    before = db.locations.get_effective(ids)
    preview = client.post(URL + "preview", json={"photo_ids": ids}).json
    assert [p["can_pin"] for p in preview["photos"]] == [True, True, False]
    body = review(client, ids)
    assert client.post(URL + "save", json={**body, "selected": [a, c]}).status_code == 400
    for unpinned in [b, c]:
        assert client.post(URL + "remove", json={**body, "selected": [unpinned]}).status_code == 400
    assert db.locations.get_effective(ids) == before
    assert client.post(URL + "save", json={**body, "selected": [a]}).json == {"applied": 1}
    assert db.locations.get_effective([b, c]) == before


def test_preview_expires_on_reassignment_rescan_and_offline_folder(pins):
    client, db, ids = pins
    pid = ids[0]
    stale = review(client, [pid])
    db.set_photo_location(pid, db.get_or_create_text_location("Another place"))
    db.commit()
    assert client.post(URL + "save", json=stale).status_code == 409
    assert client.post(URL + "save", json=review(client, [pid])).status_code == 200
    marker, = client.get("/api/photos/geo").json["photos"]
    assert marker["keyword_location_name"] == "Another place"
    edit = review(client, [pid])
    db.conn.execute("UPDATE photos SET latitude=3, longitude=4 WHERE id=?", (pid,))
    db.commit()
    assert client.post(URL + "save", json=edit).status_code == 409
    latest = review(client, [pid])
    assert client.post(URL + "remove", json=latest).status_code == 200
    assert db.locations.get_effective([pid])[pid]["source"] == "exif"
    body = review(client, ids)
    db.conn.execute("UPDATE folders SET status='missing'")
    db.commit()
    for action in ["preview", "save", "remove"]:
        assert client.post(URL + action, json=body).status_code == 404


def test_invalid_pin_requests_do_not_write(pins):
    client, db, ids = pins
    for invalid in [[], [False], [2**64], [0], None, "1"]:
        assert client.post(URL + "preview", json={"photo_ids": invalid}).status_code == 400
    body = review(client, ids[:1])
    for invalid in [dict(latitude=-90.01), dict(longitude=181), dict(latitude="4"), dict(longitude=False),
                    dict(latitude=None), dict(latitude=float("nan")), dict(longitude=float("inf")),
                    dict(selected=[]), dict(selected=ids)]:
        assert client.post(URL + "save", json={**body, **invalid}).status_code == 400
    assert db.locations.get_effective(ids) == {}
    for lat, lng in [(90, -180), (-90, 180), (0, 0)]:
        point = {**review(client, ids), "latitude": lat, "longitude": lng}
        assert client.post(URL + "save", json=point).json == {"applied": len(ids)}


def test_saved_place_pin_supplies_only_missing_gps_and_keeps_name(pins):
    client, db, ids = pins
    a, b, c = ids
    kid = db.get_or_create_text_location("Garden terrace")
    for pid in ids:
        db.set_photo_location(pid, kid)
    db.conn.execute("UPDATE photos SET latitude=5, longitude=12 WHERE id=?", (b,))
    db.commit()
    assert client.post(URL + "save", json=review(client, [c])).status_code == 200
    previous = db.locations.get_effective(ids)
    for pid in ids:
        db.pending_changes.cancel(pid, "location")
    db.commit()
    body = {"latitude": 0, "longitude": 13, "accuracy_m": 80}
    endpoint = f"/api/keywords/{kid}"
    assert client.put(endpoint, json=body).status_code == 200
    locations = db.locations.get_effective(ids)
    queued = [row["photo_id"] for row in db.pending_changes.list_all() if row["change_type"] == "location"]
    assert queued == [a]
    assert locations[a]["source"] == "keyword"
    assert locations[a]["keyword_location_name"] == "Garden terrace"
    assert {key: locations[a][key] for key in body} == body
    assert locations[b] == previous[b]
    assert locations[c] == previous[c]
    assert client.get(f"/api/inat/prepare/{a}").json["positional_accuracy"] == 80
    for protected in (b, c):
        assert client.get(f"/api/inat/prepare/{protected}").json["positional_accuracy"] is None
    record = next(row for row in client.get("/api/keywords/identities").json if row["id"] == kid)
    expected = {k: record[k] for k in ("name", "latitude", "longitude", "place_id", "accuracy_m")}
    assert expected["accuracy_m"] == 80
    edit = {**body, "accuracy_m": 70, "expected": expected}
    assert client.put(endpoint, json=edit).status_code == 200
    assert client.put(endpoint, json=edit).status_code == 409
    assert client.put(endpoint, json=dict.fromkeys(body)).status_code == 200
    assert db.locations.get_effective(ids) == previous


def test_saved_pin_rejects_invalid_coordinates_accuracy_and_type(pins):
    client, db, _ = pins
    kid = db.get_or_create_text_location("Meadow")
    general = db.keywords.add("Blue")
    db.commit()
    valid = {"latitude": 0, "longitude": 0, "accuracy_m": 1}
    assert client.put(f"/api/keywords/{general}", json=valid).status_code == 400
    for change in [
        {"accuracy_m": True}, {"accuracy_m": 0}, {"accuracy_m": -1}, {"accuracy_m": 2.4},
        {"accuracy_m": 20_015_088}, {"accuracy_m": "50"}, {"latitude": 91}, {"longitude": -181},
        {"latitude": None}, {"latitude": None, "longitude": None}, {"type": "general"},
    ]:
        assert client.put(f"/api/keywords/{kid}", json={**valid, **change}).status_code == 400
    row = db.keyword_merges.identity_fields(kid)
    assert row["latitude"] is row["longitude"] is row["accuracy_m"] is None
