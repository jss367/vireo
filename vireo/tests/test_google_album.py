"""Species coverage uses confirmed identities and current album membership."""

from urllib.parse import parse_qs, urlsplit

import google_photos as provider
import pytest

URL = "/api/google-photos/compare"


def source(*ids):
    return {"view": {"version": 1, "source": {"kind": "library"},
                     "rules": [{"field": "photo_ids", "value": list(ids)}]}}


@pytest.fixture
def catalog(app_and_db, monkeypatch):
    app, db = app_and_db
    google = app.extensions["publishing_schedule"].google
    google.save(dict(connection="test", profile="account", email="owner@example.org",
                     albums={"account": {"Brazil": "trip", "Other": "other"}}, rules=[], album_access=True))
    monkeypatch.setattr(google, "token", lambda _: "access")
    with db.transaction():
        db.conn.executemany("INSERT INTO taxa (id, inat_id, name, common_name, rank) VALUES (?,?,?,?,?)", [
            (11, 100, "Testus", None, "genus"),
            (12, 101, "Testus rubra", "Red bird", "species"),
            (13, 102, "Testus alba", "Pale bird", "species"),
        ])
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.executemany("INSERT INTO keywords(id,name,type,taxon_id) VALUES (?,?,?,?)", [
            (101, "Red bird", "taxonomy", 12), (102, "Ruby", "taxonomy", 12),
            (103, "Pale bird", "taxonomy", 13), (104, "Marsh", "location", None),
            (105, "Testus", "taxonomy", 11),
        ])
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)", [
            (1, 101), (1, 102), (1, 104), (2, 103), (3, 102), (3, 105),
        ])
        db.photo_review.set_rating(1, 5)
        db.photo_review.set_rating(3, 2)

    def receipt(pid, media, album="trip", profile="account", status="uploaded"):
        with db.transaction():
            db.photo_exports.publish(media, "Google Photos", "2026-12-24", [
                dict(photo_id=pid, status=status, details=dict(profile=profile, album_id=album, media_id=media)),
            ])

    body = dict(library_source=source(1, 2, 3), connection="test", album="Brazil")
    return app.test_client(), google, db, body, receipt


def test_album_matches_other_frames_and_moves_across_pages(catalog, monkeypatch):
    client, google, db, body, receipt = catalog
    receipt(3, "ruby", album="other")
    receipt(2, "removed")
    receipt(2, "foreign", profile="other")
    calls = []

    def page(url, **kwargs):
        calls.append(kwargs["json"])
        assert url.endswith("mediaItems:search") and kwargs["token"] == "access"
        assert kwargs["params"]["fields"] == "mediaItems(id),nextPageToken"
        if len(calls) == 1:
            return {"mediaItems": [{"id": "foreign"}], "nextPageToken": "next"}
        return {"mediaItems": [{"id": "ruby"}]}

    monkeypatch.setattr(provider, "_request", page)
    result = client.post(URL, json=body).json
    assert calls == [{"albumId": "trip", "pageSize": 100}, {"albumId": "trip", "pageSize": 100, "pageToken": "next"}]
    assert result["live"] and result["unmatched"] == 1
    assert [(r["label"], r["state"], r["photo_id"]) for r in result["rows"]] == [
        ("Pale bird", "missing", 2), ("Red bird", "better", 1),
    ]
    trip = client.post(URL, json={**body, "library_source": source(1)}).json
    assert [(r["label"], r["state"]) for r in trip["rows"]] == [("Red bird", "uploaded")]
    assert "foreign" not in str(result)
    with db.transaction():
        db.photo_review.set_flag(1, "rejected")
        db.photo_review.set_flag(2, "rejected")
    pale, red = client.post(URL, json=body).json["rows"]
    assert pale["photo_id"] is None and pale["state"] == "missing"
    assert red["photo_id"] == 3 and red["state"] == "uploaded"


def test_history_is_distinct_from_live_and_preserves_ambiguity(catalog, monkeypatch):
    client, google, db, body, receipt = catalog
    monkeypatch.setattr(provider, "_request", lambda *a, **kw: pytest.fail("Unexpected Google request"))
    google.save({**google.read(), "album_access": False})
    receipt(3, "another-album", album="other")
    receipt(1, "incomplete", status="unconfirmed")
    receipt(2, "failed", status="failed")
    result = client.post(URL, json=body).json
    assert not result["live"]
    assert [r["state"] for r in result["rows"]] == ["missing", "unconfirmed"]
    receipt(3, "in-this-album")
    assert client.post(URL, json=body).json["rows"][1]["state"] == "uploaded"
    for bad in ({"album": "Unknown"}, {"connection": "wrong"}, {"library_source": None}):
        assert client.post(URL, json={**body, **bad}).status_code == 409


@pytest.mark.parametrize("last", [{"nextPageToken": "repeated"}, {"mediaItems": [None]}, {"mediaItems": [{}]}, {"error": "unexpected"}])
def test_partial_album_is_never_presented_as_missing(catalog, monkeypatch, last):
    client, _, _, body, _ = catalog
    pages = iter([{"nextPageToken": "repeated"}, last])
    monkeypatch.setattr(provider, "_request", lambda *a, **kw: next(pages))
    response = client.post(URL, json=body)
    assert response.status_code == 409 and "rows" not in response.json


def test_optional_read_access_requires_same_profile_and_preserves_rules(app_and_db, monkeypatch):
    app, _ = app_and_db
    client = app.test_client()
    google = app.extensions["publishing_schedule"].google
    store = {}
    subject = "owner"
    scopes = provider.SCOPE

    def secret(key, value=None, *, remove=False):
        if remove:
            del store[key]
        if value:
            store[key] = value
        return store.get(key, {})

    def request(url, **kwargs):
        if url.endswith("userinfo"):
            return {"sub": subject, "email": "user@example.com"}
        return {"access_token": "access", "refresh_token": "refresh", "scope": scopes}

    monkeypatch.setattr(provider, "_secret", secret)
    monkeypatch.setattr(provider, "_request", request)
    url = "/api/google-photos/oauth/"

    def grant(body):
        data = client.post(url + "start", json=body).json
        query = parse_qs(urlsplit(data["authorize_url"]).query)
        assert (provider.READ_SCOPE in query["scope"][0].split()) == bool(body.get("album_access"))
        assert client.get("/?state=" + query["state"][0] + "&code=approved").status_code == 200
        return client.post(url + "finish", json={"attempt": data["attempt"]})

    assert grant(dict(client_id="123.apps.googleusercontent.com", client_secret="key")).status_code == 200
    old = google.read()
    old.update(rules=[{"id": "saved"}], albums={old["profile"]: {"Brazil": "trip"}})
    google.save(old)
    upgrade = dict(connection=old["connection"], album_access=True)
    assert grant(upgrade).status_code == 409
    scopes += " " + provider.READ_SCOPE
    subject = "other"
    assert grant(upgrade).status_code == 409
    assert google.read() == old
    subject = "owner"
    assert grant(upgrade).status_code == 200
    new = google.read()
    assert new["album_access"] and old["connection"] not in store
    assert new["rules"] == old["rules"] and new["albums"] == old["albums"]
    assert client.post(url + "start", json=upgrade).status_code == 409


def test_equal_scores_do_not_offer_a_newer_frame_as_better(catalog, monkeypatch):
    client, google, db, body, receipt = catalog
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating=5, quality_score=0.8 WHERE id IN (1,3)")
        db.conn.execute("UPDATE photos SET timestamp='2026-12-26 12:00:00' WHERE id=1")
    receipt(3, "already-sent")
    monkeypatch.setattr(google, "album_items", lambda *_: {"already-sent"})
    result = client.post(URL, json=body).json
    assert result["rows"][1]["state"] == "uploaded"
