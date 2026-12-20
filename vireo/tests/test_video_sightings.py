"""Confirmed sightings are explicit, versioned workspace evidence."""

import pytest
from highlights_payload import build_life_list_payload
from repositories.videos import get_clip, list_clips, publish_analysis, update_review
from video_import import import_videos
from video_sightings import confirmed_rows


@pytest.fixture
def clip_catalog(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    source = tmp_path / "bird.MOV"
    source.write_bytes(b"original")
    monkeypatch.setattr("video_import.probe_video", lambda _: {
        "duration": 600, "captured": "2020-01-01T23:59:59-08:00",
    })
    import_videos(db, [tmp_path])
    item, = list_clips(db)
    url = f"/api/videos/{item['id']}/sightings?v={item['version']}"
    return app.test_client(), db, item, url, source


def test_explicit_confirmation_and_encounters(clip_catalog):
    client, db, item, url, source = clip_catalog
    before = client.get("/api/life-list").json
    row = get_clip(db, item["id"])
    with db.transaction():
        update_review(db, row, {"keywords": ["Arctic Tern"], "flag": "none"})
        publish_analysis(db, row, {"moments": [{"seconds": 1, "subjects": [{"species": "Osprey"}]}]})
    assert client.get("/api/life-list").json == before
    for seconds in (2, 2, 3, 500):
        response = client.post(url, json={"species": "Osprey", "seconds": seconds})
        assert response.status_code == 200, response.data
    sightings = response.json["sightings"]
    assert len(sightings) == 3
    assert not source.with_name("bird.MOV.xmp").exists()
    with db.transaction():
        publish_analysis(db, row, {"moments": []})
    import_videos(db, [source.parent])
    assert list_clips(db)[0]["sightings"] == sightings
    payload = client.get("/api/life-list").json
    assert payload["meta"]["photo_count"] == before["meta"]["photo_count"]
    assert payload["meta"]["species_count"] == before["meta"]["species_count"] + 1
    assert payload["meta"]["video_count"] == 1
    entry, = [e for e in payload["species"] if e["species"] == "Osprey"]
    filtered = client.post("/api/life-list/export", json={
        "entries": [{"species": entry["species"], "taxon_id": entry["taxon_id"]}],
    }).get_json()
    assert filtered["meta"]["video_count"] == 1
    assert filtered["meta"]["photo_count"] == 0
    assert [row["species"] for row in filtered["species"]] == ["Osprey"]
    assert entry["best"] is None and not entry["photos"]
    assert entry["first_seen"] == "2020-01-02T00:00:01"
    assert entry["last_seen"] == "2020-01-02T00:08:19"
    first, last = entry["video_encounters"]
    assert first["seconds"] == 2 and first["end_seconds"] == 3 and last["seconds"] == 500
    assert "Osprey" in client.get("/api/species/search?q=ospre").json
    assert not any(e["species"] == "Osprey" for e in build_life_list_payload(db)["species"])
    assert client.get("/api/life-list?trip=1").json["meta"]["species_count"] == before["meta"]["species_count"]
    for sighting in sightings:
        assert client.post(url, json={"remove_id": sighting["id"]}).status_code == 200
    assert client.get("/api/life-list").json == before


def test_workspace_rejection_and_version_isolation(clip_catalog):
    client, db, item, url, source = clip_catalog
    assert client.post(url, json={"species": "Osprey", "seconds": 1}).status_code == 200
    original = db.active_workspace_id
    db.set_active_workspace(db.create_workspace("Elsewhere"))
    assert not confirmed_rows(db)
    assert not list_clips(db)
    db.set_active_workspace(original)
    row = get_clip(db, item["id"])
    with db.transaction():
        update_review(db, row, {"flag": "rejected"})
    assert not confirmed_rows(db)
    assert list_clips(db)[0]["sightings"]
    source.write_bytes(b"new clip")
    import_videos(db, [source.parent])
    assert not list_clips(db)[0]["sightings"]
    assert client.post(url, json={"species": "Osprey", "seconds": 2}).status_code == 409


def test_invalid_sightings(clip_catalog):
    client, db, item, url, source = clip_catalog
    for data in ({"species": "  ", "seconds": 0}, {"species": "Robin", "seconds": 600},
                 {"species": "Robin", "seconds": -1}, {"remove_id": True}, {"remove_id": 99}):
        assert client.post(url, json=data).status_code == 409
    assert not confirmed_rows(db)


def test_video_only_taxon_in_explorer_and_ambiguous_name_stays_unlinked(clip_catalog):
    client, db, item, url, source = clip_catalog
    parent = db.conn.execute("INSERT INTO taxa(name, rank) VALUES ('Pandion', 'genus')").lastrowid
    taxon = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, parent_id) VALUES ('Pandion haliaetus','Osprey','species',?)",
        (parent,),
    ).lastrowid
    for name in ("One", "Two"):
        db.conn.execute("INSERT INTO taxa(name, common_name, rank) VALUES (?, 'Shared', 'species')", (name,))
    db.commit()
    for name in ("Osprey", "Shared"):
        response = client.post(url, json={"species": name, "seconds": 10})
        assert response.status_code == 200, response.data
    names = {row["species"]: row["taxon_id"] for row in confirmed_rows(db)}
    assert names == {"Osprey": taxon, "Shared": None}
    entry, = client.get(f"/api/life-list/explorer/species?genus={parent}").json["species"]
    assert entry["found"] and entry["photo"] is None
    assert "Osprey" in client.get("/api/species/search?q=haliaetus").json
