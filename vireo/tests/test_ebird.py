"""Exercise the eBird API shape, Library boundaries and the local JPEG handoff."""

from pathlib import Path

import pytest
import requests
from PIL import Image
from services import ebird_api
from wait import wait_for_job_via_client

URL = "/api/ebird/compare"
HEADERS = {"X-eBirdApiToken": "test-api-key"}
SOURCE = {"view": {"source": {"kind": "library"}, "version": 1}}
BODY = dict(checklist="https://ebird.org/checklist/S123?continue", library_source=SOURCE)


@pytest.fixture
def cornell(monkeypatch):
    data = {
        "subId": "S123", "obsDt": "2026-12-27 14:52", "obsTimeValid": True, "durationHrs": 1,
        "locId": "L45", "obs": [{"speciesCode": code, "obsDt": "2026-12-27 06:52"} for code in ("redbir", "pale")],
    }
    place = {"locId": "L45", "name": "Lake", "latitude": 33, "longitude": -117}

    def read(url, **kwargs):
        assert kwargs["allow_redirects"] is False and kwargs["headers"] == HEADERS
        assert url.startswith("https://api.ebird.org/v2/") and "test-api-key" not in url
        if url.endswith("/view/S123"):
            result = data
        elif url.endswith("/info/L45"):
            result = place
        else:
            assert url.endswith("/taxonomy/ebird")
            assert kwargs["params"] == dict(fmt="json", species="redbir,pale")
            result = [
                dict(speciesCode="redbir", sciName="Testus rubra", comName="Red Bird", category="species"),
                dict(speciesCode="pale", sciName="Testus alba", comName="Pale Bird", category="species"),
            ]
        response = requests.Response()
        response.status_code = 200
        response.json = lambda: result
        return response

    monkeypatch.setattr(ebird_api.requests, "get", read)
    return data, place


def birds(db):
    with db.transaction():
        db.conn.executemany("INSERT INTO taxa(id,inat_id,name,common_name,rank,parent_id) VALUES (?,?,?,?,?,?)", [
            (10, 100, "Aves", "Birds", "class", None),
            (11, 101, "Testus rubra", "Ruby", "species", 10),
            (12, 102, "Testus viridis", "Green", "species", 10),
        ])
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.executemany("INSERT INTO keywords(id,name,type,taxon_id) VALUES (?,?,'taxonomy',?)", [
            (101, "Ruby", 11), (102, "Green", 12),
        ])
        db.conn.execute("UPDATE photos SET latitude=33,longitude=-117,timestamp='2026-12-27T07:20:00.000'")


def compare(client, **kwargs):
    response = client.post(URL, json={**BODY, **kwargs}, headers=HEADERS)
    assert response.status_code == 200, response.json
    assert "test-api-key" not in response.text
    return response.json


def test_time_location_and_view_before_ranking(app_and_db, cornell):
    app, db = app_and_db
    client = app.test_client()
    birds(db)
    with db.transaction():
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)", [
            (1, 101), (2, 101), (3, 102),
        ])
        db.photo_review.set_rating(2, 5)
        db.conn.execute("UPDATE photos SET timestamp='2026-12-27T07:52:00' WHERE id=2")
    red, pale, green = compare(client)["rows"]
    assert red["state"] == "ready" and red["photo_id"] == 1 and red["meters"] == 0
    assert pale["state"] == "missing" and green["state"] == "local"
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2026-12-27 07:30:00',latitude=33.06 WHERE id=2")
    assert compare(client)["rows"][0]["photo_id"] == 1
    assert compare(client, radius=10)["rows"][0]["photo_id"] == 2
    source = {"view": {**SOURCE["view"], "rules": [dict(field="photo_ids", value=[2])]}}
    assert compare(client, library_source=source)["rows"][0]["state"] == "unavailable"
    with db.transaction():
        db.photo_review.set_flag(1, "rejected")
        db.conn.execute("UPDATE photos SET latitude=NULL WHERE id=2")
    assert compare(client)["rows"][0]["state"] == "review"
    cornell[0]["durationHrs"] = None
    assert not compare(client)["timed"]


def test_export_and_manual_publication_are_separate(client_with_photo, cornell, tmp_path):
    app, db, pid = client_with_photo
    client = app.test_client()
    birds(db)
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id, keyword_id) VALUES (?,101)", (pid,))
    result = compare(client)
    row = result["rows"][0]
    assert row["photo_id"] == pid
    info = dict(checklist="S123", catalog=result["catalog"])
    token = client.post("/api/library/preview", json=dict(**SOURCE, action="export", selection=[pid])).json["token"]
    body = dict(ebird=dict(**info, photos=[row]), library_manifest=token, destination=str(tmp_path / "out"),
                format="jpg", naming_template="{species} - {original}", list_files=True)
    preview = client.post("/api/jobs/export/preflight", json=body)
    assert preview.status_code == 200, preview.json
    path = Path(preview.json["files"][0]["path"])
    assert path.name == "Red Bird - test.jpg"
    job = client.post("/api/jobs/export", json=body)
    assert job.status_code == 200, job.json
    done = wait_for_job_via_client(client, job.json["job_id"], wait_for_history=True)
    assert done["status"] == "completed", done
    with Image.open(path) as image:
        assert image.format == "JPEG"
    assert not compare(client)["rows"][0]["mark"]
    mark = dict(**info, row=row)
    assert client.post("/api/ebird/mark", json=mark).json["mark"]
    assert client.post("/api/ebird/mark", json=mark).status_code == 409
    row["mark"] = compare(client)["rows"][0]["mark"]
    assert client.post("/api/ebird/mark", json=mark).json["mark"] is None
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp=NULL")
    assert client.post("/api/ebird/mark", json=mark).status_code == 409


def test_mark_checks_duplicates_under_writer_lock(client_with_photo, cornell, monkeypatch):
    """Two tabs marking the same species must not both pass the duplicate check."""
    from repositories.photo_exports import PhotoExportsRepository

    app, db, pid = client_with_photo
    client = app.test_client()
    birds(db)
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id, keyword_id) VALUES (?,101)", (pid,))
    result = compare(client)
    locked = []
    original = PhotoExportsRepository.ebird_marks

    def spy(self, checklist):
        locked.append(self.conn.in_transaction)
        return original(self, checklist)

    monkeypatch.setattr(PhotoExportsRepository, "ebird_marks", spy)
    mark = dict(checklist="S123", catalog=result["catalog"], row=result["rows"][0])
    assert client.post("/api/ebird/mark", json=mark).json["mark"]
    assert client.post("/api/ebird/mark", json=mark).status_code == 409
    assert locked and all(locked)


@pytest.mark.parametrize("bad", ["https://evil.test/checklist/S123", "https://ebird.org/tripreport/617992", "../abc", ""])
def test_reject_non_checklists(bad):
    with pytest.raises(ValueError):
        ebird_api.checklist_id(bad)


def test_errors_never_expose_credentials(app_and_db, monkeypatch, cornell):
    client = app_and_db[0].test_client()
    cornell[0]["obs"].append({})
    assert client.post(URL, headers=HEADERS, json=BODY).status_code == 409

    def fail(*args, **kwargs):
        raise requests.Timeout("test-api-key")

    monkeypatch.setattr(ebird_api.requests, "get", fail)
    response = client.post(URL, headers=HEADERS, json=BODY)
    assert response.status_code == 409 and "test-api-key" not in response.text


def test_trip_link_rejected_before_network_and_private_location_reviewed(app_and_db, cornell, monkeypatch):
    app, db = app_and_db
    birds(db)
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (1,101)")
    client = app.test_client()
    cornell[1].clear()
    result = compare(client)
    assert not result["located"] and result["rows"][0]["state"] == "review"
    monkeypatch.setattr(ebird_api.requests, "get", lambda *a, **kw: pytest.fail("unexpected request"))
    assert client.post(URL, json=BODY).status_code == 409
    response = client.post(URL, headers=HEADERS, json={**BODY, "checklist": "https://ebird.org/tripreport/123"})
    assert response.status_code == 409 and "trip report" in response.json["error"]


def test_split_taxon_and_nonbird_are_not_matched_on_names(app_and_db, cornell, monkeypatch):
    import ebird_names

    app, db = app_and_db
    birds(db)
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (1,101)")
    monkeypatch.setattr(ebird_names, "_relationships", lambda: {
        "101": {"scientific_name": "Testus rubra", "relationship": "split review", "targets": []},
    })
    client = app.test_client()
    assert [r["state"] for r in compare(client)["rows"]] == ["missing", "missing", "split"]
    with db.transaction():
        db.conn.execute("UPDATE taxa SET name='Mammalia' WHERE id=10")
    assert [r["state"] for r in compare(client)["rows"]] == ["missing", "missing"]


def test_change_after_compare_blocks_preflight(client_with_photo, cornell, tmp_path):
    app, db, pid = client_with_photo
    client = app.test_client()
    birds(db)
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,101)", (pid,))
    data = compare(client)
    with db.transaction():
        db.conn.execute("UPDATE photos SET longitude=-101 WHERE id=?", (pid,))
    token = client.post("/api/library/preview", json=dict(**SOURCE, action="export", selection=[pid])).json["token"]
    body = dict(ebird=dict(catalog=data["catalog"], checklist="S123", photos=data["rows"][:1]),
                library_manifest=token, destination=str(tmp_path / "exports"), format="jpg")
    assert client.post("/api/jobs/export/preflight", json=body).status_code == 409
    assert not (tmp_path / "exports").exists()


def test_size_limit_retries_from_same_pixels_and_drops_longer_attempt(monkeypatch, tmp_path):
    import export

    calls = []

    def save(image, stream, fmt, quality):
        calls.append((image, quality))
        assert fmt["pil_format"] == "JPEG"
        if quality > 90:
            stream.seek(20_000_000)
        stream.write(b"jpeg")

    monkeypatch.setattr(export, "_save_export_image", save)
    path = tmp_path / "bird.jpg"
    with path.open("xb") as stream:
        assert export._save_ebird_jpeg("pixels", stream, 95) == 90
    assert path.read_bytes() == b"jpeg"
    assert calls == [("pixels", 95), ("pixels", 90)]


def test_shared_frame_has_one_primary_bird_and_mark_remembers_original(app_and_db, cornell):
    app, db = app_and_db
    birds(db)
    with db.transaction():
        db.conn.execute("UPDATE taxa SET name='Testus alba' WHERE id=12")
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (1,101),(1,102)")
    client = app.test_client()
    data = compare(client)
    red, pale = data["rows"]
    info = dict(checklist="S123", catalog=data["catalog"])
    assert red["photo_id"] == pale["photo_id"] == 1
    for changed in (dict(info, checklist="S124", row=red), dict(info, row=dict(red, label="Different"))):
        assert client.post("/api/ebird/mark", json=changed).status_code == 409
    assert client.post("/api/ebird/mark", json=dict(info, row=red)).json["mark"]
    assert client.post("/api/ebird/mark", json=dict(info, row=pale)).status_code == 409
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (2,101)")
        db.photo_review.set_flag(1, "rejected")
    updated = compare(client)["rows"][0]
    assert updated["photo_id"] == 2 and updated["mark_photo_id"] == 1
    assert updated["mark_filename"] == red["filename"]
