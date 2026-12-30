"""Dashboard, Life List and taxonomy reads respect the active Library view."""

import csv
import io

import ebird_names
import pytest
from services import photo_ingest, workspace_folders


def _scope(*photos):
    return {"view": {
        "version": 1, "source": {"kind": "library"},
        "rules": [{"field": "photo_ids", "value": list(photos)}],
    }}


@pytest.fixture
def birds(app_and_db):
    app, db = app_and_db
    with db.transaction():
        db.conn.executemany(
            "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
            [
                (10, 100, "Aves", "Birds", "class", None),
                (11, 101, "Testus", None, "genus", 10),
                (12, 102, "Testus rubra", "Red bird", "species", 11),
                (13, 103, "Testus alba", "Pale bird", "species", 11),
            ],
        )
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.executemany(
            "INSERT INTO keywords(id,name,type,taxon_id) VALUES (?,?,?,?)",
            [
                (101, "Red bird", "taxonomy", 12), (102, "Ruby", "taxonomy", 12),
                (103, "Pale bird", "taxonomy", 13), (104, "Marsh", "location", None),
                (105, "Outside", "location", None), (106, "Testus", "taxonomy", 11),
            ],
        )
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)", [
            (1, 101), (1, 102), (1, 104), (2, 103), (3, 101), (3, 105), (3, 106),
        ])
    return app.test_client()


def test_life_list_sorts_before_paging_and_uses_reviewed_names(birds, monkeypatch):
    monkeypatch.setattr(ebird_names, "_relationships", lambda: {
        "102": {"scientific_name": "Testus rubra", "relationship": "match",
                "targets": [{"common_name": "Reviewed red bird"}]},
    })
    body = {**_scope(1, 2), "tool": "life-list", "size": 1, "life_order": "first", "life_names": "ebird"}
    first = birds.post("/api/library/resolve", json=body).get_json()
    assert first["card_total"] == 2
    row, = first["groups"]
    assert (row["life_number"], row["label"], row["total"], row["id"]) == (1, "Reviewed red bird", 1, 1)
    second = birds.post("/api/library/resolve", json={**body, "page": 2}).get_json()
    assert second["groups"][0]["life_number"] == 2
    latest = birds.post("/api/library/resolve", json={**body, "life_order": "latest"}).get_json()
    assert latest["groups"][0]["label"] == "Pale bird"
    bad = birds.post("/api/library/resolve", json={**body, "life_order": "unknown"})
    assert bad.status_code == 400


def test_checklist_places_are_scoped_and_paged_without_photo_ranking(birds):
    body = {**_scope(1, 2), "tool": "life-list", "life_mode": "checklist", "size": 1, "life_order": "first"}
    row, = birds.post("/api/library/resolve", json=body).json["groups"]
    assert row["locations"] == ["Marsh"] and "id" not in row
    other, = birds.post("/api/library/resolve", json={**body, "page": 2}).json["groups"]
    assert other["locations"] == []


def test_scoped_life_list_exports(birds):
    body = {"library_source": _scope(1, 2), "life_names": "scientific"}
    path = "/api/life-list/export?format="
    data = birds.post(path + "json&photos=all", json=body).get_json()["species"]
    assert [row["species"] for row in data] == ["Testus rubra", "Testus alba"]
    assert not any(row.get("locations") for row in data)
    assert data[0]["best"]["id"] == 1
    assert [p["id"] for p in data[0]["photos"]] == [1]
    response = birds.post(path + "csv&detail=photos&photos=all&columns=photo_id,locations&include_locations=1",
                          json=body)
    assert list(csv.DictReader(io.StringIO(response.get_data(as_text=True)))) == [
        {"photo_id": "1", "locations": "Marsh"}, {"photo_id": "2", "locations": ""},
    ]
    files = birds.post(path + "files&photos=all", json=body).get_data(as_text=True)
    assert files.splitlines() == ["bird1.jpg", "bird2.jpg"]
    assert "Outside" not in birds.post(path + "txt&include_locations=1", json=body).get_data(as_text=True)


def test_scoped_explorer_has_reference_tree_but_only_matching_sightings(birds):
    body = {"library_source": _scope(1)}
    path = "/api/life-list/explorer"
    assert birds.post(path, json={}).status_code == 400
    tree = birds.post(path, json=body).get_json()
    assert tree["summary"]["species"]["found"] == 1
    rank = birds.post(path + "/rank?rank=species", json=body).get_json()
    assert (rank["found"], rank["total"]) == (1, 2)
    genus = birds.post(path + "/species?genus=11", json=body).get_json()
    found, missing = genus["species"]
    assert found["photo"]["id"] == 1 and missing["photo"] is None


def test_explorer_drilldown_suppresses_redundant_ancestor_labels(birds, app_and_db):
    _, db = app_and_db
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (1,106)")
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id=3 AND keyword_id=101")
    source = _scope(1, 3)
    data = birds.post("/api/life-list/explorer", json={"library_source": source}).get_json()
    broader, = data["uncounted_identifications"]["scoped"]
    assert broader["photo_count"] == 1
    source["view"]["rules"].append({"field": "life_list_uncounted", "op": "is", "value": broader["filter_token"]})
    result = birds.post("/api/library/resolve", json={**source, "ids_only": True})
    assert result.get_json()["ids"] == [3]


def test_coverage_is_scoped_to_available_photos_by_folder(birds):
    result = birds.post("/api/library/resolve", json={**_scope(1, 2), "dashboard_coverage": True})
    charts = result.get_json()["charts"]
    assert charts["photos_by_month"] == [{"month": "2024-01", "count": 2}]
    assert [r["hour"] for r in charts["photos_by_hour"]] == [10, 14]
    assert "Outside" not in {r["name"] for r in charts["top_keywords"]}
    folders = {row["name"]: row for row in result.get_json()["folders"]}
    assert {key: row["total"] for key, row in folders.items()} == {"January": 1, "2024": 1}
    assert folders["2024"]["rating"] == 1
    assert folders["January"]["rating"] == 0


def test_insights_never_include_ungranted_photos(birds, app_and_db):
    _, db = app_and_db
    root = workspace_folders.add_folder(db, "/other", name="Private", link_to_workspace=False)
    hidden = photo_ingest.add_photo(db, folder_id=root, filename="other.jpg", extension=".jpg",
                                    file_size=1, file_mtime=1, timestamp="2027-01-01T00:00:00")
    with db.transaction():
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,103)", (hidden,))
        db.conn.execute("UPDATE photos SET thumb_path=id || '.jpg'")
    scope = _scope(1, hidden)
    for source in (scope, {"view": {"version": 1, "source": {"kind": "library"}}}):
        dashboard = birds.post("/api/library/resolve", json={**source, "tool": "dashboard"})
        assert dashboard.status_code == 200, dashboard.get_json()
        samples = {photo["id"] for photo in dashboard.get_json()["samples"]}
        assert 1 in samples and hidden not in samples
    data = birds.post("/api/library/resolve", json={**scope, "dashboard_coverage": True}).get_json()
    assert [r["name"] for r in data["folders"]] == ["2024"]
    assert data["charts"]["photos_by_month"] == [{"month": "2024-01", "count": 1}]
    body = {"library_source": scope}
    files = birds.post("/api/life-list/export?format=files&photos=all", json=body).get_data(as_text=True)
    assert files.splitlines() == ["bird1.jpg"]
    tree = birds.post("/api/life-list/explorer", json=body).get_json()
    assert tree["summary"]["species"]["found"] == 1


def test_dashboard_counts_match_browse_for_legacy_and_broader_tags(birds, app_and_db):
    _, db = app_and_db
    with db.transaction():
        db.conn.execute("UPDATE keywords SET taxon_id=NULL, is_species=1 WHERE id=103")
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id=3 AND keyword_id=101")
    scope = _scope(2, 3)
    summary = birds.post("/api/library/resolve", json={**scope, "tool": "dashboard"}).get_json()
    for key, field, expected in [("identified", "has_species", [2]), ("places", "has_location_keyword", [3])]:
        count = sum(row[key] for row in summary["years"])
        assert count == len(expected)
        for present in (True, False):
            view = _scope(2, 3)
            view["view"]["rules"].append({"field": field, "op": "is", "value": present})
            ids = birds.post("/api/library/resolve", json={**view, "ids_only": True}).get_json()["ids"]
            assert len(ids) == (count if present else summary["total"] - count)
            assert ids == (expected if present else [n for n in (2, 3) if n not in expected])


def test_dashboard_samples_use_cached_photos_in_the_view(birds, app_and_db):
    _, db = app_and_db
    with db.transaction():
        db.conn.execute("UPDATE photos SET thumb_path=id || '.jpg'")
        db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=2")
    scope = {**_scope(1, 2), "tool": "dashboard"}
    samples = birds.post("/api/library/resolve", json=scope).get_json()["samples"]
    assert [p["id"] for p in samples] == [2, 1]
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=1")
        db.conn.execute("UPDATE photos SET thumb_path=NULL WHERE id=2")
    assert birds.post("/api/library/resolve", json=scope).get_json()["samples"] == []


def test_dashboard_strip_spreads_picks_across_days_before_repeating_a_day(birds, app_and_db):
    _, db = app_and_db
    folder = db.conn.execute("SELECT folder_id FROM photos WHERE id=1").fetchone()[0]
    with db.transaction():
        picks = [
            photo_ingest.add_photo(db, folder_id=folder, filename=f"burst-{n}.jpg", extension=".jpg",
                                   file_size=1, file_mtime=1, timestamp=f"2026-01-01T10:00:{n:02}")
            for n in range(10)
        ]
        db.conn.execute("UPDATE photos SET thumb_path=id || '.jpg', flag='flagged' WHERE id<>1")
        db.conn.execute("UPDATE photos SET thumb_path='1.jpg', flag='none' WHERE id=1")
    response = birds.post("/api/library/resolve", json={**_scope(1, *picks), "tool": "dashboard"})
    samples = [row["id"] for row in response.get_json()["samples"]]
    assert len(samples) == len(set(samples)) == 8
    assert samples[0] in picks and samples[1] == 1


def test_library_dashboard_attention_follows_photo_scope_and_separates_tags(birds, app_and_db):
    _, db = app_and_db
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=NULL, longitude=NULL")
        db.conn.execute("UPDATE photos SET latitude=40, longitude=-70 WHERE id=2")
        db.conn.execute("UPDATE photos SET file_hash='same' WHERE id IN (1,3)")
    response = birds.post("/api/library/resolve", json={**_scope(1, 2), "dashboard_coverage": True})
    attention = response.get_json()["attention"]
    assert attention["missing_location"] == 1  # Photo 1 has a place name without a point.
    assert attention["missing_previews"] == 2
    assert attention["duplicate_groups"] == 1  # Catalog-wide check includes photo 3.


def test_library_dashboard_attention_counts_the_gaps_among_offline_photos(birds, app_and_db):
    _, db = app_and_db
    scope = {**_scope(1, 2), "dashboard_coverage": True}
    with db.transaction():
        db.conn.execute("UPDATE photos SET file_hash='same' WHERE id IN (1,2)")
    before = birds.post("/api/library/resolve", json=scope).get_json()
    assert not any(value for key, value in before["attention"].items() if key.startswith("offline_"))
    assert before["attention"]["duplicate_groups"] == 1
    unclassified = sum(row["total"] - row["classified"] for row in before["folders"])
    assert unclassified == before["attention"]["missing_previews"] == 2

    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing'")
    data = birds.post("/api/library/resolve", json=scope).get_json()
    attention = data["attention"]
    # No reachable photo is left to check, and the catalog still knows each gap.
    assert data["folders"] == [] and attention["missing_previews"] == attention["duplicate_groups"] == 0
    assert attention["offline_photos"] == 2
    assert attention["offline_unclassified"] == 2
    assert attention["offline_missing_previews"] == 2
    assert attention["offline_duplicate_groups"] == 1


def test_attention_includes_independently_retained_photos(birds, app_and_db):
    _, db = app_and_db
    with db.transaction():
        db.library.retain_photos([1, 2])
        db.pending_changes.queue(1, "rating", "4")
        db.conn.execute("UPDATE photos SET file_hash='same' WHERE id IN (1,2)")
        folder = db.conn.execute("SELECT folder_id FROM photos WHERE id=1").fetchone()[0]
        db.workspace_folders.remove(db.catalog_key, folder)
    response = birds.post("/api/library/resolve", json={**_scope(1, 2), "dashboard_coverage": True})
    attention = response.get_json()["attention"]
    assert attention["pending_sync"] == db.pending_changes.count() == 1
    assert attention["duplicate_groups"] == 1


def test_map_batches_reach_the_last_location(app_and_db):
    app, db = app_and_db
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=NULL, longitude=NULL")
        db.conn.execute("""
            WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<10001)
            INSERT INTO photos(folder_id,filename,extension,file_size,file_mtime,timestamp,latitude,longitude)
            SELECT (SELECT folder_id FROM photos WHERE id=1),'point'||n||'.jpg','.jpg',1,1,
                   '2025-01-01T00:00:00',3,CASE WHEN n=10001 THEN 100 ELSE 4 END FROM seq""")
    client = app.test_client()
    query = {"tool":"map", "view":{"version":1, "source":{"kind":"library"}}}
    first = client.post("/api/library/resolve", json=query).get_json()
    last = client.post("/api/library/resolve", json={**query, "page":2}).get_json()
    assert first["located"] == last["located"] == 10001
    assert len(first["points"]) == first["limit"] == 10000
    assert [p["filename"] for p in last["points"]] == ["point10001.jpg"]
    assert last["points"][0]["lng"] == 100
    assert first["points"][-1]["id"] < last["points"][0]["id"]
