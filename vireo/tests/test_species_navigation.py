"""A small branching taxonomy with aliases, overlapping tags and workspace grants."""

import json

import pytest
from services import photo_ingest, workspace_folders
from services.species_choices import PhotoScope
from services.species_navigation import species_navigation


@pytest.fixture
def catalog(db, tmp_path):
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
        [(1, 101, "Aves", "Birds", "class", None),
         (2, 102, "Alcedinidae", "Kingfishers", "family", 1),
         (3, 103, "Megaceryle", None, "genus", 2),
         (4, 104, "Megaceryle alcyon", "Belted Kingfisher", "species", 3),
         (5, 105, "Megaceryle torquata", "Ringed Kingfisher", "species", 3),
         (6, 106, "Dacelo", None, "genus", 2),
         (7, 107, "Dacelo novaeguineae", "Laughing Kookaburra", "species", 6)],
    )
    db.conn.executemany(
        "INSERT INTO keywords (id, name, taxon_id, source_taxon_id, is_species) VALUES (?,?,?,?,1)",
        [(101, "Belted", 4, None), (102, "Ringed", 5, None), (103, "Old spelling", 5, 104),
         (104, "Family", 2, None), (105, "Kookaburra", 7, None), (106, "Unknown bird", None, None)],
    )
    folder = workspace_folders.add_folder(db, str(tmp_path / "birds"))
    other = workspace_folders.add_folder(db, str(tmp_path / "elsewhere"))

    def photo(name, *tags, fid=folder):
        pid = photo_ingest.add_photo(db, folder_id=fid, filename=name + ".jpg", extension=".jpg",
                                     file_size=100, file_mtime=1, timestamp="2026-01-05T12:00:00")
        db.conn.executemany("INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
                            [(pid, tag) for tag in tags])
        db.commit()
        return pid

    return photo, folder, other


def _nodes(db, **scope):
    result = species_navigation(db.collections.species_navigation(PhotoScope(**scope)))
    return {node["id"]: node for node in result["nodes"]}


def _ids(db, node):
    rule = {"field": "species_branch", "op": node["op"], "value": node["id"].removesuffix(":only"),
            "workspace_id": db.require_workspace_id()}
    return db.collections.query_photo_ids([rule], sort="name")


def test_compression_and_live_selection(db, catalog):
    photo, _, _ = catalog
    first = photo("a", 101, 103, 104)
    rows = _nodes(db)
    assert [n["label"] for n in rows.values() if n["visible"]] == ["Belted Kingfisher"]
    family, species = rows["inat:102"], rows["inat:104"]
    assert species["aliases"] == ["Belted", "Old spelling"]
    second = photo("b", 102)
    assert {n["label"] for n in _nodes(db).values() if n["visible"]} == {
        "Belted Kingfisher", "Ringed Kingfisher",
    }
    third = photo("c", 105)
    rows = _nodes(db)
    assert rows["inat:103"]["visible"]
    assert rows["inat:107"]["tree_parent"] is None
    assert _ids(db, family) == [first, second, third]
    assert _ids(db, species) == [first]


def test_distinct_direct_and_unknown(db, catalog):
    photo, _, _ = catalog
    broad = photo("a", 104)
    pair = photo("b", 101, 102, 104)
    unmatched = photo("c", 106)
    bare = photo("d")
    rows = _nodes(db)
    assert _ids(db, rows["inat:102:only"]) == [broad]
    assert _ids(db, rows["inat:102"]) == [broad, pair]
    assert _ids(db, rows["inat:105"]) == _ids(db, rows["inat:104"]) == [pair]
    assert _ids(db, rows["keyword:106"]) == [unmatched]
    assert _ids(db, rows["none"]) == [bare]
    for row in rows.values():
        assert len(_ids(db, row)) == row["count"]


def test_scope_and_visibility(db, catalog):
    photo, folder, other = catalog
    a = photo("a", 101)
    b = photo("b", 102, fid=other)
    photo("hidden", 105, fid=other)
    ws = db.require_workspace_id()
    db.conn.execute("DELETE FROM workspace_folders WHERE folder_id = ?", (other,))
    db.conn.execute("INSERT INTO workspace_photos (workspace_id, photo_id) VALUES (?,?)", (ws, b))
    db.commit()
    assert _ids(db, _nodes(db)["inat:102"]) == [a, b]
    assert "inat:107" not in _nodes(db)
    assert _nodes(db, folder_id=folder)["inat:102"]["count"] == 1
    collection = db.collections.add("One", json.dumps([{"field": "photo_ids", "value": [b]}]))
    assert _nodes(db, collection_id=collection)["inat:102"]["count"] == 1
    assert _nodes(db, folder_id=folder, collection_id=collection) == {}
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (folder,))
    assert _ids(db, _nodes(db)["inat:102"]) == [b]


def test_api_and_highlights_scope(app_and_db):
    app, db = app_and_db
    db.conn.execute("UPDATE keywords SET is_species = 1 WHERE name = 'Cardinal'")
    db.conn.execute("UPDATE photos SET quality_score = 0.9")
    db.commit()
    client = app.test_client()
    data = client.post("/api/browse/species", json={}).get_json()
    assert data["total"] == 3
    bird = next(n for n in data["nodes"] if n["label"] == "Cardinal")
    rule = dict(field="species_branch", op=bird["op"], value=bird["id"], workspace_id=data["workspace_id"])
    response = client.get("/api/highlights", query_string={"rules": json.dumps([rule])})
    assert response.status_code == 200
    assert response.get_json()["meta"]["total_in_scope"] == 1
    for bad in (dict(rule, workspace_id=99999), dict(rule, value="invalid")):
        assert client.post("/api/browse/species", json={"rules": [bad]}).status_code == 400
        assert client.get("/api/highlights", query_string={"rules": json.dumps([bad])}).status_code == 400


def test_namesakes_cycles_missing_reference_and_unlinked_source(db, catalog):
    photo, _, _ = catalog
    db.conn.execute("UPDATE taxa SET common_name = 'Belted Kingfisher' WHERE id = 5")
    db.conn.execute("UPDATE taxa SET parent_id = 3 WHERE id = 2")
    db.conn.execute("UPDATE keywords SET source_taxon_id = 999999 WHERE id = 105")
    a = photo("a", 101)
    b = photo("b", 102)
    c = photo("c", 105)
    rows = _nodes(db)
    assert rows["inat:104"]["label"] != rows["inat:105"]["label"]
    assert _ids(db, rows["inat:104"]) == [a]
    assert _ids(db, rows["inat:105"]) == [b]
    assert rows["inat:999999"]["rank"] == "unmatched"
    assert _ids(db, rows["inat:999999"]) == [c]
    assert "inat:107" not in rows


def test_empty_and_malformed_scopes_do_not_broaden(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    empty = {"mode": "any", "rules": []}
    assert client.post("/api/browse/species", json={"rules": empty}).get_json()["nodes"] == []
    for body in ({"folder_id": "missing"}, {"collection_id": 99999}, {"rules": {}}):
        assert client.post("/api/browse/species", json=body).status_code in {400, 404}
    unknown = {"field": "species_branch", "op": "under", "value": "inat:999999",
               "workspace_id": db.require_workspace_id()}
    for path in ("/api/highlights", "/api/highlights/bucket"):
        params = {"rules": json.dumps([unknown]), "species": "Cardinal", "scope": "workspace"}
        response = client.get(path, query_string=params)
        assert response.status_code == (404 if path.endswith("/bucket") else 200)
        assert not response.get_json().get("photos")
        assert not response.get_json().get("buckets")
