"""A small branching taxonomy with aliases, overlapping tags and workspace grants."""

import json

import pytest
from highlights_payload import _within_species_groups
from repositories.species_navigation import required_species_groups, shared_group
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
            "workspace_id": db.catalog_key}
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
    ws = db.catalog_key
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
               "workspace_id": db.catalog_key}
    for path in ("/api/highlights", "/api/highlights/bucket"):
        params = {"rules": json.dumps([unknown]), "species": "Cardinal", "scope": "workspace"}
        response = client.get(path, query_string=params)
        assert response.status_code == (404 if path.endswith("/bucket") else 200)
        assert not response.get_json().get("photos")
        assert not response.get_json().get("buckets")


def test_taxon_filter_combines_and_excludes_groups(db, catalog):
    photo, folder, _ = catalog
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
        [(8, 108, "Mammalia", "Mammals", "class", None),
         (9, 109, "Lynx rufus", "Bobcat", "species", 8)],
    )
    db.conn.execute("INSERT INTO keywords (id, name, taxon_id, is_species) VALUES (107, 'Bobcat', 9, 1)")
    belted, kookaburra, broad = photo("a", 101), photo("b", 105), photo("c", 104)
    bobcat, both, bare = photo("d", 107), photo("e", 102, 107), photo("f")

    def ids(op, *groups):
        return db.collections.query_photo_ids([{"field": "taxon", "op": op, "value": list(groups)}], sort="name")

    assert ids("in", "inat:102") == [belted, kookaburra, broad, both]
    assert ids("in", "inat:103") == [belted, both]
    assert ids("in", "inat:103", "inat:108") == [belted, bobcat, both]
    assert ids("not_in", "inat:101") == [bobcat, bare]
    assert ids("not_in", "inat:103", "inat:108") == [kookaburra, broad, bare]
    for bad, message in ((["Birds"], "taxonomic groups"), ([102], "taxonomic groups"), ("inat:102", "list value")):
        with pytest.raises(ValueError, match=message):
            db.collections.query_photo_ids([{"field": "taxon", "op": "in", "value": bad}])

    def choices(**scope):
        return db.collections.get_filter_field_values("taxon", **scope)

    # Species have their own filter, and every count is what the choice returns.
    assert [(c["label"], c["detail"], c["count"]) for c in choices()] == [
        ("Birds", "Aves, class", 4), ("Kingfishers", "Alcedinidae, family", 4),
        ("Mammals", "Mammalia, class", 2), ("Megaceryle", "genus", 2), ("Dacelo", "genus", 1),
    ]
    assert all(len(ids("in", c["value"])) == c["count"] for c in choices())
    assert [c["label"] for c in choices(q="alced")] == [c["label"] for c in choices(q="kingf")] == ["Kingfishers"]
    assert [c["label"] for c in choices(limit=1)] == ["Birds"]
    only_mammals = [{"field": "species", "op": "is", "value": "Bobcat"}]
    assert {c["label"]: c["count"] for c in choices(rules=only_mammals)}["Birds"] == 1
    assert choices(folder_id=folder) == choices()


def test_library_view_filters_by_taxonomic_group(app_and_db):
    app, db = app_and_db
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
        [(901, 3, "Aves", "Birds", "class", None),
         (902, 9083, "Cardinalis cardinalis", "Northern Cardinal", "species", 901)],
    )
    db.conn.execute("UPDATE keywords SET is_species = 1, taxon_id = 902 WHERE name = 'Cardinal'")
    db.commit()
    client = app.test_client()
    rule = {"field": "taxon", "op": "in", "value": ["inat:3"], "value_labels": {"inat:3": "Birds"}}
    source = {"catalog": db.library.catalog(),
              "view": {"version": 1, "source": {"kind": "library"}, "rules": [rule]}}
    facet = client.post("/api/library/resolve", json={
        **source, "view": {**source["view"], "rules": []}, "facet": {"field": "taxon", "limit": 50}})
    assert facet.get_json()["values"] == [{"value": "inat:3", "label": "Birds", "detail": "Aves, class", "count": 1}]
    site = client.post("/api/jobs/publish-site/preflight", json={"library_source": source, "species_preset": "life"})
    assert site.status_code == 200
    assert site.get_json()["source_count"] == 1
    # The names travel with the rule, so a saved view reads "Birds" when reopened.
    saved = client.post("/api/library/views", json={**source, "action": "create", "name": "Birds"})
    assert saved.status_code == 200, saved.get_json()
    assert json.loads(db.library.saved(saved.get_json()["id"])["definition"])["rules"] == [rule]


IN_BIRDS = {"field": "taxon", "op": "in", "value": ["inat:3"]}


MAMMALS, REPTILES, FISH, ANIMALS = ({**IN_BIRDS, "value": [f"inat:{n}"]} for n in (4, 5, 6, 1))


def _either(*rules):
    return {"mode": "any", "rules": list(rules)}


def _both(*rules):
    return {"mode": "all", "rules": list(rules)}


@pytest.mark.parametrize("rules, ways", [
    ([], [()]),
    ([IN_BIRDS, {"field": "rating", "op": ">=", "value": 3}], [({"inat:3"},)]),
    ([{"field": "species_branch", "op": "under", "value": "taxon:7"}], [({"taxon:7"},)]),
    ([{**IN_BIRDS, "op": "not_in"}], [()]),
    (_either(IN_BIRDS, MAMMALS), [({"inat:3", "inat:4"},)]),
    # The rating can be met by a photo with no bird, so birds are not required.
    (_either(IN_BIRDS, {"field": "rating", "op": ">=", "value": 3}), [()]),
    (_either(), [()]),
    ({"mode": "none", "rules": [IN_BIRDS]}, [()]),
    ([{"field": "species_branch", "op": "under", "value": "name:Unknown bird"}], [()]),
    ([IN_BIRDS, _either(_both(MAMMALS, ANIMALS), FISH)],
     [({"inat:3"}, {"inat:6"}), ({"inat:3"}, {"inat:4"}, {"inat:1"})]),
])
def test_groups_a_view_requires(rules, ways):
    assert required_species_groups(rules) == ways


@pytest.mark.parametrize("rules, kept", [
    ([IN_BIRDS, _either(_both(MAMMALS, ANIMALS), FISH)], {3, 4, 6}),
    # One way asks for a reptile beside the bird, so the reptile stays.
    ([IN_BIRDS, _either(_both(IN_BIRDS, REPTILES), MAMMALS)], {3, 5, 4}),
    ([_either(IN_BIRDS, MAMMALS), _either(IN_BIRDS, REPTILES)], {3}),
    # More combinations than are worked out: nothing listed is hidden.
    ([_either(_both(IN_BIRDS, {**FISH, "value": [f"inat:{n}"]}), _both(MAMMALS, REPTILES)) for n in range(100, 112)],
     {3, 4, 5}),
])
def test_alternatives_keep_the_species_each_one_asks_for(db, rules, kept):
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, rank, parent_id) VALUES (?,?,?,?,?)",
        [(9001, 1, "Animalia", "kingdom", None)] + [
            (9000 + n, n, f"Class {n}", "class", 9001) for n in (3, 4, 5, 6, 7)],
    )
    db.commit()
    rows = [{"species": str(n), "taxon_id": 9000 + n} for n in (3, 4, 5, 6, 7)]
    assert {int(row["species"]) for row in _within_species_groups(db, rows, rules)} == kept


def test_a_view_of_birds_does_not_list_the_horse_beside_the_bird(app_and_db):
    app, db = app_and_db
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
        [(900, 1, "Animalia", "Animals", "kingdom", None),
         (901, 3, "Aves", "Birds", "class", 900),
         (902, 9083, "Cardinalis cardinalis", "Northern Cardinal", "species", 901),
         (903, 40151, "Mammalia", "Mammals", "class", 900),
         (904, 43327, "Equus caballus", "Domestic Horse", "species", 903),
         (905, 36204, "Sceloporus occidentalis", "Western Fence Lizard", "species", 900)],
    )
    db.conn.execute("UPDATE keywords SET is_species = 1, taxon_id = 902 WHERE name = 'Cardinal'")
    pid = db.conn.execute("SELECT photo_id FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id "
                          "WHERE k.name = 'Cardinal'").fetchone()[0]
    for keyword, name, taxon in ((910, "Domestic horse", 904), (911, "Mystery bird", None)):
        db.conn.execute("INSERT INTO keywords (id, name, type, is_species, taxon_id) VALUES (?, ?, 'taxonomy', 1, ?)",
                        (keyword, name, taxon))
        db.conn.execute("INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)", (pid, keyword))
    db.commit()

    def species(*rules):
        source = {"catalog": db.library.catalog(),
                  "view": {"version": 1, "source": {"kind": "library"}, "rules": list(rules)}}
        page = app.test_client().get("/api/highlights", query_string={
            "scope": "workspace", "library_view": json.dumps(source), "confirmation": "confirmed"}).get_json()
        site = app.test_client().post("/api/jobs/publish-site/preflight", json={
            "library_source": source, "species_preset": "life"}).get_json()
        return {b["species"] for b in page["buckets"]}, site["life_list_species"]

    # Nothing shows that a name with no known taxon is outside the group. The
    # life list leaves such names out in any view.
    assert species() == ({"Cardinal", "Domestic horse", "Mystery bird"}, 2)
    assert species(IN_BIRDS) == ({"Cardinal", "Mystery bird"}, 1)
    assert species({**IN_BIRDS, "value": ["inat:40151"]}) == ({"Domestic horse", "Mystery bird"}, 1)
    # Birds and mammals together ask for the photo holding one of each.
    assert species(IN_BIRDS, {**IN_BIRDS, "value": ["inat:40151"]})[1] == 2
    # Nested groups keep the narrower one, even when no bird is left to show.
    animals = {**IN_BIRDS, "value": ["inat:1"]}
    assert species(IN_BIRDS, animals)[0] == {"Cardinal", "Mystery bird"}
    horse = {"species": "Domestic horse", "photos": [], "taxon_id": 904}
    assert _within_species_groups(db, [horse], [IN_BIRDS, animals]) == []
    # Nor does a wider group let a third species in beside two narrow ones.
    db.conn.execute("INSERT INTO keywords (id, name, type, is_species, taxon_id) "
                    "VALUES (912, 'Western fence lizard', 'taxonomy', 1, 905)")
    db.conn.execute("INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, 912)", (pid,))
    db.commit()
    mammals = {**IN_BIRDS, "value": ["inat:40151"]}
    assert species(IN_BIRDS, mammals, animals)[0] == {"Cardinal", "Domestic horse", "Mystery bird"}


@pytest.mark.parametrize("groups, kept", [
    (["birds mammals", "birds reptiles"], "birds"),
    # A filter for a second animal does not undo what the first two agree on.
    (["birds mammals", "birds reptiles", "fish"], "birds fish"),
    (["fish", "birds mammals", "birds reptiles"], "birds fish"),
    (["birds mammals", "mammals reptiles", "reptiles fish"], "mammals reptiles"),
    (["birds mammals", "finches fish"], "finches"),
    (["birds", "mammals", "animals"], "birds mammals"),
    (["birds", "birds mammals fish", "fish"], "birds fish"),
    (["birds", "mammals"], "birds mammals"),
])
def test_shared_group_keeps_what_the_filters_agree_on(groups, kept):
    ancestors = {name: {name, "animals"} for name in ("animals", "birds", "mammals", "reptiles", "fish")}
    ancestors["finches"] = {"finches", "birds", "animals"}
    assert shared_group([frozenset(g.split()) for g in groups], ancestors) == set(kept.split())


def test_group_overlap_does_not_depend_on_which_species_are_tagged(app_and_db):
    _, db = app_and_db
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, rank, parent_id) VALUES (?,?,?,?,?)",
        [(900, 1, "Animalia", "kingdom", None), (901, 3, "Aves", "class", 900),
         (903, 40151, "Mammalia", "class", 900), (904, 43327, "Equus caballus", "species", 903),
         (906, 26036, "Reptilia", "class", 900), (907, 36204, "Sceloporus occidentalis", "species", 906)],
    )
    db.commit()
    rows = [{"species": "Horse", "taxon_id": 904}, {"species": "Lizard", "taxon_id": 907}]
    # Both groups hold birds, so a bird is what they share. No bird is tagged.
    rules = [{**IN_BIRDS, "value": ["inat:3", "inat:40151"]}, {**IN_BIRDS, "value": ["taxon:901", "inat:26036"]}]
    assert _within_species_groups(db, rows, rules) == []
    rules = [{**IN_BIRDS, "value": ["inat:40151"]}, {**IN_BIRDS, "value": ["inat:26036"]}]
    assert _within_species_groups(db, rows, rules) == rows
