"""The Highlights page reads the photos of a Library photo view.

``/api/highlights`` and the highlight writes take ``library_view``: the view a
browser tab holds in the Library. It becomes the rules the one ranking already
takes, so a view and a folder holding the same photos lead with the same photo.
"""

import json

import pytest
from services import highlight_rankings, species_choices


@pytest.fixture
def library(app_and_db):
    app, db = app_and_db
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.execute("INSERT INTO taxa(id,inat_id,name,rank) VALUES(901,801,'Red Finch','species')")
        db.conn.execute("INSERT INTO keywords(id,name,type,taxon_id) VALUES(701,'Finch','taxonomy',901)")
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,701)", [(1,), (2,), (3,)])
        db.conn.execute("UPDATE photos SET flag='none', quality_score=CASE id WHEN 1 THEN 0.9 WHEN 2 THEN 0.5 ELSE 0.7 END")
    view = {"version": 1, "catalog": db.library.catalog(), "source": {"kind": "library"}}
    return app.test_client(), db, {"view": view, "catalog": db.library.catalog()}


def _only(scope, ids):
    return {**scope, "view": {**scope["view"], "rules": [{"field": "photo_ids", "value": ids}]}}


def _highlights(client, scope=None, **args):
    query = {"scope": "workspace", "view": "cards", **args}
    if scope is not None:
        query["library_view"] = json.dumps(scope)
    return client.get("/api/highlights", query_string=query)


def _finch(response):
    assert response.status_code == 200, response.json
    data = response.json
    fields = data.get("card_fields")
    bucket = next(b for b in data["buckets"] if b["species"] == "Finch")
    if "card_rows" in bucket:
        return [dict(zip(fields, row, strict=True))["id"] for row in bucket["card_rows"]]
    return [photo["id"] for photo in bucket["photos"]]


def test_all_photos_reads_the_stored_ranking(library, monkeypatch):
    client, _, scope = library
    plain = _highlights(client).json

    def no_ranking(*_args, **_kwargs):
        raise AssertionError("All photos ranked the library instead of reading the stored ranking")

    import web.highlights as routes

    monkeypatch.setattr(routes, "ranked_highlight_cards", no_ranking)
    monkeypatch.setattr(highlight_rankings, "card_sections", no_ranking)
    assert _highlights(client, scope).json == plain


def test_a_filtered_view_ranks_only_its_photos(library):
    client, _, scope = library
    assert _finch(_highlights(client, scope)) == [1, 3, 2]
    assert _finch(_highlights(client, _only(scope, [2, 3]))) == [3, 2]
    page = client.get("/api/highlights/bucket", query_string={
        "scope": "workspace", "view": "cards", "species": "Finch", "offset": 1, "limit": 5,
        "library_view": json.dumps(_only(scope, [2, 3])),
    })
    assert [photo["id"] for photo in page.json["photos"]] == [2]


def test_a_view_of_one_folder_ranks_that_folder_and_its_subfolders(library):
    client, db, scope = library
    parent, child = (db.conn.execute("SELECT folder_id FROM photos WHERE id=?", (pid,)).fetchone()[0] for pid in (1, 2))
    assert db.conn.execute("SELECT parent_id FROM folders WHERE id=?", (child,)).fetchone()[0] == parent

    def folder(folder_id, op):
        return {**scope, "view": {**scope["view"], "choices": {"folders": {"id": folder_id, "op": op}}}}

    assert _finch(_highlights(client, folder(parent, "under"))) == [1, 3, 2]
    assert _finch(_highlights(client, folder(child, "under"))) == [2]
    assert _finch(_highlights(client, folder(parent, "exact"))) == [1, 3]


def test_a_snapshot_view_ranks_its_saved_photos(library):
    client, db, scope = library
    saved = client.post("/api/library/views", json={
        "action": "snapshot", "catalog": db.library.catalog(), "view": _only(scope, [2, 3])["view"], "name": "Trip",
    }).json
    assert _finch(_highlights(client, {"saved_id": saved["id"], "catalog": db.library.catalog()})) == [3, 2]


def test_a_choice_made_in_a_view_orders_that_view_only(library):
    client, db, scope = library
    for pid in (1, 2, 3):
        assert client.post("/api/species-highlights", json={"species": "Finch", "photo_id": pid}).status_code == 200
    subset = _only(scope, [2, 3])
    made = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Finch", "photo_id": 3, "library_view": subset,
    })
    assert made.status_code == 200, made.json
    assert species_choices.ranked_in_scope(db, "Finch") == [1, 3, 2]
    assert _finch(_highlights(client, subset)) == [3, 2]
    # The page's own rules narrow the view further: a comparison names its two photos.
    pair = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Finch", "photo_id": 2,
        "library_view": scope, "rules": [{"field": "photo_ids", "value": [2, 3]}],
    })
    assert pair.status_code == 200, pair.json
    assert species_choices.ranked_in_scope(db, "Finch") == [1, 2, 3]


@pytest.mark.parametrize("patch, args", [
    ({}, {"folder_id": "1"}),
    ({}, {"year": "2024"}),
    ({"catalog": "another"}, {}),
    ({"view": {"version": 1, "source": {"kind": "nowhere"}}}, {}),
    ({"saved_id": 987654}, {}),
])
def test_a_view_the_page_cannot_read_is_refused(library, patch, args):
    client, _, scope = library
    assert _highlights(client, {**scope, **patch}, **args).status_code == 400
    assert client.get("/api/highlights", query_string={"library_view": "[1]"}).status_code == 400
    assert client.get("/api/highlights", query_string={"library_view": "{"}).status_code == 400


def test_a_text_search_in_the_view_narrows_the_ranking(library):
    client, db, scope = library
    name = db.conn.execute("SELECT filename FROM photos WHERE id=2").fetchone()[0]
    search = {**scope, "view": {**scope["view"], "rules": [{"field": "metadata", "op": "contains", "value": name}]}}
    resolved = client.post("/api/library/resolve", json={**search, "ids_only": True}).json["ids"]
    assert 2 in resolved
    assert _finch(_highlights(client, search)) == [pid for pid in (1, 3, 2) if pid in resolved]


def test_species_order_is_shared_by_life_list_library_and_filtered_cards(library):
    client, db, scope = library
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating=5 WHERE id=1")
        db.conn.execute("UPDATE photos SET flag='flagged',quality_score=NULL WHERE id=2")
    params = {"species_only": 1, "confirmation": "confirmed"}
    assert _finch(_highlights(client, **params, limit_per_bucket=1)) == [2]
    assert _finch(_highlights(client, **params))[0] == 2
    assert _finch(_highlights(client, confirmation="confirmed"))[0] == 2
    assert client.post("/api/library/resolve", json={**scope, "tool": "life-list"}).json["groups"][0]["id"] == 2
    assert client.get("/api/life-list").json["species"][0]["best"]["id"] == 2
    with db.transaction():
        species_choices.choose_best(db, "Finch", 3)
    assert _finch(_highlights(client, **params))[0] == 3
    assert _finch(_highlights(client, _only(scope, [1, 2]), **params))[0] == 2
    assert _finch(_highlights(client, chosen_only=1)) == [3]
    assert _highlights(client, _only(scope, [1, 2]), chosen_only=1).json["buckets"] == []


def test_life_preset_only_counts_linked_species_and_aliases_once(library):
    client, db, _ = library
    with db.transaction():
        db.conn.execute("INSERT INTO keywords(id,name,type,source_taxon_id) VALUES(702,'Alias','taxonomy',801)")
        db.conn.execute("INSERT INTO keywords(id,name,type) VALUES(703,'Unknown finch','taxonomy')")
        db.conn.execute("UPDATE photo_keywords SET keyword_id=702 WHERE photo_id=2")
        db.conn.execute("UPDATE photo_keywords SET keyword_id=703 WHERE photo_id=3")
    query = dict(species_only=1, confirmation="confirmed", taxonomy=1)
    first = _highlights(client, **query, limit_per_bucket=1)
    assert len(first.json["buckets"]) == 1
    assert first.json["buckets"][0]["photo_count"] == 2
    assert first.json["buckets"][0]["taxonomy"]
    assert not first.json["unidentified"]["photo_count"]
    more = client.get("/api/highlights/bucket", query_string={**query, "scope": "workspace",
                                                              "species": "Finch", "offset": 1})
    assert sorted([*_finch(first), more.json["photos"][0]["id"]]) == [1, 2]


def test_life_list_pages_and_places_a_source_linked_alias_with_its_taxon(library):
    client, db, _ = library
    with db.transaction():
        db.conn.execute("INSERT INTO keywords(id,name,type,source_taxon_id) VALUES(702,'Alias','taxonomy',801)")
        db.conn.execute("INSERT INTO keywords(id,name,type) VALUES(704,'Marsh','location')")
        db.conn.execute("UPDATE photo_keywords SET keyword_id=702 WHERE photo_id IN (2,3)")
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (2,704)")
    finch, = [e for e in client.get("/api/life-list").json["species"] if e["species"] == "Finch"]
    assert finch["photo_count"] == 3
    assert finch["locations"] == ["Marsh"]
    page = client.get("/api/life-list/species", query_string={"species": "Finch", "offset": 1})
    assert page.status_code == 200, page.json
    assert page.json["photo_count"] == 3
    assert {p["id"] for p in [finch["best"], *page.json["photos"]]} == {1, 2, 3}
    places = db.species_curation.get_life_list_location_rows(species="Finch")
    assert [(r["taxon_id"], r["location"]) for r in places] == [(901, "Marsh")]
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords WHERE keyword_id=701")
    only_alias = client.get("/api/life-list/species", query_string={"species": "Finch"})
    assert only_alias.status_code == 200, only_alias.json
    assert sorted(p["id"] for p in only_alias.json["photos"]) == [2, 3]
