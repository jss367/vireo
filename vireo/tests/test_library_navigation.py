import pytest


@pytest.fixture
def catalog(app_and_db):
    app, db = app_and_db
    db.conn.executemany(
        "INSERT INTO keywords (id, name, parent_id, type, place_id) VALUES (?,?,?,'location',?)",
        [(501, "Brazil", None, "br"), (502, "Park", 501, "park"),
         (504, "Other", None, None)],
    )
    db.conn.executemany(
        "INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?,?)",
        [(1, 501), (2, 501), (2, 502), (2, 504)],
    )
    db.conn.execute("UPDATE photos SET timestamp = '2024-01-01T00:30:00+10:00' WHERE id = 1")
    db.conn.execute("UPDATE photos SET timestamp = NULL WHERE id = 3")
    db.commit()
    return app.test_client(), db.require_workspace_id()


def _rows(client, section, **query):
    res = client.post("/api/browse/navigation/" + section, json=query)
    assert res.status_code == 200
    return {n["id"]: n for n in res.get_json()["nodes"]}


def _rule(ws, field, value, op="under"):
    return dict(field=field, value=value, op=op, workspace_id=ws)


def _ids(client, rules):
    res = client.post("/api/photos/query", json=dict(rules=rules, ids_only=True))
    assert res.status_code == 200
    return res.get_json()["ids"]


def test_nested_places_direct_and_untagged(catalog):
    client, ws = catalog
    places = _rows(client, "places")
    assert places["place:br"]["count"] == 2
    assert places["place:park"]["parent"] == "place:br"
    assert places["place:br:only"]["count"] == 1
    assert _ids(client, [_rule(ws, "place_branch", "place:br")]) == [1, 2]
    assert _ids(client, [_rule(ws, "place_branch", "place:br", "only")]) == [1]
    assert _ids(client, [_rule(ws, "place_branch", "none", "unassigned")]) == [3]
    assert _ids(client, [_rule(ws, "place_branch", "keyword:504")]) == [2]


def test_capture_calendar_and_intersection(catalog):
    client, ws = catalog
    dates = _rows(client, "dates")
    assert dates["2024-01-01"]["count"] == 1
    assert dates["2024-01"]["count"] == 2
    assert dates["none"]["count"] == 1
    assert _ids(client, [_rule(ws, "capture_period", "none", "unassigned")]) == [3]
    assert _ids(client, [_rule(ws, "capture_period", "2024")]) == [1, 2]
    rules = [_rule(ws, "capture_period", "2024-01-01")]
    assert _rows(client, "places", rules=rules)["place:br"]["count"] == 1
    assert _ids(client, rules + [_rule(ws, "place_branch", "place:park")]) == []
    dates = _rows(client, "dates", rules=[_rule(ws, "place_branch", "place:park")])
    assert [k for k, n in dates.items() if n["visible"]] == ["2024-01-20"]


def test_direct_folder_and_invalid_selections(catalog):
    client, ws = catalog
    assert _ids(client, [_rule(ws, "direct_folder", 1, "exact")]) == [1, 3]
    for rule in (_rule(ws, "capture_period", "2024-02-30"), _rule(ws, "place_branch", "invalid"),
                 _rule(ws + 1, "capture_period", "2024"), _rule(ws, "direct_folder", None)):
        assert client.post("/api/photos/query", json={"rules": [rule]}).status_code == 400


@pytest.mark.parametrize("group", ["day", "place", "species", "folder"])
@pytest.mark.parametrize("stacks", [False, True])
def test_grouping_pages_selection_and_focus(catalog, group, stacks):
    client, _ = catalog
    body = dict(rules=[], sort="rating", group_by=group, stacks=stacks, per_page=1)

    def query(**extra):
        response = client.post("/api/photos/query", json={**body, **extra})
        assert response.status_code == 200
        return response.get_json()

    ids = query(ids_only=True)["ids"]
    assert sorted(ids) == [1, 2, 3]
    pages = [query(page=i)["photos"][0] for i in range(1, 4)]
    assert [p["id"] for p in pages] == ids
    labels = [p["browse_group"] for p in pages]
    assert sorted(labels) == labels
    assert query(focus_photo_id=ids[1])["focus_index"] == 1


def test_only_physical_folders_count_offline_files(app_and_db):
    app, db = app_and_db
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = 2")
    db.commit()
    client = app.test_client()
    folders = client.post("/api/browse/navigation/folders", json={}).get_json()["folders"]
    assert {f["id"]: f["total"] for f in folders} == {1: 2, 2: 1}
    assert client.post("/api/browse/navigation/dates", json={}).get_json()["total"] == 2
    assert _ids(client, []) == [1, 3]


def test_grouped_stack_resolves_hidden_member_and_selects_cover_first(app_and_db):
    app, db = app_and_db
    db.conn.execute("UPDATE photos SET file_hash = 'same', quality_score = id / 10.0 WHERE id IN (1, 2)")
    db.commit()
    client = app.test_client()
    body = {"rules": [], "group_by": "folder", "stacks": True, "per_page": 1}
    focused = client.post("/api/photos/query", json={**body, "focus_photo_id": 1}).get_json()
    assert focused["total"] == 2
    assert focused["photos"][0]["id"] == 2
    assert focused["photos"][0]["browse_group"] == db.folders.get(2)["path"]
    selected = client.post("/api/photos/query", json={**body, "ids_only": True}).get_json()["ids"]
    assert selected[focused["focus_index"]:][:2] == [2, 1]
    assert sorted(selected) == [1, 2, 3]


def test_place_labels_do_not_determine_membership(app_and_db, catalog):
    _, db = app_and_db
    client, ws = catalog
    db.conn.execute("UPDATE keywords SET name = 'Other' WHERE id = 502")
    db.commit()
    places = _rows(client, "places")
    assert places["place:park"]["context"] == "Brazil"
    assert places["keyword:504"]["context"] == ""
    assert _ids(client, [_rule(ws, "place_branch", "place:park")]) == [2]
    assert client.post("/api/photos/query", json={"group_by": "unknown"}).status_code == 400
