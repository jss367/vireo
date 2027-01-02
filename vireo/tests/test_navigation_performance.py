"""Navigation counts must stay exact across cached and filtered reads."""

import pytest
from repositories.collections import CollectionRepository
from repositories.library_views import _EntireLibrary


@pytest.fixture
def counted(monkeypatch):
    calls = []
    browse_counts = CollectionRepository.navigation_counts
    library_counts = _EntireLibrary.navigation_counts

    def count_browse(repo, section, scope):
        # Library records its own calls, including when it delegates here.
        if not isinstance(repo, _EntireLibrary):
            calls.append((repo.workspace_id, section))
        return browse_counts(repo, section, scope)

    def count_library(repo, section, scope):
        calls.append((repo.workspace_id, section))
        return library_counts(repo, section, scope)

    monkeypatch.setattr(CollectionRepository, "navigation_counts", count_browse)
    monkeypatch.setattr(_EntireLibrary, "navigation_counts", count_library)
    return calls


def _library(client, section, *, source=None, choices=None, **kwargs):
    view = dict(version=1, source=source or {"kind": "library"}, choices=choices or {})
    return client.post("/api/library/navigation", json=dict(section=section, view=view, **kwargs))


@pytest.mark.parametrize("section", ["species", "dates", "places"])
def test_reuse_is_scoped_and_invalidated_by_commits(app_and_db, counted, section):
    app, db = app_and_db
    client = app.test_client()
    owner = db.catalog_key
    with db.transaction():
        db.conn.execute("INSERT INTO library_origins VALUES (?, 'Selected frames', '{}')", (owner,))
        db.conn.execute("INSERT INTO library_origin_members VALUES (?, 1)", (owner,))
    named = {"kind": "imported", "id": owner}
    browse = "/api/browse/species" if section == "species" else "/api/browse/navigation/" + section
    for _ in range(2):
        assert _library(client, section).get_json()["total"] == 3
        assert _library(client, section, source=named).get_json()["total"] == 1
        assert client.post(browse, json={"rules": []}).get_json()["total"] == 3
    assert counted == [(owner, section)] * 3

    with db.transaction():
        db.conn.execute("DELETE FROM library_origin_members WHERE photo_id=1")
        assert _library(client, section, source=named).get_json()["total"] == 1
    assert _library(client, section, source=named).get_json()["total"] == 0
    assert len(counted) == 4


def test_choice_is_ignored_only_in_its_own_section(app_and_db, counted):
    app, db = app_and_db
    client = app.test_client()
    key = db.library.catalog()
    old = _library(client, "dates").get_json()
    choices = {"dates": {"op": "under", "id": "1971"}}
    assert _library(client, "dates", choices=choices).get_json() == old
    assert len(counted) == 1
    assert _library(client, "species", choices=choices).get_json()["total"] == 0
    assert _library(client, "species").get_json()["total"] == 3
    assert _library(client, "dates", choices={"dates": {}}).status_code == 400
    assert _library(client, "dates", catalog=key + "-other").status_code == 400
    assert _library(client, "dates", saved_id=77777).status_code == 400


def test_write_during_read_does_not_cache_stale_counts(app_and_db, monkeypatch):
    app, writer = app_and_db
    client = app.test_client()
    aggregate = _EntireLibrary.navigation_counts
    calls = []

    def change(repo, section, scope):
        result = aggregate(repo, section, scope)
        calls.append(section)
        if len(calls) == 1:
            with writer.transaction():
                writer.conn.execute("UPDATE photos SET timestamp='1971-08-17' WHERE id=2")
        return result

    monkeypatch.setattr(_EntireLibrary, "navigation_counts", change)

    def days():
        return {n["id"] for n in _library(client, "dates").get_json()["nodes"]}

    assert "1971-08-17" not in days()
    assert "1971-08-17" in days()
    assert "1971-08-17" in days()
    assert calls == ["dates", "dates"]


def test_relative_dates_and_collection_rules_bypass_cache(app_and_db, counted):
    app, db = app_and_db
    client = app.test_client()
    collection = db.collections.add("One", '[{"field":"photo_ids","value":[1]}]')
    db.commit()
    recent = {"field": "timestamp", "op": "recent_days", "value": 1}
    for _ in range(2):
        body = {"rules": {"mode": "all", "rules": [recent]}}
        assert client.post("/api/browse/species", json=body).status_code == 200
        body = {"collection_id": collection}
        assert client.post("/api/browse/species", json=body).get_json()["total"] == 1
    assert len(counted) == 4


def test_camera_calendar_counts_and_prefix_filter_agree(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        db.conn.executemany("UPDATE photos SET timestamp=? WHERE id=?", [
            ("2024-02-29T23:58:00-11:00", 1), ("2024-02-30T00:01:00", 2), ("0000-02-03", 3),
        ])
    nodes = {n["id"]: n["count"] for n in _library(client, "dates").get_json()["nodes"]}
    assert nodes == {"2024": 1, "2024-02": 1, "2024-02-29": 1, "none": 2}
    for key, n in nodes.items():
        choice = {"dates": {"id": key, "op": "under" if key != "none" else "unassigned"}}
        assert _library(client, "places", choices=choice).get_json()["total"] == n


def test_repeated_nested_place_tags_count_each_frame_once(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        db.conn.executemany(
            "INSERT INTO keywords(id,name,parent_id,type,place_id) VALUES (?,?,?,'location',?)",
            [(601, "Brazil", None, "br"), (602, "Park", 601, "park"), (603, "Trail", 602, "trail")],
        )
        db.conn.executemany(
            "INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)",
            [(pid, kid) for pid in (1, 2) for kid in (601, 602, 603)] + [(3, 601)],
        )
    rows = _library(client, "places").get_json()["nodes"]
    assert {n["id"]: n["count"] for n in rows} == {
        "place:br": 3,
        "place:br:only": 1,
        "place:park": 2,
        "place:trail": 2,
    }
    for node in rows:
        choice = {"places": {"id": node["id"].removesuffix(":only"), "op": node["op"]}}
        assert _library(client, "dates", choices=choice).get_json()["total"] == node["count"]

    # Moving the park changes the hierarchy while the request stays the same.
    with db.transaction():
        db.conn.execute("UPDATE keywords SET parent_id=NULL WHERE id=602")
    rows = _library(client, "places").get_json()["nodes"]
    assert {n["id"]: n["parent"] for n in rows} == {
        "place:br": None,
        "place:park": None,
        "place:trail": "place:park",
    }
