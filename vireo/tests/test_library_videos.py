"""Browse shows the clips that match a view, or names what hides them."""

import json
from types import SimpleNamespace

import pytest
from repositories.videos import confirm_sighting, get_clip, index_clip, list_clips


def _clip(db, path, captured=None, *, rating=0, flag="none", keywords=(), size=1000, **metadata):
    index_clip(db, path, "digest-" + path, SimpleNamespace(st_size=size, st_mtime_ns=1),
               {"captured": captured, "duration": 60, **metadata},
               {"rating": rating, "flag": flag, "keywords": list(keywords)})
    return next(clip["id"] for clip in list_clips(db) if clip["path"] == path)


def _saw(db, clip_id, species, seconds=1):
    confirm_sighting(db, get_clip(db, clip_id), species, seconds * 1_000_000)


@pytest.fixture
def library(app_and_db):
    app, db = app_and_db
    with db.transaction():
        for path, options in {
            "/photos/2024/a.MOV": {"captured": "2024-01-15T11:00:00-08:00", "rating": 4, "keywords": ["dawn chorus"]},
            "/photos/2024/January/b.mp4": {"captured": "2024-02-02T08:00:00Z", "flag": "rejected", "width": 3840},
            "/photos/2024-trip/c.mov": {"captured": None, "flag": "flagged", "size": 9000},
        }.items():
            _clip(db, path, **options)
    return app.test_client(), db


def _videos(client, *, body=None, **view):
    response = client.post("/api/library/resolve", json={
        "view": {"version": 1, "source": {"kind": "library"}, **view},
        "tool": "browse", "videos": True, **(body or {})})
    assert response.status_code == 200, response.get_json()
    return response.get_json()["videos"]


def _names(client, **view):
    found = _videos(client, **view)
    assert found["hidden_by"] is None
    assert found["total"] == 3
    return sorted(clip["name"] for clip in found["clips"])


def _rule(field, op, value):
    return [{"field": field, "op": op, "value": value}]


def test_only_a_browse_page_that_asks_lists_clips(library):
    client, _ = library
    view = {"version": 1, "source": {"kind": "library"}}
    for body in ({"tool": "browse"}, {"tool": "export", "videos": True}):
        assert "videos" not in client.post("/api/library/resolve", json={"view": view, **body}).get_json()


def test_a_clip_keeps_its_recorded_clock_time(library):
    clips = {clip["name"]: clip for clip in _videos(library[0])["clips"]}
    assert clips["a.MOV"]["timestamp"] == "2024-01-15T11:00:00"
    assert clips["c.mov"]["timestamp"] is None
    assert clips["a.MOV"]["extension"] == ".mov"


@pytest.mark.parametrize("rules, names", [
    (_rule("rating", ">=", 4), ["a.MOV"]),
    (_rule("rating", ">=", "4"), ["a.MOV"]),
    (_rule("file_size", ">", "5000"), ["c.mov"]),
    (_rule("width", "is", "3840"), ["b.mp4"]),
    (_rule("flag", "in", ["none"]), ["a.MOV"]),
    (_rule("flag", "is not", "rejected"), ["a.MOV", "c.mov"]),
    (_rule("timestamp", "between", ["2024-01-15", "2024-01-15"]), ["a.MOV"]),
    (_rule("capture_period", "under", "2024-02"), ["b.mp4"]),
    (_rule("folder", "under", "/photos/2024"), ["a.MOV", "b.mp4"]),
    (_rule("folder", "not_under", "/photos/2024"), ["c.mov"]),
    (_rule("extension", "in", [".mov"]), ["a.MOV", "c.mov"]),
    (_rule("filename", "starts_with", "B"), ["b.mp4"]),
    (_rule("file_size", ">", 5000), ["c.mov"]),
    (_rule("width", ">=", 3840), ["b.mp4"]),
    (_rule("keyword", "in", ["Dawn chorus"]), ["a.MOV"]),
    (_rule("keyword", "not_contains", "dawn"), ["b.mp4", "c.mov"]),
    (_rule("photo_ids", "in", [1, 2, 3]), []),
    # SQL leaves a missing date out of a negated date rule, for a photo as for a clip.
    ([{"mode": "none", "rules": _rule("timestamp", ">=", "2024-02-01")}], ["a.MOV"]),
    ([{"mode": "any", "rules": _rule("rating", ">=", 4) + _rule("flag", "is", "flagged")}], ["a.MOV", "c.mov"]),
    ([{"mode": "any", "rules": []}], []),
])
def test_filters_a_clip_can_answer(library, rules, names):
    assert _names(library[0], rules=rules) == names


@pytest.mark.parametrize("op, text, names", [
    ("word", "dawn", ["a.MOV"]),
    ("word", "awn", []),
    ("word_prefix", "chor", ["a.MOV"]),
    ("phrase", "dawn chorus", ["a.MOV"]),
    ("word", "trip", ["c.mov"]),
    ("word", ".mp", ["b.mp4"]),
    ("contains", "awn", ["a.MOV"]),
    ("not_contains", "dawn", ["b.mp4", "c.mov"]),
    ("word", "osprey", ["b.mp4"]),
])
def test_word_search_reads_names_folders_keywords_and_sightings(library, op, text, names):
    client, db = library
    with db.transaction():
        _saw(db, next(clip["id"] for clip in list_clips(db) if clip["name"] == "b.mp4"), "Osprey")
    assert _names(client, rules=_rule("metadata", op, text)) == names


@pytest.mark.parametrize("op, text, names", [
    ("word", "dawn", ["a.MOV"]),
    ("word", "awn", []),
    ("word_prefix", "chor", ["a.MOV"]),
    ("phrase", "dawn chorus", ["a.MOV"]),
    ("word", "tailed", ["b.mp4"]),
    # A keyword search reads tags, never folders or file names.
    ("word", "trip", []),
])
def test_keyword_search_matches_words_within_a_tag(library, op, text, names):
    client, db = library
    with db.transaction():
        _saw(db, next(clip["id"] for clip in list_clips(db) if clip["name"] == "b.mp4"), "Red-tailed Hawk")
    rules = _rule("keyword", op, text)
    assert _names(client, rules=rules) == names
    others = sorted({"a.MOV", "b.mp4", "c.mov"} - set(names))
    assert _names(client, rules=[{"mode": "none", "rules": rules}]) == others


@pytest.mark.parametrize("choice, names", [
    ({"dates": {"id": "2024", "op": "under"}}, ["a.MOV", "b.mp4"]),
    ({"dates": {"id": "2024-01-15,2024-02-02", "op": "days"}}, ["a.MOV", "b.mp4"]),
    ({"dates": {"id": "2024-02-01/", "op": "range"}}, ["b.mp4"]),
    ({"dates": {"id": "none", "op": "unassigned"}}, ["c.mov"]),
    ({"trips": {"id": json.dumps(["2024-01-14", "2024-01-16"]), "op": "exact"}}, ["a.MOV"]),
    ({"folders": {"id": 1, "op": "under"}}, ["a.MOV", "b.mp4"]),
    ({"folders": {"id": 1, "op": "exact"}}, ["a.MOV"]),
    ({"folders": {"id": [1], "op": "exact"}}, ["a.MOV"]),
    ({"folders": {"id": 1, "op": "under", "exclude": [2]}}, ["a.MOV"]),
    ({"folders": {"id": 2, "op": "under", "include": {"field": "photo_ids", "value": [1]}}}, ["b.mp4"]),
])
def test_sidebar_dates_trips_and_folders(library, choice, names):
    client, db = library
    assert db.folders.paths_by_id([1, 2]) == {1: "/photos/2024", 2: "/photos/2024/January"}
    assert _names(client, choices=choice) == names


def test_species_choices_follow_the_taxonomy(library):
    client, db = library
    ids = {clip["name"]: clip["id"] for clip in list_clips(db)}
    with db.transaction():
        add = "INSERT INTO taxa(name, common_name, rank, parent_id, inat_id) VALUES (?,?,?,?,?)"
        family = db.conn.execute(add, ("Pandionidae", "Ospreys", "family", None, 71)).lastrowid
        genus = db.conn.execute(add, ("Pandion", None, "genus", family, None)).lastrowid
        db.conn.execute(add, ("Pandion haliaetus", "Osprey", "species", genus, 73))
        _saw(db, ids["a.MOV"], "Osprey")
        _saw(db, ids["b.mp4"], "Cardinal")
        keyword = db.conn.execute("SELECT id FROM keywords WHERE name='Cardinal'").fetchone()[0]
        db.conn.execute("UPDATE keywords SET is_species=1, type='taxonomy' WHERE id=?", (keyword,))

    def species(op, value):
        return _names(client, choices={"species": {"id": value, "op": op}})

    assert species("under", "inat:71") == ["a.MOV"]
    assert species("under", f"taxon:{genus}") == ["a.MOV"]
    assert species("exact", "inat:71") == []
    assert species("exact", "inat:73") == ["a.MOV"]
    assert species("only", "inat:73") == ["a.MOV"]
    assert species("exact", f"keyword:{keyword}") == ["b.mp4"]
    assert species("unassigned", "none") == ["c.mov"]
    assert _names(client, rules=_rule("taxon", "in", ["inat:71"])) == ["a.MOV"]
    assert _names(client, rules=_rule("taxon", "not_in", ["inat:71"])) == ["b.mp4", "c.mov"]
    assert _names(client, rules=_rule("species", "in", ["osprey"])) == ["a.MOV"]
    assert _names(client, rules=_rule("species", "is not", "Osprey")) == ["b.mp4", "c.mov"]
    assert _names(client, rules=_rule("has_species", "is", 0)) == ["c.mov"]


@pytest.mark.parametrize("view, limit", [
    ({"choices": {"places": {"id": "none", "op": "unassigned"}}}, "the Place filter"),
    ({"choices": {"cameras": {"id": json.dumps(["Nikon", ""]), "op": "exact"}}}, "the Camera make filter"),
    ({"rules": _rule("sharpness", ">=", 5)}, "the Sharpness filter"),
    ({"rules": [{"mode": "any", "rules": _rule("rating", ">=", 1) + _rule("iso", ">", 100)}]}, "the ISO filter"),
    ({"rules": _rule("has_jpeg_companion", "is", 1)}, "a photo filter"),
])
def test_a_filter_for_photos_hides_clips_and_is_named(library, view, limit):
    assert _videos(library[0], **view) == {"clips": [], "total": 3, "hidden_by": limit}


def test_fixed_photo_sets_hide_clips(library):
    client, db = library
    owner = db.catalog_key
    with db.transaction():
        db.conn.execute("INSERT INTO library_origins VALUES (?, 'First set', '{}')", (owner,))
        db.conn.execute("INSERT INTO library_origin_members VALUES (?,1)", (owner,))
    assert _videos(client, source={"kind": "imported", "id": owner})["hidden_by"] == "this imported view"
    saved = client.post("/api/library/views", json={
        "action": "snapshot", "name": "Fixed", "catalog": db.library.catalog(),
        "view": {"version": 1, "source": {"kind": "library"}}}).get_json()
    found = client.post("/api/library/resolve", json={
        "saved_id": saved["id"], "tool": "browse", "videos": True}).get_json()
    assert found["videos"]["hidden_by"] == "this snapshot"


def test_a_library_without_clips_says_nothing_about_filters(app_and_db):
    client = app_and_db[0].test_client()
    found = _videos(client, rules=_rule("iso", ">", 100))
    assert found == {"clips": [], "total": 0, "hidden_by": None}
