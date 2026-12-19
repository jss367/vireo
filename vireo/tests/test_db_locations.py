"""Behavior pins for the locations domain of ``Database``.

The tests exercise place chains, photo locations, map/geo queries and the
reverse-geocode cache only through the public ``Database`` façade (plus a
few private helpers other domains call), so they hold whether the SQL lives
in ``db.py`` or in ``repositories/locations.py``. They pin commit
boundaries, error types and messages, return shapes, the order in which the
active workspace is resolved, chunking, and the façade calls
(``tag_photo``, ``queue_change``,
``build_query_from_rules``) that must stay
patchable on ``Database``.
"""

import ast
import contextlib
import inspect
import logging
import sqlite3
import textwrap

import pytest
from db import _SQLITE_PARAM_CHUNK_SIZE, KEYWORD_SOURCE_MANUAL, Database
from services import gps_locations, keyword_tagging, photo_ingest, photo_locations, workspace_folders

# -- helpers ------------------------------------------------------------------


def _reader(db):
    """A second connection: sees only what the façade has committed."""
    conn = sqlite3.connect(db._db_path)
    conn.row_factory = sqlite3.Row
    return contextlib.closing(conn)


def _photo(db, fid, name, lat=None, lng=None, timestamp=None):
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename=name, extension=".jpg",
        file_size=10, file_mtime=1.0, timestamp=timestamp,
    )
    if lat is not None or lng is not None:
        db.conn.execute(
            "UPDATE photos SET latitude = ?, longitude = ? WHERE id = ?",
            (lat, lng, pid),
        )
        db.conn.commit()
    return pid


def _kw(db, name, parent_id=None, kw_type="location", lat=None, lng=None,
        place_id=None):
    cur = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type, latitude, longitude, "
        "place_id) VALUES (?, ?, ?, ?, ?, ?)",
        (name, parent_id, kw_type, lat, lng, place_id),
    )
    db.conn.commit()
    return cur.lastrowid


def _link(db, pid, kid, source="manual"):
    db.conn.execute(
        "INSERT INTO photo_keywords (photo_id, keyword_id, source) "
        "VALUES (?, ?, ?)",
        (pid, kid, source),
    )
    db.conn.commit()


def _trace(db):
    statements = []
    db.conn.set_trace_callback(statements.append)
    return statements


def _selects(statements, needle):
    return [s for s in statements if needle in s]


@pytest.fixture
def fid(db):
    return workspace_folders.add_folder(db, "/photos", name="photos")


# -- location status ------------------------------------------------------------


def test_photo_location_statuses_empty_input_skips_query(db):
    statements = _trace(db)
    assert db.locations.get_photo_statuses([]) == {}
    assert statements == []


def test_cached_place_details_selects_newest_exact_place_without_workspace(db):
    db.locations.reverse_geocode_cache_put(1, 2, "park", '{"name":"Old"}')
    db.locations.reverse_geocode_cache_put(3, 4, "park", '{"name":"New"}')
    db.locations.reverse_geocode_cache_put(5, 6, "other", '{"name":"Other"}')
    # Make recency explicit rather than depending on clock resolution.
    db.conn.execute("UPDATE place_reverse_geocode_cache SET fetched_at=10 WHERE lat_grid=1")
    db.conn.execute("UPDATE place_reverse_geocode_cache SET fetched_at=20 WHERE lat_grid=3")
    assert db.locations.cached_place_details(["park", "park", "missing"]) == {"park": '{"name":"New"}'}
    statements = _trace(db)
    assert db.locations.cached_place_details([]) == {}
    assert statements == []


def test_photo_location_statuses_classify_each_source(db, fid):
    exif = _photo(db, fid, "exif.jpg", 1.0, 2.0)
    half = _photo(db, fid, "half.jpg", 1.0, None)
    assigned = _photo(db, fid, "assigned.jpg")
    bare = _photo(db, fid, "bare.jpg")
    coordless = _photo(db, fid, "coordless.jpg")
    placed = _kw(db, "Park", lat=5.0, lng=6.0)
    text_only = _kw(db, "Somewhere")
    _link(db, half, placed)
    _link(db, assigned, placed)
    _link(db, coordless, text_only)

    assert db.locations.get_photo_statuses(
        [exif, half, assigned, bare, coordless, 999_999]
    ) == {
        exif: "exif",
        half: "assigned",
        assigned: "assigned",
        bare: "none",
        coordless: "none",
    }


def test_photo_location_statuses_dedupes_and_chunks(db, fid):
    pid = _photo(db, fid, "a.jpg", 1.0, 2.0)
    ids = [pid, pid] + list(range(10_000, 10_000 + _SQLITE_PARAM_CHUNK_SIZE))
    statements = _trace(db)
    result = db.locations.get_photo_statuses(ids)
    assert result == {pid: "exif"}
    queries = _selects(statements, "AS location_status")
    assert len(queries) == 2


def test_append_location_status_filter_rejects_unknown_status():
    from repositories.photos import append_location_status_filter

    conditions = []
    append_location_status_filter(conditions, None)
    assert conditions == []
    with pytest.raises(ValueError, match="location_status must be"):
        append_location_status_filter(conditions, "gps")


# -- map queries ------------------------------------------------------------------


def test_geolocated_photos_shape_fallback_and_order(db, fid):
    late = _photo(db, fid, "late.jpg", 1.0, 2.0, timestamp="2024-06-01T00:00:00")
    early = _photo(db, fid, "early.jpg", timestamp="2024-01-01T00:00:00")
    undated = _photo(db, fid, "undated.jpg", 3.0, 4.0)
    _photo(db, fid, "nowhere.jpg")
    root = _kw(db, "Kenya", lat=0.5, lng=37.0)
    leaf = _kw(db, "Mara", parent_id=root, lat=-1.5, lng=35.1)
    _link(db, early, root)
    _link(db, early, leaf)

    rows = db.locations.get_geolocated_photos()
    assert [r["id"] for r in rows] == [early, late, undated]
    by_id = {r["id"]: dict(r) for r in rows}
    assert by_id[early]["coord_source"] == "keyword"
    assert by_id[early]["keyword_location_name"] == "Mara"
    assert (by_id[early]["latitude"], by_id[early]["longitude"]) == (-1.5, 35.1)
    assert by_id[late]["coord_source"] == "exif"
    assert by_id[late]["keyword_location_name"] is None
    assert set(by_id[late]) == {
        "id", "latitude", "longitude", "coord_source", "review_source",
        "keyword_location_name", "thumb_path", "filename", "timestamp",
        "rating", "folder_id", "species",
    }


def test_geolocated_photos_resolves_workspace_before_folder_subtree(
    db, fid, monkeypatch,
):
    import repositories.locations as locations_module

    calls = []
    monkeypatch.setattr(
        locations_module, "folder_subtree_ids", lambda _c, _ws, f: calls.append(f) or [f],
    )
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError, match="No active workspace"):
        db.locations.get_geolocated_photos(folder_id=fid)
    assert calls == []


def test_geolocated_photos_route_folder_and_rules_through_facade(
    db, fid, monkeypatch,
):
    child = workspace_folders.add_folder(db, "/photos/sub", name="sub", parent_id=fid)
    in_child = _photo(db, child, "child.jpg", 1.0, 2.0)
    _photo(db, fid, "top.jpg", 1.0, 2.0)

    import repositories.locations as locations_module

    subtree_calls = []
    real_subtree = locations_module.folder_subtree_ids

    def subtree(conn, workspace_id, folder_id):
        subtree_calls.append(folder_id)
        return real_subtree(conn, workspace_id, folder_id)

    from repositories.collections import CollectionRepository

    rules_calls = []
    real_rules = CollectionRepository.build_query_from_rules

    def rules(self, rule_tree, **kwargs):
        rules_calls.append(rule_tree)
        return real_rules(self, rule_tree, **kwargs)

    monkeypatch.setattr(locations_module, "folder_subtree_ids", subtree)
    monkeypatch.setattr(CollectionRepository, "build_query_from_rules", rules)
    rule_tree = [{"field": "rating", "op": ">=", "value": 0}]
    rows = db.locations.get_geolocated_photos(folder_id=child, rules=rule_tree)
    assert [r["id"] for r in rows] == [in_child]
    assert subtree_calls == [child]
    assert rules_calls == [rule_tree]


def test_plottable_photo_ids_folder_subtree_and_keyword_coords(db, fid):
    child = workspace_folders.add_folder(db, "/photos/sub", name="sub", parent_id=fid)
    other = workspace_folders.add_folder(db, "/other", name="other")
    exif = _photo(db, child, "exif.jpg", 1.0, 2.0)
    by_kw = _photo(db, fid, "kw.jpg")
    _photo(db, fid, "none.jpg")
    elsewhere = _photo(db, other, "elsewhere.jpg", 1.0, 2.0)
    _link(db, by_kw, _kw(db, "Park", lat=1.0, lng=1.0))

    assert sorted(db.locations.get_plottable_photo_ids()) == sorted([exif, by_kw, elsewhere])
    assert sorted(db.locations.get_plottable_photo_ids(folder_id=fid)) == sorted([exif, by_kw])
    assert db.locations.get_plottable_photo_ids(folder_id=child) == [exif]


def test_plottable_photo_ids_resolves_workspace_before_subtree(db, fid, monkeypatch):
    import repositories.locations as locations_module

    calls = []
    monkeypatch.setattr(
        locations_module, "folder_subtree_ids", lambda _c, _ws, f: calls.append(f) or [f],
    )
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError, match="No active workspace"):
        db.locations.get_plottable_photo_ids(folder_id=fid)
    assert calls == []


def test_count_photos_without_coordinates_skips_missing_folders(db, fid):
    gone = workspace_folders.add_folder(db, "/gone", name="gone")
    _photo(db, fid, "exif.jpg", 1.0, 2.0)
    half = _photo(db, fid, "half.jpg", None, 2.0)
    _photo(db, fid, "bare.jpg")
    _photo(db, gone, "gone.jpg")
    _link(db, half, _kw(db, "Placed", lat=1.0, lng=1.0))
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (gone,))
    db.conn.commit()

    assert db.locations.count_photos_without_coordinates() == 1
    assert db.locations.count_photos_without_coordinates() == 1
    db.set_active_workspace(db.create_workspace("Empty"))
    assert db.locations.count_photos_without_coordinates() == 0


def test_count_photos_with_location_is_distinct_and_workspace_scoped(db, fid):
    pid = _photo(db, fid, "a.jpg")
    _photo(db, fid, "b.jpg")
    root = _kw(db, "Kenya")
    _link(db, pid, root)
    _link(db, pid, _kw(db, "Mara", parent_id=root))
    _link(db, pid, _kw(db, "Bird", kw_type="general"))
    assert db.locations.count_photos_with_location() == 1
    db.set_active_workspace(db.create_workspace("Other"))
    assert db.locations.count_photos_with_location() == 0
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError):
        db.locations.count_photos_with_location()


# -- assigned / effective locations ---------------------------------------------


def test_assigned_photo_location_picks_deepest_then_newest(db, fid):
    pid = _photo(db, fid, "a.jpg", 9.0, 9.0)
    root = _kw(db, "Kenya", lat=0.5, lng=37.0, place_id="root-place")
    older = _kw(db, "Mara", parent_id=root, lat=-1.0, lng=35.0, place_id="p-old")
    newer = _kw(db, "Serengeti", parent_id=root, lat=-2.0, lng=34.0)
    _kw(db, "Empty", parent_id=root)  # coordless: never chosen
    for kid in (root, older, newer):
        _link(db, pid, kid)

    assert photo_locations.get_assigned_photo_location(db, pid) == {
        "photo_id": pid,
        "latitude": -2.0,
        "longitude": 34.0,
        "source": "keyword",
        "keyword_location_name": "Serengeti",
        "place_id": None,
    }


def test_assigned_photo_location_none_without_coords(db, fid):
    pid = _photo(db, fid, "a.jpg", 1.0, 2.0)
    _link(db, pid, _kw(db, "Text only"))
    assert photo_locations.get_assigned_photo_location(db, pid) is None
    assert photo_locations.get_assigned_photo_location(db, 999_999, verify_workspace=False) is None


def test_assigned_photo_location_workspace_guards(db, fid, monkeypatch):
    pid = _photo(db, fid, "a.jpg")
    _link(db, pid, _kw(db, "Park", lat=1.0, lng=2.0, place_id="pl"))
    other = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(other)
    with pytest.raises(ValueError, match="does not belong to the active workspace"):
        photo_locations.get_assigned_photo_location(db, pid)
    with pytest.raises(ValueError, match="does not belong to the active workspace"):
        photo_locations.get_assigned_photo_location(db, pid, allow_sync_only=True)

    db.conn.execute(
        "INSERT INTO workspace_sync_only_photos (workspace_id, photo_id) "
        "VALUES (?, ?)",
        (other, pid),
    )
    db.conn.commit()
    with pytest.raises(ValueError):
        photo_locations.get_assigned_photo_location(db, pid)
    assert photo_locations.get_assigned_photo_location(db, pid, allow_sync_only=True)["place_id"] == "pl"

    # verify_workspace=False never consults the active workspace.
    db.set_active_workspace(None)
    assert photo_locations.get_assigned_photo_location(db, pid, verify_workspace=False)["latitude"] == 1.0


def test_effective_photo_locations_empty_input_needs_no_workspace(db):
    db.set_active_workspace(None)
    statements = _trace(db)
    assert db.locations.get_effective([]) == {}
    assert statements == []


def test_effective_photo_locations_shapes_and_omissions(db, fid):
    exif = _photo(db, fid, "exif.jpg", 1.0, 2.0)
    half = _photo(db, fid, "half.jpg", 1.0, None)
    bare = _photo(db, fid, "bare.jpg")
    _link(db, half, _kw(db, "Park", lat=5.0, lng=6.0, place_id="pp"))
    _link(db, exif, _kw(db, "Ignored", lat=7.0, lng=8.0))

    result = db.locations.get_effective([exif, half, bare, exif])
    assert result == {
        exif: {
            "photo_id": exif, "latitude": 1.0, "longitude": 2.0,
            "source": "exif", "keyword_location_name": None, "place_id": None,
        },
        half: {
            "photo_id": half, "latitude": 5.0, "longitude": 6.0,
            "source": "keyword", "keyword_location_name": "Park",
            "place_id": "pp",
        },
    }
    assert photo_locations.get_effective_photo_location(db, bare) is None
    assert photo_locations.get_effective_photo_location(db, half)["source"] == "keyword"


def test_effective_photo_locations_reports_first_missing_photo(db, fid):
    inside = _photo(db, fid, "in.jpg", 1.0, 2.0)
    with pytest.raises(
        ValueError, match="Photo 424242 does not belong to the active workspace",
    ):
        db.locations.get_effective([inside, 424242, 525252])


def test_effective_photo_locations_unverified_skips_workspace(db, fid):
    pid = _photo(db, fid, "a.jpg", 1.0, 2.0)
    db.set_active_workspace(None)
    result = db.locations.get_effective([pid, 999], verify_workspace=False)
    assert list(result) == [pid]


def test_effective_photo_locations_chunks_and_resolves_workspace_per_chunk(
    db, fid, monkeypatch,
):
    pid = _photo(db, fid, "a.jpg", 1.0, 2.0)
    ids = [pid] + list(range(50_000, 50_000 + _SQLITE_PARAM_CHUNK_SIZE))
    calls = []
    real_ws = db._ws_id
    monkeypatch.setattr(db, "_ws_id", lambda: calls.append(1) or real_ws())
    statements = _trace(db)
    result = db.locations.get_effective(ids, verify_workspace=False)
    assert list(result) == [pid]
    assert len(_selects(statements, "ranked_locations")) == 2
    assert calls == []
    with pytest.raises(ValueError, match="Photo 50000 does not belong"):
        db.locations.get_effective(ids)
    assert len(calls) == 2


@pytest.fixture
def every_position_source(db, fid):
    """Photos covering each way ``get_effective`` finds, or fails to find, a position."""
    country = _kw(db, "Country", lat=10.0, lng=20.0)
    county = _kw(db, "County", parent_id=country, lat=11.0, lng=21.0)
    park = _kw(db, "Park", parent_id=county, lat=12.0, lng=22.0)
    island = _kw(db, "Island", lat=13.0, lng=23.0)  # top level, and the highest id of the four
    name_only = _kw(db, "Somewhere", parent_id=park)
    half_place = _kw(db, "Half", parent_id=park, lat=14.0)
    bird = _kw(db, "Bird", kw_type="taxonomy", lat=15.0, lng=25.0)
    photos = {
        "exif": _photo(db, fid, "exif.jpg", 1.0, 2.0),
        "exif_with_keyword": _photo(db, fid, "exif-kw.jpg", 1.5, 2.5),
        "reviewed_over_exif": _photo(db, fid, "reviewed.jpg", 3.0, 4.0),
        "reviewed_only": _photo(db, fid, "reviewed-only.jpg"),
        "reviewed_over_half": _photo(db, fid, "reviewed-half.jpg", None, 4.0),
        "half_latitude": _photo(db, fid, "half-lat.jpg", 5.0, None),
        "half_longitude": _photo(db, fid, "half-lng.jpg", None, 6.0),
        "half_with_keyword": _photo(db, fid, "half-kw.jpg", 7.0, None),
        "keyword_only": _photo(db, fid, "kw.jpg"),
        "child_before_top_level": _photo(db, fid, "child.jpg"),
        "newest_child": _photo(db, fid, "newest.jpg"),
        "newest_top_level": _photo(db, fid, "tops.jpg"),
        "unusable_keywords": _photo(db, fid, "unusable.jpg"),
        "nothing": _photo(db, fid, "nothing.jpg"),
        "zero": _photo(db, fid, "zero.jpg", 0.0, 0.0),
    }
    links = {
        "exif_with_keyword": [park],
        "half_with_keyword": [park],
        "keyword_only": [country],
        "child_before_top_level": [county, island],  # the child wins though the island is newer
        "newest_child": [county, park, name_only],
        "newest_top_level": [country, island],
        "unusable_keywords": [name_only, half_place, bird],
        "reviewed_over_half": [park],
    }
    for name, keywords in links.items():
        for keyword in keywords:
            _link(db, photos[name], keyword)
    for name, position in (
        ("reviewed_over_exif", (30.0, 40.0)), ("reviewed_only", (31.0, 41.0)),
        ("reviewed_over_half", (32.0, 42.0)),
    ):
        db.conn.execute(
            "INSERT INTO reviewed_gps (photo_id, latitude, longitude, evidence) VALUES (?, ?, ?, 'test')",
            (photos[name], *position),
        )
    db.conn.commit()
    return photos


def test_effective_coordinates_are_get_effectives_for_every_source(db, every_position_source):
    photos = every_position_source
    ids = [*photos.values(), 424242, photos["exif"]]

    coordinates = db.locations.effective_coordinates(ids)

    effective = db.locations.get_effective(ids, verify_workspace=False)
    assert coordinates == {
        photo_id: (row["latitude"], row["longitude"]) for photo_id, row in effective.items()
    }
    by_name = {name: coordinates.get(photo_id) for name, photo_id in photos.items()}
    assert by_name == {
        "exif": (1.0, 2.0), "exif_with_keyword": (1.5, 2.5), "zero": (0.0, 0.0),
        "reviewed_over_exif": (30.0, 40.0), "reviewed_only": (31.0, 41.0),
        "reviewed_over_half": (32.0, 42.0),
        "half_latitude": None, "half_longitude": None, "half_with_keyword": (12.0, 22.0),
        "keyword_only": (10.0, 20.0), "child_before_top_level": (11.0, 21.0),
        "newest_child": (12.0, 22.0), "newest_top_level": (13.0, 23.0),
        "unusable_keywords": None, "nothing": None,
    }
    assert {row["source"] for row in effective.values()} == {"exif", "reviewed_gps", "keyword"}


def test_effective_coordinates_take_two_statements_and_no_workspace(db, every_position_source):
    ids = list(every_position_source.values()) + list(range(50_000, 50_000 + 2 * _SQLITE_PARAM_CHUNK_SIZE))
    expected = db.locations.effective_coordinates(ids)
    db.set_active_workspace(None)
    statements = _trace(db)
    assert db.locations.effective_coordinates(iter(ids)) == expected
    assert len(statements) == 2
    assert "CROSS JOIN keywords" in statements[1]  # photo_keywords first, whatever the planner knows
    statements.clear()
    located = [every_position_source["exif"], every_position_source["reviewed_only"]]
    assert set(db.locations.effective_coordinates(located)) == set(located)
    assert len(statements) == 1  # every photo had its own pair: no keyword read
    statements.clear()
    assert db.locations.effective_coordinates([]) == {}
    assert statements == []


# -- exported location leaves and paths -------------------------------------------


def test_photo_location_keyword_ids_prefers_coordinates_then_depth(db, fid):
    a = _photo(db, fid, "a.jpg")
    b = _photo(db, fid, "b.jpg")
    root = _kw(db, "USA")
    coord_root = _kw(db, "Canada", lat=1.0, lng=1.0)
    child = _kw(db, "Texas", parent_id=root)
    _link(db, a, root)
    _link(db, a, child)
    _link(db, b, child)
    _link(db, b, coord_root)
    _link(db, b, _kw(db, "Bird", kw_type="general"))

    assert photo_locations.get_photo_location_keyword_ids(db, [a, b, a, 999]) == {
        a: child, b: coord_root,
    }
    assert photo_locations.get_photo_location_keyword_ids(db, []) == {}


def test_photo_location_leaves_chunk_and_dedupe(db, fid):
    pid = _photo(db, fid, "a.jpg")
    kid = _kw(db, "Park")
    _link(db, pid, kid)
    ids = [pid, pid] + list(range(70_000, 70_000 + _SQLITE_PARAM_CHUNK_SIZE))
    statements = _trace(db)
    leaves = db.locations.get_photo_leaves(ids)
    assert list(leaves) == [pid]
    assert tuple(leaves[pid]) == (pid, kid, "Park", None, None, None, None)
    assert len(_selects(statements, "ROW_NUMBER()")) == 2


def test_photo_location_paths_walk_share_and_stop(db, fid):
    a = _photo(db, fid, "a.jpg")
    b = _photo(db, fid, "b.jpg")
    c = _photo(db, fid, "c.jpg")
    general = _kw(db, "Travel", kw_type="general")
    country = _kw(db, "Kenya", parent_id=general)
    park = _kw(db, "Mara", parent_id=country)
    _link(db, a, park)
    _link(db, b, park)
    _photo(db, fid, "d.jpg")

    # A corrupt cycle must terminate rather than loop forever.
    x = _kw(db, "X")
    y = _kw(db, "Y", parent_id=x)
    db.conn.execute("UPDATE keywords SET parent_id = ? WHERE id = ?", (y, x))
    db.conn.commit()
    _link(db, c, y)

    statements = _trace(db)
    paths = photo_locations.get_photo_location_paths(db, [a, b, c])
    assert paths == {a: ["Kenya", "Mara"], b: ["Kenya", "Mara"], c: ["X", "Y"]}
    # One parent lookup per ancestor step, shared across photos in the batch.
    walks = _selects(statements, "SELECT name, parent_id, type FROM keywords")
    assert len(walks) == 3
    assert photo_locations.get_photo_location_paths(db, []) == {}


def test_has_pending_location_change_reads_across_workspaces(db, fid):
    pid = _photo(db, fid, "a.jpg")
    assert db.locations.has_pending_change(pid) is False
    db.pending_changes.queue(pid, "rating", "3")
    db.commit()
    assert db.locations.has_pending_change(pid) is False
    db.pending_changes.queue(pid, "location", "effective")
    db.commit()
    db.set_active_workspace(db.create_workspace("Other"))
    assert db.locations.has_pending_change(pid) is True
    db.set_active_workspace(None)
    assert db.locations.has_pending_change(pid) is True


# -- sync backfill ------------------------------------------------------------------


def test_queue_location_changes_backfill_commits_and_is_idempotent(db, fid):
    a = _photo(db, fid, "a.jpg")
    b = _photo(db, fid, "b.jpg")
    _photo(db, fid, "c.jpg")
    kid = _kw(db, "Park")
    _link(db, a, kid)
    _link(db, b, kid)
    db.pending_changes.queue(a, "location", "effective")
    db.commit()

    assert photo_locations.queue_location_changes_for_tagged_photos(db) == {
        "photos": 2, "queued": 1, "already_queued": 1,
    }
    assert not db.conn.in_transaction
    with _reader(db) as other:
        rows = other.execute(
            "SELECT photo_id, value, workspace_id FROM pending_changes "
            "WHERE change_type = 'location' ORDER BY photo_id"
        ).fetchall()
    assert [tuple(r) for r in rows] == [
        (a, "effective", db._ws_id()), (b, "effective", db._ws_id()),
    ]
    assert photo_locations.queue_location_changes_for_tagged_photos(db)["queued"] == 0


def test_queue_location_changes_route_through_facade_queue_change(
    db, fid, monkeypatch, caplog,
):
    a = _photo(db, fid, "a.jpg")
    b = _photo(db, fid, "b.jpg")
    kid = _kw(db, "Park")
    _link(db, b, kid)
    _link(db, a, kid)
    calls = []

    def recorder(photo_id, change_type, value, workspace_id=None):
        calls.append((photo_id, change_type, value, workspace_id))
        return photo_id == a

    from repositories.sync import SyncRepository

    monkeypatch.setattr(SyncRepository, "queue", lambda _repo, *a, **k: recorder(*a, **k))
    with caplog.at_level(logging.INFO, logger="services.photo_locations"):
        result = photo_locations.queue_location_changes_for_tagged_photos(db)
    ws = db._ws_id()
    assert calls == [
        (a, "location", "effective", ws),
        (b, "location", "effective", ws),
    ]
    assert result == {"photos": 2, "queued": 1, "already_queued": 1}
    assert "Queued 1 location change(s) for 2 located photo(s)" in caplog.text


def test_queue_location_changes_failure_leaves_no_partial_batch(db, fid, monkeypatch):
    """The backfill is one unit of work. A failure on a later photo used to
    leave the earlier queue rows uncommitted on the connection, where the
    next unrelated commit (the settings route swallows the error) would
    publish half a batch."""
    a = _photo(db, fid, "a.jpg")
    b = _photo(db, fid, "b.jpg")
    kid = _kw(db, "Park")
    _link(db, a, kid)
    _link(db, b, kid)
    db.commit()
    from repositories.sync import SyncRepository

    real = SyncRepository.queue

    def fail_on_b(repo, photo_id, *args, **kwargs):
        if photo_id == b:
            raise sqlite3.OperationalError("disk I/O error")
        return real(repo, photo_id, *args, **kwargs)

    monkeypatch.setattr(SyncRepository, "queue", fail_on_b)
    with pytest.raises(sqlite3.OperationalError):
        photo_locations.queue_location_changes_for_tagged_photos(db)
    assert not db.conn.in_transaction
    assert db.conn.execute(
        "SELECT COUNT(*) FROM pending_changes WHERE change_type = 'location'"
    ).fetchone()[0] == 0


def test_queue_location_changes_requires_workspace(db):
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError):
        photo_locations.queue_location_changes_for_tagged_photos(db)


# -- set / clear photo location -----------------------------------------------------


def test_set_photo_location_validates_keyword(db, fid):
    pid = _photo(db, fid, "a.jpg")
    with pytest.raises(ValueError, match="keyword id 424242 does not exist"):
        db.set_photo_location(pid, 424242)
    general = _kw(db, "Bird", kw_type="general")
    with pytest.raises(ValueError, match=r"has type='general', not 'location'"):
        db.set_photo_location(pid, general)


def test_set_photo_location_replaces_with_the_callers_unit(db, fid):
    pid = _photo(db, fid, "a.jpg")
    old = _kw(db, "Old")
    new = _kw(db, "New")
    bird = _kw(db, "Bird", kw_type="general")
    _link(db, pid, old, source=None)
    _link(db, pid, bird, source=None)

    db.set_photo_location(pid, new)
    # The caller's unit of work owns the commit.
    assert db.conn.in_transaction
    db.commit()
    with _reader(db) as other:
        rows = other.execute(
            "SELECT keyword_id, source FROM photo_keywords WHERE photo_id = ? "
            "ORDER BY keyword_id",
            (pid,),
        ).fetchall()
    assert [tuple(r) for r in rows] == [(new, "manual"), (bird, None)]


def test_set_photo_location_tags_through_facade_in_one_transaction(
    db, fid, monkeypatch,
):
    pid = _photo(db, fid, "a.jpg")
    old = _kw(db, "Old")
    new = _kw(db, "New")
    _link(db, pid, old)
    calls = []

    def boom(photo_id, keyword_id, source=None, **kwargs):
        calls.append((photo_id, keyword_id, source))
        assert db.conn.in_transaction
        raise RuntimeError("tag failed")

    from repositories.keyword_provenance import KeywordProvenanceRepository

    monkeypatch.setattr(KeywordProvenanceRepository, "tag",
                        lambda _repo, *a, **k: boom(*a, **k))
    with pytest.raises(RuntimeError, match="tag failed"), db.transaction():
        db.set_photo_location(pid, new)
    assert calls == [(pid, new, KEYWORD_SOURCE_MANUAL)]
    # The DELETE rolled back with the failed tag, in the caller's unit.
    rows = db.conn.execute(
        "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?", (pid,),
    ).fetchall()
    assert [r[0] for r in rows] == [old]
    assert not db.conn.in_transaction


def test_clear_photo_location_keeps_other_keywords(db, fid):
    pid = _photo(db, fid, "a.jpg")
    loc = _kw(db, "Park")
    bird = _kw(db, "Bird", kw_type="general")
    _link(db, pid, loc)
    _link(db, pid, bird)
    with db.transaction():
        db.locations.clear_photo(pid)
    assert not db.conn.in_transaction
    with _reader(db) as other:
        rows = other.execute(
            "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?", (pid,),
        ).fetchall()
        assert [r[0] for r in rows] == [bird]
        assert other.execute(
            "SELECT 1 FROM keywords WHERE id = ?", (loc,),
        ).fetchone() is not None


# -- place chains ---------------------------------------------------------------------


def test_upsert_place_chain_requires_place_id(db):
    with pytest.raises(ValueError, match=r"requires details\['place_id'\]"):
        db.upsert_place_chain({"name": "Nowhere"})


def test_upsert_place_chain_leaves_commit_to_caller_and_excludes_existing_leaf(db):
    first = db.upsert_place_chain({
        "place_id": "pl-1", "name": "Nairobi", "lat": -1.3, "lng": 36.8,
        "address_components": [
            {"long_name": "Kenya", "types": ["country"]},
        ],
    })
    assert db.conn.in_transaction
    db.commit()
    with _reader(db) as other:
        row = other.execute(
            "SELECT k.name, k.place_id, parent.name AS parent "
            "FROM keywords k JOIN keywords parent ON parent.id = k.parent_id "
            "WHERE k.id = ?",
            (first,),
        ).fetchone()
    assert tuple(row) == ("Nairobi", "pl-1", "Kenya")

    # Renamed on Google's side: an address component now carries the leaf's
    # stored name, but the existing leaf must not become its own parent.
    db.conn.execute(
        "UPDATE keywords SET name = 'Kenya', parent_id = NULL WHERE id = ?",
        (first,),
    )
    db.conn.commit()
    statements = _trace(db)
    again = db.upsert_place_chain({
        "place_id": "pl-1", "name": "Nairobi", "lat": -1.3, "lng": 36.8,
        "address_components": [{"long_name": "Kenya", "types": ["country"]}],
    })
    assert again == first
    statements = [s.strip() for s in statements]
    assert statements[0] == "SELECT id FROM keywords WHERE place_id = 'pl-1'"
    assert "COMMIT" not in statements
    parent = db.conn.execute(
        "SELECT parent_id FROM keywords WHERE id = ?", (first,),
    ).fetchone()[0]
    assert parent != first


def test_upsert_place_chain_rolls_back_on_failure(db, monkeypatch):
    real = db.keyword_provenance.upsert_one_keyword
    calls = []

    def fail_on_leaf(**kwargs):
        calls.append(kwargs["name"])
        if kwargs.get("place_id"):
            raise RuntimeError("leaf failed")
        return real(**kwargs)

    from repositories.keyword_provenance import KeywordProvenanceRepository

    monkeypatch.setattr(
        KeywordProvenanceRepository, "upsert_one_keyword",
        lambda _repo, **kwargs: fail_on_leaf(**kwargs),
    )
    with pytest.raises(RuntimeError, match="leaf failed"), db.transaction():
        db.upsert_place_chain({
            "place_id": "pl-2", "name": "Mara",
            "address_components": [{"long_name": "Kenya", "types": ["country"]}],
        })
    assert calls == ["Kenya", "Mara"]
    assert not db.conn.in_transaction
    assert db.conn.execute(
        "SELECT COUNT(*) FROM keywords WHERE name = 'Kenya'"
    ).fetchone()[0] == 0


def test_location_parent_components_skip_noise(db):
    from repositories.keyword_provenance import location_component_rank, location_parent_components

    parents = location_parent_components(
        [
            "not-a-dict",
            {"long_name": "  ", "types": ["country"]},
            {"long_name": "94107", "types": ["postal_code"]},
            {"long_name": "California", "types": ["administrative_area_level_1"]},
            {"long_name": "USA", "types": ["country"]},
            {"name": "usa", "types": ["country"]},
            {"long_name": "Weird", "types": "country"},
        ],
    )
    assert parents == [{"name": "USA"}, {"name": "California"}]
    assert location_component_rank("nope") is None


def test_get_or_create_text_location_rejects_none_and_commits_with_the_callers_unit(db):
    with pytest.raises(ValueError, match="must not be empty"):
        db.get_or_create_text_location(None)
    with db.transaction():
        kid = db.get_or_create_text_location("  Back garden ")
    assert not db.conn.in_transaction
    with _reader(db) as other:
        row = other.execute(
            "SELECT name, type, parent_id FROM keywords WHERE id = ?", (kid,),
        ).fetchone()
    assert tuple(row) == ("Back garden", "location", None)
    assert db.get_or_create_text_location("Back garden") == kid


def test_get_keyword_place_row_reads_place_fields_of_any_type(db):
    root = _kw(db, "France")
    leaf = _kw(db, "Paris", parent_id=root, lat=48.8, lng=2.3, place_id="pid-paris")
    general = _kw(db, "Bird", kw_type="general")
    assert tuple(db.locations.keyword_place_row(leaf)) == (
        leaf, "Paris", "pid-paris", 48.8, 2.3, root, "location",
    )
    assert tuple(db.locations.keyword_place_row(root)) == (root, "France", None, None, None, None, "location")
    assert db.locations.keyword_place_row(general)["name"] == "Bird"
    assert db.locations.keyword_place_row(987_654) is None


def test_get_photo_location_leaf_reads_a_linked_location_keyword(db, fid):
    located = _photo(db, fid, "located.jpg")
    general_only = _photo(db, fid, "general.jpg")
    bare = _photo(db, fid, "bare.jpg")
    root = _kw(db, "France")
    leaf = _kw(db, "Paris", parent_id=root, lat=48.8, lng=2.3, place_id="pid-paris")
    _link(db, located, leaf)
    _link(db, located, _kw(db, "Bird", kw_type="general"))
    _link(db, general_only, _kw(db, "Heron", kw_type="general"))
    assert tuple(db.locations.photo_location_leaf(located)) == (
        leaf, "Paris", "pid-paris", 48.8, 2.3, root, "location",
    )
    assert db.locations.photo_location_leaf(general_only) is None
    assert db.locations.photo_location_leaf(bare) is None


def test_get_located_keywords_in_workspace_counts_visible_photos(db, fid):
    p1 = _photo(db, fid, "a.jpg")
    p2 = _photo(db, fid, "b.jpg")
    hidden_folder = workspace_folders.add_folder(db, "/hidden", name="hidden")
    workspace_folders.remove_workspace_folder(db, db.active_workspace_id, hidden_folder)
    hidden = _photo(db, hidden_folder, "c.jpg")
    park = _kw(db, "Park", lat=1.0, lng=2.0, place_id="pid-park")
    half = _kw(db, "Pond", lat=1.0)
    text_only = _kw(db, "Somewhere")
    unused = _kw(db, "Marsh", lat=3.0, lng=4.0)
    general = _kw(db, "Bird", kw_type="general", lat=5.0, lng=6.0)
    for pid in (p1, p2, hidden):
        _link(db, pid, park)
    _link(db, p1, half)
    _link(db, p1, text_only)
    _link(db, p1, general)
    rows = db.locations.located_keywords_in_workspace()
    assert [tuple(r) for r in rows] == [(park, "Park", "pid-park", 1.0, 2.0, None, 2)]
    assert unused not in {r["id"] for r in rows}
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError, match="No active workspace set"):
        db.locations.located_keywords_in_workspace()


def test_location_gps_reviews_save_replace_and_delete_leave_commit_to_caller(db, fid):
    p1 = _photo(db, fid, "a.jpg")
    p2 = _photo(db, fid, "b.jpg")
    db.locations.save_gps_reviews([(p1, "f1"), (p2, "f2")])
    assert db.conn.in_transaction
    with _reader(db) as other:
        assert other.execute("SELECT COUNT(*) FROM location_gps_reviews").fetchone()[0] == 0
    db.conn.commit()
    db.locations.save_gps_reviews([(p1, "f1-new")])
    db.locations.delete_gps_review(p2)
    assert db.conn.in_transaction
    db.conn.commit()
    with _reader(db) as other:
        rows = other.execute(
            "SELECT photo_id, fingerprint FROM location_gps_reviews"
        ).fetchall()
    assert [tuple(r) for r in rows] == [(p1, "f1-new")]


def test_fill_missing_location_coordinates_keeps_an_established_point(db):
    empty = _kw(db, "Back garden")
    half = _kw(db, "Pond", lat=1.5)
    placed = _kw(db, "Marsh", lat=10.0, lng=20.0)
    for kid in (empty, half, placed):
        with db.transaction():
            db.locations.fill_missing_coordinates(kid, 3.0, 4.0)
        assert not db.conn.in_transaction
    with _reader(db) as other:
        rows = {
            row["id"]: (row["latitude"], row["longitude"])
            for row in other.execute("SELECT id, latitude, longitude FROM keywords")
        }
    assert rows[empty] == (3.0, 4.0)
    assert rows[half] == (1.5, 4.0)
    assert rows[placed] == (10.0, 20.0)


def test_get_or_create_text_location_matches_case_insensitively(db):
    # ``add_keyword`` dedupes location names case-insensitively; the text
    # path must agree, or one place splits into two keyword rows.
    kid = db.get_or_create_text_location("Paris")
    assert db.get_or_create_text_location("paris") == kid
    assert db.keywords.add("PARIS", kw_type="location") == kid
    assert db.conn.execute(
        "SELECT COUNT(*) FROM keywords WHERE name = 'Paris' COLLATE NOCASE"
    ).fetchone()[0] == 1


def test_get_or_create_text_location_prefers_exact_spelling(db):
    # Legacy catalogs can already hold both spellings; the exact one wins.
    upper = db.conn.execute(
        "INSERT INTO keywords (name, type) VALUES ('Paris', 'location')"
    ).lastrowid
    lower = db.conn.execute(
        "INSERT INTO keywords (name, type) VALUES ('paris', 'location')"
    ).lastrowid
    db.conn.commit()
    assert db.get_or_create_text_location("paris") == lower
    assert db.get_or_create_text_location("Paris") == upper


# -- link_keyword_to_place (stays on Database: pinned provenance writer) ---------


def test_link_keyword_to_place_requires_place_id(db):
    kid = _kw(db, "Somewhere")
    with pytest.raises(ValueError, match=r"requires details\['place_id'\]"):
        db.keyword_provenance.link_keyword_to_place(kid, {"name": "x"})
        db.commit()


def test_link_keyword_to_place_disambiguates_under_a_parent(db):
    kid = _kw(db, "Old text")
    country = _kw(db, "Kenya")
    _kw(db, "Mara", parent_id=country)
    result = db.keyword_provenance.link_keyword_to_place(kid, {
        "place_id": "ChIJ-abcdefgh12345678", "name": "Mara",
        "address_components": [{"long_name": "Kenya", "types": ["country"]}],
    })
    db.commit()
    assert result == {"keyword_id": kid, "merged": False}
    row = db.conn.execute(
        "SELECT name, parent_id FROM keywords WHERE id = ?", (kid,),
    ).fetchone()
    assert tuple(row) == ("Mara (12345678)", country)


# -- legacy taxonomy repair -------------------------------------------------------------


def test_restore_misclassified_ancestor_does_not_commit(db):
    country = _kw(db, "USA")
    state = _kw(db, "California", parent_id=country, kw_type="taxonomy")
    db.conn.execute(
        "UPDATE keywords SET is_species = 1 WHERE id = ?", (state,),
    )
    db.conn.commit()
    pure = _kw(db, "Aves", kw_type="taxonomy")

    assert db.locations.restore_misclassified_ancestor(pure) is False
    assert db.locations.restore_misclassified_ancestor(state) is False
    assert db.locations.restore_misclassified_ancestor(state, allow_leaf=True) is True
    assert db.conn.in_transaction
    row = db.conn.execute(
        "SELECT type, is_species, taxon_id FROM keywords WHERE id = ?", (state,),
    ).fetchone()
    assert tuple(row) == ("location", 0, None)
    with _reader(db) as other:
        assert other.execute(
            "SELECT type FROM keywords WHERE id = ?", (state,),
        ).fetchone()[0] == "taxonomy"
    db.conn.rollback()


def test_repair_misclassified_ancestors_noop_leaves_no_transaction(db, caplog):
    _kw(db, "Aves", kw_type="taxonomy")
    with caplog.at_level(logging.INFO, logger="db"):
        assert db.repair_misclassified_location_ancestors() == 0
    assert not db.conn.in_transaction
    assert "repaired" not in caplog.text
    assert "merged" not in caplog.text


def test_repair_misclassified_ancestors_commits_with_the_callers_unit_and_logs(db, caplog):
    country = _kw(db, "USA")
    state = _kw(db, "California", parent_id=country, kw_type="taxonomy")
    county = _kw(db, "Marin", parent_id=state, kw_type="taxonomy")
    _kw(db, "Point Reyes", parent_id=county)

    with caplog.at_level(logging.INFO, logger="db"), db.transaction():
        assert db.repair_misclassified_location_ancestors() == 2
    assert not db.conn.in_transaction
    with _reader(db) as other:
        types = [
            r[0] for r in other.execute(
                "SELECT type FROM keywords WHERE id IN (?, ?) ORDER BY id",
                (state, county),
            ).fetchall()
        ]
    assert types == ["location", "location"]
    assert "repaired 2 misclassified location ancestor keyword(s)" in caplog.text


def test_repair_merges_coordless_duplicate_roots_through_facade(
    db, fid, monkeypatch, caplog,
):
    first = _kw(db, "Kenya")
    second = _kw(db, "Kenya")
    third = _kw(db, "Kenya")
    child = _kw(db, "Mara", parent_id=third)
    pid = _photo(db, fid, "a.jpg")
    _link(db, pid, second)

    from repositories.keyword_provenance import KeywordProvenanceRepository

    merges = []
    real_merge = KeywordProvenanceRepository.merge_keyword_into

    def recorder(repo, src, dst, *args, **kwargs):
        merges.append((src, dst))
        return real_merge(repo, src, dst, *args, **kwargs)

    monkeypatch.setattr(KeywordProvenanceRepository, "merge_keyword_into", recorder)
    with caplog.at_level(logging.INFO, logger="db"), db.transaction():
        assert db.repair_misclassified_location_ancestors() == 0
    assert merges == [(second, first), (third, first)]
    assert not db.conn.in_transaction
    assert "merged 2 duplicate location root keyword(s)" in caplog.text
    with _reader(db) as other:
        assert other.execute(
            "SELECT COUNT(*) FROM keywords WHERE name = 'Kenya'"
        ).fetchone()[0] == 1
        assert other.execute(
            "SELECT parent_id FROM keywords WHERE id = ?", (child,),
        ).fetchone()[0] == first


def test_repair_keeps_place_bearing_root_and_single_coordless_anchor(db):
    placed = _kw(db, "Turkey", place_id="pl-turkey", lat=39.0, lng=35.0)
    anchor = _kw(db, "Turkey")
    assert db.keyword_provenance.merge_duplicate_location_roots() == 0
    extra = _kw(db, "Turkey")
    assert db.keyword_provenance.merge_duplicate_location_roots() == 1
    ids = [
        r[0] for r in db.conn.execute(
            "SELECT id FROM keywords WHERE name = 'Turkey' ORDER BY id"
        ).fetchall()
    ]
    assert ids == [placed, anchor]
    assert extra not in ids
    db.conn.rollback()


# -- reverse-geocode cache ------------------------------------------------------------


def test_reverse_geocode_cache_put_commits_and_stamps_time(db, monkeypatch):
    import db as db_module

    monkeypatch.setattr(db_module.time, "time", lambda: 1_700_000_000.9)
    gps_locations.reverse_geocode_cache_put(db, 37.77449, -122.41939, "pl", '{"a": 1}')
    assert not db.conn.in_transaction
    with _reader(db) as other:
        row = other.execute(
            "SELECT lat_grid, lng_grid, place_id, response, fetched_at "
            "FROM place_reverse_geocode_cache"
        ).fetchone()
    assert tuple(row) == (37774, -122419, "pl", '{"a": 1}', 1_700_000_000)
    assert gps_locations.reverse_geocode_cache_get(db, 37.7745, -122.4185) is None
    assert gps_locations.reverse_geocode_cache_get(db, 37.7744, -122.4194) == {
        "place_id": "pl", "response": '{"a": 1}',
    }


def test_reverse_geocode_cache_put_upserts_negative_result(db):
    gps_locations.reverse_geocode_cache_put(db, 1.0, 2.0, "pl", "{}")
    gps_locations.reverse_geocode_cache_put(db, 1.0001, 2.0001, None, "[]")
    assert gps_locations.reverse_geocode_cache_get(db, 1.0, 2.0) == {
        "place_id": None, "response": "[]",
    }
    assert db.conn.execute(
        "SELECT COUNT(*) FROM place_reverse_geocode_cache"
    ).fetchone()[0] == 1
    assert gps_locations.reverse_geocode_grid(-0.0004, 0.0006) == (0, 1)


def test_get_first_linked_location_keywords_picks_lowest_rowid(db, fid):
    country = _kw(db, "Country")
    later = _kw(db, "Later", parent_id=country, lat=1.0, lng=2.0, place_id="pl")
    first = _kw(db, "First", parent_id=country)
    general = _kw(db, "Heron", kw_type="general")
    p0 = _photo(db, fid, "a.jpg")
    p1 = _photo(db, fid, "b.jpg")
    p2 = _photo(db, fid, "c.jpg")
    # Link order, not keyword id or coordinates, decides the "first" leaf.
    keyword_tagging.tag_photo(db, p0, general)
    keyword_tagging.tag_photo(db, p0, first)
    keyword_tagging.tag_photo(db, p0, later)
    keyword_tagging.tag_photo(db, p1, later)
    keyword_tagging.tag_photo(db, p2, general)
    db.commit()
    leaves = db.locations.get_first_linked_leaves([p0, p1, p2])
    assert set(leaves) == {p0, p1}
    assert leaves[p0]["id"] == first
    assert tuple(leaves[p1]) == (p1, later, "Later", "pl", 1.0, 2.0, country)
    assert db.locations.get_first_linked_leaves([]) == {}


def test_get_first_linked_location_keywords_chunks_by_400(db, fid):
    place = _kw(db, "Pond")
    pid = _photo(db, fid, "a.jpg")
    keyword_tagging.tag_photo(db, pid, place)
    db.commit()
    statements = _trace(db)
    leaves = db.locations.get_first_linked_leaves(list(range(100_000, 100_400)) + [pid])
    db.conn.set_trace_callback(None)
    assert list(leaves) == [pid]
    assert len(_selects(statements, "ORDER BY pk.rowid")) == 2


# -- GPS discrepancy read --------------------------------------------------------


def test_gps_discrepancy_rows_pick_the_sync_leaf_and_review(db, fid):
    early = _photo(db, fid, "early.jpg", 1.0, 2.0, timestamp="2026-01-01T00:00:00")
    late = _photo(db, fid, "late.jpg", 3.0, 4.0, timestamp="2026-02-01T00:00:00")
    unplaced = _photo(db, fid, "none.jpg", 5.0, 6.0)
    root = _kw(db, "Kenya", lat=0.5, lng=37.0)
    leaf = _kw(db, "Mara", parent_id=root, lat=-1.0, lng=35.0)
    _kw(db, "Coordless", parent_id=root)
    for kid in (root, leaf):
        _link(db, late, kid)
    _link(db, early, root)
    _link(db, unplaced, _kw(db, "Generic", kw_type="general", lat=1.0, lng=1.0))
    db.conn.execute(
        "INSERT INTO location_gps_reviews (photo_id, fingerprint) VALUES (?, 'fp')", (late,),
    )
    db.conn.commit()

    rows = db.locations.gps_discrepancy_rows([late, early, unplaced])

    assert [
        (r["id"], r["keyword_id"], r["assigned_name"], r["assigned_latitude"],
         r["assigned_longitude"], r["reviewed_fingerprint"], r["folder_path"])
        for r in rows
    ] == [
        (early, root, "Kenya", 0.5, 37.0, None, "/photos"),
        (late, leaf, "Mara", -1.0, 35.0, "fp", "/photos"),
    ]
    assert (rows[1]["latitude"], rows[1]["longitude"], rows[1]["filename"]) == (3.0, 4.0, "late.jpg")


# -- structure: the location SQL lives in the repository -----------------------

# Database methods whose SQL moved to repositories/locations.py and that stay
# on Database: the ones that compose other domains (keyword upserts,
# ``tag_photo``, the sync queue). None may reach the connection directly
# again. ``link_keyword_to_place`` is not here: it is a
# photo_keywords writer, so it delegates to KeywordProvenanceRepository
# (test_keyword_provenance_contract keys it to repositories/keyword_provenance.py).
_DELEGATING_LOCATION_METHODS = (
    "repair_misclassified_location_ancestors",
    "upsert_place_chain",
    "set_photo_location",
)

# The location reads moved to ``services/photo_locations.py`` and the
# reverse-geocode cache to ``services/gps_locations.py``; they reach the SQL
# through ``db.locations``.
_SERVICE_LOCATION_READS = {
    "get_assigned_photo_location": photo_locations,
    "get_photo_location_keyword_ids": photo_locations,
    "get_photo_location_paths": photo_locations,
    "queue_location_changes_for_tagged_photos": photo_locations,
    "get_effective_photo_location": photo_locations,
    "reverse_geocode_cache_get": gps_locations,
    "reverse_geocode_cache_put": gps_locations,
}

# The forwarding wrappers this domain used to have on ``Database``; callers
# reach the same methods through ``db.locations`` now.
_REMOVED_LOCATION_WRAPPERS = (
    "get_photo_location_statuses",
    "get_geolocated_photos",
    "_get_photo_location_leaves",
    "get_photo_location_keywords",
    "get_first_linked_location_keywords",
    "has_pending_location_change",
    "count_photos_with_location",
    "get_effective_photo_locations",
    "count_photos_without_coordinates",
    "get_plottable_photo_ids",
    "_merge_duplicate_location_roots",
    "clear_photo_location",
    "fill_missing_location_coordinates",
    "get_keyword_place_row",
    "get_photo_location_leaf",
    "get_located_keywords_in_workspace",
    "delete_location_gps_review",
    "save_location_gps_reviews",
    # An alias of ``locations.count_photos_without_coordinates``.
    "count_photos_without_gps",
)


def _self_attrs(name):
    source = textwrap.dedent(inspect.getsource(getattr(Database, name)))
    fn = ast.parse(source).body[0]
    return fn, {
        node.attr
        for node in ast.walk(fn)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "self"
    }


@pytest.mark.parametrize("name", _DELEGATING_LOCATION_METHODS)
def test_location_method_delegates_to_repository(name):
    _fn, attrs = _self_attrs(name)
    assert "conn" not in attrs, (
        f"Database.{name} touches self.conn; move the SQL to LocationRepository"
    )
    assert "_location_repository" in attrs, (
        f"Database.{name} no longer delegates to LocationRepository"
    )


@pytest.mark.parametrize("name", sorted(_SERVICE_LOCATION_READS))
def test_location_read_lives_in_a_service(name):
    assert not hasattr(Database, name), f"Database.{name} came back; call the service"
    assert not hasattr(Database, "_reverse_geocode_grid")
    source = inspect.getsource(getattr(_SERVICE_LOCATION_READS[name], name))
    assert ".conn" not in source
    assert "db.locations." in source


def test_location_backfill_queues_through_the_facade():
    """The backfill queues through ``Database.queue_change`` (a FACADE_METHODS name)."""
    source = inspect.getsource(photo_locations.queue_location_changes_for_tagged_photos)
    assert "queue_change=db.pending_changes.queue" in source


@pytest.mark.parametrize(
    ("name", "facade_calls"),
    [
        ("repair_misclassified_location_ancestors", {"_location_repository"}),
        ("set_photo_location", {"keyword_provenance"}),
        ("upsert_place_chain", {"keyword_provenance"}),
        ("get_or_create_text_location", {"keyword_provenance"}),
    ],
)
def test_cross_domain_calls_stay_on_the_facade(name, facade_calls):
    """Composition is routed through ``Database`` so its patches still apply."""
    _fn, attrs = _self_attrs(name)
    assert facade_calls <= attrs


def test_set_photo_location_tags_through_the_provenance_writer():
    """The provenance contract reads the ``source`` of every
    ``<...>.keyword_provenance.tag(...)`` call."""
    fn, _attrs = _self_attrs("set_photo_location")
    calls = [
        node for node in ast.walk(fn)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "tag"
        and ast.unparse(node.func.value) == "self.keyword_provenance"
    ]
    assert len(calls) == 1
    source = {kw.arg: kw.value for kw in calls[0].keywords}["source"]
    assert isinstance(source, ast.Name) and source.id == "KEYWORD_SOURCE_MANUAL"


def test_locations_has_no_other_forwarding_wrappers_on_database():
    """The domain is reached through ``db.locations``; Database keeps no aliases."""
    for name in _REMOVED_LOCATION_WRAPPERS:
        assert not hasattr(Database, name), f"Database.{name} came back; call db.locations"


def test_repository_builds_without_an_active_workspace(db):
    db.set_active_workspace(None)
    repo = db._location_repository()
    assert repo.conn is db.conn
    assert repo.chunk_size == _SQLITE_PARAM_CHUNK_SIZE
    with pytest.raises(RuntimeError):
        repo.workspace_id_fn()


@pytest.mark.parametrize('operation', ['delete', 'merge'])
def test_location_leaf_remains_coherent_during_keyword_change(db, fid, monkeypatch, operation):
    pid = _photo(db, fid, 'location-race.jpg')
    remaining = _kw(db, 'Remaining', lat=1, lng=2)
    selected = _kw(db, 'Selected', lat=3, lng=4)
    _link(db, pid, remaining)
    _link(db, pid, selected)
    repository = db._location_repository()
    connection = repository.conn
    changed = []
    writer = Database(db._db_path)

    def mutate_after_read():
        if changed:
            return
        if operation == 'delete':
            writer.keyword_tree.delete(selected)
            writer.commit()
        else:
            writer.keyword_provenance.merge_keyword_into(selected, remaining)
            writer.commit()
        changed.append(True)

    class Cursor:
        def __init__(self, cursor):
            self.cursor = cursor

        def fetchall(self):
            rows = self.cursor.fetchall()
            mutate_after_read()
            return rows

        def fetchone(self):
            row = self.cursor.fetchone()
            mutate_after_read()
            return row

    class Connection:
        def execute(self, *args, **kwargs):
            return Cursor(connection.execute(*args, **kwargs))

    repository.conn = Connection()
    monkeypatch.setattr(db, '_location_repository', lambda: repository)
    try:
        # A real competing connection changes the chosen keyword immediately
        # after the SELECT returns. The result must retain that coherent row,
        # rather than doing a second lookup that loses the location entirely.
        row = db.locations.photo_location_leaf(pid)
        assert changed == [True]
        assert row is not None
        assert (row['id'], row['name'], row['latitude'], row['longitude'], row['type']) == (
            selected, 'Selected', 3, 4, 'location',
        )
        repository.conn = connection
        assert db.locations.photo_location_leaf(pid)['id'] == remaining
    finally:
        repository.conn = connection
        writer.close()


def test_locations_is_a_fresh_repository_on_the_connection_per_access(db):
    from repositories.locations import LocationRepository

    first, second = db.locations, db.locations
    assert isinstance(first, LocationRepository)
    assert first is not second
    assert first.conn is db.conn


def test_locations_accessor_builds_through_the_factory_not_the_connection():
    accessor = Database.__dict__["locations"]
    assert isinstance(accessor, property)
    source = textwrap.dedent(inspect.getsource(accessor.fget))
    attrs = {
        node.attr
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "self"
    }
    assert "_location_repository" in attrs
    assert "conn" not in attrs
