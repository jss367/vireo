"""The library upgrade changes navigation without changing photo ownership."""

import json
import sqlite3

import pytest
import schema
from db import Database
from services import library_transition
from services.library_views import ResolvedView
from services.visual_scope import VisualScope


def _selection(db, body):
    resolved = ResolvedView(db, body, VisualScope())
    return set(db.library.identities(resolved.rel))


def _run(db):
    key = db.library.catalog()
    while library_transition.advance(db, key):
        pass
    return {item["id"]: item for item in library_transition.previous_views(db)}


def _folder(db, path, owners, stamp, *, missing=False):
    folder = db.conn.execute(
        "INSERT INTO folders(name,path,status) VALUES (?,?,?)", (path, "/" + path, "missing" if missing else "ok")
    ).lastrowid
    db.conn.executemany(
        "INSERT INTO workspace_folders(workspace_id,folder_id) VALUES (?,?)", [(w, folder) for w in owners]
    )
    return db.conn.execute(
        "INSERT INTO photos(folder_id,filename,timestamp) VALUES (?,?,?)", (folder, path + ".jpg", stamp)
    ).lastrowid


def _queue(db):
    with db.transaction():
        schema._queue_library_transition(db.conn)


def test_upgrade_preserves_sets_and_resumes_after_restart(tmp_path):
    path = str(tmp_path / "existing.db")
    with Database(path) as db:
        home = db.ensure_default_workspace()
        year = db.create_workspace("2026 Photos")
        country = db.create_workspace("Brazil")
        trip = db.create_workspace("Brazil trip 2026", config_overrides={"similarity_threshold": 0.2})
        picked = db.create_workspace("Keepers")
        custom = db.create_workspace("Weekend")
        empty = db.create_workspace("Scouting")
        db.conn.execute("UPDATE workspaces SET pinned_at='2026-03-05' WHERE id=?", (trip,))
        brazil = _folder(db, "Brazil", [home, year, country, trip], "2026-01-12", missing=True)
        old = _folder(db, "earlier", [home, country, custom], "2025-10-05")
        usa = _folder(db, "USA", [home, year], "2026-09-21")
        db.photo_visibility.grant(picked, [brazil, usa])
        db.conn.execute("INSERT INTO keywords(id,name,type,place_id) VALUES (712,'Brazil','location','br')")
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,712)", [(brazil,), (old,)])
        db.commit()
        owners = [tuple(r) for r in db.workspaces.list_all()]
        assert db.library.transitions() == []
        catalog = db.library.catalog()
    with sqlite3.connect(path) as conn:
        conn.execute("DROP TABLE library_transition")
        conn.execute("PRAGMA user_version=74")
    schema.ensure_schema(path)
    with Database(path) as db:
        assert len(db.library.transitions()) == len(owners)
        assert not db.library.list_saved()
        assert library_transition.advance(db, catalog)
        assert len(db.library.list_saved()) == 1
    schema.ensure_schema(path)
    with Database(path) as db:
        entries = _run(db)
        assert [tuple(r) for r in db.workspaces.list_all()] == owners
        assert entries[home]["outcome"] == "library"
        assert entries[empty]["outcome"] == "empty"
        assert entries[year]["outcome"] == "dates"
        assert entries[country]["outcome"] == "places"
        assert entries[trip]["outcome"] == "live"
        assert entries[picked]["outcome"] == "snapshot"
        assert entries[custom]["outcome"] == "live"
        assert _selection(db, entries[year]) == {brazil, usa}
        assert _selection(db, entries[country]) == {old, brazil}
        assert [r["name"] for r in db.library.list_saved()] == ["Brazil trip 2026", "Keepers", "Weekend"]
        assert db.library.saved(entries[trip]["view_id"])["pin_order"]
        with db.transaction():
            more = _folder(db, "next", [home], "2026-10-02")
            db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,712)", (more,))
            db.photo_visibility.grant(picked, [more])
        assert _selection(db, {"saved_id": entries[trip]["view_id"]}) == {brazil, more}
        assert _selection(db, {"saved_id": entries[picked]["view_id"]}) == {brazil, usa}
        assert _selection(db, {"saved_id": entries[custom]["view_id"]}) == {old}
        assert _run(db) == entries
        assert len(db.library.list_saved()) == 3


def test_mismatched_ids_and_colliding_names_are_never_replaced(app_and_db):
    app, db = app_and_db
    home = db.require_workspace_id()
    with db.transaction():
        year = db.create_workspace("2026")
        wrong = _folder(db, "misnamed", [year], "2025-10-01")
        _folder(db, "correct", [home], "2026-06-09")
        db.conn.execute("UPDATE photos SET timestamp=NULL WHERE id=?", (1,))
        db.library.create("2026", '{"source":{"kind":"library"},"version":1}', 1)
    _queue(db)
    client = app.test_client()
    response = client.post("/api/library/transition", json={"catalog": "elsewhere"})
    assert response.status_code == 400
    assert all(r["outcome"] == "pending" for r in db.library.transitions())
    entries = _run(db)
    assert entries[year]["outcome"] == "live"
    key = entries[year]["view_id"]
    assert db.library.saved(key)["name"] == "2026 (2)"
    assert _selection(db, {"saved_id": key}) == {wrong}
    with db.transaction():
        db.create_workspace("New working set")
        db.conn.execute("UPDATE library_views SET deleted=1 WHERE id=?", (key,))
    assert _run(db) == entries
    assert db.library.saved(key)["deleted"]


def test_transition_rolls_back_before_checkpoint_and_can_retry(app_and_db, monkeypatch):
    _, db = app_and_db
    with db.transaction():
        db.create_workspace("Pinned")
        db.conn.execute("UPDATE workspaces SET pinned_at='2026' WHERE name='Default'")
    _queue(db)
    with monkeypatch.context() as patch:

        def interrupt(*args):
            raise RuntimeError("interrupted")

        patch.setattr(type(db.library), "record_transition", interrupt)
        with pytest.raises(RuntimeError, match="interrupted"):
            library_transition.advance(db, db.library.catalog())
    assert not db.library.list_saved()
    assert all(row["outcome"] == "pending" for row in db.library.transitions())
    _run(db)
    assert len(db.library.list_saved()) == 1


def test_two_windows_advancing_same_selection_only_create_one_view(tmp_path, monkeypatch):
    path = str(tmp_path / "two-windows.db")
    with Database(path) as first, Database(path) as second:
        ws = first.create_workspace("Winter visitors")
        with first.transaction():
            _folder(first, "winter", [ws], "2026-01-04")
            schema._queue_library_transition(first.conn)
        catalog = first.library.catalog()
        convert = library_transition._convert
        raced = False

        def race(db, row):
            nonlocal raced
            if not raced:
                raced = True
                library_transition.advance(second, catalog)
            convert(db, row)

        monkeypatch.setattr(library_transition, "_convert", race)
        assert not library_transition.advance(first, catalog)
        assert raced
        assert [r["name"] for r in first.library.list_saved()] == ["Winter visitors"]
        assert _run(second)[ws]["outcome"] == "live"


def test_thumbnail_writes_can_invalidate_multiple_startup_snapshots(tmp_path, monkeypatch):
    path = str(tmp_path / "thumbnails.db")
    with Database(path) as first, Database(path) as thumbnails:
        ws = first.create_workspace("Winter visitors")
        with first.transaction():
            photo = _folder(first, "winter", [ws], "2026-01-04")
            schema._queue_library_transition(first.conn)
        convert = library_transition._convert
        attempts = []

        def race(db, row):
            if row["id"] != ws:
                return convert(db, row)
            attempts.append(row["id"])
            if len(attempts) <= 2:
                with thumbnails.transaction():
                    thumbnails.conn.execute(
                        "UPDATE photos SET thumb_path=? WHERE id=?", (f"preview-{len(attempts)}.jpg", photo)
                    )
            convert(db, row)

        monkeypatch.setattr(library_transition, "_convert", race)
        assert _run(first)[ws]["outcome"] == "live"
        assert attempts == [ws, ws, ws]
        assert [r["name"] for r in first.library.list_saved()] == ["Winter visitors"]
        assert first.conn.execute("SELECT thumb_path FROM photos WHERE id=?", (photo,)).fetchone()[0] == "preview-2.jpg"


def test_snapshot_queries_stay_in_sql_and_keep_current_visibility(app_and_db):
    app, db = app_and_db
    with db.transaction():
        manual = db.create_workspace("Hand picked")
        db.photo_visibility.grant(manual, [1, 3])
        schema._queue_library_transition(db.conn)
    item = _run(db)[manual]
    saved_id = item["view_id"]
    view = ResolvedView(db, {"saved_id": saved_id}, VisualScope())
    assert "SELECT photo_id FROM library_snapshot_members" in view.rel.sql
    assert view.rel.params == [saved_id]
    assert view.summary()["total"] == 2
    assert len(view.page({"size": 1})["photos"]) == 1
    assert view.navigation("dates")["nodes"]
    narrowed = {"source": {"kind": "library"}, "version": 1, "rules": [{"field": "photo_ids", "value": [1, 2]}]}
    assert _selection(db, {"saved_id": saved_id, "view": narrowed}) == {1}
    # An API filter cannot use the internal snapshot selector.
    forged = {
        **narrowed,
        "source": {"kind": "workspace", "id": manual},
        "rules": [{"field": "library_snapshot", "value": saved_id}],
    }
    assert app.test_client().post("/api/library/resolve", json={"view": forged}).status_code == 400
    with db.transaction():
        db.conn.execute("DELETE FROM workspace_photos WHERE photo_id=3")
        db.conn.execute("DELETE FROM workspace_folders")
    assert _selection(db, {"saved_id": saved_id}) == {1}


def test_exact_saved_match_is_reused_and_mixed_grants_become_library_rules(tmp_path):
    with Database(str(tmp_path / "views.db")) as db:
        with db.transaction():
            pinned = db.create_workspace("2026")
            mixed = db.create_workspace("Family")
            duplicate = db.create_workspace("Winter")
            db.conn.execute("UPDATE workspaces SET pinned_at='2026' WHERE id=?", (pinned,))
            first = _folder(db, "winter", [pinned, mixed, duplicate], "2026-02-10")
            second = _folder(db, "summer", [pinned], "2026-06-04")
            db.photo_visibility.grant(mixed, [second])
            existing = db.library.create(
                "Winter",
                '{"version":1,"source":{"kind":"workspace","id":%d},"choices":{}}' % duplicate,
                1,
                group="Favorites",
            )
            schema._queue_library_transition(db.conn)
        entries = _run(db)
        assert entries[duplicate]["view_id"] == existing["id"]
        updated = db.library.saved(existing["id"])
        assert updated["group_name"] == "Favorites"
        assert updated["revision"] == existing["revision"] + 1
        assert '"kind":"library"' in updated["definition"]
        assert entries[pinned]["outcome"] == "live"
        assert db.library.saved(entries[pinned]["view_id"])["pin_order"]
        assert entries[mixed]["outcome"] == "live"
        assert len(db.library.list_saved()) == 3
        with db.transaction():
            third = _folder(db, "fall", [mixed], "2026-10-08")
        assert _selection(db, {"saved_id": entries[mixed]["view_id"]}) == {first, second}
        assert _selection(db, {"saved_id": entries[pinned]["view_id"]}) == {first, second, third}


def test_version_78_upgrade_preserves_visibility_and_old_destinations(tmp_path):
    from services.site_source import sites

    path = str(tmp_path / "upgrade.db")
    folder = str(tmp_path / "published")
    with Database(path) as db:
        with db.transaction():
            first = db.ensure_default_workspace()
            other = db.create_workspace("Hand picked")
            last = db.create_workspace("Cleared")
            photo = _folder(db, "disconnected", [first], "2020-05-09", missing=True)
            picked = _folder(db, "individual", [], "2026-04-17")
            hidden = _folder(db, "unlinked", [], "2024-02-24")
            db.photo_visibility.grant(other, [picked, photo])
            db.workspaces.update(other, ui_state={"website_destination": folder})
            db.workspaces.update(last, ui_state={"website_destination": ""})
            linked = db.library.create("Archive", '{"version":1,"source":{"kind":"workspace","id":%d}}' % first, 1)
            db.conn.execute("INSERT INTO library_transition(workspace_id,outcome,view_id) VALUES (?, 'linked', ?)",
                            (first, linked["id"]))
            expected = {r[0] for r in db.conn.execute("SELECT photo_id FROM photo_workspace_visibility")}
    with sqlite3.connect(path) as conn:
        for table in ("library_folders", "library_photos"):
            for event in ("added", "removed", "changed"):
                conn.execute(f"DROP TRIGGER {table}_{event}")
            conn.execute(f"DROP TABLE {table}")
        conn.execute("DROP TABLE library_previous_sites")
        conn.execute("PRAGMA user_version=78")
    schema.ensure_schema(path)
    with Database(path) as db:
        assert db.library.sources() == []
        assert expected == {photo, picked}
        assert set(db.library.identities(db.library.relation(None, []))) == expected
        assert not db.library.contains(hidden)
        assert len(sites(db)) == 1
        site = sites(db)[0]
        assert site["destination"] == folder and site["previous"] == "Hand picked"
        assert _selection(db, site["source"]) == {photo, picked}
        converted = _run(db)
        assert converted[first]["view_id"] == linked["id"]
        assert _selection(db, {"saved_id": linked["id"]}) == {photo}
        assert _run(db) == converted
        with db.transaction():
            db.conn.execute("DELETE FROM workspace_photos")
            db.conn.execute("DELETE FROM workspace_folders")
        assert set(db.library.identities(db.library.relation(None, []))) == expected
        assert _selection(db, {"saved_id": linked["id"]}) == {photo}


def test_complete_imported_branches_follow_new_subfolders_but_keep_holes(tmp_path):
    with Database(str(tmp_path / "tree.db")) as db:
        with db.transaction():
            trip = db.create_workspace("Travel")
            partial = db.create_workspace("Selected")
            first = _folder(db, "travel", [trip, partial], "2026-01-01")
            second = _folder(db, "travel/autumn", [trip], "2026-09-01")
            db.conn.execute("UPDATE folders SET parent_id=1 WHERE path='/travel/autumn'")
            schema._queue_library_transition(db.conn)
        entries = _run(db)
        with db.transaction():
            third = _folder(db, "travel/winter", [], "2026-12-05")
            db.conn.execute("UPDATE folders SET parent_id=1 WHERE path='/travel/winter'")
            db.library.retain_photos([third])
        assert _selection(db, {"saved_id": entries[trip]["view_id"]}) == {first, second, third}
        assert _selection(db, {"saved_id": entries[partial]["view_id"]}) == {first}


def test_version_79_reconstructs_only_verified_library_imports_and_export_children(tmp_path):
    path = str(tmp_path / "catalog.db")
    parent = str(tmp_path / "drive")
    protected = str(tmp_path / "exports")
    child = str(tmp_path / "drive" / "site-export-today")
    with Database(path) as db, db.transaction():
        owner = db.ensure_default_workspace()
        db.set_active_workspace(owner)
        pid = _folder(db, "new", [], "2026-12-21")
        sibling = _folder(db, "other", [], "2026-12-21")
        db.library.retain_photos([pid, sibling])
        recorded = db.collections.add_import("Original", [pid])
        changed = db.collections.add_import("Changed", [sibling])
        db.library.register_output(parent)
        db.library.register_output(protected)

        def job(key, kind, config, result):
            db.conn.execute(
                "INSERT INTO job_history(id,type,status,config,result,workspace_id) VALUES(?,?,'completed',?,?,?)",
                (key, kind, json.dumps(config), json.dumps(result), owner),
            )

        for cid in (recorded, changed):
            job(str(cid), "import-in-place", {"library_source_id": 1}, {"collection_id": cid, "photo_ids": [pid]})
        job("site", "export-site", {"destination": parent}, {"destination": child})
        job("plain", "export", {"destination": protected}, {})
        job("second", "export-site", {"destination": protected}, {"destination": protected + "/site-export-old"})
    with sqlite3.connect(path) as conn:
        conn.execute("ALTER TABLE import_review_members DROP COLUMN library")
        conn.execute("PRAGMA user_version=79")
    schema.ensure_schema(path)
    with Database(path) as db:
        db.set_active_workspace(owner)
        assert db.import_reviews.library_import(recorded) == {pid}
        assert not db.import_reviews.library_import(changed)
        assert db.photo_visibility.visible_photo_ids([pid, sibling]) == []
        assert {protected, child} <= set(db.library.outputs())
        assert parent not in db.library.outputs()
        assert "library" in {r[1] for r in db.conn.execute("PRAGMA table_info(import_review_members)")}
