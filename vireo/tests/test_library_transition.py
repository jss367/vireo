"""Upgrade catalogs built before there was one library per database."""
import json
import sqlite3

import pytest
import schema
from db import Database, IncompatibleDatabaseError
from repositories import catalog_upgrade
from services import site_source
from services.library_views import ResolvedView
from services.visual_scope import VisualScope


def _selection(db, body):
    resolved = ResolvedView(db, body, VisualScope())
    return set(db.library.identities(resolved.rel))


def _previous(db, name):
    db.conn.execute("DROP INDEX IF EXISTS one_catalog")
    return db.conn.execute("INSERT INTO catalog_settings(name) VALUES (?)", (name,)).lastrowid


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



@pytest.fixture
def earlier_catalog(tmp_path):
    path = str(tmp_path / "catalog.db")
    with Database(path) as db, db.transaction():
        first = db.catalog_key
        db.conn.execute("UPDATE catalog_settings SET name='Default'")
        other = _previous(db, "Travel")
        db.conn.execute("UPDATE catalog_settings SET last_opened_at='2026-02-12' WHERE id=?", (other,))
        db.catalog_settings.update(other, config_overrides={"detector_confidence": 0.3},
                             ui_state={"website_destination": "/previous/site"})
        photo = _folder(db, "offline", [first], "2020-05-09", missing=True)
        second = _folder(db, "second", [first], "2020-05-10")
        picked = _folder(db, "extras", [], "2026-04-17")
        db.conn.execute("INSERT INTO photos(folder_id,filename) SELECT folder_id,'hidden.jpg' FROM photos WHERE id=?",
                        (picked,))
        db.photo_visibility.grant(other, [photo, picked])
        db.conn.executemany("INSERT INTO photo_color_labels VALUES (?,?,?)", [(photo, first, "red"), (photo, other, "blue")])
        db.conn.execute("INSERT INTO edit_history(workspace_id,action_type,description) VALUES (?,'rate','First edit')",
                        (first,))
        for owner in (first, other):
            db.conn.execute("""INSERT INTO import_reviews(workspace_id,run_key,scope,photo_count,app_version)
                VALUES (?,?,'{}',1,'old')""", (owner, "r" * 96))
        db.conn.execute("""INSERT INTO pending_changes(photo_id,change_type,value,workspace_id)
            VALUES (?,'rating','5',?)""", (photo, first))
        db.conn.execute("""INSERT INTO job_history(id,type,status,workspace_id)
            VALUES ('earlier-import','import-in-place','completed',?)""", (first,))
        db.conn.execute("INSERT INTO library_previous_sites VALUES (?, '/outdated/site', '{}')", (other,))
        source = json.dumps({"version": 1, "source": {"kind": "workspace", "id": other}})
        db.library.create("Travel", source, 1)
        db.collections.add("Earlier photos", "[]")
    with sqlite3.connect(path) as conn:
        conn.execute("ALTER TABLE catalog_settings RENAME TO workspaces")
        conn.execute("ALTER TABLE library_sources ADD COLUMN import_context INTEGER "
                     "REFERENCES workspaces(id) ON DELETE SET NULL")
        conn.execute("PRAGMA user_version=79")
    return path, (first, other), (photo, second, picked)


def test_upgrade_preserves_selections_imports_history_and_sites(earlier_catalog):
    path, (first, other), (photo, second, picked) = earlier_catalog
    schema.ensure_schema(path)
    schema.ensure_schema(path)
    with Database(path) as db:
        assert db.catalog_key == other
        assert db.conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.conn.execute("SELECT count(*) FROM catalog_settings").fetchone()[0] == 1
        assert db.effective_config()["detector_confidence"] == 0.3
        assert not db.library.sources()
        assert {r[0] for r in db.conn.execute("SELECT photo_id FROM photo_workspace_visibility")} == {photo, second, picked}
        assert set(db.library.identities(db.library.relation([]))) == {photo, second, picked}
        assert db.collections.get_photo_ids(1) == [second]
        assert [tuple(r) for r in db.conn.execute("SELECT photo_id,workspace_id,value FROM pending_changes")] == [
            (photo, other, "5")]
        assert db.job_history.get("earlier-import")["workspace_id"] == other
        reviews = db.conn.execute("SELECT workspace_id,run_key FROM import_reviews ORDER BY id").fetchall()
        assert len(reviews) == 2
        assert all(owner == other and len(key) <= 96 for owner, key in reviews)
        assert reviews[0]["run_key"] != reviews[1]["run_key"] == "r" * 96
        assert db.conn.execute("SELECT color FROM photo_color_labels").fetchone()[0] == "blue"
        history = db.library.import_history(0)
        assert {r["id"] for r in history["origins"]} == {first, other}
        assert [r["reviews"] for r in history["origins"]] == [1, 1]
        assert history["entries"][0] == {"title": "First edit", "detail": "Default"}
        assert "red" in history["entries"][1]["detail"] and "blue" in history["entries"][1]["detail"]
        assert db.conn.execute("SELECT workspace_id FROM edit_history").fetchone()[0] is None
        selections = {row["name"]: _selection(db, {"saved_id": row["id"]}) for row in db.library.list_saved()}
        assert selections == {"Default": {photo, second}, "Travel": {photo, picked}, "Travel (2)": {photo, picked}}
        site, = site_source.sites(db)
        assert site["destination"] == "/previous/site"
        summary, members = site_source.resolve(db, {"library_source": site["source"]})
        assert summary["source_count"] == 2 and set(members) == {photo, picked}
        with pytest.raises(ValueError, match="Choose a view"):
            site_source.resolve(db, {})
        with pytest.raises(ValueError, match="Saved views"):
            _selection(db, {"view": {"version": 1, "source": {"kind": "workspace", "id": first}}})
        with db.transaction():
            later = _folder(db, "later", [other], "2026-05-09")
        assert db.library.contains(later)
        assert _selection(db, site["source"]) == {photo, picked}
        assert _selection(db, {"saved_id": 1}) == {photo, picked}


@pytest.mark.parametrize(("version", "outcome"), [(78, "linked"), (79, "pending")])
def test_upgrade_reuses_the_linked_workspace_view(earlier_catalog, version, outcome):
    path, (_, other), (photo, _, picked) = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.execute(f"PRAGMA user_version={version}")
        conn.execute("UPDATE library_views SET name='My trip', pin_order=1 WHERE id=1")
        conn.execute("INSERT INTO library_transition(workspace_id,outcome,view_id) VALUES (?,?,1)",
                     (other, outcome))

    schema.ensure_schema(path)
    with Database(path) as db:
        saved = db.library.list_saved()
        assert {row["name"] for row in saved} == {"Default", "My trip"}
        original = db.library.saved(1)
        assert original["name"] == "My trip" and original["pin_order"] == 1
        assert _selection(db, {"saved_id": 1}) == {photo, picked}


def test_upgrade_preserves_original_selection_when_link_was_filtered(earlier_catalog):
    path, (_, other), (photo, _, picked) = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.execute("INSERT INTO library_transition(workspace_id,outcome,view_id) VALUES (?, 'pending', 1)",
                     (other,))
        definition = json.loads(conn.execute("SELECT definition FROM library_views WHERE id=1").fetchone()[0])
        definition["rules"] = [{"field": "photo_ids", "value": [picked]}]
        conn.execute("UPDATE library_views SET definition=? WHERE id=1", (json.dumps(definition),))

    schema.ensure_schema(path)
    with Database(path) as db:
        selections = {row["name"]: _selection(db, {"saved_id": row["id"]}) for row in db.library.list_saved()}
        assert selections["Travel"] == {picked}
        assert selections["Travel (2)"] == {photo, picked}


@pytest.mark.parametrize("version", [78, 79])
def test_upgrade_detaches_legacy_cascades_without_losing_analysis(earlier_catalog, version):
    path, (first, survivor), (photo, second, _) = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.execute(f"PRAGMA user_version={version}")
        conn.execute("ALTER TABLE detections ADD COLUMN workspace_id INTEGER "
                     "REFERENCES workspaces(id) ON DELETE CASCADE")
        conn.execute("CREATE INDEX idx_detections_workspace ON detections(workspace_id)")
        conn.executemany("INSERT INTO detections(id,photo_id,workspace_id) VALUES (?,?,?)",
                         [(1, photo, first), (2, second, None)])
        conn.execute("INSERT INTO predictions(detection_id,classifier_model,species) VALUES (1,'model','Owl')")
        conn.execute("""CREATE TABLE workspace_sync_only_folders (
            workspace_id INTEGER REFERENCES workspaces(id) ON DELETE CASCADE,
            folder_id INTEGER REFERENCES folders(id) ON DELETE CASCADE,
            PRIMARY KEY(workspace_id,folder_id))""")

    schema.ensure_schema(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT id FROM catalog_settings").fetchall() == [(survivor,)]
        assert conn.execute("SELECT id,photo_id FROM detections ORDER BY id").fetchall() == [(1, photo), (2, second)]
        assert conn.execute("SELECT detection_id,species FROM predictions").fetchall() == [(1, "Owl")]
        assert conn.execute("SELECT original_id,origin FROM library_history WHERE kind='detections'").fetchall() == [
            (1, first)]
        assert "workspace_id" not in {row[1] for row in conn.execute("PRAGMA table_info(detections)")}
        assert not conn.execute("PRAGMA table_info(workspace_sync_only_folders)").fetchall()
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()


def test_upgrade_large_mixed_library_and_reopen(earlier_catalog):
    """Exercise the complete upgrade and normal Library reads with more than one page of edits."""
    from edit_recipe import copy_recipe, recipe_to_json

    path, (owner, _), (offline, online, extra) = earlier_catalog
    ids = set(range(1000, 6000))
    missing = {pid for pid in ids if pid % 5 == 0}
    pairs = {pid: f"/second/frame-{pid}.jpg" for pid in ids if pid % 3 == 0 and pid not in missing}
    edits = {pid: {"adjustments": {"exposure": 0.75}, "rotation": 90} for pid in ids if pid % 11 == 0}
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        folders = dict(conn.execute("SELECT id,folder_id FROM photos"))
        def photo_row(pid):
            suffix = ".nef" if pid in pairs else ".jpg"
            folder = folders[offline if pid in missing else online]
            return pid, folder, f"frame-{pid}" + suffix, suffix, pairs.get(pid), 5 if pid in edits else 0

        conn.executemany(
            """INSERT INTO photos(id,folder_id,filename,extension,companion_path,timestamp,rating)
               VALUES (?,?,?,?,?,'2024-09-18 11:22:33',?)""",
            map(photo_row, sorted(ids)),
        )
        conn.executemany(
            """INSERT INTO photo_edit_recipes(photo_id,recipe_json,updated_at) VALUES (?,?,'2025-02-01')""",
            ((pid, recipe_to_json(recipe)) for pid, recipe in edits.items()),
        )
        rules = [{"field": "extension", "op": "is", "value": ".nef"}]
        collection = conn.execute("INSERT INTO collections(name,rules,workspace_id) VALUES ('RAW picks',?,?)",
                                  (json.dumps(rules), owner)).lastrowid

    for _ in range(2):
        schema.ensure_schema(path)
        with Database(path) as db:
            assert db.conn.execute("PRAGMA foreign_key_check").fetchall() == []
            root = {"version": 1, "catalog": db.library.catalog(), "source": {"kind": "library"}, "choices": {}}
            library = ResolvedView(db, {"view": root}, VisualScope())
            summary = library.summary()
            assert (summary["total"], summary["offline"]) == (len(ids) + 3, len(missing) + 1)
            assert set(library.ordered_ids({"sort": "date"})) == ids | {offline, online, extra}
            assert _selection(db, {"view": root, "collection_id": collection}) == set(pairs)
            assert set(db.collections.get_photo_ids(1)) == ids - missing | {online}
            assert dict(db.conn.execute("SELECT id,companion_path FROM photos WHERE companion_path IS NOT NULL")) == pairs
            assert db.edits.get_photo_recipes(sorted(ids)) == {pid: copy_recipe(r) for pid, r in edits.items()}
            assert {r[0] for r in db.conn.execute("SELECT id FROM photos WHERE rating=5")} == set(edits)


def test_upgrade_filters_large_explicit_lists_with_bounded_work(earlier_catalog):
    path, (first, survivor), (photo, _, _) = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("INSERT INTO library_origins VALUES (?,'Earlier','{}')", (first,))
        folder = conn.execute("SELECT folder_id FROM photos WHERE id=?", (photo,)).fetchone()[0]
        conn.executemany("INSERT INTO photos(id,folder_id,filename) VALUES (?,?,?)",
                         ((n, folder, f"{n}.jpg") for n in range(1000, 3001)))
        # A list can include duplicates and photos outside its original set.
        ids = [1002, 1001, 1002, *range(3000, 999, -1)]
        conn.executemany("INSERT INTO library_origin_members(origin,photo_id) VALUES (?,?)",
                         ((first, n) for n in range(1000, 3000, 2)))
        key = conn.execute("INSERT INTO collections(name,rules,workspace_id) VALUES ('List',?,?)",
                           (json.dumps([{"field": "photo_ids", "value": ids}]), first)).lastrowid
        # Interrupt at one million VM instructions. Scanning the list once
        # per member takes millions even with this small fixture.
        conn.set_progress_handler(lambda: 1, 1_000_000)
        try:
            catalog_upgrade._collections(conn, survivor)
        finally:
            conn.set_progress_handler(None, 0)
        rules, owner = conn.execute("SELECT rules,workspace_id FROM collections WHERE id=?", (key,)).fetchone()
        assert owner == survivor
        assert json.loads(rules)[0]["value"] == [n for n in ids if n < 3000 and n % 2 == 0]


def test_upgrade_keeps_folders_of_deleted_workspaces_paused(earlier_catalog):
    path, (first, survivor), _ = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        removed = conn.execute("INSERT INTO workspaces(name) VALUES ('Removed')").lastrowid
        conn.executemany("""
            INSERT INTO library_sources(path,identity,mode,recursive,exclusions,import_context)
            VALUES (?,?,?,1,'[]',?)
        """, [
            ("/orphan-auto", "a", "auto", removed),
            ("/orphan-review", "b", "review", removed),
            ("/already-paused", "c", "paused", removed),
            ("/active", "d", "auto", first),
            ("/review", "e", "review", survivor),
        ])
        conn.execute("DELETE FROM workspaces WHERE id=?", (removed,))
        assert conn.execute("SELECT count(*) FROM library_sources WHERE import_context IS NULL").fetchone()[0] == 3

    schema.ensure_schema(path)
    with Database(path) as db:
        sources = db.library.sources()
        assert all("import_context" not in row for row in sources)
        assert {row["path"]: (row["mode"], row["revision"]) for row in sources} == {
            "/orphan-auto": ("paused", 2),
            "/orphan-review": ("paused", 2),
            "/already-paused": ("paused", 1),
            "/active": ("auto", 1),
            "/review": ("review", 1),
        }


def test_upgraded_color_filter_stays_within_the_original_selection(earlier_catalog):
    path, (first, other), (_, outside, picked) = earlier_catalog
    rules = [{"field": "color_label", "op": "is", "value": "red"}]
    with sqlite3.connect(path) as conn:
        conn.executemany(
            "INSERT INTO photo_color_labels VALUES (?,?,?)", [(outside, first, "red"), (picked, other, "red")]
        )
        definition = {"version": 1, "source": {"kind": "workspace", "id": other}, "rules": rules}
        conn.execute("UPDATE library_views SET definition=? WHERE id=1", (json.dumps(definition),))

    schema.ensure_schema(path)
    with Database(path) as db:
        assert _selection(db, {"saved_id": 1}) == {picked}
        library = {**definition, "source": {"kind": "library"}}
        assert _selection(db, {"view": library}) == {outside, picked}


def test_navigation_rules_in_earlier_collections_follow_the_catalog(earlier_catalog):
    path, (first, other), (_, second, _) = earlier_catalog
    rule = {"field": "capture_period", "op": "under", "value": "2020", "workspace_id": first}
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT workspace_id FROM collections WHERE id=1").fetchone()[0] == first
        conn.execute("UPDATE collections SET rules=? WHERE id=1", (json.dumps([rule]),))
    schema.ensure_schema(path)
    with Database(path) as db:
        assert db.collections.get_photo_ids(1) == [second]
        stored = json.loads(db.conn.execute("SELECT rules FROM collections WHERE id=1").fetchone()[0])
        assert stored[0]["rules"][0]["workspace_id"] == other == db.catalog_key


def test_default_collections_stay_live_and_custom_ones_keep_their_history(earlier_catalog):
    from datetime import datetime

    from repositories.collections import DEFAULT_COLLECTIONS

    path, (first, other), (_, second, picked) = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.executemany("INSERT INTO collections(name,rules,workspace_id) VALUES (?,?,?)", [
            (name, json.dumps(rules), owner) for owner in (first, other) for name, rules in DEFAULT_COLLECTIONS])
    schema.ensure_schema(path)
    with Database(path) as db:
        with db.transaction():
            db.collections.create_defaults()
        names = [r[0] for r in db.conn.execute("SELECT name FROM collections ORDER BY id")]
        assert sorted(names) == sorted(["Earlier photos", *(name for name, _ in DEFAULT_COLLECTIONS)])
        ids = {r["name"]: r["id"] for r in db.conn.execute("SELECT id,name FROM collections")}
        assert set(db.collections.get_photo_ids(ids["All Photos"])) == {second, picked}
        with db.transaction():
            later = _folder(db, "later", [other], datetime.now().strftime("%Y-%m-%dT%H:%M:%S"))
        assert later in db.collections.get_photo_ids(ids["All Photos"])
        assert later in db.collections.get_photo_ids(ids["Recent Import"])
        assert db.collections.get_photo_ids(ids["Earlier photos"]) == [second]


def test_default_named_collection_with_a_visual_filter_keeps_its_history(earlier_catalog):
    from datetime import datetime

    from repositories.collections import DEFAULT_COLLECTIONS

    path, (first, other), (_, second, picked) = earlier_catalog
    defaults = dict(DEFAULT_COLLECTIONS)
    visual = json.dumps({"prompt": "owl", "strength": "balanced"})
    with sqlite3.connect(path) as conn:
        conn.execute("INSERT INTO collections(name,rules,workspace_id) VALUES ('All Photos',?,?)",
                     (json.dumps(defaults["All Photos"]), other))
        customized = conn.execute(
            "INSERT INTO collections(name,rules,workspace_id,visual_json) VALUES ('All Photos',?,?,?)",
            (json.dumps(defaults["All Photos"]), first, visual)).lastrowid
    schema.ensure_schema(path)
    with Database(path) as db:
        rows = db.conn.execute("SELECT id,rules,visual_json FROM collections WHERE name='All Photos'").fetchall()
        assert len(rows) == 2
        kept = next(r for r in rows if r["id"] == customized)
        assert kept["visual_json"] == visual
        assert {"field": "imported_set", "value": first} in json.loads(kept["rules"])
        live, = [r for r in rows if r["id"] != customized]
        assert live["visual_json"] is None
        assert json.loads(live["rules"]) == defaults["All Photos"]
        with db.transaction():
            later = _folder(db, "later", [other], datetime.now().strftime("%Y-%m-%dT%H:%M:%S"))
        assert later in db.collections.get_photo_ids(live["id"])


def test_surviving_visual_default_only_searches_its_original_photos(earlier_catalog):
    from repositories.collections import DEFAULT_COLLECTIONS

    path, (_, survivor), (shared, inherited, picked) = earlier_catalog
    rules = dict(DEFAULT_COLLECTIONS)["All Photos"]
    visual = json.dumps({"prompt": "owl", "strength": "balanced"})
    with sqlite3.connect(path) as conn:
        collection_id = conn.execute(
            "INSERT INTO collections(name,rules,workspace_id,visual_json) VALUES ('All Photos',?,?,?)",
            (json.dumps(rules), survivor, visual),
        ).lastrowid

    schema.ensure_schema(path)
    with Database(path) as db:
        assert db.catalog_key == survivor
        with db.transaction():
            db.collections.create_defaults()
            later = _folder(db, "later", [survivor], "2026-05-09")
        assert db.collections.get(collection_id)["visual_json"] == visual
        assert set(db.collections.query_photo_ids([], include_offline_folders=True)) == {
            shared, inherited, picked, later,
        }
        candidates = db.collections.query_photo_ids([], collection_id=collection_id, include_offline_folders=True)
        assert set(candidates) == {shared, picked}


def test_conversion_failure_leaves_the_old_catalog_usable(earlier_catalog, monkeypatch):
    path, _, _ = earlier_catalog
    def fail(*args):
        raise RuntimeError("injected failure")
    with monkeypatch.context() as m:
        m.setattr(catalog_upgrade, "_rekey", fail)
        with pytest.raises(RuntimeError, match="injected failure"):
            schema.ensure_schema(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 79
        assert conn.execute("SELECT count(*) FROM workspaces").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM photo_color_labels").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM library_views").fetchone()[0] == 1
    schema.ensure_schema(path)


def test_snapshot_queries_stay_in_sql_and_keep_current_visibility(app_and_db):
    app, db = app_and_db
    with db.transaction():
        rel = db.library.relation([{"field": "photo_ids", "value": [1, 3]}])
        saved = db.library.create("Hand picked", '{"version":1,"source":{"kind":"library"}}', 1, rel)
    saved_id = saved["id"]
    view = ResolvedView(db, {"saved_id": saved_id}, VisualScope())
    assert "SELECT photo_id FROM library_snapshot_members" in view.rel.sql
    assert view.rel.params == [saved_id]
    assert view.summary()["total"] == 2
    assert len(view.page({"size": 1})["photos"]) == 1
    assert view.navigation("dates")["nodes"]
    narrowed = {"source": {"kind": "library"}, "version": 1, "rules": [{"field": "photo_ids", "value": [1, 2]}]}
    assert _selection(db, {"saved_id": saved_id, "view": narrowed}) == {1}
    forged = {**narrowed, "rules": [{"field": "library_snapshot", "value": saved_id}]}
    assert app.test_client().post("/api/library/resolve", json={"view": forged}).status_code == 400


def test_default_collection_rules_open_as_views(app_and_db):
    from library_view import LibraryView
    from repositories.collections import DEFAULT_COLLECTIONS

    _, db = app_and_db
    everything = set(db.library.identities(db.library.relation([])))
    for _, rules in DEFAULT_COLLECTIONS:
        for source in ({"kind": "library"}, {"kind": "imported", "id": 1}):
            LibraryView.parse({"version": 1, "source": source, "rules": rules})
    view = {"version": 1, "source": {"kind": "library"}, "rules": [{"field": "all"}]}
    assert _selection(db, {"view": view}) == everything


def test_version_78_upgrade_preserves_visibility_and_old_destinations(tmp_path):
    from services.site_source import sites

    path = str(tmp_path / "upgrade.db")
    folder = str(tmp_path / "published")
    with Database(path) as db:
        with db.transaction():
            first = db.catalog_key
            other = _previous(db, "Hand picked")
            last = _previous(db, "Cleared")
            photo = _folder(db, "disconnected", [first], "2020-05-09", missing=True)
            picked = _folder(db, "individual", [], "2026-04-17")
            hidden = _folder(db, "unlinked", [], "2024-02-24")
            db.photo_visibility.grant(other, [picked, photo])
            db.catalog_settings.update(other, ui_state={"website_destination": folder})
            db.catalog_settings.update(last, ui_state={"website_destination": ""})
            linked = db.library.create("Archive", '{"version":1,"source":{"kind":"workspace","id":%d}}' % first, 1)
            db.conn.execute("INSERT INTO library_transition(workspace_id,outcome,view_id) VALUES (?, 'linked', ?)",
                            (first, linked["id"]))
            expected = {r[0] for r in db.conn.execute("SELECT photo_id FROM photo_workspace_visibility")}
    with sqlite3.connect(path) as conn:
        conn.execute("DROP VIEW library_visible_folders")
        for table in ("library_folders", "library_photos"):
            for event in ("added", "removed", "changed"):
                conn.execute(f"DROP TRIGGER {table}_{event}")
            conn.execute(f"DROP TABLE {table}")
        conn.execute("DROP TABLE library_previous_sites")
        conn.execute("ALTER TABLE catalog_settings RENAME TO workspaces")
        conn.execute("PRAGMA user_version=78")
    schema.ensure_schema(path)
    with Database(path) as db:
        assert db.library.sources() == []
        assert expected == {photo, picked}
        assert set(db.library.identities(db.library.relation([]))) == expected
        assert not db.library.contains(hidden)
        assert len(sites(db)) == 1
        site = sites(db)[0]
        assert site["destination"] == folder and site["previous"] == "Hand picked"
        assert _selection(db, site["source"]) == {photo, picked}
        assert _selection(db, {"saved_id": linked["id"]}) == {photo}
        with db.transaction():
            db.conn.execute("DELETE FROM workspace_photos")
            db.conn.execute("DELETE FROM workspace_folders")
        assert set(db.library.identities(db.library.relation([]))) == expected
        assert _selection(db, {"saved_id": linked["id"]}) == {photo}


@pytest.mark.parametrize("version", [79, 78])
def test_unfinished_multiple_local_copies_are_untouched(earlier_catalog, version):
    path, owners, _ = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.executemany("INSERT INTO local_workspaces(workspace_id,state) VALUES (?,'active')",
                         [(key,) for key in owners])
        conn.execute(f"PRAGMA user_version={version}")
    with pytest.raises(IncompatibleDatabaseError, match="local copies"):
        schema.ensure_schema(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == version
        assert conn.execute("SELECT count(*) FROM workspaces").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM local_workspaces").fetchone()[0] == 2


def test_local_copy_of_an_earlier_set_keeps_its_identity(earlier_catalog):
    path, (first, other), _ = earlier_catalog
    # ``other`` was opened last and survives; ``first`` owns the local copy.
    with sqlite3.connect(path) as conn:
        conn.execute("INSERT INTO local_workspaces(workspace_id,state) VALUES (?,'active')", (first,))
    with pytest.raises(IncompatibleDatabaseError, match="local copies"):
        schema.ensure_schema(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 79
        assert conn.execute("SELECT count(*) FROM workspaces").fetchone()[0] == 2
        assert conn.execute("SELECT workspace_id FROM local_workspaces").fetchall() == [(first,)]


def test_local_copy_of_the_surviving_set_upgrades(earlier_catalog):
    path, (_, other), _ = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.execute("INSERT INTO local_workspaces(workspace_id,state) VALUES (?,'active')", (other,))
    schema.ensure_schema(path)
    with Database(path) as db:
        assert [r[0] for r in db.conn.execute("SELECT workspace_id FROM local_workspaces")] == [other]


def test_pending_edits_keep_the_latest_intent_and_genuine_rename_pairs(earlier_catalog):
    path, (old, recent), (photo, second, _) = earlier_catalog
    with sqlite3.connect(path) as conn:
        conn.executemany("""INSERT INTO pending_changes
            (workspace_id,photo_id,change_type,value,change_token,created_at)
            VALUES (?,?,?,?,?,?)""", [
                (old, photo, "keyword_remove", "Bird", "stale", "2026-01-01"),
                (recent, photo, "keyword_add", "Bird", "new", "2026-01-02"),
                (old, second, "keyword_add", "Dove", "add", "2026-01-02"),
                (old, second, "keyword_remove", "Dove", "remove", "2026-01-03"),
                (recent, second, "keyword_remove", "Dove", "older", "2026-01-01"),
            ])
    schema.ensure_schema(path)
    with Database(path) as db:
        assert {r[0] for r in db.conn.execute("SELECT change_token FROM pending_changes WHERE change_token IS NOT NULL")} == {
            "new", "add", "remove"}
        assert db.conn.execute("SELECT count(*) FROM library_history WHERE kind='pending_changes'").fetchone()[0] == 6


def test_version_80_reconstructs_only_verified_library_imports_and_export_children(tmp_path):
    path = str(tmp_path / "catalog.db")
    parent = str(tmp_path / "drive")
    protected = str(tmp_path / "exports")
    child = str(tmp_path / "drive" / "site-export-today")
    with Database(path) as db, db.transaction():
        owner = db.catalog_key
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
        conn.execute("PRAGMA user_version=80")
    schema.ensure_schema(path)
    with Database(path) as db:
        assert db.catalog_key == owner
        assert db.import_reviews.library_import(recorded) == {pid}
        assert not db.import_reviews.library_import(changed)
        assert {protected, child} <= set(db.library.outputs())
        assert parent not in db.library.outputs()
        assert "library" in {r[1] for r in db.conn.execute("PRAGMA table_info(import_review_members)")}
