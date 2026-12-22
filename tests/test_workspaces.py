import json

import pytest
from services import (
    keyword_duplicates,
    keyword_tagging,
    moves_merge,
    photo_ingest,
    workspace_config,
    workspace_folders,
)


def test_database_creates_tables(db):
    tables = [r[0] for r in db.conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall()]
    assert "photos" in tables
    assert "catalog_settings" in tables


def test_workspace_tables_exist(db):
    tables = [r[0] for r in db.conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall()]
    assert "catalog_settings" in tables
    assert "workspace_folders" in tables


def test_collections_has_workspace_id(db):
    cols = [r[1] for r in db.conn.execute("PRAGMA table_info(collections)").fetchall()]
    assert "workspace_id" in cols


def test_pending_changes_has_workspace_id(db):
    cols = [r[1] for r in db.conn.execute("PRAGMA table_info(pending_changes)").fetchall()]
    assert "workspace_id" in cols


def test_workspace_folders(db):
    ws_id = db.catalog_key
    db.commit()
    folder_id = workspace_folders.add_folder(db, "/photos/kenya", name="kenya")
    workspace_folders.add_workspace_folder(db, ws_id, folder_id)
    folders = workspace_folders.get_workspace_folders(db, ws_id)
    assert len(folders) == 1
    assert folders[0]["id"] == folder_id


def test_workspace_folder_roots_hide_recursive_descendants(db):
    ws_id = db.catalog_key
    root_id = workspace_folders.add_folder(db, "/photos/usa/2026", name="2026")
    child_id = workspace_folders.add_folder(
        db, "/photos/usa/2026/2026-05-01",
        name="2026-05-01",
        parent_id=root_id,
    )
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, root_id)

    folders = {f["id"] for f in workspace_folders.get_workspace_folders(db, ws_id)}
    roots = workspace_folders.get_workspace_folder_roots(db, ws_id)

    assert root_id in folders
    assert child_id in folders
    assert [f["id"] for f in roots] == [root_id]


def test_workspace_root_materializes_existing_path_descendants(db):
    ws_id = db.catalog_key
    root_id = workspace_folders.add_folder(db, "/photos/usa/2026", name="2026")
    # Historical DBs can have path-descendant folders without parent_id.
    child_id = workspace_folders.add_folder(db, "/photos/usa/2026/2026-05-01", name="2026-05-01")
    photo_ingest.add_photo(db, child_id, "bird.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, root_id)

    folders = {f["id"] for f in workspace_folders.get_workspace_folders(db, ws_id)}
    roots = workspace_folders.get_workspace_folder_roots(db, ws_id)
    photos = db.photos.list_page()

    assert root_id in folders
    assert child_id in folders
    assert [f["id"] for f in roots] == [root_id]
    assert [p["filename"] for p in photos] == ["bird.jpg"]


def test_existing_folder_is_reparented_when_surrounding_root_is_added(db):
    """A standalone folder root should nest once its parent is known."""
    ws_id = db.catalog_key
    usa_id = workspace_folders.add_folder(db, "/photos/USA", name="USA")
    year_id = workspace_folders.add_folder(db, "/photos/USA/2026", name="2026")
    date_id = workspace_folders.add_folder(
        db, "/photos/USA/2026/2026-01-19",
        name="2026-01-19",
        parent_id=year_id,
    )
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, year_id)
    workspace_folders.add_workspace_folder(db, ws_id, usa_id)

    # A later scan/import walks the full parent chain and now knows 2026's
    # parent. Reusing the row must fill in the missing parent_id.
    assert workspace_folders.add_folder(
        db, "/photos/USA/2026",
        name="2026",
        parent_id=usa_id,
        workspace_root=False,
    ) == year_id

    tree = {f["id"]: f for f in db.folders.tree()}
    roots = [f for f in tree.values() if f["parent_id"] is None]

    assert [f["id"] for f in roots] == [usa_id]
    assert tree[year_id]["parent_id"] == usa_id
    assert tree[date_id]["parent_id"] == year_id


def test_database_repairs_parentless_folder_rows_on_open(tmp_path):
    """Existing databases with parentless path-children should self-heal."""
    from db import Database

    db_path = str(tmp_path / "test.db")
    seed = Database(db_path)
    ws_id = seed.catalog_key
    seed.conn.executemany(
        "INSERT INTO folders (id, path, name, parent_id) VALUES (?, ?, ?, ?)",
        [
            (101, "/photos/USA", "USA", None),
            (102, "/photos/USA/2026", "2026", None),
            (103, "/photos/USA/2026/2026-01-19", "2026-01-19", 102),
        ],
    )
    seed.conn.executemany(
        "INSERT INTO workspace_folders (workspace_id, folder_id, is_root) "
        "VALUES (?, ?, ?)",
        [
            (ws_id, 101, 1),
            (ws_id, 102, 0),
            (ws_id, 103, 0),
        ],
    )
    seed.conn.commit()
    seed.close()

    reopened = Database(db_path)
    reopened.verify_catalog_key(ws_id)
    try:
        tree = {f["id"]: f for f in reopened.folders.tree()}
    finally:
        reopened.close()

    assert tree[101]["parent_id"] is None
    assert tree[102]["parent_id"] == 101
    assert tree[103]["parent_id"] == 102


def test_workspace_root_hides_materialized_descendant_when_parent_has_photos(db):
    ws_id = db.catalog_key
    root_id = workspace_folders.add_folder(db, "/photos/usa/2026", name="2026")
    child_id = workspace_folders.add_folder(
        db, "/photos/usa/2026/2026-05-01",
        name="2026-05-01",
        parent_id=root_id,
    )
    photo_ingest.add_photo(db, root_id, "root.jpg", ".jpg", 1000, 1.0)
    photo_ingest.add_photo(db, child_id, "child.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, root_id)

    assert [f["id"] for f in workspace_folders.get_workspace_folder_roots(db, ws_id)] == [root_id]
    assert {p["filename"] for p in db.photos.list_page()} == {"root.jpg", "child.jpg"}


def test_workspace_folder_roots_report_subtree_photo_counts(db):
    ws_id = db.catalog_key
    # Root with no direct photos — all images live in subfolders. The
    # direct-only folders.photo_count would read 0 here.
    root_id = workspace_folders.add_folder(db, "/photos/usa", name="usa")
    child_a = workspace_folders.add_folder(db, "/photos/usa/2026", name="2026", parent_id=root_id)
    child_b = workspace_folders.add_folder(db, "/photos/usa/2025", name="2025", parent_id=root_id)
    photo_ingest.add_photo(db, child_a, "a1.jpg", ".jpg", 1000, 1.0)
    photo_ingest.add_photo(db, child_a, "a2.jpg", ".jpg", 1000, 1.0)
    photo_ingest.add_photo(db, child_b, "b1.jpg", ".jpg", 1000, 1.0)
    # A separate sibling root — its photos must not bleed into usa's count.
    other_root = workspace_folders.add_folder(db, "/photos/canada", name="canada")
    photo_ingest.add_photo(db, other_root, "c1.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, root_id)
    workspace_folders.add_workspace_folder(db, ws_id, other_root)

    counts = {
        f["path"]: f["workspace_photo_count"]
        for f in workspace_folders.get_workspace_folder_roots(db, ws_id)
    }
    assert counts["/photos/usa"] == 3
    assert counts["/photos/canada"] == 1


def test_workspace_root_materializes_windows_style_descendants(db):
    ws_id = db.catalog_key
    root_id = workspace_folders.add_folder(db, r"C:\photos\usa\2026", name="2026")
    child_id = workspace_folders.add_folder(
        db, r"C:\photos\usa\2026\2026-05-01",
        name="2026-05-01",
    )
    photo_ingest.add_photo(db, child_id, "bird.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, root_id)

    folders = {f["id"] for f in workspace_folders.get_workspace_folders(db, ws_id)}
    roots = workspace_folders.get_workspace_folder_roots(db, ws_id)
    photos = db.photos.list_page()

    assert root_id in folders
    assert child_id in folders
    assert [f["id"] for f in roots] == [root_id]
    assert [p["filename"] for p in photos] == ["bird.jpg"]


def test_workspace_root_materialization_is_case_sensitive(db):
    ws_id = db.catalog_key
    root_id = workspace_folders.add_folder(db, "/photos/USA/2026", name="2026", link_to_workspace=False)
    child_id = workspace_folders.add_folder(db, "/photos/USA/2026/2026-05-01", name="2026-05-01", link_to_workspace=False)
    other_id = workspace_folders.add_folder(db, "/photos/usa/2026/2026-05-02", name="2026-05-02", link_to_workspace=False)
    photo_ingest.add_photo(db, child_id, "bird.jpg", ".jpg", 1000, 1.0)
    photo_ingest.add_photo(db, other_id, "wrong-case.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, root_id)

    folders = {f["id"] for f in workspace_folders.get_workspace_folders(db, ws_id)}
    assert root_id in folders
    assert child_id in folders
    assert other_id not in folders
    assert {p["filename"] for p in db.photos.list_page()} == {"bird.jpg"}


def test_workspace_large_recursive_root_operations_chunk_sql_params(db):
    ws_id = db.catalog_key
    root_id = workspace_folders.add_folder(db, "/photos/big", name="big", link_to_workspace=False)
    for idx in range(1005):
        workspace_folders.add_folder(db, f"/photos/big/day-{idx:04d}", name=f"day-{idx:04d}", link_to_workspace=False)
    db.verify_catalog_key(ws_id)

    workspace_folders.add_workspace_folder(db, ws_id, root_id)

    assert len(workspace_folders.get_workspace_folders(db, ws_id)) == 1006
    assert [f["id"] for f in workspace_folders.get_workspace_folder_roots(db, ws_id)] == [root_id]

    workspace_folders.remove_workspace_folder_tree(db, ws_id, root_id)
    assert len(workspace_folders.get_workspace_folders(db, ws_id)) == 0


def test_materializing_workspace_descendants_invalidates_new_images_cache(db):
    ws_id = db.catalog_key
    db.commit()
    root_id = workspace_folders.add_folder(db, "/photos/usa/2026", name="2026", link_to_workspace=False)
    child_id = workspace_folders.add_folder(db, "/photos/usa/2026/day-1", name="day-1", link_to_workspace=False)

    db.conn.execute(
        """INSERT INTO workspace_folders (workspace_id, folder_id, is_root)
           VALUES (?, ?, 1)""",
        (ws_id, root_id),
    )
    db.conn.commit()
    db._new_images_cache.set(
        db._db_path, ws_id, {"new_count": 0, "per_root": [], "sample": []}
    )

    folders = {f["id"] for f in workspace_folders.get_workspace_folders(db, ws_id)}

    assert child_id in folders
    assert db._new_images_cache.get(db._db_path, ws_id) is None


def test_remove_workspace_folder(db):
    ws_id = db.catalog_key
    db.commit()
    folder_id = workspace_folders.add_folder(db, "/photos/kenya", name="kenya")
    workspace_folders.add_workspace_folder(db, ws_id, folder_id)
    workspace_folders.remove_workspace_folder(db, ws_id, folder_id)
    assert len(workspace_folders.get_workspace_folders(db, ws_id)) == 0


def test_remove_workspace_root_unlinks_descendants(db):
    ws_id = db.catalog_key
    root_id = workspace_folders.add_folder(db, "/photos/usa/2026", name="2026")
    child_id = workspace_folders.add_folder(
        db, "/photos/usa/2026/2026-05-01",
        name="2026-05-01",
        parent_id=root_id,
    )
    photo_ingest.add_photo(db, child_id, "bird.jpg", ".jpg", 1000, 1.0)

    workspace_folders.remove_workspace_folder_tree(db, ws_id, root_id)

    assert len(workspace_folders.get_workspace_folders(db, ws_id)) == 0
    assert db.photos.list_page() == []


@pytest.fixture
def db_with_workspace(db):
    """DB with a workspace, folder, and a photo ready for predictions."""
    ws_id = db.catalog_key
    db.commit()
    folder_id = workspace_folders.add_folder(db, "/photos", name="photos")
    workspace_folders.add_workspace_folder(db, ws_id, folder_id)
    photo_id = photo_ingest.add_photo(db, folder_id, "bird.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws_id)
    return db, ws_id, folder_id, photo_id


def test_add_collection_uses_workspace(db_with_workspace):
    db, ws_id, _, _ = db_with_workspace
    cid = db.collections.add("Flagged", '[{"field":"flag","op":"equals","value":"flagged"}]')
    db.commit()
    row = db.conn.execute(
        "SELECT workspace_id FROM collections WHERE id = ?", (cid,)
    ).fetchone()
    assert row["workspace_id"] == ws_id


def test_queue_change_uses_workspace(db_with_workspace):
    db, ws_id, _, photo_id = db_with_workspace
    db.pending_changes.queue(photo_id, "keyword_add", "Robin")
    db.commit()
    row = db.conn.execute(
        "SELECT workspace_id FROM pending_changes WHERE photo_id = ?", (photo_id,)
    ).fetchone()
    assert row["workspace_id"] == ws_id


def test_queue_change_dedup_within_workspace(db_with_workspace):
    db, ws_id, _, photo_id = db_with_workspace
    db.pending_changes.queue(photo_id, "keyword_add", "Robin")
    db.commit()
    db.pending_changes.queue(photo_id, "keyword_add", "Robin")
    db.commit()
    assert db.pending_changes.count() == 1


def test_job_history_workspace_id(db_with_workspace):
    from jobs import JobRunner
    db, ws_id, _, _ = db_with_workspace
    runner = JobRunner(db=db)

    # Start a job with workspace_id
    def noop(job):
        return {"ok": True}

    job_id = runner.start("test-job", noop, workspace_id=ws_id, pausable=False)

    # Wait for job to complete
    import sqlite3
    import time
    for _ in range(100):
        job = runner.get(job_id)
        if job and job["status"] in ("completed", "failed"):
            break
        time.sleep(0.05)
    assert job["status"] == "completed", f"Job did not complete: {job}"

    # Poll for persistence (written by background thread via separate connection)
    db_path = db.conn.execute("PRAGMA database_list").fetchone()[2]
    row = None
    for _ in range(50):
        conn = sqlite3.connect(db_path, timeout=5)
        row = conn.execute(
            "SELECT workspace_id FROM job_history WHERE id = ?", (job_id,)
        ).fetchone()
        conn.close()
        if row is not None:
            break
        time.sleep(0.05)

    # Verify workspace_id was persisted
    assert row is not None, "Job was not persisted to job_history"
    assert row[0] == ws_id, f"Expected workspace_id={ws_id}, got {row[0]}"


@pytest.fixture
def client(tmp_path, monkeypatch):
    """Flask test client with a fresh DB.

    Isolates $HOME and config paths to tmp_path so create_app's background
    species-marking pass doesn't read the developer's real
    ``~/.vireo/taxonomy.json``. Without this, the lazy
    ``from taxonomy import ...`` inside that helper freezes
    ``taxonomy.TAXONOMY_JSON_PATH`` to the real path on first import; later
    tests in ``vireo/tests/`` then load the real taxonomy via the cached
    module and unexpectedly retype "Cardinal" as a species.
    """
    import os
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "vireo"))
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    import models
    from app import create_app

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(models, "DEFAULT_MODELS_DIR", str(tmp_path / "vireo-models"))
    monkeypatch.setattr(models, "CONFIG_PATH", str(tmp_path / "models.json"))

    app = create_app(str(tmp_path / "test.db"))
    app.config["TESTING"] = True
    with app.test_client() as c:
        yield c


def test_api_workspace_folders(client):
    # Get folder tree first (need at least one folder)
    resp = client.get("/api/catalog")
    ws_id = resp.get_json()["id"]
    resp = client.get("/api/catalog/folders")
    assert resp.status_code == 200


def test_get_photos_scoped_to_workspace(db):
    """Photos from folders not in workspace are not returned."""
    ws = db.catalog_key
    db.commit()
    f1 = workspace_folders.add_folder(db, "/photos/kenya", name="kenya")
    f2 = workspace_folders.add_folder(db, "/photos/usa", name="usa", link_to_workspace=False)
    workspace_folders.add_workspace_folder(db, ws, f1)
    # f2 NOT linked to workspace
    photo_ingest.add_photo(db, f1, "lion.jpg", ".jpg", 1000, 1.0)
    photo_ingest.add_photo(db, f2, "eagle.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws)
    photos = db.photos.list_page(per_page=100)
    assert len(photos) == 1
    assert photos[0]["filename"] == "lion.jpg"


def test_count_photos_scoped_to_workspace(db):
    ws = db.catalog_key
    db.commit()
    f1 = workspace_folders.add_folder(db, "/photos/kenya", name="kenya")
    f2 = workspace_folders.add_folder(db, "/photos/usa", name="usa", link_to_workspace=False)
    workspace_folders.add_workspace_folder(db, ws, f1)
    photo_ingest.add_photo(db, f1, "lion.jpg", ".jpg", 1000, 1.0)
    photo_ingest.add_photo(db, f2, "eagle.jpg", ".jpg", 1000, 1.0)
    db.verify_catalog_key(ws)
    assert db.photos.count() == 1


def test_count_folders_scoped_to_workspace(db):
    ws = db.catalog_key
    db.commit()
    f1 = workspace_folders.add_folder(db, "/photos/kenya", name="kenya")
    f2 = workspace_folders.add_folder(db, "/photos/usa", name="usa", link_to_workspace=False)
    workspace_folders.add_workspace_folder(db, ws, f1)
    db.verify_catalog_key(ws)
    assert db.folders.count() == 1


def test_get_folder_tree_scoped_to_workspace(db):
    ws = db.catalog_key
    db.commit()
    f1 = workspace_folders.add_folder(db, "/photos/kenya", name="kenya")
    f2 = workspace_folders.add_folder(db, "/photos/usa", name="usa", link_to_workspace=False)
    workspace_folders.add_workspace_folder(db, ws, f1)
    db.verify_catalog_key(ws)
    folders = db.folders.tree()
    assert len(folders) == 1
    assert folders[0]["path"] == "/photos/kenya"


def test_count_keywords_empty_workspace(db):
    """A workspace with no photos returns 0 keywords."""
    ws = db.catalog_key
    db.commit()
    db.keywords.add("Robin")  # global keyword, no photos in this library
    db.commit()
    db.verify_catalog_key(ws)
    assert db.keywords.count() == 0


def test_keyword_tree_empty_workspace(db):
    """Empty workspace returns no keywords even if keywords exist globally."""
    ws = db.catalog_key
    db.commit()
    db.keywords.add("Robin")
    db.commit()
    db.verify_catalog_key(ws)
    tree = db.keyword_tree.get_tree()
    assert len(tree) == 0


def test_get_collection_photos_scoped_to_workspace_folders(db):
    """Collection should only return photos from workspace folders."""
    ws = db.catalog_key
    db.commit()
    f1 = workspace_folders.add_folder(db, "/photos/kenya", name="kenya")
    f2 = workspace_folders.add_folder(db, "/photos/usa", name="usa", link_to_workspace=False)
    workspace_folders.add_workspace_folder(db, ws, f1)
    p1 = photo_ingest.add_photo(db, f1, "lion.jpg", ".jpg", 1000, 1.0)
    p2 = photo_ingest.add_photo(db, f2, "eagle.jpg", ".jpg", 1000, 1.0)
    db.photo_review.set_rating(p1, 5)
    db.commit()
    db.conn.execute("UPDATE photos SET rating=5 WHERE id=?", (p2,))
    db.commit()
    db.verify_catalog_key(ws)
    cid = db.collections.add("High Rated", json.dumps([{"field": "rating", "op": ">=", "value": 4}]))
    db.commit()
    photos = db.collections.get_photos(cid, per_page=100)
    assert len(photos) == 1
    assert photos[0]["filename"] == "lion.jpg"


def test_get_workspace_active_labels_default_empty(db):
    """Workspace with no active_labels in config_overrides returns None."""
    ws = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws)
    assert workspace_config.get_workspace_active_labels(db) is None


def test_set_and_get_workspace_active_labels(db):
    """set/get workspace active labels round-trips through config_overrides."""
    ws = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws)
    paths = ["/home/user/.vireo/labels/ca-birds.txt", "/home/user/.vireo/labels/ca-reptiles.txt"]
    workspace_config.set_workspace_active_labels(db, paths)
    assert workspace_config.get_workspace_active_labels(db) == paths


def test_set_workspace_active_labels_preserves_other_overrides(db):
    """Setting active labels doesn't clobber other config_overrides."""
    ws = db.catalog_key
    db.catalog_settings.update(ws, config_overrides={"threshold": 0.5})
    db.commit()
    db.verify_catalog_key(ws)
    workspace_config.set_workspace_active_labels(db, ["/path/to/labels.txt"])
    result = workspace_config.get_workspace_active_labels(db)
    assert result == ["/path/to/labels.txt"]
    # Check threshold is still there
    overrides = json.loads(db.catalog_settings.get(ws)["config_overrides"])
    assert overrides["threshold"] == 0.5


def test_add_keyword_normalizes_stray_edge_quotes(db):
    """New keywords should not preserve accidental leading/trailing quote marks."""
    keyword_id = db.keywords.add("\u2018apapane'")
    db.commit()

    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (keyword_id,)
    ).fetchone()
    assert row["name"] == "apapane"
    assert db.keywords.add("apapane") == keyword_id


def test_add_keyword_preserves_leading_okina(db):
    """Modifier-letter okinas (U+02BB/U+02BC) are letters inside legitimate
    species names like \u02bbApapane and must not be stripped."""
    for name in ("\u02bbApapane", "\u02bcHawai\u02bbi", "\u02bbI\u02bbiwi"):
        keyword_id = db.keywords.add(name)
        db.commit()
        row = db.conn.execute(
            "SELECT name FROM keywords WHERE id = ?", (keyword_id,)
        ).fetchone()
        assert row["name"] == name, (
            f"okina stripped from {name!r} -> {row['name']!r}"
        )


def test_add_keyword_normalizes_acute_accent_edge_variant(db):
    """U+00B4 (ACUTE ACCENT) NFKC-decomposes to U+0020 U+0301, so unless it
    is stripped before NFKC runs, ``´apapane`` normalizes to a
    stranded leading combining acute (`́apapane`) that survives the
    post-NFKC strip and creates a nearly-invisible distinct keyword."""
    kid = db.keywords.add("´apapane")
    db.commit()

    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (kid,)
    ).fetchone()
    assert row["name"] == "apapane"
    assert db.keywords.add("apapane") == kid


def test_add_keyword_normalizes_acute_accent_with_leading_whitespace(db):
    """When an imported/synced XMP keyword has whitespace before U+00B4
    (e.g. `` ´apapane`` from an XMP element with pretty-printed text),
    the pre-NFKC edge-quote strip must still see the acute. Otherwise
    NFKC decomposes it to a leading combining mark U+0301 that survives
    the later strip and produces a nearly-invisible variant."""
    kid = db.keywords.add(" ´apapane")
    db.commit()

    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (kid,)
    ).fetchone()
    assert row["name"] == "apapane"
    assert db.keywords.add("apapane") == kid


def test_add_keyword_folds_internal_typographic_apostrophe(db):
    """A curly apostrophe inside a name must fold to ASCII U+0027.

    macOS smart-quote substitution, pasted iNaturalist common names, and
    label files all produce ``Say\u2019s phoebe``. Storing that verbatim
    left it invisibly distinct from ``Say's phoebe`` under SQLite
    ``COLLATE NOCASE``, so add_keyword inserted a SECOND species row and
    the Life List showed two cards with two lifer numbers for one bird.
    Folding in the storage form (not just the match key) keeps
    keyword_match_key in lockstep with the SQL dedupe.
    """
    kid = db.keywords.add("Say's phoebe", is_species=True)
    db.commit()

    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (kid,)
    ).fetchone()
    assert row["name"] == "Say's phoebe"
    # The curly variant must resolve to the SAME row, not insert a new one.
    assert db.keywords.add("Say\u2019s phoebe", is_species=True) == kid
    assert db.conn.execute(
        "SELECT COUNT(*) c FROM keywords WHERE name LIKE 'Say%phoebe'"
    ).fetchone()["c"] == 1


def test_add_keyword_folds_curly_apostrophe_when_curly_arrives_first(db):
    """Fold direction must not depend on insertion order."""
    kid = db.keywords.add("Cassin\u2019s kingbird", is_species=True)
    db.commit()

    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (kid,)
    ).fetchone()
    assert row["name"] == "Cassin's kingbird"
    assert db.keywords.add("Cassin's kingbird", is_species=True) == kid


def test_add_keyword_preserves_okina_against_apostrophe_folding(db):
    """U+02BB/U+02BC are Lm LETTERS in real species names and must survive
    the apostrophe fold even when they appear INSIDE a name (where the
    edge-quote strip does not reach)."""
    for name in ("Hawai\u02bbi \u02bbamakihi", "\u02bbI\u02bbiwi",
                 "Lili\u02bbuokalani Gardens", "Hawai\u02bci"):
        kid = db.keywords.add(name)
        db.commit()
        row = db.conn.execute(
            "SELECT name FROM keywords WHERE id = ?", (kid,)
        ).fetchone()
        assert row["name"] == name, (
            f"okina folded to apostrophe in {name!r} -> {row['name']!r}"
        )


def test_add_keyword_preserves_internal_acute_accent(db):
    """U+00B4 should be stripped only at the edges, not inside a keyword."""
    keyword_id = db.keywords.add("O\u00b4Brien")
    db.commit()

    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (keyword_id,)
    ).fetchone()
    assert row["name"] == "O\u00b4Brien"


def test_add_keyword_preserves_private_use_area_character(db):
    """U+E000 is a valid Private Use Area code point that users may include
    in a keyword. Prior implementations reserved it as an internal sentinel
    for U+00B4 protection, which meant a lone U+E000 in the input round-tripped
    as U+00B4 (data corruption)."""
    keyword_id = db.keywords.add("a\ue000b")
    db.commit()
    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (keyword_id,)
    ).fetchone()
    assert row["name"] == "a\ue000b"

    # A lone U+E000 keyword should also survive intact (no accidental
    # substitution to U+00B4 by the sentinel round-trip).
    keyword_id = db.keywords.add("\ue000")
    db.commit()
    row = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (keyword_id,)
    ).fetchone()
    assert row["name"] == "\ue000"


def test_merge_keyword_rewrites_pending_changes_to_dst_name(db):
    """When keyword rename/dedupe collapses a legacy variant into the clean
    spelling, any still-unsynced ``keyword_add``/``keyword_remove`` queued
    under the source name must be rewritten to the destination name so the
    next XMP sync writes/removes the canonical text instead of leaking the
    stray-quote spelling back into the sidecar."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos/a", name="a")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_a = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    pid_b = photo_ingest.add_photo(db, folder_id=fid, filename="b.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    db.conn.execute("INSERT INTO keywords (name) VALUES (?)", ("\u2018apapane",))
    db.conn.execute("INSERT INTO keywords (name) VALUES ('apapane')")
    db.conn.commit()
    quoted = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("\u2018apapane",)
    ).fetchone()[0]
    clean = db.conn.execute(
        "SELECT id FROM keywords WHERE name = 'apapane'"
    ).fetchone()[0]
    keyword_tagging.tag_photo(db, pid_a, quoted)
    keyword_tagging.tag_photo(db, pid_b, clean)
    db.commit()

    # Queue an unsynced keyword_add under the legacy spelling. Simulates a
    # tag applied before this normalization pass landed.
    db.pending_changes.queue(pid_a, "keyword_add", "\u2018apapane")
    db.commit()
    # Also queue a duplicate under the destination name so we exercise the
    # dedupe branch (the merge must drop the source row without producing
    # two identical pending entries).
    db.pending_changes.queue(pid_b, "keyword_add", "apapane")
    db.commit()
    db.pending_changes.queue(pid_b, "keyword_add", "\u2018apapane")
    db.commit()

    keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    add_values = sorted(
        (row["photo_id"], row["value"]) for row in db.conn.execute(
            """SELECT photo_id, value FROM pending_changes
               WHERE change_type = 'keyword_add'"""
        ).fetchall()
    )
    assert add_values == [(pid_a, "apapane"), (pid_b, "apapane")]


def test_add_keyword_rejects_name_that_normalizes_to_empty(db):
    """Input like `'` or `\"\"` is non-empty as raw text but normalizes to '',
    which would otherwise insert an invisible keyword row."""
    for empty in ("'", '"', "\u2018", "\u201c\u201d", "'\"'"):
        try:
            db.keywords.add(empty)
            db.commit()
        except ValueError:
            pass
        else:
            raise AssertionError(
                f"expected ValueError for name={empty!r}, none raised"
            )
    # No rows should have been inserted from the failed attempts.
    assert (
        db.conn.execute("SELECT COUNT(*) FROM keywords WHERE name = ''").fetchone()[0]
        == 0
    )


def test_merge_duplicate_keywords_normalizes_stray_edge_quotes(db):
    """Cleanup should collapse existing edge-quote variants to a clean spelling."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos/a", name="a")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_a = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    pid_b = photo_ingest.add_photo(db, folder_id=fid, filename="b.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    db.conn.execute("INSERT INTO keywords (name) VALUES (?)", ("\u2018apapane",))
    db.conn.execute("INSERT INTO keywords (name) VALUES ('apapane')")
    db.conn.commit()
    quoted = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("\u2018apapane",)
    ).fetchone()[0]
    clean = db.conn.execute(
        "SELECT id FROM keywords WHERE name = 'apapane'"
    ).fetchone()[0]
    keyword_tagging.tag_photo(db, pid_a, quoted)
    keyword_tagging.tag_photo(db, pid_b, clean)

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    assert merged == 1
    rows = db.conn.execute(
        "SELECT id, name FROM keywords WHERE name LIKE '%apapane'"
    ).fetchall()
    assert [(row["id"], row["name"]) for row in rows] == [(clean, "apapane")]
    tagged = {
        row["keyword_id"]
        for row in db.conn.execute(
            "SELECT keyword_id FROM photo_keywords WHERE photo_id IN (?, ?)",
            (pid_a, pid_b),
        ).fetchall()
    }
    assert tagged == {clean}


def test_merge_duplicate_keywords_retargets_species_curation_for_survivor_rename(db):
    """When cleanup canonicalizes the surviving keyword row from a legacy
    spelling to a clean one, ``photo_preferences`` and
    ``species_representatives`` (the highlights) rows keyed on the legacy
    string must follow. Otherwise a highlighted photo under the kept
    spelling silently drops out of the eligible/highlight queries (which
    compare ``sh.species``/``sr.species`` exact against ``k.name``) even
    though the tag itself was retained.
    """
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos/a", name="a")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_a = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    pid_b = photo_ingest.add_photo(db, folder_id=fid, filename="b.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    # Legacy variant is the only surviving row (no clean sibling), so
    # ``_normalize_keyword_row_name`` rewrites its ``name`` in place.
    db.conn.execute("INSERT INTO keywords (name) VALUES (?)", ("‘apapane",))
    db.conn.execute("INSERT INTO keywords (name) VALUES (?)", ("'apapane",))
    db.conn.commit()
    quoted = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("‘apapane",)
    ).fetchone()[0]
    ascii_variant = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("'apapane",)
    ).fetchone()[0]
    keyword_tagging.tag_photo(db, pid_a, quoted)
    keyword_tagging.tag_photo(db, pid_b, ascii_variant)
    db.commit()

    # Seed curation under the legacy spelling: a life-list preference and
    # the highlight itself. The keep_id will end up being one of these rows
    # and must carry its curation with it when the name is canonicalized.
    db.conn.execute(
        """INSERT INTO photo_preferences
              (workspace_id, purpose, species, photo_id,
               created_at, updated_at)
           VALUES (?, 'representative', ?, ?, datetime('now'), datetime('now'))""",
        (ws, "‘apapane", pid_a),
    )
    db.conn.execute(
        """INSERT INTO species_representatives
              (species, photo_id, selected_order,
               created_at, updated_at)
           VALUES (?, ?, 1, datetime('now'), datetime('now'))""",
        ("‘apapane", pid_a),
    )
    db.conn.commit()

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    assert merged == 1
    # Surviving keyword row was canonicalized to the clean spelling.
    remaining = db.conn.execute(
        "SELECT name FROM keywords WHERE name LIKE '%apapane'"
    ).fetchall()
    assert [row["name"] for row in remaining] == ["apapane"]

    # Both curation tables must now key the row on the clean
    # spelling — no rows left under the legacy spelling, and each
    # migrated entry preserved its photo association.
    pref = db.conn.execute(
        "SELECT species, purpose, photo_id FROM photo_preferences"
    ).fetchall()
    assert [(row["species"], row["purpose"], row["photo_id"]) for row in pref] == [
        ("apapane", "representative", pid_a),
    ]
    rep = db.conn.execute(
        "SELECT species, photo_id FROM species_representatives"
    ).fetchall()
    assert [(row["species"], row["photo_id"]) for row in rep] == [
        ("apapane", pid_a),
    ]


def test_merge_duplicate_keywords_retargets_species_curation_when_source_merges_into_clean_survivor(db):
    """When the SURVIVOR is already clean (so ``_normalize_keyword_row_name``
    no-ops) and a legacy source with its own species curation gets merged
    into it, ``_merge_keyword_into`` must retarget ``photo_preferences``
    and ``species_representatives`` (the highlights) from the source
    spelling onto the survivor's spelling. Without this the tag itself
    moves to the surviving row but the curation rows stay keyed to a
    keyword name the DB no longer has -- the eligible highlight/life-list
    queries compare ``sh.species``/``sr.species`` exact against
    ``keywords.name``, so the user's curated picks drop out of the UI
    even though the tag was retained.
    """
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos/a", name="a")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_survivor = photo_ingest.add_photo(db, folder_id=fid, filename="s.jpg", extension=".jpg",
                                file_size=100, file_mtime=1.0)
    pid_legacy = photo_ingest.add_photo(db, folder_id=fid, filename="l.jpg", extension=".jpg",
                              file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    # Survivor is already clean; a separate legacy taxonomy row will be
    # merged into it. The pass sorts (is_dirty, id) so ``apapane`` wins as
    # the keep row while ``‘apapane`` becomes the source of the merge.
    db.conn.execute(
        "INSERT INTO keywords (name, type, is_species) VALUES (?, 'taxonomy', 1)",
        ("apapane",),
    )
    db.conn.execute(
        "INSERT INTO keywords (name, type, is_species) VALUES (?, 'taxonomy', 1)",
        ("‘apapane",),
    )
    db.conn.commit()
    survivor_id = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("apapane",)
    ).fetchone()[0]
    legacy_id = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("‘apapane",)
    ).fetchone()[0]
    keyword_tagging.tag_photo(db, pid_survivor, survivor_id)
    keyword_tagging.tag_photo(db, pid_legacy, legacy_id)
    db.commit()

    # Curation keyed on the legacy source spelling for the photo tagged with
    # the legacy row. After the merge the tag moves to ``survivor_id`` /
    # ``apapane`` but the highlight/life-list queries only match rows whose
    # species text equals the surviving ``keywords.name`` -- so without the
    # retarget these rows silently drop out of the UI.
    db.conn.execute(
        """INSERT INTO photo_preferences
              (workspace_id, purpose, species, photo_id,
               created_at, updated_at)
           VALUES (?, 'life_list', ?, ?, datetime('now'), datetime('now'))""",
        (ws, "‘apapane", pid_legacy),
    )
    db.conn.execute(
        """INSERT INTO species_representatives
              (species, photo_id, selected_order,
               created_at, updated_at)
           VALUES (?, ?, 1, datetime('now'), datetime('now'))""",
        ("‘apapane", pid_legacy),
    )
    db.conn.commit()

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    assert merged == 1
    # Survivor keeps its clean name; the legacy source row was deleted.
    kw_rows = db.conn.execute(
        "SELECT id, name FROM keywords WHERE name LIKE '%apapane' ORDER BY id"
    ).fetchall()
    assert [(row["id"], row["name"]) for row in kw_rows] == [
        (survivor_id, "apapane"),
    ]
    # The legacy photo's species tag moved onto the surviving id.
    tag_ids = {
        row["keyword_id"]
        for row in db.conn.execute(
            "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?",
            (pid_legacy,),
        ).fetchall()
    }
    assert survivor_id in tag_ids
    assert legacy_id not in tag_ids

    # Both curation tables are now keyed on the surviving clean
    # spelling. Nothing left under the legacy source spelling.
    pref = db.conn.execute(
        "SELECT species, purpose, photo_id FROM photo_preferences"
    ).fetchall()
    assert [(row["species"], row["purpose"], row["photo_id"]) for row in pref] == [
        ("apapane", "life_list", pid_legacy),
    ]
    rep = db.conn.execute(
        "SELECT species, photo_id FROM species_representatives"
    ).fetchall()
    assert [(row["species"], row["photo_id"]) for row in rep] == [
        ("apapane", pid_legacy),
    ]


def test_merge_duplicate_keywords_does_not_fold_distinct_non_ascii(db):
    """``keyword_match_key`` must use ``str.lower()``, not ``str.casefold()``.

    ``str.casefold()`` folds ``ß`` to ``ss``, so ``"Maße".casefold() ==
    "Masse".casefold() == "masse"``. If cleanup grouped on that key, it
    would silently retag and delete one of two distinct German keywords
    even though ``add_keyword()`` and the table constraints treat them as
    distinct — a data-loss regression. Using ``str.lower()`` (which
    leaves ``ß`` alone, matching SQLite's ASCII ``COLLATE NOCASE``) keeps
    them as separate keywords.
    """
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos/a", name="a")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_a = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    pid_b = photo_ingest.add_photo(db, folder_id=fid, filename="b.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    masse_id = db.keywords.add("Masse")
    masze_id = db.keywords.add("Maße")
    db.commit()
    assert masse_id != masze_id
    keyword_tagging.tag_photo(db, pid_a, masse_id)
    keyword_tagging.tag_photo(db, pid_b, masze_id)

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    assert merged == 0
    remaining = {
        row["id"]: row["name"] for row in db.conn.execute(
            "SELECT id, name FROM keywords WHERE id IN (?, ?)",
            (masse_id, masze_id),
        ).fetchall()
    }
    assert remaining == {masse_id: "Masse", masze_id: "Maße"}
    tagged = {
        (row["photo_id"], row["keyword_id"])
        for row in db.conn.execute(
            "SELECT photo_id, keyword_id FROM photo_keywords "
            "WHERE photo_id IN (?, ?)",
            (pid_a, pid_b),
        ).fetchall()
    }
    assert tagged == {(pid_a, masse_id), (pid_b, masze_id)}


def test_merge_duplicate_keywords_does_not_fold_non_ascii_case_pairs(db):
    """``keyword_match_key`` must ignore non-ASCII case pairs.

    ``"Éclair".lower() == "éclair"`` in Python, but SQLite's
    ``LOWER()``/``COLLATE NOCASE`` used by ``add_keyword()`` is
    ASCII-only and treats them as distinct. If cleanup grouped on
    ``str.lower()``, the merge path would silently retag and delete one
    of two distinct keywords that ``add_keyword()`` kept separate.
    """
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos/a", name="a")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_a = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    pid_b = photo_ingest.add_photo(db, folder_id=fid, filename="b.jpg", extension=".jpg",
                         file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    upper_id = db.keywords.add("Éclair")
    lower_id = db.keywords.add("éclair")
    db.commit()
    assert upper_id != lower_id
    keyword_tagging.tag_photo(db, pid_a, upper_id)
    keyword_tagging.tag_photo(db, pid_b, lower_id)

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    assert merged == 0
    remaining = {
        row["id"]: row["name"] for row in db.conn.execute(
            "SELECT id, name FROM keywords WHERE id IN (?, ?)",
            (upper_id, lower_id),
        ).fetchall()
    }
    assert remaining == {upper_id: "Éclair", lower_id: "éclair"}
    tagged = {
        (row["photo_id"], row["keyword_id"])
        for row in db.conn.execute(
            "SELECT photo_id, keyword_id FROM photo_keywords "
            "WHERE photo_id IN (?, ?)",
            (pid_a, pid_b),
        ).fetchall()
    }
    assert tagged == {(pid_a, upper_id), (pid_b, lower_id)}


def test_merge_duplicate_keywords_respects_parent_and_type(db):
    """Same-name keywords under different parents (Springfield, IL vs MO) or
    with different types are distinct by design and must NOT merge; only
    case-variants in the same (parent, type) slot are duplicates."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos", name="photos")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                       file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    db.conn.execute("INSERT INTO keywords (name, type) VALUES ('Illinois', 'location')")
    db.conn.execute("INSERT INTO keywords (name, type) VALUES ('Missouri', 'location')")
    il = db.conn.execute("SELECT id FROM keywords WHERE name='Illinois'").fetchone()[0]
    mo = db.conn.execute("SELECT id FROM keywords WHERE name='Missouri'").fetchone()[0]
    db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('Springfield', ?, 'location')", (il,))
    db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('Springfield', ?, 'location')", (mo,))
    # Same name, same NULL parent, different type — also distinct
    db.conn.execute("INSERT INTO keywords (name, type) VALUES ('Macro', 'genre')")
    db.conn.execute("INSERT INTO keywords (name, type) VALUES ('macro', 'general')")
    db.conn.commit()

    for row in db.conn.execute(
        "SELECT id FROM keywords WHERE name IN ('Springfield', 'Macro', 'macro')"
    ).fetchall():
        keyword_tagging.tag_photo(db, pid, row[0])
        db.commit()

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()
    assert merged == 0

    assert db.conn.execute(
        "SELECT COUNT(*) FROM keywords WHERE name = 'Springfield'"
    ).fetchone()[0] == 2
    assert db.conn.execute(
        "SELECT COUNT(*) FROM keywords WHERE LOWER(name) = 'macro'"
    ).fetchone()[0] == 2


def test_merge_duplicate_keywords_preserves_species_bearing_general_homonym(db):
    """A legacy species-bearing general and an ordinary general homonym
    share name/parent/type but not semantics. Manual cleanup must not merge
    them and spread the species flag to photos carrying the ordinary tag.
    """
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos", name="photos")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_species = photo_ingest.add_photo(
        db, folder_id=fid, filename="species.jpg", extension=".jpg",
        file_size=100, file_mtime=1.0,
    )
    pid_plain = photo_ingest.add_photo(
        db, folder_id=fid, filename="plain.jpg", extension=".jpg",
        file_size=100, file_mtime=1.0,
    )
    db.verify_catalog_key(ws)
    species_id = db.conn.execute(
        "INSERT INTO keywords (name, type, is_species) "
        "VALUES ('Robin', 'general', 1)"
    ).lastrowid
    plain_id = db.conn.execute(
        "INSERT INTO keywords (name, type, is_species) "
        "VALUES ('robin', 'general', 0)"
    ).lastrowid
    db.conn.commit()
    keyword_tagging.tag_photo(db, pid_species, species_id)
    keyword_tagging.tag_photo(db, pid_plain, plain_id)
    db.commit()

    assert keyword_duplicates.merge_duplicate_keywords(db) == 0
    rows = db.conn.execute(
        "SELECT id, is_species FROM keywords WHERE id IN (?, ?) ORDER BY id",
        (species_id, plain_id),
    ).fetchall()
    assert [(r["id"], r["is_species"]) for r in rows] == [
        (species_id, 1),
        (plain_id, 0),
    ]
    assert db.conn.execute(
        "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?",
        (pid_plain,),
    ).fetchone()["keyword_id"] == plain_id


def test_merge_duplicate_keywords_reparents_children(db):
    """A duplicate with child keywords merges without tripping the
    keywords.parent_id FK; children move to the survivor, and a follow-up
    pass collapses children that became same-parent case-duplicates.
    Only the leaves are photo-tagged — XMP import never tags ancestors —
    so the untagged Birds/birds parents must still be found via the
    descendant walk."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos", name="photos")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                       file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    # Case-duplicate parents, each with a case-duplicate child chain
    db.conn.execute("INSERT INTO keywords (name) VALUES ('Birds')")
    db.conn.execute("INSERT INTO keywords (name) VALUES ('birds')")
    upper = db.conn.execute("SELECT id FROM keywords WHERE name='Birds'").fetchone()[0]
    lower = db.conn.execute("SELECT id FROM keywords WHERE name='birds'").fetchone()[0]
    db.conn.execute("INSERT INTO keywords (name, parent_id) VALUES ('Heron', ?)", (upper,))
    db.conn.execute("INSERT INTO keywords (name, parent_id) VALUES ('heron', ?)", (lower,))
    db.conn.commit()

    # Tag only the leaves, mirroring _import_keywords_for_photo
    for row in db.conn.execute(
        "SELECT id FROM keywords WHERE LOWER(name) = 'heron'"
    ).fetchall():
        keyword_tagging.tag_photo(db, pid, row[0])
        db.commit()

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()
    assert merged == 2  # Birds/birds, then Heron/heron once same-parent

    birds = db.conn.execute(
        "SELECT id FROM keywords WHERE LOWER(name) = 'birds'"
    ).fetchall()
    herons = db.conn.execute(
        "SELECT id, parent_id FROM keywords WHERE LOWER(name) = 'heron'"
    ).fetchall()
    assert len(birds) == 1 and len(herons) == 1
    assert herons[0]["parent_id"] == birds[0]["id"]
    # Photo keeps its leaf association, now on the surviving heron
    tagged = {r[0] for r in db.conn.execute(
        "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?", (pid,)
    ).fetchall()}
    assert tagged == {herons[0]["id"]}


def test_merge_duplicate_keywords_merges_exact_name_children(db):
    """When duplicate parents both have a child with the exact same name,
    the UNIQUE(name, parent_id) clash on reparenting means the child is a
    duplicate of the survivor's sibling — it must merge into it (keeping
    its photo associations), not get renamed to 'Heron (id-N)'."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos", name="photos")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid1 = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                        file_size=100, file_mtime=1.0)
    pid2 = photo_ingest.add_photo(db, folder_id=fid, filename="b.jpg", extension=".jpg",
                        file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    # Case-duplicate parents, each with an exact-same-name child
    db.conn.execute("INSERT INTO keywords (name) VALUES ('Birds')")
    db.conn.execute("INSERT INTO keywords (name) VALUES ('birds')")
    upper = db.conn.execute("SELECT id FROM keywords WHERE name='Birds'").fetchone()[0]
    lower = db.conn.execute("SELECT id FROM keywords WHERE name='birds'").fetchone()[0]
    db.conn.execute("INSERT INTO keywords (name, parent_id) VALUES ('Heron', ?)", (upper,))
    db.conn.execute("INSERT INTO keywords (name, parent_id) VALUES ('Heron', ?)", (lower,))
    h1 = db.conn.execute(
        "SELECT id FROM keywords WHERE name='Heron' AND parent_id=?", (upper,)).fetchone()[0]
    h2 = db.conn.execute(
        "SELECT id FROM keywords WHERE name='Heron' AND parent_id=?", (lower,)).fetchone()[0]
    db.conn.commit()

    keyword_tagging.tag_photo(db, pid1, h1)
    keyword_tagging.tag_photo(db, pid2, h2)

    merged = keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()
    assert merged == 2  # birds into Birds, then its Heron into Birds' Heron

    herons = db.conn.execute(
        "SELECT id, name, parent_id FROM keywords WHERE name LIKE 'Heron%'"
    ).fetchall()
    assert len(herons) == 1
    assert herons[0]["name"] == "Heron"  # no 'Heron (id-N)' mangling
    assert herons[0]["parent_id"] == upper
    # Both photos' associations converge on the surviving Heron
    for pid in (pid1, pid2):
        tagged = {r[0] for r in db.conn.execute(
            "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?", (pid,)
        ).fetchall()}
        assert tagged == {herons[0]["id"]}


def test_merge_duplicate_keywords_handles_stale_group_after_parent_merge(db):
    """A pass that contains both duplicate parents AND duplicate children
    under those parents must not crash when the parent merge recursively
    deletes one of the child group's ids. Without checking that each
    group's keep_id still exists, the loop would UPDATE photo_keywords
    toward a non-existent FK target and trip an IntegrityError."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos", name="photos")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                       file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    # Parents: Birds (keep) and birds (dup). Birds already has a Heron
    # child; birds has both 'Heron' and 'heron' children — these form
    # their own duplicate group under birds, and the parent merge will
    # collapse 'Heron@birds' into 'Heron@Birds' before that group is
    # processed.
    db.conn.execute("INSERT INTO keywords (name) VALUES ('Birds')")
    db.conn.execute("INSERT INTO keywords (name) VALUES ('birds')")
    upper = db.conn.execute("SELECT id FROM keywords WHERE name='Birds'").fetchone()[0]
    lower = db.conn.execute("SELECT id FROM keywords WHERE name='birds'").fetchone()[0]
    db.conn.execute("INSERT INTO keywords (name, parent_id) VALUES ('Heron', ?)", (upper,))
    db.conn.execute("INSERT INTO keywords (name, parent_id) VALUES ('Heron', ?)", (lower,))
    db.conn.execute("INSERT INTO keywords (name, parent_id) VALUES ('heron', ?)", (lower,))
    db.conn.commit()

    for row in db.conn.execute(
        "SELECT id FROM keywords WHERE LOWER(name) = 'heron'"
    ).fetchall():
        keyword_tagging.tag_photo(db, pid, row[0])
        db.commit()

    # Keep every child in the same species-bearing slot; this test exercises
    # stale recursive groups, not the distinct species/plain homonym boundary.
    # Location metadata carried only by the duplicate must still fold into
    # the survivor instead of being deleted with it.
    db.conn.execute(
        "UPDATE keywords SET is_species = 1 WHERE LOWER(name) = 'heron'"
    )
    db.conn.execute(
        "UPDATE keywords SET latitude = -33.9, longitude = 18.4 "
        "WHERE name = 'heron' AND parent_id = ?", (lower,))
    db.conn.commit()

    # Must not raise; converges to one Birds with one Heron child.
    keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    birds = db.conn.execute(
        "SELECT id FROM keywords WHERE LOWER(name) = 'birds'"
    ).fetchall()
    herons = db.conn.execute(
        "SELECT id, parent_id, is_species, latitude, longitude "
        "FROM keywords WHERE LOWER(name) = 'heron'"
    ).fetchall()
    assert len(birds) == 1
    assert len(herons) == 1
    assert herons[0]["parent_id"] == birds[0]["id"]
    assert herons[0]["is_species"] == 1
    assert herons[0]["latitude"] == -33.9
    assert herons[0]["longitude"] == 18.4
    tagged = {r[0] for r in db.conn.execute(
        "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?", (pid,)
    ).fetchall()}
    assert tagged == {herons[0]["id"]}


def test_merge_duplicate_keywords_preserves_differently_typed_children(db):
    """A child name-collision on reparent is only a duplicate when both
    children share a type. With 'Birds > Macro' (general) under one parent
    and 'birds > Macro' (genre) under its case-duplicate, the parent merge
    triggers a UNIQUE(name, parent_id) clash on the migrating Macro. The
    dedup boundary is (LOWER(name), parent_id, type), so these aren't
    duplicates; the migrating one must be preserved (disambiguated by
    name), not silently merged into a different-type sibling — that would
    retag photos across the type boundary and drop one typed keyword."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos", name="photos")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid_general = photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                               file_size=100, file_mtime=1.0)
    pid_genre = photo_ingest.add_photo(db, folder_id=fid, filename="b.jpg", extension=".jpg",
                             file_size=100, file_mtime=1.0)
    db.verify_catalog_key(ws)

    db.conn.execute("INSERT INTO keywords (name) VALUES ('Birds')")
    db.conn.execute("INSERT INTO keywords (name) VALUES ('birds')")
    upper = db.conn.execute("SELECT id FROM keywords WHERE name='Birds'").fetchone()[0]
    lower = db.conn.execute("SELECT id FROM keywords WHERE name='birds'").fetchone()[0]
    db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('Macro', ?, 'general')",
        (upper,),
    )
    db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('Macro', ?, 'genre')",
        (lower,),
    )
    m_general = db.conn.execute(
        "SELECT id FROM keywords WHERE name='Macro' AND parent_id=?", (upper,)
    ).fetchone()[0]
    m_genre = db.conn.execute(
        "SELECT id FROM keywords WHERE name='Macro' AND parent_id=?", (lower,)
    ).fetchone()[0]
    db.conn.commit()

    keyword_tagging.tag_photo(db, pid_general, m_general)
    keyword_tagging.tag_photo(db, pid_genre, m_genre)

    keyword_duplicates.merge_duplicate_keywords(db)
    db.commit()

    # Birds/birds collapsed to one parent.
    birds = db.conn.execute(
        "SELECT id FROM keywords WHERE LOWER(name) = 'birds'"
    ).fetchall()
    assert len(birds) == 1
    assert birds[0]["id"] == upper

    # Both typed Macros survive under the survivor parent; the migrating
    # one was disambiguated rather than merged across the type boundary.
    macros = db.conn.execute(
        "SELECT id, name, parent_id, type FROM keywords WHERE LOWER(name) LIKE 'macro%' "
        "ORDER BY type"
    ).fetchall()
    assert len(macros) == 2
    assert {m["parent_id"] for m in macros} == {upper}
    assert {m["type"] for m in macros} == {"general", "genre"}
    # The original general Macro keeps its name; the migrating genre Macro
    # was disambiguated with an id suffix.
    by_type = {m["type"]: m for m in macros}
    assert by_type["general"]["id"] == m_general
    assert by_type["general"]["name"] == "Macro"
    assert by_type["genre"]["id"] == m_genre
    assert by_type["genre"]["name"] == f"Macro (id-{m_genre})"

    # Each photo's association sticks to its own type — neither got
    # silently retagged onto the other-type Macro.
    general_tags = {r[0] for r in db.conn.execute(
        "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?", (pid_general,)
    ).fetchall()}
    genre_tags = {r[0] for r in db.conn.execute(
        "SELECT keyword_id FROM photo_keywords WHERE photo_id = ?", (pid_genre,)
    ).fetchall()}
    assert general_tags == {m_general}
    assert genre_tags == {m_genre}


def test_empty_workspace_labels_does_not_fallback_to_global(db):
    """An explicit empty active_labels [] should NOT fall back to global labels."""
    ws = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws)
    workspace_config.set_workspace_active_labels(db, [])  # explicitly no labels

    result = workspace_config.get_workspace_active_labels(db)
    assert result == []  # should be empty list, not None

    # Simulate what _load_labels does: ws_labels is not None should be True
    ws_labels = workspace_config.get_workspace_active_labels(db)
    assert ws_labels is not None  # must distinguish [] from None


def test_keyword_tree_includes_ancestors(db):
    """get_keyword_tree includes untagged ancestor keywords so hierarchy is navigable."""
    ws = db.catalog_key
    db.commit()
    fid = workspace_folders.add_folder(db, "/photos/h", name="h")
    workspace_folders.add_workspace_folder(db, ws, fid)
    pid = photo_ingest.add_photo(db, folder_id=fid, filename="h.jpg", extension=".jpg",
                       file_size=100, file_mtime=1.0)

    # Create hierarchy: Birds > Raptors > Red-tailed Hawk
    birds = db.keywords.add("Birds")
    raptors = db.keywords.add("Raptors", parent_id=birds)
    hawk = db.keywords.add("Red-tailed Hawk", parent_id=raptors)

    # Only tag the leaf (mimics scanner behavior)
    keyword_tagging.tag_photo(db, pid, hawk)
    db.commit()

    db.verify_catalog_key(ws)
    tree = db.keyword_tree.get_tree()
    names = {kw["name"] for kw in tree}
    assert "Red-tailed Hawk" in names
    assert "Raptors" in names  # ancestor must be included
    assert "Birds" in names    # root ancestor must be included


def test_archive_merge_preserves_narrower_workspace_root(db):
    """Merging into a broad archive must not widen an already-scoped workspace."""
    ws_id = db.catalog_key
    db.commit()

    # Existing archive rows are globally known from another workspace/history,
    # but this workspace is intentionally rooted only at the 2026 subtree.
    archive_id = workspace_folders.add_folder(db, "/archive/USA", name="USA", link_to_workspace=False)
    year_id = workspace_folders.add_folder(db, "/archive/USA/2026", name="2026", link_to_workspace=False)
    old_year_id = workspace_folders.add_folder(
        db, "/archive/USA/2020",
        name="2020",
        parent_id=archive_id,
        link_to_workspace=False,
    )
    photo_ingest.add_photo(db, old_year_id, "old.jpg", ".jpg", 1000, 1.0)

    db.verify_catalog_key(ws_id)
    workspace_folders.add_workspace_folder(db, ws_id, year_id)
    db.conn.executemany(
        """INSERT INTO workspace_folders (workspace_id, folder_id, is_root)
           VALUES (?, ?, 0)""",
        [(ws_id, archive_id), (ws_id, old_year_id)],
    )
    db.conn.commit()

    # Staging mirrors local-processing imports: the broad staging folder is
    # just the archive shell; the touched dated leaf is the user-facing import
    # root while it is still in staging.
    staged_archive_id = workspace_folders.add_folder(
        db, "/staging/job/USA",
        name="USA",
        workspace_root=False,
    )
    staged_year_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2026",
        name="2026",
        parent_id=staged_archive_id,
        workspace_root=False,
    )
    staged_leaf_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2026/2026-07-02",
        name="2026-07-02",
        parent_id=staged_year_id,
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_leaf_id, "new.jpg", ".jpg", 1000, 2.0)
    staged_other_year_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2027",
        name="2027",
        parent_id=staged_archive_id,
        workspace_root=False,
    )
    staged_other_leaf_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2027/2027-01-01",
        name="2027-01-01",
        parent_id=staged_other_year_id,
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_other_leaf_id, "future.jpg", ".jpg", 1000, 3.0)
    db._new_images_cache.set(
        db._db_path,
        ws_id,
        {"new_count": 99, "files": []},
    )

    result = moves_merge.merge_staged_tree_into_archive(db, staged_archive_id, "/archive/USA")

    assert result["new_photos"] == 2
    assert db._new_images_cache.get(db._db_path, ws_id) is None
    root_paths = {
        r["path"] for r in workspace_folders.get_workspace_folder_roots(db, ws_id)
    }
    assert root_paths == {"/archive/USA/2026", "/archive/USA/2027/2027-01-01"}

    archive_link = db.conn.execute(
        """SELECT is_root FROM workspace_folders
           WHERE workspace_id = ? AND folder_id = ?""",
        (ws_id, archive_id),
    ).fetchone()
    assert archive_link is None

    old_year_link = db.conn.execute(
        """SELECT 1 FROM workspace_folders
           WHERE workspace_id = ? AND folder_id = ?""",
        (ws_id, old_year_id),
    ).fetchone()
    assert old_year_link is None

    new_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN folders f ON f.id = p.folder_id
           JOIN workspace_folders wf ON wf.folder_id = f.id
          WHERE wf.workspace_id = ? AND f.path = ?""",
        (ws_id, "/archive/USA/2026/2026-07-02"),
    ).fetchone()
    assert new_photo["filename"] == "new.jpg"

    old_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN workspace_folders wf ON wf.folder_id = p.folder_id
          WHERE wf.workspace_id = ? AND p.filename = ?""",
        (ws_id, "old.jpg"),
    ).fetchone()
    assert old_photo is None

    future_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN workspace_folders wf ON wf.folder_id = p.folder_id
          WHERE wf.workspace_id = ? AND p.filename = ?""",
        (ws_id, "future.jpg"),
    ).fetchone()
    assert future_photo["filename"] == "future.jpg"


def test_archive_merge_scoped_root_invalidates_new_images_cache(db):
    """Scoped-root merges must flush a stale new-images cache after commit.

    The scoped-root branch skips ``add_workspace_folder`` for the broad
    archive base; ``_prune_...`` and ``_materialize_...`` only invalidate
    when they actually change rows. In the shape below both are no-ops, so
    the only workspace-membership writes come from the reconciliation
    loop's ``_add_workspace_folder_no_commit`` — which does not invalidate.
    Without the post-commit invalidation a cache entry set between the
    rsync copy and reconciliation would keep reporting the just-imported
    files as "new" until the TTL expired.
    """
    ws_id = db.catalog_key
    db.commit()

    archive_id = workspace_folders.add_folder(db, "/archive/USA", name="USA", link_to_workspace=False)
    year_id = workspace_folders.add_folder(db, "/archive/USA/2026", name="2026", link_to_workspace=False)

    db.verify_catalog_key(ws_id)
    workspace_folders.add_workspace_folder(db, ws_id, year_id)

    staged_archive_id = workspace_folders.add_folder(
        db, "/staging/job/USA",
        name="USA",
        workspace_root=False,
    )
    staged_year_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2026",
        name="2026",
        parent_id=staged_archive_id,
        workspace_root=False,
    )
    staged_leaf_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2026/2026-07-02",
        name="2026-07-02",
        parent_id=staged_year_id,
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_leaf_id, "new.jpg", ".jpg", 1000, 2.0)

    db._new_images_cache.set(
        db._db_path, ws_id, {"new_count": 0, "per_root": [], "sample": []}
    )

    moves_merge.merge_staged_tree_into_archive(db, staged_archive_id, "/archive/USA")

    assert db._new_images_cache.get(db._db_path, ws_id) is None


def test_archive_merge_new_path_preserves_narrower_workspace_root(db):
    """Merging to a new archive path must not root a broader known ancestor."""
    ws_id = db.catalog_key
    db.commit()

    archive_id = workspace_folders.add_folder(db, "/archive/USA", name="USA", link_to_workspace=False)
    year_id = workspace_folders.add_folder(
        db, "/archive/USA/2026",
        name="2026",
        parent_id=archive_id,
        link_to_workspace=False,
    )
    workspace_folders.add_folder(
        db, "/archive/USA/2020",
        name="2020",
        parent_id=archive_id,
        link_to_workspace=False,
    )

    db.verify_catalog_key(ws_id)
    workspace_folders.add_workspace_folder(db, ws_id, year_id)

    staged_year_id = workspace_folders.add_folder(
        db, "/staging/job/2027",
        name="2027",
        workspace_root=False,
    )
    staged_leaf_id = workspace_folders.add_folder(
        db, "/staging/job/2027/2027-01-01",
        name="2027-01-01",
        parent_id=staged_year_id,
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_leaf_id, "future.jpg", ".jpg", 1000, 3.0)

    result = moves_merge.merge_staged_tree_into_archive(
        db, staged_year_id,
        "/archive/USA/2027",
    )

    assert result["new_photos"] == 1
    root_paths = {
        r["path"] for r in workspace_folders.get_workspace_folder_roots(db, ws_id)
    }
    assert root_paths == {"/archive/USA/2026", "/archive/USA/2027/2027-01-01"}

    archive_link = db.conn.execute(
        """SELECT 1 FROM workspace_folders
           WHERE workspace_id = ? AND folder_id = ?""",
        (ws_id, archive_id),
    ).fetchone()
    assert archive_link is None

    future_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN workspace_folders wf ON wf.folder_id = p.folder_id
          WHERE wf.workspace_id = ? AND p.filename = ?""",
        (ws_id, "future.jpg"),
    ).fetchone()
    assert future_photo["filename"] == "future.jpg"


def test_archive_merge_nested_new_path_does_not_link_out_of_scope_intermediate(db):
    """A missing intermediate under a broad archive must not leak siblings.

    Workspace root ``/archive/USA/2026`` is scoped narrower than the archive
    base ``/archive/USA``. Merging into a nested new path ``/archive/USA/2027/
    Trip`` requires materializing ``/archive/USA/2027`` as a folder row for
    ``parent_id`` chaining. That intermediate must not be linked to the
    workspace: only the imported Trip may become a root, and linking the
    intermediate could expose other descendants when folder links refresh.
    """
    ws_id = db.catalog_key
    db.commit()

    archive_id = workspace_folders.add_folder(db, "/archive/USA", name="USA", link_to_workspace=False)
    year_id = workspace_folders.add_folder(
        db, "/archive/USA/2026",
        name="2026",
        parent_id=archive_id,
        link_to_workspace=False,
    )

    db.verify_catalog_key(ws_id)
    workspace_folders.add_workspace_folder(db, ws_id, year_id)

    staged_trip_id = workspace_folders.add_folder(
        db, "/staging/job/Trip",
        name="Trip",
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_trip_id, "future.jpg", ".jpg", 1000, 3.0)

    result = moves_merge.merge_staged_tree_into_archive(
        db, staged_trip_id,
        "/archive/USA/2027/Trip",
    )

    assert result["new_photos"] == 1

    root_paths = {
        r["path"] for r in workspace_folders.get_workspace_folder_roots(db, ws_id)
    }
    assert root_paths == {"/archive/USA/2026", "/archive/USA/2027/Trip"}

    intermediate_row = db.conn.execute(
        "SELECT id FROM folders WHERE path = ?",
        ("/archive/USA/2027",),
    ).fetchone()
    assert intermediate_row is not None
    intermediate_link = db.conn.execute(
        """SELECT 1 FROM workspace_folders
           WHERE workspace_id = ? AND folder_id = ?""",
        (ws_id, intermediate_row["id"]),
    ).fetchone()
    assert intermediate_link is None

    # Materialization keeps the imported Trip but not its broad parent.
    linked_paths = {
        r["path"] for r in workspace_folders.get_workspace_folders(db, ws_id)
    }
    assert "/archive/USA/2027" not in linked_paths
    assert "/archive/USA/2027/Trip" in linked_paths

    future_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN workspace_folders wf ON wf.folder_id = p.folder_id
          WHERE wf.workspace_id = ? AND p.filename = ?""",
        (ws_id, "future.jpg"),
    ).fetchone()
    assert future_photo["filename"] == "future.jpg"


def test_archive_merge_new_path_prunes_stale_broad_nonroot_link(db):
    """No-row merge must prune a stale broad ``is_root=0`` ancestor link.

    Workspace root ``/archive/USA/2026`` is scoped narrower than the archive
    base ``/archive/USA``. If the workspace already carries a stale
    ``is_root=0`` link on ``/archive/USA`` (e.g. from a prior broader merge
    or a legacy layout), merging into a brand-new sibling like
    ``/archive/USA/2027/Trip`` (no folder row for the archive destination
    yet) walks up to ``/archive/USA``, hits the descendant-root guard, and
    skips rooting it. Without also pruning that stale non-root link the
    next ``get_workspace_folders()`` runs
    ``_materialize_workspace_descendants`` from ``/archive/USA`` and pulls
    the freshly-inserted ``/archive/USA/2027`` (and its ``Trip`` subtree)
    into the workspace, defeating the scoped merge. The elif branch must
    prune uncovered non-root links matching the existing-row cleanup.
    """
    ws_id = db.catalog_key
    db.commit()

    archive_id = workspace_folders.add_folder(db, "/archive/USA", name="USA", link_to_workspace=False)
    year_id = workspace_folders.add_folder(
        db, "/archive/USA/2026",
        name="2026",
        parent_id=archive_id,
        link_to_workspace=False,
    )

    db.verify_catalog_key(ws_id)
    workspace_folders.add_workspace_folder(db, ws_id, year_id)
    # Seed the stale broad non-root link that this fix must clean up.
    workspace_folders.add_workspace_folder(db, ws_id, archive_id, is_root=False)

    archive_link_before = db.conn.execute(
        """SELECT is_root FROM workspace_folders
           WHERE workspace_id = ? AND folder_id = ?""",
        (ws_id, archive_id),
    ).fetchone()
    assert archive_link_before is not None
    assert archive_link_before["is_root"] == 0

    staged_trip_id = workspace_folders.add_folder(
        db, "/staging/job/Trip",
        name="Trip",
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_trip_id, "future.jpg", ".jpg", 1000, 3.0)

    result = moves_merge.merge_staged_tree_into_archive(
        db, staged_trip_id,
        "/archive/USA/2027/Trip",
    )

    assert result["new_photos"] == 1

    # Keep the existing root and only the imported leaf as roots.
    root_paths = {
        r["path"] for r in workspace_folders.get_workspace_folder_roots(db, ws_id)
    }
    assert root_paths == {"/archive/USA/2026", "/archive/USA/2027/Trip"}

    # The stale ``/archive/USA`` non-root link is gone.
    archive_link_after = db.conn.execute(
        """SELECT 1 FROM workspace_folders
           WHERE workspace_id = ? AND folder_id = ?""",
        (ws_id, archive_id),
    ).fetchone()
    assert archive_link_after is None

    # Materialization keeps the imported Trip but not its broad ancestors.
    linked_paths = {
        r["path"] for r in workspace_folders.get_workspace_folders(db, ws_id)
    }
    assert "/archive/USA" not in linked_paths
    assert "/archive/USA/2027" not in linked_paths
    assert "/archive/USA/2027/Trip" in linked_paths

    future_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN workspace_folders wf ON wf.folder_id = p.folder_id
          WHERE wf.workspace_id = ? AND p.filename = ?""",
        (ws_id, "future.jpg"),
    ).fetchone()
    assert future_photo["filename"] == "future.jpg"


def test_archive_merge_prunes_stale_nonroot_ancestor_above_scoped_root(db):
    """Existing-row merge must prune non-root ancestors of the merge target.

    A restricted scan (see ``scanner.py`` ``_restrict_root_paths``) links the
    broad scan base as ``is_root=0`` above the user-facing scoped root — for
    example, ``/archive`` non-root and ``/archive/USA/2026`` as the only
    root. When a later merge into ``/archive/USA`` prunes non-root links at
    or below ``/archive/USA`` and then calls
    ``_materialize_workspace_descendants``, the surviving ``/archive``
    non-root ancestor would immediately re-insert ``/archive/USA``,
    ``/archive/USA/2020``, and any newly-merged sibling like
    ``/archive/USA/2027``, defeating the scoped merge. The prune must also
    remove uncovered non-root ancestors of the merge target.
    """
    ws_id = db.catalog_key
    db.commit()

    archive_base_id = workspace_folders.add_folder(db, "/archive", name="archive", link_to_workspace=False)
    usa_id = workspace_folders.add_folder(
        db, "/archive/USA",
        name="USA",
        parent_id=archive_base_id,
        link_to_workspace=False,
    )
    year_id = workspace_folders.add_folder(
        db, "/archive/USA/2026",
        name="2026",
        parent_id=usa_id,
        link_to_workspace=False,
    )
    old_year_id = workspace_folders.add_folder(
        db, "/archive/USA/2020",
        name="2020",
        parent_id=usa_id,
        link_to_workspace=False,
    )
    photo_ingest.add_photo(db, old_year_id, "old.jpg", ".jpg", 1000, 1.0)

    db.verify_catalog_key(ws_id)
    workspace_folders.add_workspace_folder(db, ws_id, year_id)
    # Seed the stale broad non-root ancestor link. This mirrors what a
    # restricted scan leaves behind on the scan base above the scoped root.
    workspace_folders.add_workspace_folder(db, ws_id, archive_base_id, is_root=False)

    staged_archive_id = workspace_folders.add_folder(
        db, "/staging/job/USA",
        name="USA",
        workspace_root=False,
    )
    staged_year_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2026",
        name="2026",
        parent_id=staged_archive_id,
        workspace_root=False,
    )
    staged_leaf_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2026/2026-07-02",
        name="2026-07-02",
        parent_id=staged_year_id,
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_leaf_id, "new.jpg", ".jpg", 1000, 2.0)
    staged_other_year_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2027",
        name="2027",
        parent_id=staged_archive_id,
        workspace_root=False,
    )
    staged_other_leaf_id = workspace_folders.add_folder(
        db, "/staging/job/USA/2027/2027-01-01",
        name="2027-01-01",
        parent_id=staged_other_year_id,
        workspace_root=True,
    )
    photo_ingest.add_photo(db, staged_other_leaf_id, "future.jpg", ".jpg", 1000, 3.0)

    moves_merge.merge_staged_tree_into_archive(db, staged_archive_id, "/archive/USA")

    # Keep the existing root and only the imported leaf as roots.
    root_paths = {
        r["path"] for r in workspace_folders.get_workspace_folder_roots(db, ws_id)
    }
    assert root_paths == {"/archive/USA/2026", "/archive/USA/2027/2027-01-01"}

    # The stale ``/archive`` non-root ancestor link is gone, so a later
    # ``_materialize_workspace_descendants`` cannot pull the whole archive
    # subtree back into the workspace.
    archive_base_link = db.conn.execute(
        """SELECT 1 FROM workspace_folders
           WHERE workspace_id = ? AND folder_id = ?""",
        (ws_id, archive_base_id),
    ).fetchone()
    assert archive_base_link is None

    # ``get_workspace_folders`` invokes ``_materialize_workspace_descendants``;
    # the imported day stays visible without exposing its ancestors or siblings.
    linked_paths = {
        r["path"] for r in workspace_folders.get_workspace_folders(db, ws_id)
    }
    assert "/archive" not in linked_paths
    assert "/archive/USA" not in linked_paths
    assert "/archive/USA/2020" not in linked_paths
    assert "/archive/USA/2027" not in linked_paths
    assert "/archive/USA/2027/2027-01-01" in linked_paths

    # Preexisting out-of-scope photos stay hidden.
    old_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN workspace_folders wf ON wf.folder_id = p.folder_id
          WHERE wf.workspace_id = ? AND p.filename = ?""",
        (ws_id, "old.jpg"),
    ).fetchone()
    assert old_photo is None

    future_photo = db.conn.execute(
        """SELECT p.filename
           FROM photos p
           JOIN workspace_folders wf ON wf.folder_id = p.folder_id
          WHERE wf.workspace_id = ? AND p.filename = ?""",
        (ws_id, "future.jpg"),
    ).fetchone()
    assert future_photo["filename"] == "future.jpg"


def test_workspaces_has_tabs_column(db):
    cols = [r["name"] for r in db.conn.execute("PRAGMA table_info(catalog_settings)")]
    assert "tabs" in cols


def test_new_workspace_gets_default_tabs(db):
    import json as _json

    from db import DEFAULT_TABS
    ws_id = db.catalog_key
    db.commit()
    row = db.conn.execute("SELECT tabs FROM catalog_settings WHERE id = ?", (ws_id,)).fetchone()
    assert row["tabs"] is not None
    assert _json.loads(row["tabs"]) == DEFAULT_TABS


def test_get_tabs_returns_default_for_new_workspace(db):
    from db import DEFAULT_TABS
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    assert db.catalog_settings.get_tabs() == DEFAULT_TABS


def test_get_tabs_upgrades_legacy_compare_nav_id(db):
    """A tab pinned under the retired "compare" id is upgraded to
    "id_conflicts" on read instead of being dropped as unknown."""
    import json
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    db.conn.execute(
        "UPDATE catalog_settings SET tabs=? WHERE id=?",
        (json.dumps(["browse", "compare", "settings"]), ws_id),
    )
    db.conn.commit()
    assert db.catalog_settings.get_tabs() == ["browse", "id_conflicts", "settings"]


def test_get_tabs_dedupes_when_alias_collides(db):
    """If both the old and new id are saved, aliasing collapses them to a
    single "id_conflicts" entry preserving first-seen order."""
    import json
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    db.conn.execute(
        "UPDATE catalog_settings SET tabs=? WHERE id=?",
        (json.dumps(["compare", "browse", "id_conflicts"]), ws_id),
    )
    db.conn.commit()
    assert db.catalog_settings.get_tabs() == ["id_conflicts", "browse"]


def test_pin_tab_appends(db):
    from db import DEFAULT_TABS
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    result = db.catalog_settings.pin_tab("logs")
    db.commit()
    assert result == DEFAULT_TABS + ["logs"]
    assert db.catalog_settings.get_tabs() == DEFAULT_TABS + ["logs"]


def test_pin_tab_idempotent(db):
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    db.catalog_settings.pin_tab("logs")
    db.commit()
    db.catalog_settings.pin_tab("logs")
    db.commit()
    assert db.catalog_settings.get_tabs().count("logs") == 1


def test_pin_tab_rejects_unknown_id(db):
    import pytest
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    with pytest.raises(ValueError):
        db.catalog_settings.pin_tab("not_a_real_page")
        db.commit()


def test_all_registered_pages_are_valid_tab_ids():
    from app import ALL_PAGES
    from db import ALL_NAV_IDS

    registered_ids = {page["id"] for page in ALL_PAGES}
    assert registered_ids <= ALL_NAV_IDS


def test_unpin_tab_removes(db):
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    db.catalog_settings.unpin_tab("settings")
    db.commit()
    assert "settings" not in db.catalog_settings.get_tabs()


def test_unpin_tab_idempotent_when_not_pinned(db):
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    db.catalog_settings.unpin_tab("logs")  # not in defaults
    db.commit()
    db.catalog_settings.unpin_tab("logs")  # again
    db.commit()
    assert "logs" not in db.catalog_settings.get_tabs()


def test_set_tabs_replaces_full_list(db):
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    new_order = ["cull", "review", "browse"]
    result = db.catalog_settings.set_tabs(new_order)
    db.commit()
    assert result == new_order
    assert db.catalog_settings.get_tabs() == new_order


def test_set_tabs_rejects_unknown_id(db):
    import pytest
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    with pytest.raises(ValueError):
        db.catalog_settings.set_tabs(["browse", "not_a_real_page"])
        db.commit()


def test_set_tabs_rejects_duplicates(db):
    import pytest
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    with pytest.raises(ValueError):
        db.catalog_settings.set_tabs(["browse", "browse", "review"])
        db.commit()


# ---------------------------------------------------------------------------
# per-workspace default process strategy (import/process split PR 1)
# ---------------------------------------------------------------------------


def _a_process_id(client, name):
    procs = client.get("/api/processes").get_json()
    return next(p["id"] for p in procs if p["name"] == name)


def _put_default_process(client, ws_id, value):
    return client.put(
        "/api/catalog",
        data=json.dumps(
            {"config_overrides": {"pipeline": {"default_process_id": value}}}
        ),
        content_type="application/json",
    )


def test_workspace_default_process_saved_and_effective(client):
    ws_id = client.get("/api/catalog").get_json()["id"]
    pid = _a_process_id(client, "Cull-ready")
    resp = _put_default_process(client, ws_id, pid)
    assert resp.status_code == 200

    import config as cfg
    from db import Database

    # Read through get_effective_config exactly like the pipeline does.
    db_path = None
    with client.application.app_context():
        db_path = client.application.config["DB_PATH"]
    db = Database(db_path)
    db.verify_catalog_key(ws_id)
    effective = db.get_effective_config(cfg.load())
    assert effective["pipeline"]["default_process_id"] == pid


def test_workspace_default_process_null_means_import_only(client):
    """None is the "no automatic processing after import" sentinel that the
    chaining hook short-circuits on. Saving it must succeed — if this 400s,
    the "import only" user flow is unreachable."""
    ws_id = client.get("/api/catalog").get_json()["id"]
    resp = _put_default_process(client, ws_id, None)
    assert resp.status_code == 200

    import config as cfg
    from db import Database

    db = Database(client.application.config["DB_PATH"])
    db.verify_catalog_key(ws_id)
    effective = db.get_effective_config(cfg.load())
    assert effective["pipeline"]["default_process_id"] is None


def test_workspace_default_process_unknown_400(client):
    ws_id = client.get("/api/catalog").get_json()["id"]
    resp = _put_default_process(client, ws_id, 999999)
    assert resp.status_code == 400
    assert "unknown process id" in resp.get_json()["error"]


@pytest.mark.parametrize("bad", [True, "identify", ["1"], {"id": 1}])
def test_workspace_default_process_non_int_400(client, bad):
    """A JSON client sending a bool, string, list, or dict for
    ``pipeline.default_process_id`` must get a 400 validation error, not a
    500. (bool is a subclass of int and must be rejected explicitly.)"""
    ws_id = client.get("/api/catalog").get_json()["id"]
    resp = _put_default_process(client, ws_id, bad)
    assert resp.status_code == 400
    assert "integer" in resp.get_json()["error"]


def test_config_default_process_id_default_is_none():
    import os
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "vireo"))
    from config import DEFAULTS

    assert DEFAULTS["pipeline"]["default_process_id"] is None


# ---------------------------------------------------------------------------
# Legacy ``pipeline.default_strategy`` translation on workspace overrides.
#
# An older client (or a payload restored from a pre-migration backup) may
# still send the hardcoded strategy name. The workspace endpoints must
# translate it to ``default_process_id`` up front — otherwise it falls
# through as an inert non-schema key and the effective default_process_id
# stays null, silently downgrading the workspace to import-only.
# ---------------------------------------------------------------------------


def _effective_pipeline(client, ws_id):
    import config as cfg
    from db import Database

    db = Database(client.application.config["DB_PATH"])
    db.verify_catalog_key(ws_id)
    return db.get_effective_config(cfg.load())["pipeline"]


def test_put_workspace_translates_legacy_default_strategy(client):
    """PUT with the legacy ``default_strategy: "identify"`` must land on the
    matching seed's ``default_process_id`` in the effective config, not fall
    through as an inert override."""
    ws_id = client.get("/api/catalog").get_json()["id"]

    resp = client.put(
        "/api/catalog",
        data=json.dumps(
            {"config_overrides": {"pipeline": {"default_strategy": "identify"}}}
        ),
        content_type="application/json",
    )
    assert resp.status_code == 200

    expected_pid = _a_process_id(client, "Identify birds")
    effective = _effective_pipeline(client, ws_id)
    assert effective["default_process_id"] == expected_pid
    assert "default_strategy" not in effective


def test_put_workspace_unknown_legacy_strategy_maps_to_null(client):
    """An unrecognized legacy name must translate to ``None`` (import only)
    rather than falling through as an inert override that leaves
    ``default_process_id`` null-by-omission on the workspace but subject to
    the global default via effective-config merging."""
    ws_id = client.get("/api/catalog").get_json()["id"]

    resp = client.put(
        "/api/catalog",
        data=json.dumps(
            {"config_overrides": {"pipeline": {"default_strategy": "not-a-strategy"}}}
        ),
        content_type="application/json",
    )
    assert resp.status_code == 200

    # Read the persisted override directly from the workspaces list — the
    # per-workspace effective config would fall back to the global default
    # if the workspace had NO override, so we need to see what was actually
    # stored to distinguish "translated to explicit null" from "silently
    # dropped".
    ws = client.get("/api/catalog").get_json()
    raw_overrides = ws.get("config_overrides")
    overrides = (
        json.loads(raw_overrides) if isinstance(raw_overrides, str) else (raw_overrides or {})
    )
    pipeline = overrides.get("pipeline") or {}
    assert "default_strategy" not in pipeline
    assert pipeline.get("default_process_id") is None


def test_put_workspace_both_keys_new_wins(client):
    """If a caller sends both the legacy and the new key, the new one wins
    and the legacy key is dropped so it can't resurface on a later read."""
    ws_id = client.get("/api/catalog").get_json()["id"]

    cull_ready = _a_process_id(client, "Cull-ready")
    resp = client.put(
        "/api/catalog",
        data=json.dumps({
            "config_overrides": {
                "pipeline": {
                    # legacy names "identify" (would map to "Identify birds"),
                    # but the explicit new key must take precedence.
                    "default_strategy": "identify",
                    "default_process_id": cull_ready,
                }
            }
        }),
        content_type="application/json",
    )
    assert resp.status_code == 200

    effective = _effective_pipeline(client, ws_id)
    assert effective["default_process_id"] == cull_ready
    assert "default_strategy" not in effective
