"""Catalog settings, navigation, image snapshots and cache invalidation."""

import json
import sqlite3

import config as cfg
import pytest
from db import (
    DEFAULT_TABS,
)
from new_images import get_new_images_for_workspace
from repositories.catalog_settings import CatalogSettingsRepository
from repositories.collections import normalize_browse_stack_config
from repositories.effective_config import SUBJECT_TYPES_DEFAULT
from services import workspace_config, workspace_folders


class _RecordingCache:
    """Stand-in for the shared new-images cache that records invalidations."""

    def __init__(self):
        self.invalidated = []

    def invalidate_workspaces(self, db_path, workspace_ids):
        self.invalidated.append((db_path, set(workspace_ids)))


@pytest.fixture
def cache(db, monkeypatch):
    recorder = _RecordingCache()
    monkeypatch.setattr(db, "_new_images_cache", recorder)
    return recorder


@pytest.fixture
def isolated_config(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))


def _raw_overrides(db, workspace_id, value):
    """Store a raw (possibly malformed) config_overrides string."""
    db.conn.execute(
        "UPDATE catalog_settings SET config_overrides = ? WHERE id = ?",
        (value, workspace_id),
    )
    db.conn.commit()


def _reader(db):
    """A second connection: sees only what the façade has committed."""
    conn = sqlite3.connect(db._db_path)
    conn.row_factory = sqlite3.Row
    return conn
def test_get_workspace_missing_returns_none(db):
    assert db.catalog_settings.get(987654) is None


def test_set_workspace_group_state_commits(db):
    ws_id = db.catalog_key
    db.commit()
    db.catalog_settings.set_group_state(ws_id, "fp-1", "2026-04-01T00:00:00")
    db.commit()
    with _reader(db) as other:
        row = other.execute(
            "SELECT last_grouped_at, last_group_fingerprint FROM catalog_settings "
            "WHERE id = ?",
            (ws_id,),
        ).fetchone()
    assert row["last_grouped_at"] == "2026-04-01T00:00:00"
    assert row["last_group_fingerprint"] == "fp-1"


# -- config overrides ---------------------------------------------------------


def test_get_effective_config_deep_merges_overrides(db):
    db.catalog_settings.update(db._ws_id(), config_overrides={"pipeline": {"w_focus": 0.5}})
    db.commit()
    merged = db.get_effective_config({"pipeline": {"w_focus": 0.1, "w_species": 1}, "k": 2})
    assert merged == {"pipeline": {"w_focus": 0.5, "w_species": 1}, "k": 2}


@pytest.mark.parametrize("raw", [None, "", "not json", "[1, 2]", "42"])
def test_get_effective_config_falls_back_to_global(db, raw):
    _raw_overrides(db, db._ws_id(), raw)
    global_config = {"k": 1}
    assert db.get_effective_config(global_config) is global_config


def test_browse_stack_settings_without_config_uses_defaults(db):
    db.catalog_settings.update(db._ws_id(), config_overrides={"browse_stack_time_gap": 9})
    db.commit()
    assert workspace_config.browse_stack_settings(db) == normalize_browse_stack_config(None)


def test_browse_stack_settings_applies_workspace_override(db):
    db.catalog_settings.update(db._ws_id(), config_overrides={"browse_stack_time_gap": 9})
    db.commit()
    settings = workspace_config.browse_stack_settings(db, {"browse_stack_time_gap": 3})
    assert settings == normalize_browse_stack_config({"browse_stack_time_gap": 9})


def test_min_detector_confidence_invalid_global_defaults_to_point_two(db):
    assert workspace_config.catalog_detector_confidence(db, {"detector_confidence": "x"}) == 0.2
    assert workspace_config.catalog_detector_confidence(db, {}) == 0.2


def test_min_detector_confidence_ignores_malformed_overrides(db):
    for _name, raw in [("bad-json", "{"), ("list", "[1]"), ("bad-value", '{"detector_confidence": "nope"}')]:
        ws_id = db.catalog_key
        db.commit()
        _raw_overrides(db, ws_id, raw)
    assert workspace_config.catalog_detector_confidence(db, {"detector_confidence": 0.4}) == 0.4


def test_get_subject_types_filters_to_known_string_types(db, isolated_config):
    db.catalog_settings.update(
        db._ws_id(),
        config_overrides={"subject_types": ["taxonomy", "bogus", 3, ["x"], "genre"]},
    )
    db.commit()
    assert db.get_subject_types() == {"taxonomy", "genre"}


def test_get_subject_types_non_list_falls_back_to_default(db, isolated_config):
    db.catalog_settings.update(db._ws_id(), config_overrides={"subject_types": "taxonomy"})
    db.commit()
    assert db.get_subject_types() == set(SUBJECT_TYPES_DEFAULT)


# -- label-set selection ------------------------------------------------------


@pytest.mark.parametrize(
    "raw", [None, "", "{", "[1]", '{"active_labels": "one.txt"}', '{"other": 1}']
)
def test_get_workspace_active_labels_rejects_malformed_values(db, raw):
    _raw_overrides(db, db._ws_id(), raw)
    assert workspace_config.get_workspace_active_labels(db) is None


@pytest.mark.parametrize("raw", ["{", "[1]"])
def test_set_workspace_active_labels_replaces_malformed_overrides(db, raw):
    _raw_overrides(db, db._ws_id(), raw)
    workspace_config.set_workspace_active_labels(db, ["a.txt"])
    row = db.catalog_settings.get(db._ws_id())
    assert json.loads(row["config_overrides"]) == {"active_labels": ["a.txt"]}
    assert workspace_config.get_workspace_active_labels(db) == ["a.txt"]


def test_forget_label_file_unknown_file_changes_nothing(db):
    db.catalog_settings.update(db.catalog_key, config_overrides={"active_labels": ["b.txt"]})
    db.commit()
    assert db.catalog_settings.forget_label_file("missing.txt") == 0


# -- navigation tabs ----------------------------------------------------------


@pytest.mark.parametrize("raw", [None, "", "not json", '{"a": 1}'])
def test_get_tabs_falls_back_to_defaults(db, raw):
    db.conn.execute("UPDATE catalog_settings SET tabs = ? WHERE id = ?", (raw, db._ws_id()))
    db.conn.commit()
    assert db.catalog_settings.get_tabs() == DEFAULT_TABS


def test_get_tabs_drops_non_string_unknown_and_duplicate_ids(db):
    db.conn.execute(
        "UPDATE catalog_settings SET tabs = ? WHERE id = ?",
        (json.dumps([3, "browse", "zoom_test", "browse", "compare"]), db._ws_id()),
    )
    db.conn.commit()
    assert db.catalog_settings.get_tabs() == ["browse", "id_conflicts"]

def test_set_tabs_validates_input(db):
    with pytest.raises(ValueError, match="must be a list"):
        db.catalog_settings.set_tabs("browse")
        db.commit()
    with pytest.raises(ValueError, match="must be a string"):
        db.catalog_settings.set_tabs([1])
        db.commit()
    with pytest.raises(ValueError, match="not a known nav id"):
        db.catalog_settings.set_tabs(["nope"])
        db.commit()
    with pytest.raises(ValueError, match="more than once"):
        db.catalog_settings.set_tabs(["browse", "browse"])
        db.commit()
    with db.transaction():
        assert db.catalog_settings.set_tabs(["browse"]) == ["browse"]
    with _reader(db) as other:
        stored = other.execute(
            "SELECT tabs FROM catalog_settings WHERE id = ?", (db._ws_id(),)
        ).fetchone()["tabs"]
    assert json.loads(stored) == ["browse"]


def test_pin_and_unpin_tab(db):
    db.catalog_settings.set_tabs(["browse"])
    db.commit()
    assert db.catalog_settings.pin_tab("map") == ["browse", "map"]
    assert db.catalog_settings.pin_tab("map") == ["browse", "map"]
    assert db.catalog_settings.unpin_tab("browse") == ["map"]
    assert db.catalog_settings.unpin_tab("browse") == ["map"]
    with pytest.raises(ValueError, match="not a known nav id"):
        db.catalog_settings.pin_tab("nope")
        db.commit()
    with pytest.raises(ValueError, match="not a known nav id"):
        db.catalog_settings.unpin_tab("nope")
        db.commit()


def test_new_images_snapshot_round_trip_dedupes_and_sorts(db):
    snap_id = db.catalog_settings.create_new_images_snapshot(["/b.jpg", "/a.jpg", "/b.jpg"])
    db.commit()
    snap = db.catalog_settings.get_new_images_snapshot(snap_id)
    assert snap["id"] == snap_id
    assert snap["workspace_id"] == db._ws_id()
    assert snap["file_count"] == 2
    assert snap["file_paths"] == ["/a.jpg", "/b.jpg"]
    assert snap["created_at"]


def test_new_images_snapshot_allows_empty_paths(db):
    snap_id = db.catalog_settings.create_new_images_snapshot(None)
    db.commit()
    snap = db.catalog_settings.get_new_images_snapshot(snap_id)
    assert snap["file_count"] == 0
    assert snap["file_paths"] == []


def test_new_images_snapshot_out_of_range_id_short_circuits(db):
    assert db.catalog_settings.get_new_images_snapshot(1 << 63) is None
    assert db.catalog_settings.get_new_images_snapshot(-(1 << 63) - 1) is None
    assert db.catalog_settings.get_new_images_snapshot(1) is None


def test_invalidate_new_images_cache_for_folders_empty_is_noop(db, cache):
    db.invalidate_new_images_cache_for_folders([])
    db.invalidate_new_images_cache_for_folders(None)
    assert cache.invalidated == []


def test_invalidate_new_images_cache_for_folders_chunks_and_scopes(db, cache):
    folder_ids = [workspace_folders.add_folder(db, f"/root/f{i}") for i in range(3)]
    db.commit()
    cache.invalidated.clear()
    # 1200 ids forces three chunks of <=500; unknown ids match nothing.
    ids = folder_ids + list(range(10_000_000, 10_001_197))
    db.invalidate_new_images_cache_for_folders(iter(ids))
    assert cache.invalidated == [(db._db_path, {db.catalog_key})]


def test_invalidate_new_images_cache_for_workspace(db, cache):
    db.invalidate_new_images_cache_for_workspace(42)
    assert cache.invalidated == [(db._db_path, {42})]


def test_get_new_images_for_workspace_uses_cache(db, monkeypatch):
    import new_images

    calls = []

    def fake_count(database, workspace_id):
        calls.append(workspace_id)
        return {"new_count": len(calls)}

    monkeypatch.setattr(new_images, "count_new_images_for_workspace", fake_count)
    ws_id = db._ws_id()
    db.invalidate_new_images_cache_for_workspace(ws_id)
    first = get_new_images_for_workspace(db, ws_id)
    second = get_new_images_for_workspace(db, ws_id)
    assert first == second == {"new_count": 1}
    assert calls == [ws_id]
    db.invalidate_new_images_cache_for_workspace(ws_id)
    assert get_new_images_for_workspace(db, ws_id) == {"new_count": 2}


# -- legacy config migrations -------------------------------------------------


def test_workspaces_is_a_fresh_repository_on_the_connection_per_access(db):
    """``db.catalog_settings`` builds a new repository each time, never a cached one.

    The workspace is passed as ``Database._ws_id`` itself, uncalled, so
    building the repository resolves nothing.
    """
    first, second = db.catalog_settings, db.catalog_settings
    assert isinstance(first, CatalogSettingsRepository)
    assert first is not second
    assert first.conn is db.conn
    assert first.workspace_id_fn == db._ws_id


def test_only_one_catalog_is_possible(db):
    key = db.catalog_key
    for name in ("create_workspace", "delete_workspace", "set_active_workspace", "active_workspace_id", "workspaces"):
        assert not hasattr(db, name)
    with pytest.raises(sqlite3.IntegrityError), db.transaction():
        db.conn.execute("INSERT INTO catalog_settings(name) VALUES ('Other')")
    with pytest.raises(ValueError, match="different catalog"):
        db.verify_catalog_key(key + 1)
    assert db.catalog_key == key
    assert db.catalog_settings.get(key)["name"] == "Library"
