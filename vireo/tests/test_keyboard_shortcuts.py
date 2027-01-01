"""The shortcuts editor, settings import and desktop share one keyboard vocabulary."""

import json
from copy import deepcopy
from pathlib import Path

import config
import keyboard_shortcuts as shortcuts
import pytest


def test_generated_browser_commands_match_server_defaults():
    browser = Path(shortcuts.__file__).parent / "static/shortcuts/commands.js"
    assert browser.read_text(encoding="utf-8") == shortcuts.browser_module()
    assert shortcuts.conflicts(shortcuts.DEFAULTS) == {}
    assert len(shortcuts.DEFAULTS["navigation"]) == 29
    assert not any(shortcuts.DEFAULTS["navigation"].values())


def test_upgrade_keeps_grid_alias_without_taking_viewer_fit():
    saved = {
        "browse": {"rate_0": "0", "flag": "", "reject": "alt+x"},
        "navigation": {"review": "shift+d"},
        "review": {"reject": "x"},
        "pipeline_rapid_review": {"reject": "alt+r", "forward": "arrowright"},
    }
    config.migrate_keyboard_shortcuts(saved)
    assert saved["browse"] == {"rate_0": "shift+0", "clear_grid": "0", "flag": "", "reject": "alt+x"}
    assert saved["review"]["reject"] == "x"
    assert saved["navigation"]["review"] == "shift+d"
    assert saved["pipeline_rapid_review"]["reject"] == "alt+r"
    before = deepcopy(saved)
    config.migrate_keyboard_shortcuts(saved)
    assert saved == before
    assert not shortcuts.conflicts(saved)


@pytest.mark.parametrize("raw, expected", [
    ("Meta+Shift+D", "ctrl+shift+d"), (" ", "space"), ("alt+ ", "alt+space"),
    ("+", "plus"), ("shift++", "plus"), ("alt+shift+j", "shift+alt+j"), ("", ""),
])
def test_normalized_spelling(raw, expected):
    assert shortcuts.normalize(raw) == expected
    assert shortcuts.normalize(expected) == expected


@pytest.mark.parametrize("ctx,action,key", [
    ("navigation", "review", "d"), ("navigation", "import", "meta+1"),
    ("navigation", "logs", "ctrl+shift+p"), ("navigation", "jobs", "ctrl+f"),
    ("review", "reject", "arrowup"), ("review", "reject", "a"),
    ("browse", "toggle_ui", "f"), ("browse", "reject", "g"),
    ("browse", "flag", "s"), ("browse", "flag", "ctrl+enter"),
    ("browse", "rate_0", "0"), ("browse", "flag", "not-a-key"),
    ("pipeline_rapid_review", "apply", "x"),
])
def test_invalid_draft_is_rejected_by_save(app_and_db, ctx, action, key):
    app, _ = app_and_db
    client = app.test_client()
    saved = client.get("/api/config").get_json()["keyboard_shortcuts"]
    draft = deepcopy(saved)
    draft[ctx][action] = key
    body = {"keyboard_shortcuts": draft}
    assert client.post("/api/config", json=body).status_code == 400
    assert client.get("/api/config").get_json()["keyboard_shortcuts"] == saved


def test_unsupported_key_is_rejected_by_import(app_and_db):
    app, _ = app_and_db
    client = app.test_client()
    saved = client.get("/api/config").get_json()["keyboard_shortcuts"]
    draft = deepcopy(saved)
    draft["browse"]["flag"] = "not-a-key"
    body = {"keyboard_shortcuts": draft}
    response = client.post("/api/settings/import", json={"json": json.dumps(body)})
    assert response.status_code == 400
    assert "keyboard_shortcuts" in response.get_json()["errors"]
    assert client.get("/api/config").get_json()["keyboard_shortcuts"] == saved


def test_import_restores_backup_with_legacy_conflicting_binding(app_and_db):
    """Loading keeps older bindings such as a bare navigation letter, so a backup does too."""
    app, _ = app_and_db
    client = app.test_client()
    draft = client.get("/api/config").get_json()["keyboard_shortcuts"]
    draft["navigation"]["dashboard"] = "d"
    body = {"keyboard_shortcuts": draft, "write_location_keywords_to_xmp": True}
    response = client.post("/api/settings/import", json={"json": json.dumps(body)})
    assert response.status_code == 200
    restored = client.get("/api/config").get_json()
    assert restored["write_location_keywords_to_xmp"] is True
    assert restored["keyboard_shortcuts"]["navigation"]["dashboard"] == "d"


def test_remap_save_preserves_explicit_clear_and_queue_override(app_and_db):
    app, _ = app_and_db
    client = app.test_client()
    draft = client.get("/api/config").get_json()["keyboard_shortcuts"]
    draft["browse"]["flag"] = "s"
    draft["pipeline_rapid_review"]["pick"] = ""
    draft["navigation"]["review"] = "Shift+D"
    assert client.post("/api/config", json={"keyboard_shortcuts": draft}).status_code == 200
    saved = client.get("/api/config").get_json()["keyboard_shortcuts"]
    assert saved["navigation"]["review"] == "shift+d"
    assert saved["pipeline_rapid_review"]["pick"] == ""
    assert saved["browse"]["flag"] == "s"
