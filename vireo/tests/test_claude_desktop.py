"""Adding Vireo to Claude Desktop's settings file.

The file belongs to Claude Desktop, so every test checks what happens to the
rest of it: other servers and preferences survive in order, a file Vireo
cannot parse is never written, and a change leaves a backup of the old file.
"""

import json
from pathlib import Path

import pytest
from services import claude_desktop
from services.claude_desktop import (
    ADDED,
    DIFFERENT,
    NOT_ADDED,
    NOT_FOUND,
    UNREADABLE,
    UNSUPPORTED,
    ClaudeDesktopConfig,
    ClaudeDesktopConfigError,
    default_config_path,
)

ENTRY = {"command": "/Applications/Vireo.app/Contents/MacOS/vireo-server", "args": ["--mcp"]}
OTHER = {"command": "npx", "args": ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"]}


def _config(tmp_path: Path) -> ClaudeDesktopConfig:
    folder = tmp_path / "Claude"
    folder.mkdir(exist_ok=True)
    return ClaudeDesktopConfig(folder / "claude_desktop_config.json", "vireo")


def _write(desktop: ClaudeDesktopConfig, data: object) -> str:
    text = json.dumps(data, indent=2)
    desktop.path.write_text(text, encoding="utf-8")
    return text


def test_config_path_per_platform(tmp_path):
    assert default_config_path("darwin", tmp_path, {}) == (
        tmp_path / "Library" / "Application Support" / "Claude" / "claude_desktop_config.json"
    )
    assert default_config_path("win32", tmp_path, {"APPDATA": str(tmp_path / "Roaming")}) == (
        tmp_path / "Roaming" / "Claude" / "claude_desktop_config.json"
    )
    assert default_config_path("win32", tmp_path, {}) == (
        tmp_path / "AppData" / "Roaming" / "Claude" / "claude_desktop_config.json"
    )
    assert default_config_path("linux", tmp_path, {}) is None


def test_no_claude_desktop_build_is_unsupported():
    desktop = ClaudeDesktopConfig(None, "vireo")
    assert desktop.status(ENTRY)["state"] == UNSUPPORTED
    with pytest.raises(ClaudeDesktopConfigError) as refused:
        desktop.add(ENTRY)
    assert refused.value.state == UNSUPPORTED


def test_missing_folder_is_not_found_and_nothing_is_created(tmp_path):
    desktop = ClaudeDesktopConfig(tmp_path / "Claude" / "claude_desktop_config.json", "vireo")
    assert desktop.status(ENTRY)["state"] == NOT_FOUND
    with pytest.raises(ClaudeDesktopConfigError) as refused:
        desktop.add(ENTRY)
    assert refused.value.state == NOT_FOUND
    assert "open it once" in refused.value.message
    assert not (tmp_path / "Claude").exists()


def test_installed_app_that_was_never_opened_gets_its_folder(tmp_path):
    path = tmp_path / "Claude" / "claude_desktop_config.json"
    desktop = ClaudeDesktopConfig(path, "vireo", app_installed=True)
    assert desktop.status(ENTRY)["state"] == NOT_ADDED

    result = desktop.add(ENTRY)

    assert result["state"] == ADDED
    assert result["backed_up"] is False
    assert json.loads(path.read_text(encoding="utf-8")) == {"mcpServers": {"vireo": ENTRY}}


def test_add_keeps_every_other_setting_in_order_and_backs_up_the_file(tmp_path):
    desktop = _config(tmp_path)
    original = _write(desktop, {
        "globalShortcut": "Alt+Space",
        "mcpServers": {"filesystem": OTHER},
        "preferences": {"menuBarEnabled": True},
    })

    result = desktop.add(ENTRY)

    assert result["state"] == ADDED
    assert result["backed_up"] is True
    saved = json.loads(desktop.path.read_text(encoding="utf-8"))
    assert list(saved) == ["globalShortcut", "mcpServers", "preferences"]
    assert list(saved["mcpServers"]) == ["filesystem", "vireo"]
    assert saved["mcpServers"] == {"filesystem": OTHER, "vireo": ENTRY}
    assert saved["preferences"] == {"menuBarEnabled": True}
    assert desktop.backup_path.read_text(encoding="utf-8") == original
    assert result["backup_path"] == str(desktop.backup_path)
    assert sorted(p.name for p in desktop.path.parent.iterdir()) == [
        "claude_desktop_config.json", "claude_desktop_config.json.vireo-backup",
    ]


def test_adding_again_changes_nothing(tmp_path):
    desktop = _config(tmp_path)
    _write(desktop, {"mcpServers": {"vireo": ENTRY}})
    before = desktop.path.read_bytes()

    result = desktop.add(ENTRY)

    assert result == {**desktop.status(ENTRY), "changed": False, "backed_up": False}
    assert result["state"] == ADDED
    assert desktop.path.read_bytes() == before
    assert not desktop.backup_path.exists()


def test_an_entry_for_another_installation_is_reported_and_replaced(tmp_path):
    desktop = _config(tmp_path)
    old = {"command": "/old/place/vireo-server", "args": ["--mcp"]}
    _write(desktop, {"mcpServers": {"vireo": old, "filesystem": OTHER}})

    status = desktop.status(ENTRY)
    assert status["state"] == DIFFERENT
    assert status["entry"] == old

    desktop.add(ENTRY)
    saved = json.loads(desktop.path.read_text(encoding="utf-8"))
    assert list(saved["mcpServers"]) == ["vireo", "filesystem"]
    assert saved["mcpServers"]["vireo"] == ENTRY


def test_remove_takes_out_only_vireo(tmp_path):
    desktop = _config(tmp_path)
    _write(desktop, {"mcpServers": {"filesystem": OTHER, "vireo": ENTRY}, "theme": "dark"})

    result = desktop.remove(ENTRY)

    assert result["state"] == NOT_ADDED
    assert result["backed_up"] is True
    assert json.loads(desktop.path.read_text(encoding="utf-8")) == {
        "mcpServers": {"filesystem": OTHER}, "theme": "dark",
    }
    again = desktop.remove(ENTRY)
    assert again["changed"] is False and again["backed_up"] is False


@pytest.mark.parametrize("text, reason", [
    ("{not json", "not valid JSON"),
    ("[1, 2]", "does not hold a JSON object"),
    ('{"mcpServers": []}', "mcpServers setting"),
])
def test_a_file_vireo_cannot_read_is_never_written(tmp_path, text, reason):
    desktop = _config(tmp_path)
    desktop.path.write_text(text, encoding="utf-8")

    status = desktop.status(ENTRY)
    assert status["state"] == UNREADABLE
    assert reason in status["message"]
    with pytest.raises(ClaudeDesktopConfigError) as refused:
        desktop.add(ENTRY)
    assert reason in refused.value.message
    assert desktop.path.read_text(encoding="utf-8") == text
    assert not desktop.backup_path.exists()


def test_an_empty_file_is_treated_as_no_settings(tmp_path):
    desktop = _config(tmp_path)
    desktop.path.write_text("", encoding="utf-8")
    assert desktop.status(ENTRY)["state"] == NOT_ADDED
    desktop.add(ENTRY)
    assert json.loads(desktop.path.read_text(encoding="utf-8")) == {"mcpServers": {"vireo": ENTRY}}


def test_a_file_changed_during_the_edit_is_left_alone(tmp_path, monkeypatch):
    desktop = _config(tmp_path)
    _write(desktop, {"mcpServers": {"filesystem": OTHER}})
    replaced = '{"mcpServers": {}, "changedBy": "Claude Desktop"}'
    real_current = ClaudeDesktopConfig._current_bytes

    def changed_meanwhile(self):
        self.path.write_text(replaced, encoding="utf-8")
        return real_current(self)

    monkeypatch.setattr(ClaudeDesktopConfig, "_current_bytes", changed_meanwhile)

    with pytest.raises(ClaudeDesktopConfigError) as refused:
        desktop.add(ENTRY)

    assert "changed while Vireo was editing it" in refused.value.message
    assert desktop.path.read_text(encoding="utf-8") == replaced
    assert sorted(p.name for p in desktop.path.parent.iterdir()) == ["claude_desktop_config.json"]


def test_a_file_changed_after_the_backup_is_left_alone(tmp_path, monkeypatch):
    desktop = _config(tmp_path)
    original = _write(desktop, {"mcpServers": {"filesystem": OTHER}})
    saved_meanwhile = json.dumps({"mcpServers": {"filesystem": OTHER, "added": OTHER}})
    real_replace = claude_desktop.replace_file

    def save_after_backup(src, dst, **kwargs):
        assert desktop.backup_path.read_text(encoding="utf-8") == original
        desktop.path.write_text(saved_meanwhile, encoding="utf-8")
        return real_replace(src, dst, **kwargs)

    monkeypatch.setattr(claude_desktop, "replace_file", save_after_backup)

    with pytest.raises(ClaudeDesktopConfigError) as refused:
        desktop.add(ENTRY)

    assert "changed while Vireo was editing it" in refused.value.message
    assert desktop.path.read_text(encoding="utf-8") == saved_meanwhile
    assert desktop.backup_path.read_text(encoding="utf-8") == original
    assert not any(p.name.startswith(".vireo-") for p in desktop.path.parent.iterdir())


def test_a_failed_save_reports_it_and_keeps_the_file(tmp_path, monkeypatch):
    desktop = _config(tmp_path)
    original = _write(desktop, {"mcpServers": {}})

    def refuse(src, dst, **_kwargs):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(claude_desktop, "replace_file", refuse)

    with pytest.raises(ClaudeDesktopConfigError) as refused:
        desktop.add(ENTRY)

    assert "could not save" in refused.value.message
    assert "Nothing was changed" in refused.value.message
    assert desktop.path.read_text(encoding="utf-8") == original
    assert not any(p.name.startswith(".vireo-") for p in desktop.path.parent.iterdir())


# -- routes ------------------------------------------------------------------

@pytest.fixture
def desktop_route(app_and_db, tmp_path, monkeypatch):
    """The app with Claude Desktop's settings file in a temporary folder."""
    app, _ = app_and_db
    desktop = _config(tmp_path)
    monkeypatch.setattr(
        ClaudeDesktopConfig, "for_this_computer",
        classmethod(lambda cls, platform, server_name: ClaudeDesktopConfig(desktop.path, server_name)),
    )
    from mcp_server import connect_info

    entry = connect_info()["claude_desktop"]["mcpServers"]["vireo"]
    return app.test_client(), desktop, entry


def test_routes_add_report_and_remove(desktop_route):
    client, desktop, entry = desktop_route
    _write(desktop, {"mcpServers": {"filesystem": OTHER}})

    assert client.get("/api/system/claude-desktop").get_json()["state"] == NOT_ADDED

    added = client.post("/api/system/claude-desktop")
    assert added.status_code == 200
    body = added.get_json()
    assert body["state"] == ADDED and body["changed"] is True and body["backed_up"] is True
    assert json.loads(desktop.path.read_text(encoding="utf-8"))["mcpServers"] == {
        "filesystem": OTHER, "vireo": entry,
    }
    assert client.get("/api/system/claude-desktop").get_json()["state"] == ADDED

    removed = client.delete("/api/system/claude-desktop")
    assert removed.status_code == 200
    assert removed.get_json()["state"] == NOT_ADDED
    assert json.loads(desktop.path.read_text(encoding="utf-8"))["mcpServers"] == {"filesystem": OTHER}


def test_route_refuses_a_file_it_cannot_read(desktop_route):
    client, desktop, _entry = desktop_route
    desktop.path.write_text("{oops", encoding="utf-8")

    response = client.post("/api/system/claude-desktop")

    assert response.status_code == 409
    body = response.get_json()
    assert body["state"] == UNREADABLE
    assert body["changed"] is False
    assert "not valid JSON" in body["message"]
    assert desktop.path.read_text(encoding="utf-8") == "{oops"


def test_routes_answer_only_this_computer(desktop_route):
    client, desktop, _entry = desktop_route
    remote = {"REMOTE_ADDR": "192.168.1.20"}
    for method in ("get", "post", "delete"):
        response = getattr(client, method)("/api/system/claude-desktop", environ_base=remote)
        assert response.status_code == 403
    assert not desktop.path.exists()
