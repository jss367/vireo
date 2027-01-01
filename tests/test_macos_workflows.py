"""Exercise the packaged workflow assertions without controlling a desktop."""

import plistlib
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import macos_disposable as disposable
from scripts import macos_package_smoke as smoke

SCRIPTS = Path(smoke.__file__).parent


@pytest.fixture
def desktop(monkeypatch):
    pressed = []
    ax = SimpleNamespace(
        AXUIElementCopyAttributeValue=lambda element, key, _: (0, element.get(key)),
        AXUIElementPerformAction=lambda element, action: pressed.append((element, action)) or 0,
        AXUIElementCreateApplication=lambda pid: {"AXFrontmost": True},
        AXUIElementSetMessagingTimeout=lambda app, seconds: None,
    )
    monkeypatch.setitem(sys.modules, "ApplicationServices", ax)
    for module in ("AppKit", "Quartz"):
        monkeypatch.setitem(sys.modules, module, SimpleNamespace())
    driver = runpy.run_path(str(SCRIPTS / "macos_accessibility.py"))
    ui = driver["Desktop"](SimpleNamespace(pid=123))
    return ui, pressed


def test_menu_waits_for_webkit_to_load_before_pressing_controls(desktop, monkeypatch):
    ui, pressed = desktop
    item = {"AXRole": "AXMenuItem", "AXTitle": "Import", "AXEnabled": True}
    ui.app["AXMenuBar"] = {"AXChildren": [{"AXTitle": "View", "AXChildren": [item]}]}
    page = {"AXRole": "AXWebArea", "AXLoaded": False}
    ui.window = lambda: {"AXChildren": [page]}
    monkeypatch.setattr("time.sleep", lambda seconds: None)

    def wait(description, probe):
        if description == "page load after Import":
            assert pressed == [(item, "AXPress")]
            assert not probe()
            page.update(AXLoaded=True, AXBusy=True)
            assert not probe()
            page["AXBusy"] = False
            assert probe()
        return probe()

    ui.wait = wait
    ui.menu("Import")
    assert page["AXLoaded"]


@pytest.mark.parametrize("lookup", ["named", "control", "text"])
def test_a_page_missing_a_control_is_loaded_again_a_few_times(desktop, monkeypatch, lookup):
    ui, _ = desktop
    ui.process.poll = lambda: None
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr("time.monotonic", lambda: clock.now)
    monkeypatch.setattr("time.sleep", lambda seconds: setattr(clock, "now", clock.now + seconds))
    button = {"AXRole": "AXButton", "AXTitle": "Manage models", "AXDOMIdentifier": "Manage models", "AXEnabled": True}
    label = {"AXRole": "AXStaticText", "AXValue": "Manage models"}
    page = {"AXRole": "AXWebArea", "AXChildren": []}
    ui.window = lambda: page
    loads = []

    def menu(name, bar):
        loads.append((bar, name))
        page["AXChildren"] = [button, label] if len(loads) == listed_on_load else []

    ui.menu = menu
    find = {"named": lambda: ui.named("Manage models", within=None),
            "control": lambda: ui.control("Manage models"),
            "text": lambda: ui.text("Manage models")}[lookup]

    listed_on_load = 3
    assert ui.on_page("Settings...", find, "Vireo") in (button, label)
    assert loads == [("Vireo", "Settings...")] * 3

    # A control that is missing on every load still fails.
    loads.clear()
    listed_on_load = 4
    with pytest.raises(TimeoutError, match="Manage models"):
        ui.on_page("Settings...", find, "Vireo")
    assert len(loads) == 3

    # A wrong result is not retried.
    loads.clear()
    with pytest.raises(TimeoutError, match="the chosen path"):
        ui.on_page("Settings...", lambda: ui.wait("the chosen path", lambda: None), "Vireo")
    assert len(loads) == 1


def test_the_cull_audit_finds_the_button_without_its_unlisted_row(monkeypatch):
    accessibility = SimpleNamespace(attr=dict.get, descendants=iter, matches_path=None, press=None)
    monkeypatch.setitem(sys.modules, "macos_accessibility", accessibility)
    cull_button = runpy.run_path(str(SCRIPTS / "macos_button_audit.py"))["cull_button"]
    rows = [{"Role": "AXLink", "Title": "Review photos"}, {"Role": "AXButton", "Title": "Review import"}]
    ui = SimpleNamespace(window=lambda: rows)
    assert cull_button(ui) is None
    for title in ("Review this photo in Cull", "Review the 1 selected photo in Cull", "Continue review of May", "Open Cull"):
        button = {"Role": "AXButton", "Title": title}
        rows.append(button)
        assert cull_button(ui) is button
        rows.pop()


@pytest.mark.parametrize("children", [[], [{"AXRole": "AXSheet", "AXIdentifier": "other-panel"}]])
def test_browse_fails_when_a_press_does_not_open_the_native_picker(desktop, children):
    ui, pressed = desktop
    ui.window = lambda: {"AXChildren": children}

    def wait(description, probe):
        if not probe():
            raise TimeoutError(description)

    ui.wait = wait
    with pytest.raises(TimeoutError, match="native macOS Open panel after Export"):
        ui.pick("Browse", None, "Export")
    assert pressed == [("Browse", "AXPress")]


@pytest.mark.parametrize("initial", [0, 1])
def test_button_audit_requires_a_change_and_restores_the_initial_value(initial, monkeypatch):
    button = {"Value": initial}
    accessibility = SimpleNamespace(attr=dict.get, descendants=None, press=lambda item: None)
    monkeypatch.setitem(sys.modules, "macos_accessibility", accessibility)

    def value(item, expected):
        if item["Value"] != expected:
            raise TimeoutError("state did not change")

    ui = SimpleNamespace(value=value, control=lambda name: button)
    audit = runpy.run_path(str(SCRIPTS / "macos_button_audit.py"))
    with pytest.raises(TimeoutError, match="did not change"):
        audit["toggle"](ui, "test")

    accessibility.press = lambda item: item.update(Value=1 - item["Value"])
    audit = runpy.run_path(str(SCRIPTS / "macos_button_audit.py"))
    audit["toggle"](ui, "test")
    assert button["Value"] == initial


def test_flattened_delete_dialog_requires_the_labeled_radio_inside_the_dialog(monkeypatch):
    accessibility = SimpleNamespace(
        attr=dict.get, descendants=lambda items: iter(items or []), matches_path=None, press=None
    )
    monkeypatch.setitem(sys.modules, "macos_accessibility", accessibility)
    workflows = runpy.run_path(str(SCRIPTS / "macos_workflows.py"))
    label = "Remove from Vireo"
    unrelated = {"Role": "AXRadioButton", "Title": label}
    disk = {"Role": "AXRadioButton", "Title": "Delete from disk"}
    remove = {"Role": "AXRadioButton", "TitleUIElement": [{"Value": label}]}
    rows = [
        unrelated,
        {"DOMIdentifier": "deleteModalTitle"},
        disk,
        remove,
        {"DOMIdentifier": "deleteConfirmBtn"},
        unrelated,
    ]
    ui = SimpleNamespace(window=lambda: rows, wait=lambda name, probe: probe())
    assert workflows["delete_option"](ui, label) is remove
    rows.remove(remove)
    assert workflows["delete_option"](ui, label) is None


def test_restore_must_revert_the_rating_on_the_right_photo(monkeypatch):
    rows = [
        {"Role": "AXButton", "Title": f"{smoke.PHOTO} ★ 2 · Pick"},
        {"Role": "AXButton", "Title": "card.jpg"},
    ]
    accessibility = SimpleNamespace(attr=dict.get, descendants=iter, matches_path=None, press=None)
    monkeypatch.setitem(sys.modules, "macos_accessibility", accessibility)
    workflows = runpy.run_path(str(SCRIPTS / "macos_workflows.py"))
    notice = [{"Value": "Restored the backup from yesterday"}]

    def wait(label, probe, **kwargs):
        if not probe():
            raise TimeoutError(label)

    ui = SimpleNamespace(
        wait=wait,
        find=wait,
        find_id=lambda name: rows,
        window=lambda: notice,
        on_page=lambda name, steps, bar: steps(),
        click=lambda *args: None,
    )
    with pytest.raises(TimeoutError, match="original ratings"):
        workflows["verify_restore"](ui, smoke.PHOTO)
    rows[0]["Title"] = f"{smoke.PHOTO} ★ 4 · Pick"
    workflows["verify_restore"](ui, smoke.PHOTO)
    notice.clear()
    with pytest.raises(TimeoutError, match="restore notice"):
        workflows["verify_restore"](ui, smoke.PHOTO)


def test_system_checks_are_disabled_on_personal_and_self_hosted_macs(monkeypatch):
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.setenv("VIREO_RUNNER_ENVIRONMENT", "github-hosted")
    assert not smoke.hosted_desktop()
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setenv("VIREO_RUNNER_ENVIRONMENT", "self-hosted")
    assert not smoke.hosted_desktop()
    monkeypatch.setenv("VIREO_RUNNER_ENVIRONMENT", "github-hosted")
    assert smoke.hosted_desktop()


def test_trash_check_rejects_unexpected_mount_and_detaches_only_its_device(tmp_path, monkeypatch):
    commands = []
    entities = [{"dev-entry": "/dev/disk99"}, {"mount-point": "/Volumes/existing"}]
    monkeypatch.setattr(disposable.subprocess, "run", lambda cmd, check: commands.append(cmd))
    monkeypatch.setattr(
        disposable.subprocess, "check_output", lambda cmd: plistlib.dumps({"system-entities": entities})
    )
    with pytest.raises(RuntimeError, match="fresh disk image"), disposable.test_volume(tmp_path):
        pytest.fail("Must not use an existing volume")
    assert commands[-1] == ["hdiutil", "detach", "-force", "/dev/disk99"]


@pytest.mark.parametrize(
    ("front", "title", "showing"),
    [(True, "Photos test", True), (True, "Photos", False), (False, "Photos test", False)],
)
def test_finder_check_requires_the_named_folder_in_front(monkeypatch, tmp_path, front, title, showing):
    finder = SimpleNamespace(processIdentifier=lambda: 1)
    running = SimpleNamespace(runningApplicationsWithBundleIdentifier_=lambda bundle: [finder])
    monkeypatch.setitem(sys.modules, "AppKit", SimpleNamespace(NSRunningApplication=running))
    app = {"Frontmost": front, "FocusedWindow": {"Title": title}}
    monkeypatch.setitem(sys.modules, "ApplicationServices", SimpleNamespace(AXUIElementCreateApplication=lambda pid: app))
    monkeypatch.setitem(sys.modules, "macos_accessibility", SimpleNamespace(attr=dict.get))
    assert disposable.finder_showing(tmp_path / "Photos test") is showing


def test_recovery_requires_exact_bytes_and_an_empty_destination(tmp_path):
    original = tmp_path / "original"
    trashed = tmp_path / "trashed"
    trashed.write_bytes(b"photo")
    with pytest.raises(RuntimeError, match="intact"):
        disposable.recover(trashed, original, b"other")
    original.write_bytes(b"existing")
    with pytest.raises(RuntimeError, match="intact"):
        disposable.recover(trashed, original, b"photo")
    assert original.read_bytes() == b"existing"
    original.unlink()
    disposable.recover(trashed, original, b"photo")
    assert original.read_bytes() == b"photo" and not trashed.exists()


def test_review_marks_follow_the_pressed_buttons_and_card_badges(monkeypatch):
    accessibility = SimpleNamespace(attr=dict.get, descendants=iter, matches_path=None, press=None)
    monkeypatch.setitem(sys.modules, "macos_accessibility", accessibility)
    workflows = runpy.run_path(str(SCRIPTS / "macos_workflows.py"))
    marks = workflows["card_marks"]
    assert marks("macos-smoke.jpg Picked 4 stars") == (True, 4)
    assert marks("macos-smoke.jpg Picked ★ 2") == (True, 2)
    assert marks("macos-smoke.jpg Rejected 4 stars") == (False, 4)
    assert marks("macos-smoke.jpg") == (False, 0)
    buttons = [
        {"Role": "AXButton", "Title": "Pick", "Value": 1},
        {"Role": "AXButton", "Description": "4 stars", "Value": 0},
    ]
    ui = SimpleNamespace(find_id=lambda name: buttons)
    rated = workflows["viewer_rated"]
    assert not rated(ui, 4)
    buttons[1]["Value"] = 1
    assert rated(ui, 4)
    assert not rated(ui, 2)
    buttons[0]["Value"] = 0
    assert not rated(ui, 4)
