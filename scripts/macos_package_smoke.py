"""Drive a copy of Vireo.app or a release DMG with an isolated macOS profile."""

import argparse
import hashlib
import json
import os
import plistlib
import signal
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from contextlib import contextmanager, suppress
from pathlib import Path

from PIL import Image

PHOTO = "macos-smoke.jpg"
SIZE = (512, 320)
COLOR = (25, 135, 235)


def copy_package(source, root):
    """Mount read-only and leave the original application and its signature untouched."""
    bundle = root / "Vireo.app"
    if source.suffix == ".dmg":
        mount = root / "volume"
        subprocess.run(["hdiutil", "attach", "-readonly", "-nobrowse", "-mountpoint", mount, source], check=True)
        try:
            subprocess.run(["ditto", mount / "Vireo.app", bundle], check=True)
        finally:
            subprocess.run(["hdiutil", "detach", mount], check=True)
    elif source.suffix == ".app":
        subprocess.run(["ditto", source, bundle], check=True)
    else:
        raise ValueError("Expected a Vireo .app or .dmg")
    subprocess.run(["codesign", "--verify", "--deep", "--strict", bundle], check=True)
    info = plistlib.loads((bundle / "Contents/Info.plist").read_bytes())
    if info["CFBundleIdentifier"] != "com.vireo.app":
        raise ValueError("Unexpected bundle identifier")
    print("Testing Vireo", info["CFBundleShortVersionString"])
    return bundle / "Contents/MacOS/vireo"


def launch(executable, home, log):
    # Launch the executable directly. Launch Services can reuse an existing
    # Vireo, and the desktop can attach to a server in an existing profile.
    # Also deny the real catalog paths if either half ignores its test HOME.
    tmp = home / "tmp"
    tmp.mkdir(exist_ok=True)
    return subprocess.Popen(
        [
            "/usr/bin/sandbox-exec",
            "-D",
            f"LEGACY={Path.home() / '.vireo'}",
            "-D",
            f"DATA={Path.home() / 'Library/Application Support/Vireo'}",
            "-D",
            f"CACHE={Path.home() / 'Library/Caches/Vireo'}",
            "-p",
            "(version 1)(allow default)(deny file-read* file-write* "
            '(subpath (param "LEGACY"))(subpath (param "DATA"))(subpath (param "CACHE")))',
            executable,
        ],
        cwd=home,
        env={
            "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
            "HOME": str(home),
            "CFFIXED_USER_HOME": str(home),
            "TMPDIR": f"{tmp}/",
            "LANG": "en_US.UTF-8",
            # Keep the updater offline. Local desktop/sidecar traffic stays direct.
            "HTTPS_PROXY": "http://127.0.0.1:1",
            "NO_PROXY": "127.0.0.1,localhost",
        },
        start_new_session=True,
        stdout=log,
        stderr=subprocess.STDOUT,
    )


def check_runtime(path, pid):
    if not path.is_file():
        return False
    runtime = json.loads(path.read_text())
    try:
        group = os.getpgid(runtime["pid"])
    except ProcessLookupError:
        # A normal quit can leave a stale descriptor until the next launch.
        return False
    if Path(runtime["db_path"]).resolve() != path.parent / "vireo.db" or group != pid:
        raise RuntimeError("Refusing to drive a catalog or sidecar outside the test session")
    return runtime["pid"]


@contextmanager
def session(executable, home, diagnostics):
    from macos_accessibility import Desktop

    runtime = home / "Library/Application Support/Vireo/runtime.json"
    log = home / "desktop.log"
    with log.open("ab") as output:
        process = launch(executable, home, output)
    server = None
    ui = None
    try:
        ui = Desktop(process)
        server = ui.wait("isolated bundled server", lambda: check_runtime(runtime, process.pid), timeout=90)
        ui.wait("desktop window", ui.window, timeout=30)
        ui.activate()
        yield ui
        ui.quit()
    except Exception as failure:
        if diagnostics and ui and process.poll() is None:
            try:
                ui.diagnostics(diagnostics)
            except Exception as error:
                failure.add_note(f"Could not save desktop diagnostics: {error}")
        raise
    finally:
        # A crashed desktop can leave a server in its private process group.
        # Never signal a PID read from runtime.json or find processes by name.
        with suppress(ProcessLookupError):
            if process.poll() is None or (server and os.getpgid(server) == process.pid):
                os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=10)


def import_and_flag(ui, source):
    from macos_accessibility import attr, descendants, press

    print("Complete first run without downloading models")
    press(ui.control("skipLink", timeout=45))
    ui.wait(
        "empty library",
        lambda: any(attr(e, "Value") == "Your library is empty" for e in descendants(ui.find_id("viewResults"))),
        timeout=30,
    )
    print("Add one photo in place through Library folders")
    ui.expand("Folders")
    press(ui.control("libraryFolders"))
    press(ui.named("Add folder"))
    # Type the path here so a picker regression can still reach Export → Browse.
    ui.fill(ui.named("Folder path", "AXTextField"), str(source))
    press(ui.named("Review folder"))
    press(ui.named("Save folder"))
    press(ui.named("Add 1 in place"))
    ui.wait(
        "import queued",
        lambda: any(str(attr(e, "Value")).startswith("Queued 1 ") for e in descendants(ui.find_id("viewDialog"))),
    )
    press(ui.control("closeViewDialog"))

    # The library doesn't refresh itself when the asynchronous import finishes.
    next_refresh = 0.0

    def refresh():
        nonlocal next_refresh
        if card := photo_card(ui):
            return card
        if time.monotonic() >= next_refresh:
            press(ui.control("refreshView"))
            next_refresh = time.monotonic() + 2
        return None

    ui.wait("imported photo in grid", refresh, timeout=60)
    print("Mark the imported photo as a pick")
    press(ui.named(f"Select {PHOTO}", "AXCheckBox", "viewResults"))
    press(ui.control("actionMenu"))
    press(ui.named("Set flag to Pick", "AXMenuItem", "actionItems"))
    ui.wait("Pick on the photo", lambda: photo_card(ui, picked=True))


def photo_card(ui, picked=False):
    from macos_accessibility import attr, descendants
    from macos_workflows import card_marks

    for item in descendants(ui.find_id("viewResults")):
        if attr(item, "Role") == "AXButton":
            title = attr(item, "Title") or ""
            if PHOTO in title and (not picked or card_marks(title)[0]):
                return item
    return None


def configure_test_editor(home):
    """Only in the isolated profile. The helper records arguments without opening a real editor."""
    settings = home / "Library/Application Support/Vireo/config.json"
    config = json.loads(settings.read_text())
    editor = home / "Test editor"
    editor.write_text("#!/bin/sh\nprintf '%s\\0' \"$@\" > \"$0.receipt\"\n")
    editor.chmod(0o700)
    config["external_editors"] = [{"name": "Test editor", "path": str(editor)}]
    settings.write_text(json.dumps(config))
    return home / "Test editor.receipt"


def check_external_editor(ui, original, receipt):
    from macos_accessibility import attr, press

    print("Send the selected photo to the isolated external editor from the native Photo menu")
    ui.wait("saved pick in library", lambda: photo_card(ui, picked=True), timeout=45)
    select = ui.named(f"Select {PHOTO}", "AXCheckBox", "viewResults")
    if not attr(select, "Value"):
        press(select)
        ui.wait("selected photo", lambda: attr(select, "Value"))
    ui.menu("Open in External Editor", "Photo")
    ui.wait("external editor received a path", lambda: receipt.is_file() and receipt.stat().st_size)
    if receipt.read_bytes() != os.fsencode(original) + b"\0":
        raise RuntimeError("External editor received unexpected photos")


def export_photo(ui, destination):
    from macos_accessibility import attr, press
    from macos_workflows import card_marks, viewer_rated

    print("Check saved pick, rate by keyboard, undo and redo")
    press(ui.wait("saved pick in library", lambda: photo_card(ui, picked=True), timeout=45))
    ui.named("Edit photo")
    ui.shortcut(21)  # 4
    ui.wait("Pick and four stars in the viewer", lambda: viewer_rated(ui, 4))
    press(ui.control("closeViewDialog"))

    def check_rating(expected):
        def matches():
            card = photo_card(ui, picked=True)
            return card and (card_marks(attr(card, "Title"))[1] == 4) == expected

        ui.wait(f"four-star rating present = {expected}", matches)

    check_rating(True)
    press(ui.control("historyUndoBtn"))
    check_rating(False)
    press(ui.control("historyRedoBtn"))
    check_rating(True)
    print("Save a rotation in the photo editor")
    press(photo_card(ui, picked=True))
    press(ui.named("Edit photo"))
    ui.control("exportBtn", timeout=30)
    ui.click("Rotate Right")
    ui.text("rotate 90")
    print("Cancel navigation with unsaved edits and keep the rotation")
    ui.click("Back")
    ui.text("Discard unsaved edits to this photo?")
    ui.click("Cancel")
    ui.text("rotate 90")
    press(ui.control("saveBtn"))
    ui.wait(
        "edit saved",
        lambda: not attr(ui.find_id("saveBtn"), "Enabled") and attr(ui.find_id("exportBtn"), "Title") == "Export…",
    )
    press(ui.control("exportBtn"))
    field = ui.control("exportDest")
    if attr(field, "Value"):
        raise RuntimeError("Expected an empty custom destination in the new profile")
    print("Use Export → Browse and choose a folder in the macOS Open panel")
    ui.browse("exportOverlay", destination)
    ui.selected_path(field, destination)
    print("Reopen the native chooser and cancel")
    ui.browse("exportOverlay")
    ui.selected_path(field, destination)
    print("Save a preset with rating metadata, reopen the editor and export")
    rating = ui.control("exportMetadataRating")
    if not attr(rating, "Value"):
        press(rating)
    ui.value(rating, 1)
    press(ui.control("exportPresetSaveBtn"))
    # WebKit exposes the modal input via focus before it appears in AXChildren.
    ui.wait(
        "preset name field", lambda: attr(attr(ui.app, "FocusedUIElement"), "DOMIdentifier") == "exportPresetDialogName"
    )
    ui.fill(attr(ui.app, "FocusedUIElement"), "Desktop test")
    ui.shortcut(36)  # Return submits the preset form.
    ui.value(ui.control("exportPreset"), "Desktop test")
    ui.click("Cancel", within="exportOverlay")
    ui.click("Back")
    press(ui.named("Edit photo"))
    ui.text("rotate 90")
    press(ui.control("exportBtn"))
    ui.value(ui.control("exportPreset"), "Desktop test")
    ui.selected_path(ui.control("exportDest"), destination)
    ui.value(ui.control("exportMetadataRating"), 1)
    press(ui.control("exportSubmitBtn"))
    ui.wait("export to finish", lambda: (destination / PHOTO).is_file() and not ui.find_id("exportOverlay"), timeout=60)


def check_library_picker(ui, destination):
    from macos_accessibility import press

    print("Return to the viewer and check Browse in Library folders")
    press(ui.named("Back", within=None))
    ui.named("Edit photo")
    press(ui.control("closeViewDialog"))
    ui.expand("Folders")
    press(ui.control("libraryFolders"))
    press(ui.named("Add folder"))
    ui.browse("viewDialog", destination)
    path = ui.named("Folder path", "AXTextField")
    ui.selected_path(path, destination)
    press(ui.named("Cancel"))
    ui.named("Add folder")
    press(ui.control("closeViewDialog"))


def verify_files(original, digest, destination, *, edited=False):
    if hashlib.sha256(original.read_bytes()).digest() != digest or set(original.parent.iterdir()) != {original}:
        raise RuntimeError("Export modified the source directory or original photo")
    with Image.open(destination / PHOTO) as result:
        result.load()
        expected_size = SIZE[::-1] if edited else SIZE
        if (
            result.format != "JPEG"
            or result.size != expected_size
            or any(
                abs(a - b) > 5
                for a, b in zip(result.getpixel((result.width // 2, result.height // 2)), COLOR, strict=True)
            )
        ):
            raise RuntimeError("Export is not the expected full-size JPEG")
        if edited:
            xmp = ET.fromstring(result.info.get("xmp", b"<empty/>"))
            if xmp.findtext(".//{http://ns.adobe.com/xap/1.0/}Rating") != "4":
                raise RuntimeError("The saved preset did not export the four-star rating")


def webview_errors(home, root):
    log = home / "desktop.log"
    if not log.is_file():
        return
    for line in log.read_text(errors="replace").splitlines():
        if "Unhandled promise rejection:" not in line and "Uncaught error:" not in line:
            continue
        line = line.replace(str(root), "<test>")
        # WebKit reports this layout warning during transitions. Keep other
        # errors (including other ResizeObserver errors) fatal.
        if "Uncaught error: ResizeObserver loop completed with undelivered notifications." in line:
            print(line, file=sys.stderr)
            continue
        yield line


def system_actions(executable, root, home, original, diagnostics):
    from macos_disposable import check_system_actions, test_volume

    with test_volume(root) as volume:
        directory = volume / "Photos"
        directory.mkdir()
        photo = directory / PHOTO
        photo.write_bytes(original.read_bytes())
        home.mkdir()
        with session(executable, home, diagnostics) as ui:
            import_and_flag(ui, directory)
            check_system_actions(ui, volume, photo)


def run(package, root, diagnostics, *, audit=False):
    import macos_workflows as workflows

    executable = copy_package(package, root)
    source = root / "Photo library"
    source.mkdir()
    original = source / PHOTO
    Image.new("RGB", SIZE, COLOR).save(original)
    digest = hashlib.sha256(original.read_bytes()).digest()
    destination = root / f"Export destination {root.name}"
    destination.mkdir()
    home = root / "profile"
    home.mkdir()
    system_home = root / "system-profile"
    disposable = audit and hosted_desktop()
    try:
        with session(executable, home, diagnostics) as ui:
            import_and_flag(ui, source)
            if audit:
                from macos_button_audit import audit_buttons

                audit_buttons(ui)
        receipt = configure_test_editor(home)
        with session(executable, home, diagnostics) as ui:
            check_external_editor(ui, original, receipt)
            export_photo(ui, destination)
            check_library_picker(ui, destination)
            verify_files(original, digest, destination, edited=True)
            workflows.run(ui, root, home, disposable=disposable)
        with session(executable, home, diagnostics) as ui:
            workflows.verify_restore(ui, PHOTO)
        if disposable:
            system_actions(executable, root, system_home, original, diagnostics)
        elif audit:
            print("Skipping clipboard, Finder and Trash checks outside a disposable GitHub-hosted Mac")
        verify_files(original, digest, destination, edited=True)
    finally:
        # Only surface webview errors. Never upload the profile or runtime token.
        errors = [line for profile in (home, system_home) for line in webview_errors(profile, root)]
        if errors:
            print(*errors, sep="\n", file=sys.stderr)
            if diagnostics:
                (diagnostics / "webview-errors.txt").write_text("\n".join(errors))
    if errors:
        raise RuntimeError("Unhandled webview errors during the packaged test")
    print("PASS — exported the expected JPEG and preserved the source")


def hosted_desktop():
    return os.environ.get("GITHUB_ACTIONS") == "true" and os.environ.get("VIREO_RUNNER_ENVIRONMENT") == "github-hosted"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path, help="Path to a trusted Vireo.app or Vireo DMG")
    parser.add_argument(
        "--diagnostics", type=Path, help="Save accessibility identifiers and an optional window capture on failure"
    )
    parser.add_argument(
        "--audit",
        action="store_true",
        help="Also exercise reversible controls and, on GitHub-hosted Macs, system actions",
    )
    args = parser.parse_args()
    if sys.platform != "darwin":
        parser.error("This test requires a macOS desktop")
    from macos_accessibility import preflight

    preflight()
    if args.diagnostics:
        args.diagnostics.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir="/private/tmp", prefix="vireo-package-") as directory:
        run(args.package.resolve(strict=True), Path(directory), args.diagnostics, audit=args.audit)


if __name__ == "__main__":
    main()
