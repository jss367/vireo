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
    press(ui.named("Set flag…"))
    press(ui.named("Apply flag"))
    ui.wait("Pick on the photo", lambda: photo_card(ui, picked=True))


def photo_card(ui, picked=False):
    from macos_accessibility import attr, descendants

    for item in descendants(ui.find_id("viewResults")):
        if attr(item, "Role") == "AXButton":
            title = attr(item, "Title") or ""
            if PHOTO in title and (not picked or "· Pick" in title):
                return item
    return None


def export_photo(ui, destination):
    from macos_accessibility import attr, press

    print("Check saved flag after restart and open the photo editor")
    press(ui.wait("saved pick in library", lambda: photo_card(ui, picked=True), timeout=45))
    press(ui.named("Edit photo"))
    press(ui.control("exportBtn", timeout=30))
    field = ui.control("exportDest")
    if attr(field, "Value"):
        raise RuntimeError("Expected an empty custom destination in the new profile")
    print("Use Export → Browse and choose a folder in the macOS Open panel")
    ui.browse("exportOverlay", destination)
    ui.wait("destination field to reflect selection", lambda: attr(field, "Value") == str(destination))
    print("Reopen the native chooser and cancel")
    ui.browse("exportOverlay")
    if attr(field, "Value") != str(destination):
        raise RuntimeError("Cancel changed the export destination")
    print("Export a JPEG to the chosen folder")
    press(ui.control("exportSubmitBtn"))
    ui.wait("export to finish", lambda: (destination / PHOTO).is_file() and not ui.find_id("exportOverlay"), timeout=60)


def check_library_picker(ui, destination):
    from macos_accessibility import attr, press

    print("Return to the viewer and check Browse in Library folders")
    press(ui.named("Back", within=None))
    ui.named("Edit photo")
    press(ui.control("closeViewDialog"))
    press(ui.control("libraryFolders"))
    press(ui.named("Add folder"))
    ui.browse("viewDialog", destination)
    path = ui.named("Folder path", "AXTextField")
    ui.wait("library folder selection", lambda: attr(path, "Value") == str(destination))
    press(ui.named("Cancel"))
    ui.named("Add folder")


def verify_files(original, digest, destination):
    if hashlib.sha256(original.read_bytes()).digest() != digest or set(original.parent.iterdir()) != {original}:
        raise RuntimeError("Export modified the source directory or original photo")
    with Image.open(destination / PHOTO) as result:
        result.load()
        if (
            result.format != "JPEG"
            or result.size != SIZE
            or any(abs(a - b) > 5 for a, b in zip(result.getpixel((256, 160)), COLOR, strict=True))
        ):
            raise RuntimeError("Export is not the expected full-size JPEG")


def run(package, root, diagnostics):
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
    log = home / "desktop.log"
    try:
        with session(executable, home, diagnostics) as ui:
            import_and_flag(ui, source)
        with session(executable, home, diagnostics) as ui:
            export_photo(ui, destination)
            check_library_picker(ui, destination)
        verify_files(original, digest, destination)
    finally:
        # Only surface webview errors. Never upload the profile or runtime token.
        errors = [
            line.replace(str(root), "<test>")
            for line in log.read_text(errors="replace").splitlines()
            if "Unhandled promise rejection:" in line or "Uncaught error:" in line
        ]
        if errors:
            print(*errors, sep="\n", file=sys.stderr)
            if diagnostics:
                (diagnostics / "webview-errors.txt").write_text("\n".join(errors))
    if errors:
        raise RuntimeError("Unhandled webview errors during the packaged test")
    print("PASS — exported the expected JPEG and preserved the source")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path, help="Path to a trusted Vireo.app or Vireo DMG")
    parser.add_argument(
        "--diagnostics", type=Path, help="Save accessibility identifiers and an optional window capture on failure"
    )
    args = parser.parse_args()
    if sys.platform != "darwin":
        parser.error("This test requires a macOS desktop")
    from macos_accessibility import preflight

    preflight()
    if args.diagnostics:
        args.diagnostics.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir="/private/tmp", prefix="vireo-package-") as directory:
        run(args.package.resolve(strict=True), Path(directory), args.diagnostics)


if __name__ == "__main__":
    main()
