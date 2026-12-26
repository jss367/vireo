"""System-wide integration tests for disposable Macs only."""

import os
import plistlib
import subprocess
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import unquote, urlsplit


@contextmanager
def test_volume(root):
    """Give the Trash check its own empty volume, including its own .Trashes."""
    image = root / "temporary.dmg"
    name = root.name
    subprocess.run(["hdiutil", "create", "-quiet", "-size", "64m", "-fs", "HFS+", "-volname", name, image], check=True)
    attached = subprocess.check_output(["hdiutil", "attach", "-nobrowse", "-plist", image])
    entities = plistlib.loads(attached)["system-entities"]
    try:
        (volume,) = [Path(e["mount-point"]) for e in entities if "mount-point" in e]
        if volume != Path("/Volumes") / name or not volume.is_mount():
            raise RuntimeError("Refusing to test Trash outside the fresh disk image")
        yield volume
    finally:
        subprocess.run(["hdiutil", "detach", entities[0]["dev-entry"]], check=True)


def finder_showing(directory):
    import AppKit
    import ApplicationServices as ax
    from macos_accessibility import attr

    finder = AppKit.NSWorkspace.sharedWorkspace().frontmostApplication()
    if not finder or finder.bundleIdentifier() != "com.apple.finder":
        return False
    app = ax.AXUIElementCreateApplication(finder.processIdentifier())
    url = attr(attr(app, "FocusedWindow"), "Document")
    return url and Path(unquote(urlsplit(url).path)).resolve() == directory.resolve()


def recover(trashed, original, expected):
    if (
        original.exists()
        or original.is_symlink()
        or not trashed.is_file()
        or trashed.is_symlink()
        or trashed.read_bytes() != expected
    ):
        raise RuntimeError("The generated original did not reach the test volume's Trash intact")
    trashed.rename(original)
    if original.read_bytes() != expected:
        raise RuntimeError("The recovered original changed")


def check_system_actions(ui, volume, original):
    import AppKit
    from macos_accessibility import press
    from macos_workflows import classic_browse, delete_option, photo_menu

    if not volume.is_mount() or original.resolve().parent != volume / "Photos":
        raise RuntimeError("Refusing to remove a file outside the dedicated test volume")
    expected = original.read_bytes()
    classic_browse(ui, original.name)

    print("Check Copy path on the disposable clipboard")
    board = AppKit.NSPasteboard.generalPasteboard()
    before = board.changeCount()
    photo_menu(ui, "Copy path", original.name)
    ui.wait(
        "the generated path on the clipboard",
        lambda: board.changeCount() != before and board.stringForType_(AppKit.NSPasteboardTypeString) == str(original),
    )

    print("Reveal the generated photo in Finder")
    photo_menu(ui, "Reveal in Finder", original.name)
    ui.wait("Finder to open the generated photo's folder", lambda: finder_showing(original.parent))
    ui.activate()

    print("Trash and recover the generated photo on its own disk image")
    trashed = volume / ".Trashes" / str(os.getuid()) / original.name
    if trashed.exists() or not trashed.resolve().is_relative_to(volume):
        raise RuntimeError("Unexpected Trash destination")
    photo_menu(ui, "Delete photo…", original.name)
    ui.text("Delete photo?")
    disk = delete_option(ui, "Delete from disk")
    press(disk)
    ui.value(disk, 1)
    press(ui.control("deleteConfirmBtn"))
    # Never accept any fallback prompt for permanent deletion.
    # The backend briefly reserves the Trash name before the move commits.
    ui.wait(
        "generated file in Trash",
        lambda: not original.exists() and trashed.is_file() and not ui.find_id("deleteModal"),
        timeout=45,
    )
    recover(trashed, original, expected)
