"""End-to-end actions performed against a disposable Vireo catalog."""

import re

from macos_accessibility import attr, descendants, matches_path, press
from PIL import Image

CARD_PHOTO = "card.jpg"


def card_marks(title):
    """Read current badge labels and older, dot-separated card text."""
    picked = bool(re.search(r"\bPicked\b|· Pick\b", title))
    rating = re.search(r"\b([1-5]) stars?\b|★\s*([1-5])\b", title)
    return picked, int(rating[1] or rating[2]) if rating else 0


def viewer_rated(ui, rating):
    """Wait for both marks before closing the viewer."""
    pressed = set()
    for item in descendants(ui.find_id("viewDialog")):
        role = attr(item, "Role")
        if role == "AXStaticText" and attr(item, "Value") == f"★ {rating} · Pick":
            return True  # Nightly checks also exercise older published packages.
        if role in ("AXButton", "AXCheckBox", "AXToggleButton") and (
            attr(item, "Value") == 1 or attr(item, "Pressed") == 1
        ):
            pressed.update((attr(item, "Title"), attr(item, "Description")))
    return {"Pick", f"{rating} stars"} <= pressed


def import_card(ui, card, archive):
    print("Copy a simulated memory card to an archive")
    Image.new("RGB", (450, 300), (255, 67, 38)).save(card / CARD_PHOTO)
    contents = (card / CARD_PHOTO).read_bytes()
    ui.menu("Import")
    press(ui.control("modeCopy"))
    ui.pick(ui.control("btnBrowseSource"), card, "Import sources")
    ui.wait(
        "memory card in import sources",
        lambda: any(attr(e, "Role") == "AXStaticText" and matches_path(e, card) for e in descendants(ui.window())),
    )
    ui.pick(ui.control("btnBrowseDestination"), archive, "Archive destination")
    ui.selected_path(ui.control("destInput"), archive)
    press(ui.control("btnPreview"))
    ui.text(CARD_PHOTO)
    press(ui.control("btnStart"))
    ui.wait(
        "verified import", lambda: any(attr(e, "Value") == "1 copied" for e in descendants(ui.window())), timeout=60
    )
    copies = list(archive.rglob(CARD_PHOTO))
    if len(copies) != 1 or copies[0].read_bytes() != contents or (card / CARD_PHOTO).read_bytes() != contents:
        raise RuntimeError("Import did not preserve the card and create exactly one identical copy")
    return copies[0]


def filter_library(ui):
    print("Filter to picks and back to all photos")
    if not ui.find_id("viewResults"):
        ui.click("Vireo", "AXLink")

    def cards():
        return [attr(e, "Title") or "" for e in descendants(ui.find_id("viewResults")) if attr(e, "Role") == "AXButton"]

    def both():
        rows = cards()
        return len(rows) == 2 and any(CARD_PHOTO in row for row in rows)

    ui.wait("both photos in the library", both)
    ui.click("⚑ Picked", "AXCheckBox")
    ui.wait("only the flagged photo", lambda: len(rows := cards()) == 1 and card_marks(rows[0])[0])
    ui.click("⚑ Picked", "AXCheckBox")
    ui.wait("cleared filter", both)


def run(ui, root, home, *, disposable):
    card = root / "Memory card"
    archive = root / "Photo archive"
    card.mkdir()
    archive.mkdir()
    archived = import_card(ui, card, archive)
    filter_library(ui)
    settings_pickers(ui, root)
    other_pickers(ui, card, root)
    library_browse(ui)
    library_export(ui, root, disposable=disposable)
    offline_recovery(ui, archive, archived, home, root)
    prepare_restore(ui)


def settings(ui, section, steps):
    def open_section():
        ui.click(section, "AXLink")
        steps()

    ui.on_page("Settings...", open_section, "Vireo")


def pick_field(ui, trigger, field, path, label):
    ui.pick(trigger, path, label)
    ui.selected_path(ui.control(field), path)


def settings_pickers(ui, root):
    def custom_model():
        ui.expand("Manage models")
        pick_field(ui, ui.named("Browse…", within=None), "customModelPath", root, "Custom model")

    def secondary_backup():
        pick_field(ui, ui.control("browseSecondary"), "secondaryFolder", root, "Secondary backup")

    def remote_target():
        ui.click("+ Add manually")
        for name in ("Local mount path", "Local archive root (chained moves)"):
            ui.pick(ui.named("Browse for " + name, within=None), root, name)
            ui.selected_path(ui.named(name, "AXTextField", None), root)

    settings(ui, "Identification", custom_model)
    settings(ui, "Storage & Backups", secondary_backup)
    settings(ui, "Import & Files", remote_target)


def other_pickers(ui, card, root):
    def pick_on_page(page, button, field, path, label):
        ui.on_page(page, lambda: pick_field(ui, ui.control(button), field, path, label))

    pick_on_page("Card cleanup", "card-cleanup-browse-btn", "card-cleanup-source", card, "Card Cleanup")
    catalog = root / "Test catalog.lrcat"
    catalog.touch()
    pick_on_page("Lightroom", "lrBrowseBtn", "catalogInput", catalog, "Lightroom catalog")
    website_and_local(ui, root)


def website_and_local(ui, root):
    ui.menu("Website")
    site = root / "Test site"
    site.mkdir()
    ui.control("publishDest")
    pick_field(ui, ui.named("Browse", within=None), "publishDest", site, "Website publish folder")
    press(ui.control("exportView"))
    # Keep the field reference across the native sheet. The web area can
    # temporarily omit the entire modal even while its controls are live.
    field = ui.control("siteExportDest")
    modal = attr(field, "Parent")
    ui.pick(ui.named("Browse", within=modal), root, "Website export")
    ui.selected_path(field, root)
    ui.click("Cancel", within=modal)
    ui.menu("Folders and history")
    ui.click("Work on all folders locally")
    ui.control("cancelStageLocalFolders")
    ui.pick(ui.named("Browse...", within=None), root, "Work Locally")
    ui.selected_path(ui.named("Create the local copy in", "AXTextField", None), root)
    press(ui.control("cancelStageLocalFolders"))


def photo_card(ui, filename):
    def lookup():
        return next(
            (item for item in descendants(ui.find_id("viewResults"))
             if attr(item, "Role") == "AXButton" and (attr(item, "Title") or "").startswith(filename)),
            None,
        )

    return ui.wait(f"Library photo {filename}", lookup)


def library_browse(ui, filename=CARD_PHOTO):
    if not ui.find_id("libraryMaintenance"):
        ui.click("Vireo", "AXLink")
    photo_card(ui, filename)


def photo_menu(ui, action, filename=CARD_PHOTO):
    ui.show_menu(photo_card(ui, filename))
    ui.click(action, "AXMenuItem")


def reopen_grid(ui):
    # After dismissing a WebKit modal, AXChildren can end at the hidden
    # dialog and omit the grid that follows it. Start the next workflow
    # from a fresh Browse page and locate the same card again.
    ui.menu("Import")
    ui.control("btnBrowseSource")
    library_browse(ui)


def library_export(ui, root, *, disposable):
    photo_menu(ui, "Export…")
    ui.pick(ui.control("browseExportDestination"), root, "Library export destination")
    ui.selected_path(ui.control("exportDest"), root)
    press(ui.control("closeViewDialog"))
    ui.wait("export dialog to close", lambda: not ui.find_id("exportDest"))
    reopen_grid(ui)
    photo_menu(ui, "Send to iNaturalist")
    # This only opens the preparation dialog. Never submit an observation.
    # Completing the local JPEG export also brings Finder to the front.
    folder = root / "iNaturalist JPEG" if disposable else None
    if folder:
        folder.mkdir()
    ui.pick(ui.control("inatQuickExportBtn"), folder, "iNaturalist JPEG export")
    if folder:
        ui.wait(
            "local JPEG export",
            lambda: any("Exported 1 JPEG" in str(attr(e, "Value")) for e in descendants(ui.window())),
            timeout=60,
        )
        (jpeg,) = folder.glob("*.jpg")
        with Image.open(jpeg) as image:
            if image.format != "JPEG":
                raise RuntimeError("Expected a local iNaturalist JPEG")
            image.load()
        ui.activate()
    ui.click("Close")
    ui.wait("iNaturalist dialog to close", lambda: not ui.find_id("inatQuickExportBtn"))
    reopen_grid(ui)


def delete_option(ui, label):
    def find():
        # WebKit can flatten the overlay. Limit the search to controls
        # between the dialog heading and its own confirmation button.
        inside = False
        for item in descendants(ui.window()):
            identifier = attr(item, "DOMIdentifier")
            if identifier == "deleteModalTitle":
                inside = True
            if identifier == "deleteConfirmBtn":
                break
            if not inside or attr(item, "Role") != "AXRadioButton":
                continue
            if any(str(attr(item, key)).startswith(label) for key in ("Title", "Description")):
                return item
            # WebKit can expose a multi-line label as a linked element.
            if any(attr(e, "Value") == label for e in descendants(attr(item, "TitleUIElement"))):
                return item

    return ui.wait(label, find)


def offline_recovery(ui, archive, archived, home, root):
    print("Simulate a disconnected archive and recover the cached original")
    original = archived.read_bytes()
    photo_menu(ui, "Local storage")
    ui.click("Cache originals for offline use", "AXMenuItem")
    cache = home / "Library/Application Support/Vireo/offline/originals"
    ui.wait(
        "byte-identical offline copy", lambda: any(f.read_bytes() == original for f in cache.glob("*.jpg")), timeout=45
    )
    disconnected = root / "Disconnected"
    recovery = root / "Recovered"
    recovery.mkdir()
    archive.rename(disconnected)
    try:
        photo_menu(ui, "Delete photo…")
        # Stay on Remove from Vireo. Never confirm removal or permanent deletion.
        ui.value(delete_option(ui, "Remove from Vireo"), 1)
        press(ui.control("deleteConfirmBtn"))
        ui.pick(ui.named("Save a Copy…", within="vireoConfirmDialog"), recovery, "Save offline copy")
        ui.text("Offline copies saved", "vireoConfirmDialog")
        copies = list(recovery.rglob(CARD_PHOTO))
        if len(copies) != 1 or copies[0].read_bytes() != original:
            raise RuntimeError("Offline recovery did not return the original bytes")
        ui.click("OK", within="vireoConfirmDialog")
        ui.wait("recovery dialog to close", lambda: not ui.find_id("vireoConfirmDialog"))
        photo_card(ui, CARD_PHOTO)
    finally:
        disconnected.rename(archive)


def manual_backup_button(ui):
    for item in descendants(ui.window()):
        if attr(item, "Role") == "AXRow":
            cells = list(descendants(item))
            if any(attr(cell, "Value") == "Back up now" for cell in cells):
                return next((e for e in cells if attr(e, "Title") == "Restore…" and attr(e, "Enabled")), None)


def prepare_restore(ui):
    print("Back up the test catalog, change the rating and prepare a restore")

    def back_up():
        press(ui.control("catalogBackupNowBtn"))
        ui.find("manual catalog backup", lambda: manual_backup_button(ui), timeout=60)

    settings(ui, "Storage & Backups", back_up)
    ui.click("Vireo", "AXLink")

    def picked():
        return next(
            (
                e
                for e in descendants(ui.find_id("viewResults"))
                if attr(e, "Role") == "AXButton" and card_marks(attr(e, "Title") or "") == (True, 4)
            ),
            None,
        )

    press(ui.wait("four-star pick before restore", picked))
    ui.named("Edit photo")
    ui.shortcut(19)  # 2
    ui.wait("Pick and two stars in the viewer", lambda: viewer_rated(ui, 2))
    press(ui.control("closeViewDialog"))

    def choose_restore():
        press(ui.find("manual Restore button", lambda: manual_backup_button(ui)))
        ui.click("Prepare restore")

    settings(ui, "Storage & Backups", choose_restore)
    ui.named("Cancel restore", within=None)


def verify_restore(ui, filename):
    print("Verify the restored catalog after relaunch")

    def restored():
        titles = [
            attr(item, "Title") or ""
            for item in descendants(ui.find_id("viewResults"))
            if attr(item, "Role") == "AXButton"
        ]
        return (
            len(titles) == 2
            and any(filename in t and card_marks(t) == (True, 4) for t in titles)
            and any(CARD_PHOTO in t and card_marks(t)[1] == 0 for t in titles)
        )

    ui.wait("original ratings and both photos after restore", restored, timeout=45)
    settings(ui, "Storage & Backups", lambda: ui.find(
        "successful restore notice",
        lambda: any("Restored the backup from" in str(attr(e, "Value")) for e in descendants(ui.window())),
    ))
