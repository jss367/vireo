"""Nightly checks of reversible controls with specific visible outcomes."""

from macos_accessibility import attr, descendants, press


def toggle(ui, control):
    button = ui.control(control)
    initial = attr(button, "Value")
    if initial not in (0, 1):
        raise RuntimeError(f"{control} has no checked state")
    for expected in (1 - initial, initial):
        press(button)
        ui.value(button, expected)


def cull_button(ui):
    """The button above the photos that opens them in Cull."""
    # Search the whole window: the row that holds it has no accessibility
    # role, so WebKit never lists the row itself.
    for item in descendants(ui.window()):
        title = attr(item, "Title") or ""
        if attr(item, "Role") == "AXButton" and (
            title == "Open Cull"
            or title.startswith("Continue review of ")
            or (title.startswith("Review ") and title.endswith(" in Cull"))
        ):
            return item
    return None


def visit(ui, page, control):
    print(f"Check View → {page}")
    ui.on_page(page, lambda: open_control(ui, page, control))


def open_control(ui, page, control):
    if page in ("Keywords", "Cull", "Dashboard"):
        ui.find(page, lambda: ui.find_id(control) or ui.find_id("libraryMaintenance"))
        if not ui.find_id(control):
            if page == "Keywords":
                ui.click("Manage keywords")
            elif page == "Dashboard":
                control = "saveView"
            else:
                press(ui.find("Cull review", lambda: cull_button(ui)))
    ui.control(control)
    # The Library's buttons open another page, whose controls are listed
    # before its script handles their clicks.
    ui.wait(f"{page} to load", ui.page_loaded)


def audit_buttons(ui):
    # Start outside the Library so visit() can detect a new Library route.
    ui.menu("Settings...", "Vireo")
    ui.control("settingsFindInput")
    # Only press controls with a known, reversible outcome. Never try every
    # visible button, which could upload photos or perform destructive actions.
    for page, prefixes in [
        ("Keywords", ["kwSearch"]),
        ("Highlights", ["highlightSearch", "highlightSpecies"]),
        ("Logs", ["logSearch"]),
    ]:
        visit(ui, page, prefixes[0] + "MatchCaseBtn")
        for prefix in prefixes:
            for suffix in ("MatchCaseBtn", "WholeWordBtn"):
                control = prefix + suffix
                print(f"Check {page} → {control}")
                toggle(ui, control)

    visit(ui, "Cull", "cullSettingsBtn")
    press(ui.control("cullSettingsBtn"))
    ui.control("slRejectCrop")
    press(ui.control("cullSettingsBtn"))
    ui.wait("culling preferences hidden", lambda: not ui.find_id("slRejectCrop"))

    visit(ui, "Storage", "refreshStorageBtn")
    visit(ui, "Dashboard", "dashboardRefresh")
    press(ui.control("notificationsToggle"))
    ui.wait("notification history visible", lambda: ui.find_id("notificationHistory"))
    press(ui.control("notificationsToggle"))
    ui.wait("notification history hidden", lambda: not ui.find_id("notificationHistory"))

    visit(ui, "Import", "modeCopy")
    press(ui.control("modeCopy"))
    ui.control("destInput")
    press(ui.control("modeInPlace"))
    ui.wait("archive inputs hidden", lambda: not ui.find_id("destInput"))
    ui.click("Vireo", "AXLink")
    ui.control("allPhotos")
