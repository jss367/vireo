"""Nightly checks of reversible controls with specific visible outcomes."""

from macos_accessibility import attr, press


def toggle(ui, control):
    button = ui.control(control)
    initial = attr(button, "Value")
    if initial not in (0, 1):
        raise RuntimeError(f"{control} has no checked state")
    for expected in (1 - initial, initial):
        press(button)
        ui.value(button, expected)


def visit(ui, page, control):
    print(f"Check View → {page}")
    ui.menu(page)
    # A fresh profile can first route a menu item through its Library view.
    ui.wait(page, lambda: ui.find_id(control) or ui.find_id("libraryMaintenance"))
    if not ui.find_id(control):
        ui.expand("Library tools")
        press(ui.control("leaveLibrary"))
    ui.control(control)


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

    visit(ui, "Review by species", "cullSettingsBtn")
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
    ui.control("libraryFolders")
