"""The navbar's ? menu, the status bar's panel toggle and the names of jobs.

The ? in the navbar opens a menu with a text label for each control: Help,
Keyboard shortcuts, Report an issue, Advanced mode and Theme. The icons and the
status bar text take their color from theme tokens that stay readable on every
theme's bar.
"""

import re

import pytest
from playwright.sync_api import expect

THEMES = ["vireo-dark", "vireo-light", "classic-dark", "vireo-gold", "high-contrast"]

# WCAG contrast of an element's text color against the bar it sits on.
CONTRAST = """([selector, barSelector]) => {
    const channel = value => {
        const c = value / 255;
        return c <= 0.03928 ? c / 12.92 : Math.pow((c + 0.055) / 1.055, 2.4);
    };
    const luminance = color => {
        const [r, g, b] = color.match(/[\\d.]+/g).map(Number);
        return 0.2126 * channel(r) + 0.7152 * channel(g) + 0.0722 * channel(b);
    };
    const text = luminance(getComputedStyle(document.querySelector(selector)).color);
    const bar = luminance(getComputedStyle(document.querySelector(barSelector)).backgroundColor);
    return (Math.max(text, bar) + 0.05) / (Math.min(text, bar) + 0.05);
}"""


def _open_menu(page):
    toggle = page.get_by_role("button", name="Help and options", exact=True)
    toggle.click()
    menu = page.get_by_role("menu", name="Help and options", exact=True)
    expect(menu).to_be_visible()
    expect(toggle).to_have_attribute("aria-expanded", "true")
    return menu


def test_menu_labels_every_control_and_escape_closes_it(live_server, page):
    page.goto(live_server["url"] + "/library")
    toggle = page.get_by_role("button", name="Help and options", exact=True)
    expect(toggle).to_have_attribute("aria-expanded", "false")
    menu = _open_menu(page)

    expect(menu.get_by_role("menuitem")).to_have_text(
        ["Help F1", "Keyboard shortcuts ?", "Report an issue"])
    expect(menu.get_by_role("menuitemcheckbox", name="Advanced mode Off", exact=True)).to_be_visible()
    theme_group = menu.get_by_role("group", name="Theme", exact=True)
    expect(theme_group.get_by_role("menuitemradio")).to_have_text(
        ["Vireo Dark", "Vireo Light", "Classic Dark", "Vireo Gold", "High Contrast"])
    expect(menu.get_by_role("menuitemradio", checked=True)).to_have_text("Vireo Gold")
    # The first item has focus, and the arrow keys walk the items.
    expect(menu.get_by_role("menuitem", name="Help F1", exact=True)).to_be_focused()
    page.keyboard.press("ArrowUp")
    expect(menu.get_by_role("menuitemradio", name="High Contrast", exact=True)).to_be_focused()

    page.keyboard.press("Escape")
    expect(menu).to_be_hidden()
    expect(toggle).to_have_attribute("aria-expanded", "false")
    expect(toggle).to_be_focused()


def test_keys_in_the_open_menu_do_not_reach_page_shortcuts(live_server, page):
    page.goto(live_server["url"] + "/library")
    # Stand-ins for page bindings such as rapid review's arrow-key burst
    # navigation and its p/x decisions, which Keymap dispatches in capture.
    page.evaluate("""() => {
        window.__pageShortcuts = [];
        for (const key of ['arrowdown', 'arrowup', 'p']) {
            Keymap.register('menu-test', {key, action: () => { window.__pageShortcuts.push(key); }});
        }
        Keymap.setScope('menu-test');
    }""")
    menu = _open_menu(page)
    page.keyboard.press("ArrowDown")
    page.keyboard.press("ArrowDown")
    expect(menu.get_by_role("menuitem", name="Report an issue", exact=True)).to_be_focused()
    page.keyboard.press("ArrowUp")
    expect(menu.get_by_role("menuitem", name="Keyboard shortcuts ?", exact=True)).to_be_focused()
    page.keyboard.press("p")
    assert page.evaluate("window.__pageShortcuts") == []
    expect(menu).to_be_visible()
    # Once the menu is closed the page's shortcuts work again.
    page.keyboard.press("Escape")
    expect(menu).to_be_hidden()
    page.keyboard.press("p")
    assert page.evaluate("window.__pageShortcuts") == ["p"]


@pytest.mark.parametrize(("item", "opened"), [
    ("Help F1", "#helpModal.active"),
    ("Keyboard shortcuts ?", "#shortcutsCheatSheet.open"),
    ("Report an issue", "#reportModal.active"),
])
def test_item_opens_its_surface_and_closes_the_menu(live_server, page, item, opened):
    page.goto(live_server["url"] + "/library")
    menu = _open_menu(page)
    menu.get_by_role("menuitem", name=item, exact=True).click()
    expect(page.locator(opened)).to_be_visible()
    expect(menu).to_be_hidden()


def test_f1_opens_help_without_the_menu(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.keyboard.press("F1")
    expect(page.locator("#helpModal.active")).to_be_visible()
    expect(page.get_by_role("menu", name="Help and options", exact=True)).to_be_hidden()
    expect(page.locator("#helpSearchInput")).to_be_focused()


@pytest.mark.parametrize("trigger", ["menu", "F1"])
def test_library_help_opens_at_library_views(live_server, page, trigger):
    page.goto(live_server["url"] + "/library?source=library")
    if trigger == "menu":
        _open_menu(page).get_by_role("menuitem", name="Help F1", exact=True).click()
    else:
        page.keyboard.press("F1")
    heading = page.locator("#helpResults .help-category", has_text="Library views")
    expect(heading).to_be_in_viewport()
    assert heading.evaluate("el => el.getBoundingClientRect().top - el.parentElement.getBoundingClientRect().top") < 40
    expect(page.locator("#helpResults")).to_contain_text("What do the Browse by sections show?")


def test_website_shares_the_sidebar_but_opens_help_at_the_top(live_server, page):
    page.goto(live_server["url"] + "/website")
    expect(page.locator("#reorderSections")).to_be_visible()
    page.keyboard.press("F1")
    expect(page.locator("#helpResults .help-category").first).to_be_in_viewport()


def test_advanced_mode_shows_its_state_and_keeps_the_menu_open(live_server, page):
    page.goto(live_server["url"] + "/library")
    menu = _open_menu(page)
    item = menu.locator("#devModeToggle")
    expect(item).to_have_attribute("aria-checked", "false")
    item.click()
    expect(item).to_have_attribute("aria-checked", "true")
    expect(item).to_have_text("Advanced mode On")
    expect(page.locator("html")).to_have_attribute("data-advanced-mode", "true")
    expect(menu).to_be_visible()
    # The state is read again when another page opens the menu.
    page.goto(live_server["url"] + "/library")
    expect(_open_menu(page).locator("#devModeToggle")).to_have_text("Advanced mode On")


def test_theme_is_chosen_by_name(live_server, page):
    page.goto(live_server["url"] + "/library")
    menu = _open_menu(page)
    menu.get_by_role("menuitemradio", name="Vireo Light", exact=True).click()
    expect(page.locator("html")).to_have_attribute("data-theme", "vireo-light")
    expect(menu.get_by_role("menuitemradio", checked=True)).to_have_text("Vireo Light")
    expect(menu).to_be_visible()
    assert page.evaluate("localStorage.getItem('vireo_theme')") == "vireo-light"
    # A theme set elsewhere (Settings) is the one the menu marks.
    page.evaluate("window.setTheme('classic-dark')")
    expect(menu.get_by_role("menuitemradio", checked=True)).to_have_text("Classic Dark")


def test_panel_toggles_say_what_they_open(live_server, page):
    page.goto(live_server["url"] + "/library")
    arrow = page.locator("#bpArrow")
    icon = page.locator("#navPanelToggle")
    for control in (arrow, icon):
        expect(control).to_have_role("button")
        expect(control).to_have_accessible_name("Show jobs, history and logs")
        expect(control).to_have_attribute("title", "Show jobs, history and logs")
        expect(control).to_have_attribute("aria-expanded", "false")
    arrow.click()
    expect(page.locator("#bottomPanel.open")).to_be_visible()
    for control in (arrow, icon):
        expect(control).to_have_accessible_name("Hide jobs, history and logs")
        expect(control).to_have_attribute("aria-expanded", "true")
    # The open state is restored, with its labels, on the next page.
    page.goto(live_server["url"] + "/library")
    expect(page.locator("#bpArrow")).to_have_attribute("aria-expanded", "true")
    page.locator("#navPanelToggle").click()
    expect(page.locator("#bpArrow")).to_have_accessible_name("Show jobs, history and logs")


@pytest.mark.parametrize("theme", THEMES)
def test_icons_and_status_text_are_readable_in_every_theme(live_server, page, theme):
    # Keep the idle text stable even when a folder check starts during page load.
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": []}))
    page.goto(live_server["url"] + "/library")
    # The icons fade between colors; read the color the theme settles on.
    page.add_style_tag(content="* { transition: none !important; }")
    page.evaluate("theme => window.setTheme(theme)", theme)
    expect(page.locator("#jobSummary")).to_have_text("No active jobs")
    for selector in ("#notificationsToggle", "#helpToggle", "#navPanelToggle"):
        assert page.evaluate(CONTRAST, [selector, ".navbar"]) >= 4.5, selector
    for selector in ("#jobSummary", "#bpArrow"):
        assert page.evaluate(CONTRAST, [selector, "#bottomToggle"]) >= 4.5, selector


def test_jobs_are_named_in_plain_words(live_server, page):
    page.goto(live_server["url"] + "/library")
    names = page.evaluate(
        "['new_images_walk', 'duplicate-scan', 'download-bioclip-2', 'retired_nas_job'].map(formatJobType)")
    assert names == [
        "Check folders for new photos",
        "Find duplicate photos",
        "Download a model (bioclip-2)",
        "Retired NAS job",
    ]


def test_settings_picker_follows_a_theme_chosen_in_the_menu(live_server, page):
    page.goto(live_server["url"] + "/settings")
    menu = _open_menu(page)
    menu.get_by_role("menuitemradio", name="Classic Dark", exact=True).click()
    # The Settings picker is drawn again with the chosen theme marked.
    expect(page.locator('#themePicker button[data-theme-id="classic-dark"]')).to_have_attribute(
        "style", re.compile(r"border:\s*2px solid var\(--accent\)"))
    expect(page.get_by_text("You can also choose a theme from the ? menu in the nav bar.")).to_be_visible()


# Counts the keys a page would act on: a Keymap shortcut (document capture),
# and plain page listeners on the window and the document.
WATCH_KEYS = """() => {
    window.__seen = [];
    for (const key of ['a', 'ArrowDown', ' ', 'Enter']) {
        window.Keymap.register('global', {key, action: () => { window.__seen.push('keymap:' + key); }});
    }
    window.addEventListener('keydown', event => window.__seen.push('window:' + event.key), true);
    document.addEventListener('keydown', event => window.__seen.push('document:' + event.key));
}"""


def test_open_menu_owns_the_keyboard_on_any_page(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.evaluate(WATCH_KEYS)
    menu = _open_menu(page)
    for key in ("ArrowDown", "a", "Home", "End"):
        page.keyboard.press(key)
    expect(menu.get_by_role("menuitemradio", name="High Contrast", exact=True)).to_be_focused()
    # With focus on nothing (a click on a menu item in Safari leaves it there),
    # the menu still owns the keys, and an arrow key enters it again.
    page.evaluate("document.activeElement.blur()")
    page.keyboard.press("a")
    page.keyboard.press("Space")
    page.keyboard.press("ArrowDown")
    expect(menu.get_by_role("menuitem", name="Help F1", exact=True)).to_be_focused()
    assert page.evaluate("window.__seen") == []
    # Enter presses the focused item and the page does not see the key.
    page.keyboard.press("ArrowDown")
    page.keyboard.press("Enter")
    expect(page.locator("#shortcutsCheatSheet.open")).to_be_visible()
    expect(menu).to_be_hidden()
    assert page.evaluate("window.__seen") == []
    page.keyboard.press("Escape")
    expect(page.locator("#shortcutsCheatSheet.open")).to_be_hidden()
    # Closed, the menu passes keys to the page again.
    page.evaluate("document.activeElement.blur(); window.__seen = []")
    page.keyboard.press("a")
    page.keyboard.press("j")
    # A handled shortcut stops there; a key with no shortcut reaches the page.
    assert page.evaluate("window.__seen") == ["window:a", "keymap:a", "window:j", "document:j"]


def test_tab_and_command_keys_close_the_menu(live_server, page, browser_name):
    page.goto(live_server["url"] + "/library")
    menu = _open_menu(page)
    page.keyboard.press("Tab")
    expect(menu).to_be_hidden()
    # Tab leaves from the ? button. WebKit's Tab skips buttons, so only the
    # other browsers land on the next icon.
    expect(page.locator("#helpToggle")).not_to_be_focused()
    if browser_name != "webkit":
        expect(page.locator("#navPanelToggle")).to_be_focused()

    menu = _open_menu(page)
    page.keyboard.press("ControlOrMeta+k")
    expect(menu).to_be_hidden()
    expect(page.locator("#cmdPaletteInput")).to_be_focused()


def test_focus_moving_elsewhere_closes_the_menu(live_server, page):
    page.goto(live_server["url"] + "/library")
    menu = _open_menu(page)
    page.evaluate("document.activeElement.blur()")
    page.evaluate("document.getElementById('notificationsToggle').focus()")
    expect(menu).to_be_hidden()


def test_shortcuts_sheet_from_the_menu_holds_focus_and_returns_it(live_server, page):
    page.goto(live_server["url"] + "/library")
    menu = _open_menu(page)
    menu.get_by_role("menuitem", name="Keyboard shortcuts ?", exact=True).click()
    sheet = page.locator("#shortcutsCheatSheet")
    close = sheet.get_by_role("button", name="Close keyboard shortcuts", exact=True)
    edit = sheet.get_by_role("link", name="Edit shortcuts")
    expect(close).to_be_focused()
    page.keyboard.press("Tab")
    expect(sheet.locator("#shortcutSearch")).to_be_focused()
    page.keyboard.press("Tab")
    expect(sheet.locator("#shortcutAll")).to_be_focused()
    page.keyboard.press("Tab")
    expect(edit).to_be_focused()
    page.keyboard.press("Tab")
    expect(close).to_be_focused()
    page.keyboard.press("Shift+Tab")
    expect(edit).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#shortcutsCheatSheet.open")).to_be_hidden()
    expect(page.locator("#helpToggle")).to_be_focused()


def test_shortcuts_sheet_from_its_key_returns_focus_to_where_it_was(live_server, page):
    page.goto(live_server["url"] + "/library")
    opener = page.locator("#navPanelToggle")
    opener.focus()
    page.keyboard.press("?")
    sheet = page.locator("#shortcutsCheatSheet")
    close = sheet.get_by_role("button", name="Close keyboard shortcuts", exact=True)
    expect(page.locator("#shortcutsCheatSheet.open")).to_be_visible()
    expect(close).to_be_focused()
    page.keyboard.press("Shift+Tab")
    expect(sheet.get_by_role("link", name="Edit shortcuts")).to_be_focused()
    page.keyboard.press("Tab")
    expect(close).to_be_focused()
    # Enter presses the focused close button; the panel icon under the sheet
    # is not pressed.
    page.keyboard.press("Enter")
    expect(page.locator("#shortcutsCheatSheet.open")).to_be_hidden()
    expect(opener).to_be_focused()
    expect(page.locator("#bottomPanel.open")).to_be_hidden()
