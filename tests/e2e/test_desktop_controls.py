"""Exercise desktop commands from their controls through observable page state."""

import pytest
from playwright.sync_api import expect


def _reject_dialog(page):
    # Keep the real bridge, including its desktop check and request construction.
    page.evaluate("""() => {
        window.dialogRequests = [];
        window.__TAURI_INTERNALS__ = {async invoke(command, args) {
            if (command !== 'plugin:dialog|open') return;
            window.dialogRequests.push(args.options);
            throw new Error('Dialog unavailable');
        }};
    }""")


def test_external_editor_command_receives_only_checked_photos(live_server, page):
    page.route("**/api/photos/open-external", lambda route: route.fulfill(json={"opened": 2}))
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    selected = [cards.first, cards.last]
    for card in selected:
        card.locator("input").first.check()
    with page.expect_request("**/api/photos/open-external") as send:
        page.evaluate("handleNativeMenuCommand('photo_open_editor')")
    assert send.value.post_data_json["photo_ids"] == [int(card.get_attribute("data-photo")) for card in selected]


def test_cancel_discarding_unsaved_edits_then_return_to_selection(live_server, page):
    page.goto(live_server["url"] + "/library")
    card = page.locator(".lv-card").first
    card.locator("input").first.check()
    card.click(button="right")
    page.get_by_role("menuitem", name="Edit photo", exact=True).click()
    expect(page.locator("#exportBtn")).to_be_enabled()
    page.get_by_role("button", name="Rotate Right", exact=True).click()
    save = page.locator("#saveBtn")
    expect(save).to_be_enabled()
    back = page.get_by_role("button", name="Back", exact=True)
    back.click()
    page.get_by_role("button", name="Cancel", exact=True).click()
    expect(save).to_be_enabled()
    expect(page.get_by_text("rotate 90", exact=True)).to_be_visible()
    back.click()
    page.get_by_role("button", name="Discard edits", exact=True).click()
    expect(card.locator("input").first).to_be_checked()


def test_library_photo_menu_moves_grid_and_viewer(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    first, second = (cards.nth(i).get_attribute("data-photo") for i in range(2))
    cards.first.locator("button").focus()
    page.evaluate("handleNativeMenuCommand('review_next')")
    expect(cards.nth(1).locator("button")).to_be_focused()
    cards.nth(1).locator("button").dblclick()
    viewer = page.locator("#viewDialog")
    expect(viewer.locator(".lv-previous")).to_be_visible()
    page.evaluate("handleNativeMenuCommand('review_previous')")
    expect(viewer).to_have_attribute("data-photo-id", first)
    expect(viewer.locator(".lv-next")).to_be_visible()
    page.evaluate("handleNativeMenuCommand('review_next')")
    expect(viewer).to_have_attribute("data-photo-id", second)
    page.keyboard.press("Escape")
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Export…", exact=True).click()
    expect(viewer).to_contain_text("Review targets")
    page.evaluate("handleNativeMenuCommand('review_next')")
    expect(viewer).to_be_visible()
    expect(viewer.locator(".lv-large")).to_have_count(0)


def test_editor_photo_menu_respects_export_dialog(live_server, page):
    first, second = live_server["data"]["photos"][:2]
    page.goto(live_server["url"] + "/library")
    page.evaluate("ids => vireoEditNav.setList(ids, ids[0])", [first, second])
    page.goto(f"{live_server['url']}/edit/{first}")
    position = page.locator("#editorNavPos")
    expect(position).to_have_text("1 / 2")
    page.evaluate("handleNativeMenuCommand('review_next')")
    expect(position).to_have_text("2 / 2")
    page.locator("#exportBtn").click()
    expect(page.locator("#exportOverlay")).to_be_visible()
    page.evaluate("handleNativeMenuCommand('review_previous')")
    expect(position).to_have_text("2 / 2")
    page.locator("#exportOverlay [data-export-cancel]").click()
    page.evaluate("handleNativeMenuCommand('review_previous')")
    expect(position).to_have_text("1 / 2")


@pytest.mark.parametrize("desktop", [False, True])
@pytest.mark.parametrize("route", ["/library?folders=1", "/website"])
def test_add_folder_browse_keeps_parent_dialog(live_server, page, tmp_path, desktop, route):
    page.set_viewport_size({"width": 800, "height": 600})
    child = tmp_path / "Originals"
    child.mkdir()
    page.goto(live_server["url"] + route)
    if route == "/website":
        page.locator("#viewAxes summary", has_text="Folders").click()
        page.locator("#libraryFolders").click()
    panel = page.locator("#dialogBody")
    panel.get_by_role("button", name="Add folder", exact=True).click()
    field = panel.get_by_label("Folder path")
    field.fill(str(tmp_path))
    if desktop:
        _reject_dialog(page)
    browse = panel.get_by_role("button", name="Browse…")
    browse.click()
    picker = page.locator("#folderBrowser")
    expect(picker).to_be_visible()
    expect(page.locator("#viewDialog #folderBrowser")).to_be_visible()
    page.keyboard.press("Escape")
    expect(picker).to_be_hidden()
    expect(field).to_be_visible()
    expect(field).to_have_value(str(tmp_path))
    browse.click()
    picker.locator(".folder-browser-item", has_text=child.name).click()
    expect(page.locator("#folderBrowserPath")).to_have_text(str(child))
    page.locator("#folderBrowserSelectBtn").click()
    expect(field).to_have_value(str(child))
    expect(page.locator("#viewDialog #folderBrowser")).to_have_count(0)
    if desktop:
        assert page.evaluate("dialogRequests.map(o => o.defaultPath)") == [str(tmp_path)] * 2


@pytest.mark.parametrize(("route", "button", "field", "multiple"), [
    ("/import?mode=copy", "#btnBrowseSource", "#sourceList", True),
    ("/import?mode=copy", "#btnBrowseDestination", "#destInput", False),
    ("/card-cleanup", "#card-cleanup-browse-btn", "#card-cleanup-source", False),
])
def test_native_folder_error_recovers_in_page(live_server, page, tmp_path, monkeypatch, route, button, field, multiple):
    monkeypatch.setenv("USERPROFILE", str(tmp_path))  # expanduser on Windows
    page.goto(live_server["url"] + route)
    _reject_dialog(page)
    page.locator(button).click()
    expect(page.locator("#folderBrowser")).to_be_visible()
    assert page.evaluate("dialogRequests.map(o => [o.directory, o.multiple])") == [[True, multiple]]
    page.locator('[data-folder-browser-path="home"]').click()
    expect(page.locator("#folderBrowserPath")).to_have_text(str(tmp_path))
    page.locator("#folderBrowserSelectBtn").click()
    if multiple:
        expect(page.locator(field)).to_contain_text(str(tmp_path))
    else:
        expect(page.locator(field)).to_have_value(str(tmp_path))


def test_lightroom_file_picker_can_retry_after_failure(live_server, page):
    page.add_init_script("window.__TAURI_INTERNALS__ = {async invoke() {}}")
    page.goto(live_server["url"] + "/lightroom")
    _reject_dialog(page)
    field = page.locator("#catalogInput")
    field.fill("/original.lrcat")
    button = page.locator("#lrBrowseBtn")
    button.click()
    expect(page.locator("#lrPickerError")).to_contain_text("Enter the path")
    expect(field).to_have_value("/original.lrcat")
    assert page.evaluate("dialogRequests[0].filters[0].extensions") == ["lrcat"]
    page.evaluate("() => { window.__TAURI_INTERNALS__.invoke = async () => '/chosen.lrcat'; }")
    button.click()
    expect(page.locator("#lrPickerError")).to_be_empty()
    expect(field).to_have_value("/chosen.lrcat")


@pytest.mark.parametrize(("category", "button", "field"), [
    ("storage", "#browseSecondary", "#secondaryFolder"),
    ("identification#manage-models", "[data-settings-on='click:browseForWeights']", "#customModelPath"),
])
def test_settings_can_choose_folder_after_dialog_error(live_server, page, tmp_path, category, button, field):
    page.set_viewport_size({"width": 800, "height": 600})
    page.add_init_script("window.__TAURI_INTERNALS__ = {async invoke() {}}")
    page.goto(f"{live_server['url']}/settings?category={category}")
    page.wait_for_selector('body[data-settings-ready="true"]')
    _reject_dialog(page)
    path = page.locator(field)
    path.fill(str(tmp_path))
    folder = tmp_path / "Selected folder"
    folder.mkdir()
    page.locator(button).click()
    page.locator(".folder-browser-item", has_text=folder.name).click()
    expect(page.locator("#folderBrowserPath")).to_have_text(str(folder))
    page.locator("#folderBrowserSelectBtn").click()
    expect(path).to_have_value(str(folder))
    assert page.evaluate("dialogRequests.length") == 1


def test_failed_pictures_shortcut_can_recover(live_server, page, tmp_path, monkeypatch):
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    page.goto(live_server["url"] + "/card-cleanup")
    page.locator("#card-cleanup-source").fill(str(tmp_path))
    page.locator("#card-cleanup-browse-btn").click()
    path = page.locator("#folderBrowserPath")
    expect(path).to_have_text(str(tmp_path))
    page.route("**/api/browse", lambda route: route.fulfill(status=503), times=1)
    page.locator('[data-folder-browser-path="pictures"]').click()
    expect(path).to_have_text("Could not find the Pictures folder.")
    expect(page.locator("#folderBrowserSelectBtn")).to_be_disabled()
    page.locator('[data-folder-browser-path="home"]').click()
    expect(path).to_have_text(str(tmp_path))
    expect(page.locator("#folderBrowserSelectBtn")).to_be_enabled()
