from pathlib import Path

import pytest
from PIL import Image, ImageDraw
from playwright.sync_api import expect

from e2e.in_page_dialogs import accept_dialog, answer_dialogs, dismiss_dialog
from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """The Photo Editor's modules as ``pageModules.<file>`` and its state as
    ``editorState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "photo-editor", "editorState")


def open_editor(live_server, page):
    pid = live_server["data"]["photos"][0]
    db = live_server["db"]
    photo = db.photos.get(pid)
    source = Path(live_server["app"].config["THUMB_CACHE_DIR"]).parent / "version-originals"
    source.mkdir(exist_ok=True)
    image = Image.new("RGB", (600, 400), "#6699cc")
    draw = ImageDraw.Draw(image)
    draw.rectangle((0, 250, 600, 400), fill="#557744")
    draw.ellipse((400, 40, 500, 140), fill="#ffcc66")
    image.save(source / photo["filename"])
    db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(source), photo["folder_id"]))
    db.conn.execute("UPDATE photos SET width=600, height=400 WHERE id=?", (pid,))
    db.commit()
    live_server["app"].config["EDIT_PREVIEW_IN_PROCESS"] = True
    page.goto(f"{live_server['url']}/edit/{pid}")
    page.wait_for_function("() => !editorState.loading && editorState.photo")
    expect(page.locator("#editorVersionSelect option")).to_have_count(1)
    return pid


def create_copy(page, name):
    pid = page.evaluate("() => editorState.photoId")
    page.goto(page.url.split("/edit/")[0] + "/library")
    page.locator(f'.lv-card[data-photo="{pid}"]').click(button="right")
    page.locator(".vireo-ctx-menu").get_by_text("Create virtual copy", exact=True).click()
    page.wait_for_function("() => typeof editorState !== 'undefined' && !editorState.loading && !!editorState.versionId")
    expect(page.locator("#editorVersionSelect option")).to_have_count(2)
    page.locator(".versions-panel summary").click()
    answer_dialogs(page, text=name, times=1)
    page.locator("#editorVersions").get_by_role("button", name="Rename", exact=True).click()
    expect(page.locator("#editorVersionSelect option:checked")).to_have_text(name)
    page.wait_for_function("() => !editorState.loading")


def test_copy_save_switch_reload_and_export_identity(live_server, page):
    pid = open_editor(live_server, page)
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    page.locator("#saveBtn").click()
    page.wait_for_function("() => !pageModules.state.isEditorDirty() && !Object.keys(editorState.savingPhotoIds).length")
    create_copy(page, "Portrait crop")
    version_id = page.evaluate("() => editorState.versionId")
    assert "version=" + version_id in page.url
    assert live_server["db"].get_photo_edit_recipe(pid)["rotation"] == 90
    assert page.evaluate("() => editorState.recipe.rotation") == 90
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    page.locator("#saveBtn").click()
    page.wait_for_function("() => !pageModules.state.isEditorDirty() && !Object.keys(editorState.savingPhotoIds).length")
    page.get_by_label("Editing", exact=True).select_option("")
    page.wait_for_function("() => !editorState.loading && editorState.versionId === null")
    assert page.evaluate("() => editorState.recipe.rotation") == 90
    page.get_by_label("Editing", exact=True).select_option(version_id)
    page.wait_for_function("() => !editorState.loading && !!editorState.versionId")
    assert page.evaluate("() => editorState.recipe.rotation") == 180
    page.reload()
    page.wait_for_function("() => !editorState.loading && !!editorState.versionId")
    assert page.evaluate("() => editorState.recipe.rotation") == 180
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    page.locator("#exportBtn").click()
    expect(page.locator("#exportOverlay")).to_be_visible()
    assert live_server["db"].get_photo_edit_recipe(pid)["rotation"] == 90
    request = page.evaluate("() => pageModules.export.buildExportPreflightRequest()")
    assert request["version_id"] == version_id
    assert request["version_revision"]
    page.evaluate("pageModules.export.closeExportModal()")
    page.reload()
    page.wait_for_function("() => !editorState.loading && !!editorState.versionId")
    assert page.evaluate("() => editorState.recipe.rotation") == 270
    page.locator(".versions-panel summary").click()
    expect(page.locator("#editorVersionSelect option:checked")).to_have_text("Portrait crop")
    page.screenshot(path=str(Path(__file__).resolve().parents[2] / ".context" / "photo-versions.png"))


def test_snapshot_restore_does_not_change_original(live_server, page):
    pid = open_editor(live_server, page)
    create_copy(page, "Warm")
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    answer_dialogs(page, text="Quarter turn", times=1)
    page.get_by_role("button", name="Save Snapshot", exact=True).click()
    expect(page.get_by_label("Snapshots", exact=True).locator("option")).to_have_count(2)
    page.wait_for_function("() => !editorState.loading")
    page.evaluate("() => pageModules.save.resetAllEdits()")
    answer_dialogs(page, times=1)
    page.get_by_label("Snapshots", exact=True).select_option(label="Quarter turn")
    page.get_by_role("button", name="Restore", exact=True).click()
    page.wait_for_function("() => !pageModules.state.isEditorDirty() && editorState.recipe.rotation === 90")
    assert live_server["db"].get_photo_edit_recipe(pid) is None


def test_view_versions_in_browse_opens_the_picker(live_server, page):
    pid = open_editor(live_server, page)
    expect(page.locator("#editorVersionSelect")).to_be_hidden()
    page.goto(live_server["url"] + "/library")
    page.locator(f'.lv-card[data-photo="{pid}"]').click(button="right")
    page.locator(".vireo-ctx-menu").get_by_text("View versions", exact=True).click()
    expect(page.locator("#editorVersionSelect")).to_be_visible()
    expect(page.locator("#editorSubhead")).to_contain_text("Original")


@pytest.mark.parametrize("panel_selector, content", [
    (".history-panel", "#historyList"),
    (".versions-panel", "#editorVersions"),
])
def test_history_panel_refits_the_photo_and_stacks_on_narrow_screens(live_server, page, panel_selector, content):
    page.set_viewport_size({"width": 1200, "height": 900})
    open_editor(live_server, page)
    history = page.locator(panel_selector)
    toggle = history.locator("summary")
    image = page.locator("#editorImg")
    canvas = page.locator("#editorCanvasWrap")
    tools = page.locator(".editor-panel")
    controls = history.locator(content)
    expect(controls).to_be_hidden()
    expect(image).to_have_css("width", "600px")
    initial_tools = tools.bounding_box()

    toggle.press("Enter")
    expect(controls).to_be_visible()
    panel = history.bounding_box()
    assert panel["x"] + panel["width"] <= canvas.bounding_box()["x"]
    assert tools.bounding_box() == initial_tools
    page.wait_for_function("""() => {
        const img = document.getElementById('editorImg');
        return img.clientWidth > 0 && img.clientWidth < 600 && Math.abs(img.clientWidth - img.clientHeight * 1.5) <= 1;
    }""")
    toggle.press("Space")
    expect(controls).to_be_hidden()
    expect(image).to_have_css("width", "600px")

    page.set_viewport_size({"width": 700, "height": 900})
    toggle.click()
    expect(controls).to_be_visible()
    panel = history.bounding_box()
    preview = canvas.bounding_box()
    assert panel["y"] >= preview["y"] + preview["height"]
    assert panel["y"] + panel["height"] <= tools.bounding_box()["y"]
    assert panel["width"] == preview["width"]


def test_checkpoint_restore_asks_before_replacing_unsaved_edits(live_server, page):
    pid = open_editor(live_server, page)
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    page.locator("#saveBtn").click()
    page.wait_for_function("() => !pageModules.state.isEditorDirty() && !Object.keys(editorState.savingPhotoIds).length")
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    page.locator(".history-panel summary").click()
    restore = page.locator("#historyList .history-row").filter(has_text="No edit recipe").locator("button")
    restore.click()
    dismiss_dialog(page)
    assert page.evaluate("() => editorState.recipe.rotation") == 180
    assert live_server["db"].get_photo_edit_recipe(pid)["rotation"] == 90
    expect(page.locator("#saveBtn")).to_be_enabled()
    restore.click()
    accept_dialog(page)
    page.wait_for_function("() => !pageModules.state.isEditorDirty() && !Object.keys(editorState.savingPhotoIds).length")
    assert live_server["db"].get_photo_edit_recipe(pid) is None


@pytest.mark.parametrize("refresh_and_rename", [False, True])
def test_stale_tab_cannot_overwrite_a_copy(live_server, page, refresh_and_rename):
    pid = open_editor(live_server, page)
    create_copy(page, "Color")
    version = page.evaluate("() => editorState.version")
    response = page.request.put(f"{live_server['url']}/api/photos/{pid}/versions/{version['id']}",
                                data={"revision": version["revision"], "recipe": {"rotation": 180}})
    assert response.ok
    if refresh_and_rename:
        answer_dialogs(page, text="Snapshot", times=1)
        page.get_by_role("button", name="Save Snapshot", exact=True).click()
        expect(page.locator("#editorSnapshotSelect option")).to_have_count(2)
        page.wait_for_function("() => !editorState.loading")
        answer_dialogs(page, text="Renamed", times=1)
        with page.expect_response(lambda r: r.request.method == "PUT" and r.url.endswith(version["id"])) as rename:
            page.locator("#editorVersions").get_by_role("button", name="Rename", exact=True).click()
        assert rename.value.status == 409
        page.wait_for_function("() => !editorState.loading")
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    page.locator("#saveBtn").click()
    expect(page.locator("#editorStatus")).to_contain_text("changed in another editor")
    assert page.evaluate("pageModules.state.isEditorDirty()")
    assert live_server["db"].photo_versions.get(pid, version["id"])["recipe"]["rotation"] == 180


def test_missing_copy_never_opens_original_for_editing(live_server, page):
    pid = live_server["data"]["photos"][0]
    page.goto(f"{live_server['url']}/edit/{pid}?version=missing")
    expect(page.locator("#editorFilename")).to_have_text("Photo unavailable")
    expect(page.locator("#saveBtn")).to_be_disabled()
    assert page.evaluate("() => editorState.loading")


def test_browse_can_create_a_copy_and_undo_returns_to_original(live_server, page):
    pid = open_editor(live_server, page)
    page.goto(f"{live_server['url']}/library")
    page.locator(f'.lv-card[data-photo="{pid}"]').click(button="right")
    page.locator(".vireo-ctx-menu").get_by_text("Create virtual copy", exact=True).click()
    page.wait_for_function("() => typeof editorState !== 'undefined' && !editorState.loading && !!editorState.versionId")
    expect(page.locator("#editorVersionSelect option")).to_have_count(2)
    page.evaluate("doUndo()")
    page.wait_for_function("() => !editorState.loading && editorState.versionId === null")
    expect(page.locator("#editorVersionSelect option")).to_have_count(1)
    assert "version=" not in page.url


def test_rename_delete_and_undo_preserve_copy(live_server, page):
    open_editor(live_server, page)
    create_copy(page, "Color")
    current = page.locator("#editorVersions")
    answer_dialogs(page, text="Monochrome", times=1)
    current.get_by_role("button", name="Rename", exact=True).click()
    expect(page.locator("#editorVersionSelect option:checked")).to_have_text("Monochrome")
    expect(page.locator("#editorSubhead")).to_contain_text("Monochrome")
    answer_dialogs(page, times=1)
    current.get_by_role("button", name="Delete", exact=True).click()
    page.wait_for_function("() => !editorState.loading && editorState.versionId === null")
    expect(page.locator("#editorVersionSelect option")).to_have_count(1)
    page.evaluate("doUndo()")
    expect(page.locator("#editorVersionSelect option")).to_have_count(2)
    expect(page.locator("#editorVersions")).to_contain_text("Monochrome")


def test_copy_selector_keeps_current_version_when_discard_is_canceled(live_server, page):
    open_editor(live_server, page)
    expect(page.get_by_role("button", name="Create virtual copy", exact=True)).to_have_count(0)
    expect(page.locator("#editorVersions img")).to_have_count(0)
    expect(page.get_by_label("Snapshots", exact=True)).to_have_count(0)
    create_copy(page, "Color")
    version_id = page.evaluate("() => editorState.versionId")
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    answer_dialogs(page, accept=False, times=1)
    page.get_by_label("Editing", exact=True).select_option("")
    expect(page.get_by_label("Editing", exact=True)).to_have_value(version_id)
    assert page.evaluate("() => editorState.versionId") == version_id
    assert page.evaluate("pageModules.state.isEditorDirty()")
    answer_dialogs(page, times=1)
    page.get_by_label("Editing", exact=True).select_option("")
    page.wait_for_function("() => !editorState.loading && editorState.versionId === null")
    expect(page.get_by_label("Editing", exact=True)).to_have_value("")
    assert not page.evaluate("pageModules.state.isEditorDirty()")


def test_snapshot_picker_supports_restore_rename_and_delete(live_server, page):
    pid = open_editor(live_server, page)
    page.locator(".versions-panel summary").click()
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    answer_dialogs(page, text="Quarter turn", times=1)
    page.get_by_role("button", name="Save Snapshot", exact=True).click()
    snapshots = page.get_by_label("Snapshots", exact=True)
    expect(snapshots.locator("option")).to_have_count(2)
    page.wait_for_function("() => !editorState.loading")
    assert page.evaluate("pageModules.state.isEditorDirty()")
    assert live_server["db"].get_photo_edit_recipe(pid) is None
    page.evaluate("() => pageModules.crop.rotateRecipe(90)")
    snapshots.select_option(label="Quarter turn")
    picker = snapshots.locator("..")
    answer_dialogs(page, accept=False, times=1)
    picker.get_by_role("button", name="Restore", exact=True).click()
    assert page.evaluate("() => editorState.recipe.rotation") == 180
    answer_dialogs(page, times=1)
    picker.get_by_role("button", name="Restore", exact=True).click()
    page.wait_for_function("() => !pageModules.state.isEditorDirty() && !Object.keys(editorState.savingPhotoIds).length")
    assert live_server["db"].get_photo_edit_recipe(pid)["rotation"] == 90
    assert page.evaluate("() => editorState.versionId") is None
    snapshots.select_option(label="Quarter turn")
    answer_dialogs(page, text="Portrait", times=1)
    picker.get_by_role("button", name="Rename", exact=True).click()
    expect(snapshots.locator("option").filter(has_text="Portrait")).to_have_count(1)
    page.wait_for_function("() => !editorState.loading")
    snapshots.select_option(label="Portrait")
    page.locator("#editorVersions").locator("..").screenshot(
        path=str(Path(__file__).resolve().parents[2] / ".context" / "editor-versions.png")
    )
    answer_dialogs(page, times=1)
    picker.get_by_role("button", name="Delete", exact=True).click()
    expect(snapshots).to_have_count(0)
    assert live_server["db"].get_photo_edit_recipe(pid)["rotation"] == 90
