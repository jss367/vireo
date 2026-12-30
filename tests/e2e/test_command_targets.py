"""Desktop commands must honor the object the photographer is working on."""

import json
import re

import pytest
from playwright.sync_api import expect

from e2e.in_page_dialogs import ACCEPT, CANCEL, DIALOG, INPUT
from e2e.library_requests import inspect_on_open
from e2e.test_jobs_page import _move_folder_job
from e2e.test_photo_context_menu import _serve_photos
from e2e.test_sync_panel import _make_photo_folders_accessible


def _command(page, name):
    page.evaluate("name => window.handleNativeMenuCommand(name)", name)


def _ask_to_cancel(page):
    # The native command awaits the in-page confirmation.
    page.evaluate("() => { window.handleNativeMenuCommand('tools_cancel_job'); }")
    expect(page.locator(DIALOG)).to_be_visible()


@pytest.mark.parametrize("decision", ["accept", "reject"])
def test_prediction_follows_sorted_visible_order(live_server, page, decision):
    page.goto(live_server["url"] + "/review")
    cards = page.locator("[data-pred-id]:visible")
    expect(cards).to_have_count(5)
    page.locator("#sortSelect").select_option("date_desc")
    expect(cards.first).to_have_attribute("data-pred-id", "5")
    command = "review_" + decision
    writes = []
    page.on("request", lambda req: writes.append(req.url) if "/api/predictions/" in req.url else None)
    page.locator("#grmOverlay").evaluate("el => el.classList.add('open')")
    _command(page, command)
    page.locator("#grmOverlay").evaluate("el => el.classList.remove('open')")
    page.keyboard.press("s")
    expect(cards.first).to_have_attribute("data-pred-id", "4")
    with page.expect_response(re.compile(r"/api/predictions/4/" + decision)) as response:
        _command(page, command)
    assert response.value.ok
    assert writes == [response.value.url]


def test_no_prediction_request_for_an_empty_filter(live_server, page):
    page.goto(live_server["url"] + "/review")
    cards = page.locator("[data-pred-id]:visible")
    expect(cards).to_have_count(5)
    page.locator("#reviewEvidenceFilter").select_option("deferred")
    expect(cards).to_have_count(0)
    writes = []
    page.on("request", lambda req: writes.append(req.url) if "/api/predictions/" in req.url else None)
    for command in ("review_accept", "review_reject", "review_accept_all"):
        _command(page, command)
    assert not writes


@pytest.mark.parametrize("overlay", ["compare", "videos", "sync"])
def test_no_grid_writes_behind_another_view(live_server, page, overlay):
    _serve_photos(page)
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    cards.first.click()
    cards.nth(2).click(modifiers=["Shift"])
    if overlay == "compare":
        page.locator("#selectionStrip").get_by_role("button", name="Compare").click()
        expect(page.locator("#browseCompareImgB")).to_be_visible()
    elif overlay == "videos":
        page.keyboard.press("ControlOrMeta+K")
        page.locator("#cmdPaletteInput").fill("Manage videos")
        page.locator(".cmd-palette-result[data-nav-id='videos']").click()
        expect(page.locator("#videoLibrary")).to_be_visible()
    else:
        page.evaluate("openSyncPreview()")
        expect(page.locator("#syncPreviewOverlay")).to_be_visible()
    assert page.evaluate("Vireo.pageHook('getActiveSelection')().length") == 3
    assert page.evaluate("nativeMenuActivePhotoIds()") == []
    writes = []
    page.on("request", lambda req: writes.append(req.url) if "/api/batch/" in req.url else None)
    page.evaluate("""() => {
        window.deleteCalled = false;
        Vireo.registerPageHooks({batchDelete: () => {window.deleteCalled = true;}});
    }""")
    for cmd in ("photo_rate_3", "photo_flag_reject", "photo_delete", "export_selected"):
        _command(page, cmd)
    assert not writes
    assert not page.evaluate("window.deleteCalled")
    expect(page.locator("#exportOverlay")).to_be_hidden()


def test_export_uses_viewed_photo_then_original_grid_selection(live_server, page, export_originals):
    _serve_photos(page)
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    cards.first.click()
    cards.nth(1).click(modifiers=["Shift"])
    selection = page.evaluate("Vireo.pageHook('getActiveSelection')()")
    assert len(selection) == 2
    cards.first.dblclick()
    expect(page.locator("#lightboxOverlay")).to_be_visible()
    page.wait_for_function("nativeMenuActivePhotoIds().length === 1")
    _command(page, "export_selected")
    expect(page.locator("#lightboxOverlay")).to_be_hidden()
    expect(page.locator("#dialogBody")).to_contain_text("1 photo")
    page.locator("#closeViewDialog").click()
    _command(page, "export_selected")
    expect(page.locator("#dialogBody")).to_contain_text("2 photos")


def test_native_sync_honors_checked_changes_and_empty_set(live_server, page, tmp_path):
    db = live_server["db"]
    _make_photo_folders_accessible(live_server, tmp_path, [1])
    db.pending_changes.queue(1, "rating", "5")
    db.pending_changes.queue(1, "keyword_add", "Raptor")
    db.commit()
    requests = []

    def block(route):
        requests.append(route.request.post_data)
        route.fulfill(status=409, json={"error": "Intercepted"})

    page.route("**/api/jobs/sync", block)
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    page.evaluate("openSyncPreview()")
    overlay = page.locator("#syncPreviewOverlay")
    overlay.get_by_text("Keyword additions").locator("input").uncheck()
    expect(overlay.get_by_text("XMP rating unchanged")).to_be_visible()
    ids = page.evaluate("getVisibleSyncChangeIds()")
    assert len(ids) == 1
    page.evaluate("() => { _syncPreviewComplete = false; }")
    _command(page, "tools_sync_metadata")
    page.evaluate("() => { _syncPreviewComplete = true; }")
    rating = overlay.get_by_text("Ratings").locator("input")
    rating.click()
    assert page.evaluate("getVisibleSyncChangeIds()") == []
    _command(page, "tools_sync_metadata")
    assert requests == []
    expect(overlay).to_be_visible()
    rating.click()
    _command(page, "tools_sync_metadata")
    assert [json.loads(body) for body in requests] == [{"change_ids": ids}]
    page.evaluate("() => { window.handleNativeMenuCommand('tools_sync_metadata'); }")
    expect(page.locator(DIALOG)).to_contain_text("all pending metadata in this library")
    page.locator(CANCEL).click()
    assert len(requests) == 1


def test_cancel_uses_selected_job_and_never_substitutes(live_server, page):
    first = dict(_move_folder_job(live_server, {}), id="selected", origin="user")
    second = dict(first, id="newer", type="pipeline", started_at="2026-08-16T22:34:53")
    snapshot = {"active": [first, second], "active_workspace_id": first["workspace_id"]}
    snapshot["workspace_names"] = {str(first["workspace_id"]): "Field trips"}
    page.route("**/api/jobs", lambda route: route.fulfill(json=snapshot))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[]))
    canceled = []

    def intercept(route):
        canceled.append(route.request.url.split("jobs/")[-1])
        route.fulfill(json={"ok": True})

    page.route("**/api/jobs/*/cancel", intercept)
    page.goto(live_server["url"] + "/jobs")
    row = page.locator('.job-list-item[data-job-id="selected"]')
    expect(row).to_be_visible()
    _ask_to_cancel(page)
    expect(page.locator(INPUT)).to_be_visible()
    page.locator(CANCEL).click()
    row.click()
    _ask_to_cancel(page)
    expect(page.locator(DIALOG)).to_contain_text("selected")
    expect(page.locator(DIALOG)).to_contain_text("Field trips")
    expect(page.locator(DIALOG)).to_contain_text(first["config"]["source_path"])
    with page.expect_response("**/api/jobs/selected/cancel"):
        page.locator(ACCEPT).click()
    first["cancellable"] = False
    _command(page, "tools_cancel_job")
    expect(page.locator(DIALOG)).to_have_count(0)
    assert canceled == ["selected/cancel"]


def test_add_folders_in_place_opens_import_source_picker(live_server, page):
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library-tools")
    _command(page, "tools_scan_library")
    expect(page.locator("#modeInPlace")).to_be_checked()
    expect(page.locator("#modeCopy")).not_to_be_checked()
    expect(page.locator("#folderBrowserTitle")).to_have_text("Select Source Folders")
    expect(page.locator("#folderBrowserTitle")).to_be_visible()


def test_native_review_commands_require_a_target_and_honor_read_only(live_server, page):
    _serve_photos(page)
    page.goto(live_server["url"] + "/review")
    card = page.locator(".card[data-pred-id]").first
    expect(card).to_be_visible()
    _command(page, "photo_add_collection")
    expect(page.locator("#toastContainer")).to_contain_text("needs a selected photo")
    card.click(button="right")
    page.locator(".vireo-ctx-item", has_text="Inspect").click()
    page.wait_for_function("nativeMenuActivePhotoIds().length === 1")
    page.evaluate("setLightboxReadOnlyMode(true, 'Review is read-only')")
    for cmd in ("photo_add_collection", "photo_add_keyword", "export_selected"):
        page.evaluate("document.getElementById('toastContainer').replaceChildren()")
        _command(page, cmd)
        expect(page.locator("#toastContainer")).to_contain_text("Review is read-only")
    assert len(page.context.pages) == 1
