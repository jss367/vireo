"""Critical review workflows starting from the installed app's default route."""

import io

import config
import pytest
from PIL import Image
from playwright.sync_api import expect

from e2e.in_page_dialogs import DIALOG, accept_dialog, dismiss_dialog
from e2e.library_filters import add_filter, add_rating_filter
from e2e.library_requests import hold, settle
from e2e.local_copy_seed import work_locally


def _home(live_server, page, count=5):
    config.save({**config.load(), "setup_complete": True})
    page.set_default_timeout(6000)
    page.goto(live_server["url"] + "/")
    page.wait_for_url("**/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(count)
    return cards


def _pictures(page):
    image = io.BytesIO()
    Image.new("RGB", (320, 200), "teal").save(image, "PNG")
    page.route("**/photos/*/full*", lambda route: route.fulfill(body=image.getvalue(), content_type="image/png"))


def test_library_keeps_filtering_when_browser_history_is_rate_limited(live_server, page):
    cards = _home(live_server, page)
    search = page.locator("#findPhotos")
    page.evaluate("""() => {
        const limited = () => { throw new DOMException('Too many history writes', 'SecurityError'); };
        history.pushState = history.replaceState = limited;
    }""")
    search.fill("hawk1")
    expect(cards).to_have_count(1)
    expect(cards).to_contain_text("hawk1.jpg")
    page.evaluate("() => { delete history.pushState; delete history.replaceState; }")
    search.fill("robin")
    expect(cards).to_have_count(2)
    search.fill("hawk")
    expect(cards).to_have_count(3)
    page.go_back()
    expect(cards).to_have_count(2)
    expect(search).to_have_value("robin")


def test_inspect_in_view_order_and_return_to_last_photo(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.nth(2).locator("button").press("Enter")
    expect(page.locator(".lv-position")).to_have_text("3 / 5")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-position")).to_have_text("4 / 5")
    page.locator(".lv-inspect").click()
    expect(page.locator("#lightboxCounter")).to_have_text("4 / 5")
    expect(page.locator("#lightboxFilename")).to_have_text("hawk2.jpg")
    page.locator("#lightboxNext").click()
    expect(page.locator("#lightboxFilename")).to_have_text("hawk1.jpg")
    expect(page.locator("#lightboxCounter")).to_have_text("5 / 5")
    page.evaluate("handleNativeMenuCommand('review_previous')")
    expect(page.locator("#lightboxFilename")).to_have_text("hawk2.jpg")
    page.evaluate("handleNativeMenuCommand('review_next')")
    expect(page.locator("#lightboxFilename")).to_have_text("hawk1.jpg")
    page.locator("#lightboxKeywordSection > summary").click()
    expect(page.locator("#lightboxKeywords")).to_contain_text("Red-tailed Hawk")
    page.keyboard.press("Escape")
    expect(cards.last.locator("button")).to_be_focused()
    expect(cards.first.locator("input")).to_be_checked()
    expect(page.locator("#viewDialog")).not_to_be_visible()
    assert page.url.endswith("/library")


def test_fullscreen_inspect_restores_the_layout_after_navigation(live_server, page):
    _pictures(page)
    page.add_init_script("Element.prototype.requestFullscreen = async () => { throw new Error('blocked'); }")
    cards = _home(live_server, page)
    cards.first.locator("button").press("f")
    page.keyboard.press("i")
    toolbar = page.locator(".lightbox-topline")
    expect(toolbar).to_be_visible()
    toolbar.get_by_role("button", name="Fullscreen", exact=True).click()
    expect(toolbar).to_be_hidden()
    expect(page.locator("#lightboxSidebar")).to_be_hidden()
    expect(page.locator("#lightboxZoomControl")).to_be_hidden()
    page.keyboard.press("ArrowRight")
    expect(page.locator("#lightboxFilename")).to_have_text("robin1.jpg")
    expect(toolbar).to_be_hidden()
    wrap = page.locator("#lightboxWrap")
    bounds = wrap.bounding_box()
    page.mouse.move(200, 1)
    expect(toolbar).to_be_visible()
    assert wrap.bounding_box() == bounds
    page.mouse.move(300, 300)
    expect(toolbar).to_be_hidden()
    page.keyboard.press("h")
    expect(toolbar).to_be_visible()
    page.keyboard.press("h")
    expect(toolbar).to_be_hidden()
    page.keyboard.press("Escape")
    expect(toolbar).to_be_visible()
    assert page.evaluate("localStorage.getItem('vireo.lb.chromeVisible')") is None
    page.keyboard.press("f")
    expect(toolbar).to_be_hidden()
    page.keyboard.press("f")
    expect(toolbar).to_be_visible()
    page.keyboard.press("Escape")
    expect(cards.nth(1).locator("button")).to_be_focused()


def test_inspect_native_fullscreen_exit_keeps_the_current_photo(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.first.locator("button").press("i")
    toolbar = page.locator(".lightbox-topline")
    expect(toolbar).to_be_visible()
    page.keyboard.press("f")
    page.wait_for_function("document.fullscreenElement?.id === 'lightboxOverlay'")
    expect(toolbar).to_be_hidden()
    page.keyboard.press("ArrowRight")
    expect(page.locator("#lightboxFilename")).to_have_text("robin1.jpg")
    page.evaluate("document.exitFullscreen()")
    expect(toolbar).to_be_visible()
    expect(page.locator("#lightboxFilename")).to_have_text("robin1.jpg")
    page.keyboard.press("g")
    expect(cards.nth(1).locator("button")).to_be_focused()


def test_desktop_tool_switch_closes_the_previous_grid_inspector(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.first.locator("button").press("i")
    overlay = page.locator("#lightboxOverlay")
    expect(overlay).to_be_visible()
    expect(page.locator("#lightboxFilename")).to_have_text("robin2.jpg")

    page.evaluate("handleNativeMenuCommand('navigate', '/keywords')")
    expect(page.locator("#toolSummary")).to_contain_text("tags used in this view")
    expect(overlay).to_be_hidden()
    assert page.evaluate("vireoLightboxSession.requestedPhotoId()") is None

    page.evaluate("handleNativeMenuCommand('navigate', '/library')")
    expect(cards).to_have_count(5)
    cards.last.locator("button").press("i")
    expect(overlay).to_be_visible()
    expect(page.locator("#lightboxFilename")).to_have_text("hawk1.jpg")
    page.keyboard.press("Escape")
    expect(cards.last.locator("button")).to_be_focused()


def test_inspector_review_targets_visible_photo_and_updates_grid(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.last.locator("input").check()
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxFilename")).to_have_text("robin2.jpg")
    expect(page.locator("#lightboxImg")).to_be_visible()
    page.keyboard.press("5")
    expect(page.locator("#lightboxRating button").last).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#lightboxRating")).to_have_attribute("aria-busy", "false")
    page.keyboard.press("Escape")
    expect(cards.first.locator("small")).to_contain_text("★ 5")
    expect(cards.last.locator("small")).to_contain_text("★ 4")
    expect(cards.last.locator("input")).to_be_checked()


def test_retry_details_keeps_visible_thumbnail(live_server, page):
    cards = _home(live_server, page)
    expect(cards.first.locator("img")).to_have_js_property("naturalWidth", 100)
    page.route("**/api/library/resolve", lambda route: route.fulfill(status=503, json={"error": "Busy"}), times=1)
    cards.first.locator("button").dblclick()
    expect(page.locator("#dialogError")).to_contain_text("Busy")
    expect(page.locator(".lv-large")).to_have_js_property("naturalWidth", 100)
    page.get_by_role("button", name="Retry details").click()
    expect(page.locator("#dialogError")).to_be_empty()
    expect(page.get_by_role("button", name="Edit photo")).to_be_visible()
    expect(page.locator("#dialogBody h2")).to_have_text("robin2.jpg")


def test_neighbor_preview_is_reused_once_ready(live_server, page, tmp_path):
    previews = []
    image = tmp_path / "ready.jpg"
    Image.new("RGB", (800, 600), "navy").save(image)

    def serve(route):
        previews.append(int(route.request.url.split("/")[-2]))
        route.fulfill(path=image)

    page.route("**/api/library/media/*/*/preview?*", serve)
    cards = _home(live_server, page)
    first, second = live_server["data"]["photos"][-1:-3:-1]
    with page.expect_response(f"**/{second}/preview?*"):
        cards.first.locator("button").dblclick()
    expect(page.locator(".lv-large")).to_have_js_property("naturalWidth", 800)
    page.keyboard.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    expect(page.locator(".lv-large")).to_have_js_property("naturalWidth", 800)
    assert previews[:2] == [first, second]
    assert previews.count(second) == 1


def test_right_click_changes_the_range_anchor_and_preserves_a_checked_batch(live_server, page):
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.nth(2).locator("img").click(button="right")
    expect(cards.first.locator("input")).not_to_be_checked()
    expect(cards.nth(2).locator("input")).to_be_checked()
    page.keyboard.press("Escape")
    cards.last.locator("img").click(modifiers=["Shift"])
    expect(page.locator(".lv-card input:checked")).to_have_count(3)
    cards.nth(3).locator("img").click(button="right")
    expect(page.locator("#selectedCount")).to_have_text("3")
    page.keyboard.press("Escape")
    page.keyboard.press("6")
    expect(page.locator('.lv-card[data-color-label="red"]')).to_have_count(3)
    page.keyboard.press("ControlOrMeta+z")
    expect(page.locator(".lv-card[data-color-label]")).to_have_count(0)


def test_sort_and_filter_removal_keep_the_active_photo(live_server, page):
    cards = _home(live_server, page)
    search = page.get_by_role("searchbox", name="Search photos")
    search.fill("hawk")
    expect(cards).to_have_count(3)
    chosen = cards.filter(has_text="hawk2.jpg")
    chosen.locator("input").check()
    page.locator("#viewSort").select_option("name")
    expect(cards.first).to_contain_text("hawk1.jpg")
    expect(chosen.locator("button")).to_be_focused()
    page.locator(".vf-clear").click()
    expect(cards).to_have_count(5)
    expect(chosen.locator("button")).to_be_focused()
    expect(chosen.locator("input")).to_be_checked()
    expect(page.locator("#selectedCount")).to_have_text("1")


def test_sidebar_pointer_and_keyboard_resize_preserve_selection(live_server, page):
    page.set_viewport_size({"width": 1080, "height": 720})
    cards = _home(live_server, page)
    cards.last.locator("input").check()
    divider = page.locator("#libraryDivider")
    sidebar = page.locator("#librarySidebar")
    initial = sidebar.bounding_box()["width"]
    divider.press("ArrowRight")
    assert sidebar.bounding_box()["width"] > initial
    box = divider.bounding_box()
    page.mouse.move(box["x"] + 1, box["y"] + 60)
    page.mouse.down()
    page.mouse.move(box["x"] + 101, box["y"] + 60, steps=5)
    page.mouse.up()
    wider = sidebar.bounding_box()["width"]
    assert wider > initial + 90
    expect(cards.last.locator("input")).to_be_checked()
    page.reload()
    expect(cards).to_have_count(5)
    assert sidebar.bounding_box()["width"] == wider
    divider.dblclick()
    expect(sidebar).to_be_hidden()
    toggle = page.locator("#toggleSidebar")
    expect(toggle).to_be_focused()
    toggle.press("Enter")
    assert sidebar.bounding_box()["width"] == wider
    divider.press("Enter")
    assert sidebar.bounding_box()["width"] == initial


def test_expand_stack_review_a_member_and_keep_partial_selection(live_server, page):
    from e2e.stack_seed import seed_browse_stack

    ids = live_server["data"]["photos"][:3]
    seed_browse_stack(live_server["db"], ids)
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks', 'true')")
    cards = _home(live_server, page, 3)
    stack = cards.last
    stack.locator(".lv-stack summary").click()
    frames = stack.locator(".lv-frame")
    expect(frames).to_have_count(3)
    frame = frames.filter(has_text="hawk2.jpg")
    frame.locator("input").check()
    expect(stack.locator(":scope > input")).to_have_js_property("indeterminate", True)
    expect(page.locator("#selectedCount")).to_have_text("1")
    expect(page.locator("#libraryInspector")).to_contain_text("hawk2.jpg")
    frame.locator("img").dblclick()
    expect(page.locator("#dialogBody h2")).to_have_text("hawk2.jpg")
    page.keyboard.press("5")
    expect(page.get_by_role("button", name="5 stars")).to_have_attribute("aria-pressed", "true")
    page.keyboard.press("Escape")
    expect(frame.locator("button")).to_be_focused()
    expect(frame.locator("small")).to_contain_text("★ 5")
    expect(stack.locator(":scope > input")).to_have_js_property("indeterminate", True)
    assert [r[0] for r in live_server["db"].conn.execute("SELECT id FROM photos WHERE rating=5")] == [ids[1]]


def test_clear_search_reveals_the_selected_frame_inside_its_stack(live_server, page):
    from e2e.stack_seed import seed_browse_stack

    ids = live_server["data"]["photos"][:3]
    db = live_server["db"]
    seed_browse_stack(db, ids)
    with db.conn:
        db.conn.execute("UPDATE photos SET quality_score = 0.99 WHERE id = ?", (ids[1],))
    page.add_init_script("""
        localStorage.setItem('vireo.library.viewStacks', 'true');
        Object.defineProperty(document, 'fullscreenEnabled', {value:false});
    """)
    cards = _home(live_server, page, 3)
    page.locator("#findPhotos").fill("hawk1")
    expect(cards).to_have_count(1)
    cards.locator("input").check()
    page.locator(".vf-clear").click()
    expect(cards).to_have_count(3)
    frame = page.locator(f'.lv-frame[data-photo="{ids[0]}"]')
    expect(frame.locator("button")).to_be_focused()
    expect(frame.locator("input")).to_be_checked()
    expect(page.locator("#selectedCount")).to_have_text("1")
    page.keyboard.press("f")
    expect(page.locator(".lv-controls")).to_be_hidden()
    expect(page.locator(".lv-stage img")).to_be_visible()
    expect(page.locator("#dialogBody h2")).to_have_text("hawk1.jpg")


def test_stack_expansion_rejects_a_late_response_after_collapse(live_server, page):
    from e2e.stack_seed import seed_browse_stack

    seed_browse_stack(live_server["db"], live_server["data"]["photos"][:3])
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks', 'true')")
    stack = _home(live_server, page, 3).last
    toggle = stack.locator(".lv-stack summary")
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        toggle.click()
    toggle.click()
    expect(stack.locator(".lv-frames")).to_be_empty()
    toggle.click()
    expect(stack.locator(".lv-frame")).to_have_count(3)
    held.pop().continue_()
    stack.locator(".lv-frame input").first.check()
    stack.locator(".lv-frame img").last.click(modifiers=["Shift"])
    expect(page.locator("#selectedCount")).to_have_text("3")
    expect(stack.locator(":scope > input")).to_be_checked()


def test_folder_health_refreshes_offline_status_without_interrupting_viewer(live_server, page):
    db = live_server["db"]
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.last.locator("button").press("Enter")
    expect(page.locator("#dialogBody h2")).to_have_text("hawk1.jpg")
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
        db.conn.execute("INSERT OR REPLACE INTO db_meta(key,value) VALUES('folder_health_version','11')")
    with page.expect_response("**/api/library/views?activity=1"):
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    expect(page.locator("#dialogBody h2")).to_have_text("hawk1.jpg")
    page.keyboard.press("Escape")
    expect(page.locator("#coverage")).to_contain_text("2 offline")
    expect(cards.first.locator("input")).to_be_checked()
    expect(cards.first.locator("small")).to_contain_text("Offline")


def test_empty_reject_filter_can_be_cleared_and_missing_species_is_scoped(live_server, page):
    cards = _home(live_server, page)
    add_filter(page, "All rejects")
    expect(page.locator(".lv-empty")).to_contain_text("No matching photos")
    page.locator(".lv-empty").get_by_role("button", name="Show all photos").click()
    expect(cards).to_have_count(5)
    add_filter(page, "Missing species")
    expect(cards).to_have_count(3)
    expect(cards.locator("strong")).to_have_text(["robin2.jpg", "hawk3.jpg", "hawk2.jpg"])


@pytest.mark.parametrize("go_offline", [False, True])
def test_copy_saved_edits_from_clicked_photo_and_paste_only_to_checked_photos(live_server, page, go_offline):
    cards = _home(live_server, page)
    source = cards.nth(1).get_attribute("data-photo")
    url = live_server["url"]
    assert page.request.put(
        f"{url}/api/photos/{source}/edit-recipe", data={"recipe": {"adjustments": {"exposure": 1.5}}}
    ).ok
    cards.first.locator("input").check()
    cards.nth(1).locator("input").check()
    menu = page.locator(".vireo-ctx-menu")
    cards.nth(1).locator("img").click(button="right")
    menu.get_by_text("Copy edit settings", exact=True).click()
    page.wait_for_function("() => window.vireoEditNav.getCopiedRecipe()?.recipe?.adjustments?.exposure === 1.5")
    cards.nth(1).locator("input").uncheck()
    cards.last.locator("input").check()
    targets = [int(card.get_attribute("data-photo")) for card in (cards.first, cards.last)]
    cards.last.locator("img").click(button="right")
    menu.get_by_text("Paste edit settings", exact=True).click()
    dialog = page.get_by_role("dialog")
    expect(dialog).to_contain_text("robin1.jpg")
    db = live_server["db"]
    if go_offline:
        with db.transaction():
            db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=?)", (targets[-1],))
    endpoint = "**/api/photos/edit-recipe/apply"
    writes = []
    page.on("request", lambda r: writes.append(r) if r.url.endswith("/edit-recipe/apply") else None)
    apply = dialog.get_by_role("button", name="Apply selected settings")
    with hold(page, endpoint) as pending:
        apply.click()
    expect(apply).to_be_hidden()
    cards.last.locator("img").click(button="right")
    expect(menu.get_by_text("Paste edit settings", exact=True)).to_be_disabled()
    page.keyboard.press("Escape")
    settle(page)
    assert len(writes) == 1
    with page.expect_response(endpoint) as applied:
        pending[0].continue_()
    assert applied.value.request.post_data_json["photo_ids"] == targets
    if go_offline:
        assert applied.value.status == 409
        expect(page.locator("#viewError")).to_contain_text("online")
        assert all(not db.get_photo_edit_recipe(target) for target in targets)
        return
    assert applied.value.ok
    for target in targets:
        assert page.request.get(f"{url}/api/photos/{target}/edit-recipe").json()["recipe"]["adjustments"]["exposure"] == 1.5


def _is_map_request(request):
    # Opening the context menu also checks edit availability on this endpoint.
    return request.url.endswith("/api/library/resolve") and request.post_data_json.get("tool") == "map"


def test_map_action_uses_right_clicked_selection(live_server, page):
    db = live_server["db"]
    cards = _home(live_server, page)
    ids = [int(card.get_attribute("data-photo")) for card in (cards.first, cards.last)]
    db.conn.execute("UPDATE photos SET latitude = 1.5, longitude = 2.5 WHERE id = ?", (ids[1],))
    db.conn.commit()
    page.route("https://unpkg.com/**", lambda route: route.abort())
    page.reload()
    expect(cards).to_have_count(5)
    cards.first.locator("input").check()
    cards.last.locator("input").check()
    cards.last.locator("img").click(button="right")
    item = page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Show on map", exact=True)
    expect(item).to_have_attribute("aria-disabled", "false")
    with page.expect_request(_is_map_request) as request:
        item.click()
    assert request.value.post_data_json["view"]["rules"] == [{"field": "photo_ids", "value": ids}]
    expect(page.locator("#toolSummary")).to_contain_text("1 with coordinates")
    expect(page.locator("#selectedCount")).to_have_text("2")
    expect(page.locator("#coverage")).to_contain_text("2 photos")


def test_map_action_is_off_when_no_chosen_photo_has_coordinates(live_server, page):
    cards = _home(live_server, page)
    cards.first.locator("img").click(button="right")
    item = page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Show on map", exact=True)
    expect(item).to_have_attribute("aria-disabled", "true")
    expect(item).to_have_attribute("title", "This photo has no coordinates")
    item.click(force=True)
    expect(page.locator(".vireo-ctx-menu")).to_be_visible()
    page.keyboard.press("Escape")

    cards.first.locator("input").check()
    cards.last.locator("input").check()
    cards.last.locator("img").click(button="right")
    expect(item).to_have_attribute("title", "None of these photos has coordinates")
    page.keyboard.press("Escape")
    page.locator("#actionMenu").click()
    action = page.locator("#actionItems").get_by_role("menuitem", name="Show on map", exact=True)
    expect(action).to_have_attribute("aria-disabled", "true")
    expect(action).to_have_attribute("title", "None of these photos has coordinates")


def test_map_action_knows_coordinates_without_the_location_card_field(live_server, page):
    """The command reads each card's coordinates whether or not a card field shows them."""
    config.save({**config.load(), "browse_card_fields": ["filename", "rating"]})
    cards = _home(live_server, page)
    expect(cards.first).not_to_contain_text("No coordinates")
    cards.first.locator("input").check()
    cards.last.locator("input").check()
    cards.last.locator("img").click(button="right")
    item = page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Show on map", exact=True)
    expect(item).to_have_attribute("aria-disabled", "true")
    expect(item).to_have_attribute("title", "None of these photos has coordinates")
    page.keyboard.press("Escape")

    ids = [int(card.get_attribute("data-photo")) for card in (cards.first, cards.last)]
    live_server["db"].conn.execute("UPDATE photos SET latitude = 1.5, longitude = 2.5 WHERE id = ?", (ids[1],))
    live_server["db"].conn.commit()
    page.route("https://unpkg.com/**", lambda route: route.abort())
    page.reload()
    expect(cards).to_have_count(5)
    cards.first.locator("input").check()
    cards.last.locator("input").check()
    cards.last.locator("img").click(button="right")
    expect(item).to_have_attribute("aria-disabled", "false")
    with page.expect_request(_is_map_request):
        item.click()
    expect(page.locator("#toolSummary")).to_contain_text("1 with coordinates")
    expect(page.locator("#coverage")).to_contain_text("2 photos")


def test_map_tool_explains_a_view_with_no_coordinates(live_server, page):
    _home(live_server, page)
    page.goto(live_server["url"] + "/library?tool=map")
    expect(page.locator("#viewResults")).to_contain_text("These photos have no coordinates")


def test_photo_menu_names_inspect_and_sets_delete_apart(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.first.locator("img").click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    labels = menu.locator(".vireo-ctx-item").all_text_contents()
    # Sentence case: capitalize the first word, page names, proper nouns and acronyms.
    allowed = {"Browse", "Finder", "File", "Explorer", "GPS", "JPEG", "iNaturalist", "Highlights", "RAW"}
    for label in labels:
        words = label.replace("…", "").split()
        assert all(word[0].islower() or word in allowed or not word[0].isalpha() for word in words[1:]), label
    delete = menu.get_by_role("menuitem", name="Delete photo…", exact=True)
    expect(delete).to_have_class("vireo-ctx-item vireo-ctx-danger")
    plain = menu.get_by_role("menuitem", name="Export…", exact=True)
    assert delete.evaluate("el => getComputedStyle(el).color") != plain.evaluate("el => getComputedStyle(el).color")
    menu.get_by_role("menuitem", name="Inspect", exact=True).click()
    expect(page.locator("#lightboxOverlay")).to_be_visible()


def test_delete_in_library_confirms_exact_batch_and_cancel_keeps_photos(live_server, page):
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.last.locator("input").check()
    page.locator("#actionMenu").click()
    delete = page.get_by_role("menuitem", name="Delete 2 photos…", exact=True)
    expect(delete).to_have_class("vireo-ctx-item vireo-ctx-danger")
    delete.click()
    modal = page.locator("#deleteModal")
    expect(modal).to_be_visible()
    expect(modal.locator("#deleteModalTitle")).to_contain_text("2 photos")
    modal.get_by_role("button", name="Cancel", exact=True).click()
    expect(page).to_have_url(live_server["url"] + "/library")
    expect(cards).to_have_count(5)
    expect(page.locator(".lv-card input:checked")).to_have_count(2)


@pytest.mark.parametrize("confirm", [False, True])
def test_prepare_full_resolution_receives_only_checked_frames(live_server, page, confirm):
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.last.locator("input").check()
    ids = [int(card.get_attribute("data-photo")) for card in (cards.first, cards.last)]
    jobs = []

    def prepare(route):
        jobs.append(route.request.post_data_json["photo_ids"])
        route.fulfill(status=503, json={"error": "Busy"})

    page.route("**/api/jobs/prepare-full-resolution", prepare)
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Prepare full-resolution files").click()
    question = page.locator(DIALOG)
    expect(question).to_be_visible()
    expect(question).to_contain_text("2 photos")
    assert not jobs
    if confirm:
        with page.expect_response("**/api/jobs/prepare-full-resolution"):
            accept_dialog(page)
        assert jobs == [ids]
    else:
        dismiss_dialog(page)
        expect(question).to_be_hidden()
        assert not jobs


def test_prepare_refuses_a_recycled_photo_id_while_confirming(live_server, page):
    from services import catalog_deletion, photo_ingest

    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.last.locator("input").check()
    photo_id = int(cards.first.get_attribute("data-photo"))
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Prepare full-resolution files").click()
    expect(page.locator(DIALOG)).to_contain_text("2 photos")

    db = live_server["db"]
    original = db.photos.get(photo_id)
    catalog_deletion.delete_photos(db, [photo_id])
    replacement = photo_ingest.add_photo(
        db, folder_id=original["folder_id"], filename="replacement.jpg", extension=".jpg",
        file_size=original["file_size"], file_mtime=original["file_mtime"],
    )
    assert replacement == photo_id
    with page.expect_response("**/api/jobs/prepare-full-resolution") as response:
        accept_dialog(page)
    assert response.value.status == 409
    assert "job_id" not in response.value.json()
    expect(page.get_by_text("Select the photos again in Library.", exact=False)).to_be_visible()


def test_histogram_follows_rendered_pixels_and_review_note_clears_on_reflag(live_server, page, tmp_path):
    from services.photo_review import PhotoReviewService

    first = live_server["data"]["photos"][-1]
    PhotoReviewService(live_server["db"]).set_flag(first, "rejected", source="Reviewer", reason="Eye out of focus")
    preview = tmp_path / "dark.jpg"
    Image.new("RGB", (900, 600), "black").save(preview)
    original = tmp_path / "bright.jpg"
    Image.new("RGB", (1800, 1200), "white").save(original)
    page.route("**/api/library/media/*/*/preview?*", lambda route: route.fulfill(path=preview))
    page.route("**/api/library/media/*/*/original?v=*", lambda route: route.fulfill(path=original))
    cards = _home(live_server, page)
    cards.first.locator("img").dblclick()
    note = page.locator(".lv-flag-note")
    expect(note).to_contain_text("Eye out of focus")
    page.locator("#dialogBody .lv-histogram summary").click()
    values = page.locator("#dialogBody .lv-histogram small")
    expect(values).to_contain_text("Near black ~100.0%")
    page.locator("#dialogBody").get_by_role("button", name="1:1", exact=True).click()
    expect(values).to_contain_text("Near channel limit ~100.0%")
    page.keyboard.press("p")
    expect(note).to_have_count(0)
    expect(page.locator("#dialogBody .lv-pick")).to_have_attribute("aria-pressed", "true")
    page.keyboard.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    expect(values).to_be_hidden()


def test_offline_inspector_rates_and_flags_a_photo_and_keeps_its_other_fields_read_only(live_server, page):
    _pictures(page)
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
    cards = _home(live_server, page)
    pid = int(cards.first.get_attribute("data-photo"))
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxFilename")).to_have_text("robin2.jpg")
    expect(page.locator("#lightboxRating button").last).to_be_enabled()
    expect(page.locator("#lightboxRejectBtn")).to_be_enabled()
    expect(page.locator("#lightboxKeyword")).to_be_disabled()
    expect(page.locator("#lightboxEditPhoto")).to_be_disabled()
    with page.expect_response("**/api/batch/rating") as rated:
        page.keyboard.press("5")
    assert rated.value.ok
    with page.expect_response(f"**/api/photos/{pid}/flag") as flagged:
        page.keyboard.press("p")
    assert flagged.value.ok
    page.keyboard.press("Escape")
    expect(cards.first.locator("button")).to_be_focused()
    photo = db.photos.get(pid)
    assert (photo["rating"], photo["flag"]) == (5, "flagged")


@pytest.mark.parametrize("arrive", ["arrow", "delete"])
def test_inspector_keeps_marks_editable_after_moving_to_an_offline_photo(live_server, page, arrive):
    _pictures(page)
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][0],))
    cards = _home(live_server, page)
    pid = int(cards.nth(2).get_attribute("data-photo"))
    cards.nth(1).locator("button").press("i")
    expect(page.locator("#lightboxFilename")).to_have_text("robin1.jpg")
    expect(page.locator("#lightboxEditPhoto")).to_be_enabled()
    if arrive == "arrow":
        page.keyboard.press("ArrowRight")
    else:
        expect(page.locator("#lightboxImg")).to_be_visible()
        page.evaluate("window.handleNativeMenuCommand('photo_delete')")
        expect(page.locator("#deleteModal")).to_be_visible()
        page.locator("#deleteConfirmBtn").click()
    expect(page.locator("#lightboxFilename")).to_have_text("hawk3.jpg")
    expect(page.locator("#lightboxRating button").last).to_be_enabled()
    expect(page.locator("#lightboxFlagBtn")).to_be_enabled()
    expect(page.locator("#lightboxKeyword")).to_be_disabled()
    expect(page.locator("#lightboxEditPhoto")).to_be_disabled()
    expect(page.locator("#lightboxEditPhoto")).to_have_attribute("title", "Original offline")
    with page.expect_response("**/api/batch/rating") as rated:
        page.keyboard.press("3")
    assert rated.value.ok
    assert db.photos.get(pid)["rating"] == 3


def test_grid_inspector_marks_an_offline_photo_and_keeps_its_other_fields_read_only(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
    cards = _home(live_server, page)
    pid = int(cards.first.get_attribute("data-photo"))
    cards.first.locator("input").check()
    pane = page.locator("#libraryInspector")
    expect(pane).to_contain_text(
        "This photo is offline. You can still rate, flag and color label it. Other fields are read only."
    )
    expect(pane.locator("fieldset")).to_have_js_property("disabled", True)
    expect(pane.get_by_label("No wildlife")).to_be_disabled()
    for name, choice, action in (("Rating", "4", "rating"), ("Flag", "flagged", "flag"), ("Color", "blue", "color_label")):
        control = pane.get_by_label(name, exact=True)
        expect(control).to_be_enabled()
        with page.expect_response(f"**/api/batch/{action}") as saved:
            control.select_option(choice)
        assert saved.value.ok
        expect(pane.get_by_label(name, exact=True)).to_have_value(choice)
    photo = db.photos.get(pid)
    assert (photo["rating"], photo["flag"]) == (4, "flagged")
    assert db.photo_labels.get(pid)


@pytest.mark.parametrize("name,choice,action", [
    ("Rating", "4", "rating"), ("Flag", "flagged", "flag"), ("Color", "blue", "color_label"),
])
def test_grid_inspector_saves_marks_when_drive_disconnects(live_server, page, name, choice, action):
    db = live_server["db"]
    cards = _home(live_server, page)
    pid = int(cards.first.get_attribute("data-photo"))
    cards.first.locator("input").check()
    pane = page.locator("#libraryInspector")
    expect(pane.get_by_label("No wildlife")).to_be_enabled()
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=?)", (pid,))
    with page.expect_response(f"**/api/batch/{action}") as saved:
        pane.get_by_label(name, exact=True).select_option(choice)
    assert saved.value.ok, saved.value.text()
    expect(pane.get_by_label("No wildlife")).to_be_disabled()
    expect(pane.get_by_label(name, exact=True)).to_have_value(choice)


def test_review_targets_never_allow_a_partial_rating(live_server, page):
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.last.locator("input").check()
    page.route("**/api/library/preview", lambda route: route.fulfill(json={"count": 1, "offline": 0, "token": "stale"}))
    writes = []
    page.on("request", lambda req: writes.append(req.url) if "/api/batch/" in req.url else None)
    page.locator("#actionMenu").click()
    with page.expect_response("**/api/library/preview"):
        page.get_by_role("menuitem", name="Set rating to 3 ★", exact=True).click()
    expect(page.locator("#viewError")).to_contain_text("Selection changed")
    assert not writes


def test_predicted_species_includes_untagged_matches_and_keeps_search(live_server, page):
    cards = _home(live_server, page)
    search = page.get_by_role("searchbox", name="Search photos")
    search.fill("NOT hawk3")
    expect(cards).to_have_count(4)
    page.locator("#viewAxes summary", has_text="Predicted species").click()
    predictions = page.locator("#viewAxes details").filter(has=page.locator("summary", has_text="Predicted species"))
    hawks = predictions.get_by_role("button", name="Red-tailed Hawk 2 photos")
    expect(hawks).to_contain_text("2 photos")
    hawks.press("Enter")
    expect(cards.locator("strong")).to_have_text(["hawk2.jpg", "hawk1.jpg"])
    expect(search).to_have_value("NOT hawk3")
    page.locator("#filterChips button", has_text="Top predicted species").click()
    expect(cards).to_have_count(4)


def test_inspector_removes_only_the_visible_catalog_record_and_recounts(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.last.locator("input").check()
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxFilename")).to_have_text("robin2.jpg")
    expect(page.locator("#lightboxImg")).to_be_visible()
    page.evaluate("window.handleNativeMenuCommand('photo_delete')")
    expect(page.locator("#deleteModal")).to_be_visible()
    expect(page.locator("input[name=deleteMode][value=vireo]")).to_be_checked()
    page.locator("#deleteConfirmBtn").click()
    expect(page.locator("#lightboxFilename")).to_have_text("robin1.jpg")
    expect(page.locator("#lightboxCounter")).to_have_text("1 / 4")
    page.keyboard.press("Escape")
    expect(cards).to_have_count(4)
    expect(cards.first.locator("button")).to_be_focused()
    expect(cards.last.locator("input")).to_be_checked()
    expect(page.locator("#coverage")).to_contain_text("4 photos")


def test_inspector_flags_a_photo_in_a_work_locally_folder(live_server, page):
    _pictures(page)
    db = live_server["db"]
    pid = live_server["data"]["photos"][-1]
    work_locally(db, pid)
    cards = _home(live_server, page)
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxImg")).to_be_visible()
    expect(page.locator("#lightboxRejectBtn")).to_be_enabled()
    with page.expect_response(f"**/api/photos/{pid}/flag") as saved:
        page.keyboard.press("x")
    assert saved.value.ok
    assert db.photos.get(pid)["flag"] == "rejected"


@pytest.mark.parametrize("action", ["rating", "color_label"])
def test_inspector_saves_marks_when_the_drive_disconnects_after_open(live_server, page, action):
    _pictures(page)
    db = live_server["db"]
    cards = _home(live_server, page)
    pid = int(cards.first.get_attribute("data-photo"))
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxImg")).to_be_visible()
    star = page.locator("#lightboxRating button").last
    expect(star).to_be_enabled()
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=?)", (pid,))
    with page.expect_response(f"**/api/batch/{action}") as response:
        if action == "rating":
            star.click()
        else:
            page.locator("#lightboxImg").click(button="right")
            page.locator('.vireo-ctx-chip[data-color="blue"]').click()
    assert response.value.ok
    if action == "rating":
        expect(star).to_have_attribute("aria-pressed", "true")
        assert db.photos.get(pid)["rating"] == 5
    else:
        assert db.photo_labels.get(pid)


def test_inspector_flags_a_photo_that_went_offline(live_server, page):
    _pictures(page)
    db = live_server["db"]
    cards = _home(live_server, page)
    pid = int(cards.first.get_attribute("data-photo"))
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxImg")).to_be_visible()
    expect(page.locator("#lightboxRejectBtn")).to_be_enabled()
    with page.expect_response(f"**/api/photos/{pid}/flag") as saved:
        page.keyboard.press("p")
    assert saved.value.ok
    assert db.photos.get(pid)["flag"] == "flagged"
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=?)", (pid,))
    with page.expect_response(f"**/api/photos/{pid}/flag") as response:
        page.keyboard.press("x")
    assert response.value.ok
    assert db.photos.get(pid)["flag"] == "rejected"


def test_retry_sharper_preview_keeps_the_fallback_visible(live_server, page, tmp_path):
    page.set_viewport_size({"width": 1400, "height": 1500})
    page.add_init_script("Object.defineProperty(window, 'devicePixelRatio', {value: 2})")
    pid = live_server["data"]["photos"][-1]
    Image.new("RGB", (300, 200)).save(tmp_path / "thumbs" / f"{pid}.jpg")
    small = tmp_path / "small.jpg"
    sharp = tmp_path / "sharp.jpg"
    Image.new("RGB", (900, 600)).save(small)
    Image.new("RGB", (1200, 800)).save(sharp)
    fitted = f"**/api/library/media/*/{pid}/preview?size=2560&v=*"
    held = []
    page.route(fitted, lambda route: held.append(route))
    page.route(fitted, lambda route: route.abort(), times=1)
    page.route(f"**/api/library/media/*/{pid}/preview?size=1920&v=*", lambda route: route.fulfill(path=small))
    cards = _home(live_server, page)
    cards.first.locator("button").dblclick()
    photo = page.locator("#dialogBody img.lv-large")
    expect(photo).to_have_js_property("naturalWidth", 900)
    retry = page.get_by_role("button", name="Retry image")
    expect(retry).to_be_visible()
    with page.expect_request(fitted):
        retry.click()
    expect(photo).to_have_js_property("naturalWidth", 900)
    held.pop().fulfill(path=sharp)
    expect(photo).to_have_js_property("naturalWidth", 1200)
    expect(retry).to_be_hidden()


def test_inspector_expands_species_and_locations_independently(live_server, page):
    from services import keyword_tagging, photo_ingest

    db = live_server["db"]
    photos = live_server["data"]["photos"].copy()
    with db.transaction():
        photos.append(photo_ingest.add_photo(
            db, folder_id=db.photos.get(photos[0])["folder_id"], filename="extra.jpg",
            extension=".jpg", file_size=1000, file_mtime=1.0, timestamp=1,
        ))
        for index, pid in enumerate(photos):
            db.set_photo_location(pid, db.get_or_create_text_location(f"Lake {index}"))
            keyword_tagging.tag_photo(db, pid, db.keywords.add(f"Wren {index}", is_species=True))
    _home(live_server, page, count=6)
    inspector = page.locator("#inspectorBody")
    species = inspector.get_by_text("Wren 5")
    location = inspector.get_by_text("Lake 5")
    expand = inspector.get_by_role("button", name="Show all taxa")
    expect(expand).to_be_visible()
    expect(species).to_be_hidden()
    expect(location).to_be_hidden()
    expand.click()
    expect(species).to_be_visible()
    expect(location).to_be_hidden()
    inspector.get_by_role("button", name="Show all locations").click()
    expect(location).to_be_visible()
    inspector.get_by_role("button", name="Show less taxa").click()
    expect(species).to_be_hidden()
    expect(location).to_be_visible()
    inspector.get_by_role("button", name="Show less locations").click()
    expect(location).to_be_hidden()


def test_grid_inspector_fills_missing_locations_and_keeps_species(live_server, page):
    db = live_server["db"]
    first, _, _, fourth, _ = live_server["data"]["photos"]
    with db.transaction():
        db.set_photo_location(first, db.get_or_create_text_location("Wetlands"))
    cards = _home(live_server, page)
    inspector = page.get_by_role("complementary", name="Photo inspector")
    expect(inspector).to_contain_text("Current view")
    expect(inspector).to_contain_text("Top taxa")
    expect(inspector).to_contain_text("Wetlands")
    expect(inspector.get_by_role("button", name="Show all")).to_have_count(0)
    expect(cards.locator(".lv-card-place")).to_contain_text("Wetlands")
    cards.last.locator("input").check()
    expect(inspector).to_contain_text("hawk1.jpg")
    expect(inspector.get_by_label("Rating")).to_have_value("4")
    cards.nth(1).locator("input").check()
    expect(inspector).to_contain_text("2 photos selected")
    expect(inspector.get_by_label("Rating")).to_have_value("mixed")
    tags = inspector.locator(".li-tag")
    for species in ("Red-tailed Hawk", "American Robin"):
        expect(tags.filter(has_text=species)).to_contain_text("On 1 of 2")
    expect(inspector).to_contain_text("No location assigned on 1 of 2")
    inspector.get_by_placeholder("Add location").fill("Forest")
    inspector.get_by_role("button", name="Fill 1 missing").click()
    expect(tags.filter(has_text="Forest")).to_contain_text("On 1 of 2")
    expect(tags.filter(has_text="Wetlands")).to_contain_text("On 1 of 2")
    inspector.get_by_placeholder("Add location").fill("Wet")
    inspector.get_by_role("button", name="Wetlands · Location").click()
    inspector.get_by_role("button", name="Set on all").click()
    assert "2 photos" in dismiss_dialog(page)
    expect(tags.filter(has_text="Forest")).to_have_count(1)
    inspector.get_by_role("button", name="Set on all").click()
    accept_dialog(page)
    expect(tags.filter(has_text="Wetlands")).to_contain_text("On all 2")
    expect(cards.locator(".lv-card-place")).to_contain_text(["Wetlands", "Wetlands"])
    expect(tags.filter(has_text="Forest")).to_have_count(0)
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    assert page.url.endswith("/library")
    by_photo = db.photo_keywords.get_for_photos(live_server["data"]["photos"])
    assert {pid: {k["name"] for k in rows} for pid, rows in by_photo.items()} == {
        first: {"Red-tailed Hawk", "Wetlands"}, fourth: {"American Robin", "Wetlands"},
    }


def test_grid_inspector_keywords_review_and_undo(live_server, page):
    cards = _home(live_server, page)
    cards.last.locator("input").check()
    inspector = page.locator("#libraryInspector")
    keyword = inspector.get_by_placeholder("Add keyword")
    keyword.fill("In flight")
    keyword.press("Enter")
    tag = inspector.locator(".li-tag").filter(has_text="In flight")
    expect(tag).to_contain_text("On this photo")
    cards.first.locator("input").check()
    tag.get_by_role("button", name="Add to 1").click()
    expect(tag).to_contain_text("On all 2")
    tag.get_by_role("button", name="Remove In flight").click()
    accept_dialog(page)
    expect(inspector.get_by_placeholder("Add keyword")).to_be_visible()
    expect(tag).to_have_count(0)
    cards.first.locator("button").press("ControlOrMeta+z")
    expect(tag).to_contain_text("On all 2")
    for name, value in [("Rating", "5"), ("Flag", "flagged"), ("Color", "blue")]:
        field = inspector.get_by_label(name, exact=True)
        field.select_option(value)
        expect(field).to_have_value(value)
    expect(page.locator('.lv-card[data-color-label="blue"]')).to_have_count(2)
    expect(cards.last.locator("small")).to_contain_text("★ 5")
    expect(cards.first.locator("small")).to_contain_text("Pick")
    cards.first.locator("button").press("Escape")
    expect(inspector).to_contain_text("Current view")
    expect(keyword).to_have_count(0)


def test_grid_inspector_layout_and_stale_selection(live_server, page):
    page.set_viewport_size({"width": 1360, "height": 780})
    cards = _home(live_server, page)
    pane = page.locator("#libraryInspector")
    toggle = page.locator("#toggleInspector")
    divider = page.locator("#inspectorDivider")
    initial = pane.bounding_box()["width"]
    divider.press("ArrowLeft")
    assert pane.bounding_box()["width"] == initial + 10
    divider.dblclick()
    expect(toggle).to_be_focused()
    expect(pane).to_be_hidden()
    page.reload()
    expect(cards).to_have_count(5)
    expect(pane).to_be_hidden()
    cards.last.locator("input").check()
    held = []
    page.route("**/api/library/inspector", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/inspector"):
        toggle.click()
    assert pane.bounding_box()["width"] == initial + 10
    cards.first.locator("input").check()
    expect(pane).to_contain_text("2 photos selected")
    expect(pane.locator(".li-tag")).to_contain_text("On 1 of 2")
    held[0].fulfill(json={"count": 1})
    expect(pane.get_by_label("Rating")).to_have_value("mixed")
    divider.press("Enter")
    assert pane.bounding_box()["width"] == initial
    page.set_viewport_size({"width": 740, "height": 780})
    expect(pane).to_be_hidden()
    toggle.click()
    expect(pane).to_contain_text("On 1 of 2")
    pane.get_by_placeholder("Add keyword").click()
    pane.get_by_role("button", name="Close inspector").click()
    expect(page.locator(".lv-card input:checked")).to_have_count(2)


def test_grid_inspector_selects_every_matching_frame_beyond_loaded_cards(live_server, page, tmp_path):
    from services import photo_ingest

    db = live_server["db"]
    folder = live_server["data"]["folders"][0]
    thumb = (tmp_path / "thumbs" / "1.jpg").read_bytes()
    with db.transaction():
        db.set_photo_location(live_server["data"]["photos"][0], db.get_or_create_text_location("Wetlands"))
        for i in range(1344):
            pid = photo_ingest.add_photo(
                db, folder_id=folder, filename=f"marsh{i:03}.jpg", extension=".jpg",
                file_size=1000 + i, file_mtime=1.0, timestamp=f"2025-04-10T{i // 60:02}:{i % 60:02}:00",
            )
            (tmp_path / "thumbs" / f"{pid}.jpg").write_bytes(thumb)
    cards = _home(live_server, page, 80)
    cards.first.locator("button").press("ControlOrMeta+a")
    inspector = page.locator("#libraryInspector")
    expect(inspector).to_contain_text("1,349 photos selected")
    expect(inspector.locator(".li-tag").filter(has_text="American Robin")).to_contain_text("On 1 of 1349")
    wetlands = inspector.locator(".li-tag").filter(has_text="Wetlands")
    wetlands.get_by_role("button", name="Fill 1348").click()
    expect(wetlands).to_contain_text("On all 1349")
    location = inspector.get_by_placeholder("Add location")
    location.fill("Marsh")
    location.press("Enter")
    accept_dialog(page)
    expect(inspector.locator(".li-tag").filter(has_text="Marsh")).to_contain_text("On all 1349")
    expect(page.locator("#selectedCount")).to_have_text("1,349")
    cards.first.locator("button").press("ControlOrMeta+z")
    expect(wetlands).to_contain_text("On all 1349")
    cards.first.locator("button").press("ControlOrMeta+z")
    expect(inspector).to_contain_text("No location assigned on 1348 of 1349")
    expect(wetlands).to_contain_text("On 1 of 1349")


def test_grid_inspector_cancels_pending_edit_when_selection_changes(live_server, page):
    cards = _home(live_server, page)
    cards.last.locator("input").check()
    pane = page.locator("#libraryInspector")
    expect(pane).to_contain_text("hawk1.jpg")
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve") as pending:
        pane.get_by_label("Rating").select_option("5")
    assert pending.value.post_data_json["check_edits"]
    cards.first.locator("input").check()
    expect(pane.get_by_label("Rating")).to_have_value("mixed")
    held[0].fulfill(json={"editable": True})
    pane.get_by_label("Color").select_option("green")
    expect(pane.get_by_label("Color")).to_have_value("green")
    assert not live_server["db"].conn.execute("SELECT id FROM photos WHERE rating=5").fetchall()


def test_grid_inspector_rechecks_filtered_selection_after_each_edit(live_server, page):
    cards = _home(live_server, page)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    cards.first.locator("input").check()
    pane = page.locator("#libraryInspector")
    expect(pane).to_contain_text("hawk1.jpg")
    pane.get_by_label("Rating").select_option("2")
    expect(cards).to_have_count(0)
    expect(pane).to_contain_text("Current view")
    expect(pane.get_by_label("Rating")).to_have_count(0)
    expect(page.locator("#selectedCount")).to_be_hidden()


@pytest.mark.parametrize("failed", [False, True])
def test_original_preparation_reports_final_outcome(live_server, page, failed):
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    page.route("**/api/jobs/prepare-full-resolution", lambda r: r.fulfill(json={"job_id": "prep"}))
    page.evaluate("""() => {
        window.safeEventSource = (path, callbacks) => {
            if (path === '/api/jobs/prep/stream') window.finishPrep = callbacks.onComplete;
            return {close() {}};
        };
    }""")
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Prepare full-resolution files").click()
    accept_dialog(page)
    page.wait_for_function("() => typeof window.finishPrep === 'function'")
    result = {"status": "failed", "errors": ["Disk full"]} if failed else {
        "status": "completed", "result": {"cached": 2, "ready": 1, "failed": 1, "skipped_deleted": 3}}
    page.evaluate("result => window.finishPrep(result)", result)
    toast = page.get_by_text("Full-resolution preparation had errors")
    expect(toast).to_be_visible()
    for text in (["Disk full"] if failed else ["2 cached", "1 ready", "1 failed", "3 removed during preparation"]):
        expect(toast).to_contain_text(text)
