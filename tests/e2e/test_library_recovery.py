"""Critical review workflows starting from the installed app's default route."""

import io

import config
from PIL import Image
from playwright.sync_api import expect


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


def test_inspect_in_view_order_and_return_to_last_photo(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.nth(2).locator("img").click()
    expect(page.locator(".lv-position")).to_have_text("3 / 5")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-position")).to_have_text("4 / 5")
    page.locator(".lv-inspect").click()
    expect(page.locator("#lightboxCounter")).to_have_text("4 / 5")
    expect(page.locator("#lightboxFilename")).to_have_text("hawk2.jpg")
    page.locator("#lightboxNext").click()
    expect(page.locator("#lightboxFilename")).to_have_text("hawk1.jpg")
    expect(page.locator("#lightboxCounter")).to_have_text("5 / 5")
    page.locator("#lightboxKeywordSection > summary").click()
    expect(page.locator("#lightboxKeywords")).to_contain_text("Red-tailed Hawk")
    page.keyboard.press("Escape")
    expect(cards.last.locator("button")).to_be_focused()
    expect(cards.first.locator("input")).to_be_checked()
    expect(page.locator("#viewDialog")).not_to_be_visible()
    assert page.url.endswith("/library")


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
    cards.first.locator("button").click()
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
        cards.first.locator("button").click()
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
    expect(page.locator("#actionMenu")).to_have_text("Actions · 3 selected")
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
    expect(page.locator("#actionMenu")).to_have_text("Actions · 1 selected")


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
    expect(page.locator("#actionMenu")).to_have_text("Actions · 1 selected")
    frame.locator("img").click()
    expect(page.locator("#dialogBody h2")).to_have_text("hawk2.jpg")
    page.keyboard.press("5")
    expect(page.locator(".lv-marks")).to_have_text("★ 5")
    page.keyboard.press("Escape")
    expect(stack.locator(":scope > input")).to_have_js_property("indeterminate", True)
    assert [r[0] for r in live_server["db"].conn.execute("SELECT id FROM photos WHERE rating=5")] == [ids[1]]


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
    expect(page.locator("#actionMenu")).to_have_text("Actions · 3 selected")
    expect(stack.locator(":scope > input")).to_be_checked()


def test_folder_health_refreshes_offline_status_without_interrupting_viewer(live_server, page):
    db = live_server["db"]
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.last.locator("img").click()
    expect(page.locator("#dialogBody h2")).to_have_text("hawk1.jpg")
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
        db.conn.execute("INSERT OR REPLACE INTO db_meta(key,value) VALUES('folder_health_version','11')")
    with page.expect_response("**/api/library/folders?activity=1"):
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    expect(page.locator("#dialogBody h2")).to_have_text("hawk1.jpg")
    page.keyboard.press("Escape")
    expect(page.locator("#coverage")).to_contain_text("2 offline")
    expect(cards.first.locator("input")).to_be_checked()
    expect(cards.first.locator("small")).to_contain_text("Offline")


def test_empty_reject_filter_can_be_cleared_and_missing_species_is_scoped(live_server, page):
    cards = _home(live_server, page)
    page.locator("#viewFilter").select_option(label="Rejected")
    expect(page.locator(".lv-empty")).to_contain_text("No matching photos")
    page.locator(".lv-empty").get_by_role("button", name="Show all photos").click()
    expect(cards).to_have_count(5)
    page.locator("#viewFilter").select_option(label="Missing species")
    expect(cards).to_have_count(3)
    expect(cards.locator("strong")).to_have_text(["robin2.jpg", "hawk3.jpg", "hawk2.jpg"])
