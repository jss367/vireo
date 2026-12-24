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
