"""Decoded pixels, photo identity and loading feedback during viewer transitions."""

import json
import re
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

import pytest
from PIL import Image
from playwright.sync_api import expect

from e2e.library_requests import card_id, hold, settle
from e2e.test_library_recovery import _home

PREVIEW = "**/api/library/media/*/*/preview?*"
ORIGINAL = "**/api/library/media/*/*/original?v=*"
IMAGE = "#dialogBody .lv-large"
STATUS = "#dialogBody .lv-controls [role=status]"


@pytest.fixture
def images(tmp_path):
    preview, original = tmp_path / "small.jpg", tmp_path / "large.jpg"
    Image.new("RGB", (1200, 900), "black").save(preview)
    Image.new("RGB", (3600, 2700), "white").save(original)
    return preview, original


def _pixel_scale(image):
    return image.evaluate("""i => new DOMMatrix(getComputedStyle(i).transform).a * devicePixelRatio *
        Math.min(i.clientWidth/i.naturalWidth, i.clientHeight/i.naturalHeight)""")


def _open(live_server, page, preview):
    page.route(PREVIEW, lambda r: r.fulfill(path=preview))
    cards = _home(live_server, page)
    cards.first.locator("img").dblclick()
    image = page.locator(IMAGE)
    expect(image).to_have_js_property("naturalWidth", 1200)
    return image


def _key(url):
    return parse_qs(urlsplit(url).query)["v"][0]


def test_edit_version_follows_thumbnail_preview_and_original(live_server, page, images):
    db = live_server["db"]
    page.route(PREVIEW, lambda r: r.fulfill(path=images[0]))
    page.route(ORIGINAL, lambda r: r.fulfill(path=images[1]))
    cards = _home(live_server, page)
    first, second = [card_id(cards.nth(i)) for i in range(2)]
    thumb = cards.first.locator("img")
    keys = [_key(thumb.get_attribute("data-thumbnail-src"))]
    for amount in (1, -2):
        with db.transaction():
            db.set_photo_edit_recipe(first, _local_only_recipe(amount))
            db.set_photo_edit_recipe(second, _local_only_recipe(-amount))
        page.reload()
        key = _key(thumb.get_attribute("data-thumbnail-src"))
        assert key not in keys
        keys.append(key)
        thumb.dblclick()
        image = page.locator(IMAGE)
        expect(image).to_have_js_property("naturalWidth", 1200)
        assert _key(image.get_attribute("src")) == key
        page.get_by_label("Keep zoom").check()
        page.keyboard.press("z")
        expect(image).to_have_js_property("naturalWidth", 3600)
        assert _key(image.get_attribute("src")) == key
        page.keyboard.press("ArrowRight")
        expect(image).to_have_attribute("src", re.compile(f"/{second}/original"))
        assert _key(image.get_attribute("src")) == _key(cards.nth(1).locator("img").get_attribute("data-thumbnail-src"))
        assert _pixel_scale(image) == pytest.approx(1, abs=0.001)
        page.keyboard.press("g")
        expect(page.locator("#viewDialog")).to_be_hidden()


def test_exposure_and_row_local_metadata_search(live_server, page):
    db = live_server["db"]
    meta = {"EXIF": {"FocalLength": 600, "FNumber": 6.3, "ExposureTime": 0.003125, "ISO": 64,
                     "WhiteBalance": "Manual", "ExposureMode": "Auto"}}
    with db.transaction():
        db.conn.execute("UPDATE photos SET exif_data=?", (json.dumps(meta),))
    cards = _home(live_server, page)
    cards.first.locator("img").click()
    pane = page.locator("#libraryInspector")
    pane.get_by_text("Metadata and XMP", exact=True).click()
    query = pane.get_by_label("Search metadata")
    query.fill("manual white")
    expect(pane.locator(".li-embedded")).to_contain_text("WhiteBalance")
    query.fill("manual mode")
    expect(pane.locator(".li-embedded")).to_contain_text("No matching metadata")
    page.set_viewport_size({"width": 470, "height": 700})
    cards.first.locator("button").first.press("Enter")
    facts = page.locator("#dialogBody .lv-facts")
    expect(facts).to_contain_text("600mm · f/6.3 · 1/320s · ISO 64")
    assert facts.evaluate("""el => [...el.querySelectorAll('dt')].every(label =>
      label.getBoundingClientRect().right <= label.nextElementSibling.getBoundingClientRect().left ||
      label.getBoundingClientRect().bottom <= label.nextElementSibling.getBoundingClientRect().top)""")


def test_histogram_clears_stale_measurements_and_recovers(live_server, page, images):
    first, second = live_server["data"]["photos"][-1:-3:-1]
    page.route(f"**/{first}/thumbnail?*", lambda r: r.fulfill(path=images[0]))
    page.route(f"**/{second}/thumbnail?*", lambda r: r.fulfill(path=images[1]))
    cards = _home(live_server, page)
    cards.first.locator("img").click()
    plot = page.locator("#libraryInspector .lv-histogram")
    plot.locator("summary").click()
    expect(plot).to_contain_text("Near black ~100.0%")
    assert plot.locator("canvas").evaluate("c=>c.getContext('2d').getImageData(0,0,c.width,c.height).data.some(v=>v)")
    with hold(page, "**/api/library/inspector", "selection") as pending:
        cards.nth(1).locator("img").click()
    expect(plot).to_have_count(0)
    page.route(f"**/{second}/thumbnail?*", lambda r: r.abort(), times=1)
    pending[0].continue_()
    expect(plot).to_contain_text("unavailable")
    expect(plot.locator("canvas")).to_be_hidden()
    cards.first.locator("input").check()
    expect(plot).to_have_count(0)
    cards.first.locator("input").uncheck()
    expect(plot).to_contain_text("Near channel limit ~100.0%")
    expect(plot.locator("canvas")).to_be_visible()


@pytest.mark.parametrize("gesture", ["native", "fit", "manual"])
def test_delayed_native_zoom_respects_last_gesture_and_resize(live_server, page, images, gesture):
    page.add_init_script("Object.defineProperty(window,'devicePixelRatio',{value:2})")
    held = []
    page.route(ORIGINAL, lambda r: held.append(r))
    image = _open(live_server, page, images[0])
    before = image.get_attribute("style")
    with page.expect_request(ORIGINAL):
        page.keyboard.press("z")
    page.set_viewport_size({"width": 1350, "height": 815})
    settle(page)
    expect(image).to_have_attribute("style", before)
    if gesture == "fit":
        page.keyboard.press("0")
    elif gesture == "manual":
        page.keyboard.press("=")
        box = image.bounding_box()
        x, y = box["x"] + box["width"]/2, box["y"] + box["height"]/2
        page.mouse.move(x, y)
        page.mouse.down()
        page.mouse.move(x, y+30)
        page.mouse.up()
        expect(image).to_have_attribute("style", re.compile("30px"))
    expect(page.locator(STATUS)).to_contain_text("Loading full resolution")
    transform = image.get_attribute("style")
    held[0].fulfill(path=images[1])
    expect(image).to_have_js_property("naturalWidth", 3600)
    if gesture == "native":
        assert _pixel_scale(image) == pytest.approx(1, abs=0.001)
    else:
        expect(image).to_have_attribute("style", transform)
    expect(page.locator(STATUS)).to_be_empty()


@pytest.mark.parametrize("fail", [False, True])
def test_locked_navigation_survives_resize_failure_and_retry(live_server, page, images, fail):
    second, first = live_server["data"]["photos"][-2:]
    preview, original = images
    requests = []
    page.on("request", lambda r: requests.append(r.url) if f"/{second}/" in r.url else None)
    page.route(ORIGINAL, lambda r: r.fulfill(path=original))
    # Finish the delayed Fit warmup before counting requests for a locked step.
    with page.expect_response(f"**/{second}/preview?*") as warmed:
        image = _open(live_server, page, preview)
    assert warmed.value.ok
    warmed.value.finished()
    page.get_by_label("Keep zoom").check()
    page.keyboard.press("z")
    expect(image).to_have_js_property("naturalWidth", 3600)
    url = f"**/{second}/original?v=*"
    held = []
    page.route(url, lambda r: held.append(r), times=1)
    # A newer edit forces a fresh fallback in the failure case.
    if fail:
        db = live_server["db"]
        with db.transaction():
            db.set_photo_edit_recipe(second, _local_only_recipe(1))
    requests.clear()
    with page.expect_request(url):
        page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-switching")).to_have_text("Loading robin1.jpg…")
    expect(image).to_have_attribute("src", re.compile(f"/{first}/original"))
    assert not any("/preview?" in u for u in requests)
    page.set_viewport_size({"width": 1100, "height": 720})
    if fail:
        fallback = []
        path = f"**/{second}/preview?*"
        page.route(path, lambda r: fallback.append(r), times=1)
        with page.expect_request(path):
            held[0].abort()
        expect(image).to_have_attribute("src", re.compile(f"/{first}/original"))
        expect(page.locator("#dialogBody h2")).to_have_text("robin2.jpg")
        expect(page.locator("#dialogBody")).to_have_js_property("inert", True)
        fallback[0].fulfill(path=preview)
        expect(page.locator(STATUS)).to_have_text("Original unavailable")
        expect(image).to_have_js_property("naturalWidth", 1200)
        expect(page.locator("#dialogBody")).to_have_js_property("inert", False)
        page.set_viewport_size({"width": 1140, "height": 740})
        settle(page)
        expect(page.locator(STATUS)).to_have_text("Original unavailable")
        assert len([u for u in requests if "/original?" in u]) == 1
        page.get_by_role("button", name="Retry image").click()
    else:
        held[0].fulfill(path=original)
    expect(image).to_have_attribute("src", re.compile(f"/{second}/original"))
    expect(page.locator(STATUS)).to_be_empty()
    expect(page.locator(".lv-switching")).to_have_count(0)
    assert _pixel_scale(image) == pytest.approx(1, abs=0.001)


@pytest.mark.parametrize("action", ["close", "next", "reopen"])
def test_cancelled_original_cannot_change_new_viewer(live_server, page, images, action):
    held = []
    page.route(ORIGINAL, lambda r: held.append(r))
    image = _open(live_server, page, images[0])
    with page.expect_request(ORIGINAL):
        page.keyboard.press("z")
    if action == "next":
        page.keyboard.press("ArrowRight")
        expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    else:
        page.keyboard.press("Escape")
        expect(page.locator("#viewDialog")).to_be_hidden()
        if action == "reopen":
            page.locator(".lv-card").first.locator("img").dblclick()
    if action == "close":
        held[0].fulfill(path=images[1])
        settle(page)
        expect(page.locator("#viewDialog")).to_be_hidden()
    else:
        held[0].abort()
        expect(image).to_have_js_property("naturalWidth", 1200)
        expect(page.locator(STATUS)).to_be_empty()
        expect(page.get_by_role("button", name="Retry image")).to_be_hidden()


def test_failed_warmup_retries_on_demand_and_first_open_reports_progress(live_server, page, images):
    second, first = live_server["data"]["photos"][-2:]
    held = []
    page.route(PREVIEW, lambda r: r.fulfill(path=images[0]))
    page.route(f"**/{first}/preview?*", lambda r: held.append(r), times=1)
    warm = []
    page.route(f"**/{second}/preview?*", lambda r: warm.append(r))
    cards = _home(live_server, page)
    cards.first.locator("img").dblclick()
    expect(page.locator(STATUS)).to_have_text("Loading preview…")
    image = page.locator(IMAGE)
    expect(image).to_have_js_property("naturalWidth", 100)
    with page.expect_request(f"**/{second}/preview?*"):
        held[0].fulfill(path=images[0])
    expect(page.locator(STATUS)).to_be_empty()
    settle(page)
    with page.expect_response(f"**/{second}/preview?*"):
        warm[0].fulfill(status=503)
    settle(page)
    with page.expect_request(f"**/{second}/preview?*"):
        page.keyboard.press("ArrowRight")
    settle(page)
    assert len(warm) == 2
    warm[1].abort()
    expect(image).to_have_js_property("naturalWidth", 100)
    expect(page.get_by_role("button", name="Retry image")).to_be_visible()
    page.get_by_role("button", name="Retry image").click()
    expect(page.locator(STATUS)).to_have_text("Loading preview…")
    settle(page)
    warm[2].fulfill(path=images[0])
    expect(image).to_have_js_property("naturalWidth", 1200)
    expect(page.locator(STATUS)).to_be_empty()


@pytest.mark.parametrize("limit", [0, 1920])
def test_small_frame_does_not_cap_next_photo_before_details(live_server, page, images, limit):
    db = live_server["db"]
    second, first = live_server["data"]["photos"][-2:]
    with db.transaction():
        db.catalog_settings.update(db.catalog_key, config_overrides={"preview_max_size": limit})
        db.conn.execute("UPDATE photos SET width=100,height=100 WHERE id=?", (first,))
        db.conn.execute("UPDATE photos SET width=6000,height=4000 WHERE id=?", (second,))
    page.route(PREVIEW, lambda r: r.fulfill(path=images[0]))
    page.route(ORIGINAL, lambda r: r.fulfill(path=images[1]))
    cards = _home(live_server, page)
    cards.first.locator("img").dblclick()
    image = page.locator(IMAGE)
    expect(image).to_have_js_property("naturalWidth", 1200 if limit else 3600)
    with hold(page, "**/api/library/resolve", "photo_id") as pending:
        page.keyboard.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    expect(image).to_have_js_property("naturalWidth", 100)
    pending[0].continue_()
    tier = "preview\\?size=1920&" if limit else "original\\?"
    expect(image).to_have_attribute("src", re.compile(f"/{second}/{tier}"))
    expect(image).to_have_js_property("naturalWidth", 1200 if limit else 3600)
    expect(page.locator(STATUS)).to_be_empty()


@pytest.mark.parametrize("fail", [False, True])
def test_history_reopens_pending_photo_without_stale_pixels(live_server, page, images, fail):
    cards = _home(live_server, page)
    cards.first.locator("button").press("5")
    expect(cards.first).to_contain_text("★ 5")
    page.route(PREVIEW, lambda r: r.fulfill(path=images[0]))
    cards.first.locator("img").dblclick()
    expect(page.locator(IMAGE)).to_have_js_property("naturalWidth", 1200)
    with hold(page, "**/api/library/resolve", "photo_id") as pending:
        page.keyboard.press("ArrowRight")
    stale = pending[0].fetch()
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    with hold(page, "**/api/library/resolve", "photo_id") as replacement:
        page.keyboard.press("ControlOrMeta+z")
    assert pending[0].request.post_data_json["photo_id"] == replacement[0].request.post_data_json["photo_id"]
    if fail:
        replacement[0].fulfill(status=503, json={"error": "Read failed"})
        expect(page.get_by_role("button", name="Retry details")).to_be_visible()
    else:
        replacement[0].continue_()
        expect(page.locator(IMAGE)).to_have_js_property("naturalWidth", 1200)
    pending[0].fulfill(response=stale)
    settle(page)
    expect(page.locator("#dialogBody")).to_have_js_property("inert", False)
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    expect(page.locator(".lv-switching")).to_have_count(0)
    expect(page.locator(STATUS)).not_to_contain_text("Loading")
    if fail:
        page.get_by_role("button", name="Retry details").click()
        expect(page.locator(IMAGE)).to_have_js_property("naturalWidth", 1200)
    page.keyboard.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("hawk3.jpg")


def test_foreground_joins_a_pending_preview_without_a_second_producer(live_server, page, images):
    pid = live_server["data"]["photos"][-2]
    pending = []
    page.route(PREVIEW, lambda r: r.fulfill(path=images[0]))
    path = f"**/{pid}/preview?*"
    page.route(path, lambda r: pending.append(r))
    cards = _home(live_server, page)
    with page.expect_request(path):
        cards.first.locator("img").dblclick()
    page.keyboard.press("ArrowRight")
    expect(page.locator(STATUS)).to_have_text("Loading preview…")
    assert len(pending) == 1
    pending[0].fulfill(path=images[0])
    expect(page.locator(IMAGE)).to_have_js_property("naturalWidth", 1200)
    expect(page.locator(STATUS)).to_be_empty()
    assert len(pending) == 1


def test_every_locked_step_gets_its_own_quiet_period(live_server, page, images):
    start = datetime(2026, 4, 5, tzinfo=UTC)
    page.clock.install(time=start)
    page.route(ORIGINAL, lambda r: r.fulfill(path=images[1]))
    image = _open(live_server, page, images[0])
    page.get_by_label("Keep zoom").check()
    page.keyboard.press("z")
    expect(image).to_have_js_property("naturalWidth", 3600)
    page.clock.pause_at(start + timedelta(minutes=1))
    pending = []
    page.route(ORIGINAL, lambda r: pending.append(r))
    for index, name in enumerate(["robin1.jpg", "hawk3.jpg"]):
        with page.expect_request(ORIGINAL):
            page.keyboard.press("ArrowRight")
        page.clock.fast_forward(200)
        switching = page.locator(".lv-switching")
        expect(switching).to_be_empty()
        page.clock.fast_forward(51)
        expect(switching).to_have_text(f"Loading {name}…")
        pending[index].fulfill(path=images[1])
        expect(page.locator("#dialogBody h2")).to_have_text(name)
        expect(switching).to_have_count(0)
        expect(page.locator(STATUS)).to_be_empty()
    page.keyboard.press("ArrowLeft")
    page.clock.fast_forward(300)
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    expect(page.locator(".lv-switching")).to_have_count(0)
    expect(page.locator(STATUS)).to_be_empty()
    assert len(pending) == 2


def _local_only_recipe(subject_exposure):
    return {
        "local": {
            "mask": {"ref": "a1b2c3d4e5f6", "source_digest": "sha1:0011223344556677"},
            "regions": [
                {"region": "subject", "adjustments": {"exposure": subject_exposure}},
            ],
        },
    }
