"""Basic grid and viewer interactions in Library."""

import re

import pytest
from PIL import Image
from playwright.sync_api import expect

from e2e.library_filters import add_rating_filter
from e2e.local_copy_seed import work_locally
from e2e.stack_seed import seed_browse_stack


def _open(live_server, page, count=5):
    page.set_default_timeout(6000)
    page.set_viewport_size({"width": 1040, "height": 780})
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(count)
    return cards


def test_click_selects_and_double_click_opens_without_losing_the_group(live_server, page):
    cards = _open(live_server, page)
    checked = page.locator(".lv-card input:checked")
    viewer = page.locator("#viewDialog")
    first = cards.first.locator("img")
    first.click()
    expect(cards.first.get_by_role("checkbox")).to_be_checked()
    expect(page.locator("#selectedCount")).to_have_text("1")
    expect(viewer).to_be_hidden()
    cards.nth(2).locator("img").click(modifiers=["Shift"])
    expect(checked).to_have_count(3)
    first.click()
    expect(checked).to_have_count(3)
    expect(viewer).to_be_hidden()
    cards.nth(1).locator("img").dblclick()
    expect(viewer.locator("h2")).to_have_text("robin1.jpg")
    page.keyboard.press("Escape")
    expect(checked).to_have_count(3)
    cards.last.locator("strong").click()
    expect(checked).to_have_count(1)
    expect(cards.last.get_by_role("checkbox")).to_be_checked()
    expect(viewer).to_be_hidden()


def test_deselect_one_or_clear_the_grid_without_opening_a_photo(live_server, page):
    cards = _open(live_server, page)
    clear = page.get_by_role("button", name="Clear selection", exact=True)
    expect(clear).to_be_disabled()
    first = cards.first.get_by_role("checkbox")
    cards.first.locator("img").click()
    cards.last.get_by_role("checkbox").check()
    first.uncheck()
    expect(cards.last.get_by_role("checkbox")).to_be_checked()
    expect(page.locator("#selectedCount")).to_have_text("1")
    expect(cards.first).to_have_css("outline-style", "none")
    expect(cards.first).to_have_css("box-shadow", "none")
    clear.click()
    expect(page.locator(".lv-card input:checked")).to_have_count(0)
    expect(clear).to_be_disabled()
    assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == []
    # A gap between cards clears the group. Toolbar controls leave it alone.
    cards.first.locator("img").click()
    page.locator("#toggleInspector").click()
    expect(first).to_be_checked()
    page.locator("#closeInspector").click()
    box = cards.first.bounding_box()
    page.mouse.click(box["x"] + box["width"] + 4, box["y"] + 20)
    expect(first).not_to_be_checked()
    expect(page.locator("#selectedCount")).to_be_hidden()
    assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == []
    expect(page.locator("#viewDialog")).to_be_hidden()


def test_deselecting_the_last_photo_leaves_no_edit_target(live_server, page):
    cards = _open(live_server, page)
    plans = []
    page.on("request", lambda req: plans.append(req.post_data_json) if req.url.endswith("/api/library/preview") else None)
    photo = cards.first.locator("img")
    tick = cards.first.get_by_role("checkbox")
    photo.click()
    for method in ("checkbox", "Escape", "Space", "modifier"):
        expect(tick).to_be_checked()
        if method == "checkbox":
            tick.uncheck()
        elif method == "modifier":
            photo.click(modifiers=["ControlOrMeta"])
        else:
            page.keyboard.press(method)
        expect(tick).not_to_be_checked()
        assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == []
        page.keyboard.press("5")
        page.keyboard.press("Space")
    # A subsequent intentional rating waits for any earlier shortcut writes.
    expect(tick).to_be_checked()
    page.keyboard.press("3")
    expect(cards.first.locator("small")).to_contain_text("★ 3")
    assert [plan["selection"] for plan in plans] == [[int(cards.first.get_attribute("data-photo"))]]


def test_grid_keys_and_range_selection(live_server, page):
    cards = _open(live_server, page)
    keys = page.keyboard
    keys.press("ArrowRight")
    expect(cards.first.locator("button")).to_be_focused()
    keys.press("ArrowDown")
    expect(cards.nth(3).locator("button")).to_be_focused()
    keys.press("ArrowUp")
    keys.press("Shift+ArrowRight")
    keys.press("Shift+ArrowRight")
    expect(page.locator(".lv-card input:checked")).to_have_count(3)
    keys.press("Shift+ArrowLeft")
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    keys.press("Escape")
    expect(page.locator(".lv-card input:checked")).to_have_count(0)
    keys.press("Space")
    expect(cards.nth(1).locator("input")).to_be_checked()
    cards.nth(3).locator("img").click(modifiers=["Shift"])
    expect(page.locator(".lv-card input:checked")).to_have_count(3)
    cards.first.locator("img").click(modifiers=["Meta"])
    cards.nth(1).locator("img").click(modifiers=["ControlOrMeta"])
    expect(page.locator("#selectedCount")).to_have_text("3")
    expect(page.locator("#viewDialog")).not_to_be_visible()
    keys.press("Enter")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    keys.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("hawk3.jpg")
    keys.press("g")
    expect(cards.nth(2).locator("button")).to_be_focused()
    expect(page.locator(".lv-card input:checked")).to_have_count(3)


def test_space_and_enter_leave_an_open_photo_open(live_server, page):
    cards = _open(live_server, page)
    cards.first.locator("img").dblclick()
    viewer = page.locator("#viewDialog")
    stage = viewer.locator(".lv-stage")
    expect(viewer.get_by_role("button", name="Edit photo")).to_be_visible()
    expect(stage).to_be_focused()
    for key in ("Space", "Enter"):
        page.keyboard.press(key)
        expect(viewer).to_be_visible()
    page.keyboard.press("ArrowRight")
    expect(viewer.locator("h2")).to_have_text("robin1.jpg")
    expect(stage).to_be_focused()
    page.keyboard.press("Enter")
    expect(viewer).to_be_visible()
    page.keyboard.press("Escape")
    expect(viewer).to_be_hidden()
    expect(cards.nth(1).get_by_role("button").first).to_be_focused()


def test_viewer_shows_the_next_thumbnail_while_details_are_pending(live_server, page):
    cards = _open(live_server, page)
    # Exercise a scrollbar that takes up space even on systems with overlay scrollbars.
    page.add_style_tag(content="#viewDialog::-webkit-scrollbar { width: 17px; }")
    thumbnail = cards.nth(1).locator("img")
    expect(thumbnail).to_have_js_property("naturalWidth", 100)
    cards.first.locator("img").dblclick()
    viewer = page.locator("#dialogBody")
    edit = viewer.get_by_role("button", name="Edit photo")
    expect(edit).to_be_visible()
    stage = viewer.locator(".lv-stage")
    bounds = stage.bounding_box()

    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.keyboard.press("ArrowRight")
    expect(viewer.locator("h2")).to_have_text("robin1.jpg")
    expect(stage.locator("img")).to_have_js_property("currentSrc", thumbnail.get_attribute("src"))
    expect(stage.locator("img")).to_have_js_property("naturalWidth", 100)
    assert stage.bounding_box() == bounds
    expect(edit).to_have_count(0)
    page.keyboard.press("p")
    expect(viewer.locator(".lv-pick")).to_have_attribute("aria-pressed", "true")
    expect(cards.nth(1).locator("small")).to_contain_text("Pick")
    held.pop().continue_()
    expect(edit).to_be_visible()
    expect(viewer.locator(".lv-pick")).to_have_attribute("aria-pressed", "true")
    assert stage.bounding_box() == bounds
    page.keyboard.press("ArrowLeft")
    expect(viewer.locator("h2")).to_have_text("robin2.jpg")


@pytest.mark.parametrize("close_early", [False, True])
def test_viewer_keeps_the_last_frame_until_an_uncached_thumbnail_arrives(live_server, page, close_early):
    second = live_server["data"]["photos"][-2]
    thumbnail = f"**/api/library/media/*/{second}/thumbnail?*"
    # Leave the second card without cached pixels, as when stepping beyond the grid viewport.
    page.route(thumbnail, lambda route: route.abort(), times=1)
    cards = _open(live_server, page)
    expect(cards.nth(1)).to_contain_text("Thumbnail unavailable")
    cards.first.locator("img").dblclick()
    viewer = page.locator("#dialogBody")
    photo = viewer.locator(".lv-stage img")
    expect(photo).to_have_js_property("naturalWidth", 100)
    expect(viewer.get_by_role("button", name="Edit photo")).to_be_visible()
    held = []
    page.route(thumbnail, lambda route: held.append(route))
    with page.expect_request(thumbnail), page.expect_response("**/api/library/resolve"):
        page.keyboard.press("ArrowRight")
    expect(viewer.locator("h2")).to_have_text("robin2.jpg")
    expect(photo).to_have_attribute("alt", "robin2.jpg")
    expect(viewer).to_have_js_property("inert", True)
    assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == []
    if close_early:
        page.keyboard.press("Escape")
        held.pop().abort()
        expect(cards.first.locator("button")).to_be_focused()
        assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == [live_server["data"]["photos"][-1]]
        return
    page.keyboard.press("5")
    page.keyboard.press("f")
    held.pop().continue_()
    expect(viewer.locator("h2")).to_have_text("robin1.jpg")
    expect(viewer.locator(".lv-controls")).to_be_hidden()
    page.keyboard.press("h")
    expect(viewer.get_by_role("button", name="Exit fullscreen")).to_be_visible()
    expect(photo).to_have_attribute("alt", "robin1.jpg")
    expect(viewer).to_have_js_property("inert", False)
    assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == [second]
    page.keyboard.press("p")
    expect(viewer.locator(".lv-pick")).to_have_attribute("aria-pressed", "true")
    db = live_server["db"]
    assert not db.conn.execute("SELECT id FROM photos WHERE rating=5").fetchall()


def test_viewer_reviews_only_the_photo_on_screen_and_undo_keeps_it_open(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    cards = _open(live_server, page)
    keys = page.keyboard
    targets = []
    page.on("request", lambda req: targets.append(req.post_data_json["selection"])
            if req.url.endswith("/api/library/preview") else None)
    keys.press("ControlOrMeta+a")
    expect(page.locator(".lv-card input:checked")).to_have_count(5)
    cards.first.locator("img").dblclick()
    pick = page.locator("#dialogBody .lv-pick")
    reject = page.locator("#dialogBody .lv-reject")
    expect(pick).to_have_count(1)
    keys.press("5")
    keys.press("ArrowRight")
    keys.press("p")
    expect(pick).to_have_attribute("aria-pressed", "true")
    expect(cards.first.locator("small")).to_contain_text("★ 5")
    assert targets == [[ids[-1]], [ids[-2]]]
    assert [r[0] for r in db.conn.execute("SELECT id FROM photos WHERE rating=5")] == [ids[-1]]
    assert [r[0] for r in db.conn.execute("SELECT id FROM photos WHERE flag='flagged'")] == [ids[-2]]
    # Redo can arrive while undo is still refreshing this viewer.
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        keys.press("ControlOrMeta+z")
    assert not db.conn.execute("SELECT id FROM photos WHERE flag='flagged'").fetchall()
    keys.press("ControlOrMeta+Shift+z")
    held.pop().continue_()
    expect(pick).to_have_attribute("aria-pressed", "true")
    keys.press("x")
    expect(reject).to_have_attribute("aria-pressed", "true")
    expect(pick).to_have_attribute("aria-pressed", "false")
    keys.press("u")
    expect(page.locator("#dialogBody .lv-review [aria-pressed=true]")).to_have_count(0)
    keys.press("Escape")
    expect(cards.nth(1).locator("button")).to_be_focused()


def test_viewer_review_row_writes_like_the_shortcuts_and_follows_undo(live_server, page):
    db = live_server["db"]
    pid = live_server["data"]["photos"][-1]
    cards = _open(live_server, page)
    cards.first.locator("img").dblclick()
    row = page.locator("#dialogBody .lv-review")
    pick = row.get_by_role("button", name="Pick", exact=True)
    reject = row.get_by_role("button", name="Reject", exact=True)
    four = row.get_by_role("button", name="4 stars", exact=True)
    green = row.get_by_role("button", name="Green label", exact=True)
    expect(pick).to_be_enabled()
    expect(pick).to_have_attribute("title", "Pick (P)")
    expect(four).to_have_attribute("title", "4 stars (4)")
    expect(row.locator("[aria-pressed=true]")).to_have_count(0)

    pick.click()
    expect(pick).to_have_attribute("aria-pressed", "true")
    expect(pick).to_have_attribute("title", "Clear flag (U)")
    expect(cards.first.locator("small")).to_contain_text("Pick")
    four.click()
    expect(four).to_have_attribute("aria-pressed", "true")
    expect(row.locator(".lv-stars .lv-on")).to_have_count(4)
    expect(cards.first.locator("small")).to_contain_text("★ 4")
    green.click()
    expect(green).to_have_attribute("aria-pressed", "true")
    expect(cards.first).to_have_attribute("data-color-label", "green")
    photo = db.photos.get(pid)
    assert (photo["flag"], photo["rating"], db.photo_labels.get(pid)) == ("flagged", 4, "green")

    # Each click was its own Undo step, and the row follows history.
    page.keyboard.press("ControlOrMeta+z")
    expect(green).to_have_attribute("aria-pressed", "false")
    expect(four).to_have_attribute("aria-pressed", "true")
    page.keyboard.press("x")
    expect(reject).to_have_attribute("aria-pressed", "true")
    expect(pick).to_have_attribute("aria-pressed", "false")

    # Clicking the current value clears it.
    reject.click()
    expect(reject).to_have_attribute("aria-pressed", "false")
    four.click()
    expect(row.locator("[aria-pressed=true]")).to_have_count(0)
    photo = db.photos.get(pid)
    assert (photo["flag"], photo["rating"], db.photo_labels.get(pid)) == ("none", 0, None)

    facts = page.locator("#dialogBody .lv-facts")
    expect(facts.locator("dt")).to_have_text(["Captured", "Folder", "Tags"])
    expect(facts.locator("dd").first).to_contain_text("2024-06-15 10:01:00")
    expect(facts).not_to_contain_text("T10:01")


def test_edit_photos_while_their_folder_is_copied_for_work_locally(live_server, page):
    db = live_server["db"]
    pid = live_server["data"]["photos"][-1]
    work_locally(db, pid)
    cards = _open(live_server, page)
    card = page.locator(f'.lv-card[data-photo="{pid}"]')
    card.locator("button").focus()
    page.keyboard.press("4")
    expect(card.locator("small", has_text="★ 4")).to_have_count(1)
    card.locator("img").dblclick()
    row = page.locator("#dialogBody .lv-review")
    pick = row.get_by_role("button", name="Pick", exact=True)
    pick.click()
    expect(pick).to_have_attribute("aria-pressed", "true")
    page.keyboard.press("Escape")
    expect(page.locator("#viewDialog")).to_be_hidden()
    photo = db.photos.get(pid)
    assert (photo["rating"], photo["flag"]) == (4, "flagged")

    # Process, Export and capture time use the files, which are still moving.
    if not cards.first.get_by_role("checkbox").is_checked():
        cards.first.get_by_role("checkbox").check()
    reason = "Vireo is copying some of these photos for Work Locally or syncing them back."
    for item, place in (("Export…", "#dialogBody"), ("Adjust capture time…", "#dialogError")):
        page.locator("#actionMenu").click()
        page.get_by_role("menuitem", name=item, exact=True).click()
        expect(page.locator(place)).to_contain_text(reason)
        page.keyboard.press("Escape")


def test_grid_shortcuts_require_a_target_and_respect_fields_and_custom_bindings(live_server, page):
    cards = _open(live_server, page)
    keys = page.keyboard
    plans = []
    page.on("request", lambda req: plans.append(req.post_data_json) if req.url.endswith("/api/library/preview") else None)
    keys.press("5")
    search = page.locator("#findPhotos")
    search.focus()
    keys.type("5px")
    keys.press("ControlOrMeta+a")
    keys.press("ArrowRight")
    expect(search).to_be_focused()
    expect(search).to_have_value("5px")
    search.clear()  # Finish the live search before selecting cards.
    expect(page.locator(".lv-card input:checked")).to_have_count(0)
    cards.first.locator("input").check()
    cards.nth(2).locator("input").check()
    page.evaluate("window._vireoShortcuts = {browse: {flag:'k',rate_2:''}}")
    keys.press("2")
    keys.press("p")
    keys.press("k")
    expect(page.locator(".lv-card small", has_text="Pick")).to_have_count(2)
    assert [plan["action"] for plan in plans] == ["flag"]
    assert len(plans[0]["selection"]) == 2
    page.locator("#actionMenu").click()
    keys.press("3")
    page.get_by_role("menuitem", name="Clear selection").click()
    expect(page.locator(".lv-card input:checked")).to_have_count(0)
    cards.first.locator("button").focus()
    keys.press("3")
    expect(page.locator(".lv-card small", has_text="★ 3")).to_have_count(1)
    assert len(plans) == 2


def test_keep_zoom_switches_directly_between_originals(live_server, page, tmp_path):
    second, first = live_server["data"]["photos"][-2:]
    original = tmp_path / "original.jpg"
    Image.new("RGB", (3200, 2400)).save(original)
    held = []
    page.route("**/api/library/media/*/*/original?v=*", lambda route: held.append(route))
    page.route(f"**/{first}/original?v=*", lambda route: route.fulfill(path=original), times=1)
    cards = _open(live_server, page)
    cards.first.locator("img").dblclick()
    viewer = page.locator("#dialogBody")
    image = viewer.locator(".lv-stage img")
    page.get_by_label("Keep zoom").check()
    page.keyboard.press("z")
    expect(image).to_have_attribute("src", re.compile(rf"/{first}/original\?v="))
    page.mouse.move(400, 275)
    page.mouse.down()
    page.mouse.move(500, 355)
    page.mouse.up()
    expect(image).to_have_attribute("style", re.compile(r"translate\(100px, 80px\)"))
    transform = image.get_attribute("style")
    first_src = image.get_attribute("src")

    with page.expect_request(f"**/{second}/original?v=*"):
        page.keyboard.press("ArrowRight")
    expect(viewer).to_have_js_property("inert", True)
    expect(page.locator(".lv-switching")).to_have_text("Loading robin1.jpg…")
    expect(viewer.locator("h2")).to_have_text("robin2.jpg")
    expect(image).to_have_attribute("style", transform)
    expect(image).to_have_attribute("src", first_src)
    held.pop().fulfill(path=original)
    expect(image).to_have_attribute("src", re.compile(rf"/{second}/original\?v="))
    expect(image).to_have_attribute("style", transform)
    second_src = image.get_attribute("src")

    # Returning to the first photo should carry the new center from the
    # second photo, even though the first original is still in memory.
    page.mouse.move(500, 355)
    page.mouse.down()
    page.mouse.move(450, 320)
    page.mouse.up()
    expect(image).to_have_attribute("style", re.compile(r"translate\(50px, 45px\)"))
    transform = image.get_attribute("style")

    # Any new request would stall here. Record every frame inserted, even
    # one that disappears too quickly for a locator assertion to catch it.
    frames = viewer.evaluate_handle("""body => {
        const shown = [];
        new MutationObserver(() => {
            const img = body.querySelector('.lv-stage img');
            shown.push([img.getAttribute('src'), img.getAttribute('style')]);
        }).observe(body, {childList: true});
        return shown;
    }""")
    for key, src in [("ArrowLeft", first_src), ("ArrowRight", second_src)]:
        page.keyboard.press(key)
        expect(image).to_have_attribute("src", src)
    assert not held
    assert frames.json_value() == [[first_src, transform], [second_src, transform]]

    # A fresh detail response can invalidate the grid's render key.
    db = live_server["db"]
    with db.transaction():
        db.set_photo_edit_recipe(first, {"adjustments": {"exposure": 1}})
    page.route(f"**/{first}/original?v=*", lambda route: route.abort(), times=1)
    with page.expect_request(f"**/{first}/original?v=*"):
        page.keyboard.press("ArrowLeft")
    expect(viewer).to_have_js_property("inert", False)
    expect(viewer.locator("h2")).to_have_text("robin2.jpg")
    expect(viewer).to_contain_text("Original unavailable")


def test_reversing_while_the_next_original_loads_keeps_the_visible_photo(live_server, page, tmp_path):
    second, first = live_server["data"]["photos"][-2:]
    original = tmp_path / "original.jpg"
    Image.new("RGB", (2400, 1600)).save(original)
    held = []
    page.route(f"**/{first}/original?v=*", lambda route: route.fulfill(path=original), times=1)
    page.route(f"**/{second}/original?v=*", lambda route: held.append(route))
    cards = _open(live_server, page)
    cards.first.locator("img").dblclick()
    viewer = page.locator("#dialogBody")
    image = viewer.locator(".lv-stage img")
    page.get_by_label("Keep zoom").check()
    page.keyboard.press("z")
    expect(image).to_have_js_property("naturalWidth", 2400)
    visible = image.element_handle()
    with page.expect_request(f"**/{second}/original?v=*"):
        page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-switching")).to_be_visible()
    page.keyboard.press("ArrowLeft")
    expect(viewer).to_have_js_property("inert", False)
    expect(page.locator(".lv-switching")).to_have_count(0)
    held.pop().fulfill(path=original)
    expect(page.locator("#viewDialog")).to_have_attribute("data-photo-id", str(first))
    assert image.evaluate("(image, previous) => image === previous", visible)


def test_zoom_pan_and_fullscreen(live_server, page, tmp_path):
    original = tmp_path / "original.jpg"
    Image.new("RGB", (3200, 2400)).save(original)
    page.route("**/api/library/media/*/*/original?v=*", lambda route: route.fulfill(path=original))
    cards = _open(live_server, page)
    keys = page.keyboard
    cards.first.locator("button").focus()
    keys.press("f")
    stage = page.locator(".lv-stage")
    expect(stage).to_be_visible()
    expect(page.locator(".lv-controls")).to_be_hidden()
    expect(page.locator(".lv-review")).to_be_hidden()
    expect(page.locator(".lv-photo-title")).to_be_hidden()
    expect(page.locator("#closeViewDialog")).to_be_hidden()
    assert stage.evaluate("s => s.clientWidth === innerWidth && s.clientHeight === innerHeight")
    keys.press("z")
    image = stage.locator("img")
    expect(image).to_have_attribute("src", re.compile(r"/original\?v="))
    expect(stage).to_have_class(re.compile("lv-zoomed"))
    rect = stage.bounding_box()
    assert rect["width"] >= 1030
    x = rect["x"] + rect["width"]/2
    y = rect["y"] + rect["height"]/2
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x + 100, y + 80, steps=4)
    page.mouse.up()
    expect(image).to_have_attribute("style", re.compile(r"translate\(100px, 80px\)"))
    keys.press("0")
    expect(stage).not_to_have_class(re.compile("lv-zoomed"))
    page.mouse.wheel(0, -400)
    expect(stage).to_have_class(re.compile("lv-zoomed"))
    keys.press("h")
    page.get_by_label("Keep zoom").check()
    keys.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    expect(stage).to_have_class(re.compile("lv-zoomed"))
    expect(page.get_by_role("button", name="Exit fullscreen")).to_be_visible()
    keys.press("f")
    expect(page.locator("#viewDialog")).to_be_hidden()
    expect(cards.nth(1).locator("button")).to_be_focused()


def test_stack_selection_and_individual_member_review(live_server, page):
    ids = live_server["data"]["photos"]
    seed_browse_stack(live_server["db"], ids[:3])
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks', 'true')")
    cards = _open(live_server, page, count=3)
    stack = cards.last
    stack.locator("img").click()
    expect(stack.locator("input")).to_be_checked()
    expect(page.locator("#viewDialog")).to_be_hidden()
    expect(page.locator("#selectedCount")).to_have_text("3")
    stack.locator("input").uncheck()
    expect(page.locator("#selectedCount")).to_be_hidden()
    stack.locator("input").check()
    stack.locator("img").dblclick()
    page.get_by_role("button", name=f"#{ids[1]}", exact=True).click()
    expect(page.locator("#dialogBody h2")).to_have_text("hawk2.jpg")
    page.keyboard.press("5")
    expect(page.get_by_role("button", name="5 stars")).to_have_attribute("aria-pressed", "true")
    assert [r[0] for r in live_server["db"].conn.execute("SELECT id FROM photos WHERE rating=5")] == [ids[1]]
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")


@pytest.mark.parametrize("cancel", ["escape", "button"])
def test_cancel_select_all_ignores_late_response(live_server, page, cancel):
    cards = _open(live_server, page)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_have_text("Selecting…")
    if cancel == "button":
        page.get_by_role("button", name="Clear selection", exact=True).click()
    else:
        page.keyboard.press("Escape")
    expect(page.locator("#selectedCount")).to_be_hidden()
    cards.first.locator("input").check()
    with page.expect_response("**/api/library/resolve"):
        held.pop().continue_()
    page.keyboard.press("p")
    expect(cards.first.locator("small")).to_contain_text("Pick")
    expect(page.locator(".lv-card input:checked")).to_have_count(1)
    expect(page.locator(".lv-card small", has_text="Pick")).to_have_count(1)


def test_review_reconciles_filtered_selection_and_undo_restores_last_photo(live_server, page):
    cards = _open(live_server, page)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    cards.first.locator("input").check()
    # Clear rating defaults to Shift+0; plain 0 fits the viewer to the window.
    page.keyboard.press("Shift+Digit0")
    expect(page.locator("#viewResults")).to_contain_text("No matching photos")
    expect(page.locator("#selectedCount")).to_be_hidden()
    page.keyboard.press("ControlOrMeta+z")
    expect(cards).to_have_count(1)
    expect(cards.first.locator("small")).to_contain_text("★ 4")


def test_queued_review_edits_reconcile_rating_sorted_grid(live_server, page):
    cards = _open(live_server, page)
    page.locator("#viewSort").select_option("rating")
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
    expect(cards).to_have_count(5)
    photo = cards.first.get_attribute("data-photo")
    label = page.locator(f'.lv-card[data-photo="{photo}"] small')
    held = []
    page.route("**/api/batch/rating", lambda route: held.append(route))
    cards.first.locator("button").focus()
    with page.expect_request("**/api/batch/rating"):
        page.keyboard.press("1")
    # The second edit is queued behind the first, so the first edit's reload
    # starts before the second write and must not leave the grid stale.
    page.keyboard.press("2")
    with page.expect_request("**/api/batch/rating"):
        held.pop().continue_()
    expect(label).to_contain_text("★ 1")
    held.pop().continue_()
    expect(label).to_contain_text("★ 2")
    assert live_server["db"].conn.execute(
        "SELECT rating FROM photos WHERE id=?", (int(photo),)).fetchone()[0] == 2


def test_thumbnail_size_changes_columns_without_losing_checks(live_server, page):
    cards = _open(live_server, page)
    cards.first.locator("input").check()
    size = page.get_by_role("slider", name="Thumbnail size")
    initial = cards.first.bounding_box()["width"]
    size.press("End")
    expect(size).to_have_value("400")
    assert cards.first.bounding_box()["width"] > initial
    expect(cards.first.locator("input")).to_be_checked()
    page.reload()
    expect(size).to_have_value("400")
    page.locator("#viewSort").select_option("name_desc")
    expect(cards.first.locator("strong")).to_have_text("robin2.jpg")


def test_review_shortcut_stops_on_mismatched_targets(live_server, page):
    cards = _open(live_server, page)
    writes = []
    page.on("request", lambda req: writes.append(req.url) if "/api/batch/" in req.url else None)
    page.route("**/api/library/preview", lambda route: route.fulfill(json={"token": "stale", "count": 5}))
    cards.first.locator("img").dblclick()
    expect(page.locator("#dialogBody h2")).to_have_text("robin2.jpg")
    page.keyboard.press("5")
    expect(page.locator("#dialogError")).to_contain_text("Selection changed")
    assert not writes
    expect(page.locator("#dialogBody .lv-review [aria-pressed=true]")).to_have_count(0)


def test_fullscreen_without_native_support_keeps_controls_and_keyboard(live_server, page):
    page.add_init_script("Object.defineProperty(document, 'fullscreenEnabled', {value:false})")
    cards = _open(live_server, page)
    cards.first.locator("button").press("f")
    photo = page.locator(".lv-stage img")
    expect(photo).to_be_visible()
    expect(page.locator(".lv-controls")).to_be_hidden()
    page.keyboard.press("ArrowRight")
    expect(photo).to_have_attribute("alt", "robin1.jpg")
    expect(page.locator(".lv-controls")).to_be_hidden()
    page.keyboard.press("Escape")
    expect(cards.nth(1).locator("button")).to_be_focused()

    page.keyboard.press("Enter")
    expand = page.get_by_role("button", name="Fullscreen", exact=True)
    expand.click()
    expect(page.locator(".lv-photo-title")).to_be_hidden()
    page.keyboard.press("h")
    expect(page.get_by_role("button", name="Exit fullscreen")).to_be_visible()
    page.keyboard.press("Escape")
    expect(expand).to_be_visible()
    page.keyboard.press("f")
    expect(page.locator(".lv-controls")).to_be_hidden()
    page.keyboard.press("g")
    expect(cards.nth(1).locator("button")).to_be_focused()


def test_fullscreen_edges_cursor_and_custom_controls_shortcut(live_server, page):
    cards = _open(live_server, page)
    page.evaluate("window._vireoShortcuts = {browse: {toggle_ui:'k'}}")
    cards.first.locator("button").press("Enter")
    page.get_by_role("button", name="Fullscreen", exact=True).click()
    stage = page.locator(".lv-stage")
    controls = page.locator(".lv-controls")
    expect(controls).to_be_hidden()
    page.mouse.move(400, 350)
    expect(stage).to_have_css("cursor", "none")
    bounds = stage.bounding_box()
    page.mouse.move(400, 1)
    expect(controls).to_be_visible()
    expect(stage).not_to_have_css("cursor", "none")
    assert stage.bounding_box() == bounds
    page.mouse.move(400, 350)
    expect(controls).to_be_hidden()
    page.keyboard.press("h")
    expect(controls).to_be_hidden()
    page.keyboard.press("k")
    expect(controls).to_be_visible()
    page.keyboard.press("k")
    expect(controls).to_be_hidden()
    page.mouse.move(400, bounds["height"] - 1)
    page.get_by_role("button", name="Exit fullscreen").click()
    expect(page.get_by_role("button", name="Fullscreen", exact=True)).to_be_visible()


def test_browser_exits_fullscreen_back_to_the_grid(live_server, page):
    cards = _open(live_server, page)
    cards.first.locator("button").press("f")
    page.wait_for_function("document.fullscreenElement?.id === 'viewSurface'")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-stage img")).to_have_attribute("alt", "robin1.jpg")
    page.evaluate("document.exitFullscreen()")
    expect(cards.nth(1).locator("button")).to_be_focused()
    page.keyboard.press("Enter")
    expect(page.locator(".lv-controls")).to_be_visible()
