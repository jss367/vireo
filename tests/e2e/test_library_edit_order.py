"""Which photo owns a command when the user moves faster than the server?"""

import re

import pytest
from playwright.sync_api import expect

from e2e.library_filters import add_filter
from e2e.library_requests import card_id, fail_once, hold, idle, settle, targets
from e2e.test_library_filter_transitions import _collection, _link
from e2e.test_library_recovery import _home
from e2e.test_library_scroll import large_library as large_library

READ = "**/api/library/resolve"


def test_live_marks_leave_the_thumbnail_in_place(live_server, page):
    card = _home(live_server, page).first
    card.locator("img").click()
    image = card.locator("img").element_handle()
    original = card.locator("button").evaluate("n => getComputedStyle(n).borderBottomWidth")
    page.keyboard.press("6")
    expect(card).to_have_attribute("data-color-label", "red")
    expect(card.locator("small")).to_contain_text("red label")
    assert card.locator("button").evaluate("n => getComputedStyle(n).borderBottomWidth") != original
    page.keyboard.press("6")
    expect(card).not_to_have_attribute("data-color-label", "red")
    expect(card.locator("small")).not_to_contain_text("red label")
    assert card.locator("button").evaluate("n => getComputedStyle(n).borderBottomWidth") == original
    page.keyboard.press("x")
    expect(card.locator("small")).to_contain_text("Rejected")
    assert image.evaluate("el=>el.isConnected")


@pytest.mark.parametrize("key,button", [("x", ".lv-reject"), ("5", ".lv-stars button:last-child"),
                                        ("6", ".lv-labels [data-color-label=red]")])
def test_old_detail_cannot_revert_a_newer_mark(live_server, page, key, button):
    card = _home(live_server, page).first
    with hold(page, READ, "photo_id") as pending:
        card.locator("img").dblclick()
    old = pending[0].fetch()
    mark = page.locator("#dialogBody " + button)
    expect(mark).to_be_enabled()
    page.keyboard.press(key)
    expect(mark).to_have_attribute("aria-pressed", "true")
    pending[0].fulfill(response=old)
    expect(page.locator("#dialogBody").get_by_role("button", name="Edit photo")).to_be_visible()
    expect(mark).to_have_attribute("aria-pressed", "true")


@pytest.mark.parametrize("field,key,text", [("rating", "5", "★ 5"), ("color_label", "6", "red label")])
def test_write_commits_to_original_photo_across_navigation(live_server, page, field, key, text):
    cards = _home(live_server, page)
    cards.first.locator("img").dblclick()
    expect(page.locator("#dialogBody h2")).to_have_text("robin2.jpg")
    with hold(page, "**/api/batch/" + field) as pending:
        page.keyboard.press(key)
    page.keyboard.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    # Return while the original write is outstanding. Its fresh details still have the old mark.
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#dialogBody h2")).to_have_text("robin2.jpg")
    pending[0].continue_()
    expect(cards.first.locator("small")).to_contain_text(text)
    expect(cards.nth(1).locator("small")).not_to_contain_text(text)
    expect(page.locator(".lv-review [aria-pressed=true]")).to_have_count(1)
    page.keyboard.press("g")
    page.reload()
    expect(cards.first.locator("small")).to_contain_text(text)


@pytest.mark.parametrize("field,keys,button", [
    ("color_label", "69", ".lv-labels [data-color-label=red]"),
    ("rating", "35", ".lv-stars button:nth-child(3)"),
    ("flag", "px", ".lv-pick"),
])
def test_failed_second_write_keeps_confirmed_mark(live_server, page, field, keys, button):
    cards = _home(live_server, page)
    cards.first.locator("img").dblclick()
    expect(page.locator("#dialogBody .lv-pick")).to_be_enabled()
    url = "**/api/batch/" + field
    with hold(page, url) as first:
        page.keyboard.press(keys[0])
    page.route(url, lambda r: r.fulfill(status=503, json={"error": "Write refused"}), times=1)
    page.keyboard.press(keys[1])
    first[0].continue_()
    expect(page.locator("#dialogError")).to_contain_text("Write refused")
    expect(page.locator("#dialogBody " + button)).to_have_attribute("aria-pressed", "true")
    page.reload()
    cards.first.locator("img").dblclick()
    expect(page.locator("#dialogBody " + button)).to_have_attribute("aria-pressed", "true")


@pytest.mark.parametrize("late", [False, True])
def test_photo_link_reveals_saved_color_and_correct_page(live_server, page, large_library, late):
    pid = live_server["data"]["photos"][0] if late else large_library[-1]
    url = live_server["url"]
    assert page.request.post(f"{url}/api/photos/{pid}/color_label", data={"color": "purple"}).ok
    page.goto(url + f"/library?photo_id={pid}")
    expect(page.locator(".lv-labels [data-color-label=purple]")).to_have_attribute("aria-pressed", "true")
    page.keyboard.press("g")
    card = page.locator(f'.lv-card[data-photo="{pid}"]')
    expect(card).to_have_attribute("data-page", "3" if late else "1")
    expect(card).to_have_attribute("data-color-label", "purple")
    expect(card.locator("button")).to_be_focused()


def test_right_click_takes_ownership_during_metadata_retry(live_server, page):
    cards = _home(live_server, page)
    url = "**/api/library/inspector"
    # The view summary posts to the same URL; fail only the selection's request.
    fail_once(page, url, "selection", lambda r: r.fulfill(status=503, json={"error": "Busy"}))
    cards.first.locator("img").click()
    expect(page.get_by_role("button", name="Refresh metadata")).to_be_visible()
    with hold(page, url, "selection") as retry:
        page.get_by_role("button", name="Refresh metadata").click()
    cards.nth(1).locator("img").click(button="right")
    expect(page.locator("#inspectorBody")).to_contain_text("robin1.jpg")
    retry[0].continue_()
    settle(page)
    expect(page.locator("#inspectorBody")).not_to_contain_text("robin2.jpg")
    page.get_by_role("menuitem", name="Edit photo", exact=True).click()
    expect(page.locator("#editorNavPos")).to_have_text("2 / 5")


def test_inspector_retry_without_reselecting(live_server, page):
    cards = _home(live_server, page)
    fail_once(page, "**/api/library/inspector", "selection", lambda r: r.abort())
    cards.first.locator("img").click()
    page.get_by_role("button", name="Refresh metadata").click()
    expect(page.locator("#inspectorBody")).to_contain_text("robin2.jpg")
    assert targets(page) == [card_id(cards.first)]


def test_menu_viewer_and_keyboard_share_one_rating(live_server, page):
    card = _home(live_server, page).first
    card.locator("img").click(button="right")
    page.locator(".vireo-ctx-menu .vireo-ctx-chip", has_text="3").first.click()
    expect(card.locator("small")).to_contain_text("★ 3")
    card.locator("img").dblclick()
    stars = page.locator(".lv-stars button")
    expect(stars.nth(2)).to_have_attribute("aria-pressed", "true")
    stars.nth(3).click()
    expect(card.locator("small")).to_contain_text("★ 4")
    page.keyboard.press("5")
    expect(stars.nth(4)).to_have_attribute("aria-pressed", "true")
    assert live_server["db"].photos.get(card_id(card))["rating"] == 5


def test_copy_path_handles_missing_path(live_server, page):
    card = _home(live_server, page).first
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))
    page.route(f"**/api/photos/{card_id(card)}", lambda r: r.fulfill(json={}))
    card.locator("img").click(button="right")
    page.get_by_role("menuitem", name="Copy path", exact=True).click()
    expect(page.locator("#toastContainer")).to_contain_text("Could not copy")
    assert not errors


def _copy(page, card):
    card.locator("img").click(button="right")
    page.get_by_role("menuitem", name="Copy edit settings", exact=True).click()


@pytest.mark.parametrize("second_tab", [False, True])
def test_newest_copy_wins_even_if_first_finishes_last(live_server, page, second_tab):
    cards = _home(live_server, page)
    other = page.context.new_page() if second_tab else page
    try:
        if second_tab:
            other.goto(live_server["url"] + "/library")
        for i in range(2):
            pid = card_id(cards.nth(i))
            assert page.request.put(live_server["url"] + f"/api/photos/{pid}/edit-recipe",
                                    data={"recipe": {"adjustments": {"exposure": i + 1}}}).ok
        url = f"**/api/photos/{card_id(cards.first)}/edit-recipe"
        with hold(page, url) as old:
            _copy(page, cards.first)
        _copy(other, other.locator(".lv-card").nth(1))
        expect(other.locator("#toastContainer")).to_contain_text("Copied saved edits from robin1.jpg")
        with page.expect_response(url):
            old[0].continue_()
        settle(page)
        for tab in (page, other):
            assert tab.evaluate("vireoEditNav.getCopiedRecipe().recipe.adjustments.exposure") == 2
    finally:
        if second_tab:
            other.close()


def test_viewer_modifier_binding_and_return_keep_batch(live_server, page):
    cards = _home(live_server, page)
    for i in range(2):
        cards.nth(i).locator("input").check()
    selected = targets(page)
    page.evaluate("window._vireoShortcuts.browse.flag='ctrl+p'")
    cards.first.locator("button").press("Enter")
    expect(page.locator("#dialogBody .lv-pick")).to_be_enabled()
    with page.expect_response("**/api/batch/flag"):
        page.keyboard.press("Control+p")
    expect(page.locator("#dialogBody .lv-pick")).to_have_attribute("aria-pressed", "true")
    page.keyboard.press("f")
    expect(page.locator("#viewDialog")).to_have_class(re.compile("lv-fullscreen"))
    page.keyboard.press("Escape")
    page.keyboard.press("g")
    expect(page.locator("#viewDialog")).to_be_hidden()
    assert targets(page) == selected


def test_reopen_ignores_old_details(live_server, page):
    cards = _home(live_server, page)
    with hold(page, READ, "photo_id") as pending:
        cards.first.locator("img").dblclick()
    page.keyboard.press("Escape")
    cards.nth(1).locator("img").dblclick()
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    pending[0].continue_()
    settle(page)
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    assert targets(page) == [card_id(cards.nth(1))]


@pytest.mark.parametrize("mode", ["collection", "rating", "pending"])
def test_toolbar_undo_supersedes_edit_refresh(live_server, page, mode):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    if mode == "collection":
        collection = _collection(live_server, ids[1:3])
        cards = _link(live_server, page, f"collection_id={collection}")
        expect(cards).to_have_count(2)
        add_filter(page, "Unflagged")
        idle(page)
        cards.first.locator("button").press("x")
        expect(cards).to_have_count(1)
        page.locator("#historyUndoBtn").click()
        expect(cards).to_have_count(2)
        assert {card_id(card) for card in cards.all()} == set(ids[1:3])
        expect(page.locator(".vf-chips")).to_contain_text("Unflagged")
        return
    cards = _home(live_server, page)
    page.locator("#viewSort").select_option("rating")
    expect(cards.first).to_contain_text("hawk1.jpg")
    last = card_id(cards.last)
    with hold(page, READ, "page") as pending:
        cards.last.locator("button").press("5")
    snapshot = pending[0].fetch()
    assert db.photos.get(last)["rating"] == 5
    if mode == "rating":
        pending[0].fulfill(response=snapshot)
        idle(page)
        assert card_id(cards.first) == last
    with page.expect_response("**/api/undo") as undone:
        page.locator("#historyUndoBtn").click()
    assert undone.value.ok
    if mode == "pending":
        pending[0].fulfill(response=snapshot)
    idle(page)
    expect(cards.first).to_contain_text("hawk1.jpg")
    assert card_id(cards.last) == last
    assert not db.photos.get(last)["rating"]
