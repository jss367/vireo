"""The inspector and menus must agree with the current checked photos."""

import pytest
from playwright.sync_api import expect
from services import keyword_tagging

from e2e.in_page_dialogs import accept_dialog
from e2e.library_requests import card_id, hold, idle, settle, targets
from e2e.test_library_recovery import _home

INSPECTOR = "#libraryInspector"


def test_same_name_suggestions_require_an_explicit_choice(live_server, page):
    db = live_server["db"]
    with db.transaction():
        for label, pid in zip(("Flight", "Feeding"), live_server["data"]["photos"][:2], strict=True):
            parent = db.keywords.add(label)
            tag_id = db.keywords.add("Hovering", parent_id=parent)
            keyword_tagging.tag_photo(db, pid, tag_id)
    cards = _home(live_server, page)
    cards.first.locator("img").click()
    tag = page.locator(INSPECTOR).get_by_placeholder("Add keyword")
    tag.fill("Hovering")
    tag.press("Enter")
    expect(page.locator(INSPECTOR)).to_contain_text("Several tags have this name")
    page.locator(".li-choices button").filter(has_text="Feeding").click()
    with page.expect_response("**/api/batch/keyword") as saved:
        tag.press("Enter")
    assert saved.value.ok
    assert saved.value.request.post_data_json["keyword_id"] == tag_id


@pytest.mark.parametrize("shrink", [True, False])
def test_keyword_suggestion_uses_exact_remaining_range(live_server, page, shrink):
    cards = _home(live_server, page)
    cards.first.locator("img").click()
    cards.nth(2).locator("img").click(modifiers=["Shift"])
    ids = [card_id(cards.nth(i)) for i in range(3)]
    assert set(targets(page)) == set(ids)
    if shrink:
        for i in (2, 1):
            cards.nth(i).locator("img").click(modifiers=["ControlOrMeta"])
            ids.pop()
            assert set(targets(page)) == set(ids)
        expect(page.locator(".li-photo")).to_contain_text("robin2.jpg")
    page.locator("#toggleInspector").click()
    expect(cards.locator("input:checked")).to_have_count(len(ids))
    page.locator("#toggleInspector").click()
    tag = page.locator(INSPECTOR).get_by_placeholder("Add keyword")
    tag.fill("Red-tail")
    option = page.locator(".li-choices button").filter(has_text="Red-tailed Hawk")
    expect(option).to_be_visible()
    tag.press("ArrowDown")
    expect(option).to_be_focused()
    page.keyboard.press("Enter")
    expect(tag).to_have_value("Red-tailed Hawk")
    with page.expect_response("**/api/batch/keyword") as saved:
        tag.press("Enter")
    assert set(saved.value.request.post_data_json["photo_ids"]) == set(ids)
    assert saved.value.request.post_data_json["keyword_id"]
    expect(cards.first).to_contain_text("Red-tailed Hawk")
    remove = page.locator(INSPECTOR).get_by_role("button", name="Remove Red-tailed Hawk")
    remove.press("Enter")
    with page.expect_response("**/api/batch/keyword-remove") as cleared:
        accept_dialog(page)
    assert set(cleared.value.request.post_data_json["photo_ids"]) == set(ids)
    expect(cards.first).not_to_contain_text("Red-tailed Hawk")
    expect(remove).to_have_count(0)
    assert set(targets(page)) == set(ids)


def test_accept_group_still_allows_removing_another_shared_keyword(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"][1:3]
    with db.transaction():
        common = db.keywords.add("Perched")
        for pid in ids:
            keyword_tagging.tag_photo(db, pid, common)
    cards = _home(live_server, page)
    for i in (2, 3):
        cards.nth(i).locator("input").check()
    cards.nth(2).click(button="right")
    page.get_by_role("menuitem", name="Review predictions…").click()
    dialog = page.locator("#viewDialog")
    dialog.get_by_role("button", name="Accept on all 2").click()
    expect(dialog).to_contain_text("No pending predictions")
    # The inspector can still show the species before closing the dialog
    # starts the grid refresh. Check the selection after it is revalidated.
    with hold(page, "**/api/library/resolve", "retain") as pending:
        page.locator("#closeViewDialog").click()
    assert targets(page) == []
    pending[0].continue_()
    idle(page)
    expect(page.locator(INSPECTOR)).to_contain_text("Red-tailed Hawk")
    assert set(targets(page)) == set(ids)
    page.get_by_role("button", name="Remove Perched").click()
    with page.expect_response("**/api/batch/keyword-remove") as saved:
        accept_dialog(page)
    assert set(saved.value.request.post_data_json["photo_ids"]) == set(ids)
    expect(page.locator(INSPECTOR)).not_to_contain_text("Perched")
    assert set(targets(page)) == set(ids)


def test_late_wildlife_write_preserves_new_inspector(live_server, page):
    cards = _home(live_server, page)
    for card in (cards.first, cards.last):
        card.locator("input").check()
    ids = targets(page)
    inspector = page.locator(INSPECTOR)
    expect(inspector).to_contain_text("Red-tailed Hawk")
    expect(inspector.get_by_role("button", name="Add to 1")).to_be_visible()
    skip = inspector.get_by_role("checkbox", name="No wildlife")
    with hold(page, "**/api/batch/wildlife-excluded") as pending:
        skip.click()
    cards.nth(2).locator("img").click()
    expect(inspector).to_contain_text("hawk3.jpg")
    with page.expect_response("**/api/batch/wildlife-excluded"):
        pending[0].continue_()
    settle(page)
    idle(page)
    expect(skip).not_to_be_checked()
    assert targets(page) == [card_id(cards.nth(2))]
    assert live_server["db"].photo_review.wildlife_excluded_states(ids) == dict.fromkeys(ids, 1)
    cards.first.locator("img").click()
    expect(skip).to_be_checked()


def test_actions_scroll_to_last_command_and_return_focus(live_server, page):
    page.set_viewport_size({"width": 1150, "height": 390})
    cards = _home(live_server, page)
    cards.last.locator("input").check()
    menu = page.locator("#actionItems")
    trigger = page.locator("#actionMenu")
    trigger.press("Enter")
    page.keyboard.press("End")
    last = menu.get_by_role("menuitem").last
    expect(last).to_be_focused()
    expect(last).to_be_in_viewport(ratio=1)
    assert menu.evaluate("el=>el.scrollTop > 0")
    page.keyboard.press("Escape")
    expect(trigger).to_be_focused()
    assert targets(page) == [card_id(cards.last)]


def test_actions_open_inside_the_window_when_their_button_has_scrolled_away(live_server, page):
    page.set_viewport_size({"width": 1150, "height": 390})
    cards = _home(live_server, page)
    cards.last.scroll_into_view_if_needed()
    trigger = page.locator("#actionMenu")
    expect(trigger).not_to_be_in_viewport()
    trigger.evaluate("el=>el.click()")
    menu = page.locator("#actionItems")
    expect(menu).to_be_in_viewport(ratio=1)
    expect(menu.get_by_role("menuitem").first).to_be_in_viewport(ratio=1)
