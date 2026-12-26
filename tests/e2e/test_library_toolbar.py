"""The toolbar above the Library grid: one Filters panel, an Actions menu, a steady height."""

import pytest
from playwright.sync_api import expect
from services import photo_ingest


def _open(live_server, page, path="/library"):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + path)
    return page.locator(".lv-card")


def _add_photos(live_server, count):
    db = live_server["db"]
    with db.transaction():
        for i in range(count):
            photo_ingest.add_photo(
                db, folder_id=live_server["data"]["folders"][0], filename=f"item{i}.jpg",
                extension=".jpg", file_size=1, file_mtime=1, timestamp="2024-01-01T00:00:00",
            )


def _batch_writes(page):
    writes = []
    page.on("request", lambda req: writes.append(req.url) if "/api/batch/" in req.url else None)
    return writes


def test_filters_panel_holds_every_preset_and_each_shows_as_a_removable_chip(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    expect(page.locator("#viewFilter")).to_have_count(0)
    page.locator(".vf-filters-btn").click()
    quick = page.locator("#vireoFilterPopover .vf-quick")
    for name in (
        "Unrated", "Picked", "Unflagged", "Rejected", "Exclude rejected", "With GPS", "Missing GPS",
        "With a place tag", "Missing place tag", "Missing species", "Exported", "Not yet exported",
        "Edited", "Not yet edited",
    ):
        expect(quick.get_by_role("button", name=name, exact=True)).to_be_visible()

    unrated = quick.get_by_role("button", name="Unrated", exact=True)
    unrated.click()
    expect(unrated).to_have_attribute("aria-pressed", "true")
    expect(cards).to_have_count(4)
    # A photo cannot both have and lack a place tag, so the second choice replaces the first.
    quick.get_by_role("button", name="With a place tag", exact=True).click()
    expect(cards).to_have_count(0)
    quick.get_by_role("button", name="Missing place tag", exact=True).click()
    expect(cards).to_have_count(4)
    page.locator(".vf-done").click()

    chips = page.locator(".vf-chips")
    expect(chips.locator(".vf-chip")).to_have_count(2)
    expect(chips).to_contain_text("Unrated")
    expect(chips).to_contain_text("Missing place tag")
    page.get_by_role("button", name="Remove Unrated", exact=True).click()
    expect(cards).to_have_count(5)
    page.get_by_role("button", name="Remove Missing place tag", exact=True).click()
    expect(chips.locator(".vf-chip")).to_have_count(0)
    expect(cards).to_have_count(5)


@pytest.mark.parametrize(("rule", "label", "count"), [
    ({"field": "rating", "op": ">=", "value": 4}, "Four stars and up", 1),
    ({"field": "has_species", "op": "is", "value": False}, "Missing species", 3),
])
def test_view_saved_with_a_dropdown_preset_still_loads_with_its_chip(live_server, page, rule, label, count):
    url = live_server["url"]
    catalog = page.request.get(url + "/api/library/views").json()["catalog"]
    saved = page.request.post(url + "/api/library/views", data={
        "action": "create", "catalog": catalog, "name": "Older view",
        "view": {"version": 1, "source": {"kind": "library"}, "rules": [rule]},
    }).json()
    cards = _open(live_server, page, f"/library?view={saved['id']}&catalog={catalog}")
    expect(cards).to_have_count(count)
    chip = page.locator("#filterChips button", has_text=label)
    expect(chip).to_be_visible()
    chip.click()
    expect(cards).to_have_count(5)


def test_actions_menu_names_its_targets_and_works_from_the_keyboard(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    button = page.locator("#actionMenu")
    menu = page.locator("#actionItems")
    button.press("Enter")
    expect(menu).to_have_attribute("role", "menu")
    expect(button).to_have_attribute("aria-expanded", "true")
    expect(menu.locator("> *").first).to_have_text("All 5 photos in view")
    box, under = button.bounding_box(), menu.bounding_box()
    assert under["y"] >= box["y"] + box["height"]
    assert under["x"] < box["x"] + box["width"] and under["x"] + under["width"] > box["x"]

    def row(name):
        return menu.locator(f'[role=group][aria-label="{name}"] [role=menuitem]')

    expect(row("Rating").first).to_be_focused()
    page.keyboard.press("ArrowDown")
    expect(row("Color").first).to_be_focused()
    page.keyboard.press("ArrowDown")
    expect(row("Flag").first).to_be_focused()
    page.keyboard.press("ArrowRight")
    expect(row("Flag").nth(1)).to_be_focused()
    page.keyboard.press("ArrowDown")
    expect(menu.get_by_role("menuitem", name="Export…", exact=True)).to_be_focused()
    page.keyboard.press("ArrowUp")
    expect(row("Flag").first).to_be_focused()
    page.keyboard.press("Escape")
    expect(menu).to_have_count(0)
    expect(button).to_be_focused()
    expect(button).to_have_attribute("aria-expanded", "false")

    # With a few photos checked, a choice in the menu changes them at once.
    cards.first.locator("input").check()
    button.press("Enter")
    expect(menu.locator("> *").first).to_have_text("1 selected photo")
    page.keyboard.press("ArrowDown")
    page.keyboard.press("ArrowDown")
    expect(menu.get_by_role("menuitem", name="Set flag to Pick", exact=True)).to_be_focused()
    page.keyboard.press("Enter")
    expect(cards.first.locator("small")).to_contain_text("Pick")
    expect(page.locator("#viewDialog")).to_be_hidden()
    expect(page.locator("#selectedCount")).to_have_text("1")


def test_unrated_narrows_an_advanced_expression_instead_of_joining_it(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    picked = {"mode": "any", "rules": [{"field": "flag", "op": "is", "value": "flagged"}]}
    page.evaluate("rules => VireoFilter.loadExpression(rules)", picked)
    page.locator(".vf-filters-btn").click()
    unrated = page.locator("#vireoFilterPopover .vf-unrated")
    unrated.click()
    expect(unrated).to_have_attribute("aria-pressed", "true")
    root = page.evaluate("VireoFilter.getRules()")
    assert root["mode"] == "all"
    assert {"field": "rating", "op": "is", "value": 0} in root["rules"]
    assert picked in root["rules"]


def test_menu_color_on_one_photo_with_that_color_keeps_it(live_server, page):
    url = live_server["url"]
    photo_id = live_server["data"]["photos"][0]
    assert page.request.post(f"{url}/api/photos/{photo_id}/color_label", data={"color": "red"}).ok
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    card = page.locator(f'.lv-card[data-photo="{photo_id}"]')
    expect(card).to_have_attribute("data-color-label", "red")
    card.locator("input").check()
    expect(page.locator("#selectedCount")).to_have_text("1")
    page.locator("#actionMenu").click()
    with page.expect_response("**/api/batch/color_label"):
        page.get_by_role("menuitem", name="Set color label to red", exact=True).click()
    expect(card).to_have_attribute("data-color-label", "red")
    colors = live_server["db"].conn.execute(
        "SELECT color FROM photo_color_labels WHERE photo_id=?", (photo_id,)).fetchall()
    assert [c[0] for c in colors] == ["red"]


def test_menu_edit_on_the_whole_view_or_a_large_selection_confirms_its_count(live_server, page):
    _add_photos(live_server, 120)
    cards = _open(live_server, page)
    expect(cards).to_have_count(80)
    writes = _batch_writes(page)
    heading = page.locator("#actionItems > *").first
    body = page.locator("#dialogBody")

    page.locator("#actionMenu").click()
    expect(heading).to_have_text("All 125 photos in view")
    page.get_by_role("menuitem", name="Set flag to Pick", exact=True).click()
    expect(body).to_contain_text("125 photos")
    expect(body.get_by_role("button", name="Set flag to Pick on 125 photos")).to_be_visible()
    page.keyboard.press("Escape")
    expect(body).to_be_hidden()
    assert not writes

    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_have_text("125")
    page.locator("#actionMenu").click()
    expect(heading).to_have_text("125 selected photos")
    page.get_by_role("menuitem", name="Set rating to 2 ★", exact=True).click()
    assert not writes
    with page.expect_response("**/api/batch/rating"):
        body.get_by_role("button", name="Set rating to 2 ★ on 125 photos").click()
    expect(page.locator("#selectedCount")).to_be_hidden()
    db = live_server["db"]
    assert db.conn.execute("SELECT COUNT(*) FROM photos WHERE rating=2").fetchone()[0] == 125
    assert not db.conn.execute("SELECT id FROM photos WHERE flag='flagged'").fetchall()


@pytest.mark.parametrize("width", [1440, 1100])
@pytest.mark.parametrize("inspector", [True, False])
def test_toolbar_keeps_its_height_when_the_selection_changes(live_server, page, width, inspector):
    page.set_viewport_size({"width": width, "height": 800})
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    pane = page.locator("#libraryInspector")
    if inspector and not pane.is_visible():
        page.locator("#toggleInspector").click()
    elif not inspector and pane.is_visible():
        pane.get_by_role("button", name="Close inspector").click()
    expect(pane).to_be_visible(visible=inspector)

    def layout():
        return page.evaluate("""() => {
            const bar = document.querySelector('.lv-search').getBoundingClientRect();
            const grid = document.querySelector('#viewResults').getBoundingClientRect();
            return [bar.top, bar.height, grid.top];
        }""")

    empty = layout()
    cards.first.locator("input").check()
    expect(page.locator("#selectedCount")).to_have_text("1")
    assert layout() == empty
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_have_text("5")
    assert layout() == empty
    page.keyboard.press("Escape")
    expect(page.locator("#selectedCount")).to_be_hidden()
    assert layout() == empty


def test_refresh_shows_a_rating_changed_outside_this_window(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    refresh = page.locator("#refreshView")
    expect(refresh).to_have_text("Refresh")
    photo = live_server["data"]["photos"][1]
    db = live_server["db"]
    with db.transaction():
        db.photo_review.set_rating(photo, 5)
    marks = page.locator(f'.lv-card[data-photo="{photo}"] small')
    expect(marks).not_to_contain_text("★ 5")
    refresh.click()
    expect(marks).to_contain_text("★ 5")
    page.get_by_test_id("nav-highlights").click()
    expect(refresh).to_have_text("Refresh")
