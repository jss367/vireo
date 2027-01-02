"""The toolbar above the Library grid: one Filters panel, an Actions menu, a steady height."""

import pytest
from playwright.sync_api import expect
from services import photo_ingest
from services.photo_review import PhotoReviewService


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


def test_library_distinguishes_suggestions_and_confirms_a_reject_in_place(live_server, page):
    review = PhotoReviewService(live_server["db"])
    first, second = live_server["data"]["photos"][:2]
    review.set_flag(first, "rejected", source="Assistant", reason="Soft focus")
    review.set_flag(second, "rejected")
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    page.get_by_role("slider", name="Thumbnail size").press("Home")
    page.evaluate("window.setTheme('vireo-gold')")
    page.locator('.vf-shortcuts [data-value="rejected"]').click()
    expect(cards).to_have_count(2)
    suggested = cards.filter(has_text="hawk1.jpg")
    confirmed = cards.filter(has_text="hawk2.jpg")
    badge = suggested.locator(".lv-card-flag")
    expect(badge).to_contain_text("Suggested reject")
    expect(badge).to_have_css("border-style", "dashed")
    expect(confirmed.locator(".lv-card-flag")).to_contain_text("Rejected")
    expect(confirmed.locator(".lv-card-flag")).to_have_css("background-color", "rgb(192, 57, 43)")
    assert badge.evaluate("el => el.scrollWidth <= el.clientWidth")

    page.locator(".vf-filters-btn").click()
    panel = page.locator("#vireoFilterPopover")
    panel.get_by_role("button", name="Suggested rejects", exact=True).click()
    expect(cards).to_have_count(1)
    expect(suggested).to_be_visible()
    panel.get_by_role("button", name="Suggested rejects", exact=True).click()
    panel.get_by_role("button", name="Confirmed rejects", exact=True).click()
    expect(cards).to_have_count(1)
    expect(confirmed).to_be_visible()
    panel.get_by_role("button", name="Exclude rejected", exact=True).click()
    expect(cards).to_have_count(3)
    panel.get_by_role("button", name="All rejects", exact=True).click()
    page.locator(".vf-done").click()
    expect(cards).to_have_count(2)

    suggested.locator("img").dblclick()
    viewer = page.locator("#dialogBody")
    expect(viewer.locator(".lv-flag-note")).to_contain_text("Soft focus")
    viewer.get_by_role("button", name="Confirm reject").click()
    expect(viewer.locator(".lv-reject")).to_have_attribute("aria-pressed", "true")
    expect(viewer.locator(".lv-flag-note")).to_have_count(0)
    expect(badge).to_contain_text("Rejected")
    page.keyboard.press("ControlOrMeta+z")
    expect(viewer.get_by_role("button", name="Confirm reject")).to_be_visible()
    viewer.get_by_role("button", name="Clear suggested reject").click()
    expect(badge).to_have_count(0)
    page.keyboard.press("Escape")
    expect(cards).to_have_count(1)
    expect(confirmed).to_be_visible()


def test_selection_separates_confirmed_and_suggested_rejects(live_server, page):
    first, second = live_server["data"]["photos"][:2]
    review = PhotoReviewService(live_server["db"])
    review.set_flag(first, "rejected", source="Assistant")
    review.set_flag(second, "rejected")
    cards = _open(live_server, page)
    suggested = cards.filter(has_text="hawk1.jpg")
    confirmed = cards.filter(has_text="hawk2.jpg")
    suggested.locator("input").check()
    strip = page.locator("#selectionStrip")
    flag = page.locator("#libraryInspector").get_by_label("Flag", exact=True)
    expect(flag.locator("option:checked")).to_have_text("Suggested reject")
    expect(strip.get_by_role("button", name="Confirm reject")).to_be_visible()
    confirmed.locator("input").check()
    expect(flag.locator("option:checked")).to_have_text("Mixed")
    expect(strip.locator(".lv-reject")).to_have_attribute("aria-pressed", "false")
    confirmed.locator("input").uncheck()
    expect(flag.locator("option:checked")).to_have_text("Suggested reject")
    flag.select_option("rejected")
    expect(suggested.locator(".lv-card-flag")).to_contain_text("Rejected")
    expect(strip.locator(".lv-reject")).to_have_attribute("aria-pressed", "true")


def test_filters_panel_holds_every_preset_and_each_shows_as_a_removable_chip(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    expect(page.locator("#viewFilter")).to_have_count(0)
    page.locator(".vf-filters-btn").click()
    quick = page.locator("#vireoFilterPopover .vf-quick")
    for name in (
        "Unrated", "Picked", "Unflagged", "All rejects", "Exclude rejected", "Suggested rejects",
        "Confirmed rejects", "With GPS", "Missing GPS",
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
    ({"field": "rating", "op": ">=", "value": 4}, "Rating is at least 4 stars", 1),
    ({"field": "has_species", "op": "is", "value": False}, "Missing species", 3),
    ({"field": "rating", "op": "equals", "value": 0}, "Unrated", None),
    ({"field": "has_gps", "op": "is", "value": True}, "With GPS", None),
])
def test_view_saved_with_a_dropdown_preset_still_loads_with_its_chip(live_server, page, rule, label, count):
    url = live_server["url"]
    catalog = page.request.get(url + "/api/library/views").json()["catalog"]
    saved = page.request.post(url + "/api/library/views", data={
        "action": "create", "catalog": catalog, "name": "Older view",
        "view": {"version": 1, "source": {"kind": "library"}, "rules": [rule]},
    }).json()
    cards = _open(live_server, page, f"/library?view={saved['id']}&catalog={catalog}")
    if count is not None:
        expect(cards).to_have_count(count)
    chip = page.locator("#filterChips button", has_text=label)
    expect(chip).to_be_visible()
    chip.click()
    expect(cards).to_have_count(5)


@pytest.mark.parametrize(("rule", "label"), [
    ({"field": "has_reviewed_gps", "op": "is not", "value": True}, "Has reviewed GPS is No"),
    ({"field": "has_reviewed_gps", "op": "is not", "value": "0"}, "Has reviewed GPS is Yes"),
    ({"field": "has_reviewed_gps", "op": "equals", "value": "false"}, "Has reviewed GPS is No"),
    ({"field": "has_reviewed_gps", "op": "is", "value": False}, "Has reviewed GPS is No"),
    ({"field": "has_reviewed_gps", "op": "is", "value": 1}, "Has reviewed GPS is Yes"),
])
def test_yes_no_chip_reads_the_same_however_the_rule_is_spelled(live_server, page, rule, label):
    # The chip takes its operator and its value from one reading of the rule:
    # ``is not`` true selects the photos where the field is false, so it reads "is No".
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    page.evaluate("rules => VireoFilter.loadExpression(rules)", {"mode": "all", "rules": [rule]})
    chips = page.locator("#libraryFilters .vf-chip > span:first-child").all_text_contents()
    assert chips == [label]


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


def test_panel_toggles_frame_the_first_toolbar_row_even_when_controls_wrap(live_server, page):
    page.set_viewport_size({"width": 1100, "height": 800})
    expect(_open(live_server, page)).to_have_count(5)
    left = page.get_by_role("button", name="Toggle Library sidebar", exact=True)
    right = page.get_by_role("button", name="Toggle inspector", exact=True)
    for toggle in (left, right):
        expect(toggle).to_have_attribute("title", toggle.get_attribute("aria-label"))
        expect(toggle).to_have_text("")
        expect(toggle.locator("svg")).to_be_visible()
    expect(page.locator("#closeInspector")).to_be_hidden()
    for button, sidebar, inspector in (
        (left, False, True), (right, False, False), (left, True, False), (right, True, True),
    ):
        button.press("Enter")
        bar = page.locator(".lv-search").bounding_box()
        sort = page.locator("#viewSort").bounding_box()
        for toggle, shown in ((left, sidebar), (right, inspector)):
            expect(toggle).to_have_attribute("aria-expanded", str(shown).lower())
            expect(page.locator("#" + toggle.get_attribute("aria-controls"))).to_be_visible(visible=shown)
            box = toggle.bounding_box()
            assert sort["y"] <= box["y"] + box["height"] / 2 <= sort["y"] + sort["height"]
        assert left.bounding_box()["x"] == pytest.approx(bar["x"], abs=1)
        edge = right.bounding_box()
        assert edge["x"] + edge["width"] == pytest.approx(bar["x"] + bar["width"], abs=1)
        if not sidebar and not inspector:
            assert page.locator("#library main").bounding_box()["width"] == 1100


def test_h_temporarily_hides_and_restores_the_open_panels(live_server, page):
    page.set_viewport_size({"width": 1360, "height": 800})
    cards = _open(live_server, page)
    sidebar = page.locator("#librarySidebar")
    inspector = page.locator("#libraryInspector")
    cards.first.locator("img").click()
    page.keyboard.press("h")
    expect(sidebar).to_be_hidden()
    expect(inspector).to_be_hidden()
    expect(cards.first.locator("input")).to_be_checked()
    page.keyboard.press("h")
    expect(sidebar).to_be_visible()
    expect(inspector).to_contain_text("1 photo selected")

    # Hiding Library should leave edits in the Inspector alone.
    draft = inspector.get_by_placeholder("Add keyword")
    draft.fill("Waterfowl")
    page.locator("#toggleSidebar").click()
    expect(draft).to_have_value("Waterfowl")
    cards.first.locator("img").click()
    page.keyboard.press("h")
    expect(inspector).to_be_hidden()
    page.keyboard.press("h")
    expect(inspector).to_be_visible()
    expect(sidebar).to_be_hidden()
    page.keyboard.press("h")
    expect(inspector).to_be_hidden()
    page.reload()
    expect(cards).to_have_count(5)
    expect(sidebar).to_be_hidden()
    expect(inspector).to_be_visible()
    page.locator("#toggleSidebar").click()
    expect(sidebar).to_be_visible()
    page.locator("#viewSort").press("Tab")
    expect(page.locator("#viewGroup")).to_be_focused()
    expect(sidebar).to_be_visible()
    expect(inspector).to_be_visible()


@pytest.mark.parametrize("width", [1440, 1100])
@pytest.mark.parametrize("inspector", [True, False])
def test_toolbar_keeps_its_height_when_the_selection_changes(live_server, page, width, inspector):
    page.set_viewport_size({"width": width, "height": 800})
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    pane = page.locator("#libraryInspector")
    if pane.is_visible() != inspector:
        page.locator("#toggleInspector").click()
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


def test_browse_follows_external_ratings_when_selection_clears(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    expect(page.locator("#refreshView")).to_have_count(0)
    check = cards.first.locator("input").first
    check.check()
    photo = live_server["data"]["photos"][1]
    db = live_server["db"]
    with db.transaction():
        db.photo_review.set_rating(photo, 5)
    marks = page.locator(f'.lv-card[data-photo="{photo}"] small')
    with page.expect_response("**/api/library/views?activity=1"):
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    expect(check).to_be_checked()
    expect(marks).not_to_contain_text("★ 5")
    check.uncheck()
    page.evaluate("window.dispatchEvent(new Event('focus'))")
    expect(marks).to_contain_text("★ 5")


@pytest.mark.parametrize("select_during_read", [False, True])
def test_slow_catalog_refresh_keeps_photos_usable(live_server, page, select_during_read):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    _add_photos(live_server, 1)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.evaluate("window.dispatchEvent(new Event('focus'))")
    grid = page.locator("#viewResults")
    expect(grid).to_have_attribute("aria-busy", "false")
    expect(grid).to_have_js_property("inert", False)
    expect(page.locator("#viewLoading")).to_be_hidden()
    check = cards.first.locator("input").first
    if select_during_read:
        check.check()
    with page.expect_response("**/api/library/resolve"):
        held.pop().continue_()
    if select_during_read:
        expect(check).to_be_checked()
        expect(cards).to_have_count(5)
        check.uncheck()
        page.evaluate("window.dispatchEvent(new Event('focus'))")
    expect(cards).to_have_count(6)


def test_background_read_cannot_undo_a_new_rating(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    button = cards.first.locator("button").first
    button.focus()
    _add_photos(live_server, 1)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve") as read:
        page.evaluate("window.dispatchEvent(new Event('focus'))")
    stale = page.request.post(read.value.url, data=read.value.post_data_json)
    button.press("3")
    expect(cards.first.locator("small")).to_contain_text("★ 3")
    with page.expect_response("**/api/library/resolve"):
        held.pop().fulfill(response=stale)
    # A discarded read leaves the catalog change pending for the next check.
    with page.expect_response("**/api/library/resolve"):
        page.evaluate("window.dispatchEvent(new Event('focus'))")
        expect(cards.first.locator("small")).to_contain_text("★ 3")
    expect(cards).to_have_count(6)
    expect(cards.first.locator("small")).to_contain_text("★ 3")


def test_unrelated_catalog_write_keeps_existing_thumbnails(live_server, page):
    page.clock.install()
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    first = cards.first.locator("img").first.element_handle()
    with page.expect_response("**/api/library/navigation"):
        page.locator("#viewAxes summary", has_text="Dates").click()
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("INSERT INTO db_meta(key,value) VALUES('background_progress','1')")
    # The sidebar refresh follows the grid read even when the same cards remain.
    with page.expect_response("**/api/library/navigation"):
        page.clock.fast_forward(20_000)
    assert first.evaluate("img => img.isConnected")


def test_delayed_catalog_check_does_not_close_a_new_dialog(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    _add_photos(live_server, 1)
    held = []
    page.route("**/api/library/views", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/views"):
        page.evaluate("window.dispatchEvent(new Event('focus'))")
    page.locator("#saveView").click()
    name = page.get_by_label("View name")
    name.fill("Half typed")
    with page.expect_response("**/api/library/views"):
        held[0].continue_()
    expect(name).to_have_value("Half typed")
    expect(cards).to_have_count(5)
    page.keyboard.press("Escape")
    expect(name).to_be_hidden()
    page.evaluate("window.dispatchEvent(new Event('focus'))")
    expect(cards).to_have_count(6)


@pytest.mark.parametrize("modified", [False, True])
def test_browse_follows_revised_saved_view_on_timer(live_server, page, modified):
    page.clock.install()
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("Birds")
    page.get_by_role("button", name="Save new live view", exact=True).click()
    picker = page.locator("#navPhotoView option:checked")
    expect(picker).to_have_text("Birds")
    expect(cards).to_have_count(5)
    if modified:
        page.locator("#findPhotos").fill("hawk")
        expect(cards).to_have_count(3)
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE library_views SET name='Wildlife', revision=revision+1 WHERE name='Birds'")
    page.clock.fast_forward(20_000)
    if modified:
        reopen = page.get_by_role("button", name="Reopen view", exact=True)
        expect(reopen).to_be_visible()
        expect(cards).to_have_count(3)
        reopen.click()
    expect(picker).to_have_text("Wildlife")
    expect(cards).to_have_count(5)
    expect(page.locator("#viewError")).to_be_hidden()


@pytest.mark.parametrize("checked", [1, 2])
@pytest.mark.parametrize(("command", "mark"), [
    ("Set rating to 3 ★", "★ 3"),
    ("Set flag to Pick", "Pick"),
    ("Set flag to Rejected", "Rejected"),
    ("Set color label to red", "red label"),
])
def test_menu_command_sets_its_value_on_photos_that_already_have_it(live_server, page, checked, command, mark):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    for i in range(checked):
        cards.nth(i).locator("input").check()
    marked = page.locator(".lv-card small", has_text=mark)
    # The second choice finds every checked photo already carrying the value.
    for _ in range(2):
        page.locator("#actionMenu").click()
        with page.expect_response("**/api/batch/*"):
            page.get_by_role("menuitem", name=command, exact=True).click()
        expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
        expect(marked).to_have_count(checked)
    expect(page.locator("#selectedCount")).to_have_text(str(checked))


def test_color_shortcut_still_toggles_one_photo_off(live_server, page):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    cards.first.locator("input").check()
    red = page.locator(".lv-card small", has_text="red label")
    page.keyboard.press("6")
    expect(red).to_have_count(1)
    page.keyboard.press("6")
    expect(red).to_have_count(0)


def _panel_controls(page):
    """Every quick filter the panel offers on this page, as selectors."""
    presets = page.locator(".vf-preset-groups [data-preset]:not([hidden])").evaluate_all(
        "buttons => buttons.map(b => b.dataset.preset)")
    assert {"Exclude rejected", "With GPS", "Missing GPS", "Missing species", "Exported", "Not yet edited"} <= set(presets)
    return [".vf-unrated", '.vf-quick-rating .vf-star[data-rating="4"]', '.vf-quick-colors [data-color="red"]',
            *(f'.vf-preset-groups [data-preset="{name}"]' for name in presets)]


_NAME = {"field": "filename", "op": "contains", "value": "jpg"}
_EITHER_FLAG = {"mode": "any", "rules": [
    {"field": "flag", "op": "is", "value": "flagged"}, {"field": "flag", "op": "is", "value": "rejected"}]}


@pytest.mark.parametrize("before", [
    {"mode": "all", "rules": [_NAME]},
    _EITHER_FLAG,
    {"mode": "none", "rules": [{"field": "flag", "op": "is", "value": "rejected"}]},
    {"mode": "all", "rules": [_NAME, _EITHER_FLAG]},
], ids=["all", "any", "none", "nested"])
def test_each_quick_filter_narrows_the_expression_and_comes_off_cleanly(live_server, page, before):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    page.evaluate("rules => VireoFilter.loadExpression(rules)", before)
    assert page.evaluate("VireoFilter.getUserRules()") == before
    # An OR or NOT expression stays whole beside the new clause.
    rest = before["rules"] if before["mode"] == "all" else [before]
    panel = page.locator("#vireoFilterPopover")
    for control in _panel_controls(page):
        for remove in (".vf-chip-x[data-chip-x='0']", control):
            if not panel.is_visible():
                page.locator(".vf-filters-btn").click()
            page.locator(control).click()
            after = page.evaluate("VireoFilter.getUserRules()")
            assert after["mode"] == "all" and after["rules"][1:] == rest, control
            assert len(after["rules"]) == len(rest) + 1, control
            if remove == control and not panel.is_visible():
                page.locator(".vf-filters-btn").click()
            expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
            page.locator(remove).click()
            assert page.evaluate("VireoFilter.getUserRules()") == before, control


@pytest.mark.parametrize(("mode", "control", "shown", "narrowed"), [
    ("any", ".vf-unrated", 2, 1),
    ("any", '.vf-quick-rating .vf-star[data-rating="4"]', 2, 1),
    ("none", ".vf-unrated", 4, 3),
    ("none", '.vf-quick-rating .vf-star[data-rating="4"]', 4, 1),
])
def test_rating_quick_filters_narrow_an_or_or_not_expression(live_server, page, mode, control, shown, narrowed):
    db = live_server["db"]
    photos = live_server["data"]["photos"]
    with db.transaction():
        # The fixture rates the first photo 4 stars and leaves the rest unrated.
        db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=?", (photos[0],))
        db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (photos[1],))
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    values = ["flagged", "rejected"] if mode == "any" else ["rejected"]
    page.evaluate("rules => VireoFilter.loadExpression(rules)", {
        "mode": mode, "rules": [{"field": "flag", "op": "is", "value": value} for value in values]})
    expect(cards).to_have_count(shown)
    page.locator(".vf-filters-btn").click()
    page.locator(control).click()
    expect(cards).to_have_count(narrowed)
    page.locator(".vf-done").click()
    page.locator(".vf-chip-x[data-chip-x='0']").click()
    expect(cards).to_have_count(shown)


_ROOTS = pytest.mark.parametrize("before", [
    {"mode": "all", "rules": [_NAME]},
    _EITHER_FLAG,
    {"mode": "none", "rules": [{"field": "flag", "op": "is", "value": "rejected"}]},
    {"mode": "all", "rules": [_NAME, _EITHER_FLAG]},
], ids=["all", "any", "none", "nested"])

_STAR = '.vf-quick-rating .vf-star[data-rating="4"]'
# The second choice of each pair replaces or contradicts the first.
_PAIRS = [(_STAR, ".vf-unrated"), *(
    tuple(f'.vf-preset-groups [data-preset="{name}"]' for name in pair) for pair in (
        ("With GPS", "Missing GPS"), ("With a place tag", "Missing place tag"),
        ("Exported", "Not yet exported"), ("Edited", "Not yet edited"), ("All rejects", "Exclude rejected"),
        ("Suggested rejects", "Exclude rejected"), ("Confirmed rejects", "Exclude rejected")))]


def _rules(page):
    return page.evaluate("VireoFilter.getUserRules()")


def _choose(page, control):
    if not page.locator("#vireoFilterPopover").is_visible():
        page.locator(".vf-filters-btn").click()
    page.locator(control).click()
    return _rules(page)


def _undo_filter(page):
    # The bar shows its Undo button after a removal. The button takes back one step whenever it runs.
    page.evaluate("document.querySelector('.vf-toast button').click()")
    return _rules(page)


def _wait_for_rules(page, want):
    page.wait_for_function("""want => {
        const sorted = v => Array.isArray(v) ? v.map(sorted) : v && typeof v === 'object'
            ? Object.fromEntries(Object.keys(v).sort().map(k => [k, sorted(v[k])])) : v;
        return JSON.stringify(sorted(VireoFilter.getUserRules())) === JSON.stringify(sorted(want));
    }""", arg=want)


@_ROOTS
def test_each_panel_action_is_one_undo_step(live_server, page, before):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    page.evaluate("rules => VireoFilter.loadExpression(rules)", before)
    for control in _panel_controls(page):
        assert _choose(page, control) != before, control
        assert _undo_filter(page) == before, control
    for first, second in _PAIRS:
        one = _choose(page, first)
        assert _choose(page, second) not in (one, before), second
        assert _undo_filter(page) == one, second
        assert _undo_filter(page) == before, first
    # Removing a chip is one step too, and so is the choice it removed.
    chosen = _choose(page, ".vf-unrated")
    page.locator(".vf-done").click()
    page.locator(".vf-chip-x[data-chip-x='0']").click()
    assert _rules(page) == before
    page.locator(".vf-toast button").click()
    assert _rules(page) == chosen
    # Taken back and removed again, the choice still leaves the expression as it was.
    page.locator(".vf-chip-x[data-chip-x='0']").click()
    assert _rules(page) == before


@_ROOTS
def test_back_and_forward_step_through_panel_actions_one_at_a_time(live_server, page, before):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    page.evaluate("rules => VireoFilter.loadExpression(rules)", before)
    for control in _panel_controls(page):
        after = _choose(page, control)
        page.go_back()
        _wait_for_rules(page, before)
        page.go_forward()
        _wait_for_rules(page, after)
        page.go_back()
        _wait_for_rules(page, before)
    for first, second in _PAIRS:
        one = _choose(page, first)
        two = _choose(page, second)
        page.go_back()
        _wait_for_rules(page, one)
        page.go_forward()
        _wait_for_rules(page, two)
        page.go_back()
        page.go_back()
        _wait_for_rules(page, before)
    chosen = _choose(page, ".vf-unrated")
    page.locator(".vf-done").click()
    page.locator(".vf-chip-x[data-chip-x='0']").click()
    assert _rules(page) == before
    page.go_back()
    _wait_for_rules(page, chosen)
    page.go_forward()
    _wait_for_rules(page, before)


_OPPOSITES = {
    "With GPS": "Missing GPS", "With a place tag": "Missing place tag", "Exported": "Not yet exported",
    "Edited": "Not yet edited", "All rejects": "Exclude rejected",
}
_OPPOSITES |= {no: yes for yes, no in _OPPOSITES.items()}
_YES, _NO = [True, 1, "1", "true"], [False, 0, "0", "false"]


def _stored_forms(rule):
    """Every spelling the rule engine reads as ``rule``, the canonical one first."""
    field, op, value = rule["field"], rule["op"], rule["value"]
    if field.startswith("has_"):
        same, other = (_YES, _NO) if value else (_NO, _YES)
        return [rule, *({"field": field, "op": o, "value": v} for o in ("is", "equals") for v in same),
                *({"field": field, "op": "is not", "value": v} for v in other)]
    if field == "rating":
        return [rule, *({"field": field, "op": o, "value": v} for o in ("is", "equals") for v in (0, "0"))]
    if op == "is not":
        return [rule, {"field": field, "op": "not_in", "value": [value]}]
    return [rule, {**rule, "op": "equals"}, {"field": field, "op": "in", "value": [value]}]


# Runs in the page: one stored spelling of one preset, read and then edited each way.
_READ_AND_EDIT = """({label, opposite, stored, prior}) => {
    const bar = VireoFilter;
    const button = name => name === 'Unrated' ? document.querySelector('.vf-unrated')
        : document.querySelector(`.vf-preset-groups [data-preset="${name}"]`);
    const rules = () => bar.getUserRules();
    const pressed = name => button(name).getAttribute('aria-pressed') === 'true';
    const chips = () => [...document.querySelectorAll('#libraryFilters .vf-chip > span:first-child')].map(e => e.textContent);
    const undo = () => { document.querySelector('.vf-toast button').click(); return rules(); };
    const load = () => { bar.loadExpression(prior); return rules(); };
    const out = {loaded: load(), pressed: pressed(label), chips: chips()};
    button(label).click();
    out.off = rules(); out.offUndo = undo();
    const chip = [...document.querySelectorAll('#libraryFilters .vf-chip')][out.chips.indexOf(stored)];
    if (chip) { chip.querySelector('.vf-chip-x').click(); out.chipOff = rules(); out.chipUndo = undo(); }
    if (opposite) {
        button(opposite).click();
        out.replaced = rules(); out.oppositeOn = pressed(opposite); out.stillOn = pressed(label);
        out.replaceUndo = undo();
        // The opposite comes off again by its own button, leaving neither.
        button(opposite).click(); button(opposite).click();
        out.neither = rules();
    }
    return out;
}"""


@pytest.mark.parametrize("others", [
    [_NAME],
    [_EITHER_FLAG],
    [{"mode": "none", "rules": [{"field": "filename", "op": "contains", "value": "zzz"}]}],
    [_NAME, _EITHER_FLAG],
], ids=["all", "any", "none", "nested"])
def test_every_stored_spelling_of_a_preset_reads_and_edits_as_that_preset(live_server, page, others):
    cards = _open(live_server, page)
    expect(cards).to_have_count(5)
    page.locator(".vf-filters-btn").click()
    presets = page.evaluate("""() => [...document.querySelectorAll('.vf-preset-groups [data-preset]:not([hidden])')]
        .map(b => b.dataset.preset)""")
    assert set(_OPPOSITES) <= set(presets)
    canonical = dict(page.evaluate("""names => {
        const found = [];
        for (const name of names) {
            VireoFilter.loadExpression([]);
            document.querySelector(`.vf-preset-groups [data-preset="${name}"]`).click();
            const rule = VireoFilter.getUserRules().rules[0];
            found.push([name, rule.rules ? rule.rules[0] : rule]);
        }
        return found;
    }""", presets))
    canonical["Unrated"] = {"field": "rating", "op": "is", "value": 0}
    rest = {"mode": "all", "rules": others}
    page.evaluate("rules => VireoFilter.loadExpression(rules)", rest)
    rest = _rules(page)
    others_chips = page.locator("#libraryFilters .vf-chip > span:first-child").all_text_contents()
    for label, rule in canonical.items():
        rule = {**rule, "value": rule["value"][0]} if rule["op"] == "in" else rule
        rule = {**rule, "op": "is"} if rule["op"] == "in" else rule
        chip = None
        for form in _stored_forms(rule):
            prior = {"mode": "all", "rules": [others[0], form, *others[1:]]}
            got = page.evaluate(_READ_AND_EDIT, {
                "label": label, "opposite": _OPPOSITES.get(label), "stored": chip, "prior": prior})
            where = f"{label}: {form}"
            assert got["loaded"] == prior, where
            assert got["pressed"], where
            if chip is None:
                # The canonical spelling comes first; every other one wears the same chip.
                (chip,) = [text for text in got["chips"] if text not in others_chips]
                assert label in chip
                continue
            assert chip in got["chips"], where
            assert got["off"] == rest, where
            assert got["offUndo"] == prior, where
            assert got["chipOff"] == rest, where
            assert got["chipUndo"] == prior, where
            if label in _OPPOSITES:
                assert got["oppositeOn"] and not got["stillOn"], where
                assert len(got["replaced"]["rules"]) == len(prior["rules"]), where
                assert form not in got["replaced"]["rules"], where
                assert got["replaceUndo"] == prior, where
                assert got["neither"] == rest, where


@pytest.mark.parametrize("tool", ["map", "dashboard", "inaturalist", "keywords", "process", "export", "cull"])
def test_specialist_tools_keep_shortcuts_inside_filters(live_server, page, tool):
    _open(live_server, page, "/library?tool=" + tool)
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
    expect(page.locator("#vireoFilterBar > .vf-shortcuts")).to_have_count(0)
    expect(page.locator("#sizeLabel")).to_be_hidden()
    expect(page.locator("#viewSort")).to_be_hidden()
    page.locator(".vf-filters-btn").click()
    panel = page.locator("#vireoFilterPopover")
    species = "Unidentified photos" if tool == "inaturalist" else "Missing species"
    if tool == "inaturalist":
        expect(page.locator('#comparisonView option[value=missing]')).to_have_text("Unreported on iNaturalist")
    for label in [species, "Missing place tag"]:
        expect(panel.get_by_role("button", name=label, exact=True)).to_be_visible()
    page.locator(".vf-done").click()
    if tool in ("keywords", "process", "export", "cull"):
        page.locator("#gridOptions summary").click()
        expect(page.locator("#viewSize")).to_be_visible()
        expect(page.locator("#viewSort")).to_be_visible(visible=tool != "keywords")
    else:
        expect(page.locator("#gridOptions")).to_be_hidden()


def test_grid_escape_then_cancel_pending_select_all(live_server, page):
    cards = _open(live_server, page, "/library?tool=export")
    expect(cards).to_have_count(5)
    cards.first.locator("input").check()
    summary = page.locator("#gridOptions summary")
    summary.click()
    summary.press("Escape")
    expect(page.locator("#gridSettings")).to_be_hidden()
    expect(page.locator(".lv-card input:checked")).to_have_count(1)
    clear = page.locator("#clearSelection")
    clear.click()
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_have_text("Selecting…")
    expect(clear).to_be_visible()
    clear.click()
    expect(page.locator("#selectedCount")).to_be_hidden()
    held.pop().continue_()
