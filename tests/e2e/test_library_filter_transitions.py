"""Exercise the shared filter bar against the Library's actual result set."""

import json

import pytest
from playwright.sync_api import expect
from services import keyword_tagging

from e2e.library_filters import _panel, add_filter, add_rating_filter
from e2e.library_requests import card_id, hold, idle, settle, targets
from e2e.test_library_navigation import _library_section
from e2e.test_library_recovery import _home

READ = "**/api/library/resolve"


def _collection(server, ids):
    db = server["db"]
    with db.transaction():
        return db.collections.add("Selection", json.dumps([{"field": "photo_ids", "value": ids}]))


def _link(server, page, query):
    page.set_default_timeout(6000)
    page.goto(server["url"] + "/library?" + query)
    return page.locator(".lv-card")


def _folder(server, page, index=0):
    folder = server["data"]["folders"][index]
    return _library_section(page, "Folders").locator(f'.lv-grow[data-row="{folder}"]')


def _quick(page, name):
    return _panel(page).locator(".vf-quick").get_by_role("button", name=name, exact=True)


def test_pending_count_is_neither_zero_nor_the_previous_count(live_server, page):
    cards = _home(live_server, page)
    total = page.locator(".vf-match-count")
    expect(total).to_contain_text("5 matching")
    with hold(page, READ, "page") as held:
        add_filter(page, "Picked")
    expect(total).to_be_empty()
    expect(page.locator("#coverage")).to_be_empty()
    held[0].continue_()
    expect(total).to_contain_text("0 matching")
    expect(cards).to_have_count(0)


def test_grid_preferences_survive_navigation_and_reload(live_server, page):
    cards = _home(live_server, page)
    page.locator("#viewGroup").select_option("folder")
    idle(page)
    page.locator("#viewSort").select_option("name")
    idle(page)
    page.locator("#viewStacks").check()
    idle(page)
    page.locator("#viewSize").press("ArrowRight")
    size = page.locator("#viewSize").input_value()
    page.goto(live_server["url"] + "/library")
    expect(cards).to_have_count(5)
    page.reload()
    expect(cards).to_have_count(5)
    expect(page.locator("#viewSize")).to_have_value(size)
    expect(page.locator("#viewGroup")).to_have_value("folder")
    expect(page.locator("#viewSort")).to_have_value("name")
    expect(page.locator("#viewStacks")).to_be_checked()
    expect(cards.first).to_contain_text("hawk1.jpg")


@pytest.mark.parametrize("choice", ["folder", "species", "keyword", "none"])
def test_delayed_filter_controls_keep_latest_sidebar_choice(live_server, page, choice):
    ids = live_server["data"]["photos"]
    collection = _collection(live_server, [ids[0], ids[-1]])
    query = "keyword=hawk" if choice == "keyword" else f"collection_id={collection}"
    with hold(page, "**/api/filters/fields") as registry:
        cards = _link(live_server, page, query)
    expect(cards).to_have_count(3 if choice == "keyword" else 2)
    bar = page.locator("#vireoFilterBar")
    expect(bar).to_have_js_property("inert", True)
    if choice in ("folder", "keyword"):
        _folder(live_server, page).click()
    if choice == "species":
        _library_section(page, "Species").get_by_role("button", name="Red-tailed Hawk").first.click()
    remaining = {"none": 2, "folder": 1, "species": 1, "keyword": 3}[choice]
    idle(page)
    expect(cards).to_have_count(remaining)
    registry[0].continue_()
    expect(bar).to_have_js_property("inert", False)
    expect(cards).to_have_count(remaining)
    if choice == "keyword":
        expect(page.locator("#findPhotos")).to_have_value("hawk")
        page.locator(".vf-clear").click()
        expect(cards).to_have_count(3)
        expect(page.locator("#filterChips")).to_contain_text("park")
    else:
        expect(cards.last).to_contain_text("hawk1.jpg")
        add_rating_filter(page, 4)
        expect(cards).to_have_count(1)
        page.locator(".vf-clear").click()
        expect(cards).to_have_count(remaining)


@pytest.mark.parametrize("mixed", [True, False])
def test_offline_collection_members_survive_filters_and_reconnection(live_server, page, mixed):
    ids = live_server["data"]["photos"]
    db = live_server["db"]
    collection = _collection(live_server, [ids[0], ids[-1]] if mixed else ids[:2])
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][0],))
    cards = _link(live_server, page, f"collection_id={collection}")
    expect(cards).to_have_count(2)
    expect(page.locator(".lv-card[data-offline]")).to_have_count(1 if mixed else 2)
    expect(page.locator("#coverage")).to_contain_text("2 photos")
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    cards.first.locator("input").check()
    page.locator(".vf-clear").click()
    expect(cards).to_have_count(2)
    expect(cards.last.locator("input")).to_be_checked()
    expect(cards.last).to_be_in_viewport()
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='ok'")
    page.evaluate("document.dispatchEvent(new Event('vireo:folder-health-changed'))")
    expect(page.locator("#coverage")).to_contain_text("2 available")
    expect(cards).to_have_count(2)
    assert targets(page) == [ids[0]]


@pytest.mark.parametrize("delayed", [False, True])
def test_flag_union_and_removing_the_selected_photos_flag(live_server, page, delayed):
    with live_server["db"].transaction():
        live_server["db"].conn.execute("UPDATE photos SET flag='flagged' WHERE rating=4")
    cards = _home(live_server, page)
    add_filter(page, "Picked")
    expect(cards).to_have_count(1)
    add_filter(page, "Unflagged")
    expect(cards).to_have_count(5)
    expect(page.locator(".vf-chips")).to_contain_text("Picked")
    expect(page.locator(".vf-chips")).to_contain_text("Unflagged")
    picked = cards.filter(has_text="hawk1.jpg")
    picked.locator("input").check()
    assert targets(page) == [card_id(picked)]
    if delayed:
        # The scroll anchor can be a different photo when the filter panel closes first.
        cards.first.locator("input").focus()
        with hold(page, READ, "page") as pending:
            add_filter(page, "Picked")
        pending[0].continue_()
    else:
        add_filter(page, "Picked")
    expect(cards).to_have_count(4)
    assert not targets(page)
    expect(cards.locator("input:checked")).to_have_count(0)


def test_missing_filters_combine_pause_resume_and_reset(live_server, page):
    ids = live_server["data"]["photos"]
    collection = _collection(live_server, ids[:3])
    with live_server["db"].transaction():
        db = live_server["db"]
        keyword_tagging.tag_photo(db, ids[0], db.keywords.add("Garden", kw_type="location"))
        db.conn.execute("UPDATE photos SET latitude=1,longitude=2 WHERE id=?", (ids[1],))
    cards = _link(live_server, page, f"collection_id={collection}")
    expect(cards).to_have_count(3)
    add_filter(page, "Missing species")
    expect(cards).to_have_count(2)
    add_filter(page, "Missing place tag")
    expect(cards).to_have_count(2)
    add_filter(page, "Missing GPS")
    expect(cards).to_have_count(1)
    assert card_id(cards.first) == ids[2]
    page.keyboard.press("Backslash")
    expect(cards).to_have_count(3)
    expect(page.locator(".vf-paused-note")).to_contain_text("1 would match")
    page.keyboard.press("Backslash")
    expect(cards).to_have_count(1)
    expect(_quick(page, "Missing species")).to_have_attribute("aria-pressed", "true")
    page.locator(".vf-done").click()
    page.locator(".vf-clear").click()
    expect(cards).to_have_count(3)
    for name in ("Missing species", "Missing place tag", "Missing GPS"):
        expect(_quick(page, name)).to_have_attribute("aria-pressed", "false")


def test_visual_failure_preserves_query_until_explicit_search_switch(live_server, page):
    page.clock.install()
    cards = _home(live_server, page)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    search = page.locator("#findPhotos")
    page.route(READ, lambda r: r.fulfill(status=503, json={"error": "Visual search unavailable"})
               if r.request.post_data_json.get("view", {}).get("visual") else r.continue_())
    search.fill("hawk")
    page.locator("#libraryFilters [data-search-kind=visual]").click()
    expect(page.locator("#viewError")).to_be_visible()
    expect(page.locator("#viewResults")).to_have_js_property("inert", True)
    expect(page.locator(".vf-chip.visual")).to_contain_text("hawk")
    visual = page.evaluate("VireoFilter.getVisual()")
    search.fill("hawk flying")
    page.clock.fast_forward(600)
    assert page.evaluate("VireoFilter.getVisual()") == visual
    search.fill("hawk1")
    search.press("Enter")
    expect(page.locator(".vf-chip.visual")).to_have_count(0)
    expect(page.locator("#viewError")).to_be_hidden()
    expect(cards).to_have_count(1)
    expect(cards).to_contain_text("hawk1.jpg")


def test_clear_cancels_pending_text_without_reloading_an_empty_view(live_server, page):
    page.clock.install()
    cards = _home(live_server, page)
    reads = []
    page.on("request", lambda r: reads.append(r) if r.url.endswith("/library/resolve") and "page" in r.post_data_json else None)
    page.evaluate("""() => {
        const box = document.querySelector('#findPhotos');
        box.value = 'hawk';
        box.dispatchEvent(new Event('input', {bubbles:true}));
        document.querySelector('.vf-clear-rules').click();
    }""")
    page.clock.fast_forward(600)
    settle(page)
    expect(page.locator("#findPhotos")).to_have_value("")
    expect(cards).to_have_count(5)
    assert not reads


def test_prediction_narrows_both_arms_of_saved_or(live_server, page):
    ids = live_server["data"]["photos"]
    rules = {"mode": "any", "rules": [{"field": "photo_ids", "value": group} for group in ([ids[0]], ids[1:2] + ids[-1:])]}
    with live_server["db"].transaction():
        collection = live_server["db"].collections.add("Either", json.dumps(rules))
    cards = _link(live_server, page, f"collection_id={collection}")
    expect(cards).to_have_count(3)
    _library_section(page, "Predicted species").get_by_role("button", name="Red-tailed Hawk 2 photos").click()
    expect(cards.locator("strong")).to_have_text(["hawk2.jpg", "hawk1.jpg"])
    page.locator("#filterChips button", has_text="Top predicted species").click()
    expect(cards).to_have_count(3)


def test_last_quick_filter_focus_fits_short_window(live_server, page):
    page.set_viewport_size({"width": 1200, "height": 420})
    _home(live_server, page)
    last = _panel(page).locator(".vf-quick button:visible").last
    last.focus()
    expect(last).to_be_focused()
    expect(last).to_be_in_viewport(ratio=1)


def test_photo_link_read_yields_to_folder_change(live_server, page):
    pid = live_server["data"]["photos"][-1]
    with hold(page, READ, "page") as pending:
        cards = _link(live_server, page, f"photo_id={pid}")
    _folder(live_server, page).click()
    expect(cards).to_have_count(3)
    pending[0].fulfill(json={"photos": []})
    settle(page)
    expect(page.locator("#viewDialog")).to_be_hidden()
    expect(page.locator("#filterChips")).to_contain_text("park")
    expect(cards).to_have_count(3)


def test_empty_search_and_folder_handoff_clear_only_the_intended_state(live_server, page):
    cards = _home(live_server, page)
    search = page.locator("#findPhotos")
    search.fill("hawk")
    expect(cards).to_have_count(3)
    cards.first.locator("input").check()
    _folder(live_server, page).click()
    idle(page)
    assert not targets(page)
    expect(page.locator("#library main")).to_have_js_property("scrollTop", 0)
    search.fill("robin")
    expect(cards).to_have_count(0)
    expect(page.locator(".lv-empty")).to_contain_text("No matching photos")
    assert not targets(page)
    search.fill("")
    expect(cards).to_have_count(3)
    expect(cards.first).to_contain_text("hawk1.jpg")
    expect(page.locator("#filterChips")).to_contain_text("park")
    expect(cards.locator("input:checked")).to_have_count(0)


@pytest.mark.parametrize("newer", ["sort", "health", "folder", "filter"])
def test_last_intent_wins_over_delayed_sort(live_server, page, newer):
    cards = _home(live_server, page)
    chosen = cards.filter(has_text="hawk2.jpg")
    chosen.locator("input").check()
    pid = card_id(chosen)
    sort = page.locator("#viewSort")
    with hold(page, READ, "page") as old:
        sort.select_option("name")
    response = old[0].fetch()
    if newer == "sort":
        sort.select_option("name_desc")
    elif newer == "health":
        page.evaluate("document.dispatchEvent(new Event('vireo:folder-health-changed'))")
    elif newer == "folder":
        _folder(live_server, page, 1).click()
    else:
        page.locator("#findPhotos").fill("robin")
        expect(cards).to_have_count(2)
    old[0].fulfill(response=response)
    idle(page)
    if newer in ("sort", "health"):
        expect(cards.first).to_contain_text("robin2.jpg" if newer == "sort" else "hawk1.jpg")
        expect(chosen.locator("button")).to_be_focused()
        assert targets(page) == [pid]
    else:
        expect(cards).to_have_count(2)
        expect(chosen).to_have_count(0)
        assert not targets(page)


@pytest.mark.parametrize("edit", ["add", "replace", "remove"])
def test_format_choice_only_preserves_selection_on_removal(live_server, page, edit):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET extension='.gif' WHERE rating=4")
    cards = _home(live_server, page)
    page.wait_for_function("VireoFilter.isReady()")
    rule = {"field": "extension", "op": "is" if edit == "replace" else "in",
            "value": {"replace": ".jpg", "add": [".jpg", ".png"], "remove": [".jpg", ".gif"]}[edit]}
    with hold(page, READ, "page") as initial:
        page.evaluate("r => VireoFilter.loadExpression([r])", rule)
    initial[0].continue_()
    idle(page)
    cards.nth(1).locator("input").check()
    pid = card_id(cards.nth(1))
    panel = _panel(page)
    role = "radio" if edit == "replace" else "checkbox"
    with hold(page, READ, "page") as pending:
        panel.locator(".vf-extension-picker").get_by_role(role, name="GIF", exact=True).click()
    query = pending[0].request.post_data_json
    pending[0].continue_()
    idle(page)
    expect(cards).to_have_count({"replace": 1, "add": 5, "remove": 4}[edit])
    if edit == "remove":
        assert query["anchor"] == pid
        assert targets(page) == [pid]
    else:
        assert "anchor" not in query
        expect(cards.locator("input:checked")).to_have_count(0)


@pytest.mark.parametrize("delete", [False, True])
def test_reopening_collection_recounts_after_review_even_with_old_list_pending(live_server, page, delete):
    db = live_server["db"]
    rule = {"field": "flag", "op": "is", "value": "rejected"}
    with db.transaction():
        db.collections.add("Discarded", json.dumps([rule]))
        if delete:
            db.conn.execute("UPDATE photos SET flag='rejected' WHERE rating=4")
    cards = _home(live_server, page)
    page.locator("#libraryMaintenance summary").click()
    manage = page.locator("#manageCollections")
    with hold(page, "**/api/collections") as old:
        manage.click()
    snapshot = old[0].fetch()
    page.locator("#closeViewDialog").click()
    cards.last.locator("input").check()
    if delete:
        page.evaluate("window.handleNativeMenuCommand('photo_delete')")
        page.locator("#deleteConfirmBtn").click()
        expect(cards).to_have_count(4)
    else:
        cards.last.locator("button").press("x")
        expect(cards.last).to_contain_text("Rejected")
    manage.click()
    group = page.get_by_role("region", name="Discarded")
    count = "0 photos" if delete else "1 photo"
    expect(group).to_contain_text(count)
    old[0].fulfill(response=snapshot)
    settle(page)
    expect(group).to_contain_text(count)
    group.get_by_role("button", name="Browse photos").click()
    expect(cards).to_have_count(0 if delete else 1)


def test_collection_change_drops_checks_and_pending_search(live_server, page):
    page.clock.install()
    ids = live_server["data"]["photos"]
    _collection(live_server, ids[-2:])
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    cards.nth(1).locator("input").check()
    page.locator("#libraryMaintenance summary").click()
    page.locator("#manageCollections").click()
    group = page.get_by_role("region", name="Selection")
    page.locator("#viewDialog").get_by_label("Include fixed collections").check()
    group.get_by_role("button", name="Browse photos").evaluate("""button => {
        const input = document.querySelector('#findPhotos');
        input.value = 'hawk';
        input.dispatchEvent(new Event('input', {bubbles:true}));
        button.click();
    }""")
    expect(cards).to_have_count(2)
    page.clock.fast_forward(600)
    settle(page)
    expect(cards.locator("input:checked")).to_have_count(0)
    expect(page.locator("#findPhotos")).to_have_value("")
    expect(cards.locator("strong")).to_have_text(["robin2.jpg", "robin1.jpg"])
