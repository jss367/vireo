"""E2E: universal filter bar on Browse (Phase 2).

Ports the interaction checks from the design prototype's verify suite
(docs/plans/2026-07-19-photo-filter-prototype/verify_features.py) against
the real page: chip semantics, quick-filter multi-select, single
replaceable quick-search clause, pause/resume, typeahead counts,
persistence, and select-all consistency with the filtered grid.

Seed data (conftest): 3 hawk photos in /photos/park, 2 robins in
/photos/yard; hawk1 has rating 4 and the Red-tailed Hawk species keyword.
"""


import pytest
from playwright.sync_api import expect
from services import keyword_tagging, photo_ingest

from e2e.library_requests import idle


def _total(page):
    return int(page.inner_text(".vf-total strong").replace(",", ""))


def _wait_total(page, expected, timeout=8000):
    page.wait_for_function(
        "expected => document.querySelector('.vf-total strong')"
        f".textContent.replace(/,/g, '') === String({expected})",
        timeout=timeout,
    )


def _open_browse(page, live_server):
    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card", timeout=15000)
    page.wait_for_selector("#vireoFilterBar", timeout=15000)
    page.wait_for_function(
        "document.querySelector('.vf-total strong').textContent !== ''",
        timeout=15000,
    )


@pytest.mark.parametrize("registry_fails", [False, True])
def test_shortcuts_wait_for_initialization(live_server, page, registry_fails):
    """Visible shortcuts stay disabled while metadata loads or fails."""
    held_routes = []
    page.route("**/api/filters/fields", lambda route: held_routes.append(route))
    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card", timeout=15000)
    buttons = page.locator(".vf-shortcuts button")
    for button in buttons.all():
        expect(button).to_be_visible()
        expect(button).to_be_disabled()
    # A native disabled button does not dispatch a click before handlers exist.
    page.locator('.vf-shortcuts [data-field="has_species"]').evaluate("button => button.click()")
    with page.expect_response("**/api/filters/fields"):
        if registry_fails:
            held_routes[0].fulfill(status=503, json={"error": "Metadata unavailable"})
        else:
            held_routes[0].continue_()
    if registry_fails:
        for button in buttons.all():
            expect(button).to_be_disabled()
        assert not page.evaluate("VireoFilter.isReady()")
    else:
        for button in buttons.all():
            expect(button).to_be_enabled()
        _wait_total(page, 5)
        page.locator('.vf-shortcuts [data-field="has_species"]').click()
        _wait_total(page, 3)


def test_quick_rating_filter_and_chip_semantics(live_server, page):
    _open_browse(page, live_server)
    assert _total(page) == 5

    # Rating and color stay in the popover; tag and flag shortcuts are visible.
    expect(page.locator(".vf-quick")).to_be_hidden()
    page.click(".vf-filters-btn")
    expect(page.locator(".vf-quick")).to_be_visible()
    assert page.locator('.vf-quick-rating .vf-star[data-rating="4"]').is_visible()
    page.click('.vf-quick-rating .vf-star[data-rating="4"]')
    _wait_total(page, 1)
    chips = page.evaluate("document.querySelector('.vf-chips').textContent")
    assert "Rating is at least 4 stars" in chips
    # Toggling the same star clears the rule.
    page.click('.vf-quick-rating .vf-star[data-rating="4"]')
    _wait_total(page, 5)


def test_quick_flags_multi_select_combines(live_server, page):
    _open_browse(page, live_server)
    expect(page.locator(".vf-popover")).to_be_hidden()
    assert page.locator('.vf-shortcuts [data-value="flagged"]').is_visible()
    page.click('.vf-shortcuts [data-value="flagged"]')
    _wait_total(page, 0)
    expect(page.locator('.vf-shortcuts [data-value="flagged"]')).to_have_attribute("aria-pressed", "true")
    page.click('.vf-shortcuts [data-value="none"]')
    # Seed photos have NULL flags — all 5 must count as Unflagged.
    _wait_total(page, 5)
    chips = page.evaluate("document.querySelector('.vf-chips').textContent")
    assert "Flag is one of Picked, Unflagged" in chips


def test_missing_tag_shortcuts_combine_and_distinguish_gps(live_server, page):
    db = live_server["db"]
    photos = live_server["data"]["photos"]
    place = db.keywords.add("City Park", kw_type="location")
    # A named place without coordinates counts as tagged; GPS alone does not.
    keyword_tagging.tag_photo(db, photos[0], place)
    keyword_tagging.tag_photo(db, photos[1], place)
    db.commit()
    with db.conn:
        db.conn.execute(
            "UPDATE photos SET latitude=37.7, longitude=-122.4 WHERE id=?",
            (photos[2],),
        )
    _open_browse(page, live_server)
    species = page.locator('.vf-shortcuts [data-field="has_species"]')
    location = page.locator('.vf-shortcuts [data-field="has_location_keyword"]')
    expect(species).to_be_visible()
    expect(location).to_be_visible()
    expect(page.locator(".vf-popover")).to_be_hidden()

    # Pending AI predictions on all five photos do not count as species tags.
    species.click()
    _wait_total(page, 3)
    location.click()
    _wait_total(page, 4)
    expect(page.locator(".vf-missing-hint")).to_be_visible()
    expect(page.locator(".vf-chips")).to_contain_text(
        "Missing species OR Missing place tag"
    )

    # Existing search and flag filters still narrow the missing-either set.
    page.locator(".vf-search input").fill("hawk")
    _wait_total(page, 2)
    # The open suggestion list covers the start of the quick filter row.
    page.locator(".vf-search input").press("Escape")
    expect(page.locator(".vf-search-suggest")).to_be_hidden()
    page.locator('.vf-shortcuts [data-value="flagged"]').click()
    _wait_total(page, 0)
    page.locator('.vf-shortcuts [data-value="flagged"]').click()
    _wait_total(page, 2)
    page.locator(".vf-search input").fill("")
    _wait_total(page, 4)

    species.click()
    _wait_total(page, 3)
    expect(species).to_have_attribute("aria-pressed", "false")
    expect(location).to_have_attribute("aria-pressed", "true")
    expect(page.locator(".vf-missing-hint")).to_be_hidden()
    location.click()
    _wait_total(page, 5)


@pytest.mark.parametrize("grouped", [False, True])
def test_missing_shortcuts_preserve_multiple_existing_clauses(live_server, page, grouped):
    """Adding a shortcut must not reduce missing-both rules to missing-either."""
    db = live_server["db"]
    photos = live_server["data"]["photos"]
    place = db.keywords.add("City Park", kw_type="location")
    keyword_tagging.tag_photo(db, photos[0], place)
    keyword_tagging.tag_photo(db, photos[1], place)
    db.commit()
    _open_browse(page, live_server)
    missing_species = {"field": "has_species", "op": "is", "value": 0}
    original = {"mode": "all", "rules": [
        {"mode": "any", "rules": [missing_species]} if grouped else missing_species,
        {"field": "has_location_keyword", "op": "is", "value": 0},
    ]}
    page.evaluate("rules => VireoFilter.loadExpression(rules)", original)
    _wait_total(page, 2)
    species = page.locator('.vf-shortcuts [data-field="has_species"]')
    location = page.locator('.vf-shortcuts [data-field="has_location_keyword"]')
    expect(species).to_have_attribute("aria-pressed", "false")
    expect(location).to_have_attribute("aria-pressed", "false")
    location.click()
    expect(location).to_have_attribute("aria-pressed", "true")
    species.click()
    expect(species).to_have_attribute("aria-pressed", "true")
    assert original in page.evaluate("VireoFilter.getUserRules().rules")
    _wait_total(page, 2)
    # The added shortcut must also remain removable without changing the base.
    location.click()
    species.click()
    expect(location).to_have_attribute("aria-pressed", "false")
    expect(species).to_have_attribute("aria-pressed", "false")
    assert page.evaluate("VireoFilter.getUserRules()") == original
    _wait_total(page, 2)


@pytest.mark.parametrize("mode", ["any", "none"])
@pytest.mark.parametrize("field,value,selector", [
    ("flag", "flagged", '.vf-shortcuts [data-value="flagged"]'),
    ("color_label", "red", '.vf-quick-colors [data-color="red"]'),
])
def test_enum_shortcuts_preserve_advanced_root(live_server, page, mode, field, value, selector):
    """An OR/NOT leaf must not look like a selected narrowing shortcut."""
    db = live_server["db"]
    photo_id = live_server["data"]["photos"][0]
    if field == "flag":
        db.photo_review.set_flag(photo_id, value)
        db.commit()
    else:
        db.photo_labels.set(photo_id, value)
        db.commit()
    _open_browse(page, live_server)
    original = {"mode": mode, "rules": [
        {"field": field, "op": "is", "value": value},
        {"field": "filename", "op": "is", "value": "hawk2.jpg"},
    ]}
    page.evaluate("rules => VireoFilter.loadExpression(rules)", original)
    _wait_total(page, 2 if mode == "any" else 3)
    if field == "color_label":
        page.locator(".vf-filters-btn").click()
    button = page.locator(selector)
    expect(button).not_to_have_class("active")
    button.click()
    _wait_total(page, 1 if mode == "any" else 0)
    expect(button).to_have_class("active")
    button.click()
    _wait_total(page, 2 if mode == "any" else 3)
    expect(button).not_to_have_class("active")
    assert page.evaluate("VireoFilter.getUserRules()") == original


def test_missing_tag_shortcuts_restore_pause_and_clear(live_server, page):
    _open_browse(page, live_server)
    species = page.locator('.vf-shortcuts [data-field="has_species"]')
    location = page.locator('.vf-shortcuts [data-field="has_location_keyword"]')
    species.click()
    _wait_total(page, 3)
    location.click()
    _wait_total(page, 5)
    page.reload()
    page.wait_for_function("VireoFilter.isReady()")
    expect(species).to_have_attribute("aria-pressed", "true")
    expect(location).to_have_attribute("aria-pressed", "true")
    page.locator(".vf-mute").click()
    expect(page.locator(".vf-shortcuts")).to_have_class("vf-shortcuts muted")
    page.locator(".vf-mute").click()
    page.locator(".vf-chip-x").click()
    expect(species).to_have_attribute("aria-pressed", "false")
    expect(location).to_have_attribute("aria-pressed", "false")
    _wait_total(page, 5)


def test_quick_search_is_single_replaceable_clause(live_server, page):
    _open_browse(page, live_server)
    search = page.locator(".vf-search input")
    # Partial text filters live; no Enter or suggestion click is required.
    search.fill("haw")
    _wait_total(page, 3)
    search.fill("rob")
    _wait_total(page, 2)
    chips = page.evaluate("document.querySelector('.vf-chips').textContent")
    assert "rob" in chips and "haw" not in chips


def test_clear_cancels_pending_live_search_debounce(live_server, page):
    """Clear during the debounce must not silently reinstate the typed text.

    Regression for Codex review r3791783342: the 150 ms `quickSearchTimer`
    from an in-progress live-search keystroke used to fire after `.vf-clear`
    reset the state, silently reinstalling the search after the UI reported
    "Filters cleared."
    """
    _open_browse(page, live_server)
    # Establish an active filter so `.vf-clear` is visible in the top bar.
    page.click(".vf-filters-btn")
    page.click('.vf-quick-rating .vf-star[data-rating="4"]')
    _wait_total(page, 1)
    page.click(".vf-done")

    search = page.locator(".vf-search input")
    search.fill("haw")
    # Click Clear before the 150 ms debounce fires; the pending timer must
    # be cancelled, not left to overwrite the just-cleared state.
    page.click(".vf-clear")
    page.wait_for_timeout(400)
    assert not page.evaluate("VireoFilter.hasFilters()")
    assert search.input_value() == ""
    _wait_total(page, 5)


def test_pause_resume_with_backslash(live_server, page):
    _open_browse(page, live_server)
    page.click(".vf-filters-btn")
    page.click('.vf-quick-rating .vf-star[data-rating="4"]')
    _wait_total(page, 1)
    page.click(".vf-done")

    page.keyboard.press("\\")
    _wait_total(page, 5)
    note = page.inner_text(".vf-paused-note")
    assert "Filters paused" in note
    page.wait_for_function(
        "document.querySelector('.vf-paused-note').textContent.includes('1 would match')",
        timeout=8000,
    )
    chips_row_class = page.get_attribute(".vf-chip-row", "class")
    assert "muted" in chips_row_class

    page.keyboard.press("\\")
    _wait_total(page, 1)
    assert page.locator(".vf-paused-note").is_hidden()


def test_rule_builder_typeahead_counts_and_pick(live_server, page):
    _open_browse(page, live_server)
    page.click(".vf-filters-btn")
    page.click(".vf-add-filter")
    page.fill(".vf-field-search", "species")
    page.click('[data-add-field="species"]')
    page.locator('[data-action="op"]').select_option("contains")
    page.wait_for_timeout(400)
    value_input = page.locator('.vf-rule-tree [data-suggest="1"]')
    value_input.click()
    page.wait_for_selector(".vf-suggest .vf-value-option", timeout=8000)
    options = page.locator(".vf-suggest .vf-value-option")
    texts = [options.nth(i).inner_text() for i in range(options.count())]
    assert any("Red-tailed Hawk" in t for t in texts)
    assert all(any(ch.isdigit() for ch in t) for t in texts), texts
    # Pick the hawk option (typeahead narrows first).
    value_input.type("red", delay=30)
    page.wait_for_timeout(600)
    page.locator(".vf-suggest .vf-value-option").first.click()
    _wait_total(page, 1)
    chips = page.evaluate("document.querySelector('.vf-chips').textContent")
    assert "Species contains Red-tailed Hawk" in chips


def test_filter_state_persists_across_reload(live_server, page):
    _open_browse(page, live_server)
    search = page.locator(".vf-search input")
    search.fill("hawk")
    search.press("Enter")
    _wait_total(page, 3)
    page.wait_for_timeout(1200)  # persist debounce

    page.reload()
    page.wait_for_selector("#vireoFilterBar", timeout=15000)
    _wait_total(page, 3, timeout=15000)
    chips = page.evaluate("document.querySelector('.vf-chips').textContent")
    assert "hawk" in chips


def test_visual_strength_control_and_popover_row(live_server, page):
    page.goto(live_server["url"] + "/review?classic=1")
    page.wait_for_function("VireoFilter.isReady()")
    page.evaluate("VireoFilter.visualSearch('a hawk in flight')")
    page.wait_for_selector(".vf-chip.visual", timeout=8000)
    page.click(".vf-filters-btn")
    row = page.locator(".vf-visual-row")
    assert row.is_visible()
    assert "a hawk in flight" in row.inner_text()
    page.click('.vf-visual-strength [data-strength="strict"]')
    page.wait_for_timeout(400)
    assert page.evaluate("VireoFilter.getVisual().strength") == "strict"
    page.click('.vf-visual-row [data-action="visual-remove"]')
    page.wait_for_function("!VireoFilter.getVisual()", timeout=8000)


def test_extension_picker_multiple_formats_and_saved_values(live_server, page):
    db = live_server["db"]
    photo_ingest.add_photo(db, folder_id=live_server["data"]["folders"][0], filename="raw.nef",
                 extension=".nef", file_size=1000, file_mtime=1.0)
    db.conn.commit()
    _open_browse(page, live_server)
    page.click(".vf-filters-btn")
    page.click(".vf-add-filter")
    page.click('[data-add-field="extension"]')
    picker = page.locator(".vf-extension-picker")
    expect(picker.locator('input[type="text"]')).to_have_count(0)
    jpg = picker.get_by_role("checkbox", name="JPG", exact=True)
    nef = picker.get_by_role("checkbox", name="NEF", exact=True)
    jpg.check()
    _wait_total(page, 5)
    nef.check()
    _wait_total(page, 6)
    expect(jpg).to_be_checked()
    expect(nef).to_be_checked()
    picker.get_by_role("button", name="Remove JPG", exact=True).click()
    _wait_total(page, 1)
    expect(jpg).not_to_be_checked()
    # Keyboard selection remains on the format that was toggled after render.
    nef.focus()
    page.keyboard.press("Space")
    expect(nef).not_to_be_checked()
    _wait_total(page, 6)
    nef.press("Space")
    expect(nef).to_be_checked()
    page.locator('[data-action="op"]').select_option("not_in")
    _wait_total(page, 5)
    # Switching operator uses a single choice without rewriting its value.
    page.locator('[data-action="op"]').select_option("is")
    _wait_total(page, 1)
    expect(picker.get_by_role("radio", name="NEF", exact=True)).to_be_checked()
    picker.get_by_role("radio", name="JPG", exact=True).check()
    _wait_total(page, 5)
    page.locator('[data-action="op"]').select_option("is not")
    _wait_total(page, 1)

    # A saved format absent from the library stays visible and removable.
    page.evaluate("""() => VireoFilter.loadExpression({mode: 'all', rules: [
        {field: 'extension', op: 'in', value: ['.JPG', '.dng']}
    ]})""")
    _wait_total(page, 5)
    expect(picker.get_by_role("checkbox", name="JPG", exact=True)).to_have_count(1)
    expect(picker.get_by_role("checkbox", name="JPG", exact=True)).to_be_checked()
    expect(picker.get_by_role("checkbox", name="DNG", exact=True)).to_be_checked()
    picker.get_by_role("button", name="Remove JPG", exact=True).click()
    page.reload()
    page.wait_for_function("VireoFilter.isReady()")
    page.click(".vf-filters-btn")
    expect(picker.get_by_role("checkbox", name="DNG", exact=True)).to_be_checked()
    expect(picker.get_by_role("checkbox", name="JPG", exact=True)).not_to_be_checked()


def test_extension_picker_saved_case_keeps_keyboard_focus(live_server, page):
    _open_browse(page, live_server)
    page.evaluate("""() => VireoFilter.loadExpression({mode: 'all', rules: [
        {field: 'extension', op: 'in', value: ['.JPG']}
    ]})""")
    page.click(".vf-filters-btn")
    picker = page.locator(".vf-extension-picker")
    jpg = picker.get_by_role("checkbox", name="JPG", exact=True)
    expect(jpg).to_be_checked()
    expect(jpg).to_have_attribute("data-value", ".JPG")
    # Wait for workspace formats before removing the saved spelling.
    expect(picker).to_contain_text("Select one or more formats")
    jpg.focus()
    page.keyboard.press("Space")
    expect(jpg).not_to_be_checked()
    expect(jpg).to_have_attribute("data-value", ".jpg")
    idle(page)  # The grid must not take focus when its new results arrive.
    expect(jpg).to_be_focused()
    page.keyboard.press("Space")
    expect(jpg).to_be_checked()
    expect(jpg).to_be_focused()


@pytest.mark.parametrize("empty_workspace", [False, True])
def test_extension_picker_unavailable_chip_keeps_keyboard_focus(live_server, page, empty_workspace):
    if empty_workspace:
        page.route("**/api/photos/extensions",
                   lambda route: route.fulfill(json=[]))
    _open_browse(page, live_server)
    page.evaluate("""() => VireoFilter.loadExpression({mode: 'all', rules: [
        {field: 'extension', op: 'in', value: ['.dng']}
    ]})""")
    page.click(".vf-filters-btn")
    picker = page.locator(".vf-extension-picker")
    expect(picker).to_contain_text("Select one or more formats")
    remove = picker.get_by_role("button", name="Remove DNG", exact=True)
    remove.focus()
    page.keyboard.press("Enter")
    expect(remove).to_have_count(0)
    if empty_workspace:
        expect(picker).to_be_focused()
        expect(picker).to_contain_text("No file formats in this library.")
    else:
        jpg = picker.get_by_role("checkbox", name="JPG", exact=True)
        expect(jpg).to_be_focused()
        page.keyboard.press("Space")
        expect(jpg).to_be_checked()


@pytest.mark.parametrize("outcome", ["success", "failure", "empty"])
def test_extension_picker_keyboard_retry_keeps_focus(live_server, page, outcome):
    page.route("**/api/photos/extensions",
               lambda route: route.fulfill(status=500, json={"error": "Unavailable"}))
    _open_browse(page, live_server)
    page.click(".vf-filters-btn")
    page.click(".vf-add-filter")
    page.click('[data-add-field="extension"]')
    picker = page.locator(".vf-extension-picker")
    retry = picker.get_by_role("button", name="Retry")
    expect(retry).to_be_visible()
    page.unroute("**/api/photos/extensions")
    held = []
    page.route("**/api/photos/extensions", lambda route: held.append(route))
    retry.focus()
    page.keyboard.press("Enter")
    expect(picker.locator('.vf-extension-status')).to_contain_text("Loading formats")
    expect(picker.locator('.vf-extension-status')).to_be_focused()
    assert held, "retry did not request formats"
    if outcome == "failure":
        held[0].fulfill(status=500, json={"error": "Unavailable"})
        expect(retry).to_be_focused()
    else:
        values = [".jpg"] if outcome == "success" else []
        held[0].fulfill(json=values)
        if outcome == "success":
            jpg = picker.get_by_role("checkbox", name="JPG", exact=True)
            expect(jpg).to_be_focused()
            page.keyboard.press("Space")
            expect(jpg).to_be_checked()
        else:
            expect(picker).to_be_focused()
            expect(picker).to_contain_text("No file formats in this library.")


def test_extension_picker_load_failure_retry_and_empty_workspace(live_server, page):
    page.route("**/api/photos/extensions",
               lambda route: route.fulfill(status=500, json={"error": "Unavailable"}))
    _open_browse(page, live_server)
    page.click(".vf-filters-btn")
    page.click(".vf-add-filter")
    page.click('[data-add-field="extension"]')
    picker = page.locator(".vf-extension-picker")
    expect(picker).to_contain_text("Could not load formats")
    page.unroute("**/api/photos/extensions")
    picker.get_by_role("button", name="Retry").click()
    expect(picker.get_by_role("checkbox", name="JPG", exact=True)).to_be_visible()
    page.click(".vf-done")
    page.route("**/api/photos/extensions",
               lambda route: route.fulfill(json=[]))
    page.click(".vf-filters-btn")
    expect(picker).to_contain_text("No file formats in this library.")
