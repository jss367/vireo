"""Exercise the Browse controls on the Library landing page with real catalog queries."""

import re

from playwright.sync_api import expect
from services import keyword_tagging

from e2e.library_filters import add_rating_filter
from e2e.stack_seed import seed_browse_stack


def _open(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    return cards, page.get_by_role("searchbox", name="Search photos")


def test_library_species_search_and_saved_place(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    with db.transaction():
        species = db.keywords.add("Swallow-tailed hummingbird", is_species=True)
        for pid in (ids[0], ids[2]):
            keyword_tagging.tag_photo(db, pid, species)
        db.conn.execute("INSERT INTO keywords (id,name,type,place_id) VALUES (501,'Brazil','location','br')")
        db.conn.executemany("INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,501)", [(ids[0],), (ids[3],)])
    import config

    config.save({**config.load(), "setup_complete": True})
    page.goto(live_server["url"] + "/")
    page.wait_for_url("**/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    search = page.get_by_role("searchbox", name="Search photos")
    page.locator("#viewAxes summary", has_text="Places").click()
    page.locator('#viewAxes [data-row="place:br"]').press("Enter")
    expect(cards).to_have_count(2)
    page.keyboard.press("ControlOrMeta+f")
    expect(search).to_be_focused()
    search.fill("swallow tailed humm")
    expect(cards).to_have_count(0)
    search.fill("swallow tailed humm*")
    expect(cards).to_have_count(1)
    expect(cards.first).to_contain_text("hawk1.jpg")
    search.fill("swallow-tailed humm*")
    search.press("Enter")
    expect(cards).to_have_count(1)
    search.fill('"swallow tailed humm"')
    expect(cards).to_have_count(0)
    search.fill("swallow tailed humm*")
    expect(cards).to_have_count(1)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("Hummingbirds in Brazil")
    page.get_by_role("button", name="Save new live view", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Hummingbirds in Brazil")
    link = page.url
    page.locator("#navPhotoView").select_option("0")
    expect(cards).to_have_count(5)
    expect(search).to_have_value("")
    page.goto(link)
    expect(cards).to_have_count(1)
    expect(search).to_have_value("swallow tailed humm*")
    page.locator(".vf-chip-x").click()
    expect(cards).to_have_count(2)


def test_library_live_search_error_pause_and_keywords(live_server, page):
    cards, search = _open(live_server, page)
    search.fill("(hawk OR robin) NOT hawk2")
    expect(cards).to_have_count(4)
    search.fill("hawk OR (")
    search.press("Enter")
    expect(search).to_have_attribute("aria-invalid", "true")
    expect(page.locator(".vf-search-error")).to_be_visible()
    expect(cards).to_have_count(4)
    search.fill("hawk")
    expect(cards).to_have_count(3)
    expect(page.locator(".vf-search-error")).to_be_hidden()
    page.locator(".vf-search-scope").click()
    expect(cards).to_have_count(1)
    page.reload()
    expect(cards).to_have_count(1)
    expect(page.locator(".vf-search-scope")).to_have_attribute("aria-pressed", "true")
    page.locator(".vf-mute").click()
    expect(cards).to_have_count(5)
    page.locator(".vf-mute").click()
    expect(cards).to_have_count(1)
    page.locator(".vf-clear").click()
    expect(cards).to_have_count(5)
    page.locator(".vf-filters-btn").click()
    page.locator('.vf-quick-rating [data-rating="4"]').click()
    expect(cards).to_have_count(1)
    expect(cards.first).to_contain_text("hawk1.jpg")


def test_compare_and_review_shortcuts_follow_the_sorted_library(live_server, page):
    cards, _ = _open(live_server, page)
    page.locator("#viewSort").select_option("name_desc")
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
    expect(cards.first).to_contain_text("robin2.jpg")
    order = cards.evaluate_all("cards => cards.map(c => Number(c.dataset.photo))")
    cards.first.locator("button").focus()
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator(".lv-card input:checked")).to_have_count(5)
    page.keyboard.press("c")
    expect(page.locator("#browseCompareOverlay")).to_be_visible()
    expect(page.locator("#browseCompareImgA")).to_have_attribute("data-photo-id", str(order[0]))
    page.keyboard.press("ArrowRight")
    expect(page.locator("#browseCompareImgA")).to_have_attribute("data-photo-id", str(order[1]))
    page.keyboard.press("6")
    page.keyboard.press("Escape")
    expect(page.locator("#browseCompareOverlay")).to_be_hidden()
    expect(page.locator(".lv-card input:checked")).to_have_count(5)
    assert not live_server["db"].photo_labels.get_for_photos(order)
    page.keyboard.press("Escape")
    cards.first.locator("input").check()
    cards.nth(2).locator("input").check()
    page.keyboard.press("6")
    expect(page.locator(".lv-card small", has_text="red label")).to_have_count(2)
    assert live_server["db"].photo_labels.get_for_photos(order) == {order[0]: "red", order[2]: "red"}
    page.keyboard.press("ControlOrMeta+z")
    expect(page.locator(".lv-card small", has_text="red label")).to_have_count(0)
    assert not live_server["db"].photo_labels.get_for_photos(order)


def _apply_keyword(live_server, page, targets):
    panel = page.locator("#dialogBody")
    expect(panel.locator("h2")).to_contain_text(f"{len(targets)} photo")
    panel.get_by_label("Add keyword").fill("Field notes")
    with page.expect_response("**/api/batch/keyword") as response:
        panel.get_by_role("button", name="Add", exact=True).click()
    assert response.value.ok
    expect(page.locator("#viewDialog")).to_be_hidden()
    rows = live_server["db"].conn.execute(
        "SELECT photo_id FROM photo_keywords p JOIN keywords k ON p.keyword_id=k.id WHERE k.name='Field notes'"
    )
    assert sorted(str(row[0]) for row in rows) == sorted(targets)
    expect(page).to_have_url(live_server["url"] + "/library")


def test_keyword_dialog_edits_only_the_selected_photos(live_server, page):
    cards, _ = _open(live_server, page)
    cards.first.locator("input").check()
    cards.nth(2).locator("input").check()
    chosen = cards.evaluate_all("cards => [cards[0].dataset.photo, cards[2].dataset.photo]")
    cards.first.click(button="right")
    page.locator(".vireo-ctx-menu").get_by_text("Add keyword…", exact=True).click()
    _apply_keyword(live_server, page, chosen)
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    assert sorted(page.locator(".lv-card:has(input:checked)").evaluate_all("cards => cards.map(c => c.dataset.photo)")) == sorted(chosen)


def _choose_compare_action(page, action):
    checked = page.locator(".lv-card:has(input:checked)")
    expect(checked).to_have_count(2)
    first_id = checked.first.get_attribute("data-photo")
    checked.first.locator("button").focus()
    page.keyboard.press("c")
    compared = page.locator("#browseCompareImgA")
    expect(page.locator("#browseCompareOverlay")).to_be_visible()
    # The overlay opens before both photo records have loaded.
    expect(compared).to_have_attribute("data-photo-id", first_id)
    compared.click(button="right")
    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name=action, exact=True).click()
    return first_id


def test_compare_menu_keyword_targets_only_the_clicked_photo(live_server, page, export_originals):
    cards, _ = _open(live_server, page)
    cards.first.locator("input").check()
    cards.nth(2).locator("input").check()
    clicked = _choose_compare_action(page, "Add keyword…")
    _apply_keyword(live_server, page, [clicked])
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Add keyword…", exact=True).click()
    expect(page.locator("#dialogBody h2")).to_contain_text("2 photos")


def _open_with_two_four_star_photos(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.photo_review.set_rating(live_server["data"]["photos"][1], 4)
    cards, _ = _open(live_server, page)
    return cards


def test_compare_menu_rating_reconciles_the_filtered_library(live_server, page, export_originals):
    cards = _open_with_two_four_star_photos(live_server, page)
    page.locator(".vf-filters-btn").click()
    page.locator('.vf-quick-rating [data-rating="4"]').click()
    expect(cards).to_have_count(2)
    cards.first.locator("button").focus()
    page.keyboard.press("ControlOrMeta+a")
    lowered = _choose_compare_action(page, "Rate 1 star")
    page.keyboard.press("Escape")
    expect(page.locator("#browseCompareOverlay")).to_be_hidden()
    expect(cards).to_have_count(1)
    kept = cards.first.get_attribute("data-photo")
    assert kept != lowered
    checked = page.locator(".lv-card:has(input:checked)").evaluate_all("cards => cards.map(c => c.dataset.photo)")
    assert checked in ([], [kept])


def test_compare_menu_flag_reconciles_the_filtered_library(live_server, page, export_originals):
    cards = _open_with_two_four_star_photos(live_server, page)
    page.evaluate(
        "VireoFilter.loadExpression({mode: 'all', rules: ["
        "  {field: 'rating', op: '>=', value: 4},"
        "  {field: 'flag', op: 'in', value: ['none', 'flagged']}]})"
    )
    expect(cards).to_have_count(2)
    cards.first.locator("button").focus()
    page.keyboard.press("ControlOrMeta+a")
    rejected = _choose_compare_action(page, "Reject photo immediately")
    page.keyboard.press("Escape")
    expect(page.locator("#browseCompareOverlay")).to_be_hidden()
    expect(cards).to_have_count(1)
    kept = cards.first.get_attribute("data-photo")
    assert kept != rejected
    checked = page.locator(".lv-card:has(input:checked)").evaluate_all("cards => cards.map(c => c.dataset.photo)")
    assert rejected not in checked


def test_photo_details_keep_active_filters_without_opening_a_second_grid(live_server, page):
    cards, search = _open(live_server, page)
    search.fill("red tailed hawk")
    expect(cards).to_have_count(3)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    cards.first.click(button="right")
    page.get_by_role("menuitem", name="Details and metadata…").click()
    expect(page.locator("#dialogBody")).to_contain_text("hawk1.jpg")
    expect(page.locator("#dialogBody .li-sidecar")).to_be_visible()
    page.locator("#closeViewDialog").click()
    expect(cards).to_have_count(1)
    expect(search).to_have_value("red tailed hawk")


def test_library_honors_browse_card_and_thumbnail_settings(live_server, page):
    db = live_server["db"]
    photo = live_server["data"]["photos"][0]
    db.photo_review.set_flag(photo, "flagged")
    db.set_photo_location(photo, db.get_or_create_text_location("Meadow Trail"))
    db.catalog_settings.update(db.catalog_key, config_overrides={
        "browse_thumb_default": 270,
        "browse_card_fields": ["species", "rating", "extension", "capture_date", "file_size"],
    })
    db.commit()
    cards, search = _open(live_server, page)
    expect(page.locator("#viewSize")).to_have_value("270")
    expect(cards.locator("strong")).to_have_count(0)
    search.fill("hawk1")
    expect(cards).to_have_count(1)
    expect(cards).to_contain_text("Red-tailed Hawk")
    expect(cards).not_to_contain_text("Meadow Trail")
    expect(cards).to_contain_text("JPG")
    expect(cards).to_contain_text("★ 4")
    expect(cards.locator("small")).not_to_contain_text("Pick")
    expect(cards.locator("button")).to_have_accessible_name("hawk1.jpg")


def test_grid_flags_show_saved_and_live_decisions_beside_the_rating(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.photo_review.set_flag(live_server["data"]["photos"][0], "flagged")
    cards, _ = _open(live_server, page)
    card = cards.filter(has_text="hawk1.jpg")
    badge = card.locator(".lv-card-flag")
    page.get_by_role("slider", name="Thumbnail size").press("Home")
    page.evaluate("window.setTheme('vireo-gold')")
    expect(badge).to_contain_text("Picked")
    expect(badge).to_have_css("background-color", "rgb(46, 125, 50)")
    expect(badge).to_have_css("color", "rgb(255, 255, 255)")
    card.locator("button").press("x")
    expect(badge).to_contain_text("Rejected")
    expect(badge).to_have_css("background-color", "rgb(192, 57, 43)")
    expect(card.locator(".lv-card-rating")).to_have_text("★ 4")
    expect(card.locator("button")).to_have_accessible_name(re.compile("Rejected.*4 stars"))
    expect(card.locator("small")).to_contain_text("Red-tailed Hawk")
    page.evaluate("window.setTheme('vireo-dark')")
    expect(badge).to_have_css("background-color", "rgb(231, 76, 60)")
    expect(badge).to_have_css("color", "rgb(0, 0, 0)")
    card.locator("button").press("u")
    expect(badge).to_have_count(0)
    expect(card.locator("small")).not_to_contain_text("Rejected")
    expect(card.locator(".lv-card-rating")).to_have_text("★ 4")


def test_capture_time_fits_narrow_cards_with_long_species_and_stacks(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"][:3]
    place = "Estuário das Garças & Lagoa Norte"
    with db.transaction():
        db.set_photo_location(ids[0], db.get_or_create_text_location(place))
        species = db.keywords.add("Swallow-tailed hummingbird", is_species=True)
        keyword_tagging.tag_photo(db, ids[0], species)
    seed_browse_stack(db, ids)
    assert page.request.post(live_server["url"] + "/api/config", data={
        "browse_card_fields": ["filename", "flag", "species", "location_name", "capture_date"], "time_format": "12h",
    }).ok
    cards, _ = _open(live_server, page)
    page.get_by_role("slider", name="Thumbnail size").press("Home")

    def check_time(card):
        info = card.locator("small")
        expect(info.locator(".lv-card-flag")).to_contain_text("Picked")
        expect(info.locator(".lv-card-rating")).to_have_count(0)
        expect(info).to_contain_text("Swallow-tailed hummingbird")
        expect(info.locator(".lv-card-place")).to_contain_text(place)
        expect(info).to_have_attribute("title", re.compile(place))
        expect(info.locator("time")).to_have_text("2024-03-10 08:00 AM")
        # Ellipsized text is still in the DOM. Check the rendered bounds too.
        assert info.evaluate("""info => {
            const box = info.getBoundingClientRect();
            const place = info.querySelector('.lv-card-place').getBoundingClientRect();
            if (place.width <= 0 || place.right > box.right ||
                place.top < info.querySelector('.lv-card-details').getBoundingClientRect().bottom ||
                place.bottom > info.querySelector('time').getBoundingClientRect().top) return false;
            return ['.lv-card-flag', 'time'].every(selector => {
                const range = document.createRange();
                range.selectNodeContents(info.querySelector(selector));
                const text = range.getBoundingClientRect();
                return text.width > 0 && text.left >= box.left && text.right <= box.right &&
                    text.top >= box.top && text.bottom <= box.bottom;
            });
        }""")

    photo = cards.filter(has_text="hawk1.jpg")
    photo.locator("button").press("p")
    check_time(photo)
    page.locator("#viewStacks").check()
    stack = cards.filter(has=page.locator(".lv-stack"))
    toggle = stack.locator("summary")
    expect(toggle).to_have_text("Show 3 frames")
    expect(stack.locator("small")).not_to_contain_text("in stack")
    check_time(stack)
    toggle.click()
    expect(toggle).to_have_text("Hide 3 frames")
    check_time(stack.locator(".lv-frame").first)


def test_literal_chip_from_older_library_can_be_retried_without_rewriting_saved_view(live_server, page):
    url = live_server["url"]
    catalog = page.request.get(url + "/api/library/views").json()["catalog"]
    saved = page.request.post(url + "/api/library/views", data={
        "action": "create", "catalog": catalog, "name": "Existing filter",
        "view": {"version": 1, "source": {"kind": "library"},
                 "rules": [{"field": "metadata", "op": "contains", "value": "red tailed hawk"}]},
    }).json()
    page.goto(f"{url}/library?view={saved['id']}&catalog={catalog}")
    expect(page.locator("#viewResults")).to_contain_text("No matching photos")
    page.get_by_role("button", name="Search as separate words").click()
    expect(page.locator(".lv-card")).to_have_count(3)
    expect(page.locator("#findPhotos")).to_have_value("red tailed hawk")
    page.get_by_role("button", name="Reset saved view").click()
    expect(page.locator("#viewResults")).to_contain_text("No matching photos")


def test_details_keeps_offline_cards_read_only_and_declines_partial_action(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
    cards, _ = _open(live_server, page)
    cards.filter(has_text="hawk1.jpg").locator("input").check()
    cards.filter(has_text="robin1.jpg").locator("input").check()
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Add keyword…", exact=True).click()
    expect(page.locator("#dialogError")).to_contain_text("offline")
    expect(page.locator("#dialogBody").get_by_label("Add keyword")).to_be_hidden()
    page.locator("#closeViewDialog").click()
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    expect(cards).to_have_count(5)


def test_library_hands_checked_photos_to_burst_review(live_server, page):
    cards, _ = _open(live_server, page)
    cards.first.locator("input").check()
    cards.nth(2).locator("input").check()
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Review as a burst").click()
    expect(page.locator("#grmOverlay.open #grmTitle")).to_have_text("Review Selected Photos")
    expect(page.locator("#grmCount")).to_contain_text("unsorted")


def test_library_rank_command_preserves_selected_order(live_server, page):
    cards, _ = _open(live_server, page)
    page.locator("#viewSort").select_option("name_desc")
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
    expect(cards.first).to_contain_text("robin2.jpg")
    ids = cards.evaluate_all("cards => cards.slice(0,2).map(c => Number(c.dataset.photo))")
    cards.first.locator("input").check()
    cards.nth(1).locator("input").check()
    page.locator("#actionMenu").click()
    with page.expect_request("**/api/photos/best-batch", timeout=5000) as request:
        page.get_by_role("menuitem", name="Rank these photos").click()
    assert request.value.post_data_json["photo_ids"] == ids


def test_library_loads_filtered_grid_even_when_filter_controls_are_unavailable(live_server, page):
    cards, search = _open(live_server, page)
    search.fill("hawk1")
    expect(cards).to_have_count(1)
    held = []
    page.route("**/api/filters/fields", lambda route: held.append(route))
    page.reload()
    expect(cards).to_have_count(1)
    expect(cards.first).to_contain_text("hawk1.jpg")
    held[0].fulfill(status=503, json={"error": "Unavailable"})
    expect(page.get_by_role("button", name="Reload filters")).to_be_visible()
    expect(cards).to_have_count(1)
    expect(page.locator("#refinements")).to_contain_text("hawk1")


def test_dates_open_oldest_first_until_an_order_is_picked(live_server, page):
    cards, _ = _open(live_server, page)
    sort = page.locator("#viewSort")
    results = page.locator("#viewResults")
    expect(sort).to_have_value("date_desc")
    newest_first = cards.evaluate_all("cards => cards.map(c => c.dataset.photo)")

    page.locator("#viewAxes summary", has_text="Dates").click()
    page.locator('#viewAxes [data-row="2024"]').click()
    expect(sort).to_have_value("date")
    expect(results).to_have_attribute("aria-busy", "false")
    year = cards.evaluate_all("cards => cards.map(c => c.dataset.photo)")
    assert len(year) > 1
    assert year == [pid for pid in reversed(newest_first) if pid in year]

    # A picked order applies to every view, including after a reload.
    sort.select_option("name")
    page.locator("#allPhotos").click()
    expect(cards).to_have_count(5)
    expect(sort).to_have_value("name")
    page.reload()
    expect(cards).to_have_count(5)
    expect(sort).to_have_value("name")

    # Picking the order this view starts with returns each view to its own.
    sort.select_option("date_desc")
    expect(results).to_have_attribute("aria-busy", "false")
    page.reload()
    expect(cards).to_have_count(5)
    expect(page.get_by_label("Dates display")).to_be_visible()
    page.locator('#viewAxes [data-row="2024"]').click()
    expect(sort).to_have_value("date")
