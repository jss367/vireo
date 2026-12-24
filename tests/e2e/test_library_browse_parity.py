"""Exercise the Browse controls on the Library landing page with real catalog queries."""

from playwright.sync_api import expect
from services import keyword_tagging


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
    cards, search = _open(live_server, page)
    page.locator("#viewAxes summary", has_text="Places").click()
    page.locator('#viewAxes [data-row="place:br"]').press("Enter")
    expect(cards).to_have_count(2)
    page.keyboard.press("ControlOrMeta+f")
    expect(search).to_be_focused()
    search.fill("swallow tailed humm")
    expect(cards).to_have_count(1)
    expect(cards.first).to_contain_text("hawk1.jpg")
    search.fill("swallow-tailed humm")
    search.press("Enter")
    expect(cards).to_have_count(1)
    search.fill('"swallow tailed humm"')
    expect(cards).to_have_count(0)
    search.fill("swallow tailed humm")
    expect(cards).to_have_count(1)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("Hummingbirds in Brazil")
    page.get_by_text("Save new live view").click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Hummingbirds in Brazil")
    link = page.url
    page.locator("#navPhotoView").select_option("0")
    expect(cards).to_have_count(5)
    expect(search).to_have_value("")
    page.goto(link)
    expect(cards).to_have_count(1)
    expect(search).to_have_value("swallow tailed humm")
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


def test_details_grid_receives_only_the_selected_photos(live_server, page):
    cards, _ = _open(live_server, page)
    cards.first.locator("input").check()
    cards.nth(2).locator("input").check()
    chosen = cards.evaluate_all("cards => [cards[0].dataset.photo, cards[2].dataset.photo]")
    cards.first.click(button="right")
    page.locator(".vireo-ctx-menu").get_by_text("Add Keyword…", exact=True).click()
    expect(page.locator("#batchKeywordInput")).to_be_visible()
    expect(page.locator("#batchKeywordTitle")).to_contain_text("2 photos")
    expect(page.locator(".grid-card.selected")).to_have_count(2)
    assert sorted(page.locator(".grid-card").evaluate_all("cards => cards.map(c => c.dataset.id)")) == sorted(chosen)
    page.go_back()
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    assert sorted(page.locator(".lv-card:has(input:checked)").evaluate_all("cards => cards.map(c => c.dataset.photo)")) == sorted(chosen)


def test_details_grid_carries_active_filters_without_creating_a_collection(live_server, page):
    cards, search = _open(live_server, page)
    search.fill("red tailed hawk")
    expect(cards).to_have_count(3)
    page.locator("#viewFilter").select_option(label="Four stars and up")
    expect(cards).to_have_count(1)
    page.locator("#detailsView").click()
    expect(page.locator(".grid-card")).to_have_count(1)
    expect(page.locator(".grid-card")).to_have_attribute("data-id", str(live_server["data"]["photos"][0]))
    page.go_back()
    expect(cards).to_have_count(1)
    expect(search).to_have_value("red tailed hawk")


def test_library_honors_browse_card_and_thumbnail_settings(live_server, page):
    db = live_server["db"]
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
    expect(cards).to_contain_text("JPG")
    expect(cards).to_contain_text("★ 4")
    expect(cards.locator("button")).to_have_accessible_name("hawk1.jpg")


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
