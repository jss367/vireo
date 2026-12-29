"""Addresses other pages open the Library with, and the photos each one shows."""

import json
import re
from urllib.parse import quote

import pytest
from playwright.sync_api import expect
from services import keyword_tagging

HAWK = {"field": "species", "op": "in", "value": ["Red-tailed Hawk"]}


def _cards(page, count):
    expect(page.locator("#actionMenu")).to_have_js_property("inert", False)
    expect(page.locator(".lv-card")).to_have_count(count)


def _filters(rules):
    return quote(json.dumps({"root": {"mode": "all", "rules": rules}}))


@pytest.mark.parametrize("query,count,chip", [
    ("rating_min=4", 1, "Rating"),
    ("flag=none", 5, "Unflagged"),
    ("date_from=2024-06-01&date_to=2024-06-30", 2, "Capture"),
    ("location_status=none", 5, "GPS"),
    ("location_status=exif", 0, "GPS"),
    ("missing_gps=1", 5, "GPS"),
    ("filters=" + _filters([HAWK]), 1, "Red-tailed Hawk"),
])
def test_linked_filters_open_as_editable_filters(live_server, page, query, count, chip):
    page.goto(live_server["url"] + "/library?" + query)
    _cards(page, count)
    expect(page).to_have_url(live_server["url"] + "/library")
    expect(page.locator(".vf-chips")).to_contain_text(chip)
    # The filters came from the address, so a reload keeps them.
    page.reload()
    _cards(page, count)
    expect(page.locator(".vf-chips")).to_contain_text(chip)
    expect(page.locator("#filterChips button")).to_have_count(0)
    page.locator("#libraryFilters").get_by_role("button", name="Clear filters", exact=True).click()
    _cards(page, 5)


def test_a_linked_keyword_fills_the_search_box(live_server, page):
    page.goto(live_server["url"] + "/library?keyword=robin")
    _cards(page, 2)
    expect(page.locator("#findPhotos")).to_have_value("robin")


def test_a_linked_folder_and_collection_narrow_the_same_view(live_server, page):
    db, data = live_server["db"], live_server["data"]
    photos = data["photos"]
    collection = db.collections.add("Two", json.dumps([{"field": "photo_ids", "value": [photos[0], photos[3]]}]))
    db.commit()
    page.goto(f"{live_server['url']}/library?folder_id={data['folders'][1]}")
    _cards(page, 2)
    page.goto(f"{live_server['url']}/library?collection_id={collection}")
    _cards(page, 2)
    page.goto(f"{live_server['url']}/library?folder_id={data['folders'][1]}&collection_id={collection}")
    _cards(page, 1)
    expect(page.locator(f'.lv-card[data-photo="{photos[3]}"]')).to_be_visible()


@pytest.mark.parametrize("query", [
    "filters=%7Bbroken", "filters=", "collection_id=x", "collection_id=0", "folder_id=-1", "collection_id=999999",
])
def test_an_unreadable_link_shows_an_error_and_no_photos(live_server, page, query):
    page.goto(live_server["url"] + "/library?" + query)
    expect(page.locator("#viewError")).to_be_visible()
    expect(page.locator(".lv-card")).to_have_count(0)
    page.locator("#allPhotos").click()
    _cards(page, 5)
    expect(page.locator("#viewError")).to_be_hidden()


def test_a_link_replaces_the_tab_view_and_back_returns(live_server, page):
    url = live_server["url"]
    page.goto(url + "/library?rating_min=4")
    _cards(page, 1)
    page.goto(url + "/keywords?classic=1")
    page.goto(url + "/library?keyword=robin")
    _cards(page, 2)
    expect(page.locator(".vf-chips")).not_to_contain_text("Rating")
    page.go_back()
    page.go_back()
    _cards(page, 1)
    expect(page.locator(".vf-chips")).to_contain_text("Rating")


def test_a_dashboard_total_opens_every_photo_instead_of_the_last_view(live_server, page):
    page.goto(live_server["url"] + "/library?rating_min=4")
    _cards(page, 1)
    page.goto(live_server["url"] + "/dashboard?classic=1")
    page.locator("#photoCount").click()
    page.wait_for_url("**/library")
    _cards(page, 5)


def test_assigning_a_location_from_the_map_notice(live_server, page):
    """The link opens the form on that photo, and saving gives it the place."""
    db, photo = live_server["db"], live_server["data"]["photos"][1]
    place = db.keywords.add("Laguna Lake", kw_type="location")
    db.commit()
    page.goto(f"{live_server['url']}/library?photo_id={photo}&photo_action=location")
    form = page.locator("#viewDialog")
    expect(form).to_contain_text("Add location to 1 photo")
    expect(form).to_contain_text("hawk2.jpg")
    form.get_by_label("Add location").fill("Laguna Lake")
    with page.expect_response(re.compile(r"/api/batch/location")) as saved:
        form.get_by_role("button", name="Set", exact=True).click()
    assert saved.value.ok
    expect(form).to_be_hidden()
    assert place in {row["id"] for row in db.photo_keywords.get_for_photos([photo])[photo]}


def test_replacing_a_location_asks_first(live_server, page):
    db, photo = live_server["db"], live_server["data"]["photos"][1]
    first = db.keywords.add("Laguna Lake", kw_type="location")
    db.keywords.add("Lake Hodges", kw_type="location")
    keyword_tagging.tag_photo(db, photo, first)
    db.commit()
    page.goto(f"{live_server['url']}/library?photo_id={photo}&photo_action=location")
    form = page.locator("#viewDialog")
    form.get_by_label("Add location").fill("Lake Hodges")
    form.get_by_role("button", name="Set", exact=True).click()
    question = page.get_by_role("dialog", name="Set “Lake Hodges” on this photo?")
    expect(question).to_be_visible()
    question.get_by_role("button", name="Cancel").click()
    assert [r["id"] for r in db.photo_keywords.get_for_photos([photo])[photo] if r["type"] == "location"] == [first]
