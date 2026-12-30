"""The primary grid owns each remaining Browse operation and old links."""

from urllib.parse import parse_qs, urlsplit

import pytest
from playwright.sync_api import expect

from e2e.library_requests import targets
from e2e.test_library_round_trips import _check, _home


def test_show_selection_keeps_the_underlying_view(live_server, page):
    cards = _home(live_server, page)
    ids = _check(cards)
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Show only selected photos").click()
    expect(cards).to_have_count(2)
    assert sorted(cards.evaluate_all("rows => rows.map(row => Number(row.dataset.photo))")) == sorted(ids)
    assert sorted(targets(page)) == sorted(ids)
    page.locator("#filterChips button").first.click()
    expect(cards).to_have_count(3)
    expect(page.locator("#findPhotos")).to_have_value("hawk")


@pytest.mark.parametrize("mode,label", [("", "Name locations from GPS"), ("time", "Group missing GPS by time")])
def test_location_review_receives_only_checked_photos(live_server, page, mode, label):
    cards = _home(live_server, page)
    ids = _check(cards)
    if mode:
        page.locator("#actionMenu").click()
    else:
        cards.first.click(button="right")
    page.get_by_role("menuitem", name=label).click()
    page.wait_for_url("**/locations/review?**")
    params = parse_qs(urlsplit(page.url).query)
    assert params["source"] == ["selection"]
    assert params.get("mode", [""]) == [mode]
    key = f"vireoLocationReview:{live_server['db'].catalog_key}:" + params["selection"][0]
    stored = page.evaluate("key => JSON.parse(sessionStorage.getItem(key))", key)
    assert sorted(stored["photo_ids"]) == sorted(ids)
    page.go_back()
    expect(page.locator(".lv-card input:checked")).to_have_count(2)


def test_hide_offline_filters_before_select_all_and_returns(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][0],))
    page.goto(live_server["url"] + "/browse")
    expect(page.locator(".lv-card[data-offline]")).to_have_count(3)
    page.get_by_label("Hide offline photos").check()
    expect(page.locator(".lv-card")).to_have_count(2)
    expect(page.locator(".lv-card[data-offline]")).to_have_count(0)
    page.locator(".lv-card button").first.press("ControlOrMeta+a")
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    assert sorted(targets(page)) == sorted(live_server["data"]["photos"][3:])
    page.locator("#onlineOnly").uncheck()
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page.locator(".lv-card input:checked")).to_have_count(2)


def test_inspector_analysis_follows_filtered_membership(live_server, page):
    _home(live_server, page)
    summary = page.get_by_text("Analysis coverage · available photos", exact=True)
    summary.click()
    expect(summary.locator("..").locator("dd").first).to_have_text("3")
    expect(summary.locator("..")).to_contain_text("Eye focus")
    expect(summary.locator("..")).to_contain_text("Detection checked")


def test_legacy_photo_link_stays_inside_its_folder(live_server, page):
    folder = live_server["data"]["folders"][0]
    photo = live_server["data"]["photos"][0]
    page.goto(live_server["url"] + f"/browse?folder_id={folder}&photo_id={photo}")
    expect(page.locator("#viewDialog")).to_have_attribute("data-photo-id", str(photo))
    expect(page.locator(".lv-card")).to_have_count(3)
    assert urlsplit(page.url).path == "/library"


def test_every_folder_offline_is_distinct_from_an_empty_library(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing'")
    page.goto(live_server["url"] + "/browse")
    expect(page.locator(".lv-card[data-offline]")).to_have_count(5)
    expect(page.locator("#coverage")).to_contain_text("5 photos · 0 available · 5 offline")
    page.get_by_label("Hide offline photos").check()
    expect(page.locator(".lv-card")).to_have_count(0)
    page.get_by_label("Hide offline photos").uncheck()
    expect(page.locator(".lv-card[data-offline]")).to_have_count(5)


def test_legacy_batch_link_revalidates_selection_and_rejects_expired_keys(live_server, page):
    cards = _home(live_server, page)
    ids = _check(cards)
    page.evaluate("""ids => sessionStorage.setItem('vireo.browse.transfer', JSON.stringify({
      key: 'batch', scope: history.state.scope, ids, action: 'grid',
    }))""", ids)
    page.goto(live_server["url"] + "/browse?library_selection=batch")
    expect(cards).to_have_count(len(ids))
    assert sorted(targets(page)) == sorted(ids)
    page.goto(live_server["url"] + "/browse?library_selection=expired")
    expect(page.locator("#viewError")).to_contain_text("expired")
    expect(cards).to_have_count(0)
