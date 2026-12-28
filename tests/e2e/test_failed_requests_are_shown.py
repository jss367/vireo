"""A request that fails must leave a message where the user is looking."""

import pytest
from playwright.sync_api import expect


def _fail(page, pattern, message="Scratch disk is full"):
    page.route(pattern, lambda route: route.fulfill(
        status=500, content_type="application/json", body='{"error": "%s"}' % message,
    ))


@pytest.mark.parametrize("path, pattern, element, text", [
    ("/settings", "**/api/system/info", "#deviceDetail", "Could not check: Scratch disk is full"),
    ("/settings", "**/api/exiftool/status", "#exiftoolStatus", "Could not check"),
    ("/settings", "**/api/labels/taxon-groups", "#taxonCheckboxes", "Could not load the wildlife groups"),
    ("/settings", "**/api/labels/observation-filters", "#observationFilterRadios",
     "Could not load the observation filters"),
    ("/storage", "**/api/embedding-cache", "#embeddingCacheCount", "could not be read"),
    ("/pipeline", "**/api/models", "#modelPicker", "Could not load the models"),
    ("/pipeline", "**/api/labels", "#labelsPicker", "Could not load the species lists"),
])
def test_failed_page_load_says_so_in_place(live_server, page, path, pattern, element, text):
    _fail(page, pattern)
    page.goto(live_server["url"] + path)
    expect(page.locator(element)).to_contain_text(text)


@pytest.mark.parametrize("path, pattern", [
    ("/review", "**/api/dashboard/options"),
    ("/cull", "**/api/dashboard/options"),
    ("/logs", "**/api/logs/recent?count=500"),
])
def test_failed_page_load_shows_a_message(live_server, page, path, pattern):
    _fail(page, pattern)
    page.goto(live_server["url"] + path)
    expect(page.locator(".notification-toast", has_text="Scratch disk is full").first).to_be_visible()


def test_failed_wildlife_change_shows_a_message(live_server, page):
    _fail(page, "**/api/photos/*/wildlife_excluded")
    page.goto(live_server["url"] + "/browse")
    page.locator("#grid > .grid-card").first.click()
    page.locator("#detailWildlifeExcluded").click()
    expect(page.locator(".notification-toast")).to_contain_text(
        "Could not update wildlife classification: Scratch disk is full")
