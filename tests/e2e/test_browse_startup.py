"""Photo startup, optional video controls and recovery from failed requests."""

import pytest
from playwright.sync_api import expect


def _select_media(page, value):
    page.wait_for_function("VireoFilter.isReady()")
    page.locator(".vf-filters-btn").click()
    page.get_by_label("Media type").select_option(value)
    page.locator(".vf-done").click()


def test_browse_with_older_video_controls(live_server, page):
    def older_markup(route):
        response = route.fetch()
        html = response.text()
        start = html.index('<div class="empty-state" id="noVideos"')
        end = html.index('</div>', start)
        route.fulfill(response=response, body=(
            html[:start] + '<div class="empty-state" id="noVideos" hidden>' + html[end:]
        ))

    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.route("**/browse", older_markup)
    page.goto(live_server["url"] + "/browse")
    photos = page.locator("#grid > .grid-card:visible")
    expect(photos).to_have_count(5)
    _select_media(page, "videos")
    expect(page.locator("#noVideos")).to_contain_text("No videos in this workspace")
    _select_media(page, "photos")
    expect(photos).to_have_count(5)
    assert not errors


def test_unavailable_video_module_leaves_photos_usable(live_server, context):
    # A plain page avoids the test fixture's automatic import of every module.
    page = context.new_page()
    page.route("**/static/browse/videos.js", lambda route: route.abort())
    page.goto(live_server["url"] + "/browse")
    expect(page.locator("#grid > .grid-card:visible")).to_have_count(5)
    _select_media(page, "videos")
    expect(page.locator("#noVideos")).to_contain_text("Reload Browse")
    expect(page.locator("#scanVideos")).to_be_hidden()
    _select_media(page, "photos")
    page.locator(".grid-card").first.click()
    expect(page.locator("#batchBar")).to_be_visible()
    expect(page.locator("#browseStartupError")).to_be_hidden()


def test_pending_browse_request_is_not_a_startup_error(live_server, page):
    pending = []
    page.route("**/api/browse/init**", lambda route: pending.append(route))
    with page.expect_request("**/api/browse/init**"):
        page.goto(live_server["url"] + "/browse")
    expect(page.locator("#loadingState")).to_be_visible()
    expect(page.locator("#browseStartupError")).to_be_hidden()
    pending[0].continue_()
    expect(page.locator("#grid > .grid-card:visible")).to_have_count(5)


@pytest.mark.parametrize("failure", ["module", "init", "photo", "filters"])
def test_browse_startup_failure_offers_reload(live_server, context, failure):
    page = context.new_page()
    paths = {
        "module": "**/static/browse/grid.js",
        "init": "**/api/browse/init**",
        "photo": "**/api/photos/" + str(live_server["data"]["photos"][0]),
        "filters": "**/api/filters/fields",
    }
    page.route(paths[failure], lambda route: route.abort())
    query = "?photo_id=" + str(live_server["data"]["photos"][0]) if failure == "photo" else ""
    url = live_server["url"] + "/browse" + query
    page.goto(url)
    error = page.locator("#browseStartupError")
    expect(error).to_be_visible()
    expect(page.locator("#loadingState")).to_be_hidden()
    if failure == "filters":
        expect(error).to_contain_text("filters")
    else:
        expect(page.locator("#grid > .grid-card")).to_have_count(0)
    page.unroute(paths[failure])
    error.get_by_role("link", name="Reload Browse").click()
    expect(page).to_have_url(url)
    expect(page.locator("#grid > .grid-card").first).to_be_visible()
    expect(error).to_be_hidden()
