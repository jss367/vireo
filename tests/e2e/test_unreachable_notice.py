"""The "Couldn't reach Vireo" notice is for a server that did not answer."""

import json

from playwright.sync_api import expect

NOTICE = "Couldn’t reach Vireo"


def _stored_notices(page):
    return json.loads(page.evaluate("localStorage.getItem('vireo.notifications.v1') || '[]'"))


def test_leaving_a_page_with_a_request_in_flight_raises_no_notice(live_server, page):
    held = []
    page.route("**/api/held-for-test", lambda route: held.append(route))
    page.goto(live_server["url"] + "/browse")
    page.wait_for_selector("#grid .grid-card")
    # The route never answers, so once the request is sent it stays in flight.
    with page.expect_request("**/api/held-for-test"):
        page.evaluate("void Vireo.api.json('/api/held-for-test').catch(() => {})")

    # The navigation cancels the held request, which rejects like a server
    # that cannot be reached.
    page.goto(live_server["url"] + "/highlights")
    page.wait_for_function("typeof showToast === 'function'")
    assert [n for n in _stored_notices(page) if NOTICE in n["message"]] == []
    expect(page.locator("#notificationBadge")).to_be_hidden()


def test_a_request_that_fails_on_an_open_page_still_raises_the_notice(live_server, page):
    page.route("**/api/fails-for-test", lambda route: route.abort())
    page.goto(live_server["url"] + "/browse")
    page.wait_for_selector("#grid .grid-card")
    code = page.evaluate("Vireo.api.json('/api/fails-for-test').catch(error => error.code)")
    assert code == "network_error"
    assert [n["type"] for n in _stored_notices(page) if NOTICE in n["message"]] == ["error"]
    expect(page.locator("#notificationBadge")).to_be_visible()
