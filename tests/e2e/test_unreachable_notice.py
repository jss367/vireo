"""The "Couldn't reach Vireo" notice is for a server that did not answer."""

import json
import time

from playwright.sync_api import expect

NOTICE = "Couldn’t reach Vireo"


def _stored_notices(page):
    return json.loads(page.evaluate("localStorage.getItem('vireo.notifications.v1') || '[]'"))


def test_leaving_a_page_with_a_request_in_flight_raises_no_notice(live_server, page):
    held = []
    page.route("**/api/held-for-test", lambda route: held.append(route))
    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card")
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
    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card")
    code = page.evaluate("Vireo.api.json('/api/fails-for-test').catch(error => error.code)")
    assert code == "network_error"
    assert [n["type"] for n in _stored_notices(page) if NOTICE in n["message"]] == ["error"]
    expect(page.locator("#notificationBadge")).to_be_visible()


def test_requests_made_while_the_next_page_loads_raise_no_notice(live_server, page):
    def answer_late(route):
        time.sleep(1)
        route.continue_()

    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card")
    # WebKit rejects every request a page starts between the start of a
    # navigation and the arrival of the next page; Chromium answers them.
    page.route("**/highlights", answer_late)
    page.evaluate(
        """() => {
            setInterval(() => { void Vireo.api.json('/api/health').catch(() => {}); }, 100);
            location.href = '/highlights';
        }"""
    )
    page.wait_for_url("**/highlights")
    page.wait_for_function("typeof showToast === 'function'")
    assert [n for n in _stored_notices(page) if NOTICE in n["message"]] == []
    expect(page.locator("#notificationBadge")).to_be_hidden()


def test_a_navigation_that_does_not_happen_delays_the_notice_without_losing_it(live_server, page):
    page.route("**/api/fails-for-test", lambda route: route.abort())
    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card")
    page.clock.install()
    # A download or a failed navigation fires beforeunload and leaves the
    # page open.
    code = page.evaluate(
        """() => {
            window.dispatchEvent(new Event('beforeunload'));
            return Vireo.api.json('/api/fails-for-test').catch(error => error.code);
        }"""
    )
    assert code == "network_error"
    assert [n for n in _stored_notices(page) if NOTICE in n["message"]] == []

    page.clock.fast_forward(10000)
    assert [n["type"] for n in _stored_notices(page) if NOTICE in n["message"]] == ["error"]
    expect(page.locator("#notificationBadge")).to_be_visible()


def test_a_held_notice_waits_for_a_later_navigation_too(live_server, page):
    page.route("**/api/fails-for-test", lambda route: route.abort())
    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card")
    page.clock.install()
    page.evaluate(
        """() => {
            window.dispatchEvent(new Event('beforeunload'));
            return Vireo.api.json('/api/fails-for-test').catch(() => {});
        }"""
    )
    page.clock.fast_forward(9000)
    page.evaluate("window.dispatchEvent(new Event('beforeunload'))")

    # The first navigation's ten seconds are up, the second one's are not.
    page.clock.fast_forward(2000)
    assert [n for n in _stored_notices(page) if NOTICE in n["message"]] == []

    page.clock.fast_forward(8000)
    assert [n["type"] for n in _stored_notices(page) if NOTICE in n["message"]] == ["error"]


def test_only_a_page_that_is_leaving_logs_a_cancelled_request_quietly(live_server, page):
    """WebKit rejects open requests with this TypeError when a page is left."""
    logged = []
    page.on("console", lambda message: logged.append((message.type, message.text)))
    # A failed WebKit request has no stack, so the log falls back to its message.
    reject = "() => { void Promise.reject(Object.assign(new TypeError('Load failed'), {stack: ''})); }"
    page.goto(live_server["url"] + "/library")
    page.wait_for_selector(".lv-card")

    with page.expect_console_message(lambda m: "Unhandled promise rejection:" in m.text) as failure:
        page.evaluate(reject)
    assert failure.value.type == "error"
    assert "Load failed" in failure.value.text

    logged.clear()
    with page.expect_console_message(lambda m: m.text == "Request cancelled by leaving the page"):
        page.evaluate("() => { window.dispatchEvent(new Event('beforeunload')); }")
        page.evaluate(reject)
    assert not [text for _, text in logged if text.startswith("Unhandled promise rejection")]
