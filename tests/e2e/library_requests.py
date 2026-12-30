"""Pause selected Library requests without delaying unrelated calls to the same endpoint."""

from contextlib import contextmanager

from playwright.sync_api import expect


def inspect_on_open(page):
    """Use the shared inspector with a deterministic date order in Library."""
    page.add_init_script("""
        localStorage.setItem('vireo.library.viewSort', 'date');
        localStorage.setItem('vireo.library.inspectOnOpen', 'true');
    """)


def targets(page):
    return page.evaluate("Vireo.pageHook('getActiveSelection')()")


def card_id(card):
    return int(card.get_attribute("data-photo"))


def idle(page):
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")


@contextmanager
def hold(page, url, field=None):
    """Catch just the next matching request, including when sharing a route."""
    pending = []

    def match(request):
        return field is None or field in (request.post_data_json or {})

    def pause(route):
        if not pending and match(route.request):
            pending.append(route)
        else:
            route.fallback()

    page.route(url, pause)
    with page.expect_request(lambda r: r.url.endswith(url.removeprefix("**")) and match(r)):
        yield pending
    # Let the route handler claim the request before the test uses it.
    page.evaluate("true")
    assert pending


def fail_once(page, url, field, respond):
    """Answer only the next request carrying ``field``; other calls to the URL pass through."""
    done = []

    def handle(route):
        if not done and field in (route.request.post_data_json or {}):
            done.append(route)
            respond(route)
        else:
            route.fallback()

    page.route(url, handle)
    return done


def settle(page):
    page.evaluate("() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve(true))))")
