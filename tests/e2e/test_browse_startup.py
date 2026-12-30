"""A failed or delayed first request must not expose stale photos or actions."""

from playwright.sync_api import expect


def test_pending_grid_error_and_recovery(live_server, page):
    pending = []
    page.route("**/api/library/resolve", lambda route: pending.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.goto(live_server["url"] + "/browse")
    expect(page.locator(".lv-card")).to_have_count(0)
    expect(page.locator("#selectionStrip")).to_be_hidden()
    pending[0].fulfill(status=503, json={"error": "Temporarily unavailable"})
    expect(page.locator("body")).to_contain_text("Temporarily unavailable")
    expect(page.locator(".lv-card")).to_have_count(0)
    page.reload()
    expect(page.locator(".lv-card")).to_have_count(5)
