"""Slow sidecar saves must not erase edits or lock another clip's form."""

from playwright.sync_api import expect


def test_pending_review_only_locks_its_own_clip(page, live_server):
    saved = {"rating": 0, "flag": "none", "keywords": []}
    clips = [{**saved, "id": i, "name": f"{i}.mp4", "path": f"/{i}.mp4", "version": str(i),
              "warning": "No preview"} for i in (1, 2)]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    pending = []
    page.route("**/api/videos/*/review?*", lambda route: pending.append(route))
    page.goto(live_server["url"] + "/browse")
    page.locator("#openVideos").click()
    page.locator("#videoGrid button").first.click()
    form = page.locator("#videoReview")
    page.locator("#videoRating").select_option("4")
    with page.expect_request("**/api/videos/1/review?*"):
        form.locator("button").click()
    expect(form).to_have_js_property("inert", True)
    page.locator("#videoNext").click()
    expect(form).to_have_js_property("inert", False)
    page.locator("#videoKeywords").fill("otter")
    with page.expect_response("**/api/videos/1/review?*"):
        pending[0].fulfill(json={**saved, "rating": 4})
    expect(page.locator("#videoKeywords")).to_have_value("otter")
    with page.expect_request("**/api/videos/2/review?*"):
        form.locator("button").click()
    expect(form).to_have_js_property("inert", True)
    pending[1].fulfill(status=409, json={"error": "Review changed"})
    expect(form).to_have_js_property("inert", False)
    expect(page.locator("#videoKeywords")).to_have_value("otter")
