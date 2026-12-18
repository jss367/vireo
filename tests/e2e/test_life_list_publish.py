import json

from playwright.sync_api import expect


def test_publish_site_defaults_and_preflight_summary(live_server, page):
    requests = []

    def preflight(route):
        body = json.loads(route.request.post_data or "{}")
        requests.append(body)
        include_highlights = body.get("include_highlights", False)
        route.fulfill(
            status=200,
            content_type="application/json",
            body=json.dumps({
                "life_list_species": 2,
                "highlight_buckets": 2 if include_highlights else 0,
                "unidentified_photos": 1 if include_highlights else 0,
                "image_count": 5 if include_highlights else 2,
                "data_file_count": 3,
                "page_count": 5 if include_highlights else 4,
            }),
        )

    page.route("**/api/jobs/publish-site/preflight", preflight)
    page.goto(f"{live_server['url']}/life-list")
    page.get_by_role("button", name="Publish Website").click()

    expect(page.locator("#publishModal")).to_have_class("modal-overlay open")
    expect(page.locator("#publishLifeList")).to_be_checked()
    expect(page.locator("#publishLifeListPhotos")).to_have_value("1")
    expect(page.locator("#publishHighlights")).not_to_be_checked()
    expect(page.locator("#publishHighlightPhotos")).to_be_disabled()
    expect(page.locator("#publishPreflight")).to_have_text(
        "Will publish 2 Life List species · 2 unique photos · 4 pages · 3 data files."
    )
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    assert requests[-1]["photos_per_species"] == 1
    assert requests[-1]["include_highlights"] is False

    page.locator("#publishHighlights").check()
    expect(page.locator("#publishHighlightPhotos")).to_be_enabled()
    expect(page.locator("#publishPreflight")).to_have_text(
        "Will publish 2 Life List species · 2 Highlight categories · "
        "1 unidentified Highlight · 5 unique photos · 5 pages · 3 data files."
    )
    assert requests[-1]["include_highlights"] is True
    assert requests[-1]["limit_per_bucket"] == 3
    assert requests[-1]["include_pages"] is True

    page.locator("#publishPages").uncheck()
    expect(page.locator("#publishPreflight")).not_to_contain_text("pages")
    assert requests[-1]["include_pages"] is False


def test_publish_site_requires_some_content(live_server, page):
    page.goto(f"{live_server['url']}/life-list")
    page.get_by_role("button", name="Publish Website").click()
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()

    page.locator("#publishLifeList").uncheck()

    expect(page.locator("#publishLifeListPhotos")).to_be_disabled()
    expect(page.locator("#publishLocations")).to_be_disabled()
    expect(page.locator("#publishPreflight")).to_have_text(
        "Select Life List, Highlights, or both."
    )
    expect(page.locator("#publishSubmitBtn")).to_be_disabled()


def test_publish_website_end_to_end(live_server, page, tmp_path):
    """Publish for real, follow the job in the dialog, then open the site."""
    opened = []

    def site_action(route):
        opened.append(json.loads(route.request.post_data or "{}"))
        route.fulfill(status=200, content_type="application/json",
                      body=json.dumps({"ok": True, "path": "index.html"}))

    # Opening a browser or Finder is the OS's job; record the request instead.
    page.route("**/published-site", site_action)
    destination = tmp_path / "site"
    page.goto(f"{live_server['url']}/life-list")
    page.get_by_role("button", name="Publish Website").click()
    page.locator("#publishTitle").fill("Test Birds")
    page.locator("#publishDest").fill(str(destination))
    expect(page.locator("#publishSubmitBtn")).to_be_enabled()
    page.locator("#publishSubmitBtn").click()

    expect(page.locator("#publishStatus")).to_contain_text("Published", timeout=60_000)
    expect(page.locator("#publishStatus")).to_contain_text(str(destination))
    expect(page.locator("#publishDone")).to_be_visible()
    expect(page.locator("#publishCloseBtn")).to_have_text("Close")
    with page.expect_request("**/published-site"):
        page.get_by_role("button", name="Open website").click()
    with page.expect_request("**/published-site"):
        page.get_by_role("button", name="Show folder").click()
    assert [body.get("action") for body in opened] == ["open", "reveal"]
    assert (destination / "index.html").is_file()

    # The published site itself: opened from disk, its Life List links work.
    page.goto((destination / "index.html").as_uri())
    expect(page).to_have_title("Test Birds")
    page.get_by_role("link", name="Life List").first.click()
    card = page.locator("a.card").first
    expect(card).to_be_visible()
    card.click()
    expect(page.locator("h1")).to_be_visible()
    assert page.url.startswith((destination / "species").as_uri())
