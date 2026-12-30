"""Review a public issue separately from downloading private diagnostics."""

import json
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect


def test_issue_review_and_download(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.evaluate("window.openExternalWithRecovery = url => window.openedIssue = url")
    page.locator("#helpToggle").click()
    page.locator("#reportToggle").click()
    description = page.get_by_label("Issue description")
    description.fill("A thumbnail is missing & #2?\n鳥 + 100%")
    review = page.get_by_role("button", name="Review issue")
    review.click()
    preview = page.get_by_label("Issue preview")
    expect(preview).to_be_visible()
    body = preview.input_value()
    assert body.startswith(description.input_value() + "\n\nVireo ")
    assert page.evaluate("window.openedIssue") is None

    with page.expect_download() as download:
        page.get_by_role("button", name="Download diagnostics").click()
    bundle = json.loads(download.value.path().read_text())
    assert bundle["description"] == description.input_value()
    assert "logs" in bundle and "config" in bundle
    assert bundle["app_state"]["library"] == "Library"
    assert "workspace" not in bundle["app_state"]
    assert page.evaluate("window.openedIssue") is None
    page.get_by_role("button", name="Open on GitHub").click()
    url = urlsplit(page.evaluate("window.openedIssue"))
    assert (url.scheme, url.netloc, url.path) == ("https", "github.com", "/jss367/vireo/issues/new")
    assert parse_qs(url.query) == {"body": [body]}

    page.get_by_label("Include Vireo version").uncheck()
    expect(preview).to_be_hidden()
    review.click()
    expect(preview).to_have_value(description.input_value())
    description.fill("A different problem")
    expect(preview).to_be_hidden()
    review.click()
    page.get_by_role("button", name="Open on GitHub").click()
    assert parse_qs(urlsplit(page.evaluate("window.openedIssue")).query) == {
        "body": ["A different problem"],
    }


def test_long_draft_can_be_copied_in_full(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.evaluate("window.openExternalWithRecovery = url => window.openedIssue = url")
    page.locator("#helpToggle").click()
    page.locator("#reportToggle").click()
    text = "鳥" * 300
    page.get_by_label("Issue description").fill(text)
    page.get_by_role("button", name="Review issue").click()
    expect(page.get_by_text("This draft is too long", exact=False)).to_be_visible()
    assert page.get_by_label("Issue preview").input_value().startswith(text)
    page.get_by_role("button", name="Open blank issue").click()
    assert page.evaluate("window.openedIssue") == "https://github.com/jss367/vireo/issues/new"


def test_download_does_not_require_a_public_draft(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.locator("#helpToggle").click()
    page.locator("#reportToggle").click()
    with page.expect_download() as download:
        page.get_by_role("button", name="Download diagnostics").click()
    bundle = json.loads(download.value.path().read_text())
    assert bundle["description"] == ""
    assert "logs" in bundle
    expect(page.get_by_label("Issue preview")).to_be_hidden()
