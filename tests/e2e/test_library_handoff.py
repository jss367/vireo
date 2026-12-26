"""Every way out of the Library to a tool page, for every tool it opens.

Each case checks three things on the tool page, and again after a reload: the
tool shows the photos the Library named, the Library button is there, and it
returns to the view the user left.
"""
import re

import pytest
from playwright.sync_api import expect

# tool id -> (tab label, the tool's photo picker)
WHOLE = {
    "review": ("Identify", "#collectionFilter"),
    "locations": ("Review Photo Locations", "#locationReviewCollection"),
    "id-conflicts": ("ID Conflicts", "#collectionPicker"),
    "misses": ("Possible misses", None),
}
# By species cannot be handed the whole library, so it only ever opens on a set.
SETS = {**WHOLE, "cull": ("By species", "#cullCollection")}
STALE = {
    "root": {"mode": "all", "rules": [{"field": "metadata", "op": "contains", "value": "no-such-photo"}]},
    "muted": False,
    "visual": None,
}


def _open_page(page, label):
    page.locator("#navOverflowBtn").click()
    page.locator("#navPageSearch").fill(label)
    page.locator("#navPageResults button", has_text=label).first.click()
    expect(page.locator("#navOverflowMenu")).to_be_hidden()


def _leave_stale_filters(page, url):
    """Saved filters that match no photo, for the two tools that restore them."""
    saved = page.request.put(
        url + "/api/catalog", data={"ui_state": {"universal_filters": {"review": STALE, "misses": STALE}}}
    )
    assert saved.ok


def _leave_stale_browser_scope(page, catalog):
    """What an earlier visit leaves in this browser: a collection, one photo, a score and a selection."""
    page.evaluate(
        """([catalog, stale]) => {
          localStorage.setItem('vireo:review-view:' + catalog, JSON.stringify({
            collection: '999', tab: 'rejected', model: 'gone', sort: 'filename', evidence: 'deferred',
            confidence: 0.9, fingerprint: 'stale', photoId: 1, enabled: false, source: 'auto',
            rules: stale.root, visual: null}));
          sessionStorage.setItem('vireoLocationReview:' + catalog + ':stale',
            JSON.stringify({photo_ids: [1], returnUrl: '/browse'}));
          sessionStorage.setItem('vireoLocationReviewReturn', '/browse');
        }""",
        [catalog, STALE],
    )


def _filter_bar_rules(page, a_set):
    # A review set arrives as its collection's rules, after the bar is ready.
    page.wait_for_function(
        "set => window.VireoFilter?.isReady() && (!set || JSON.stringify(VireoFilter.getRules()).includes('photo_ids'))",
        arg=a_set,
    )
    return page.evaluate("JSON.stringify(VireoFilter.getRules())")


def _shows(page, tool, picker, value, cards):
    """The tool page shows the photos named by `value`: 'all', or a review set's collection."""
    if tool == "misses":
        rules = _filter_bar_rules(page, value != "all")
        assert "no-such-photo" not in rules
        assert ("photo_ids" in rules) == (value != "all"), rules
        assert page.evaluate("VireoFilter.hasFilters()") == (value != "all")
        return
    expect(page.locator(picker)).to_have_value(str(value))
    if tool == "review":
        expect(page.locator(".card")).to_have_count(cards)
        expect(page.locator("#confFilter")).to_have_value("0")
        assert not page.evaluate("VireoFilter.hasFilters()")
        assert page.evaluate(
            "[reviewState.currentTab, reviewState.currentModel, reviewState.currentPhotoIdFilter,"
            " reviewState.currentLabelsFingerprint, reviewState.reviewEvidenceFilter]"
        ) == ["all", "all", None, None, "all"]


def _on_tool_page(page, tool, picker, value, cards):
    """The scope and the Library button, on arrival and after a reload."""
    for _ in range(2):
        _shows(page, tool, picker, value, cards)
        expect(page.locator("#navLibrary")).to_be_visible()
        page.reload()
    _shows(page, tool, picker, value, cards)
    # The tab strip renders after the navbar has bound its buttons.
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    page.locator("#navLibrary").click()


@pytest.fixture
def page(browser, page):
    """Identify's state as ``reviewState`` after every navigation (see module_pages.py)."""
    from e2e.module_pages import install_page_module_exposure

    return install_page_module_exposure(page, "review", "reviewState")


@pytest.mark.parametrize("entry", ["tab", "address"])
@pytest.mark.parametrize("tool", list(WHOLE))
def test_all_photos_opens_each_tool_on_the_whole_library(live_server, page, tool, entry):
    url, db = live_server["url"], live_server["db"]
    label, picker = WHOLE[tool]
    page.set_default_timeout(6000)
    _leave_stale_filters(page, url)
    whole = db.library.whole_collection(db.catalog_key) if tool == "id-conflicts" else "all"
    named = {"locations": "scope=all&", "id-conflicts": f"collection_id={whole}&"}.get(tool, "")
    path = "/locations/review" if tool == "locations" else "/" + tool
    if entry == "tab":
        page.goto(url + "/library")
        expect(page.locator(".lv-card")).to_have_count(5)
        _leave_stale_browser_scope(page, db.catalog_key)
        _open_page(page, label)
    else:
        # A browser tab that has never opened the Library, with nothing stored.
        page.goto(url + "/library?tool=" + tool)
    expect(page).to_have_url(url + path + "?" + named + "library_scope=all")
    _on_tool_page(page, tool, picker, whole, cards=5)
    expect(page).to_have_url(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page.locator("#navPhotoView option:checked")).to_have_text("All photos")
    assert not db.library.reviews(db.catalog_key)


@pytest.mark.parametrize("tool", list(SETS))
def test_review_set_buttons_open_each_tool_on_exactly_that_set(live_server, page, tool):
    url, db = live_server["url"], live_server["db"]
    label, picker = SETS[tool]
    page.set_default_timeout(6000)
    _leave_stale_filters(page, url)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _leave_stale_browser_scope(page, db.catalog_key)
    page.locator("#viewFilter").select_option(label="Four stars and up")
    expect(page.locator(".lv-card")).to_have_count(1)
    sets = []

    def opens_a_set(button, new):
        if button == "Review the 1 selected photo in " + label:
            page.locator(".lv-card input").first.check()
        _open_page(page, label)
        page.locator("#toolSummary").get_by_role("button", name=button).click()
        page.wait_for_url(re.compile(r"library_review="))
        rows = sorted(db.library.reviews(db.catalog_key), key=lambda row: row["collection"])
        assert len(rows) == len(sets) + new
        row = rows[-1]
        sets[:] = rows
        assert f"collection_id={row['collection']}&library_review={row['review']}" in page.url
        assert row["count"] == 1
        _on_tool_page(page, tool, picker, row["collection"], cards=1)
        # Library returns to the filtered view the review was started from.
        expect(page).to_have_url(url + "/library")
        expect(page.locator(".lv-card")).to_have_count(1)
        expect(page.locator("#filterChips")).to_contain_text("Four stars and up")
        return row

    first = opens_a_set("Review this photo in " + label, new=1)
    assert first["name"].startswith("Four stars and up · ")
    assert opens_a_set("Continue review of " + first["name"], new=0) == first
    second = opens_a_set("Start a new review of this photo", new=1)
    assert second["collection"] != first["collection"]
    picked = opens_a_set("Review the 1 selected photo in " + label, new=1)
    assert picked["name"].startswith("1 photo from Four stars and up · ")


@pytest.mark.parametrize("entry", ["tab", "address"])
def test_highlights_opens_on_the_view_and_library_returns_to_it(live_server, page, entry):
    url = live_server["url"]
    page.set_default_timeout(6000)
    if entry == "tab":
        page.goto(url + "/library")
        expect(page.locator(".lv-card")).to_have_count(5)
        page.locator("#viewFilter").select_option(label="Four stars and up")
        expect(page.locator(".lv-card")).to_have_count(1)
        page.get_by_test_id("nav-highlights").click()
        name, cards = "Filtered photos", 1
    else:
        # A browser tab that has never opened the Library, with nothing stored.
        page.goto(url + "/library?tool=highlights")
        name, cards = "All photos", 5
    for _ in range(2):
        expect(page).to_have_url(url + "/highlights")
        expect(page.locator("#libraryViewName")).to_have_text(name)
        expect(page.locator("#navLibrary")).to_be_visible()
        page.reload()
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    page.locator("#navLibrary").click()
    expect(page).to_have_url(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(cards)
    if entry == "tab":
        expect(page.locator("#filterChips")).to_contain_text("Four stars and up")
