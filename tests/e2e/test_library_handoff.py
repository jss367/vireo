"""Every way out of the Library to a tool page, for every tool it opens.

Each case checks three things on the tool page, and again after a reload: the
tool shows the photos the Library named, the Library button is there, and it
returns to the view the user left.
"""
import re

import pytest
from playwright.sync_api import expect

from e2e.library_filters import add_rating_filter

# tool id -> (tab label, the tool's photo picker)
WHOLE = {
    "review": ("Identify", "#collectionFilter"),
    "locations": ("Review Photo Locations", "#locationReviewCollection"),
    "id-conflicts": ("ID Conflicts", "#collectionPicker"),
    "misses": ("Possible misses", None),
}
# Cull cannot be handed the whole library, so it only ever opens on a set.
SETS = {**WHOLE, "cull": ("Cull", "#cullCollection")}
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
            JSON.stringify({photo_ids: [1], returnUrl: '/library'}));
          sessionStorage.setItem('vireoLocationReviewReturn', '/library');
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
        page.goto(url + "/library?tool=" + tool, wait_until="commit")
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
    add_rating_filter(page, 4)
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
        expect(page.locator(".vf-chips")).to_contain_text("Rating is at least 4 stars")
        return row

    first = opens_a_set("Review this photo in " + label, new=1)
    assert first["name"].startswith("Rating is at least 4 stars · ")
    assert opens_a_set("Continue review of " + first["name"], new=0) == first
    second = opens_a_set("Start a new review of this photo", new=1)
    assert second["collection"] != first["collection"]
    picked = opens_a_set("Review the 1 selected photo in " + label, new=1)
    assert picked["name"].startswith("1 photo from Rating is at least 4 stars · ")
    expect(page.locator(".lv-card input:checked")).to_have_count(1)


@pytest.mark.parametrize("entry", ["tab", "address"])
def test_highlights_opens_on_the_view_and_library_returns_to_it(live_server, page, entry):
    url = live_server["url"]
    page.set_default_timeout(6000)
    if entry == "tab":
        page.goto(url + "/library")
        expect(page.locator(".lv-card")).to_have_count(5)
        add_rating_filter(page, 4)
        expect(page.locator(".lv-card")).to_have_count(1)
        page.get_by_test_id("nav-highlights").click()
        name, cards = "Filtered photos", 1
    else:
        # A browser tab that has never opened the Library, with nothing stored.
        page.goto(url + "/library?tool=highlights", wait_until="commit")
        name, cards = "All photos", 5
    for _ in range(2):
        expect(page).to_have_url(url + "/highlights")
        expect(page.locator("#libraryViewName")).to_have_text(name)
        expect(page.locator("#navLibrary")).to_be_visible()
        page.reload()
    if entry == "tab":
        page.go_back()
        expect(page).to_have_url(url + "/library")
        page.go_forward()
        expect(page).to_have_url(url + "/highlights")
        expect(page.locator("#libraryViewName")).to_have_text(name)
        expect(page.locator("#navLibrary")).to_be_visible()
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    page.locator("#navLibrary").click()
    expect(page).to_have_url(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(cards)
    if entry == "tab":
        expect(page.locator(".vf-chips")).to_contain_text("Rating is at least 4 stars")


def _in_library_mode(page):
    expect(page.locator("#navLibrary")).to_be_visible()


def _address_becomes(page, pattern, act):
    """One control that loads a new address. The Library button is still there."""
    act()
    page.wait_for_url(re.compile(pattern))
    _in_library_mode(page)


def _locations_controls(page, url, whole, photo):
    mode, gap = page.locator("#locationReviewMode"), page.locator("#locationReviewGap")
    _address_becomes(page, r"scope=all&mode=time&gap_minutes=60$", lambda: mode.select_option("time"))
    expect(page.locator("#locationReviewCollection")).to_have_value("all")
    _address_becomes(page, r"gap_minutes=30$", lambda: gap.select_option("30"))
    _address_becomes(page, r"gap_minutes=60$", page.go_back)
    _address_becomes(page, r"gap_minutes=30$", page.go_forward)
    expect(page.locator("#locationReviewCollection")).to_have_value("all")
    _address_becomes(page, r"mode=discrepancies", lambda: mode.select_option("discrepancies"))
    expect(page.locator("#locationReviewCollection")).to_have_value("all")
    picker = page.locator("#locationReviewCollection")
    _address_becomes(page, rf"collection_id={whole}&mode=discrepancies", lambda: picker.select_option(str(whole)))


def _identify_controls(page, url, whole, photo):
    picker = page.locator("#collectionFilter")
    picker.select_option(str(whole))
    expect(page.locator(".card")).to_have_count(5)
    _in_library_mode(page)
    picker.select_option("all")
    # A link to one photo, as the list of other species on a card makes.
    _address_becomes(page, rf"/review\?photo_id={photo}$", lambda: page.goto(f"{url}/review?photo_id={photo}"))
    _address_becomes(page, r"/review$", page.locator("#photoFilterClear").click)
    conflicts = page.locator('.review-navigation a[href="/id-conflicts"]')
    _address_becomes(page, rf"/id-conflicts\?collection_id={whole}&library_scope=all$", conflicts.click)
    _address_becomes(page, r"/review\?library_scope=all$", page.go_back)
    _address_becomes(page, r"/id-conflicts\?", page.go_forward)
    _address_becomes(page, r"/review\?library_scope=all$", page.go_back)


def _conflicts_controls(page, url, whole, photo):
    page.locator("#collectionPicker").select_option(str(whole))
    page.locator('[data-view-preference="vireo.compare.perPage"]').select_option(index=1)
    _in_library_mode(page)
    predictions = page.locator('.review-navigation a[href="/review"]')
    _address_becomes(page, r"/review\?library_scope=all$", predictions.click)
    _address_becomes(page, r"/id-conflicts\?", page.go_back)
    # A link that names one collection and nothing else.
    named = f"{url}/id-conflicts?collection_id={whole}"
    _address_becomes(page, rf"/id-conflicts\?collection_id={whole}$", lambda: page.goto(named))
    expect(page.locator("#collectionPicker")).to_have_value(str(whole))


def _misses_controls(page, url, whole, photo):
    with page.expect_response(lambda r: r.request.method == "PUT" and r.url.endswith("/api/catalog")):
        page.locator(".vf-search input").fill("robin")
    _in_library_mode(page)
    with page.expect_response(lambda r: r.request.method == "PUT" and r.url.endswith("/api/catalog")):
        page.locator(".vf-search input").fill("")
    # The address the pipeline's "possible misses" link opens, for one run.
    run = f"{url}/misses?since=2020-01-01T00:00:00"
    _address_becomes(page, r"/misses\?since=", lambda: page.goto(run))
    show_all = page.locator("#scopeBanner a", has_text="Show all misses")
    _address_becomes(page, r"/misses\?library_scope=all$", show_all.click)
    # The address "Open in Browse" on a possible miss loads.
    page.goto(f"{url}/library?photo_id={photo}")
    expect(page.locator("#viewDialog")).to_have_attribute("data-photo-id", str(photo))
    _address_becomes(page, r"/misses\?library_scope=all$", page.go_back)


def _species_set_controls(page):
    page.locator("#cullFiltersBtn").click()
    page.locator("#cullDateFrom").fill("2020-01-01")
    _in_library_mode(page)
    encounters = page.locator('.review-navigation a[href="/pipeline/review"]')
    _address_becomes(page, r"/pipeline/review$", encounters.click)
    _address_becomes(page, r"/cull\?collection_id=\d+&library_review=", page.go_back)


def _locations_set_controls(page):
    mode, gap = page.locator("#locationReviewMode"), page.locator("#locationReviewGap")
    kept = r"/locations/review\?collection_id=\d+&library_review=[^&]+&mode=time&gap_minutes="
    _address_becomes(page, kept + "60$", lambda: mode.select_option("time"))
    expect(page.locator("#locationReviewCollection")).not_to_have_value("")
    _address_becomes(page, kept + "30$", lambda: gap.select_option("30"))
    _address_becomes(page, kept + "60$", page.go_back)
    _address_becomes(page, kept + "30$", page.go_forward)


CONTROLS = {
    "review": _identify_controls,
    "locations": _locations_controls,
    "id-conflicts": _conflicts_controls,
    "misses": _misses_controls,
}


@pytest.mark.parametrize("tool", list(WHOLE))
def test_library_button_stays_while_the_tool_changes_its_own_address(live_server, page, tool):
    """Library mode belongs to the browser tab, whatever address the tool loads next."""
    url, db = live_server["url"], live_server["db"]
    label, picker = WHOLE[tool]
    page.set_default_timeout(6000)
    whole = db.library.whole_collection(db.catalog_key)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, label)
    page.wait_for_url(re.compile(r"library_scope=all$"))
    _shows(page, tool, picker, whole if tool == "id-conflicts" else "all", cards=5)
    CONTROLS[tool](page, url, whole, live_server["data"]["photos"][0])
    page.reload()
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    page.locator("#navLibrary").click()
    expect(page).to_have_url(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page.locator("#navPhotoView option:checked")).to_have_text("All photos")


@pytest.mark.parametrize("tool", ["cull", "locations"])
def test_library_button_stays_while_a_review_set_changes_its_address(live_server, page, tool):
    url, db = live_server["url"], live_server["db"]
    label, picker = SETS[tool]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, label)
    page.locator("#toolSummary").get_by_role("button", name="Review this photo in " + label).click()
    page.wait_for_url(re.compile(r"library_review="))
    [row] = db.library.reviews(db.catalog_key)
    _shows(page, tool, picker, row["collection"], cards=1)
    {"cull": _species_set_controls, "locations": _locations_set_controls}[tool](page)
    page.reload()
    expect(page.locator(picker)).to_have_value(str(row["collection"]))
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    page.locator("#navLibrary").click()
    expect(page).to_have_url(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(1)
    expect(page.locator(".vf-chips")).to_contain_text("Rating is at least 4 stars")


def test_library_mode_ends_only_when_classic_navigation_is_asked_for(live_server, page):
    url = live_server["url"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    # Addresses with a query or a hash, on tool pages and on other pages.
    for address in ("/review?photo_id=1", "/browse?photo_id=1", "/pipeline?from=library", "/map#4/0/0", "/jobs"):
        page.goto(url + address)
        if address.startswith("/browse?"):
            expect(page.locator("#viewDialog")).to_have_attribute("data-photo-id", "1")
        else:
            _in_library_mode(page)
    # An address that asks for classic navigation.
    page.goto(url + "/misses?classic=1")
    expect(page.locator("#navLibrary")).to_be_hidden()
    page.goto(url + "/misses")
    expect(page).to_have_url(url + "/misses")
    # Returning from a specialized review keeps Library navigation.
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.goto(url + "/review?photo_id=1")
    _in_library_mode(page)
    page.locator("#navLibrary").click()
    expect(page.locator(".lv-card")).to_have_count(5)
    # Old Browse bookmarks open Library, which normalizes the URL as it loads.
    page.goto(url + "/browse?classic=1")
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page).to_have_url(url + "/library")
    expect(page.locator("#navLibrary")).to_be_hidden()
