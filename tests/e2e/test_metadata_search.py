import json

from playwright.sync_api import expect
from services import keyword_tagging


def open_browse(page, live_server):
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".vf-total strong")).to_have_text("5", timeout=15000)
    return page.locator(".vf-search input")


def test_search_for_tern_excludes_western(live_server, page):
    db = live_server["db"]
    with db.transaction():
        for pid, species in zip(live_server["data"]["photos"][:3], [
            "Western cattle egret", "Common tern", "Terns",
        ], strict=True):
            keyword_tagging.tag_photo(db, pid, db.keywords.add(species, is_species=True))
    search = open_browse(page, live_server)
    total = page.locator(".vf-total strong")
    search.fill("tern")
    expect(total).to_have_text("1")
    expect(page.locator(".lv-card")).to_contain_text("hawk2.jpg")
    expect(page.locator(".vf-search-help")).to_contain_text("*tern*")
    search.fill("tern*")
    expect(total).to_have_text("2")
    search.fill("*tern*")
    expect(total).to_have_text("3")
    search.fill('"common tern"')
    expect(total).to_have_text("1")
    page.locator(".vf-search-scope").click()
    search.fill("tern")
    expect(total).to_have_text("1")
    expect(page.locator(".vf-chip-row")).to_contain_text("Keywords: “tern”")


def test_boolean_search_persists_and_composes_with_filters(live_server, page):
    search = open_browse(page, live_server)
    search.fill("(hawk OR robin) NOT hawk2")
    expect(page.locator(".vf-total strong")).to_have_text("4")
    page.reload()
    expect(page.locator(".vf-search input")).to_have_value("(hawk OR robin) NOT hawk2")
    expect(page.locator(".vf-total strong")).to_have_text("4")
    # Narrow the parsed expression using the existing rule builder API.
    page.locator('.vf-filters-btn').click()
    page.locator('.vf-quick-rating [data-rating="4"]').click()
    expect(page.locator(".vf-total strong")).to_have_text("1")
    rules = page.evaluate("VireoFilter.getRules()")
    response = page.request.post(live_server["url"] + "/api/photos/query", data={
        "rules": rules, "ids_only": True,
    })
    assert response.ok
    assert len(response.json()["ids"]) == 1


def test_invalid_live_search_preserves_results_and_recovers(live_server, page):
    search = open_browse(page, live_server)
    search.fill("hawk")
    expect(page.locator(".vf-total strong")).to_have_text("3")
    applied = page.evaluate("VireoFilter.getRules()")
    search.fill("hawk OR (")
    expect(search).to_have_attribute("aria-invalid", "true")
    expect(page.locator(".vf-search-error")).to_contain_text("Showing the last applied filters")
    assert page.evaluate("VireoFilter.getRules()") == applied
    search.press("Enter")
    search.press("Tab")
    expect(search).to_have_value("hawk OR (")
    expect(page.locator(".vf-total strong")).to_have_text("3")
    search.fill('hawk OR "American Robin"')
    expect(search).to_have_attribute("aria-invalid", "false")
    expect(page.locator(".vf-search-error")).to_be_hidden()
    expect(page.locator(".vf-total strong")).to_have_text("5")

    search.fill("hawk")
    expect(page.locator(".vf-total strong")).to_have_text("3")
    search.fill("hawk OR")
    expect(search).to_have_attribute("aria-invalid", "true")
    page.locator('.vf-chip-row [data-chip-x]').click()
    expect(search).to_have_value("")
    expect(page.locator(".vf-search-error")).to_be_hidden()
    expect(page.locator(".vf-total strong")).to_have_text("5")
    search.fill('"unfinished')
    expect(search).to_have_attribute("aria-invalid", "true")
    page.locator(".vf-clear").click()
    expect(search).to_have_value("")
    expect(page.locator(".vf-search-error")).to_be_hidden()
    expect(page.locator(".vf-total strong")).to_have_text("5")


def test_searches_file_metadata_and_folders(live_server, page):
    db = live_server["db"]
    with db.conn:
        db.conn.execute("UPDATE photos SET exif_data=? WHERE filename='hawk1.jpg'", (
            json.dumps({"IPTC": {"Caption-Abstract": "Morning light", "City": "Monterey"},
                        "EXIF": {"Artist": "Jane Photographer"}}),
        ))
    search = open_browse(page, live_server)
    search.fill('"Morning light" AND Monterey')
    expect(page.locator(".vf-total strong")).to_have_text("1")
    expect(page.locator(".lv-card")).to_have_count(1)
    search.fill("yard OR Photographer")
    expect(page.locator(".vf-total strong")).to_have_text("3")
    search.fill('"light Morning"')
    expect(page.locator(".vf-total strong")).to_have_text("0")


def test_keywords_toggle_limits_search_to_keyword_names(live_server, page):
    search = open_browse(page, live_server)
    search.fill("hawk")
    expect(page.locator(".vf-total strong")).to_have_text("3")
    toggle = page.locator(".vf-search-scope")
    toggle.click()
    expect(toggle).to_have_attribute("aria-pressed", "true")
    # Only hawk1 carries a Hawk keyword; the filename/prediction matches drop.
    expect(page.locator(".vf-total strong")).to_have_text("1")
    expect(page.locator(".vf-chip-row")).to_contain_text("Keywords: “hawk”")
    page.reload()
    expect(page.locator(".vf-search input")).to_have_value("hawk")
    expect(page.locator(".vf-search-scope")).to_have_attribute("aria-pressed", "true")
    expect(page.locator(".vf-total strong")).to_have_text("1")
    page.locator(".vf-search-scope").click()
    expect(page.locator(".vf-total strong")).to_have_text("3")
    expect(page.locator(".vf-chip-row")).to_contain_text("Search: “hawk”")


def test_collection_editor_supports_metadata_rules(live_server, page):
    open_browse(page, live_server)
    page.locator(".lv-card").first.wait_for()
    page.locator("#libraryMaintenance summary").click()
    page.locator("#manageCollections").click()
    page.get_by_role("button", name="New smart collection…").click()
    modal = page.locator("#collectionModal")
    modal.locator('#ruleRows select:has(option[value="metadata"])').select_option("metadata")
    value = modal.locator("#ruleRows input[type='text']")
    value.fill("Red-tailed Hawk")
    value.press("Enter")
    expect(modal.locator("#rulePreview")).to_have_text("Matches: 3 photos")
    modal.locator('#ruleRows select:has(option[value="not_contains"])').select_option("not_contains")
    expect(modal.locator("#rulePreview")).to_have_text("Matches: 2 photos")
