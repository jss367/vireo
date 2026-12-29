"""Library status text names things in the user's words, not the code's."""

import pytest
from playwright.sync_api import expect

from e2e.library_filters import add_filter


def test_chips_and_the_save_dialog_name_each_filter_in_plain_words(live_server, page):
    page.set_default_timeout(4000)
    page.goto(live_server["url"] + "/library")
    chips = page.locator("#filterChips")
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.select_option('select[aria-label="Dates display"]', "list")
    page.locator('#viewAxes [data-row="2024-03-10"]').click()
    expect(chips.get_by_role("button", name="Date: Mar 10, 2024 ×")).to_be_visible()
    page.locator("#browseSections").get_by_text("Species", exact=True).click()
    page.locator("#viewAxes button.lv-grow", has_text="Red-tailed Hawk").click()
    species = chips.locator("button", has_text="Red-tailed Hawk")
    expect(species).to_have_text("Species: Red-tailed Hawk ×")
    add_filter(page, "Picked")
    expect(page.locator("#libraryFilters .vf-chip", has_text="Picked")).to_be_visible()
    expect(chips).not_to_contain_text("species ·")
    expect(chips).not_to_contain_text("dates ·")

    saves = []
    page.on("request", lambda request: saves.append(request)
            if request.method == "POST" and request.url.endswith("/api/library/views") else None)
    page.locator("#saveView").click()
    name = page.get_by_label("View name")
    expect(name).to_be_focused()
    expect(page.locator("#dialogBody")).to_contain_text("Date: Mar 10, 2024 · Species: Red-tailed Hawk · ⚑ Picked")
    error = page.locator("#dialogError")
    name.press("Enter")
    expect(error).to_have_text("Enter a name for this view")
    expect(name).to_be_focused()
    name.fill("x" * 121)
    expect(error).to_have_text("")
    page.get_by_text("Save snapshot").click()
    expect(error).to_have_text("This name is 121 characters long. Use 120 or fewer.")
    assert saves == []
    name.fill("March hawks")
    name.press("Enter")
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("March hawks")
    assert len(saves) == 1
    assert saves[0].post_data_json["action"] == "create"


@pytest.mark.parametrize(
    "summary,line,stat",
    [
        ({"model": "demo", "visual_search": True, "indexed": 2, "coverage": None},
         "2 of 5 ready for visual search", "Ready for visual search"),
        ({"model": "demo", "visual_search": True, "indexed": 3,
          "coverage": {"status": "ok", "indexed": 3, "candidates": 5, "matched": 5}},
         "visual search compared 3 of 5 photos", "Compared by visual search"),
        ({"model": "classifier", "visual_search": False, "indexed": 5, "coverage": None},
         "install BioCLIP to search by description", None),
        ({"model": None, "visual_search": False, "indexed": 0, "coverage": None},
         "install BioCLIP to search by description", None),
    ],
)
def test_count_line_says_what_visual_search_can_reach(live_server, page, summary, line, stat):
    def resolve(route):
        response = route.fetch()
        body = response.json()
        if "total" in body:
            body.update(summary)
        route.fulfill(response=response, json=body)

    page.route("**/api/library/resolve", resolve)
    page.goto(live_server["url"] + "/library")
    coverage = page.locator("#coverage")
    expect(coverage).to_have_text("5 photos · 5 available · 0 offline · " + line)
    expect(coverage).not_to_contain_text("indexed")
    hint = coverage.get_attribute("title")
    assert ("Visual search uses demo" if stat else "Settings → Identification → Manage models") in hint
    inspector = page.locator("#inspectorBody")
    expect(inspector).to_contain_text("Photos")
    expect(inspector).not_to_contain_text("Indexed")
    if stat:
        expect(inspector.locator("dt", has_text=stat)).to_have_count(1)
    else:
        expect(inspector).not_to_contain_text("visual search")


def test_cards_show_species_and_capture_time_by_default(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    expect(page.locator("#viewResults")).not_to_contain_text("No coordinates")
    expect(cards.filter(has_text="Red-tailed Hawk").first.locator("time")).to_be_visible()
