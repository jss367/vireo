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
    page.locator("#browseSections").get_by_text("Taxa", exact=True).click()
    page.locator("#viewAxes button.lv-grow", has_text="Red-tailed Hawk").click()
    species = chips.locator("button", has_text="Red-tailed Hawk")
    expect(species).to_have_text("Taxon: Red-tailed Hawk ×")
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
    expect(page.locator("#dialogBody")).to_contain_text("Date: Mar 10, 2024 · Taxon: Red-tailed Hawk · ⚑ Picked")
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
         "Set up visual search", None),
        ({"model": None, "visual_search": False, "indexed": 0, "coverage": None},
         "Set up visual search", None),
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
    if stat:
        assert "Visual search uses demo" in hint
    expect(coverage.get_by_role("button")).to_be_visible()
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


def test_description_setup_waits_for_one_click_then_retries_the_same_search(live_server, page):
    plan = {"model": "BioCLIP", "download_mb": 605, "pending": 5, "offline": 0}
    starts = []
    searches = []
    finished = False

    def resolve(route):
        body = route.request.post_data_json
        visual = body.get("view", {}).get("visual")
        if not visual:
            route.continue_()
            return
        searches.append(visual["prompt"])
        if not finished:
            route.fulfill(status=400, json={"code": "visual_setup_required", "error": "Set up visual search."})
            return
        del body["view"]["visual"]
        response = route.fetch(post_data=body)
        data = response.json()
        data.update(visual_search=True, model="BioCLIP", indexed=5,
                    coverage={"status": "ok", "candidates": 5, "indexed": 5, "matched": 5})
        route.fulfill(response=response, json=data)

    def start(route):
        starts.append(route.request.post_data_json)
        route.fulfill(json={"job_id": "visual-index-test"})

    def progress(route):
        if finished:
            route.fulfill(json={"status": "completed", "result": {"indexed": 5}})
        else:
            route.fulfill(json={"status": "running", "progress": {
                "phase": "Indexing photos", "current": 2, "total": 5, "unit": "photos",
            }})

    page.route("**/api/library/resolve", resolve)
    page.route("**/api/visual-search/setup", lambda route: route.fulfill(json=plan))
    page.route("**/api/jobs/visual-index", start)
    page.route("**/api/jobs/visual-index-test", progress)
    page.goto(live_server["url"] + "/library")
    expect(page.locator("#coverage")).to_contain_text("5 photos")
    page.locator("#findPhotos").fill("owl at dusk")
    page.locator("#libraryFilters [data-search-kind=visual]").click()
    dialog = page.locator("#viewDialog")
    expect(dialog).to_contain_text("605 MB")
    expect(dialog).to_contain_text("5 photos across your entire library")
    assert not starts
    dialog.get_by_role("button", name="Download and index photos").click()
    expect(dialog).to_contain_text("2 of 5 photos")
    finished = True
    expect(page.locator("#coverage")).to_contain_text("visual search compared 5 of 5 photos")
    assert starts == [plan]
    assert len(searches) >= 2 and set(searches) == {"owl at dusk"}


def test_taxon_filter_names_a_class_in_browse_and_website(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute(
            "INSERT INTO taxa (id, inat_id, name, common_name, rank) VALUES (800,800,'Aves','Birds','class')"
        )
        kid = db.keywords.add("Birds", is_species=True)
        db.conn.execute("UPDATE keywords SET taxon_id = 800 WHERE id = ?", (kid,))
        db.conn.execute("INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,?)",
                        (live_server["data"]["photos"][0], kid))

    page.goto(live_server["url"] + "/library?source=library")
    page.locator("#browseSections").get_by_text("Taxa", exact=True).click()
    page.get_by_label("Find taxa").fill("Aves")
    page.locator("#viewAxes button.lv-grow", has_text="Birds").click()
    expect(page.locator("#filterChips").get_by_role("button", name="Taxon: Birds ×")).to_be_visible()
    expect(page.locator(".lv-card")).to_have_count(1)
    expect(page.locator('#viewGroup option[value="species"]')).to_have_text("Taxon")
    page.get_by_test_id("nav-website").press("Enter")
    expect(page.locator("#refinements").get_by_role("button", name="Taxon: Birds ×")).to_be_visible()


def test_species_chip_shows_the_name_and_keeps_the_taxonomy_in_its_tooltip(live_server, page):
    db, ids = live_server["db"], live_server["data"]["photos"]
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)",
        [(801, 801, "Alcedinidae", "Kingfishers", "family", None),
         (803, 803, "Megaceryle alcyon", "Belted Kingfisher", "species", 801),
         (804, 804, "Megaceryle torquata", "Ringed Kingfisher", "species", 801)],
    )
    db.conn.execute("DELETE FROM photo_keywords")
    for taxon, pid in zip([803, 804, 801], ids[:3], strict=True):
        kid = db.keywords.add(f"Bird {taxon}", is_species=True)
        db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, kid))
        db.conn.execute("INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,?)", (pid, kid))
    db.conn.executemany(
        "INSERT INTO keywords (id, name, parent_id, type, place_id) VALUES (?,?,?,'location',?)",
        [(501, "Brazil", None, "br"), (502, "Camp", 501, "camp")],
    )
    db.conn.executemany("INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,?)",
                        [(ids[0], 502), (ids[1], 501)])
    db.commit()

    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    sections = page.locator("#browseSections")
    sections.get_by_text("Taxa", exact=True).click()
    page.get_by_label("Taxa display").select_option("list")
    rows = page.locator("#viewAxes")
    chip = page.locator("#filterChips button", has_text="Taxon")

    rows.locator("button.lv-grow", has_text="Belted Kingfisher").click()
    expect(cards).to_have_count(1)
    # The tooltip arrives with the refreshed list, which must leave the name alone.
    expect(chip).to_have_attribute("title", "Kingfishers › Belted Kingfisher")
    expect(chip).to_have_text("Taxon: Belted Kingfisher ×")
    page.reload()
    expect(chip).to_have_attribute("title", "Kingfishers › Belted Kingfisher")
    expect(chip).to_have_text("Taxon: Belted Kingfisher ×")

    rows.locator("button.lv-grow", has_text="Identified to family only").click()
    expect(chip).to_have_attribute("title", "Kingfishers › Identified to family only")
    expect(chip).to_have_text("Taxon: Kingfishers · Identified to family only ×")
    chip.click()
    expect(cards).to_have_count(5)

    # Place names repeat, so a place keeps its path on the chip.
    sections.get_by_text("Places", exact=True).click()
    page.get_by_label("Places display").select_option("list")
    rows.locator("button.lv-grow", has_text="Camp").click()
    place = page.locator("#filterChips button", has_text="Place")
    expect(place).to_have_text("Place: Brazil › Camp ×")
    expect(place).not_to_have_attribute("title", "Brazil › Camp")
