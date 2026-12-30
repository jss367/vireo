"""Cross-section scope, calendar, grouping and physical folder navigation."""

import re

from playwright.sync_api import expect
from repositories.audit_coverage import RULES
from services import photo_ingest, workspace_folders


def test_date_order_reverses_each_level_without_changing_the_view(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    days = ["2024-03-10", "2024-03-12", "2024-06-15", "2025-12-20", None]
    db.conn.executemany("UPDATE photos SET timestamp=? WHERE id=?", zip(days, ids, strict=True))
    db.commit()
    page.goto(live_server["url"] + "/browse")
    page.locator("#datesNavigation summary").click()
    page.get_by_role("button", name="Expand 2024", exact=True).click()
    rows = page.locator("#datesRows .species-target")
    expect(rows).to_have_count(7)
    assert rows.evaluate_all("els => els.map(el => el.dataset.identity)") == [
        "2025-12-20", "2024", "2024-06-15", "2024-03", "2024-03-12", "2024-03-10", "none",
    ]
    page.locator('#datesRows [data-identity="2024"]').click()
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(3)
    before = grid.evaluate_all("els => els.map(el => el.dataset.id)")
    order = page.locator("#datesOrder")
    expect(order).to_have_accessible_name("Newest first")
    order.press("Space")
    expect(order).to_have_accessible_name("Oldest first")
    expect(order).to_be_focused()
    assert rows.evaluate_all("els => els.map(el => el.dataset.identity)") == [
        "2024", "2024-03", "2024-03-10", "2024-03-12", "2024-06-15", "2025-12-20", "none",
    ]
    expect(rows.first).to_have_attribute("aria-pressed", "true")
    assert grid.evaluate_all("els => els.map(el => el.dataset.id)") == before
    page.locator("#datesList").click()
    expect(rows.first).to_have_attribute("data-identity", "2024-03-10")
    expect(rows.last).to_contain_text("Unknown date")
    page.locator("#datesFind").fill("March 1")
    expect(rows).to_have_count(2)
    order.click()
    expect(rows.first).to_have_attribute("data-identity", "2024-03-12")
    expect(page.locator("#datesFind")).to_have_value("March 1")


def test_date_order_follows_browse_highlights_and_library(live_server, page):
    url = live_server["url"]
    page.goto(url + "/browse")
    page.locator("#datesNavigation summary").click()
    page.locator("#datesList").click()
    page.get_by_role("button", name="Newest first", exact=True).click()
    page.goto(url + "/highlights")
    page.locator("#datesNavigation summary").click()
    expect(page.locator("#datesOrder")).to_have_accessible_name("Oldest first")
    expect(page.locator("#datesRows .species-target").first).to_contain_text("March 10, 2024")

    page.goto(url + "/library?source=library")
    page.locator("#viewAxes summary", has_text="Dates").click()
    days = page.locator('#viewAxes .lv-grow[data-row^="2024-"]')
    expect(days.first).to_have_attribute("data-row", "2024-03-10")
    expect(page.locator("#viewSort")).to_have_value("date_desc")
    page.locator(".lv-card input").first.check()
    page.get_by_role("button", name="Oldest first", exact=True).click()
    expect(days.first).to_have_attribute("data-row", "2024-06-15")
    expect(page.locator(".lv-card input").first).to_be_checked()
    page.reload()
    expect(page.locator("#datesOrder")).to_have_accessible_name("Newest first")
    expect(days.first).to_have_attribute("data-row", "2024-06-15")
    page.goto(url + "/browse?classic=1")
    page.locator("#datesNavigation summary").click()
    expect(page.locator("#datesRows .species-target").first).to_contain_text("June 15, 2024")


def test_dates_places_and_highlights(live_server, page):
    url, db = live_server["url"], live_server["db"]
    ids = live_server["data"]["photos"]
    db.conn.execute("UPDATE photos SET quality_score = 0.9")
    db.conn.execute("UPDATE keywords SET is_species = 1 WHERE name IN ('Red-tailed Hawk', 'American Robin')")
    db.conn.executemany(
        "INSERT INTO keywords (id, name, parent_id, type, place_id) VALUES (?,?,?,'location',?)",
        [(501, "Brazil", None, "br"), (502, "Camp", 501, "camp")],
    )
    db.conn.executemany(
        "INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,?)",
        [(ids[0], 502), (ids[1], 501), (ids[3], 502)],
    )
    db.commit()
    page.goto(url + "/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(5)
    page.locator("#datesNavigation summary").click()
    page.locator("#datesList").click()
    days = page.locator("#datesRows .species-target")
    expect(days.first).to_contain_text("June 15, 2024")
    days.last.click()
    expect(grid).to_have_count(3)
    page.locator("#placesNavigation summary").click()
    page.get_by_role("button", name="Expand Brazil").click()
    page.locator('#placesRows [data-identity="place:br:only"]').click()
    expect(grid).to_have_attribute("data-id", str(ids[1]))
    page.locator('#placesRows [data-identity="place:camp"]').click()
    expect(grid).to_have_attribute("data-id", str(ids[0]))
    grid.click()
    expect(page.locator("#detailPath")).to_have_text("/photos/park/hawk1.jpg")
    expect(page.locator("#locationFilled")).to_contain_text("Camp")
    page.locator("#calToggle").click()
    expect(page.locator("#calGrid .selected")).to_have_attribute("data-date", "2024-03-10")
    page.locator('#calGrid [data-date="2024-06-15"]').click()
    expect(grid).to_have_attribute("data-id", str(ids[3]))
    page.goto(url + "/highlights")
    expect(page.locator(".bucket-title").first).to_contain_text("American Robin")
    expect(page.locator(".highlights-card")).to_have_count(1)
    expect(page.locator("#navigationChoices")).to_contain_text("Camp")
    page.get_by_role("button", name="Clear dates").click()
    expect(page.locator(".highlights-card")).to_have_count(2)
    page.goto(url + "/browse")
    expect(grid).to_have_count(2)
    page.get_by_role("button", name="Clear places").click()
    expect(grid).to_have_count(5)
    park = live_server["data"]["folders"][0]
    page.locator(f'#folderTree [data-folder-id="{park}"]').click()
    expect(grid).to_have_count(3)
    page.locator(f'#grid .grid-card[data-id="{ids[0]}"]').click()
    expect(page.locator("#detailPath")).to_have_text("/photos/park/hawk1.jpg")
    expect(page.locator("#locationFilled")).to_contain_text("Camp")
    page.locator("#clearFolder").click()
    expect(grid).to_have_count(5)


def test_group_by_keeps_every_card_once(live_server, page):
    page.goto(live_server["url"] + "/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(5)
    groups = page.locator("#grid .browse-group")
    for group, headings in [("day", ["2024-03-10", "2024-06-15"]),
                            ("folder", ["/photos/park", "/photos/yard"]),
                            ("place", ["No place tag"]), ("", [])]:
        page.select_option("#groupBy", group)
        expect(groups).to_have_text(headings)
        expect(grid).to_have_count(5)
        assert sorted(grid.evaluate_all("els => els.map(e => +e.dataset.id)")) == live_server["data"]["photos"]


def test_continued_group_has_one_heading(live_server, page):
    db = live_server["db"]
    for i in range(55):
        photo_ingest.add_photo(
            db, folder_id=live_server["data"]["folders"][0],
            filename=f"bird{i}.jpg", extension=".jpg", file_size=1000 + i,
            file_mtime=1.0, timestamp="2024-03-10T11:00:00",
        )
    db.commit()
    page.goto(live_server["url"] + "/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid.first).to_be_visible()
    page.select_option("#groupBy", "day")
    expect(page.locator("#grid .browse-group").first).to_have_text("2024-03-10")
    grid.last.scroll_into_view_if_needed()
    expect(grid).to_have_count(60)
    expect(page.locator("#grid .browse-group")).to_have_text(["2024-03-10", "2024-06-15"])
    grid.nth(25).evaluate("card => card.scrollIntoView({block: 'center'})")
    anchor = page.evaluate("pageModules.anchors.captureBrowseViewportAnchor()")
    page.select_option("#groupBy", "folder")
    expect(page.locator("#grid .browse-group").first).to_have_text("/photos/park")
    page.wait_for_function("""anchor => {
      const card = pageModules.grid.getGridCard(anchor.photoId);
      const box = document.querySelector('#gridContainer').getBoundingClientRect();
      return card && Math.abs(card.getBoundingClientRect().top - box.top - anchor.topOffset) < 4;
    }""", arg=anchor)


def test_folder_paths_and_direct_membership(live_server, page):
    db = live_server["db"]
    root = live_server["data"]["folders"][0]
    mid = workspace_folders.add_folder(db, "/photos/park/trips", parent_id=root, workspace_root=False)
    leaf = workspace_folders.add_folder(db, "/photos/park/trips/birds", parent_id=mid, workspace_root=False)
    bird = live_server["data"]["photos"][0]
    db.conn.execute("UPDATE photos SET folder_id = ? WHERE id = ?", (leaf, bird))
    db.commit()
    page.goto(live_server["url"] + "/browse")
    grid = page.locator("#grid .grid-card")
    expect(grid).to_have_count(5)
    park = page.locator(f'#folderTree [data-folder-id="{root}"]')
    trips = page.locator(f'#folderTree [data-folder-id="{mid}"]')
    birds = page.locator(f'#folderTree [data-folder-id="{leaf}"]')
    park.locator(".tree-toggle").click()
    expect(trips).to_have_count(0)
    expect(birds).to_contain_text("/photos/park/trips/birds")
    page.select_option("#folderMode", "full")
    expect(trips).to_be_visible()
    park.locator(".folder-name").click()
    expect(grid).to_have_count(3)
    page.locator("#folderSubtree").uncheck()
    expect(grid).to_have_count(2)
    expect(park.locator(".count")).to_have_text("2")
    page.select_option("#folderMode", "list")
    expect(trips).to_have_count(0)
    expect(grid).to_have_count(2)
    birds.locator(".folder-name").click()
    expect(grid).to_have_attribute("data-id", str(bird))
    page.reload()
    expect(grid).to_have_attribute("data-id", str(bird))
    expect(page.locator("#folderSubtree")).not_to_be_checked()
    expect(page.locator("#folderMode")).to_have_value("list")


def test_folder_count_retry_keeps_the_filtered_view(live_server, page):
    page.route("**/api/browse/navigation/folders", lambda route: route.abort(), times=1)
    page.goto(live_server["url"] + "/browse")
    page.locator("#datesNavigation summary").click()
    page.locator("#datesList").click()
    page.locator('#datesRows [data-identity="2024-03-10"]').click()
    expect(page.locator("#grid .grid-card")).to_have_count(3)
    expect(page.locator("#folderCountNotice")).to_be_visible()
    expect(page.locator("#folderTree .count").first).to_have_text("—")
    page.locator("#retryFolderCounts").click()
    expect(page.locator("#folderCountNotice")).to_be_hidden()
    expect(page.locator("#folderTree .count")).to_have_text(["3", "0"])
    expect(page.locator("#grid .grid-card")).to_have_count(3)


def test_dates_can_narrow_cull_while_the_first_grid_is_loading(live_server, page):
    page.set_default_timeout(5000)
    held = {}

    def hold_first(route):
        endpoint = route.request.url.rsplit("/", 1)[-1]
        if endpoint in held:
            route.continue_()
        else:
            held[endpoint] = route

    page.route("**/api/library/resolve", hold_first)
    page.route("**/api/library/navigation", hold_first)
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks', 'true')")
    with page.expect_request("**/api/library/resolve") as initial:
        page.goto(live_server["url"] + "/library?tool=cull&source=library")
    assert initial.value.post_data_json["stacks"]
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "true")
    expect(page.locator("#actionMenu")).to_have_js_property("inert", True)

    with page.expect_request("**/api/library/navigation"):
        page.locator("#viewAxes summary", has_text="Dates").click()
    expect(page.get_by_text("Loading dates…", exact=True)).to_be_visible()
    held["navigation"].continue_()
    page.get_by_label("Dates display").select_option("list")
    day = page.locator('#viewAxes [data-row="2024-03-10"]')
    expect(day).to_be_visible()
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "true")
    with page.expect_request("**/api/library/resolve") as filtered:
        day.click()
    assert filtered.value.post_data_json["view"]["choices"]["dates"] == {"id": "2024-03-10", "op": "under"}
    expect(page.locator(".lv-card")).to_have_count(3)
    expect(day).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#actionMenu")).to_have_js_property("inert", False)
    held["resolve"].abort()


def test_all_photos_dates_replace_folder_dates_before_the_grid(live_server, page):
    db = live_server["db"]
    park, yard = live_server["data"]["folders"]
    db.conn.execute("UPDATE photos SET timestamp='2026-06-15T10:00:00' WHERE folder_id=?", (yard,))
    db.commit()
    page.clock.install()
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks', 'true')")
    page.goto(live_server["url"] + f"/library?folder_id={park}")
    expect(page.locator("#coverage")).to_contain_text("3 photos")
    page.locator("#viewAxes summary", has_text="Dates").click()
    old = page.locator('#library-list-dates [data-row="2024-03-10"]')
    expect(old).to_be_visible()
    status = page.locator(".lv-list-status:has(+ #library-list-dates)")
    expect(status).to_have_text("Filtered by folder · 2024")

    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.locator("#allPhotos").click()
    expect(status).to_have_text("All photos · 2024–2026")
    recent = page.locator('#library-list-dates [data-row="2026-06-15"]')
    expect(recent).to_be_visible()
    expect(old).to_be_visible()

    page.clock.fast_forward(1000)
    page.clock.fast_forward(5000)
    grid = page.locator("#viewResults")
    progress = page.locator("#viewLoading")
    expect(grid).to_have_attribute("data-vireo-stale", "true")
    expect(grid).to_have_js_property("inert", True)
    expect(progress.locator(".vireo-loading-status-message")).to_have_text("Loading photos…")
    expect(progress.locator(".vireo-loading-status-hint")).to_be_hidden()
    expect(progress.locator(".vireo-loading-status-elapsed")).to_have_text(re.compile(r"\d+s"))

    recent.click()
    expect(page.locator("#coverage")).to_contain_text("2 photos")
    expect(progress).to_be_hidden()
    expect(grid).not_to_have_attribute("data-vireo-stale", "true")
    expect(recent).to_have_attribute("aria-pressed", "true")
    # Selecting a day leaves all the alternatives in Dates.
    expect(status).to_have_text("All photos · 2024–2026")
    held[0].abort()


def test_date_search_cannot_restore_previous_rows_after_an_error(live_server, page):
    park = live_server["data"]["folders"][0]
    page.goto(live_server["url"] + f"/library?folder_id={park}")
    page.locator("#viewAxes summary", has_text="Dates").click()
    dates = page.locator("#library-list-dates")
    expect(dates.locator(".lv-grow")).to_have_count(1)
    page.route("**/api/library/navigation", lambda route: route.fulfill(
        status=500, json={"error": "Dates unavailable"}), times=1)
    page.locator("#allPhotos").click()
    retry = dates.get_by_role("button", name="Retry")
    expect(retry).to_be_visible()
    page.get_by_label("Find dates").fill("March 10")
    page.get_by_label("Dates display").select_option("list")
    expect(dates.locator(".lv-grow")).to_have_count(0)
    retry.click()
    expect(dates.locator(".lv-grow")).to_have_count(1)
    page.get_by_label("Find dates").clear()
    expect(dates.locator(".lv-grow")).to_have_count(2)


def test_dates_wait_for_the_new_saved_view_without_showing_the_old_days(live_server, page):
    url = live_server["url"]
    catalog = page.request.get(url + "/api/library/views").json()["catalog"]
    page.request.post(url + "/api/library/views", data={
        "action": "create", "catalog": catalog, "name": "Hawks",
        "view": {"version": 1, "source": {"kind": "library"},
                 "rules": [{"field": "metadata", "op": "contains", "value": "hawk"}]},
    })
    page.goto(url + "/library?source=library")
    dates = page.locator("#viewAxes summary", has_text="Dates")
    dates.click()
    page.get_by_label("Dates display").select_option("list")
    days = page.locator("#library-list-dates .lv-grow")
    expect(days).to_have_count(2)
    caption = page.get_by_text("All photos · 2024", exact=True)
    expect(caption).to_be_visible()
    dates.click()

    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.locator("#navPhotoView").select_option(label="Hawks")
    dates.click()
    expect(page.locator("#browseSections > details[open]").get_by_text("Opening view…")).to_be_visible()
    expect(days.first).to_be_hidden()
    expect(caption).to_be_hidden()
    held[0].continue_()
    expect(days).to_have_count(1)
    expect(days).to_have_attribute("data-row", "2024-03-10")
    expect(days).to_be_visible()
    expect(page.get_by_text("Hawks · 2024", exact=True)).to_be_visible()


def test_browse_section_order_preserves_filters_and_selection(live_server, page):
    page.goto(live_server["url"] + "/library?source=library")
    sections = page.locator("#viewAxes details:not(.lv-range) > summary")
    groups = page.locator("#viewAxes h3")
    defaults = ["Dates", "Folders", "Taxa", "Places", "Trips", "Predicted species", "Imports", "Cameras", "Lenses"]
    expect(sections).to_have_text(defaults)
    expect(groups).to_have_count(0)
    sections.first.click()
    page.get_by_label("Dates display").select_option("list")
    page.locator('#viewAxes [data-row="2024-03-10"]').click()
    expect(page.locator(".lv-card")).to_have_count(3)
    checked = page.locator(".lv-card input").first
    checked.check()
    page.get_by_label("Find dates").fill("March")

    toggle = page.locator("#reorderSections")
    toggle.click()
    rows = page.locator("#sectionRows span")
    rows.nth(2).drag_to(rows.first)
    expect(rows.first).to_have_text("Taxa")
    up = page.get_by_role("button", name="Move Cameras up")
    up.press("Enter")
    expect(up).to_be_focused()
    toggle.click()
    custom = ["Taxa", "Dates", "Folders", "Places", "Trips", "Predicted species", "Cameras", "Imports", "Lenses"]
    expect(sections).to_have_text(custom)
    expect(groups).to_have_count(0)
    expect(page.get_by_label("Find dates")).to_be_visible()
    expect(page.get_by_label("Find dates")).to_have_value("March")
    expect(checked).to_be_checked()
    expect(page.locator(".lv-card")).to_have_count(3)
    page.reload()
    expect(sections).to_have_text(custom)
    toggle.click()
    page.get_by_role("button", name="Restore defaults").click()
    toggle.click()
    page.reload()
    expect(sections).to_have_text(defaults)
    expect(groups).to_have_count(0)

    toggle.click()
    rows.nth(6).drag_to(rows.first)
    toggle.click()
    expect(sections.first).to_have_text("Imports")
    expect(groups).to_have_count(0)


def test_website_keeps_browse_only_section_when_reordering(live_server, page):
    url = live_server["url"]
    page.goto(url + "/library?source=library")
    page.locator("#reorderSections").click()
    page.get_by_role("button", name="Move Predicted species up").click()
    page.get_by_test_id("nav-website").press("Enter")
    sections = page.locator("#viewAxes details:not(.lv-range) > summary")
    expect(sections).to_have_text(["Dates", "Folders", "Taxa", "Places", "Trips", "Imports", "Cameras", "Lenses"])
    page.locator("#reorderSections").click()
    page.get_by_role("button", name="Move Dates down").press("Space")
    page.locator("#reorderSections").click()
    expect(sections.first).to_have_text("Folders")
    page.goto(url + "/library")
    expect(sections).to_have_text([
        "Folders", "Dates", "Taxa", "Places", "Predicted species", "Trips", "Imports", "Cameras", "Lenses",
    ])


def _library_section(page, title):
    summary = page.locator("summary", has_text=re.compile(f"^{re.escape(title)}$"))
    section = page.locator("#viewAxes details:not(.lv-range)", has=summary)
    if section.get_attribute("open") is None:
        section.locator(":scope > summary").click()
    return section


def test_library_species_tree_aligns_siblings_and_indents_children(live_server, page):
    nodes = [
        {"id": key, "label": label, "parent": parent, "tree_parent": parent,
         "visible": True, "op": "under", "count": 1}
        for key, label, parent in [
            ("birds", "Birds", None),
            ("cormorant", "Double-crested Cormorant", "birds"),
            ("ducks", "Ducks, Geese, and Swans", "birds"),
            ("mallard", "Mallard", "ducks"),
        ]
    ]
    page.route("**/api/library/navigation", lambda route: route.fulfill(json={"nodes": nodes}))
    page.goto(live_server["url"] + "/library?source=library")
    section = _library_section(page, "Taxa")
    section.get_by_role("button", name="Expand Birds").click()
    section.get_by_role("button", name="Expand Ducks").click()

    def left(key):
        return section.locator(f'[data-row="{key}"]').bounding_box()["x"]

    assert left("birds") < left("cormorant") == left("ducks") < left("mallard")
    section.get_by_label("Taxa display").select_option("list")
    assert left("mallard") == left("cormorant")
    expect(section.locator("[aria-expanded]")).to_have_count(0)
    section.get_by_label("Taxa display").select_option("tree")
    section.get_by_role("searchbox").fill("Ducks")
    assert left("ducks") == section.locator(".lv-list").bounding_box()["x"]


def test_library_list_dividers_resize_independently_and_reset(live_server, page):
    nodes = [{"id": str(i), "label": f"Bird {i}", "visible": True, "count": 1} for i in range(30)]
    page.route("**/api/library/navigation", lambda route: route.fulfill(json={"nodes": nodes}))
    page.set_viewport_size({"width": 1200, "height": 800})
    page.goto(live_server["url"] + "/library?source=library")
    section = _library_section(page, "Taxa")
    rows = section.locator(".lv-list")
    expect(rows.locator(".lv-grow")).to_have_count(30)
    divider = section.get_by_role("separator", name="Taxa list height")
    expect(divider).to_have_attribute("aria-orientation", "horizontal")
    initial = rows.bounding_box()["height"]
    divider.evaluate("el => el.scrollIntoView({block:'center'})")
    divider.hover()
    box = divider.bounding_box()
    page.mouse.down()
    page.mouse.move(box["x"] + 20, box["y"] + box["height"] / 2 + 80, steps=5)
    page.mouse.up()
    taller = rows.bounding_box()["height"]
    assert taller > initial + 70
    page.reload()
    _library_section(page, "Taxa")
    expect(rows.locator(".lv-grow")).to_have_count(30)
    expect(divider).to_have_attribute("aria-valuenow", str(int(taller)))
    assert rows.bounding_box()["height"] == taller
    divider.press("ArrowUp")
    assert rows.bounding_box()["height"] == taller - 10
    other = _library_section(page, "Places")
    expect(other.locator(".lv-grow")).to_have_count(30)
    assert other.locator(".lv-list").bounding_box()["height"] == initial
    divider.dblclick()
    assert rows.bounding_box()["height"] == initial


def test_library_audit_coverage_in_dates_and_calendar(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2024-03-11' WHERE id=?", (ids[2],))
        coverage = db.audit.coverage
        coverage.start()
        for name in RULES:
            coverage.stage(name, None)
            for pid, stamp in [(ids[0], "2026-12-26T23:30:00"), (ids[2], "2026-12-27T01:00:00")]:
                db.conn.execute("""
                    INSERT INTO photo_audit_checks SELECT id, '', ?, ?, ?, evidence, settings
                    FROM audit_targets WHERE id=?
                """, (name, len(RULES[name]), stamp, pid))
    page.goto(live_server["url"] + "/library?source=library")
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.get_by_label("Dates display").select_option("list")

    def check(picker, attr):
        partial = picker.locator(f'button[{attr}="2024-03-10"]')
        expect(partial).to_have_attribute("data-audit", "partial")
        expect(partial).to_have_accessible_name(re.compile("Partially audited · 1 of 2 up to date · Last check Dec 26, 2026"))
        full = picker.locator(f'button[{attr}="2024-03-11"]')
        expect(full).to_have_attribute("data-audit", "full")
        expect(full).to_have_attribute("title", re.compile("Fully audited.*Last check Dec 27, 2026"))
        empty = picker.locator(f'button[{attr}="2024-06-15"]')
        expect(empty).to_have_attribute("data-audit", "none")
        expect(empty).to_have_attribute("title", re.compile("No audit recorded$"))
        return partial

    check(page.locator("#library-list-dates"), "data-row")
    page.locator("#libraryMaintenance summary").click()
    page.locator("#calendarGrid").click()
    check(page.locator(".lv-months"), "data-date").click()
    expect(page.locator(".lv-card")).to_have_count(2)


def test_library_dates_shift_click_a_run_and_command_click_single_days(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    days = ["2024-03-10", "2024-03-11", "2024-03-12", "2024-03-14", "2024-06-15"]
    db.conn.executemany("UPDATE photos SET timestamp=? WHERE id=?",
                        [(day + "T09:00:00", pid) for day, pid in zip(days, ids, strict=True)])
    db.commit()
    page.goto(live_server["url"] + "/library?source=library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    page.locator("#viewAxes summary", has_text="Dates").click()
    dates = page.locator("#viewAxes details:not(.lv-range)", has=page.locator("summary", has_text="Dates"))
    expect(dates.locator("summary").first).to_have_attribute("title", re.compile("Shift-click chooses"))
    dates.get_by_label("Dates display").select_option("list")
    chips = page.locator("#filterChips")

    def row(day):
        return dates.locator(f'.lv-grow[data-row="{day}"]')

    row("2024-03-10").click()
    expect(cards).to_have_count(1)
    row("2024-03-14").click(modifiers=["Shift"])
    expect(cards).to_have_count(4)
    expect(chips).to_contain_text("Dates: 4 days in Mar 10 – 14, 2024")
    for day in days[:4]:
        expect(row(day)).to_have_attribute("aria-pressed", "true")
    expect(row("2024-06-15")).to_have_attribute("aria-pressed", "false")

    row("2024-03-11").click(modifiers=["ControlOrMeta"])
    expect(cards).to_have_count(3)
    expect(row("2024-03-11")).to_have_attribute("aria-pressed", "false")
    expect(row("2024-03-11")).to_be_focused()
    expect(chips).to_contain_text("Dates: Mar 10, 2024, Mar 12, 2024, and Mar 14, 2024")
    # Shift-click extends from the last day Command-clicked.
    row("2024-06-15").click(modifiers=["Shift"])
    expect(cards).to_have_count(4)
    expect(row("2024-03-10")).to_have_attribute("aria-pressed", "false")

    page.reload()
    expect(cards).to_have_count(4)
    expect(dates.get_by_label("Dates display")).to_be_visible()
    expect(row("2024-06-15")).to_have_attribute("aria-pressed", "true")
    expect(row("2024-03-10")).to_have_attribute("aria-pressed", "false")

    # A month stands for its days, so Command-click can drop one day from it.
    dates.get_by_label("Dates display").select_option("tree")
    # The restored set opened the months that hold its days.
    dates.locator('.lv-grow[data-row="2024-03"]').click()
    expect(cards).to_have_count(4)
    row("2024-03-12").click(modifiers=["ControlOrMeta"])
    expect(cards).to_have_count(3)
    expect(chips).to_contain_text("Dates: Mar 10, 2024, Mar 11, 2024, and Mar 14, 2024")
    chips.get_by_role("button", name=re.compile("^Dates:")).click()
    expect(cards).to_have_count(5)


def test_library_folder_tree_names_the_parent_a_compact_row_replaces(live_server, page):
    db = live_server["db"]
    _park, yard = live_server["data"]["folders"]
    # yard now holds one subfolder and no photos of its own, so Tree leaves its row out.
    year = workspace_folders.add_folder(db, "/photos/yard/2026", parent_id=yard, workspace_root=False)
    db.conn.execute("UPDATE photos SET folder_id = ? WHERE folder_id = ?", (year, yard))
    db.commit()
    page.goto(live_server["url"] + "/library?source=library")
    folders = _library_section(page, "Folders")

    row = folders.locator(f'.lv-grow[data-row="{year}"]')
    names = folders.locator(".lv-grow[data-row]")
    expect(names).to_have_text(["park", "yard/2026"])
    expect(row).to_have_attribute("aria-label", re.compile(r"^yard/2026 · "))
    expect(folders.locator(f'.lv-grow[data-row="{yard}"]')).to_have_count(0)

    # List sorts by the leaf name, without the compact parent.
    folders.get_by_label("Folders display").select_option("list")
    expect(names).to_have_text(["2026", "park"])

    # Full paths keeps every level, so each row has its own name again.
    folders.get_by_label("Folders display").select_option("full")
    expect(folders.locator(f'.lv-grow[data-row="{yard}"]')).to_contain_text("yard")
    folders.get_by_role("button", name="Expand yard").click()
    expect(row).to_have_text(re.compile(r"^2026"))


def test_library_folders_combine_and_exclude_without_a_mode(live_server, page):
    db = live_server["db"]
    park, yard = live_server["data"]["folders"]
    birds = workspace_folders.add_folder(db, "/photos/park/birds", parent_id=park, workspace_root=False)
    db.conn.execute("UPDATE photos SET folder_id = ? WHERE id = ?", (birds, live_server["data"]["photos"][0]))
    db.commit()
    page.goto(live_server["url"] + "/library?source=library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    folders = _library_section(page, "Folders")
    expect(page.get_by_role("button", name="Library folders…")).to_have_count(1)
    expect(folders.locator("#libraryFolders")).to_be_visible()
    expect(folders.get_by_label("Choose folders")).to_have_count(0)
    expect(folders.locator("summary").first).to_have_attribute("title", re.compile("-click to combine folders"))
    chosen = folders.locator(".lv-chosen")
    expect(chosen).to_be_hidden()

    row = folders.locator(f'.lv-grow[data-row="{park}"]')
    expect(row).to_have_text("park")
    expect(row).to_have_attribute("title", "/photos/park")
    folders.get_by_label("Folders display").select_option("full")
    expect(row).to_contain_text("/photos/park")
    folders.get_by_label("Folders display").select_option("tree")

    row.click()
    expect(cards).to_have_count(3)
    expect(chosen).to_contain_text("1 folder ·")
    other = folders.locator(f'.lv-grow[data-row="{yard}"]')
    other.click(modifiers=["ControlOrMeta"])
    expect(cards).to_have_count(5)
    expect(chosen).to_contain_text("2 folders ·")
    expect(row).to_have_attribute("aria-pressed", "true")
    expect(other).to_have_attribute("aria-pressed", "true")
    expect(other).to_be_focused()

    folders.get_by_role("button", name="Expand park").click()
    omit = folders.get_by_role("button", name="Exclude birds")
    expect(omit).to_have_css("opacity", "0")
    expect(folders.get_by_role("button", name="Exclude park")).to_have_count(0)
    folders.locator(f'.lv-grow[data-row="{birds}"]').hover()
    expect(omit).to_have_css("opacity", "1")
    omit.click()
    expect(cards).to_have_count(4)
    expect(chosen).to_contain_text("2 folders, 1 excluded ·")
    expect(omit).to_have_attribute("aria-pressed", "true")
    expect(omit).to_be_focused()
    expect(folders.locator(".lv-excluded")).to_contain_text("Excluded")

    page.reload()
    folders = _library_section(page, "Folders")
    expect(cards).to_have_count(4)
    expect(chosen).to_contain_text("2 folders, 1 excluded ·")
    expect(folders.locator(".lv-excluded")).to_contain_text("birds")
    expect(row).to_have_attribute("aria-pressed", "true")

    other.focus()
    other.press("ControlOrMeta+Enter")
    expect(cards).to_have_count(2)
    expect(chosen).to_contain_text("1 folder, 1 excluded ·")
    expect(other).to_have_attribute("aria-pressed", "false")
    chosen.get_by_role("button", name="Clear").click()
    expect(cards).to_have_count(5)
    expect(chosen).to_be_hidden()


def test_library_sidebar_says_what_each_empty_section_lacks(live_server, page):
    db = live_server["db"]
    db.conn.execute(
        "UPDATE photos SET timestamp = '2024-03-11T08:00:00' WHERE id = ?", (live_server["data"]["photos"][1],),
    )
    db.commit()
    page.goto(live_server["url"] + "/library?source=library")
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(_library_section(page, "Trips").locator(".lv-grow")).to_contain_text("Mar 10–11, 2024")
    for title, empty in [
        ("Imports", "No imports recorded"),
        ("Cameras", "No camera names recorded"),
        ("Lenses", "No lens names recorded"),
    ]:
        section = _library_section(page, title)
        expect(section.locator(".lv-list")).to_have_text(empty)
        section.get_by_role("searchbox").fill("zzz")
        expect(section.locator(".lv-list")).to_have_text("No matches")

    tools = page.locator("#libraryMaintenance")
    tools.locator("summary").click()
    expect(tools.locator("li")).to_have_text([
        "Reopen review…", "Manage smart collections…", "Open Inspect on double-click",
        "Detailed grid", "Detection boxes", "Calendar heatmap", "Import photos", "Storage",
        "Folders and history", "Rescan folders…", "Manage videos…",
    ])
    expect(page.locator("#librarySidebar summary", has_text="About library views")).to_have_count(0)
    expect(page.get_by_role("button", name="About library views")).to_have_count(0)


def test_customize_sidebar_keeps_active_filters_and_remembers_sections(live_server, page):
    page.goto(live_server["url"] + "/library?source=library")
    dates = _library_section(page, "Dates")
    dates.get_by_label("Dates display").select_option("list")
    dates.locator('[data-row="2024-03-10"]').click()
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(3)
    dates.locator("summary").first.click()
    expect(dates.locator("summary").first).to_have_attribute("aria-description", "Filter applied")
    species = _library_section(page, "Taxa")
    cards.first.locator("input").check()
    customize = page.locator("#reorderSections")
    customize.click()
    page.get_by_role("checkbox", name="Show Dates").uncheck()
    page.get_by_role("checkbox", name="Show Lenses").uncheck()
    customize.click()
    expect(dates).to_be_hidden()
    expect(cards.first.locator("input")).to_be_checked()
    expect(cards).to_have_count(3)
    page.reload()
    expect(cards).to_have_count(3)
    expect(dates).to_be_hidden()
    expect(species.get_by_label("Find taxa")).to_be_visible()
    page.locator("#filterChips button", has_text="Mar 10").click()
    expect(cards).to_have_count(5)

    customize.click()
    page.get_by_role("button", name="Collapse all", exact=True).click()
    customize.click()
    expect(species.get_by_label("Find taxa")).to_be_hidden()
    customize.click()
    page.get_by_role("button", name="Restore defaults").click()
    customize.click()
    page.reload()
    expect(dates).to_be_visible()
    expect(page.locator("#browseSections > details:visible")).to_have_count(9)
    expect(page.locator("#browseSections > details[open]")).to_have_count(0)


def test_view_arrows_and_clear_controls_share_browser_history(live_server, page):
    page.goto(live_server["url"] + "/library?source=library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    back = page.get_by_role("button", name="Back to previous view")
    forward = page.get_by_role("button", name="Forward to next view")
    expect(page.locator("#viewHistory")).to_be_hidden()
    expect(page.locator("#savedSection")).to_be_hidden()
    dates = _library_section(page, "Dates")
    dates.get_by_label("Dates display").select_option("list")
    dates.locator('[data-row="2024-03-10"]').click()
    expect(cards).to_have_count(3)
    search = page.locator("#findPhotos")
    search.fill("hawk1")
    expect(cards).to_have_count(1)
    cards.first.locator("input").check()
    expect(page.get_by_role("button", name="Clear all filters", exact=True)).to_be_visible()
    page.get_by_role("button", name="Clear search", exact=True).click()
    expect(cards).to_have_count(3)
    expect(page.locator(".lv-card input:checked")).to_have_count(1)
    expect(page.locator("#filterChips")).to_contain_text("Mar 10")
    back.click()
    expect(cards).to_have_count(1)
    expect(search).to_have_value("hawk1")
    page.go_back()
    expect(cards).to_have_count(3)
    expect(search).to_have_value("")
    back.click()
    expect(cards).to_have_count(5)
    expect(back).to_be_disabled()
    page.reload()
    expect(cards).to_have_count(5)
    forward.click()
    expect(cards).to_have_count(3)
    expect(dates.locator('[data-row="2024-03-10"]')).to_have_attribute("aria-pressed", "true")
    expect(forward).to_be_enabled()
    search.fill("hawk2")
    expect(cards).to_have_count(1)
    expect(forward).to_be_disabled()
    page.get_by_role("button", name="Clear all filters", exact=True).click()
    expect(cards).to_have_count(5)
    expect(search).to_have_value("")
    expect(page.locator("#filterChips button")).to_have_count(0)
