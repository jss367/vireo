"""Cross-section scope, calendar, grouping and physical folder navigation."""

from playwright.sync_api import expect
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
    page.locator("#viewAxes summary", has_text="Dates").click()
    expect(page.locator("#datesOrder")).to_have_accessible_name("Newest first")
    expect(days.first).to_have_attribute("data-row", "2024-06-15")
    page.locator("#libraryMaintenance summary").click()
    page.locator("#leaveLibrary").click()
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


def test_browse_section_order_preserves_filters_and_selection(live_server, page):
    page.goto(live_server["url"] + "/library?source=library")
    sections = page.locator("#viewAxes details:not(.lv-range) > summary")
    groups = page.locator("#viewAxes h3")
    defaults = ["Dates", "Folders", "Species", "Places", "Trips", "Predicted species", "Imports", "Cameras", "Lenses"]
    expect(sections).to_have_text(defaults)
    expect(groups).to_have_text(["Find photos", "Manage photos", "Equipment"])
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
    expect(rows.first).to_have_text("Species")
    up = page.get_by_role("button", name="Move Cameras up")
    up.press("Enter")
    expect(up).to_be_focused()
    toggle.click()
    custom = ["Species", "Dates", "Folders", "Places", "Trips", "Predicted species", "Cameras", "Imports", "Lenses"]
    expect(sections).to_have_text(custom)
    expect(groups).to_have_count(0)
    expect(page.get_by_label("Find dates")).to_be_visible()
    expect(page.get_by_label("Find dates")).to_have_value("March")
    expect(checked).to_be_checked()
    expect(page.locator(".lv-card")).to_have_count(3)
    page.reload()
    expect(sections).to_have_text(custom)
    toggle.click()
    page.get_by_role("button", name="Reset order").click()
    toggle.click()
    page.reload()
    expect(sections).to_have_text(defaults)
    expect(groups).to_have_count(3)


def test_website_keeps_browse_only_section_when_reordering(live_server, page):
    url = live_server["url"]
    page.goto(url + "/library?source=library")
    page.locator("#reorderSections").click()
    page.get_by_role("button", name="Move Predicted species up").click()
    page.get_by_test_id("nav-website").press("Enter")
    sections = page.locator("#viewAxes details:not(.lv-range) > summary")
    expect(sections).to_have_text(["Dates", "Folders", "Species", "Places", "Trips", "Imports", "Cameras", "Lenses"])
    page.locator("#reorderSections").click()
    page.get_by_role("button", name="Move Dates down").press("Space")
    page.locator("#reorderSections").click()
    expect(sections.first).to_have_text("Folders")
    page.goto(url + "/library")
    expect(sections).to_have_text([
        "Folders", "Dates", "Species", "Places", "Predicted species", "Trips", "Imports", "Cameras", "Lenses",
    ])
