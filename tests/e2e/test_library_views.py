"""Saved views follow one browser tab and never change workspace membership."""

import re

import pytest
from PIL import Image
from playwright.sync_api import expect

from e2e.library_filters import add_filter, add_rating_filter


def _open_page(page, label):
    page.locator("#navOverflowBtn").click()
    page.locator("#navPageSearch").fill(label)
    page.locator("#navPageResults button", has_text=label).first.click()
    expect(page.locator("#navOverflowMenu")).to_be_hidden()


def _open_species_checklist(page):
    _open_page(page, "Highlights")
    # The buttons work once the page's modules have run, which fills this line.
    expect(page.locator("#meta")).to_contain_text("species")
    page.locator("#speciesChecklist").click()


def _return_to_library(page):
    # The tab strip renders after the navbar has bound its buttons.
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    page.locator("#navLibrary").click()


def test_photo_sharpens_from_cached_preview_and_keeps_it_on_original_error(live_server, page, tmp_path):
    pid = live_server["data"]["photos"][-1]
    previews = tmp_path / "previews"
    previews.mkdir(exist_ok=True)
    Image.new("RGB", (1920, 1280)).save(previews / f"{pid}_1920.jpg")
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    held = []
    preview = f"**/api/library/media/*/{pid}/preview?size=1920&v=*"
    page.route(preview, lambda route: held.append(route), times=1)
    with page.expect_request(preview):
        page.locator(f'.lv-card[data-photo="{pid}"] button').first.dblclick()
    expect(photo).to_have_js_property("naturalWidth", 100)
    held[0].continue_()
    expect(photo).to_have_js_property("naturalWidth", 1920)
    page.route("**/api/library/media/*/*/original?v=*", lambda route: route.abort())
    page.locator("#dialogBody").get_by_role("button", name="1:1", exact=True).click()
    expect(page.locator("#dialogBody")).to_contain_text("Original unavailable")
    expect(photo).to_have_js_property("naturalWidth", 1920)


def test_library_picks_fitted_pixels_and_upgrades_on_resize_and_zoom(live_server, page, tmp_path):
    # At 2x the photo needs 1,377 pixels. Counting the black bars would
    # incorrectly request 2,560 on the first open.
    page.set_viewport_size({"width": 1400, "height": 820})
    page.add_init_script("Object.defineProperty(window, 'devicePixelRatio', {value: 2, configurable: true})")
    for pid in live_server["data"]["photos"]:
        Image.new("RGB", (300, 200)).save(tmp_path / "thumbs" / f"{pid}.jpg")
    image = tmp_path / "preview.jpg"
    Image.new("RGB", (900, 600)).save(image)
    page.route("**/api/library/media/*/*/preview?*", lambda route: route.fulfill(path=image))
    page.route("**/api/library/media/*/*/original?v=*", lambda route: route.fulfill(path=image))
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    page.locator(".lv-card button").first.dblclick()
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=1920&v=[^&]+$"))
    page.set_viewport_size({"width": 1400, "height": 1500})
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=2560&v=[^&]+$"))
    page.evaluate("Object.defineProperty(window, 'devicePixelRatio', {value: 3})")
    page.set_viewport_size({"width": 1400, "height": 1501})
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=3840&v=[^&]+$"))
    page.evaluate("Object.defineProperty(window, 'devicePixelRatio', {value: 4})")
    page.set_viewport_size({"width": 1400, "height": 1502})
    expect(photo).to_have_attribute("src", re.compile(r"/original\?v="))
    page.evaluate("Object.defineProperty(window, 'devicePixelRatio', {value: 1})")
    page.get_by_role("button", name="Next", exact=True).click()
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=1920&v=[^&]+$"))


def test_library_late_preview_cannot_replace_full_resolution(live_server, page, tmp_path):
    image = tmp_path / "original.jpg"
    Image.new("RGB", (2400, 1600)).save(image)
    held = []
    preview = "**/api/library/media/*/*/preview?*"
    page.route(preview, lambda route: held.append(route), times=1)
    page.route("**/api/library/media/*/*/original?v=*", lambda route: route.fulfill(path=image))
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    with page.expect_request(preview):
        page.locator(".lv-card button").first.dblclick()
    page.locator("#dialogBody").get_by_role("button", name="1:1", exact=True).click()
    expect(photo).to_have_js_property("naturalWidth", 2400)
    with page.expect_response(preview):
        held[0].fulfill(path=tmp_path / "thumbs" / "1.jpg")
    expect(photo).to_have_attribute("src", re.compile(r"/original\?v="))
    page.get_by_role("button", name="Next", exact=True).click()
    expect(page.locator("#dialogBody")).to_contain_text("Higher resolution unavailable")
    expect(photo).to_have_js_property("naturalWidth", 100)


def test_one_to_one_requests_the_original_and_says_so_while_it_loads(live_server, page, tmp_path):
    page.set_viewport_size({"width": 1040, "height": 780})
    original = tmp_path / "original.jpg"
    Image.new("RGB", (2400, 1600)).save(original)
    preview = tmp_path / "preview.jpg"
    Image.new("RGB", (1920, 1280)).save(preview)
    held = []
    page.route("**/api/library/media/*/*/preview?*", lambda route: route.fulfill(path=preview))
    page.route("**/api/library/media/*/*/original?v=*", lambda route: held.append(route))
    page.goto(live_server["url"] + "/library")
    viewer = page.locator("#dialogBody")
    photo = viewer.locator("img.lv-large")
    status = viewer.locator(".lv-controls [role=status]")
    page.locator(".lv-card button").first.dblclick()
    expect(photo).to_have_js_property("naturalWidth", 1920)
    expect(viewer.get_by_role("button", name="Edit photo")).to_be_visible()
    expect(viewer.get_by_role("button", name="Full resolution")).to_have_count(0)
    expect(status).to_have_text("")
    assert not held

    with page.expect_request("**/api/library/media/*/*/original?v=*"):
        viewer.get_by_role("button", name="1:1", exact=True).click()
    expect(status).to_have_text("Loading full resolution…")
    expect(photo).to_have_js_property("naturalWidth", 1920)
    held.pop().fulfill(path=original)
    expect(photo).to_have_js_property("naturalWidth", 2400)
    expect(status).to_have_text("")


def test_library_full_resolution_setting_and_cached_offline_photo(live_server, page, tmp_path):
    db = live_server["db"]
    online, offline = live_server["data"]["photos"][::3]
    previews = tmp_path / "previews"
    previews.mkdir(exist_ok=True)
    cached = previews / f"{offline}_2560.jpg"
    Image.new("RGB", (2560, 1600)).save(cached)
    with db.transaction():
        db.catalog_settings.update(db.catalog_key, config_overrides={"preview_max_size": 0})
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
        db.caches.preview_insert(offline, 2560, cached.stat().st_size)

    page.route(f"**/api/library/media/*/{online}/original?v=*", lambda route: route.fulfill(path=cached))
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    page.locator(f'.lv-card[data-photo="{online}"] button').first.dblclick()
    expect(photo).to_have_attribute("src", re.compile(r"/original\?v="))
    page.keyboard.press("Escape")
    page.locator(f'.lv-card[data-photo="{offline}"] button').first.dblclick()
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=2560&v=[^&]+$"))
    # 1:1 cannot reach an offline original, and says what it shows instead.
    status = page.locator("#dialogBody .lv-controls [role=status]")
    expect(status).to_have_text("")
    page.locator("#dialogBody").get_by_role("button", name="1:1", exact=True).click()
    expect(status).to_have_text("Original offline. 1:1 shows the cached 2,560 px preview.")
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=2560&v=[^&]+$"))
    page.locator("#dialogBody").get_by_role("button", name="Fit", exact=True).click()
    expect(status).to_have_text("")


def test_library_view_across_tools(live_server, page):
    url = live_server["url"]
    page.set_default_timeout(4000)
    page.goto(url + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.select_option('select[aria-label="Dates display"]', "list")
    page.locator('#viewAxes [data-row="2024-03-10"]').click()
    expect(cards).to_have_count(3)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("March trip")
    page.get_by_role("button", name="Save new live view", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("March trip")
    link = page.url
    expect(page.get_by_role("combobox", name="Photo view")).to_be_visible()
    expect(page.locator("#wsDropdown")).to_be_hidden()
    expect(page.locator("#viewTools")).to_have_count(0)
    expect(page.locator("#library nav")).to_have_count(0)
    assert "?view=" in link
    _open_page(page, "Dashboard")
    expect(page.locator("#viewResults tbody tr td").nth(1)).to_have_text("3")
    page.go_back()
    expect(cards).to_have_count(3)
    page.go_forward()
    expect(page.locator("#viewResults tbody tr td").nth(1)).to_have_text("3")
    page.goto(url + "/highlights")
    expect(page.locator("#navPhotoView option:checked")).to_have_text("March trip")
    expect(page.locator("#libraryViewName")).to_have_text("March trip")
    page.reload()
    expect(page.locator("#libraryViewName")).to_have_text("March trip")
    page.goto(link)
    expect(cards).to_have_count(3)
    cards.first.locator("button").first.dblclick()
    expect(page.locator("#dialogBody")).to_contain_text("Folder")
    page.keyboard.press("Escape")
    cards.first.locator("input").check()
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Fixed collection…").click()
    expect(page.locator("#dialogBody")).to_contain_text("1 photo ·")
    page.locator("#viewDialog").get_by_label("Collection name", exact=True).fill("My frames")
    page.locator("#dialogBody").get_by_text("Create collection").click()
    page.locator("#dialogBody").get_by_text("Open collection in Browse").click()
    expect(cards).to_have_count(1)
    expect(page.locator("#viewDialog")).to_be_hidden()
    page.goto(url + "/library?view=987654")
    expect(page.locator("#viewError")).to_be_visible()
    expect(cards).to_have_count(0)


def test_highlights_tab_opens_the_highlights_page_on_the_tabs_photo_view(live_server, page):
    url = live_server["url"]
    db = live_server["db"]
    db.conn.execute("UPDATE keywords SET is_species=1 WHERE name IN ('Red-tailed Hawk', 'American Robin')")
    db.commit()
    page.set_default_timeout(5000)
    picker = page.get_by_role("combobox", name="Photo view")
    rows = page.locator(".bucket-title")
    # A tab that never opened the Library has no photo view: the page keeps its own controls.
    page.goto(url + "/highlights")
    expect(page.locator("#folderSelect")).to_be_visible()
    expect(picker).to_be_hidden()
    expect(rows.first).to_be_visible()
    everything = rows.count()
    page.get_by_role("link", name="Entire library").click()
    expect(page).to_have_url(url + "/highlights")
    expect(picker.locator("option:checked")).to_have_text("All photos")
    expect(page.locator("#libraryViewName")).to_have_text("All photos")
    for own in ("#folderSelect", "#yearSelect", "#browseAxes", "#speciesView"):
        expect(page.locator(own)).to_be_hidden()
    expect(rows).to_have_count(everything, timeout=15000)
    # The Library narrows the view, and the tab opens the same page on it.
    page.get_by_role("link", name="Open these photos in the Library").click()
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#browseSections").get_by_text("Taxa", exact=True).click()
    page.locator("#viewAxes [data-row]", has_text="American Robin").first.press("Enter")
    expect(picker.locator("option:checked")).to_have_text("Filtered photos")
    page.wait_for_function("() => { const n = document.querySelectorAll('.lv-card').length; return n > 0 && n < 5; }")
    shown = page.locator(".lv-card").count()
    page.get_by_test_id("nav-highlights").click()
    expect(page).to_have_url(url + "/highlights")
    expect(page.get_by_test_id("nav-highlights")).to_have_attribute("aria-current", "page")
    expect(picker.locator("option:checked")).to_have_text("Filtered photos")
    expect(page.locator("#libraryViewName")).to_contain_text("American Robin")
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("American Robin")
    expect(page.locator("#toolSummary")).to_have_count(0)
    # The Library opens on the view the picker shows, whichever page changed it.
    page.get_by_test_id("nav-browse").click()
    expect(page.locator(".lv-card")).to_have_count(shown)
    page.get_by_test_id("nav-highlights").click()
    picker.select_option(label="All photos")
    expect(page.locator("#libraryViewName")).to_have_text("All photos")
    expect(rows).to_have_count(everything)
    page.get_by_test_id("nav-browse").click()
    expect(page.locator(".lv-card")).to_have_count(5)
    page.goto(url + "/library?tool=highlights", wait_until="commit")
    expect(page).to_have_url(url + "/highlights")


def test_save_current_browse_filters(live_server, page):
    page.set_default_timeout(4000)
    page.goto(live_server["url"] + "/library")
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.get_by_label("Dates display").select_option("list")
    page.locator('#viewAxes [data-row="2024-03-10"]').click()
    expect(page.locator(".lv-card")).to_have_count(3)
    page.locator("#saveView").click()
    expect(page.locator("#dialogBody")).to_contain_text("3 photos")
    page.get_by_label("View name").fill("Current trip")
    page.get_by_text("Save snapshot").click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Current trip")
    page.get_by_label("Manage Current trip").click()
    page.locator("#dialogBody").get_by_text("Pin", exact=True).click()
    expect(page.locator("#savedViews")).to_contain_text("★ Current trip")
    expect(page.get_by_role("button", name="Current trip, show all photos")).to_be_visible()
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(3)


def test_trip_tree_refinements(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"]
    db.conn.execute("UPDATE photos SET rating=0")
    db.conn.execute("UPDATE photos SET rating=5 WHERE id=?", (ids[0],))
    db.conn.execute("UPDATE keywords SET is_species=1 WHERE name IN ('Red-tailed Hawk', 'American Robin')")
    db.conn.execute("INSERT INTO keywords (id,name,type,place_id) VALUES (501,'Brazil','location','br')")
    db.conn.executemany("INSERT INTO photo_keywords (photo_id,keyword_id) VALUES (?,501)", [(ids[0],), (ids[3],)])
    db.commit()
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?source=library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    page.locator("#viewAxes summary", has_text="Places").click()
    page.locator('#viewAxes [data-row="place:br"]').press("Enter")
    expect(cards).to_have_count(2)
    expect(page.locator("#coverage")).to_contain_text("2 photos")
    add_rating_filter(page, 5)
    expect(cards).to_have_count(1)
    expect(page.locator(".vf-chips")).to_contain_text("Rating is at least 5 stars")
    page.get_by_test_id("nav-highlights").click()
    expect(page.locator("#libraryViewName")).to_contain_text("Brazil")
    expect(page.locator(".highlights-card")).to_have_count(1)
    page.get_by_test_id("nav-browse").click()
    expect(cards.first).to_contain_text("hawk1.jpg")
    page.get_by_role("button", name="Remove Rating is at least 5 stars", exact=True).click()
    expect(cards).to_have_count(2)
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.select_option('select[aria-label="Dates display"]', "list")
    days = page.locator('#viewAxes [data-row^="2024-"]')
    expect(days).to_have_count(2)
    days.first.press("ArrowDown")
    expect(days.last).to_be_focused()
    days.last.press("Enter")
    expect(cards).to_have_count(1)
    page.locator("#viewGroup").select_option("folder")
    expect(page.locator("#viewResults h3")).to_be_visible()
    expect(cards).to_have_count(1)


def test_stale_saved_view_is_closed_until_refresh(live_server, page):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(5000)
    page.goto(url + "/library?source=library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("Watch")
    page.get_by_role("button", name="Save new live view", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Watch")
    with db.transaction():
        db.conn.execute("UPDATE library_views SET name='Renamed', revision=revision+1")
    _open_page(page, "Dashboard")
    expect(page.locator("#viewError")).to_contain_text("changed")
    expect(page.locator("#actionMenu")).to_have_attribute("inert", "")
    page.locator("#viewError").get_by_role("button", name="Retry").click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Renamed")
    expect(page.get_by_role("button", name="Renamed, show all photos")).to_be_visible()
    expect(page.locator("#viewResults tbody td").nth(1)).to_have_text("5")


@pytest.mark.parametrize(
    "tool,label,picker", [("cull", "Cull", "#cullCollection"), ("review", "Identify", "#collectionFilter")]
)
def test_open_fixed_selection_in_native_tool(live_server, page, tool, label, picker):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?source=library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator(".lv-card input").first.check()
    _open_page(page, label)
    expect(page.locator(".nav-tab.active")).to_have_attribute("data-nav-id", tool)
    expect(page.locator(".lv-card input:checked")).to_have_count(1)
    page.get_by_role("button", name="Review the 1 selected photo in " + label).click()
    name = re.compile(r"^1 photo from All photos · ")
    expect(page.locator(picker + " option:checked")).to_have_text(name)
    assert "?collection_id=" in page.url
    link = page.url
    _return_to_library(page)
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#libraryMaintenance summary").click()
    page.locator("#reopenReview").click()
    expect(page.locator("#dialogBody")).to_contain_text(re.compile(r"1 photo · made "))
    page.locator("#dialogBody").get_by_role("button", name=label, exact=True).click()
    expect(page).to_have_url(link)
    expect(page.locator(picker + " option:checked")).to_have_text(name)


def test_library_tools_do_not_offer_a_workspace_switcher(live_server, page):
    url = live_server["url"]
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page.locator("#previousTools, #wsDropdown, #createWsModal")).to_have_count(0)
    page.locator("#libraryMaintenance summary").click()
    page.get_by_role("link", name="Folders and history").click()
    expect(page).to_have_url(url + "/library-tools")
    expect(page.locator("#wsFoldersContent")).to_contain_text("park")
    expect(page.get_by_text("New Workspace")).to_have_count(0)
    page.get_by_role("link", name="Manage library folders and automatic imports").click()
    expect(page.get_by_role("button", name="Add folder", exact=True)).to_be_visible()


@pytest.mark.parametrize("live_server", ["empty"], indirect=True)
def test_empty_library_starts_with_import(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library")
    expect(page.locator("#previousTools")).to_be_hidden()
    page.get_by_role("link", name="Add photos", exact=True).click()
    expect(page).to_have_url(live_server["url"] + "/import")
    expect(page.locator("#importOwnership, #workspaceCurrent, #workspaceNew")).to_have_count(0)
    expect(page.locator("#sourceCard")).to_be_visible()


def _save_live_view(page, name):
    page.locator("#saveView").click()
    page.get_by_label("View name").fill(name)
    page.get_by_role("button", name="Save new live view", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text(name)


def test_leave_saved_view_from_sidebar_and_chip(live_server, page):
    page.set_default_timeout(5000)
    url = live_server["url"] + "/library"
    page.goto(url)
    cards = page.locator(".lv-card")
    sidebar = page.locator("#library aside")
    home = sidebar.get_by_role("button", name="All photos", exact=True)
    current = sidebar.locator("button[aria-current=true]")
    saved = page.locator("#savedViews button[data-view-id]", has_text="USA 2026")
    chip = page.get_by_role("button", name="USA 2026, show all photos")
    picker = page.locator("#navPhotoView option:checked")

    def expect_all_photos():
        expect(current).to_have_text("All photos")
        expect(picker).to_have_text("All photos")
        expect(chip).to_be_hidden()
        expect(page).to_have_url(url)
        expect(cards).to_have_count(5)

    expect_all_photos()
    page.locator("#findPhotos").fill("hawk1")
    expect(cards).to_have_count(1)
    expect(current).to_have_count(0)
    _save_live_view(page, "USA 2026")
    page.locator("#findViews").fill("USA")
    expect(current).to_contain_text("USA 2026")
    expect(chip).to_have_text("USA 2026 ×")
    saved.click()
    expect_all_photos()

    saved.click()
    expect(cards).to_have_count(1)
    add_rating_filter(page, 5)
    expect(picker).to_have_text("USA 2026 · Modified")
    expect(cards).to_have_count(0)
    chip.press("Enter")
    expect_all_photos()
    expect(home).to_be_focused()
    page.go_back()
    expect(chip).to_be_visible()
    expect(current).to_contain_text("USA 2026")
    expect(picker).to_have_text("USA 2026 · Modified")
    page.get_by_role("button", name="Reset saved view").click()
    expect(cards).to_have_count(1)
    expect(picker).to_have_text("USA 2026")

    page.locator("#findViews").fill("no match")
    expect(saved).to_be_hidden()
    sidebar.get_by_text("Saved views", exact=True).click()
    home.click()
    expect_all_photos()
    page.locator("#navPhotoView").select_option(label="USA 2026")
    expect(chip).to_be_visible()
    expect(cards).to_have_count(1)
    expect(cards).to_contain_text("hawk1.jpg")


def test_filter_saved_views_and_open_matching_photos(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    _save_live_view(page, "Entire trip")
    page.locator("#navPhotoView").select_option(label="All photos")
    expect(page.locator("#navPhotoView option:checked")).to_have_text("All photos")
    page.locator("#findPhotos").fill("hawk1")
    page.locator("#findPhotos").press("Enter")
    expect(cards).to_have_count(1)
    _save_live_view(page, "My hawk")
    search = page.locator("#findViews")
    rows = page.locator("#savedViews button[data-view-id]")
    search.fill(" TRIP ")
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("Entire trip")
    rows.click()
    expect(cards).to_have_count(5)
    search.clear()
    rows.filter(has_text="My hawk").click()
    expect(cards).to_have_count(1)
    expect(page.locator("#navPhotoView option:checked")).to_have_text("My hawk")


def test_picker_tabs_pages_and_shortcuts_share_one_view(live_server, page):
    page.set_default_timeout(5000)
    page.set_viewport_size({"width": 1280, "height": 800})
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    current = page.locator("#navPhotoView option:checked")
    expect(current).to_have_text("All photos")
    page.locator("#findPhotos").fill("hawk1")
    page.locator("#findPhotos").press("Enter")
    expect(cards).to_have_count(1)
    expect(current).to_have_text("Filtered photos")
    _save_live_view(page, "My hawk")
    add_rating_filter(page, 5)
    expect(current).to_have_text("My hawk · Modified")
    expect(page.locator("#coverage")).to_contain_text("0 photos ·")
    requests = []
    page.on("request", lambda req: requests.append(req.url) if req.is_navigation_request() else None)
    page.locator("#navOverflowBtn").click()
    expect(page.locator(".nav-page-heading")).to_have_text(["Current photo view", "Other pages"])
    page.locator("#navPageResults button", has_text="Dashboard").click()
    active = page.locator("#navTabStrip [aria-current=page]")
    expect(active).to_have_attribute("data-nav-id", "dashboard")
    expect(active).to_have_css("opacity", "1")
    expect(current).to_have_text("My hawk · Modified")
    page.locator("#navPhotoView").select_option(label="My hawk")
    expect(page.locator("#viewResults tbody tr td").nth(1)).to_have_text("1")
    expect(active).to_have_attribute("data-nav-id", "dashboard")
    expect(page.locator("#refinements")).not_to_contain_text("Five stars")
    page.keyboard.press("ControlOrMeta+K")
    page.fill("#cmdPaletteInput", "Keywords")
    page.keyboard.press("Enter")
    expect(active).to_have_attribute("data-nav-id", "keywords")
    expect(page.locator("#coverage")).to_contain_text("1 photo ·")
    page.keyboard.press("ControlOrMeta+2")
    expect(active).to_have_attribute("data-nav-id", "browse")
    expect(cards).to_have_count(1)
    expect(cards.first).to_contain_text("hawk1.jpg")
    assert not requests
    page.locator("#navPhotoView").select_option(label="All photos")
    expect(cards).to_have_count(5)
    page.go_back()
    expect(current).to_have_text("My hawk")
    expect(cards).to_have_count(1)
    page.go_forward()
    expect(current).to_have_text("All photos")
    expect(cards).to_have_count(5)


def test_library_export_command_previews_only_selected_photos(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator(".lv-card input").first.check()
    page.keyboard.press("ControlOrMeta+K")
    page.fill("#cmdPaletteInput", "export")
    page.keyboard.press("Enter")
    expect(page.locator("#dialogBody")).to_contain_text("1 photo ·")
    expect(page.locator("#viewDialog")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator(".lv-card input").first).to_be_checked()
    page.locator(".lv-card input").first.uncheck()
    previews = []
    page.on("request", lambda req: previews.append(req) if req.url.endswith("/api/library/preview") else None)
    page.evaluate("window.handleNativeMenuCommand('export_selected')")
    expect(page.locator("#dialogBody")).to_contain_text("No photos selected")
    assert not previews
    page.get_by_role("button", name="Preview all 5 photos").click()
    expect(page.locator("#dialogBody")).to_contain_text("5 photos ·")
    assert len(previews) == 1


def test_slow_open_keeps_the_new_view_when_switching_tools(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#findPhotos").fill("hawk1")
    page.locator("#findPhotos").press("Enter")
    expect(page.locator(".lv-card")).to_have_count(1)
    _save_live_view(page, "One photo")
    page.get_by_role("button", name="One photo, show all photos").click()
    expect(page.locator(".lv-card")).to_have_count(5)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.locator("#navPhotoView").select_option(label="One photo")
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Opening view…")
    _open_page(page, "Dashboard")
    expect(page.locator("#viewResults tbody tr td").nth(1)).to_have_text("1")
    expect(page.locator("#coverage")).to_contain_text("1 available ·")
    expect(page.locator("#navPhotoView option:checked")).to_have_text("One photo")
    held[0].abort()


def test_closing_the_active_library_tool_tab_refreshes_the_strip(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?tool=browse")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.wait_for_function(
        "() => { const t = window._navTabs.getTabs();"
        " return t.indexOf('pipeline') === t.indexOf('browse') + 1; }"
    )
    page.evaluate("window.__noReload = true")
    page.locator(".nav-tab[data-nav-id='browse'] .nav-tab-close").click()
    expect(page).to_have_url(live_server["url"] + "/library?tool=process")
    expect(page.locator(".nav-tab[data-nav-id='browse']")).to_have_count(0)
    expect(page.locator(".nav-tab[data-nav-id='pipeline']")).to_have_attribute("aria-current", "page")
    assert page.evaluate("window.__noReload === true")
    assert "browse" not in page.evaluate("window._navTabs.getTabs()")


def test_pin_a_library_tool_and_return_from_jobs_in_a_narrow_window(live_server, page):
    page.set_default_timeout(6000)
    page.set_viewport_size({"width": 900, "height": 720})
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#findPhotos").fill("hawk1")
    page.locator("#findPhotos").press("Enter")
    expect(page.locator(".lv-card")).to_have_count(1)
    _save_live_view(page, "My favorites")
    _open_page(page, "Dashboard")
    tab = page.get_by_test_id("nav-dashboard")
    expect(tab).to_have_css("opacity", "1")
    page.get_by_test_id("nav-tab-pin-dashboard").click()
    pinned = page.locator(".nav-tab[data-nav-id=dashboard]:not(.is-ephemeral)")
    expect(pinned).to_have_attribute("aria-current", "page")
    assert page.locator(".navbar").evaluate("nav => nav.scrollWidth <= nav.clientWidth")
    _open_page(page, "Jobs")
    expect(page).to_have_url(live_server["url"] + "/jobs")
    expect(page.locator("#navPhotoView")).to_be_hidden()
    expect(page.locator("#wsDropdown")).to_be_hidden()
    expect(pinned).to_have_attribute("href", "/library?tool=dashboard")
    pinned.scroll_into_view_if_needed()
    pinned.click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("My favorites")
    expect(page.locator("#viewResults tbody tr td").nth(1)).to_have_text("1")
    expect(pinned).to_have_attribute("aria-current", "page")
    expect(pinned).to_have_css("opacity", "1")
    page.set_viewport_size({"width": 760, "height": 720})
    expect(pinned).to_be_in_viewport(ratio=0.99)
    expect(pinned).to_have_css("opacity", "1")


@pytest.mark.parametrize("fractional_width", [False, True])
def test_active_tab_stays_visible_when_the_strip_shrinks_during_a_scroll(live_server, page, fractional_width):
    page.set_default_timeout(6000)
    page.set_viewport_size({"width": 900, "height": 720})
    page.goto(live_server["url"] + "/library?tool=dashboard")
    expect(page.locator("#navPhotoView option:checked")).to_have_count(1)
    active = page.locator("#navTabStrip .nav-tab.active")
    expect(active).to_have_attribute("data-nav-id", "dashboard")
    expect(active).to_have_css("opacity", "1")
    if fractional_width:
        # The scroll limit rounds to a pixel even when the strip ends between pixels.
        page.locator("#navTabStrip").evaluate("""strip => new Promise(resolve => {
          strip.style.maxWidth = (strip.clientWidth - 10.5) + 'px';
          requestAnimationFrame(() => requestAnimationFrame(resolve));
        })""")
        expect(active).to_have_css("opacity", "1")
    # The view picker takes width from the strip between a scroll and its
    # event. Shrinking the strip in the same task gives the same order.
    page.evaluate("""() => new Promise(resolve => {
      const strip = document.getElementById('navTabStrip');
      strip.scrollLeft -= 1;
      strip.style.maxWidth = (strip.clientWidth - 126) + 'px';
      requestAnimationFrame(() => requestAnimationFrame(resolve));
    })""")
    expect(active).to_have_css("opacity", "1")
    expect(active).to_be_in_viewport(ratio=0.99)
    # A scroll the user makes still hides the active tab.
    page.locator("#navTabStrip").evaluate("strip => { strip.scrollLeft = 0; }")
    expect(active).to_have_css("opacity", "0")


def test_library_folders_preview_before_enabling_checks(live_server, page, tmp_path):
    from PIL import Image

    page.set_default_timeout(6000)
    root = tmp_path / "Photography"
    root.mkdir()
    Image.new("RGB", (32, 24)).save(root / "frame.jpg")
    page.goto(live_server["url"] + "/library?folders=1")
    panel = page.locator("#dialogBody")
    panel.get_by_role("button", name="Add folder", exact=True).click()
    panel.get_by_label("Folder path").fill(str(root))
    expect(panel.get_by_label("New photos")).to_have_value("review")
    panel.get_by_label("New photos").select_option("auto")
    panel.get_by_role("button", name="Review folder").click()
    expect(panel).to_contain_text("frame.jpg")
    assert live_server["db"].library.sources() == []
    panel.get_by_role("button", name="Enable automatic import").click()
    expect(panel).to_contain_text("Automatically add new photos")
    panel.get_by_role("button", name="Settings").click()
    panel.get_by_label("New photos").select_option("paused")
    panel.get_by_role("button", name="Review folder").click()
    expect(panel.locator(".lv-source")).to_contain_text("Paused")
    assert live_server["db"].library.sources()[0]["mode"] == "paused"


def test_library_undo(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    page.locator("#actionMenu").click()
    expect(page.locator("#actionItems")).to_contain_text("All 1 photo in view")
    page.get_by_role("menuitem", name="Set rating to 1 ★", exact=True).click()
    page.locator("#dialogBody").get_by_role("button", name="Set rating to 1 ★ on 1 photo").click()
    expect(page.locator("#coverage")).to_contain_text("0 photos")
    assert live_server["db"].photos.get(1)["rating"] == 1
    page.keyboard.press("Escape")
    expect(page.locator("#historyUndoBtn")).to_be_enabled()
    with page.expect_response("**/api/undo") as undone:
        page.locator("#historyUndoBtn").click()
    assert undone.value.ok
    assert live_server["db"].photos.get(1)["rating"] == 4
    expect(cards).to_have_count(1)
    page.locator("#historyRedoBtn").click()
    expect(cards).to_have_count(0)
    expect(page.locator("#coverage")).to_contain_text("0 photos")


def test_library_last_page(live_server, page):
    """Rejecting every photo of the batch in view returns to the last batch left."""
    from services import photo_ingest

    db = live_server["db"]
    with db.transaction():
        # The fixture's 5 photos plus these fill one batch of 80 and leave
        # 45 in the second, enough to fill the window by themselves.
        for i in range(120):
            photo_ingest.add_photo(
                db,
                folder_id=1,
                filename=f"item{i}.jpg",
                extension=".jpg",
                file_size=1,
                file_mtime=1,
                timestamp="2024-01-01T00:00:00",
            )
    page.set_default_timeout(5000)
    page.set_viewport_size({"width": 1100, "height": 700})
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    with page.expect_response("**/api/library/resolve"):
        add_filter(page, "Exclude rejected")
    expect(page.locator('#viewResults[aria-busy="false"]')).to_have_count(1)
    expect(cards).to_have_count(80)
    page.locator("#library main").evaluate("el => el.scrollTop = el.scrollHeight - el.clientHeight")
    expect(cards).to_have_count(125)
    page.locator("#library main").evaluate("el => el.scrollTop = el.scrollHeight - el.clientHeight")
    page.wait_for_function("history.state.page === 2")
    second = page.locator('.lv-card[data-page="2"]')
    expect(second).to_have_count(45)
    for i in range(45):
        second.nth(i).locator("input").check()
    page.locator("#actionMenu").click()
    expect(page.locator("#actionItems")).to_contain_text("45 selected photos")
    page.get_by_role("menuitem", name="Set flag to Rejected", exact=True).click()
    expect(page.locator("#coverage")).to_contain_text("80 photos")
    expect(cards).to_have_count(80)
    # This tab's history still names the second batch. Reloading falls back to
    # the last batch that has photos.
    page.reload()
    expect(cards).to_have_count(80)
    page.wait_for_function("history.state.page === 1")


def test_reopen_library_folder_import_in_both_queues(live_server, page):
    db = live_server["db"]
    with db.transaction():
        cid = db.collections.add_import("Evening walk", [1])
        db.library.save_review(cid, "import-review", [1])
    page.set_default_timeout(6000)
    for task in ("quality", "species"):
        page.goto(live_server["url"] + "/library")
        page.locator("#libraryMaintenance summary").click()
        page.locator("#reopenReview").click()
        modal = page.locator("#dialogBody")
        expect(modal).to_contain_text("Evening walk")
        modal.get_by_role("button", name="Review " + task).click()
        expect(page.locator("#queue-title")).to_contain_text(task.capitalize() + " review")
        expect(page.locator("#queue-results .group")).to_have_count(1)


def test_inaturalist_follows_sidebar_and_discards_previous_comparison(live_server, page):
    page.set_default_timeout(5000)
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    pending = []
    sources = []

    def compare(route):
        source = route.request.post_data_json["library_source"]
        sources.append(source)
        if len(sources) == 1:
            pending.append(route)
            return
        route.fulfill(json={"species": [{
            "species": "Red-tailed Hawk", "taxon_rank": "species", "taxon_id": 1, "inat_id": 10,
            "photo_count": 2, "best": {"id": 1, "filename": "hawk1.jpg"},
        }]})

    page.route("**/api/life-list?*", compare)
    page.route("**/api/life-list/species?*", lambda r: r.fulfill(json={
        "photos": [{"id": 2, "filename": "hawk2.jpg"}], "photo_count": 2,
    }))
    page.route("**/api/jobs/prepare-inat?*", lambda r: r.fulfill(json={"job_id": "test-inat"}))
    page.route("**/api/jobs/test-inat/stream", lambda r: r.fulfill(
        content_type="text/event-stream", body='event: complete\ndata: {"status":"completed"}\n\n'))
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, "iNaturalist")
    expect(page.locator("#viewAxes")).to_be_visible()
    expect(page.locator("#folder")).to_have_count(0)
    page.get_by_label("iNaturalist username").fill("birder")
    with page.expect_request("**/api/life-list?*"):
        page.get_by_role("button", name="Refresh observations").click()
    add_rating_filter(page, 4)
    expect(page.locator("#queue article")).to_contain_text("hawk1.jpg")
    pending[0].fulfill(json={"species": []})
    assert not sources[0]["view"].get("rules") and sources[1]["view"]["rules"]
    with page.expect_request("**/api/life-list/species?*") as more:
        page.locator("#queue").get_by_text("Next", exact=True).click()
    assert more.value.post_data_json["library_source"] == sources[1]
    expect(page.locator("#queue article")).to_contain_text("hawk2.jpg")
    with page.expect_request("**/api/jobs/prepare-inat?*") as prepare:
        page.get_by_text("Prepare best photo", exact=True).click()
    assert prepare.value.post_data_json["library_source"] == sources[1]
    page.get_by_test_id("nav-browse").click()
    expect(page.locator(".lv-card")).to_have_count(1)
    expect(page.locator("#inatComparison")).to_have_count(0)
    _open_page(page, "iNaturalist")
    expect(page.locator("#queue article")).to_contain_text("hawk1.jpg")
    assert sources[-1] == sources[1]


def test_inaturalist_fills_in_the_username_saved_in_config(live_server, page):
    """A new origin starts with empty localStorage, so config.json supplies the name."""
    page.set_default_timeout(5000)

    def config(route):
        if route.request.method != "GET":
            route.continue_()
            return
        route.fulfill(json={**route.fetch().json(), "inat_login": "birder"})

    page.route("**/api/config", config)
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    page.route("**/api/life-list?*", lambda r: r.fulfill(json={"species": [{
        "species": "Red-tailed Hawk", "taxon_rank": "species", "taxon_id": 1, "inat_id": 10,
        "photo_count": 1, "best": {"id": 1, "filename": "hawk1.jpg"},
    }]}))
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    with page.expect_request("**/api/inat/account-species?*") as lookup:
        _open_page(page, "iNaturalist")
    assert "login=birder" in lookup.value.url
    expect(page.get_by_label("iNaturalist username")).to_have_value("birder")
    expect(page.locator("#queue article")).to_contain_text("hawk1.jpg")


def _open_inat_comparison(live_server, page, *, unmatched=False):
    page.set_default_timeout(5000)
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))

    def compare(route):
        filtered = route.request.post_data_json["library_source"]["view"].get("rules")
        route.fulfill(json={"species": [{
            "species": "Red-tailed Hawk", "taxon_rank": "species", "taxon_id": 1,
            "inat_id": None if unmatched else 10, "photo_count": 2,
            "best": {"id": 1, "filename": "filtered.jpg" if filtered else "hawk1.jpg"},
        }]})

    page.route("**/api/life-list?*", compare)
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, "iNaturalist")
    if unmatched:
        page.locator("#view").select_option("unmatched")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    expect(page.locator("#queue article")).to_contain_text("hawk1.jpg")


def test_inat_prepare_all_uses_visible_species_and_ignores_late_updates(live_server, page):
    _open_inat_comparison(live_server, page)
    page.route("**/api/jobs/prepare-inat?*", lambda r: r.fulfill(json={"job_id": "batch"}))
    page.evaluate("window.safeEventSource = (url, callbacks) => {window.batchCallbacks = callbacks;}")
    add_rating_filter(page, 4)
    expect(page.locator("#queue article")).to_contain_text("filtered.jpg")
    prepare = page.get_by_role("button", name="Prepare all")
    with page.expect_request("**/api/jobs/prepare-inat?*") as job:
        prepare.click()
    assert job.value.post_data_json["library_source"]["view"]["rules"]
    assert job.value.post_data_json["entries"] == [{"species": "Red-tailed Hawk", "taxon_id": 1, "photo_id": 1}]
    expect(prepare).to_be_disabled()
    page.wait_for_function("() => !!window.batchCallbacks")
    page.evaluate("batchCallbacks.onProgress({current:0,total:1,current_file:'Red-tailed Hawk'})")
    expect(page.locator("#inatBatchProgress")).to_contain_text("0 of 1 species processed")
    page.locator("#view").select_option("observed")
    expect(page.locator("#summary")).to_contain_text("0 of 1 linked species")
    expect(prepare).to_be_hidden()
    page.locator("#view").select_option("missing")
    expect(page.locator("#queue article")).to_contain_text("filtered.jpg")
    page.evaluate("""() => {
        batchCallbacks.onProgress({current:1, total:1, taxon_id:1, recommendation:{state:'ready'}});
        return batchCallbacks.onComplete({status:'completed'});
    }""")
    expect(page.locator("#queue .ready")).to_have_count(0)
    expect(page.locator("#inatBatchProgress")).to_be_empty()
    expect(prepare).to_be_enabled()


def test_inat_prepare_all_does_not_claim_success_when_a_result_is_missing(live_server, page):
    _open_inat_comparison(live_server, page)
    page.route("**/api/jobs/prepare-inat?*", lambda r: r.fulfill(json={"job_id": "batch"}))
    page.evaluate("() => { window.safeEventSource = (url, callbacks) => callbacks.onComplete({status:'completed'}); }")
    prepare = page.get_by_role("button", name="Prepare all")
    prepare.click()
    expect(page.locator("#inatBatchProgress")).to_have_text(
        "Some comparisons are still pending. Select “Prepare all” to finish them.")
    expect(prepare).to_be_enabled()


@pytest.mark.parametrize("unmatched", [True, False], ids=["taxon", "contact-sheet"])
def test_old_inat_row_errors_stay_out_of_new_view(live_server, page, unmatched):
    _open_inat_comparison(live_server, page, unmatched=unmatched)
    if unmatched:
        expect(page.get_by_role("button", name="Prepare all")).to_be_hidden()
    # Hold the failure until the same panel has been attached to the next view.
    page.evaluate("""path => {
        const fetch = window.safeFetch;
        window.safeFetch = (url, ...args) => url.startsWith(path)
            ? new Promise((_, reject) => { window.failRow = () => reject(new Error('obsolete failure')); })
            : fetch(url, ...args);
    }""", "/api/inat/species-match?" if unmatched else "/api/life-list/species?")
    if unmatched:
        page.get_by_label("Species to match").fill("hawk")
        page.get_by_role("button", name="Find taxon").click()
    else:
        page.get_by_text("Select views of the same individual").click()
    page.wait_for_function("() => !!window.failRow")
    add_rating_filter(page, 4)
    expect(page.locator("#queue article")).to_contain_text("filtered.jpg")
    page.evaluate("window.failRow()")
    expect(page.locator("#inatComparison #status")).to_be_empty()


def test_back_closes_inat_submission_and_ignores_late_preparation(live_server, page):
    _open_inat_comparison(live_server, page)
    pending = []
    page.route("**/api/inat/prepare/1", lambda r: pending.append(r))
    page.evaluate("""() => {
        const submit = window.submitToInat;
        window.submitToInat = (...args) => window.preparing = submit(...args);
    }""")
    with page.expect_request("**/api/inat/prepare/1"):
        page.get_by_role("button", name="Send this photo").click()
    modal = page.locator("#inatModal")
    expect(modal).to_be_visible()
    page.go_back()
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(modal).to_be_hidden()
    pending[0].fulfill(json={"mode": "direct", "species": "Red-tailed Hawk", "filename": "hawk1.jpg"})
    page.evaluate("window.preparing")
    expect(modal).to_be_hidden()


@pytest.mark.parametrize(("name", "path", "api"), [
    ("ID Conflicts", "/id-conflicts/review", "/api/predictions/compare?*"),
    ("Review Photo Locations", "/locations/review", "/api/location-review/preview"),
    ("Possible misses", "/misses", "/api/misses"),
])
def test_review_tools_open_only_the_prepared_collection(live_server, page, name, path, api):
    page.set_default_timeout(6000)
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, name)
    expect(page.locator("#viewAxes")).to_be_visible()
    with page.expect_response("**" + api) as capture:
        page.get_by_role("button", name="Review this photo in " + name).click()
    response = capture.value
    assert response.ok, response.text()
    db = live_server["db"]
    review = db.library.reviews(db.catalog_key)[0]
    assert page.url.startswith(live_server["url"] + path + "?collection_id=" + str(review["collection"]))
    assert response.request.headers["x-vireo-review"] == review["review"]
    if path == "/id-conflicts/review":
        expect(page.locator("#collectionPicker")).to_have_value(str(review["collection"]))
        expect(page.locator("#collectionPicker")).to_be_disabled()
        link = page.url
        page.goto(live_server["url"] + "/library")
        page.locator("#libraryMaintenance summary").click()
        page.locator("#reopenReview").click()
        page.locator("#dialogBody").get_by_role("button", name=name).click()
        expect(page).to_have_url(link)
        expect(page.locator("#collectionPicker")).to_have_value(str(review["collection"]))
    elif path == "/locations/review":
        assert response.json()["total"] == 1
    else:
        assert "photo_ids" in response.request.post_data


def test_inaturalist_direct_link_defaults_to_library_and_keeps_classic_available(live_server, page):
    page.goto(live_server["url"] + "/inaturalist")
    expect(page.locator("#viewAxes")).to_be_visible()
    expect(page.locator("#inatComparison")).to_be_visible()
    page.goto(live_server["url"] + "/inaturalist?classic=1")
    expect(page.locator("#folder")).to_be_visible()
    expect(page.locator("#date-from")).to_be_visible()
    expect(page.locator("#date-to")).to_be_visible()
    expect(page.locator("#location")).to_be_visible()
    expect(page.locator("#viewAxes")).to_have_count(0)


def test_inaturalist_compares_only_species_in_the_selected_date(live_server, page):
    db = live_server["db"]
    with db.transaction():
        for inat_id, name in [(100, "Red-tailed Hawk"), (200, "American Robin")]:
            taxon = db.conn.execute(
                "INSERT INTO taxa (inat_id, name, common_name, rank) VALUES (?, ?, ?, 'species')",
                (inat_id, name, name),
            ).lastrowid
            db.conn.execute("UPDATE keywords SET taxon_id=?, is_species=1 WHERE name=?", (taxon, name))
    page.route("**/api/inat/account-species?*", lambda r: r.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    page.goto(live_server["url"] + "/library?tool=inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()
    headings = page.locator("#queue h2")
    expect(page.locator("#inatComparison input[type=date]")).to_have_count(0)
    expect(page.locator("#comparisonScope")).to_contain_text("all-time iNaturalist observations")
    expect(headings).to_have_text(["American Robin", "Red-tailed Hawk"])
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.get_by_label("Dates display").select_option("list")
    page.locator('#viewAxes button[data-row="2024-03-10"]').click()
    expect(headings).to_have_text(["Red-tailed Hawk"])
    expect(page.locator("#comparisonScope")).to_contain_text("Mar 10, 2024")
    page.get_by_text("Custom range", exact=True).click()
    dates = page.locator(".lv-range")
    start = dates.get_by_label("From")
    end = dates.get_by_label("Through")
    expect(start).to_have_value("2024-03-10")
    end.fill("2024-03-09")
    dates.get_by_text("Apply range").click()
    assert not end.evaluate("input => input.validity.valid")
    start.fill("2024-06-01")
    end.fill("2024-06-15")
    with page.expect_request("**/api/life-list?*") as photos:
        dates.get_by_text("Apply range").click()
    assert "date_from" not in photos.value.url and "date_to" not in photos.value.url
    expect(headings).to_have_text(["American Robin"])
    expect(page.locator("#filterChips")).to_contain_text("Jun 1")
    expect(page.locator("#comparisonScope")).to_contain_text("Jun 1")
    page.get_by_test_id("nav-browse").click()
    expect(page.locator(".lv-card")).to_have_count(2)
    _open_page(page, "iNaturalist")
    expect(headings).to_have_text(["American Robin"])
    page.get_by_role("button", name="Clear filters").click()
    expect(headings).to_have_text(["American Robin", "Red-tailed Hawk"])
    expect(page.locator("#comparisonScope")).to_contain_text("all photos in your Library")
    page.locator('#viewAxes button[data-row="2024-06-15"]').click()
    expect(headings).to_have_text(["American Robin"])
    page.locator("#navPhotoView").select_option(label="All photos")
    expect(headings).to_have_text(["American Robin", "Red-tailed Hawk"])


def test_review_tab_on_all_photos_opens_the_tool_and_library_returns_to_the_grid(live_server, page):
    url = live_server["url"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, "Identify")
    expect(page).to_have_url(url + "/review?library_scope=all")
    expect(page.locator("#collectionFilter option:checked")).to_have_text("All collections")
    assert not live_server["db"].library.reviews(live_server["db"].catalog_key)
    _return_to_library(page)
    expect(page).to_have_url(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    # Arriving at the tab from another page opens the tool the same way, and Back leaves it.
    page.goto(url + "/jobs")
    page.goto(url + "/library?tool=locations", wait_until="commit")
    expect(page).to_have_url(url + "/locations/review?scope=all&library_scope=all")
    page.go_back()
    expect(page).to_have_url(url + "/jobs")


def test_location_review_opened_from_all_photos_keeps_the_library_when_options_change(live_server, page):
    url = live_server["url"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, "Review Photo Locations")
    expect(page).to_have_url(url + "/locations/review?scope=all&library_scope=all")
    expect(page.locator("#locationReviewCollection")).to_have_value("all")
    page.locator("#locationReviewMode").select_option("time")
    expect(page).to_have_url(url + "/locations/review?scope=all&mode=time&gap_minutes=60")
    expect(page.locator("#navLibrary")).to_be_visible()
    _return_to_library(page)
    expect(page).to_have_url(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)


def test_possible_misses_opened_on_the_whole_library_drops_its_saved_filters(live_server, page):
    url = live_server["url"]
    page.set_default_timeout(6000)
    page.goto(url + "/misses")
    with page.expect_response(lambda r: r.request.method == "PUT" and r.url.endswith("/api/catalog")):
        page.locator(".vf-search input").fill("robin")
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, "Possible misses")
    expect(page).to_have_url(url + "/misses?library_scope=all")
    page.wait_for_function("window.VireoFilter?.isReady()")
    assert not page.evaluate("VireoFilter.hasFilters()")
    # Opened on its own, the page still returns to the filter it saved.
    page.goto(url + "/misses?classic=1")
    page.wait_for_function("window.VireoFilter?.isReady() && VireoFilter.hasFilters()")


def test_review_tab_offers_a_review_set_when_the_tool_cannot_show_the_whole_library(live_server, page):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    summary = page.locator("#toolSummary")
    # Cull opened on its own shows the analysis it last stored, which one
    # folder's Process run can have written. The tab fixes the photos on screen instead.
    _open_page(page, "Cull")
    expect(summary.get_by_role("button", name="Review these 5 photos in Cull")).to_be_visible()
    expect(summary).to_contain_text("with subject masks · 0 with quality scores in this view")
    expect(summary.get_by_role("button", name="Open Cull")).to_have_count(0)
    expect(page).to_have_url(url + "/library?tool=cull")
    page.locator(".lv-card input").first.check()
    expect(summary.get_by_role("button", name="Review all 5 photos in view")).to_be_visible()
    _open_page(page, "Identify")
    expect(summary.get_by_role("button", name="Review all 5 photos in view")).to_be_visible()

    # ID Conflicts reads one collection. With none that holds every photo, its tab does the same.
    with db.transaction():
        db.conn.execute(
            "UPDATE collections SET rules=? WHERE id=?",
            ('[{"field": "rating", "op": ">=", "value": 5}]', db.library.whole_collection(db.catalog_key)),
        )
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    # Returning preserves the earlier check. Explicitly request the whole view.
    expect(page.locator(".lv-card input:checked")).to_have_count(1)
    page.locator("#clearSelection").click()
    _open_page(page, "ID Conflicts")
    expect(page.get_by_role("button", name="Review these 5 photos in ID Conflicts")).to_be_visible()
    expect(page).to_have_url(url + "/library?tool=id-conflicts")


def test_identify_all_keeps_the_checkmark_when_returning(live_server, page):
    db = live_server["db"]
    page.goto(live_server["url"] + "/library")
    page.locator(".lv-card input").first.check()
    _open_page(page, "Identify")
    expect(page.locator("#toolSummary")).to_contain_text("1 selected · 5 in view")
    page.get_by_role("button", name="Review all 5 photos in view").click()
    page.wait_for_url("**/review?collection_id=*")
    review, = db.library.reviews(db.catalog_key)
    assert review["count"] == 5
    _return_to_library(page)
    expect(page.locator(".lv-card input:checked")).to_have_count(1)


def test_review_tab_on_a_filtered_view_starts_one_review_set_and_continues_it(live_server, page):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, "Identify")
    expect(page.locator(".lv-card")).to_have_count(1)
    assert not db.library.reviews(db.catalog_key)
    page.get_by_role("button", name="Review this photo in Identify").click()
    expect(page.locator("#collectionFilter option:checked")).to_have_text(re.compile(r"^Rating is at least 4 stars · "))
    review, = db.library.reviews(db.catalog_key)
    assert review["count"] == 1
    assert page.url == f"{url}/review?collection_id={review['collection']}&library_review={review['review']}"

    _return_to_library(page)
    expect(page.locator(".lv-card")).to_have_count(1)
    expect(page.locator(".vf-chips")).to_contain_text("Rating is at least 4 stars")
    _open_page(page, "Cull")
    summary = page.locator("#toolSummary")
    expect(summary).to_contain_text("The fixed set has 1 photo and was made on")
    expect(summary.get_by_role("button", name="Start a new review of this photo")).to_be_visible()
    summary.get_by_role("button", name="Continue review of " + review["name"]).click()
    expect(page.locator("#cullCollection option:checked")).to_have_text(review["name"])
    assert f"/cull?collection_id={review['collection']}&" in page.url
    assert len(db.library.reviews(db.catalog_key)) == 1


def test_review_tab_offers_the_review_set_beside_checked_photos_and_the_whole_library(live_server, page):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, "Cull")
    page.get_by_role("button", name="Review these 5 photos in Cull").click()
    page.wait_for_url(re.compile(r"library_review="))
    review, = db.library.reviews(db.catalog_key)
    _return_to_library(page)
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    # A checked photo keeps the grid on the Identify tab.
    page.locator(".lv-card input").first.check()
    _open_page(page, "Identify")
    summary = page.locator("#toolSummary")
    resume = summary.get_by_role("button", name="Continue review of " + review["name"])
    expect(summary.get_by_role("button", name="Review the 1 selected photo in Identify")).to_be_visible()
    expect(resume).to_be_visible()
    expect(summary).to_contain_text("The fixed set has 5 photos and was made on")
    page.locator(".lv-card input").first.uncheck()
    expect(summary.get_by_role("button", name="Open Identify")).to_be_visible()
    expect(summary).to_contain_text("The fixed set has 5 photos and was made on")
    resume.click()
    expect(page).to_have_url(f"{url}/review?collection_id={review['collection']}&library_review={review['review']}")
    assert len(db.library.reviews(db.catalog_key)) == 1


def test_review_tab_still_offers_the_review_set_when_the_view_has_no_photos_left(live_server, page):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, "Identify")
    page.get_by_role("button", name="Review this photo in Identify").click()
    page.wait_for_url(re.compile(r"library_review="))
    review, = db.library.reviews(db.catalog_key)
    # The photo stops matching the view. The fixed set still holds it.
    with db.transaction():
        db.photo_review.set_rating(live_server["data"]["photos"][0], 1)
    _return_to_library(page)
    expect(page.locator(".vf-chips")).to_contain_text("Rating is at least 4 stars")
    expect(page.locator(".lv-card")).to_have_count(0)
    expect(page.locator(".nav-tab.active")).to_have_count(1)
    _open_page(page, "Identify")
    summary = page.locator("#toolSummary")
    expect(summary).to_contain_text("The fixed set has 1 photo and was made on")
    expect(summary).to_contain_text("This view has no photos now, so a new review cannot start from it.")
    expect(summary.get_by_role("button")).to_have_count(1)
    summary.get_by_role("button", name="Continue review of " + review["name"]).click()
    expect(page.locator("#collectionFilter option:checked")).to_have_text(review["name"])
    expect(page.locator(".card")).to_have_count(1)
    assert len(db.library.reviews(db.catalog_key)) == 1


def test_review_tab_drops_checked_photos_that_left_the_view(live_server, page):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, "Identify")
    page.locator(".lv-card input").first.check()
    summary = page.locator("#toolSummary")
    expect(summary.get_by_role("button", name="Review the 1 selected photo in Identify")).to_be_visible()
    # Another window lowers the rating, so the checked photo leaves the view.
    with db.transaction():
        db.photo_review.set_rating(live_server["data"]["photos"][0], 1)
    _open_page(page, "Cull")
    expect(page.locator(".lv-card")).to_have_count(0)
    expect(summary).to_contain_text("This view has no photos now, so there is nothing to review in Cull.")
    expect(summary.get_by_role("button")).to_have_count(0)
    assert not db.library.reviews(db.catalog_key)


def test_audit_review_can_retry_after_a_failed_start(live_server, page):
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, "Audit")
    start = page.get_by_role("button", name="Review this photo in Audit")
    page.route("**/api/library/preview", lambda route: route.fulfill(status=400, json={"error": "Try again"}), times=1)
    start.click()
    expect(page.locator("#viewError")).to_have_text("Try again")
    expect(page.locator("#toolSummary").get_by_role("status")).to_have_count(0)
    start.click()
    expect(page.locator("#auditScope")).to_contain_text("Fixed review · Rating is at least 4 stars")
    expect(page.get_by_role("button", name="Run photo checks", exact=True)).to_be_enabled()
    db = live_server["db"]
    review, = db.library.reviews(db.catalog_key)
    assert review["count"] == 1


@pytest.mark.parametrize("moved_during", ["preview", "collections"])
def test_review_start_belongs_to_the_view_it_was_clicked_on(live_server, page, moved_during):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, "Identify")
    # Hold one request of the review start, as a slow library would.
    held = []
    step = "**/api/library/" + moved_during
    page.route(step, lambda route: route.continue_() if held else held.append(route))
    with page.expect_request(step):
        page.get_by_role("button", name="Review this photo in Identify").click()

    summary = page.locator("#toolSummary")
    phase = "Preparing" if moved_during == "preview" else "Saving the review of"
    expect(summary.get_by_role("status")).to_contain_text(f"{phase} 1 photo for Identify…")
    expect(summary.get_by_role("button")).to_have_count(0)

    # Meanwhile the user moves on to another view and another tool. The
    # Library sends one request at a time, so the new grid waits for the held one.
    page.get_by_role("button", name="Remove Rating is at least 4 stars", exact=True).click()
    _open_page(page, "Cull")
    with page.expect_response(step):
        held[0].continue_()
    later = page.get_by_role("button", name="Review these 5 photos in Cull")
    expect(later).to_be_visible()
    expect(page.locator(".lv-card")).to_have_count(5)
    # Anything the first click still had to do is done once a later request returns.
    page.evaluate("fetch('/api/library/views').then(r => r.json())")
    expect(page).to_have_url(re.compile(r"/library\?"))
    names = [row["name"] for row in db.library.reviews(db.catalog_key)]
    if moved_during == "preview":
        assert names == []
    else:
        # The set was already being saved. It keeps the name and photo of the view it came from.
        assert len(names) == 1 and names[0].startswith("Rating is at least 4 stars · ")
        expect(page.locator("#toastContainer")).to_contain_text("Find it under Library tools → Reopen review")

    later.click()
    expect(page.locator("#cullCollection option:checked")).to_have_text(re.compile(r"^All photos · "))
    newest = max(db.library.reviews(db.catalog_key), key=lambda row: row["collection"])
    assert newest["count"] == 5 and newest["name"].startswith("All photos · ")


def test_whole_library_identify_ignores_the_scope_identify_remembers(live_server, page):
    url, db = live_server["url"], live_server["db"]
    page.set_default_timeout(6000)
    page.goto(url + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_rating_filter(page, 4)
    expect(page.locator(".lv-card")).to_have_count(1)
    _open_page(page, "Identify")
    page.get_by_role("button", name="Review this photo in Identify").click()
    expect(page.locator("#collectionFilter option:checked")).to_have_text(re.compile(r"^Rating is at least 4 stars · "))
    review, = db.library.reviews(db.catalog_key)
    assert f"/review?collection_id={review['collection']}&" in page.url
    # Identify now remembers that set; the Library's All photos tab must still open everything.
    page.goto(url + "/review?library_scope=all")
    expect(page.locator("#collectionFilter option:checked")).to_have_text("All collections")
    expect(page.locator("#photoFilterPill")).to_have_count(0)


def test_process_preview_without_saved_processes_can_create_one_in_library(live_server, page):
    url, db = live_server["url"], live_server["db"]
    with db.transaction():
        db.conn.execute("DELETE FROM saved_processes")
    page.set_default_timeout(6000)
    page.goto(url + "/library?tool=process")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.get_by_role("button", name="Preview process…").click()
    body = page.locator("#dialogBody")
    expect(body).to_contain_text("No saved processes.")
    expect(body.locator("#enableExtract")).to_be_disabled()
    body.locator("#enableGroup").check()
    body.get_by_role("button", name="Save as new…").click()
    body.get_by_label("Process name").fill("Regroup existing features")
    body.get_by_role("button", name="Save process", exact=True).click()
    expect(body.locator("#strategySelect option:checked")).to_have_text("Regroup existing features")
    body.get_by_role("button", name="Review plan").click()
    expect(body.get_by_role("button", name="Start process")).to_be_enabled()
    expect(page).to_have_url(url + "/library?tool=process")


def test_life_list_hides_missing_tag_filters_until_one_is_on(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?source=library")
    expect(page.locator(".lv-card")).to_have_count(5)
    bar = page.locator("#vireoFilterBar .vf-shortcuts")
    missing = bar.get_by_role("button", name="Missing species", exact=True)
    place = bar.get_by_role("button", name="Missing place tag", exact=True)
    presets = page.locator("#vireoFilterBar .vf-preset-groups")
    missing_preset = presets.locator('[data-preset="Missing species"]')
    place_preset = presets.locator('[data-preset="Missing place tag"]')
    summary = page.locator("#toolSummary")
    expect(missing).to_be_enabled()
    expect(place).to_be_visible()
    expect(missing_preset).not_to_have_attribute("hidden", "")
    expect(place_preset).not_to_have_attribute("hidden", "")

    _open_species_checklist(page)
    expect(summary).to_contain_text("confirmed species")
    expect(missing).to_be_hidden()
    expect(place).to_be_hidden()
    expect(missing_preset).to_have_attribute("hidden", "")
    expect(place_preset).to_have_attribute("hidden", "")
    expect(bar).to_be_hidden()
    expect(page.locator("#sizeLabel")).to_be_hidden()
    page.locator(".vf-filters-btn").click()
    expect(presets.locator('[data-preset="Picked"]')).to_be_visible()
    page.locator(".vf-done").click()
    expect(presets.locator('[data-preset="With GPS"]')).not_to_have_attribute("hidden", "")

    page.get_by_test_id("nav-browse").click()
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(missing_preset).not_to_have_attribute("hidden", "")
    missing.click()
    expect(missing).to_have_attribute("aria-pressed", "true")

    # An active filter keeps its removable chip and an explanation here.
    _open_species_checklist(page)
    expect(summary).to_contain_text("“Missing species” is on")
    expect(page.locator(".vf-chips")).to_contain_text("Missing species")
    page.locator(".vf-filters-btn").click()
    expect(missing_preset).to_have_attribute("aria-pressed", "true")
    missing_preset.click()
    expect(missing).to_be_hidden()
    expect(missing_preset).to_have_attribute("hidden", "")
    expect(summary).to_contain_text("confirmed species")
    expect(summary).not_to_contain_text("Missing species")


def test_saved_view_search_only_reveals_active_views_and_recovery_is_in_tools(live_server, page):
    url = live_server["url"]
    catalog = page.request.get(url + "/api/library/views").json()["catalog"]
    for name in ("Archive hawks", "Old hawks", "Birds"):
        saved = page.request.post(url + "/api/library/views", data={
            "action": "create", "catalog": catalog, "name": name,
            "view": {"version": 1, "source": {"kind": "library"}},
        }).json()
        if name == "Birds":
            continue
        response = page.request.post(url + "/api/library/views", data={
            "action": "delete" if name == "Old hawks" else "group", "name": "Imported views",
            "catalog": catalog, "saved_id": saved["id"], "revision": saved["revision"],
        })
        assert response.ok
    page.goto(url + "/library")
    saved = page.locator("#savedViews")
    expect(saved.get_by_role("button", name="Birds", exact=True)).to_have_attribute("title", "All photos · Live view")
    expect(saved.locator("summary")).to_have_text(["Imported views"])
    expect(saved.locator("details[open]")).to_have_count(0)
    page.locator("#findViews").fill("hawks")
    expect(saved.get_by_role("button", name="Archive hawks", exact=True)).to_be_visible()
    expect(saved).not_to_contain_text("Old hawks")
    expect(page.locator("#navPhotoView")).not_to_contain_text("Old hawks")
    page.locator("#findViews").clear()
    expect(saved.locator("details[open]")).to_have_count(0)
    page.get_by_text("Library tools", exact=True).click()
    page.get_by_role("button", name="Recently deleted…").click()
    dialog = page.locator("#viewDialog")
    expect(dialog).to_contain_text("Live view · Restore by")
    expect(dialog).not_to_contain_text("Archive hawks")
    dialog.get_by_role("button", name="Restore Old hawks").click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Old hawks")
    expect(saved.get_by_role("button", name="Old hawks", exact=True)).to_be_visible()


def test_delete_last_view_and_undo_without_losing_its_filters(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    page.locator("#findPhotos").fill("hawk1")
    expect(cards).to_have_count(1)
    _save_live_view(page, "One hawk")
    page.get_by_role("button", name="Manage One hawk").click()
    page.get_by_role("button", name="Delete view").click()
    expect(page.locator("#savedSection")).to_be_hidden()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("All photos")
    expect(cards).to_have_count(5)
    expect(page.locator("#viewError")).to_be_hidden()
    page.locator("#toastContainer").get_by_role("button", name="Undo", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("One hawk")
    expect(cards).to_have_count(1)
    expect(cards).to_contain_text("hawk1.jpg")
    page.get_by_text("Library tools", exact=True).click()
    page.get_by_role("button", name="Recently deleted…").click()
    expect(page.locator("#viewDialog")).to_contain_text("No saved views")


def test_undo_delete_of_another_view_preserves_the_current_selection(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    _save_live_view(page, "Entire trip")
    page.locator("#navPhotoView").select_option(label="All photos")
    page.locator("#findPhotos").fill("hawk1")
    expect(cards).to_have_count(1)
    cards.locator("input").check()
    manage = page.get_by_role("button", name="Manage Entire trip")
    manage.click()
    page.get_by_role("button", name="Delete view").click()
    expect(manage).to_have_count(0)
    page.locator("#toastContainer").get_by_role("button", name="Undo", exact=True).click()
    expect(manage).to_be_visible()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Filtered photos")
    expect(cards).to_have_count(1)
    expect(cards.locator("input")).to_be_checked()
