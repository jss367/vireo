"""Saved views follow one browser tab and never change workspace membership."""

import re

import pytest
from PIL import Image
from playwright.sync_api import expect


def _open_page(page, label):
    page.locator("#navOverflowBtn").click()
    page.locator("#navPageSearch").fill(label)
    page.locator("#navPageResults button", has_text=label).first.click()
    expect(page.locator("#navOverflowMenu")).to_be_hidden()


def _enter_classic_tool(page):
    if page.locator("#libraryMaintenance").get_attribute("open") is None:
        page.locator("#libraryMaintenance summary").click()
    page.locator("#leaveLibrary").click()


def test_photo_sharpens_from_cached_preview_and_keeps_it_on_original_error(live_server, page, tmp_path):
    pid = live_server["data"]["photos"][-1]
    previews = tmp_path / "previews"
    previews.mkdir(exist_ok=True)
    Image.new("RGB", (1920, 1280)).save(previews / f"{pid}_1920.jpg")
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    held = []
    preview = f"**/api/library/media/*/{pid}/preview?size=1920"
    page.route(preview, lambda route: held.append(route), times=1)
    with page.expect_request(preview):
        page.locator(f'.lv-card[data-photo="{pid}"] button').first.click()
    expect(photo).to_have_js_property("naturalWidth", 100)
    held[0].continue_()
    expect(photo).to_have_js_property("naturalWidth", 1920)
    page.route("**/api/library/media/*/*/original", lambda route: route.abort())
    page.get_by_role("button", name="Full resolution").click()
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
    page.route("**/api/library/media/*/*/original", lambda route: route.fulfill(path=image))
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    page.locator(".lv-card button").first.click()
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=1920$"))
    page.set_viewport_size({"width": 1400, "height": 1500})
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=2560$"))
    page.evaluate("Object.defineProperty(window, 'devicePixelRatio', {value: 3})")
    page.set_viewport_size({"width": 1400, "height": 1501})
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=3840$"))
    page.evaluate("Object.defineProperty(window, 'devicePixelRatio', {value: 4})")
    page.set_viewport_size({"width": 1400, "height": 1502})
    expect(photo).to_have_attribute("src", re.compile(r"/original$"))
    page.evaluate("Object.defineProperty(window, 'devicePixelRatio', {value: 1})")
    page.get_by_role("button", name="Next", exact=True).click()
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=1920$"))


def test_library_late_preview_cannot_replace_full_resolution(live_server, page, tmp_path):
    image = tmp_path / "original.jpg"
    Image.new("RGB", (2400, 1600)).save(image)
    held = []
    preview = "**/api/library/media/*/*/preview?*"
    page.route(preview, lambda route: held.append(route), times=1)
    page.route("**/api/library/media/*/*/original", lambda route: route.fulfill(path=image))
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    with page.expect_request(preview):
        page.locator(".lv-card button").first.click()
    page.get_by_role("button", name="Full resolution").click()
    expect(photo).to_have_js_property("naturalWidth", 2400)
    with page.expect_response(preview):
        held[0].fulfill(path=tmp_path / "thumbs" / "1.jpg")
    expect(photo).to_have_attribute("src", re.compile(r"/original$"))
    page.get_by_role("button", name="Next", exact=True).click()
    expect(page.locator("#dialogBody")).to_contain_text("Higher resolution unavailable")
    expect(photo).to_have_js_property("naturalWidth", 100)


def test_library_full_resolution_setting_and_cached_offline_photo(live_server, page, tmp_path):
    db = live_server["db"]
    online, offline = live_server["data"]["photos"][::3]
    previews = tmp_path / "previews"
    previews.mkdir(exist_ok=True)
    cached = previews / f"{offline}_2560.jpg"
    Image.new("RGB", (2560, 1600)).save(cached)
    with db.transaction():
        db.workspaces.update(db.require_workspace_id(), config_overrides={"preview_max_size": 0})
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
        db.caches.preview_insert(offline, 2560, cached.stat().st_size)

    page.route(f"**/api/library/media/*/{online}/original", lambda route: route.fulfill(path=cached))
    page.goto(live_server["url"] + "/library")
    photo = page.locator("#dialogBody img.lv-large")
    page.locator(f'.lv-card[data-photo="{online}"] button').first.click()
    expect(photo).to_have_attribute("src", re.compile(r"/original$"))
    page.keyboard.press("Escape")
    page.locator(f'.lv-card[data-photo="{offline}"] button').first.click()
    expect(photo).to_have_attribute("src", re.compile(r"/preview\?size=2560$"))
    expect(page.get_by_role("button", name="Full resolution")).to_have_count(0)


def test_library_view_across_tools(live_server, page):
    url = live_server["url"]
    page.set_default_timeout(4000)
    page.goto(url + "/browse")
    page.get_by_role("link", name="Entire library").click()
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.select_option('select[aria-label="Dates display"]', "list")
    page.locator('#viewAxes [data-row="2024-03-10"]').click()
    expect(cards).to_have_count(3)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("March trip")
    page.get_by_text("Save new live view").click()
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
    expect(page.locator("#toolSummary")).to_contain_text("confirmed")
    expect(page.locator("#coverage")).to_contain_text("3 photos")
    page.reload()
    expect(page.locator("#coverage")).to_contain_text("3 photos")
    page.goto(link)
    expect(cards).to_have_count(3)
    cards.first.locator("button").first.click()
    expect(page.locator("#dialogBody")).to_contain_text("Folder")
    page.keyboard.press("Escape")
    cards.first.locator("input").check()
    page.locator("#actionMenu").click()
    page.locator("#dialogBody").get_by_text("Fixed collection").click()
    expect(page.locator("#dialogBody")).to_contain_text("1 photo ·")
    page.get_by_label("Collection name").fill("My frames")
    page.locator("#dialogBody").get_by_text("Create collection").click()
    page.locator("#dialogBody").get_by_text("Open collection in Browse").click()
    expect(page.locator("#grid .grid-card")).to_have_count(1)
    page.goto(url + "/library?view=987654")
    expect(page.locator("#viewError")).to_be_visible()
    expect(cards).to_have_count(0)


def test_highlights_stays_open_when_entering_and_leaving_library(live_server, page):
    url = live_server["url"]
    page.set_default_timeout(5000)
    page.goto(url + "/highlights")
    page.get_by_role("link", name="Entire library").click()
    expect(page.locator("#toolSummary")).to_contain_text("confirmed")
    _enter_classic_tool(page)
    expect(page).to_have_url(url + "/highlights")
    page.locator("#saveLibraryView").click()
    expect(page.locator("#viewDialog")).to_be_visible()
    expect(page.locator("#toolSummary")).to_contain_text("workspace preferences")
    page.keyboard.press("Escape")
    _enter_classic_tool(page)
    expect(page).to_have_url(url + "/highlights")


def test_save_current_workspace_view(live_server, page):
    page.set_default_timeout(4000)
    page.goto(live_server["url"] + "/browse")
    page.locator("#datesNavigation summary").click()
    page.locator("#datesList").click()
    page.locator("#datesRows .species-target").last.click()
    expect(page.locator("#grid .grid-card")).to_have_count(3)
    page.locator("#saveLibraryView").click()
    expect(page.locator("#dialogBody")).to_contain_text("3 photos")
    page.get_by_label("View name").fill("Current trip")
    page.get_by_text("Save snapshot").click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Current trip")
    page.get_by_label("Manage Current trip").click()
    page.locator("#dialogBody").get_by_text("Pin", exact=True).click()
    expect(page.locator("#savedViews")).to_contain_text("★ Current trip")
    _enter_classic_tool(page)
    expect(page.locator("#grid .grid-card")).to_have_count(3)


def test_trip_tree_refinements_and_comparison(live_server, page):
    db = live_server["db"]
    db.create_workspace("Other")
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
    page.get_by_test_id("nav-highlights").click()
    expect(cards).to_have_count(2)
    expect(page.locator("#coverage")).to_contain_text("2 photos")
    page.locator("#viewFilter").select_option(label="Five stars")
    expect(cards).to_have_count(1)
    expect(page.locator("#refinements")).to_contain_text("Five stars")
    page.locator("#previousTools summary").click()
    page.locator("#comparePrevious").click()
    page.locator("#viewResults tbody button").first.click()
    expect(page.locator("#dialogBody")).to_contain_text("Left out · 4")
    page.keyboard.press("Escape")
    page.get_by_test_id("nav-browse").click()
    expect(cards.first).to_contain_text("hawk1.jpg")
    page.get_by_text("Five stars ×").click()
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
    page.get_by_text("Save new live view").click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Watch")
    with db.transaction():
        db.conn.execute("UPDATE library_views SET name='Renamed', revision=revision+1")
    _open_page(page, "Dashboard")
    expect(page.locator("#viewError")).to_contain_text("changed")
    expect(page.locator("#actionMenu")).to_have_attribute("inert", "")
    page.locator("#refreshView").click()
    expect(page.locator("#navPhotoView option:checked")).to_contain_text("Renamed")
    expect(page.locator("#viewResults tbody td").nth(1)).to_have_text("5")


@pytest.mark.parametrize(
    "tool,label,picker", [("cull", "By species", "#cullCollection"), ("review", "Identify", "#collectionFilter")]
)
def test_open_fixed_selection_in_native_tool(live_server, page, tool, label, picker):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?source=library")
    expect(page.locator(".lv-card")).to_have_count(5)
    _open_page(page, label)
    expect(page.locator(".nav-tab.active")).to_have_attribute("data-nav-id", tool)
    page.locator(".lv-card input").first.check()
    page.locator("#toolSummary").get_by_text("Prepare collection").click()
    page.get_by_label("Collection name").fill("Frames to check")
    page.locator("#dialogBody").get_by_text("Create collection").click()
    page.locator("#dialogBody").get_by_text("Open collection in " + label).click()
    expect(page.locator(picker + " option:checked")).to_have_text("Frames to check")
    assert "?collection_id=" in page.url
    link = page.url
    page.goto(live_server["url"] + "/library")
    page.locator("#libraryMaintenance summary").click()
    page.locator("#reopenReview").click()
    page.locator("#dialogBody").get_by_role("button", name=label, exact=True).click()
    expect(page).to_have_url(link)
    expect(page.locator(picker + " option:checked")).to_have_text("Frames to check")


def test_library_home_imports_old_sets_and_restores_classic_tools(live_server, page):
    import config
    import schema

    url = live_server["url"]
    db = live_server["db"]
    page.set_default_timeout(6000)
    config.save({**config.load(), "setup_complete": True})
    owner = db.require_workspace_id()
    with db.transaction():
        year = db.create_workspace("2024 Photos")
        db.conn.execute(
            "INSERT INTO workspace_folders(workspace_id,folder_id) SELECT ?,folder_id FROM workspace_folders WHERE workspace_id=?",
            (year, owner),
        )
        picked = db.create_workspace("My favorites")
        db.photo_visibility.grant(picked, live_server["data"]["photos"][:2])
        schema._queue_library_transition(db.conn)

    page.goto(url + "/")
    expect(page).to_have_url(url + "/library")
    expect(page.locator("#wsDropdown")).to_be_hidden()
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#transitionNotice button").click()
    expect(page.locator("#previousViews")).to_contain_text("2024 Photos")
    expect(page.locator("#savedViews")).not_to_contain_text("2024 Photos")
    page.locator("#previousViews button", has_text="2024 Photos").click()
    expect(page.locator("#refinements")).to_contain_text("2024")
    resolves = []
    page.on("request", lambda req: resolves.append(req) if req.url.endswith("/api/library/resolve") else None)
    page.locator("#savedViews .lv-grow", has_text="My favorites").click()
    expect(page.locator(".lv-card")).to_have_count(2)
    expect(page.locator("#navPhotoView option:checked")).to_have_text("My favorites")
    assert len([r for r in resolves if r.post_data_json.get("saved_id")]) == 1
    page.locator("#navPhotoView").select_option(label="All photos")
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#navPhotoView").select_option(label="My favorites")
    expect(page.locator("#savedViews [aria-current=true]")).to_contain_text("My favorites")
    expect(page.locator(".lv-card")).to_have_count(2)
    page.reload()
    expect(page.locator("#savedViews .lv-grow", has_text="My favorites")).to_have_count(1)
    expect(page.locator("#transitionNotice")).to_be_hidden()
    page.goto(url + "/highlights")
    expect(page.locator("#coverage")).to_contain_text("2 photos")
    page.goto(url + "/import")
    expect(page.locator("#workspaceNew")).to_be_hidden()
    expect(page.locator("#wsDropdown")).to_be_hidden()
    page.locator("#navLibrary").click()
    expect(page.locator(".lv-card")).to_have_count(2)
    page.get_by_role("button", name="Show all photos", exact=True).click()
    expect(page.locator(".lv-card")).to_have_count(5)
    page.locator("#libraryMaintenance summary").click()
    page.locator("#libraryMaintenance").get_by_text("Rescan folders…").click()
    expect(page.locator("#rescanModal")).to_be_visible()
    page.locator("#rescanModal").get_by_text("Cancel", exact=True).click()
    _enter_classic_tool(page)
    expect(page.locator("#wsDropdown")).to_be_visible()
    expect(page.locator("#grid .grid-card")).to_have_count(5)
    assert db.workspaces.most_recently_opened_id() == owner


@pytest.mark.parametrize("live_server", ["empty"], indirect=True)
def test_empty_library_starts_with_import(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library")
    expect(page.locator("#previousTools")).to_be_hidden()
    page.get_by_role("link", name="Add photos", exact=True).click()
    expect(page).to_have_url(live_server["url"] + "/import")
    expect(page.locator("#importOwnership")).not_to_have_attribute("open", "")
    expect(page.locator("#workspaceCurrent")).to_be_checked()
    page.locator("#importOwnership summary").click()
    expect(page.locator("#workspaceNew")).to_be_visible()


def _save_live_view(page, name):
    page.locator("#saveView").click()
    page.get_by_label("View name").fill(name)
    page.get_by_text("Save new live view").click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text(name)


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
    page.locator("#viewFilter").select_option(label="Five stars")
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
    page.fill("#cmdPaletteInput", "Highlights")
    page.keyboard.press("Enter")
    expect(active).to_have_attribute("data-nav-id", "highlights")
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
    page.get_by_role("button", name="Show all photos", exact=True).click()
    expect(page.locator(".lv-card")).to_have_count(5)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.locator("#navPhotoView").select_option(label="One photo")
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Opening view…")
    page.get_by_test_id("nav-highlights").click()
    expect(page.locator("#toolSummary")).to_contain_text("confirmed")
    expect(page.locator("#coverage")).to_contain_text("1 photo ·")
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
    page.locator("#viewFilter").select_option(label="Four stars and up")
    expect(cards).to_have_count(1)
    page.locator("#actionMenu").click()
    modal = page.locator("#dialogBody")
    modal.get_by_text("Set rating").click()
    modal.get_by_label("rating").select_option("1")
    modal.get_by_text("Apply rating").click()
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
    from services import photo_ingest

    db = live_server["db"]
    with db.transaction():
        for i in range(76):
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
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    page.locator("#viewFilter").select_option(label="Exclude rejected")
    page.get_by_text("Next page", exact=True).click()
    expect(cards).to_have_count(1)
    cards.first.locator("input").check()
    page.locator("#actionMenu").click()
    modal = page.locator("#dialogBody")
    modal.get_by_text("Set flag").click()
    modal.get_by_label("flag", exact=True).select_option("rejected")
    modal.get_by_text("Apply flag").click()
    expect(page.locator("#coverage")).to_contain_text("80 photos")
    page.keyboard.press("Escape")
    expect(cards).to_have_count(80)
    expect(page.locator("#viewPager")).to_be_empty()
    assert page.evaluate("history.state.page") == 1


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
