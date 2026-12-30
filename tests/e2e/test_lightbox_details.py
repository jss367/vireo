"""A single sidebar follows the visible photo across navigation and page changes."""

import json
from pathlib import Path

from playwright.sync_api import expect

from e2e.library_requests import inspect_on_open


def _open(page, server, ids):
    inspect_on_open(page)
    page.goto(server["url"] + "/library")
    page.evaluate(
        """ids => openLightbox(ids[0], 'hawk1.jpg', ids.map(id => ({id})))""", ids
    )
    expect(page.locator("#lightboxSidebar")).to_be_visible()


def test_sidebar_and_sections_persist_across_pages_and_photo_only(live_server, page):
    first, second = live_server["data"]["photos"][:2]
    _open(page, live_server, [first, second])
    sidebar = page.locator("#lightboxSidebar")
    keyword_header = page.locator("#lightboxKeywordSection > summary")
    keyword_header.click()
    expect(page.locator("#lightboxKeywords")).to_contain_text("Red-tailed Hawk")
    page.locator("#lightboxCamera > summary").click()
    page.keyboard.press("ArrowRight")
    expect(page.locator("#lightboxKeywords")).to_contain_text("None")
    expect(page.locator("#lightboxKeyword")).to_be_visible()
    page.keyboard.press("h")
    expect(sidebar).to_be_hidden()
    expect(page.locator("#lightboxActions")).to_be_hidden()
    page.locator("#lightboxWrap").click()
    expect(sidebar).to_be_visible()
    original = page.locator("#lightboxWrap").bounding_box()
    page.keyboard.press("i")
    expect(sidebar).to_be_hidden()
    assert page.locator("#lightboxWrap").bounding_box()["width"] > original["width"]
    expect(page.locator("#lightboxFlagBtn")).to_be_visible()
    page.goto(live_server["url"] + "/review?classic=1")
    page.evaluate("id => openLightbox(id, 'hawk1.jpg')", first)
    expect(page.locator("#lightboxDetailsBtn")).to_have_attribute("aria-expanded", "false")
    expect(sidebar).to_be_hidden()
    page.locator("#lightboxDetailsBtn").click()
    expect(page.locator("#lightboxKeyword")).to_be_visible()
    expect(page.locator("#lightboxCamera")).not_to_have_attribute("open", "")
    expect(page.locator("#lightboxKeywords")).to_contain_text("Red-tailed Hawk")


def test_sidebar_metadata_keyword_and_eye_follow_the_frame(live_server, page):
    first, second = live_server["data"]["photos"][:2]
    db = live_server["db"]
    with db.conn:
        db.conn.execute(
            """UPDATE photos SET width=2560,height=1441,eye_x=.48,eye_y=.4,
               camera_model='Nikon Z 8',exif_data=?,quality_score=.93,
               latitude=0.0,longitude=-120.5 WHERE id=?""",
            (json.dumps({"EXIF": {"ISO": 400, "FNumber": 5.6}}), first),
        )
    image = Path(__file__).with_name("photo_references") / "robin.webp"
    page.route("**/photos/*/full*", lambda r: r.fulfill(path=image))
    page.route("**/photos/*/original*", lambda r: r.fulfill(path=image))
    _open(page, live_server, [first, second])
    expect(page.locator("#lightboxCameraName")).to_have_text("Nikon Z 8")
    expect(page.locator("#lightboxExposure")).to_contain_text("ISO 400")
    expect(page.locator("#lightboxQuality")).to_contain_text("93/100")
    page.locator("#lightboxLocation > summary").click()
    expect(page.locator("#lightboxCoordinates")).to_contain_text("0.00000, -120.50000")
    page.locator("#lightboxKeywordSection > summary").click()
    keyword = page.locator("#lightboxKeyword")
    keyword.fill("pine")
    keyword.press("Enter")
    expect(page.locator("#lightboxKeywords")).to_contain_text("pine", ignore_case=True)
    expect(page.locator("#lightboxFlagBtn")).to_have_attribute("aria-pressed", "false")
    page.locator("#lightboxInspectEye").click()
    page.wait_for_function("""() => {
        const wrap = document.getElementById('lightboxWrap').getBoundingClientRect();
        const image = document.getElementById('lightboxImg').getBoundingClientRect();
        return Math.abs(wrap.left + wrap.width / 2 - (image.left + image.width * .48)) < 2
            && Math.abs(wrap.top + wrap.height / 2 - (image.top + image.height * .4)) < 2;
    }""")
    page.locator("#lightboxViewBtn").click()
    page.locator("#lightboxToggleChrome").click()
    expect(page.locator("#lightboxActions")).to_be_hidden()
    page.locator("#lightboxWrap").click()
    expect(page.locator("#lightboxViewPanel")).to_be_hidden()
    expect(page.locator("#lightboxZoomBadge")).to_have_text("100%")
    page.locator("#lightboxDetailsBtn").click()
    expect(page.locator("#lightboxZoomBadge")).to_have_text("100%")
    page.locator("#lightboxDetailsBtn").click()
    page.locator("#lightboxNext").click()
    expect(page.locator("#lightboxCounter")).to_contain_text("2 /")
    expect(page.locator("#lightboxCameraName")).not_to_contain_text("Nikon")
    expect(page.locator("#lightboxCoordinates")).not_to_contain_text("-120.50000")
    expect(page.locator("#lightboxQuality")).to_be_empty()
    expect(page.locator("#lightboxInspectEye")).to_be_disabled()
    expect(page.locator("#lightboxKeywords")).not_to_contain_text("pine", ignore_case=True)


def test_narrow_lightbox_keeps_details_off_the_photo(live_server, page):
    page.set_viewport_size({"width": 375, "height": 667})
    _open(page, live_server, live_server["data"]["photos"][:2])
    image = page.locator("#lightboxWrap").bounding_box()
    details = page.locator("#lightboxSidebar").bounding_box()
    assert image["height"] > 200
    assert details["y"] >= image["y"] + image["height"] - 1
    for selector in ("#lightboxDetailsBtn", "#lightboxMore", "#lightboxRating"):
        expect(page.locator(selector)).to_be_in_viewport(ratio=1)
    page.locator("#lightboxDetailsBtn").click()
    assert page.locator("#lightboxWrap").bounding_box()["height"] > image["height"]


def test_failed_details_leave_navigation_available_and_recover(live_server, page):
    first, second = live_server["data"]["photos"][:2]
    page.goto(live_server["url"] + "/review?classic=1")
    page.route(f"**/api/photos/{first}", lambda route: route.fulfill(status=503), times=1)
    page.route(f"**/api/photos/{second}/subjects", lambda route: route.abort(), times=1)
    page.evaluate("ids => openLightbox(ids[0], '', ids.map(id => ({id})))", [first, second])
    name = page.locator("#lightboxSpeciesName")
    expect(name).to_have_text("Identification unavailable")
    expect(page.locator("#lightboxChangeSpecies")).to_be_disabled()
    page.keyboard.press("ArrowRight")
    expect(name).to_have_text("Could not load subjects")
    expect(page.locator("#lightboxSubjectTools")).to_be_hidden()
    page.keyboard.press("ArrowLeft")
    expect(name).to_have_text("Red-tailed Hawk")
    expect(page.locator("#lightboxSubjectTools")).to_be_visible()
    highlight = page.locator("#lifeListLightboxPanel button").first
    expect(highlight).to_be_enabled()
    page.evaluate("setLightboxReadOnlyMode(true)")
    expect(highlight).to_be_disabled()
    page.evaluate("setLightboxReadOnlyMode(false)")
    expect(highlight).to_be_enabled()


def test_more_stays_above_the_trigger_and_closes_on_navigation(live_server, page):
    page.set_viewport_size({"width": 720, "height": 540})
    _open(page, live_server, live_server["data"]["photos"][:2])
    button = page.locator("#lightboxMore")
    menu = page.get_by_role("menu", name="Actions")
    button.click()
    expect(button).to_have_attribute("aria-expanded", "true")
    expect(menu).to_be_in_viewport(ratio=1)
    rect = menu.bounding_box()
    assert rect["y"] + rect["height"] < button.bounding_box()["y"]
    expect(menu.get_by_text("Edit photo", exact=True)).to_have_count(0)
    page.keyboard.press("End")
    expect(menu.get_by_text("Delete photo…", exact=True)).to_be_focused()
    page.keyboard.press("Escape")
    expect(button).to_be_focused()
    button.press("Enter")
    expect(menu).to_be_visible()
    page.keyboard.press("ArrowRight")
    expect(menu).to_have_count(0)
    expect(button).to_have_attribute("aria-expanded", "false")
    expect(page.locator("#lightboxFilename")).to_have_text("hawk2.jpg")


def test_tag_refresh_survives_delayed_detail_and_updates_browse(live_server, page):
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    first = live_server["data"]["photos"][0]
    page.locator(f'.lv-card[data-photo="{first}"]').click()
    expect(page.locator("#libraryInspector")).to_contain_text("Red-tailed Hawk")
    url = f"{live_server['url']}/api/photos/{first}"
    original = page.request.get(url)
    held = []
    page.route(url, lambda route: held.append(route), times=1)
    with page.expect_request(url):
        page.locator(f'.lv-card[data-photo="{first}"]').dblclick()
    page.locator("#lightboxKeywordSection > summary").click()
    keyword = page.locator("#lightboxKeyword")
    keyword.fill("cedar")
    keyword.press("Enter")
    expect(page.locator("#lightboxKeywords")).to_contain_text("cedar", ignore_case=True)
    with page.expect_response(url):
        held.pop().fulfill(response=original)
    expect(page.locator("#lightboxKeywords")).to_contain_text("cedar", ignore_case=True)
    page.locator(".lightbox-close").click()
    expect(page.locator("#libraryInspector")).to_contain_text("cedar", ignore_case=True)


def test_more_in_fullscreen_can_open_a_dialog(live_server, page):
    _open(page, live_server, live_server["data"]["photos"][:2])
    page.evaluate("""() => {
        let fullscreen = document.getElementById('lightboxOverlay');
        Object.defineProperty(document, 'fullscreenElement', {get: () => fullscreen});
        document.exitFullscreen = () => { fullscreen = null; };
    }""")
    page.locator("#lightboxMore").click()
    menu = page.locator("#lightboxOverlay").get_by_role("menu", name="Actions")
    menu.get_by_role("menuitem", name="Delete photo…").click()
    assert page.evaluate("document.fullscreenElement === null")
    expect(page.locator("#deleteConfirmBtn")).to_be_visible()
    page.locator("#deleteModal button", has_text="Cancel").click()
