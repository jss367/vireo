"""One Keywords tab for a filtered view and for catalog-wide changes."""

from pathlib import Path

from playwright.sync_api import expect

from e2e.library_filters import add_rating_filter


def _open_manager(live_server, page, *, offline=False):
    db = live_server['db']
    pid = live_server['data']['photos'][0]
    place = db.get_or_create_text_location("Garden terrace")
    db.set_photo_location(pid, place)
    db.commit()
    vendor = Path(__file__).parent / "vendor"

    def serve(route):
        if offline:
            route.abort()
        else:
            route.fulfill(path=vendor / ("leaflet-1.9.4" + Path(route.request.url).suffix),
                          headers={"Access-Control-Allow-Origin": "*"})

    page.route("**/leaflet.js", serve)
    page.route("**/leaflet.css", serve)
    page.route("https://tile.openstreetmap.org/**", lambda r: r.abort())
    page.goto(live_server["url"] + "/library?tool=keywords")
    expect(page.locator("#leaveLibrary")).to_be_hidden()
    page.get_by_role("button", name="Manage keywords", exact=True).click()
    expect(page.locator("#viewResults")).to_be_hidden()
    page.get_by_label("Search keywords", exact=True).fill("Garden terrace")
    expect(page.locator("#kwBody tr")).to_have_count(1)
    return pid, place


def test_manage_places_within_keywords(live_server, page):
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    pid, place = _open_manager(live_server, page)
    page.get_by_role("button", name="Set pin…").click()
    dialog = page.locator("#kwPoint")
    expect(dialog).to_be_visible()
    expect(dialog.locator("#kwPointSave")).to_be_disabled()
    coordinates = dialog.locator("#kwPointCoords")
    coordinates.fill("91, 2")
    expect(dialog.locator("#kwPointError")).to_contain_text("decimal degrees")
    coordinates.fill("32.84, -117.03")
    dialog.get_by_label("Accuracy radius (m)").fill("50")
    dialog.get_by_role("button", name="Show point").click()
    marker = dialog.locator(".kw-pin")
    expect(marker).to_be_visible()
    expect(dialog.locator(".leaflet-overlay-pane path")).to_be_visible()
    marker.drag_to(dialog.locator("#kwPointMap"), target_position={"x": 180, "y": 120})
    expect(coordinates).not_to_have_value("32.84, -117.03")
    dialog.locator("#kwPointSave").click()
    expect(page.locator("#kwBody")).to_contain_text("±50 m")
    assert live_server["db"].locations.get_effective([pid])[pid]["accuracy_m"] == 50
    page.locator("#kwBody .name-text").dblclick()
    field = page.locator(".kw-name-input")
    field.fill("Garden terrace west")
    field.press("Enter")
    expect(page.locator("#kwBody .name-text")).to_have_text("Garden terrace west")
    page.locator("#backToKeywords").click()
    card = page.locator("#viewResults .lv-card").filter(has_text="Garden terrace west")
    expect(card).to_be_visible()
    card.get_by_text("Manage…").click()
    expect(page.locator("#kwSearch")).to_have_value("Garden terrace west")
    page.get_by_text("Edit pin…").click()
    expect(dialog.locator("#kwPointRadius")).to_have_value("50")
    dialog.locator("#kwPointRemove").click()
    dialog.locator("#kwPointRemove").click()
    expect(page.locator("#kwBody")).to_contain_text("Set pin…")
    assert live_server["db"].keyword_merges.identity_fields(place)["accuracy_m"] is None
    assert "/library?tool=keywords" in page.url
    assert not errors


def test_enter_place_offline_without_google(live_server, page):
    pid, _ = _open_manager(live_server, page, offline=True)
    page.get_by_role("button", name="Set pin…").click()
    expect(page.locator("#kwPointNote")).to_contain_text("Map unavailable")
    page.locator("#kwPointCoords").fill("0, 0")
    page.locator("#kwPointRadius").fill("-1")
    expect(page.locator("#kwPointSave")).to_be_disabled()
    page.locator("#kwPointRadius").fill("")
    page.locator("#kwPointSave").click()
    expect(page.locator("#kwBody")).to_contain_text("0.0000, 0.0000")
    point = live_server["db"].locations.get_effective([pid])[pid]
    assert point["latitude"] == point["longitude"] == 0
    assert point.get("accuracy_m") is None


def test_edit_place_pin_from_photo_inspector(live_server, page):
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    db.set_photo_location(pid, db.get_or_create_text_location("Terrace"))
    db.commit()
    page.route("**/leaflet.*", lambda r: r.abort())
    page.goto(live_server["url"] + "/library")
    page.locator(f'.lv-card[data-photo="{pid}"]').click()
    tag = page.locator("#libraryInspector .li-tag").filter(has_text="Terrace")
    tag.get_by_text("Set place pin…").click()
    page.locator("#kwPointCoords").fill("10, 0")
    page.locator("#kwPointRadius").fill("25")
    page.locator("#kwPointSave").click()
    expect(tag).to_contain_text("±25 m")
    tag.get_by_text("Edit place pin…").click()
    expect(page.locator("#kwPointCoords")).to_have_value("10, 0")
    page.locator("#kwPointCancel").click()
    expect(page.locator("#inspectorTitle")).to_have_text("1 photo selected")


def test_manage_all_keywords_and_return_to_filtered_photos(live_server, page):
    db = live_server["db"]
    first, second, third = live_server["data"]["photos"][:3]
    park = db.get_or_create_text_location("Local park")
    db.set_photo_location(first, park)
    db.set_photo_location(second, park)
    db.set_photo_location(third, db.get_or_create_text_location("Ocean beach"))
    db.commit()
    page.goto(live_server["url"] + "/library?tool=keywords")
    add_rating_filter(page, 4)
    expect(page.locator("#coverage")).to_contain_text("1 photo ·")
    expect(page.locator("#viewResults")).not_to_contain_text("Ocean beach")
    page.get_by_role("button", name="Manage keywords", exact=True).click()
    expect(page.locator("#kwBody")).to_contain_text("Ocean beach")
    page.locator("#backToKeywords").click()
    expect(page.locator("#coverage")).to_contain_text("1 photo ·")
    card = page.locator("#viewResults .lv-card").filter(has_text="Local park")
    card.get_by_text("Manage…").click()
    expect(page.locator("#kwSearch")).to_have_value("Local park")
    expect(page.locator("#kwBody tr")).to_have_count(1)
    page.locator("#kwBody .name-text").click(button="right")
    page.get_by_text("Show matching photos in this view").click()
    expect(page.locator("#refinements")).to_contain_text("Local park")
    expect(page.locator("#viewResults .lv-card")).to_have_count(1)
    expect(page.locator("#viewResults .lv-card")).to_have_attribute("data-photo", str(first))
    assert "/library" in page.url
