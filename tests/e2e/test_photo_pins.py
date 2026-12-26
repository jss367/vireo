"""Manual map placement from Browse with local Leaflet and no external requests."""

from pathlib import Path

from playwright.sync_api import expect
from services import photo_ingest


def _browse(live_server, page, *, offline=False, query=""):
    vendor = Path(__file__).parent / "vendor"

    def serve_leaflet(route):
        if offline:
            route.abort()
        else:
            route.fulfill(path=vendor / ("leaflet-1.9.4" + Path(route.request.url).suffix),
                          headers={"Access-Control-Allow-Origin": "*"})

    page.route("**/leaflet.js", serve_leaflet)
    page.route("**/leaflet.css", serve_leaflet)
    page.route("https://tile.openstreetmap.org/**", lambda route: route.abort())
    page.route("https://server.arcgisonline.com/**", lambda route: route.abort())
    page.goto(f"{live_server['url']}/browse{query}")
    page.locator(".grid-card").first.wait_for()


def _park(live_server, pid):
    db = live_server["db"]
    place = db.get_or_create_text_location("Canyon Park")
    db.conn.execute("UPDATE keywords SET latitude=32.84, longitude=-117.03 WHERE id=?", (place,))
    db.set_photo_location(pid, place)
    db.commit()


def test_place_drag_move_and_remove_pin(live_server, page):
    pid = live_server["data"]["photos"][0]
    db = live_server["db"]
    _park(live_server, pid)
    _browse(live_server, page)
    page.locator(f'.grid-card[data-id="{pid}"]').click()
    page.locator("#pinOpen").click()
    expect(page.locator("#pinPhotos")).to_contain_text("Canyon Park")
    expect(page.locator("#pinMapNote")).to_contain_text("Click the map")
    expect(page.locator("#pinTiles")).to_be_visible()
    expect(page.locator("#pinSave")).to_be_disabled()
    page.locator("#pinSatellite").click()
    expect(page.locator("#pinSatellite")).to_have_text("Street")
    page.locator("#pinMap").click(position={"x": 165, "y": 105})
    marker = page.locator("#pinMap .photo-pin-marker")
    expect(marker).to_be_visible()
    coordinates = page.locator("#pinCoordinates")
    before = coordinates.input_value()
    marker.drag_to(page.locator("#pinMap"), target_position={"x": 210, "y": 145})
    expect(coordinates).not_to_have_value(before)
    lat, lng = map(float, coordinates.input_value().split(","))
    assert abs(lat - 32.84) < .02 and abs(lng + 117.03) < .02
    page.locator("#pinSave").click()
    status = page.locator("#locationCoordinateStatus")
    expect(status).to_contain_text(f"Manual pin — {lat:.5f}, {lng:.5f}")
    expect(page.locator("#locationFilled")).to_contain_text("Canyon Park")
    page.locator("#pinOpen").click()
    expect(marker).to_be_visible()
    coordinates.fill("-12.35, 0")
    coordinates.press("Enter")
    expect(page.locator("#pinModal")).to_be_visible()
    page.locator("#pinSave").click()
    expect(status).to_contain_text("Manual pin — -12.35000, 0.00000")
    page.locator("#pinOpen").click()
    page.locator("#pinRemove").click()
    expect(page.locator("#pinHint")).to_contain_text("Remove 1 manual pin?")
    page.locator("#pinCancel").click()
    assert db.locations.get_effective([pid])[pid]["latitude"] == -12.35
    page.locator("#pinRemove").click()
    page.get_by_role("button", name="Confirm removal").click()
    expect(status).to_contain_text("Assigned map location — 32.84000, -117.03000")
    expect(page.locator("#locationFilled")).to_contain_text("Canyon Park")


def test_choose_batch_targets_and_copy_camera_point_offline(live_server, page):
    db = live_server["db"]
    a, b, c, d = live_server["data"]["photos"][:4]
    _park(live_server, b)
    db.conn.execute("UPDATE photos SET latitude=0, longitude=35 WHERE id=?", (c,))
    db.audit.apply_gps_review([d], "gpx:walk", 0, 12)
    db.commit()
    _browse(live_server, page, offline=True)
    for pid in [a, b, c, d]:
        page.locator(f'.grid-card[data-id="{pid}"]').click(modifiers=["Meta"])
    page.locator(f'.grid-card[data-id="{a}"]').click(button="right")
    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Locations", exact=True).click()
    page.locator(".vireo-ctx-menu").get_by_text("Set map pin…", exact=True).click()
    expect(page.locator("#pinMapNote")).to_contain_text("Map unavailable")
    expect(page.locator("#pinCount")).to_have_text("1 of 4 selected")
    rows = page.locator(".pin-photo")
    expect(rows.filter(has_text="Canyon Park").locator("input")).not_to_be_checked()
    camera = rows.filter(has_text="Camera GPS")
    expect(camera.locator("input")).to_be_disabled()
    expect(rows.filter(has_text="GPX track").locator("input")).to_be_disabled()
    page.locator("#pinCoordinates").fill("91, -120")
    expect(page.locator("#pinSave")).to_be_disabled()
    expect(page.locator("#pinInvalid")).to_be_visible()
    camera.get_by_role("button", name="Use point").click()
    expect(page.locator("#pinCoordinates")).to_have_value("0.0000000, 35.0000000")
    rows.filter(has_text="Canyon Park").locator("input").check()
    page.get_by_role("button", name="Save to 2 photos").click()
    expect(page.locator("#pinModal")).to_be_hidden()
    expect(page.locator("#locationCoordinateStatus")).to_contain_text("3 reviewed GPS · 1 EXIF GPS")
    positions = db.locations.get_effective([a, b, c, d])
    assert [positions[pid]["longitude"] for pid in (a, b, c, d)] == [35, 35, 35, 12]
    assert positions[c]["source"] == "exif"
    page.locator("#pinOpen").click()
    expect(page.locator("#pinCount")).to_have_text("0 of 4 selected")
    page.locator("#pinAll").click()
    expect(page.locator("#pinCount")).to_have_text("2 of 4 selected")
    expect(page.locator("#pinHint")).to_contain_text("2 existing manual pins")
    page.keyboard.press("Escape")
    expect(page.locator("#pinModal")).to_be_hidden()
    expect(page.locator("#locationCoordinateStatus")).to_contain_text("3 reviewed GPS")


def test_pin_review_stale_place_and_cancel(live_server, page):
    pid = live_server["data"]["photos"][0]
    _browse(live_server, page, offline=True)
    page.locator(f'.grid-card[data-id="{pid}"]').click()
    page.locator("#pinOpen").click()
    page.locator("#pinCoordinates").fill("0 0")
    _park(live_server, pid)
    page.locator("#pinSave").click()
    expect(page.locator("#pinError")).to_contain_text("locations changed")
    page.locator("#pinCancel").click()
    expect(page.locator("#pinOpen")).to_be_focused()
    assert live_server["db"].locations.get_effective([pid])[pid]["source"] == "keyword"


def test_pin_across_pages_updates_no_coordinates_filter(live_server, page):
    db = live_server["db"]
    for index in range(36):
        photo_ingest.add_photo(db, folder_id=live_server["data"]["folders"][0],
                               filename=f"walk-{index}.jpg", extension=".jpg", file_size=50,
                               file_mtime=1.0, timestamp="2024-05-01T09:00:00")
    db.commit()
    _browse(live_server, page, offline=True, query="?location_status=none")
    chips = page.locator(".vf-chips")
    expect(chips).to_contain_text("Missing GPS")
    expect(chips).to_contain_text("Has reviewed GPS is No")
    expect(chips).to_contain_text("Has place tag with coordinates is No")
    page.locator(".grid-card").first.click()
    page.locator(".grid-card").last.click(modifiers=["Shift"])
    page.locator("#pinOpen").click()
    expect(page.locator("#pinCount")).to_have_text("41 of 41 selected")
    page.locator("#pinNone").click()
    page.locator(".pin-photo input").first.check()
    page.locator("#pinNext").click()
    expect(page.locator(".pin-photo input")).not_to_be_checked()
    page.locator(".pin-photo input").check()
    page.locator("#pinPrevious").click()
    expect(page.locator(".pin-photo input").first).to_be_checked()
    page.locator("#pinCoordinates").fill("0, 0")
    page.get_by_role("button", name="Save to 2 photos").click()
    expect(page.locator(".grid-card")).to_have_count(39)
    assert len(db.audit.saved_gps_reviews()) == 2
