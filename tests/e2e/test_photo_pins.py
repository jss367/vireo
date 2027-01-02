
"""Manual map placement from Browse with local Leaflet and no external requests."""

import re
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
    page.goto(f"{live_server['url']}/library{query}")
    page.locator(".lv-card").first.wait_for()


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
    page.locator(f'.lv-card[data-photo="{pid}"]').click()
    page.get_by_role("button", name=re.compile("^(Edit|Set) photo pin")).click()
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
    status = page.locator("#libraryInspector")
    expect(status).to_contain_text(f"{lat:.6f}, {lng:.6f}")
    expect(page.locator("#libraryInspector")).to_contain_text("Canyon Park")
    page.get_by_role("button", name=re.compile("^(Edit|Set) photo pin")).click()
    expect(marker).to_be_visible()
    expect(page.locator("#pinMapNote")).to_contain_text("Gold marks Canyon Park.")
    coordinates.fill("-12.35, 0")
    coordinates.press("Enter")
    expect(page.locator("#pinModal")).to_be_visible()
    page.locator("#pinSave").click()
    expect(status).to_contain_text("-12.350000, 0.000000")
    page.get_by_role("button", name=re.compile("^(Edit|Set) photo pin")).click()
    page.locator("#pinRemove").click()
    expect(page.locator("#pinHint")).to_contain_text("Remove 1 manual pin?")
    page.locator("#pinCancel").click()
    assert db.locations.get_effective([pid])[pid]["latitude"] == -12.35
    page.locator("#pinRemove").click()
    page.get_by_role("button", name="Confirm removal").click()
    expect(status).to_contain_text("32.840000, -117.030000")
    expect(page.locator("#libraryInspector")).to_contain_text("Canyon Park")


def test_choose_batch_targets_and_copy_camera_point_offline(live_server, page):
    db = live_server["db"]
    a, b, c, d = live_server["data"]["photos"][:4]
    _park(live_server, b)
    db.conn.execute("UPDATE photos SET latitude=0, longitude=35 WHERE id=?", (c,))
    db.audit.apply_gps_review([d], "gpx:walk", 0, 12)
    db.commit()
    _browse(live_server, page, offline=True)
    for pid in [a, b, c, d]:
        page.locator(f'.lv-card[data-photo="{pid}"]').click(modifiers=["Meta"])
    page.locator(f'.lv-card[data-photo="{a}"]').click(button="right")
    page.locator(".vireo-ctx-menu").get_by_text("Set photo pin…", exact=True).click()
    expect(page.locator("#pinMapNote")).to_contain_text("Map unavailable")
    expect(page.locator("#pinCount")).to_have_text("1 of 4 selected")
    rows = page.locator(".pin-photo")
    expect(rows.filter(has_text="Canyon Park").locator("input")).not_to_be_checked()
    camera = rows.filter(has_text="Camera GPS")
    expect(camera.locator("input")).not_to_be_checked()
    expect(rows.filter(has_text="GPX track").locator("input")).to_be_disabled()
    page.locator("#pinCoordinates").fill("91, -120")
    expect(page.locator("#pinSave")).to_be_disabled()
    expect(page.locator("#pinInvalid")).to_be_visible()
    camera.get_by_role("button", name="Use point").click()
    expect(page.locator("#pinCoordinates")).to_have_value("0.0000000, 35.0000000")
    camera.locator("input").check()
    expect(page.locator("#pinHint")).to_contain_text("instead of the camera GPS on 1 photo.")
    camera.locator("input").uncheck()
    rows.filter(has_text="Canyon Park").locator("input").check()
    page.get_by_role("button", name="Save to 2 photos").click()
    expect(page.locator("#pinModal")).to_be_hidden()
    expect(page.locator("#libraryInspector")).to_contain_text("4 photos selected")
    positions = db.locations.get_effective([a, b, c, d])
    assert [positions[pid]["longitude"] for pid in (a, b, c, d)] == [35, 35, 35, 12]
    assert positions[c]["source"] == "exif"
    page.locator(f'.lv-card[data-photo="{a}"]').click(button="right")
    page.get_by_role("menuitem", name="Set photo pin…").click()
    expect(page.locator("#pinCount")).to_have_text("0 of 4 selected")
    page.locator("#pinAll").click()
    expect(page.locator("#pinCount")).to_have_text("3 of 4 selected")
    expect(page.locator("#pinHint")).to_contain_text("2 existing manual pins and use this pin instead of the camera GPS on 1 photo")
    page.keyboard.press("Escape")
    expect(page.locator("#pinModal")).to_be_hidden()
    expect(page.locator(".lv-card input:checked")).to_have_count(4)


def test_replace_wrong_camera_gps_from_the_inspector(live_server, page):
    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    _park(live_server, pid)
    db.conn.execute("UPDATE photos SET latitude=32.5352, longitude=-117.0881 WHERE id=?", (pid,))
    db.commit()
    _browse(live_server, page)
    page.locator(f'.lv-card[data-photo="{pid}"]').click()
    inspector = page.locator("#libraryInspector")
    expect(inspector).to_contain_text("32.535200, -117.088100")
    page.get_by_role("button", name="Set photo pin…").click()
    expect(page.locator("#pinPhotos")).to_contain_text("Camera GPS")
    expect(page.locator("#pinMapNote")).to_contain_text("Gold marks the camera GPS of ")
    page.locator("#pinCoordinates").fill("32.55435, -117.08494")
    expect(page.locator("#pinHint")).to_contain_text("Remove the pin to use the camera GPS again")
    page.locator("#pinSave").click()
    expect(inspector).to_contain_text("32.554350, -117.084940")
    page.get_by_role("button", name="Edit photo pin…").click()
    expect(page.locator("#pinPhotos")).to_contain_text("Manual pin over camera GPS")
    expect(page.locator("#pinMapNote")).to_contain_text("Gold marks the camera GPS of ")
    page.locator("#pinRemove").click()
    page.get_by_role("button", name="Confirm removal").click()
    expect(inspector).to_contain_text("32.535200, -117.088100")


def test_pin_review_stale_place_and_cancel(live_server, page):
    pid = live_server["data"]["photos"][0]
    _browse(live_server, page, offline=True)
    page.locator(f'.lv-card[data-photo="{pid}"]').click()
    page.get_by_role("button", name=re.compile("^(Edit|Set) photo pin")).click()
    page.locator("#pinCoordinates").fill("0 0")
    _park(live_server, pid)
    page.locator("#pinSave").click()
    expect(page.locator("#pinError")).to_contain_text("locations changed")
    page.locator("#pinCancel").click()
    expect(page.get_by_role("button", name=re.compile("^(Edit|Set) photo pin"))).to_be_focused()
    assert live_server["db"].locations.get_effective([pid])[pid]["source"] == "keyword"


def test_pin_across_pages_updates_no_coordinates_filter(live_server, page):
    db = live_server["db"]
    for index in range(36):
        photo_ingest.add_photo(db, folder_id=live_server["data"]["folders"][0],
                               filename=f"walk-{index}.jpg", extension=".jpg", file_size=50,
                               file_mtime=1.0, timestamp="2024-05-01T09:00:00")
    db.commit()
    _browse(live_server, page, offline=True, query="?location_status=none")
    expect(page.locator(".lv-card")).to_have_count(41)
    page.locator(".lv-card").first.click()
    page.locator(".lv-card").last.click(modifiers=["Shift"])
    page.locator(".lv-card").first.click(button="right")
    page.get_by_role("menuitem", name="Set photo pin…").click()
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
    expect(page.locator(".lv-card")).to_have_count(39)
    assert len(db.audit.saved_gps_reviews()) == 2
