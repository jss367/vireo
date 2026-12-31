"""The Map page's listeners, driven by real events on real Leaflet markup.

The page binds its handlers with ``addEventListener``; its rendered images
carry ``data-if-broken`` instead of an inline ``onerror``. These tests click,
hover and fail image loads the way a user's browser would.
"""

import json
from pathlib import Path

from playwright.sync_api import expect
from services.photo_ingest import add_photo
from services.workspace_folders import add_folder

VENDOR = Path(__file__).parent / 'vendor'

# Real Leaflet layers and popups, with the two cluster-group methods the page
# calls that a plain feature group lacks. Clustering itself is immaterial to
# which listener runs.
CLUSTER_SHIM = '''
L.markerClusterGroup = function() {
  const group = L.featureGroup();
  group.addLayers = layers => { layers.forEach(layer => group.addLayer(layer)); return group; };
  group.zoomToShowLayer = (marker, callback) => { callback(); };
  return group;
};
'''


def _use_leaflet(page):
    def dependency(route):
        url = route.request.url
        if url.endswith('/leaflet.js'):
            route.fulfill(path=str(VENDOR / 'leaflet-1.9.4.js'), content_type='application/javascript')
        elif url.endswith('/leaflet.css'):
            route.fulfill(path=str(VENDOR / 'leaflet-1.9.4.css'), content_type='text/css')
        elif url.endswith('.js'):
            route.fulfill(body=CLUSTER_SHIM, content_type='application/javascript')
        else:
            route.fulfill(body='', content_type='text/css')

    page.route('https://unpkg.com/**', dependency)
    page.route('**/*.png', lambda route: route.abort())


def _open_map(live_server, page, *, thumbnail_status):
    db = live_server['db']
    db.conn.execute('UPDATE photos SET latitude=37+id*2, longitude=-122+id*2')
    db.conn.commit()

    _use_leaflet(page)
    if thumbnail_status != 200:
        page.route('**/thumbnails/**', lambda route: route.fulfill(status=thumbnail_status, body=''))
    page.goto(f"{live_server['url']}/map")
    expect(page.locator('#mapStatus')).to_contain_text('geolocated photos')
    expect(page.locator('.sidebar-card').first).to_be_visible()


def test_sidebar_card_click_opens_its_marker_popup(live_server, page):
    """Clicking a card highlights it and opens that photo's popup on the map."""
    _open_map(live_server, page, thumbnail_status=200)
    card = page.locator('.sidebar-card').nth(1)
    filename = card.locator('.card-filename').inner_text()

    card.click()

    expect(card).to_have_class('sidebar-card active')
    expect(page.locator('.sidebar-card.active')).to_have_count(1)
    popup = page.locator('.leaflet-popup .photo-popup')
    expect(popup).to_be_visible()
    expect(popup.locator('.popup-title')).to_have_text(filename)
    photo_id = card.get_attribute('data-id')
    expect(popup.locator('.popup-link')).to_have_attribute('href', f'/library?photo_id={photo_id}')


def test_marker_click_highlights_its_sidebar_card(live_server, page):
    """Clicking a marker opens its popup and highlights the matching card."""
    _open_map(live_server, page, thumbnail_status=200)
    expect(page.locator('.sidebar-card.active')).to_have_count(0)

    page.locator('.leaflet-marker-icon').first.click()

    popup_title = page.locator('.leaflet-popup .popup-title')
    expect(popup_title).to_be_visible()
    active = page.locator('.sidebar-card.active')
    expect(active).to_have_count(1)
    expect(active.locator('.card-filename')).to_have_text(popup_title.inner_text())


def test_broken_thumbnails_are_hidden_in_the_sidebar_and_the_popup(live_server, page):
    """A thumbnail that fails to load keeps its space in a card and leaves
    the layout in a popup, as the image's ``data-if-broken`` says."""
    _open_map(live_server, page, thumbnail_status=404)

    card_image = page.locator('.sidebar-card img').first
    expect(card_image).to_have_attribute('data-if-broken', 'hide')
    expect(card_image).to_have_css('visibility', 'hidden')
    # Still in the layout: the card's text does not shift under it.
    assert card_image.evaluate("img => getComputedStyle(img).display") != 'none'

    page.locator('.sidebar-card').first.click()
    popup_image = page.locator('.leaflet-popup .photo-popup img')
    expect(popup_image).to_have_attribute('data-if-broken', 'collapse')
    expect(popup_image).to_have_css('display', 'none')


def test_loaded_thumbnails_stay_visible(live_server, page):
    """The broken-image listener leaves an image that loaded alone."""
    _open_map(live_server, page, thumbnail_status=200)

    card_image = page.locator('.sidebar-card img').first
    page.wait_for_function(
        "img => img.complete && img.naturalWidth > 0", arg=card_image.element_handle())
    expect(card_image).to_have_css('visibility', 'visible')


def test_legend_title_click_collapses_and_expands_the_legend(live_server, page):
    """The legend lists the species on the map and folds away on a click."""
    _open_map(live_server, page, thumbnail_status=200)
    legend = page.locator('.species-legend')
    expect(legend.locator('.legend-item').last).to_have_text('No species')
    expect(legend.locator('.legend-items')).to_be_visible()

    legend.locator('.legend-title').click()
    expect(legend).to_have_class('species-legend leaflet-control collapsed')
    expect(legend.locator('.legend-items')).to_be_hidden()

    legend.locator('.legend-title').click()
    expect(legend.locator('.legend-items')).to_be_visible()


def test_missing_leaflet_is_reported_as_an_undefined_L(live_server, page):
    """When the CDN does not deliver Leaflet the page stops with the error a
    bare ``L`` gives (the user-first Map scenario reads it as an outage), the
    navbar still works, and the status line does not claim a result."""
    errors = []
    page.on('pageerror', lambda error: errors.append(error.message))
    page.route('https://unpkg.com/**', lambda route: route.abort())

    page.goto(f"{live_server['url']}/map")

    expect(page.locator(".nav-tab[data-nav-id='map']")).to_be_visible()
    expect(page.locator('#mapStatus')).to_have_text('Loading...')
    assert errors == ['L is not defined']


def test_map_registers_no_page_hooks_and_loads_without_errors(live_server, page):
    """Nothing in the navbar or lightbox calls into the Map page, so it
    registers no page hooks (``pageHooks`` in frontend-module-pages.json)."""
    errors = []
    page.on('pageerror', lambda error: errors.append(error.message))
    _open_map(live_server, page, thumbnail_status=200)

    registered = page.evaluate(
        "() => Vireo.pageHookNames.filter(name => Vireo.pageHook(name) !== null)"
    )
    assert registered == []
    assert errors == []


def _seed_jump(live_server, latitudes):
    db = live_server["db"]
    ids = live_server["data"]["photos"][:len(latitudes)]
    for i, (pid, latitude) in enumerate(zip(ids, latitudes, strict=True)):
        exif = {
            "EXIF": {"DateTimeOriginal": f"2026:01:01 10:00:0{i}", "Model": "Camera"},
            "MakerNotes": {"ShutterCount": 100 + i},
            "Composite": {"GPSLatitude": latitude, "GPSLongitude": -117},
        }
        db.conn.execute("UPDATE photos SET exif_data=?, latitude=?, longitude=-117 WHERE id=?",
                        (json.dumps(exif), latitude, pid))
    db.commit()
    return ids


def test_gps_review_compares_and_restores_in_a_fixed_review(live_server, page):
    _use_leaflet(page)
    ids = _seed_jump(live_server, [32, 32.008, 32.0006])
    url = live_server["url"]
    page.goto(url + "/audit")
    made = page.evaluate("""async ids => {
      const send = (path, body) => fetch(path, {method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body)}).then(r => r.json());
      const view = {version: 1, source: {kind: 'library'}};
      const preview = await send('/api/library/preview', {action: 'collection', view, selection: ids});
      return send('/api/library/collections', {action: 'collection', token: preview.token, name: 'GPS frames'});
    }""", ids)
    audit = f"{url}/audit?collection_id={made['collection']}&library_review={made['review']}#gps"
    page.goto(audit)
    page.locator("#btnGps").click()
    page.get_by_role("link", name="Review on map").click()
    expect(page.locator(".map-filterbar")).to_be_hidden()
    expect(page.locator(".gps-pin")).to_have_count(3)
    expect(page.locator(".gps-pin.gps-suggested")).to_have_text("Suggested · After")
    expect(page.locator(".gps-pin.gps-recorded")).to_be_in_viewport()
    expect(page.locator(".gps-pin.gps-before")).to_be_in_viewport()
    expect(page.locator(".leaflet-overlay-pane path[stroke-dasharray]")).to_have_count(1)
    expect(page.locator(".sidebar-card")).to_have_count(1)
    expect(page.locator(".gps-legs")).to_contain_text("890 m in 1 s")
    page.locator(".gps-pin.gps-suggested").click()
    expect(page.locator(".popup-title")).to_have_text("hawk3.jpg")
    expect(page.locator(".photo-popup img")).to_be_visible()
    page.locator(".sidebar-card").click()
    expect(page.locator(".popup-title")).to_have_text(["hawk2.jpg"])
    first = page.url
    page.get_by_role("button", name="Use suggested location").click()
    restore = page.get_by_role("button", name="Restore camera GPS")
    expect(restore).to_be_visible(timeout=15000)
    db = live_server["db"]
    assert db.locations.get_effective(ids)[ids[1]]["latitude"] == 32.0006
    restore.click()
    expect(page.get_by_role("button", name="Use suggested location")).to_be_visible(timeout=15000)
    assert db.locations.get_effective(ids)[ids[1]]["latitude"] == 32.008
    assert db.audit.get_runs() == {}
    page.locator("#gpsBack").click()
    expect(page).to_have_url(audit)
    expect(page.locator("#gpsBadge")).to_have_text("1")
    page.goto(first)
    expect(page.locator("#gpsMessage")).to_contain_text("latest GPS Jumps report")
    expect(page.locator("#gpsAction")).to_be_hidden()


def test_wrong_positions_on_a_walk_explain_their_evidence(live_server, page):
    """Speeds look possible here, so Audit and the map both say why the photo is listed."""
    _use_leaflet(page)
    db = live_server["db"]
    folder = add_folder(db, "/photos/walk", name="walk")
    # (minute, latitude): a stroll with the same wrong spot recorded twice.
    walk = [(0, 32), (3, 32.0005), (6, 32.001), (9, 32.0062), (12, 32.002), (15, 32.0025), (18, 32.003),
            (30, 32.0062), (39, 32.004), (42, 32.0035)]
    for minute, latitude in walk:
        name = f"walk{minute:02}.jpg"
        pid = add_photo(db, folder_id=folder, filename=name, extension=".jpg", file_size=1, file_mtime=0,
                        timestamp=f"2026-01-01T10:{minute:02}:00")
        exif = {"EXIF": {"DateTimeOriginal": f"2026:01:01 10:{minute:02}:00", "Model": "Walk camera"},
                "MakerNotes": {"ShutterCount": 100 + minute},
                "Composite": {"GPSLatitude": latitude, "GPSLongitude": -117}}
        db.conn.execute("UPDATE photos SET exif_data=?, latitude=?, longitude=-117 WHERE id=?",
                        (json.dumps(exif), latitude, pid))
    db.commit()
    page.goto(live_server["url"] + "/audit#gps")
    page.locator("#btnGps").click()
    findings = page.locator("#gpsContent .clock-finding")
    expect(findings).to_have_count(2)
    expect(findings.nth(0)).to_contain_text("km/h, leaving out time spent shooting. The photos around it fit a walk.")
    expect(findings.nth(1)).to_contain_text("Same spot as the flagged position at walk09.jpg")
    findings.nth(1).get_by_role("link", name="Review on map").click()
    expect(page.locator("#gpsEvidence")).to_contain_text("Same spot as the flagged position at walk09.jpg.")
    expect(page.locator(".gps-pin.gps-recorded")).to_be_in_viewport()
    page.go_back()
    findings.nth(0).get_by_role("link", name="Review on map").click()
    expect(page.locator("#gpsEvidence")).to_contain_text("The photos around it fit a walk.")


def test_one_way_gps_jump_has_no_correction(live_server, page):
    _use_leaflet(page)
    _seed_jump(live_server, [32, 33])
    page.goto(live_server["url"] + "/audit#gps")
    page.locator("#btnGps").click()
    page.get_by_role("link", name="Review on map").click()
    expect(page.locator(".gps-pin")).to_have_count(2)
    expect(page.locator(".sidebar-card")).to_have_count(2)
    expect(page.locator("#gpsEvidence")).to_contain_text("no suggested correction")
    expect(page.locator("#gpsAction")).to_be_hidden()


def _seed_stuck_position(live_server):
    """Three photos over an hour that repeat one reading, tagged with a pinned and an unpinned place."""
    db = live_server["db"]
    ids = live_server["data"]["photos"][:3]
    for i, pid in enumerate(ids):
        exif = {"EXIF": {"DateTimeOriginal": f"2026:01:01 10:{20 * i:02}:00", "Model": "Camera",
                         "OffsetTimeOriginal": "-08:00"},
                "MakerNotes": {"ShutterCount": 100 + i},
                "Composite": {"GPSLatitude": 32.86, "GPSLongitude": -117.2, "GPSDateTime": "2026:01:01 17:30:00Z"}}
        db.conn.execute("UPDATE photos SET exif_data=?, latitude=32.86, longitude=-117.2 WHERE id=?",
                        (json.dumps(exif), pid))
    park = db.conn.execute("INSERT INTO keywords(name, type, latitude, longitude) "
                           "VALUES ('Island Park', 'location', 32.77, -117.21)").lastrowid
    bare = db.conn.execute("INSERT INTO keywords(name, type) VALUES ('Old Trail', 'location')").lastrowid
    db.conn.execute("DELETE FROM photo_keywords WHERE photo_id IN (?, ?, ?)", ids)
    db.conn.executemany("INSERT INTO photo_keywords(photo_id, keyword_id) VALUES (?, ?)",
                        [(ids[0], park), (ids[1], park), (ids[2], bare)])
    db.commit()
    return ids, bare


def test_stuck_position_is_replaced_by_a_chosen_location(live_server, page):
    _use_leaflet(page)
    ids, bare = _seed_stuck_position(live_server)
    db = live_server["db"]
    page.goto(live_server["url"] + "/audit#gps")
    page.locator("#btnGps").click()
    row = page.locator("#gpsContent .clock-finding")
    expect(row).to_contain_text("The camera kept repeating it")
    row.get_by_role("link", name="Review on map").click()
    expect(page.locator("#gpsHeading")).to_have_text("Stuck GPS position")
    expect(page.locator(".sidebar-card")).to_have_count(3)
    use = page.locator("#gpsAction")
    expect(use).to_have_text("Use for 3 photos")
    expect(use).to_be_disabled()
    expect(use).to_be_in_viewport(ratio=1)
    expect(page.get_by_role("link", name="Link it to a place")).to_have_attribute("href", f"/keywords?link_place={bare}")

    page.locator("#map").click(position={"x": 60, "y": 200})
    expect(page.locator(".gps-pin.gps-suggested")).to_have_text("Chosen")
    expect(use).to_be_enabled()
    page.locator("#gpsPoint").fill("95, 10")
    expect(page.locator(".gps-pin.gps-suggested")).to_have_count(0)
    expect(use).to_be_disabled()
    page.get_by_role("button", name="Island Park · 2 photos").click()
    expect(page.locator("#gpsPoint")).to_have_value("32.770000, -117.210000")
    expect(page.locator(".gps-pin.gps-suggested")).to_be_in_viewport()
    use.click()

    restore = page.get_by_role("button", name="Restore camera GPS")
    expect(restore).to_be_visible(timeout=15000)
    expect(page.locator(".gps-pin.gps-suggested")).to_have_text("In use")
    expect(page.locator("#gpsChoose")).to_be_hidden()
    assert {p["latitude"] for p in db.locations.get_effective(ids).values()} == {32.77}
    restore.click()
    page.get_by_role("button", name="Keep camera position").click(timeout=15000)
    expect(page.locator("#gpsEvidence")).to_contain_text("You kept the camera position.", timeout=15000)
    page.locator("#gpsBack").click()
    expect(page.locator("#gpsBadge")).to_have_text("0")
    expect(row).to_contain_text("You kept the camera position.")


def test_saved_gps_report_without_neighbors_stays_scoped_to_the_finding(live_server, page):
    """Reports saved before the map link have just the two comparison positions."""
    _use_leaflet(page)
    ids = live_server["data"]["photos"][:3]
    finding = dict(
        kind="excursion", folder="/photos/park", folder_id=1, camera="Camera", ids=ids, key="older",
        first="hawk1.jpg", last="hawk3.jpg", before="start.jpg", after="end.jpg", neighbor="start.jpg",
        original={"latitude": 32.008, "longitude": -117}, suggested={"latitude": 32, "longitude": -117},
        distance=890, seconds=12, back=820, return_seconds=50, reviewed=False, conflict=False,
    )
    page.route("**/api/audit/reports/older/gps", lambda route: route.fulfill(json=[finding]))
    url = live_server["url"] + "/map?gps_job=older&jump="
    page.goto(url + "0")
    expect(page.locator(".gps-pin")).to_have_count(2)
    expect(page.locator(".sidebar-card")).to_have_count(3)
    expect(page.locator("#gpsEvidence")).to_contain_text("Run Check GPS jumps again")
    expect(page.locator("#gpsEvidence details")).not_to_have_attribute("open", "")
    page.locator("#gpsEvidence summary").click()
    expect(page.locator("#gpsEvidence details")).to_contain_text("32.008000")
    page.goto(url + "1")
    expect(page.locator("#gpsMessage")).to_contain_text("unavailable")
    expect(page.locator(".leaflet-marker-icon")).to_have_count(0)
    expect(page.locator("#gpsAction")).to_be_hidden()
