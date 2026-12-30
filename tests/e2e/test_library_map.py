"""Photo positions in the active Library view."""

from pathlib import Path

from playwright.sync_api import expect
from services import photo_ingest

CLUSTER_SHIM = """
L.markerClusterGroup = function () {
  const group = L.featureGroup();
  group.addLayers = layers => { layers.forEach(layer => group.addLayer(layer)); return group; };
  window.testClusters = group;
  return group;
};
"""


def _open(live_server, page, tool="map", *, offline=False):
    db = live_server["db"]
    a, b, *_ = live_server["data"]["photos"]
    place = db.get_or_create_text_location("Lagoon")
    db.conn.execute("UPDATE keywords SET latitude=1, longitude=2, accuracy_m=40 WHERE id=?", (place,))
    db.set_photo_location(a, place)
    db.conn.execute("UPDATE photos SET latitude=2, longitude=3 WHERE id=?", (b,))
    db.commit()
    vendor = Path(__file__).parent / "vendor"

    def serve(route):
        url = route.request.url
        if offline:
            route.abort()
        elif "markercluster" in url:
            if url.endswith(".js"):
                route.fulfill(body=CLUSTER_SHIM, content_type="application/javascript")
            else:
                route.fulfill(body="", content_type="text/css")
        else:
            route.fulfill(path=vendor / ("leaflet-1.9.4" + Path(url).suffix),
                          headers={"Access-Control-Allow-Origin": "*"})

    page.route("https://unpkg.com/**", serve)
    page.route("https://tile.openstreetmap.org/**", lambda r: r.abort())
    page.route("https://server.arcgisonline.com/**", lambda r: r.abort())
    page.route("https://*.tile.opentopomap.org/**", lambda r: r.abort())
    page.goto(live_server["url"] + "/library?tool=" + tool)
    return a, b


def test_reach_every_map_batch(live_server, page, monkeypatch):
    from repositories.library_views import LibraryRepository

    points = LibraryRepository.points
    monkeypatch.setattr(LibraryRepository, "points",
                        lambda self, rel, limit=1, page=1: points(self, rel, limit=1, page=page))
    a, b = _open(live_server, page)
    row = page.locator(".lv-map-row")
    expect(row).to_have_attribute("data-id", str(a))
    batches = page.get_by_label("Photos plotted on map")
    batches.select_option(index=1)
    expect(row).to_have_attribute("data-id", str(b))
    expect(batches.locator("option:checked")).to_have_text("Plot 2–2")
    batches.select_option(index=0)
    expect(row).to_have_attribute("data-id", str(a))


def test_map_navigation(live_server, page):
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))
    a, b = _open(live_server, page)
    expect(page.locator(".lv-map-row")).to_have_count(2)
    expect(page.locator(".lv-map-legend")).to_contain_text("Red-tailed Hawk")
    expect(page.locator(".lv-map-marker")).to_have_count(2)
    page.get_by_label("Map layer", exact=True).select_option("Satellite")
    expect(page.locator(".leaflet-control-attribution")).to_contain_text("Esri")
    page.evaluate("""() => {
      const group = window.testClusters;
      group.fire('clustermouseover', {layer:{
        getAllChildMarkers: () => group.getLayers(),
        getLatLng: () => group.getLayers()[0].getLatLng(),
      }});
    }""")
    expect(page.locator(".lv-map-cluster-preview img")).to_have_count(2)
    page.evaluate("() => window.testClusters.fire('clustermouseout')")
    expect(page.locator(".lv-map-cluster-preview")).to_have_count(0)
    page.evaluate("""() => {
      const group = window.testClusters;
      group.fire('clusterclick', {layer:{getAllChildMarkers: () => group.getLayers()}});
    }""")
    expect(page.locator(".lv-map-pages")).to_contain_text("Cluster · 1–2 of 2")
    page.get_by_role("button", name="Fit all").click()
    expect(page.locator(".lv-map-pages")).not_to_contain_text("Cluster")
    page.locator(".lv-map-marker").last.click()
    expect(page.locator(".lv-map-row.active")).to_have_attribute("data-id", str(b))
    expect(page.locator(".lv-map-popup")).to_contain_text("Camera GPS")
    page.locator(".lv-map-locate").first.click()
    expect(page.locator(".lv-map-row.active")).to_have_attribute("data-id", str(a))
    expect(page.locator(".lv-map-popup")).to_have_count(1)
    expect(page.locator(".lv-map-popup")).to_contain_text("Saved place · Lagoon · ±40 m")
    page.locator(".lv-map-popup").get_by_text("Open photo").click()
    expect(page.locator("#viewDialog")).to_be_visible()
    assert not errors


def test_map_offline_list(live_server, page):
    _open(live_server, page, offline=True)
    expect(page.locator(".lv-map-view")).to_contain_text("The map is unavailable")
    expect(page.locator(".lv-map-row")).to_have_count(2)
    page.locator(".lv-map-row").first.get_by_text("Open", exact=True).click()
    expect(page.locator("#viewDialog")).to_be_visible()


def test_inspector_photo_pin_is_separate_from_place(live_server, page):
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))
    a, b = _open(live_server, page, tool="browse")
    page.locator(f'.lv-card[data-photo="{a}"]').click(timeout=5000)
    gps = page.locator(".li-gps").filter(has=page.locator(".li-coordinate"))
    expect(gps).to_contain_text("Saved place · Lagoon")
    expect(gps).to_contain_text("Accuracy radius · 40 m")
    gps.get_by_text("Show map").click()
    expect(gps.locator(".leaflet-overlay-pane path")).to_have_count(2)
    gps.get_by_text("Set photo pin…").click()
    page.locator("#pinCoordinates").fill("32.1, -117.25")
    page.locator("#pinSave").click(timeout=5000)
    expect(gps).to_contain_text("Manual pin")
    expect(gps).to_contain_text("32.100000, -117.250000")
    expect(gps).to_contain_text("Accuracy unknown")
    expect(page.locator(".li-tag").filter(has_text="Lagoon")).to_contain_text("Place pin · 1.00000, 2.00000")
    gps.get_by_text("Edit photo pin…").click()
    page.locator("#pinRemove").click()
    page.locator("#pinRemove").click()
    expect(gps).to_contain_text("Saved place · Lagoon")
    page.locator(f'.lv-card[data-photo="{b}"]').click()
    expect(gps).to_contain_text("Camera GPS")
    expect(gps.locator("button")).to_have_count(0)
    assert not errors


def test_batch_pin_selects_unlocated_photos_without_overwriting_others(live_server, page):
    a, b = _open(live_server, page, tool="browse", offline=True)
    chosen = live_server["data"]["photos"][:4]
    db = live_server["db"]
    before = db.locations.get_effective([a, b])
    for photo in chosen:
        page.locator(f'.lv-card[data-photo="{photo}"] input').check()
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Set photo pin…", exact=True).click()
    expect(page.locator("#pinCount")).to_have_text("2 of 4 selected")
    expect(page.locator(".pin-photo").filter(has_text="Camera GPS").locator("input")).to_be_disabled()
    page.locator("#pinCoordinates").fill("0, -78.5")
    page.locator("#pinSave").click()
    expect(page.locator("#pinModal")).to_be_hidden()
    positions = db.locations.get_effective(chosen)
    assert {photo: positions[photo] for photo in [a, b]} == before
    for photo in chosen[2:]:
        assert (positions[photo]["latitude"], positions[photo]["longitude"]) == (0, -78.5)


def test_shared_location_pages_and_cluster_preview_are_bounded(live_server, page, tmp_path):
    db = live_server["db"]
    folder = live_server["data"]["folders"][0]
    thumbnail = (tmp_path / "thumbs" / "1.jpg").read_bytes()
    with db.transaction():
        for i in range(53):
            photo = photo_ingest.add_photo(
                db, folder_id=folder, filename=f"lagoon{i}.jpg", extension=".jpg",
                file_size=1000 + i, file_mtime=1.0, timestamp="2025-04-10T11:02:00",
            )
            db.conn.execute("UPDATE photos SET latitude=1, longitude=2 WHERE id=?", (photo,))
            (tmp_path / "thumbs" / f"{photo}.jpg").write_bytes(thumbnail)
    _open(live_server, page)
    expect(page.locator(".lv-map-marker")).to_have_count(55)
    expect(page.locator(".lv-map-row")).to_have_count(50)
    page.evaluate("""() => {
      const group = window.testClusters;
      const layer = {
        getAllChildMarkers: () => group.getLayers().slice(2),
        getLatLng: () => group.getLayers()[2].getLatLng(),
      };
      group.fire('clustermouseover', {layer});
    }""")
    expect(page.locator(".lv-map-cluster-preview img")).to_have_count(6)
    expect(page.locator(".lv-map-cluster-preview")).to_contain_text("+47 more")
    page.evaluate("""() => {
      const group = window.testClusters;
      group.fire('clusterclick', {layer:{getAllChildMarkers: () => group.getLayers().slice(2)}});
    }""")
    pages = page.locator(".lv-map-pages")
    expect(pages).to_contain_text("Cluster · 1–50 of 53")
    pages.get_by_text("Next", exact=True).click()
    expect(page.locator(".lv-map-row")).to_have_count(3)
    page.locator(".lv-map-locate").last.click()
    expect(page.locator(".lv-map-popup")).to_contain_text("lagoon52.jpg")
    pages.get_by_text("Show all", exact=True).click()
    expect(pages).to_contain_text("1–50 of 55")
