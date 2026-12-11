"""The Map page's listeners, driven by real events on real Leaflet markup.

The page binds its handlers with ``addEventListener``; its rendered images
carry ``data-if-broken`` instead of an inline ``onerror``. These tests click,
hover and fail image loads the way a user's browser would.
"""

from pathlib import Path

from playwright.sync_api import expect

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


def _open_map(live_server, page, *, thumbnail_status):
    db = live_server['db']
    db.conn.execute('UPDATE photos SET latitude=37+id*2, longitude=-122+id*2')
    db.conn.commit()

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
    expect(popup.locator('.popup-link')).to_have_attribute('href', f'/browse?photo_id={photo_id}')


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
