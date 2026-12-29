"""Search Google Maps from the Library's location field, with Google's script stubbed."""

import config as cfg
from playwright.sync_api import expect
from services import keyword_tagging

# Answers wait for `answerGoogle()` when a test sets `holdGoogle`, so a test
# can act while a request is in flight.
_GOOGLE = """
window.googleRequests = [];
const reply = (done, ...args) => {
  window.answerGoogle = () => done(...args);
  if (!window.holdGoogle) setTimeout(window.answerGoogle, 0);
};
window.google = {maps: {places: {
  Autocomplete: class { addListener() {} getPlace() {} },
  AutocompleteSessionToken: class {},
  AutocompleteService: class {
    getPlacePredictions(request, done) {
      googleRequests.push(request);
      if (request.input === 'denied') return reply(done, null, 'REQUEST_DENIED');
      if (request.input === 'nowhere') return reply(done, [], 'ZERO_RESULTS');
      reply(done, [
        {place_id: 'torrey', structured_formatting: {main_text: 'Torrey Pines', secondary_text: 'San Diego, CA'}},
        {place_id: 'other', structured_formatting: {main_text: 'Torrey', secondary_text: 'UT'}},
      ], 'OK');
    }
  },
  PlacesService: class {
    getDetails(request, done) {
      googleRequests.push(request);
      if (request.placeId === 'other') return reply(done, null, 'UNKNOWN_ERROR');
      reply(done, {
        place_id: 'torrey', name: 'Torrey Pines State Reserve', types: ['park'],
        geometry: {location: {lat: () => 32.92, lng: () => -117.25}},
        address_components: [{long_name: 'California', short_name: 'CA', types: ['administrative_area_level_1']}],
      }, 'OK');
    }
  },
}}};
window._gmapsCallback();
"""


def _open(live_server, page, *, key="test-key", checked=1):
    """The Library with photos checked. Returns the Inspector and the script requests."""
    cfg.save({**cfg.load(), "google_maps_api_key": key})
    scripts = []

    def serve(route):
        scripts.append(route.request.url)
        route.fulfill(content_type="application/javascript", body=_GOOGLE)

    page.route("https://maps.googleapis.com/maps/api/js**", serve)
    page.goto(live_server["url"] + "/library")
    boxes = page.locator(".lv-card input")
    for index in range(checked):
        boxes.nth(index).check()
    inspector = page.locator("#libraryInspector")
    expect(inspector.get_by_placeholder("Add location")).to_be_visible()
    return inspector, scripts


def _search(inspector, text):
    inspector.get_by_placeholder("Add location").fill(text)
    inspector.get_by_role("button", name="Search Google Maps").click()


def _place(db, place_id="torrey"):
    row = db.conn.execute(
        "SELECT id, name, latitude, longitude FROM keywords WHERE place_id = ?", (place_id,)).fetchone()
    return dict(row) if row else None


def test_a_google_place_is_saved_on_every_checked_photo(live_server, page):
    db = live_server["db"]
    inspector, scripts = _open(live_server, page, checked=2)
    inspector.get_by_placeholder("Add location").fill("torrey")
    expect(inspector.get_by_role("button", name="Search Google Maps")).to_be_visible()
    assert scripts == []

    inspector.get_by_role("button", name="Search Google Maps").click()
    result = inspector.get_by_role("button", name="Torrey Pines · San Diego, CA")
    expect(result).to_be_focused()
    result.click()
    expect(inspector).to_contain_text("From Google Maps: Torrey Pines · San Diego, CA")
    inspector.get_by_role("button", name="Set on all").click()

    tag = inspector.locator(".li-tag").filter(has_text="Torrey Pines State Reserve")
    expect(tag).to_contain_text("On all 2")
    expect(tag).to_contain_text("32.92000, -117.25000")
    place = _place(db)
    assert (place["latitude"], place["longitude"]) == (32.92, -117.25)
    tagged = db.conn.execute(
        "SELECT COUNT(*) FROM photo_keywords WHERE keyword_id = ?", (place["id"],)).fetchone()[0]
    assert tagged == 2
    assert len(scripts) == 1
    # One token covers the search and the pick, so Google bills them together.
    assert page.evaluate("googleRequests.length === 2 && googleRequests[0].sessionToken === googleRequests[1].sessionToken")


def test_set_waits_for_the_picked_place(live_server, page):
    """Pressing Set before Google answers must not save the typed text instead."""
    db = live_server["db"]
    inspector, _ = _open(live_server, page)
    _search(inspector, "torrey")
    result = inspector.get_by_role("button", name="Torrey Pines · San Diego, CA")
    expect(result).to_be_visible()
    page.evaluate("window.holdGoogle = true")
    result.click()
    inspector.get_by_role("button", name="Set", exact=True).click()
    assert _place(db) is None
    page.evaluate("answerGoogle()")
    expect(inspector.locator(".li-tag").filter(has_text="Torrey Pines State Reserve")).to_be_visible()
    assert db.conn.execute("SELECT COUNT(*) FROM keywords WHERE name = 'Torrey Pines'").fetchone()[0] == 0


def test_a_waiting_set_ends_when_another_place_with_the_same_name_is_picked(live_server, page):
    db = live_server["db"]
    db.keywords.add("Torrey Pines", kw_type="location")
    saved = db.keywords.add("Torrey Pines", kw_type="location", parent_id=db.keywords.add("Utah", kw_type="location"))
    keyword_tagging.tag_photo(db, live_server["data"]["photos"][0], saved)
    db.commit()
    inspector, _ = _open(live_server, page)
    _search(inspector, "torrey")
    result = inspector.get_by_role("button", name="Torrey Pines · San Diego, CA")
    expect(result).to_be_visible()
    page.evaluate("window.holdGoogle = true")
    result.click()
    inspector.get_by_role("button", name="Set", exact=True).click()
    inspector.get_by_placeholder("Add location").fill("Torrey Pine")
    inspector.get_by_role("button", name="Torrey Pines · Utah · Location").click()
    expect(inspector.get_by_placeholder("Add location")).to_have_value("Torrey Pines")
    page.evaluate("""async () => { answerGoogle(); await new Promise(done => setTimeout(done)); }""")
    inspector.get_by_role("button", name="Set", exact=True).click()
    expect(inspector.locator(".li-tag").filter(has_text="Torrey Pines")).to_be_visible()
    assert _place(db) is None


def test_editing_the_text_drops_older_results(live_server, page):
    inspector, _ = _open(live_server, page)
    _search(inspector, "nowhere")
    expect(inspector).to_contain_text("No places found on Google Maps.")
    page.evaluate("window.holdGoogle = true")
    _search(inspector, "torrey")
    expect(inspector).to_contain_text("Searching Google Maps…")
    page.wait_for_function("googleRequests.length === 2")
    inspector.get_by_placeholder("Add location").fill("Wetlands")
    page.evaluate("answerGoogle()")
    expect(inspector).not_to_contain_text("Searching Google Maps…")
    expect(inspector.get_by_role("button", name="Torrey Pines")).to_have_count(0)


def test_search_problems_are_explained(live_server, page):
    db = live_server["db"]
    inspector, _ = _open(live_server, page)
    _search(inspector, "denied")
    expect(inspector).to_contain_text("Google Maps refused the search. Check the key.")
    expect(inspector.get_by_role("link", name="Open Settings")).to_have_attribute("href", "/settings#google-maps")
    _search(inspector, "torrey")
    inspector.get_by_role("button", name="Torrey · UT").click()
    expect(inspector).to_contain_text("Google Maps search failed (UNKNOWN_ERROR). Try again.")
    expect(inspector.get_by_role("button", name="Search Google Maps")).to_be_visible()
    assert _place(db, "other") is None


def test_a_missing_key_links_to_settings_without_loading_google(live_server, page):
    inspector, scripts = _open(live_server, page, key="")
    _search(inspector, "torrey")
    expect(inspector).to_contain_text("Add a Google Maps API key in Settings to search for places.")
    expect(inspector.get_by_role("link", name="Open Settings")).to_be_visible()
    assert scripts == []


def test_the_batch_form_and_keyword_editor_share_one_google_script(live_server, page):
    db = live_server["db"]
    photo = live_server["data"]["photos"][1]
    db.keywords.add("Old pond", kw_type="location")
    db.commit()
    _, scripts = _open(live_server, page)
    page.goto(f"{live_server['url']}/library?photo_id={photo}&photo_action=location")
    form = page.locator("#viewDialog")
    form.get_by_label("Add location").fill("torrey")
    form.get_by_role("button", name="Search Google Maps").click()
    form.get_by_role("button", name="Torrey Pines · San Diego, CA").click()
    form.get_by_role("button", name="Set", exact=True).click()
    expect(form).to_be_hidden()
    assert _place(db)["id"] in {row["id"] for row in db.photo_keywords.get_for_photos([photo])[photo]}

    page.evaluate("import('/static/keywords/google-places.js').then(m => m.placeAutocomplete(document.createElement('input')))")
    assert len(scripts) == 1
