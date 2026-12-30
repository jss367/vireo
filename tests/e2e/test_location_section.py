"""Location suggestions use the selected photos and never call a live geocoder."""

import config
import pytest
from playwright.sync_api import expect
from services import gps_locations


@pytest.fixture(autouse=True)
def _fail_closed_reverse_geocode(monkeypatch):
    """Make the Google reverse-geocode provider raise if the server ever calls it.

    These tests seed ``place_reverse_geocode_cache`` so the
    ``/api/places/reverse-geocode`` proxy serves a hit without touching
    Google. If a seeding regression — a coordinate, language, or cache-codec
    drift — invalidates the seeded row, the route falls through to
    ``places.reverse_geocode_for_language``; combined with the test suite's
    configured ``test-key`` that would issue a real network request. Patch
    the provider with a fake that raises so a fixture regression fails
    locally and loudly instead of silently hitting Google.
    """
    import places

    def _refuse(*_args, **_kwargs):
        raise AssertionError(
            "places.reverse_geocode_for_language called during an e2e "
            "location test — a cache-seed regression let the server fall "
            "through to the live Google provider."
        )

    monkeypatch.setattr(places, "reverse_geocode_for_language", _refuse)

# Canned reverse-geocode response: shape matches what `places.reverse_geocode`
# produces (see vireo/places.py). `_summarize_details` reads `name` plus the
# last 1-2 entries of `address_components`.
_CANNED_PLACE_ID = "ChIJTestCentralPark"
_CANNED_DETAILS = {
    "place_id": _CANNED_PLACE_ID,
    "name": "Central Park, New York, NY, USA",
    "lat": 40.785091,
    "lng": -73.968285,
    "address_components": [
        {"name": "Central Park", "types": ["park"]},
        {"name": "New York", "types": ["locality"]},
        {"name": "United States", "types": ["country"]},
    ],
}


def _seed_exif_photo(live_server, lat=40.785091, lng=-73.968285):
    """Set lat/lng on the first seeded photo and return its id."""
    db = live_server["db"]
    photo_id = live_server["data"]["photos"][0]
    with db.conn:
        db.conn.execute(
            "UPDATE photos SET latitude = ?, longitude = ? WHERE id = ?",
            (lat, lng, photo_id),
        )
    return photo_id


def _seed_exif_photos(live_server, photo_ids, lat=40.785091, lng=-73.968285):
    """Set lat/lng on the given photos."""
    db = live_server["db"]
    with db.conn:
        for photo_id in photo_ids:
            db.conn.execute(
                "UPDATE photos SET latitude = ?, longitude = ? WHERE id = ?",
                (lat, lng, photo_id),
            )


def _seed_reverse_geocode_cache(live_server, lat, lng, place_id, details):
    """Seed a current, language-matched cache entry so the proxy serves a hit."""
    import config as cfg
    import places
    from services.gps_locations import encode_cached_reverse_geocode

    gps_locations.reverse_geocode_cache_put(
        live_server["db"], lat, lng, place_id=place_id,
        response_json=encode_cached_reverse_geocode(details, places.result_language(cfg.load())),
    )


def _open(live_server, page, ids):
    page.goto(live_server["url"] + "/library")
    for pid in ids:
        page.locator(f'.lv-card[data-photo="{pid}"] input').first.check()
    return page.locator("#libraryInspector")


def _google(live_server, monkeypatch):
    import places

    current = config.load()
    current["google_maps_api_key"] = "test-key"
    config.save(current)
    _seed_reverse_geocode_cache(live_server, 40.785091, -73.968285, _CANNED_PLACE_ID, _CANNED_DETAILS)
    monkeypatch.setattr(places, "place_details", lambda pid, key: _CANNED_DETAILS)


def test_enter_location_persists_on_reload(live_server, page):
    pid = live_server["data"]["photos"][0]
    inspector = _open(live_server, page, [pid])
    expect(inspector.get_by_text("Suggest place from GPS")).to_have_count(0)
    entry = inspector.get_by_placeholder("Add location")
    entry.fill("Camp")
    entry.press("Enter")
    expect(inspector.locator(".li-tag", has_text="Camp")).to_be_visible()
    page.reload()
    expect(page.locator(".lv-card-place")).to_contain_text("Camp")


def test_camera_location_is_opt_in(live_server, page, monkeypatch):
    pid = _seed_exif_photo(live_server)
    _google(live_server, monkeypatch)
    inspector = _open(live_server, page, [pid])
    inspector.get_by_text("Suggest place from GPS").click()
    expect(inspector).to_contain_text("Central Park")
    inspector.get_by_text("Accept place").click()
    expect(inspector.locator(".li-tag", has_text="Central Park")).to_be_visible()
    expect(inspector.get_by_text("Suggest place from GPS")).to_have_count(0)


def test_batch_uses_the_anchor_and_preserves_existing_places(live_server, page, monkeypatch):
    db = live_server["db"]
    first, second, third = live_server["data"]["photos"][:3]
    _seed_exif_photo(live_server)
    _google(live_server, monkeypatch)
    with db.transaction():
        db.set_photo_location(third, db.get_or_create_text_location("Wetlands"))
    inspector = _open(live_server, page, [first, second, third])
    inspector.get_by_text("Suggest a shared place from GPS").click()
    accept = inspector.get_by_text("Fill missing locations…")
    accept.click()
    confirm = page.get_by_role("button", name="Fill missing locations", exact=True)
    expect(confirm).to_be_visible()
    page.keyboard.press("Escape")
    expect(inspector.locator(".li-tag", has_text="Central Park")).to_have_count(0)
    accept.click()
    confirm.click()
    expect(inspector.locator(".li-tag", has_text="Central Park")).to_contain_text("On 2 of 3")
    expect(inspector.locator(".li-tag", has_text="Wetlands")).to_contain_text("On 1 of 3")


@pytest.mark.parametrize("before_reply", [True, False])
def test_dropping_the_anchor_discards_its_suggestion(live_server, page, before_reply):
    first, second = live_server["data"]["photos"][:2]
    _seed_exif_photo(live_server)
    held = []
    page.route("**/api/places/reverse-geocode?*", lambda route: held.append(route))
    inspector = _open(live_server, page, [first, second])
    with page.expect_request("**/api/places/reverse-geocode?*"):
        inspector.get_by_text("Suggest a shared place from GPS").click()
    response = {"summary": "Old place", "place_id": "old"}
    if not before_reply:
        held[0].fulfill(json=response)
        expect(inspector).to_contain_text("Old place")
    page.locator(f'.lv-card[data-photo="{first}"] input').first.uncheck()
    expect(inspector).to_contain_text("hawk2.jpg")
    if before_reply:
        held[0].fulfill(json=response)
    expect(inspector).not_to_contain_text("Old place")
    expect(inspector.get_by_text("Fill missing locations…")).to_have_count(0)
