"""Media filters affect grid, suggestions and photo operations together."""

from playwright.sync_api import expect
from repositories.videos import confirm_sighting
from services import keyword_tagging

from e2e.test_filter_value_pickers import _add_picker
from e2e.test_library_videos import _index, _open


def _seed(server):
    db = server["db"]
    _index(db, ("/photos/park/osprey.mov", "2024-03-10T08:01:30-08:00", {"rating": 5}),
           ("/photos/yard/night.mov", "2024-07-01T22:00:00Z", {"flag": "flagged"}))
    with db.transaction():
        clip = db.conn.execute("SELECT * FROM videos WHERE path LIKE '%osprey.mov'").fetchone()
        for second in (1, 2):
            confirm_sighting(db, clip, "Osprey", second * 1000000)
        confirm_sighting(db, clip, "Red-tailed Hawk", 0)


def test_media_type_limits_grid_and_photo_actions(live_server, page):
    _seed(live_server)
    _open(page, live_server)
    clips, photos = page.locator(".lv-video"), page.locator(".lv-card")
    expect(clips).to_have_count(2)
    photos.first.locator("input").check()
    media = page.get_by_label("Media type", exact=True)
    media.select_option("photos")
    expect(clips).to_have_count(0)
    expect(photos).to_have_count(5)
    media.select_option("videos")
    expect(photos).to_have_count(0)
    expect(clips).to_have_count(2)
    expect(page.locator("#selectionStrip")).to_be_hidden()
    expect(page.locator("#coverage")).to_contain_text("0 photos")
    page.reload()
    expect(media).to_have_value("videos")
    expect(clips).to_have_count(2)
    page.locator("#findPhotos").fill("night")
    expect(clips).to_have_count(1)
    expect(clips).to_contain_text("night.mov")
    page.locator("#findPhotos").fill("")
    media.select_option("")
    expect(photos).to_have_count(5)
    expect(clips).to_have_count(2)


def test_species_picker_counts_one_sighting_per_clip_in_this_folder(live_server, page):
    _seed(live_server)
    folder = live_server["data"]["folders"][0]
    _open(page, live_server, f"?folder_id={folder}")
    expect(page.locator(".lv-video")).to_have_count(1)
    with page.expect_response(lambda r: r.url.endswith("/api/library/resolve") and
                              (r.request.post_data_json.get("facet") or {}).get("field") == "species") as response:
        picker = _add_picker(page, "species")
    assert {item["value"]: item["count"] for item in response.value.json()["videos"]} == {
        "Osprey": 1, "Red-tailed Hawk": 1,
    }
    hawk = picker.get_by_role("checkbox", name="Red-tailed Hawk", exact=True)
    expect(hawk).to_be_visible()
    picker.get_by_role("searchbox").fill("ospr")
    osprey = picker.get_by_role("checkbox", name="Osprey", exact=True)
    expect(osprey).to_be_visible()
    osprey.check()
    expect(page.locator(".lv-card")).to_have_count(0)
    expect(page.locator(".lv-video")).to_contain_text("osprey.mov")


def test_species_picker_ranks_photos_and_clips_before_truncating(live_server, page):
    _seed(live_server)
    db = live_server["db"]
    photos = live_server["data"]["photos"]
    with db.transaction():
        # Osprey falls outside the first 50 by photos alone, but leads with both clips.
        for index in range(50):
            species = db.keywords.add(f"Warbler {index:02}", is_species=True)
            for photo in photos[:3]:
                keyword_tagging.tag_photo(db, photo, species)
        osprey = db.keywords.add("Osprey", is_species=True)
        for photo in photos[:2]:
            keyword_tagging.tag_photo(db, photo, osprey)
        second = db.conn.execute("SELECT * FROM videos WHERE path LIKE '%night.mov'").fetchone()
        confirm_sighting(db, second, "Osprey", 0)

    _open(page, live_server)
    picker = _add_picker(page, "species")
    choices = picker.locator(".vf-choice")
    expect(choices).to_have_count(50)
    expect(choices.first).to_have_text("Osprey")
    picker.get_by_role("checkbox", name="Osprey", exact=True).check()
    expect(page.locator(".lv-card")).to_have_count(2)
    expect(page.locator(".lv-video")).to_have_count(2)


def test_clip_species_do_not_leak_across_sources(live_server, page):
    _seed(live_server)
    _open(page, live_server)
    page.locator("#viewMedia").select_option("photos")
    expect(page.locator(".lv-video")).to_have_count(0)
    picker = _add_picker(page, "species")
    expect(picker.get_by_role("checkbox", name="Red-tailed Hawk")).to_be_visible()
    expect(picker.get_by_role("checkbox", name="Osprey")).to_have_count(0)
    folder = live_server["data"]["folders"][1]
    _open(page, live_server, f"?folder_id={folder}")
    page.locator("#viewMedia").select_option("videos")
    expect(page.locator(".lv-card")).to_have_count(0)
    expect(page.locator(".lv-video")).to_contain_text("night.mov")
    picker = _add_picker(page, "species")
    expect(picker.get_by_role("checkbox", name="Osprey")).to_have_count(0)
