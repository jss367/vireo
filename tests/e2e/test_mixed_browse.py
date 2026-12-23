"""Browse shares the grid with clips while keeping photo actions photo-only."""

import json
import shutil
import subprocess

import pytest
from playwright.sync_api import expect


def _select_media(page, value):
    page.wait_for_function("VireoFilter.isReady()")
    page.locator(".vf-filters-btn").click()
    page.locator("#vireoFilterPopover").get_by_label("Media type").select_option(value)
    page.locator(".vf-done").click()


def test_media_type_is_a_browse_quick_filter(live_server, page):
    clips = [{"id": 1, "path": "/1.mov", "name": "1.mov", "flag": "none",
              "version": "abc", "rating": 5, "keywords": [], "warning": "No preview"}]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.goto(live_server["url"] + "/browse")
    photos = page.locator("#grid > .grid-card:visible")
    expect(photos).to_have_count(5)
    expect(page.locator("#browseSidebar #openVideos, #browseVideoCount")).to_have_count(0)
    manage = page.locator(".vf-total + #openVideos")
    expect(manage).to_be_hidden()
    expect(page.locator("#browseSidebar #browseMediaType")).to_have_count(0)
    media = page.locator(".vf-quick").get_by_label("Media type")
    expect(media).to_have_value("all")
    _select_media(page, "videos")
    expect(page.locator(".vf-count")).to_have_text("1")
    expect(page.locator(".vf-total")).to_have_text("1 video")
    manage.click()
    expect(page.locator("#videoLibrary")).to_be_visible()
    page.locator("#videoClose").click()
    expect(photos).to_have_count(0)
    page.locator(".vf-mute").click()
    expect(manage).to_be_hidden()
    expect(photos).to_have_count(5)
    page.locator(".vf-mute").click()
    expect(manage).to_be_visible()
    expect(photos).to_have_count(0)
    page.get_by_role("button", name="Remove Videos", exact=True).click()
    expect(media).to_have_value("all")
    expect(photos).to_have_count(5)
    page.locator(".vf-toast button").click()
    expect(media).to_have_value("videos")
    expect(photos).to_have_count(0)
    page.locator(".vf-clear").click()
    expect(media).to_have_value("all")
    expect(page.locator(".vf-count")).to_be_hidden()
    expect(manage).to_be_hidden()
    expect(photos).to_have_count(5)
    page.goto(live_server["url"] + "/review")
    expect(page.locator("#vireoFilterBar")).to_be_visible()
    expect(page.get_by_label("Media type")).to_have_count(0)


def test_empty_video_library_offers_folder_scan(live_server, page):
    held = []
    page.route("**/api/videos", lambda route: held.append(route))
    page.goto(live_server["url"] + "/browse")
    _select_media(page, "videos")
    scan = page.get_by_role("button", name="Scan for videos")
    expect(page.locator("#noVideos")).to_contain_text("Loading videos")
    expect(scan).to_be_hidden()
    held.pop().fulfill(json={"clips": []})
    expect(page.locator("#noVideos")).to_contain_text("No videos in this library")
    page.unroute("**/api/videos")
    scan.click()
    expect(page.locator("#videoSource")).to_be_focused()
    page.locator("#videoClose").click()
    _select_media(page, "photos")
    expect(scan).to_be_hidden()
    expect(page.locator("#openVideos")).to_be_hidden()


def test_failed_video_load_does_not_offer_scan(live_server, page):
    page.route("**/api/videos", lambda route: route.fulfill(status=503, json={"error": "Offline"}))
    page.goto(live_server["url"] + "/browse")
    _select_media(page, "videos")
    expect(page.locator("#noVideos")).to_contain_text("Videos unavailable")
    expect(page.locator("#scanVideos")).to_be_hidden()
    page.unroute("**/api/videos")
    page.locator("#openVideos").click()
    expect(page.locator("#videoGrid")).to_contain_text("Scan a folder")
    page.locator("#videoClose").click()
    expect(page.locator("#scanVideos")).to_be_visible()


def test_library_video_action_from_another_page(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.locator("#libraryMaintenance summary").click()
    page.get_by_role("button", name="Manage videos…").click()
    expect(page.locator("#videoLibrary")).to_be_visible()
    expect(page).to_have_url(live_server["url"] + "/browse")
    page.reload()
    expect(page.locator("#videoLibrary")).to_be_hidden()


def test_undoing_media_chip_removal_keeps_open_collection(live_server, page):
    db = live_server["db"]
    ids = live_server["data"]["photos"][:2]
    db.photo_review.set_flag(ids[0], "rejected")
    db.commit()
    collection_id = db.collections.add("Media undo test", json.dumps([
        {"field": "flag", "op": "is", "value": "rejected"},
    ]))
    db.commit()
    page.goto(live_server["url"] + "/browse")
    page.locator(".grid-card").first.wait_for(state="visible")
    page.locator(f'.tree-item[data-collection-id="{collection_id}"]').click()
    photos = page.locator("#grid > .grid-card:visible")
    expect(photos).to_have_count(1)
    assert page.evaluate("browseState.openedCollectionId") == collection_id
    media = page.locator(".vf-quick").get_by_label("Media type")
    _select_media(page, "photos")
    page.get_by_role("button", name="Remove Photos", exact=True).click()
    expect(media).to_have_value("all")
    queries = []
    page.on("request", lambda r: queries.append(r.url) if "/api/photos/query" in r.url else None)
    page.locator(".vf-toast button").click()
    expect(media).to_have_value("photos")
    expect(photos).to_have_count(1)
    # Restoring only the media type is a local view change: the saved
    # collection stays open and the grid is not re-queried.
    assert page.evaluate("browseState.openedCollectionId") == collection_id
    page.wait_for_timeout(300)
    assert queries == []


def test_open_clip_from_mixed_grid(live_server, page, tmp_path):
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("Requires FFmpeg and FFprobe")
    clip = tmp_path / "hawk1.mp4"
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=320x180:r=24:d=3",
                    "-c:v", "libx264", "-threads", "2", "-metadata", "creation_time=2024-03-10T08:00:30Z",
                    str(clip)], check=True)
    page.add_init_script("localStorage.clear()")
    page.goto(live_server["url"] + "/browse")
    photos = page.locator("#grid > .grid-card:visible")
    videos = page.locator("#grid > .browse-video-card")
    expect(photos).to_have_count(5)
    page.keyboard.press("ControlOrMeta+K")
    page.locator("#cmdPaletteInput").fill("Manage videos")
    page.locator(".cmd-palette-result[data-nav-id='videos']").click()
    page.locator("#videoSource").fill(str(tmp_path))
    page.locator("#videoScan button").click()
    expect(page.locator("#videoGrid button")).to_have_count(1, timeout=12000)
    page.locator("#videoClose").click()
    expect(videos).to_contain_text("0:03")
    expect(page.locator("#grid > :nth-child(2)")).to_contain_text(clip.name)
    videos.click()
    expect(page.locator("#videoHeading")).to_have_text(clip.name)
    page.locator("#videoRating").select_option("5")
    page.locator("#videoReview button").click()
    expect(page.locator("#videoStatus")).to_contain_text("Saved to")
    page.locator("#videoClose").click()
    expect(videos).to_contain_text("★★★★★")
    page.locator("#sortSelect").select_option("rating")
    expect(page.locator("#grid > :first-child")).to_contain_text(clip.name)
    photos.first.click()
    expect(page.locator("#batchBar")).to_be_visible()
    _select_media(page, "videos")
    expect(photos).to_have_count(0)
    expect(page.locator("#batchBar")).to_be_hidden()
    expect(videos).to_be_visible()
    page.locator("#grid").focus()
    page.keyboard.press("Control+a")
    expect(page.locator("#batchBar")).to_be_hidden()
    _select_media(page, "photos")
    expect(photos).to_have_count(5)
    expect(videos).to_have_count(0)
    _select_media(page, "all")
    expect(videos).to_have_count(1)
    page.reload()
    expect(videos).to_contain_text("★★★★★")


def test_mix_respects_folder_and_filter_scope(live_server, page):
    clips = [
        {"name": "a.mov", "path": "/photos/park/clips/a.mov", "rating": 5, "flag": "flagged"},
        {"name": "b.mov", "path": "/photos/parking/b.mov", "rating": 1, "flag": "none"},
    ]
    for index, clip in enumerate(clips):
        clip.update(id=index + 1, keywords=[], version="abc", warning="Damaged", duration=67)
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    url = live_server["url"] + "/browse"
    videos = page.locator("#grid > .browse-video-card")
    page.goto(url + "?folder_id=" + str(live_server["data"]["folders"][0]))
    expect(videos).to_have_count(1)
    expect(videos).to_contain_text("a.mov")
    expect(videos).to_contain_text("1:07")
    page.goto(url + "?rating_min=4")
    expect(videos).to_have_count(1)
    expect(videos).to_contain_text("a.mov")
    page.goto(url + "?color_label=red")
    expect(page.locator("#openVideos")).to_be_hidden()
    expect(videos).to_have_count(0)
    _select_media(page, "videos")
    expect(page.locator("#noVideos")).to_contain_text("Clear photo-only filters")
    expect(page.locator("#scanVideos")).to_be_hidden()
    expect(page.locator(".vf-total")).to_have_text("0 videos")
    expect(page.locator(".vf-handoff")).to_be_hidden()
    page.locator(".vf-filters-btn").click()
    expect(page.locator(".vf-save-collection")).to_be_hidden()
    page.locator(".vf-clear-rules").click()
    expect(page.get_by_label("Media type")).to_have_value("all")
    expect(videos).to_have_count(2)


def test_video_only_matches_and_multi_flag_filter(live_server, page):
    clips = [{"id": i, "path": f"/photos/park/{i}.mov", "name": f"{i}.mov", "flag": flag,
              "version": "abc", "rating": 0, "keywords": [], "warning": "No preview",
              "captured": "2025-01-01T00:00:00Z"}
             for i, flag in enumerate(("flagged", "none", "rejected"), 1)]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.goto(live_server["url"] + "/browse?date_from=2025-01-01")
    videos = page.locator("#grid > .browse-video-card")
    expect(videos).to_have_count(3)
    expect(page.locator("#grid > .grid-card")).to_have_count(0)
    expect(page.locator("#emptyState")).to_be_hidden()
    expect(page.locator("#welcomeState")).to_be_hidden()
    page.click('.vf-shortcuts [data-value="flagged"]')
    expect(videos).to_have_count(1)
    expect(videos).to_contain_text("1.mov")
    page.click('.vf-shortcuts [data-value="none"]')
    expect(videos).to_have_count(2)
    _select_media(page, "photos")
    expect(page.locator("#emptyState")).to_be_visible()


def test_dates_selection_filters_clips_by_capture_day(live_server, page):
    clips = [{"id": i, "path": f"/photos/park/{i}.mov", "name": f"{i}.mov", "flag": "none",
              "version": "abc", "rating": 0, "keywords": [], "warning": "No preview",
              **({"captured": captured} if captured else {})}
             for i, captured in enumerate(("2024-03-10T08:00:00Z", "2024-04-01T08:00:00Z", None), 1)]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.goto(live_server["url"] + "/browse")
    videos = page.locator("#grid > .browse-video-card")
    expect(videos).to_have_count(3)
    page.locator("#datesNavigation summary").click()
    page.locator("#datesList").click()
    page.locator('#datesRows [data-identity="2024-03-10"]').click()
    expect(page.locator("#grid > .grid-card")).to_have_count(3)
    expect(videos).to_have_count(1)
    expect(videos).to_contain_text("1.mov")
    expect(page.locator("#openVideos")).to_be_hidden()


def test_native_review_navigation_skips_hidden_photos_in_videos_mode(live_server, page):
    clips = [{"id": 1, "path": "/photos/park/1.mov", "name": "1.mov", "flag": "none",
              "version": "abc", "rating": 0, "keywords": [], "warning": "No preview"}]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.add_init_script("localStorage.clear()")
    page.goto(live_server["url"] + "/browse")
    selected = page.locator("#grid > .grid-card.selected")
    expect(page.locator("#grid > .browse-video-card")).to_have_count(1)
    _select_media(page, "videos")
    expect(page.locator("#grid > .grid-card:visible")).to_have_count(0)
    # Review > Next Photo in the desktop app calls the page hook directly.
    page.evaluate("() => Vireo.pageHook('moveBrowseSelection')(1)")
    expect(selected).to_have_count(0)
    assert page.evaluate("() => pageModules.selectionState.selection.anchorIndex") < 0
    _select_media(page, "all")
    page.evaluate("() => Vireo.pageHook('moveBrowseSelection')(1)")
    expect(selected).to_have_count(1)
    expect(selected).to_have_attribute("data-idx", "0")


def test_paging_preserves_clip_order_without_duplicates(live_server, page):
    from services import photo_ingest

    db = live_server["db"]
    folder = live_server["data"]["folders"][0]
    for i in range(150):
        photo_ingest.add_photo(db, folder_id=folder, filename=f"photo{i:03d}.jpg", extension=".jpg",
                               file_size=2000 + i, file_mtime=1.0,
                               timestamp=f"2024-05-01T{i // 60:02d}:{i % 60:02d}:00")
    db.commit()
    clips = [{"id": i, "path": f"/{i}.mov", "name": f"{i}.mov", "flag": "none", "version": "abc",
              "rating": 0, "keywords": [], "warning": "No preview",
              "captured": f"2024-05-01T0{i}:01:30Z"} for i in range(3)]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.add_init_script("""localStorage.clear();
      window.IntersectionObserver = class { observe() {} unobserve() {} disconnect() {} };""")
    page.goto(live_server["url"] + "/browse")
    page.wait_for_function("pageModules.pagination.pagination.ready && !pageModules.pagination.pagination.loading")
    expect(page.locator("#grid > .browse-video-card").first).to_be_visible()
    page.evaluate("""async () => {
      for (let i = 0; i < 5 && !pageModules.pagination.pagination.allLoaded; i++)
        await pageModules.loading.loadPhotos();
    }""")
    expect(page.locator("#grid > .grid-card")).to_have_count(155)
    videos = page.locator("#grid > .browse-video-card")
    expect(videos).to_have_count(3)
    for i, name in enumerate(["photo001.jpg", "photo061.jpg", "photo121.jpg"]):
        assert videos.nth(i).evaluate("el => el.previousElementSibling.dataset.filename") == name
    page.locator("#grid").evaluate("el => el.style.gridTemplateColumns = 'repeat(3, 1fr)'")
    page.locator("#grid > .grid-card").first.click()
    page.keyboard.press("ArrowDown")
    page.keyboard.press("ArrowDown")
    # Clip 0 takes the sixth cell, so the seventh cell holds photo index 5.
    expect(page.locator("#grid > .grid-card.selected")).to_have_attribute("data-idx", "5")


def test_multiword_search_in_clip_library_and_filter(live_server, page):
    from e2e.test_browse_filterbar import _open_browse
    from e2e.test_filter_value_pickers import _add_picker

    name = "Black-crowned Night Heron"
    clips = [{"id": i, "path": f"/{i}.mov", "name": f"{i}.mov", "flag": "none", "version": "abc",
              "rating": 0, "keywords": [], "warning": "No preview",
              "sightings": [{"id": i, "species": species, "seconds": 1}]}
             for i, species in enumerate([name, "Great Blue Heron"], 1)]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    _open_browse(page, live_server)
    expect(page.locator("#grid > .browse-video-card")).to_have_count(2)
    page.keyboard.press("ControlOrMeta+K")
    page.locator("#cmdPaletteInput").fill("Manage videos")
    page.locator(".cmd-palette-result[data-nav-id='videos']").click()
    page.locator("#videoSearch").fill("black heron")
    expect(page.locator("#videoGrid button")).to_have_count(1)
    expect(page.locator("#videoGrid button")).to_contain_text("1.mov")
    page.locator("#videoGrid button").click()
    sighting = page.locator("#sightingSpecies")
    sighting.fill("hawk red")
    page.get_by_role("option", name="Red-tailed Hawk", exact=True).click()
    expect(sighting).to_have_value("Red-tailed Hawk")
    page.locator("#videoClose").click()
    picker = _add_picker(page, "species")
    picker.get_by_role("searchbox").fill("heron black")
    expect(picker.get_by_role("checkbox", name=name)).to_be_visible()
    expect(picker.get_by_role("checkbox", name="Great Blue Heron")).to_have_count(0)


def test_species_picker_and_missing_species_use_confirmed_sightings(live_server, page):
    from e2e.test_browse_filterbar import _open_browse
    from e2e.test_filter_value_pickers import _add_picker

    clips = [{"id": i, "path": f"/{i}.mov", "name": f"{i}.mov", "flag": "none", "version": "abc",
              "rating": 0, "keywords": ["Osprey"], "warning": "No preview", "sightings": []}
             for i in (1, 2)]
    clips[0]["sightings"] = [{"id": i, "species": "Osprey", "seconds": i} for i in (1, 2)]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    _open_browse(page, live_server)
    videos = page.locator("#grid > .browse-video-card")
    expect(videos).to_have_count(2)
    picker = _add_picker(page, "species")
    expect(picker.get_by_role("checkbox", name="Red-tailed Hawk", exact=True)).to_be_visible()
    picker.get_by_role("searchbox").fill("ospr")
    picker.get_by_role("checkbox", name="Osprey", exact=True).check()
    expect(videos).to_have_count(1)
    expect(videos).to_contain_text("1.mov")
    expect(videos.locator(".grid-card-name", has_text="Osprey")).to_have_count(1)
    expect(page.locator("#grid > .grid-card")).to_have_count(0)
    page.locator('[data-action="op"]').select_option("not_in")
    expect(videos).to_contain_text("2.mov")
    page.locator('[data-action="op"]').select_option("contains")
    page.locator('.vf-rule-tree [data-suggest="1"]').fill("SPR")
    suggestion = page.locator('.vf-value-option[data-suggest-value="Osprey"]')
    expect(suggestion.locator("em")).to_have_text("1")
    suggestion.click()
    expect(videos).to_contain_text("1.mov")
    page.evaluate("VireoFilter.loadExpression([{field:'has_species', op:'is', value:0}])")
    expect(videos).to_contain_text("2.mov")


def test_species_suggestion_merges_photo_counts_beyond_limit(live_server, page):
    from urllib.parse import parse_qs, urlparse

    from e2e.test_browse_filterbar import _open_browse
    from e2e.test_filter_value_pickers import _add_picker

    clips = [{"id": i, "path": f"/{i}.mov", "name": f"{i}.mov", "flag": "none", "version": "abc",
              "rating": 0, "keywords": [], "warning": "No preview",
              "sightings": [{"id": i, "species": "Osprey", "seconds": 1}]} for i in (1, 2)]
    photo_values = [{"value": f"Bird {i}", "count": 10} for i in range(8)]
    photo_values.append({"value": "Osprey", "count": 9})
    limits = []

    def facets(route):
        query = parse_qs(urlparse(route.request.url).query)
        if query.get("field") != ["species"]:
            route.continue_()
            return
        limit = int(query["limit"][0])
        limits.append(limit)
        route.fulfill(json={"values": photo_values[:limit]})

    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.route("**/api/filters/values*", facets)
    _open_browse(page, live_server)
    expect(page.locator("#grid > .browse-video-card")).to_have_count(2)
    _add_picker(page, "species")
    page.locator('[data-action="op"]').select_option("contains")
    page.locator('.vf-rule-tree [data-suggest="1"]').fill("r")
    options = page.locator(".vf-value-option")
    expect(options).to_have_count(8)
    # Osprey's 9 photos sit just outside the photo top eight; with its
    # two clips it leads the combined list at 11.
    expect(options.first).to_have_attribute("data-suggest-value", "Osprey")
    expect(options.first.locator("em")).to_have_text("11")
    assert 500 in limits


def test_open_species_picker_updates_when_clips_load_late(live_server, page):
    from e2e.test_browse_filterbar import _open_browse
    from e2e.test_filter_value_pickers import _add_picker

    clips = [{"id": 1, "path": "/1.mov", "name": "1.mov", "flag": "none", "version": "abc",
              "rating": 0, "keywords": [], "warning": "No preview",
              "sightings": [{"id": 1, "species": "Osprey", "seconds": 1}]}]
    held = []
    page.route("**/api/videos", lambda route: held.append(route))
    _open_browse(page, live_server)
    picker = _add_picker(page, "species")
    expect(picker.get_by_role("checkbox", name="Red-tailed Hawk", exact=True)).to_be_visible()
    expect(picker.get_by_role("checkbox", name="Osprey", exact=True)).to_have_count(0)
    assert held, "Browse should have requested /api/videos at startup"
    held[0].fulfill(json={"clips": clips})
    expect(page.locator("#grid > .browse-video-card")).to_have_count(1)
    expect(picker.get_by_role("checkbox", name="Osprey", exact=True)).to_be_visible()


def test_video_species_options_follow_media_mode_and_folder(live_server, page):
    from e2e.test_filter_value_pickers import _add_picker

    clips = [{"id": i, "path": f"/photos/{folder}/{i}.mov", "name": f"{i}.mov", "flag": "none",
              "version": "abc", "rating": 0, "keywords": [], "warning": "No preview",
              "sightings": [{"id": i, "species": name, "seconds": 1}]}
             for i, folder, name in [(1, "park", "Osprey"), (2, "yard", "Barn Owl")]]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.goto(live_server["url"] + "/browse?folder_id=" + str(live_server["data"]["folders"][0]))
    expect(page.locator("#grid > .browse-video-card")).to_have_count(1)
    _select_media(page, "videos")
    picker = _add_picker(page, "species")
    expect(picker.get_by_role("checkbox", name="Osprey", exact=True)).to_be_visible()
    expect(picker.get_by_role("checkbox", name="Barn Owl", exact=True)).to_have_count(0)
    expect(picker.get_by_role("checkbox", name="Red-tailed Hawk", exact=True)).to_have_count(0)
    page.get_by_label("Media type").select_option("photos")
    expect(picker.get_by_role("checkbox", name="Red-tailed Hawk", exact=True)).to_be_visible()
    expect(picker.get_by_role("checkbox", name="Osprey", exact=True)).to_have_count(0)
