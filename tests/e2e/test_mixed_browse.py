"""Browse shares the grid with clips while keeping photo actions photo-only."""

import shutil
import subprocess

import pytest
from playwright.sync_api import expect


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
    page.locator("#openVideos").click()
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
    select = page.locator("#browseMediaType")
    select.select_option("videos")
    expect(photos).to_have_count(0)
    expect(page.locator("#batchBar")).to_be_hidden()
    expect(videos).to_be_visible()
    page.locator("#grid").focus()
    page.keyboard.press("Control+a")
    expect(page.locator("#batchBar")).to_be_hidden()
    select.select_option("photos")
    expect(photos).to_have_count(5)
    expect(videos).to_have_count(0)
    select.select_option("all")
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
    expect(page.locator("#browseVideoCount")).to_have_text("Photo-only filter")
    expect(videos).to_have_count(0)
    page.locator("#browseMediaType").select_option("videos")
    expect(page.locator("#noVideos")).to_be_visible()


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
    page.locator("#browseMediaType").select_option("photos")
    expect(page.locator("#emptyState")).to_be_visible()


def test_native_review_navigation_skips_hidden_photos_in_videos_mode(live_server, page):
    clips = [{"id": 1, "path": "/photos/park/1.mov", "name": "1.mov", "flag": "none",
              "version": "abc", "rating": 0, "keywords": [], "warning": "No preview"}]
    page.route("**/api/videos", lambda route: route.fulfill(json={"clips": clips}))
    page.add_init_script("localStorage.clear()")
    page.goto(live_server["url"] + "/browse")
    selected = page.locator("#grid > .grid-card.selected")
    expect(page.locator("#grid > .browse-video-card")).to_have_count(1)
    page.locator("#browseMediaType").select_option("videos")
    expect(page.locator("#grid > .grid-card:visible")).to_have_count(0)
    # Review > Next Photo in the desktop app calls the page hook directly.
    page.evaluate("() => Vireo.pageHook('moveBrowseSelection')(1)")
    expect(selected).to_have_count(0)
    assert page.evaluate("() => pageModules.selectionState.selection.anchorIndex") < 0
    page.locator("#browseMediaType").select_option("all")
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
    expect(page.locator("#browseVideoCount")).to_have_text("3 videos")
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
