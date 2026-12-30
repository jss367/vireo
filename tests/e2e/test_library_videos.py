"""Clips stand among the photos of a Library view and play on a click."""

import re
import shutil
import subprocess
from types import SimpleNamespace

import pytest
from playwright.sync_api import expect
from repositories.videos import index_clip
from services import photo_ingest

from e2e.stack_seed import seed_browse_stack

TILES = ".lv-card, .lv-video, #viewResults > h3"


def _index(db, *clips):
    with db.transaction():
        for path, captured, review in clips:
            index_clip(db, path, "v" + path.rsplit("/", 1)[1], SimpleNamespace(st_size=10, st_mtime_ns=1),
                       {"captured": captured, "duration": 67, "warning": "Damaged"},
                       {"rating": 0, "flag": "none", "keywords": [], **review})


@pytest.fixture
def clips(live_server):
    _index(
        live_server["db"],
        ("/photos/park/dawn.mov", "2024-03-10T08:01:30-08:00", {"rating": 5}),
        ("/photos/yard/night.mov", "2024-07-01T22:00:00Z", {"flag": "flagged"}),
        ("/photos/yard/unknown.mov", None, {}),
    )


def _open(page, live_server, query=""):
    page.goto(live_server["url"] + "/library" + query)
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
    expect(page.locator(".lv-card").first).to_be_visible()


def _hold_media(page):
    """Leave a clip's file unread. The clips have none, and two errors about that would race for the status."""
    page.route(re.compile(r"/api/videos/\d+/(stream|proxy|analysis)"), lambda route: None)


def _names(page):
    return page.locator(TILES).evaluate_all(
        "all => all.map(item => (item.querySelector('strong') || item).textContent)")


def _choose(page, control, value):
    page.locator(control).select_option(value)
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")


def test_clips_stand_where_each_order_puts_them(live_server, page, clips):
    _open(page, live_server)
    assert _names(page) == ["night.mov", "robin2.jpg", "robin1.jpg", "hawk3.jpg", "dawn.mov",
                            "hawk2.jpg", "hawk1.jpg", "unknown.mov"]
    expect(page.locator("#coverage")).to_contain_text("5 photos · 5 available · 0 offline · 3 videos ·")
    dawn = page.locator(".lv-video", has_text="dawn.mov")
    expect(dawn).to_contain_text("▶ 1:07")
    expect(dawn).to_contain_text("Preview unavailable")
    expect(dawn.get_by_role("img", name="5 stars")).to_be_visible()
    expect(page.locator(".lv-video", has_text="night.mov")).to_contain_text("Picked")

    _choose(page, "#viewSort", "name")
    assert _names(page) == ["dawn.mov", "hawk1.jpg", "hawk2.jpg", "hawk3.jpg", "night.mov",
                            "robin1.jpg", "robin2.jpg", "unknown.mov"]
    _choose(page, "#viewSort", "rating")
    assert _names(page)[:3] == ["dawn.mov", "hawk1.jpg", "hawk2.jpg"]
    # A clip has no sharpness, so the line above the grid says where clips went.
    _choose(page, "#viewSort", "sharpness")
    assert _names(page)[5:] == ["dawn.mov", "night.mov", "unknown.mov"]
    expect(page.locator("#coverage")).to_contain_text("3 videos after the last photo")


def test_a_clip_keeps_its_place_within_a_burst(live_server, page):
    db, folder = live_server["db"], live_server["data"]["folders"][0]
    with db.transaction():
        for name, fraction in (("b.jpg", ".100000"), ("a.jpg", ".500000")):
            photo_ingest.add_photo(db, folder_id=folder, filename=name, extension=".jpg", file_size=1,
                                   file_mtime=1, timestamp="2025-05-01T08:00:00" + fraction)
    _index(db, ("/photos/park/z.mov", "2025-05-01T08:00:00Z", {}))
    _open(page, live_server)
    assert _names(page)[:3] == ["a.jpg", "b.jpg", "z.mov"]
    _choose(page, "#viewSort", "date")
    assert _names(page)[-3:] == ["z.mov", "b.jpg", "a.jpg"]


def test_a_clip_is_placed_by_the_photo_that_leads_a_stack(live_server, page):
    db = live_server["db"]
    hawks = {row["filename"]: row["id"] for row in db.conn.execute("SELECT id, filename FROM photos")}
    seed_browse_stack(db, [hawks["hawk1.jpg"], hawks["hawk3.jpg"]], "2024-03-12T08:00:00")
    with db.transaction():
        db.conn.execute("UPDATE photos SET quality_score=1 WHERE id=?", (hawks["hawk3.jpg"],))
    _index(db, ("/photos/park/hawk2b.mov", "2024-03-12T08:00:00.500000Z", {}))
    _open(page, live_server)
    page.locator("#viewStacks").check()
    _choose(page, "#viewSort", "name")
    # hawk1.jpg decides where the stack stands. The card shows hawk3.jpg.
    assert _names(page)[:3] == ["hawk3.jpg", "hawk2.jpg", "hawk2b.mov"]
    _choose(page, "#viewSort", "date")
    assert _names(page)[:3] == ["hawk2.jpg", "hawk3.jpg", "hawk2b.mov"]


def test_grouping_by_day_gives_a_clip_its_own_day(live_server, page, clips):
    _open(page, live_server)
    _choose(page, "#viewSort", "date")
    _choose(page, "#viewGroup", "day")
    assert _names(page) == ["2024-03-10", "hawk1.jpg", "hawk2.jpg", "dawn.mov", "hawk3.jpg",
                            "2024-06-15", "robin1.jpg", "robin2.jpg", "2024-07-01", "night.mov",
                            "Unknown date", "unknown.mov"]
    _choose(page, "#viewGroup", "folder")
    assert _names(page) == ["Videos", "dawn.mov", "night.mov", "unknown.mov",
                            "/photos/park", "hawk1.jpg", "hawk2.jpg", "hawk3.jpg",
                            "/photos/yard", "robin1.jpg", "robin2.jpg"]


def test_a_filter_keeps_matching_clips_or_says_what_hides_them(live_server, page, clips):
    folder = live_server["data"]["folders"][0]
    _open(page, live_server, f"?folder_id={folder}")
    assert _names(page) == ["hawk1.jpg", "hawk2.jpg", "dawn.mov", "hawk3.jpg"]
    expect(page.locator("#coverage")).to_contain_text("1 video ·")

    page.locator("#findPhotos").fill("night")
    page.locator("#findPhotos").press("Enter")
    expect(page.locator(".lv-card")).to_have_count(0)
    expect(page.locator(".lv-video")).to_have_count(0)
    expect(page.locator("#viewResults")).to_contain_text("No matching photos")
    page.get_by_role("button", name="Show all photos").click()
    expect(page.locator(".lv-video")).to_have_count(3)

    page.goto(live_server["url"] + "/library?color_label=red")
    hidden = page.get_by_role("button", name="3 videos hidden by the Color label filter")
    expect(hidden).to_be_visible()
    expect(page.locator(".lv-video")).to_have_count(0)
    hidden.click()
    expect(page.locator("#videoLibrary")).to_be_visible()


def test_a_view_with_only_a_clip_shows_it(live_server, page, clips):
    page.goto(live_server["url"] + "/library?date_from=2024-07-01&date_to=2024-07-01")
    expect(page.locator(".lv-video")).to_have_count(1)
    expect(page.locator(".lv-card")).to_have_count(0)
    expect(page.locator("#viewResults")).not_to_contain_text("No matching photos")
    expect(page.locator("#coverage")).to_contain_text("0 photos")


def test_arrows_reach_clips_and_selection_stays_with_photos(live_server, page, clips):
    _open(page, live_server)
    page.locator(".lv-card > input").first.check()
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_contain_text("5")
    page.keyboard.press("Escape")

    page.locator(".lv-card", has_text="hawk3.jpg").locator("button").first.focus()
    page.keyboard.press("ArrowRight")
    clip = page.locator(".lv-video", has_text="dawn.mov").locator("button")
    expect(clip).to_be_focused()
    # Photo keys have no target here.
    page.keyboard.press("5")
    page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-card", has_text="hawk2.jpg").locator("button").first).to_be_focused()
    page.keyboard.press("Shift+ArrowLeft")
    expect(page.locator(".lv-card:has(input:checked) strong")).to_have_text(["hawk3.jpg", "hawk2.jpg"])


def test_the_first_arrow_key_reaches_a_clip(live_server, page, clips):
    _open(page, live_server)
    page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-video", has_text="night.mov").locator("button")).to_be_focused()
    page.goto(live_server["url"] + "/library?date_from=2024-07-01&date_to=2024-07-01")
    expect(page.locator(".lv-video")).to_have_count(1)
    page.keyboard.press("ArrowRight")
    expect(page.locator(".lv-video button")).to_be_focused()


def test_a_clip_without_a_preview_keeps_its_shape(live_server, page, clips):
    _open(page, live_server)
    preview = page.locator(".lv-video .lv-thumbnail").first.bounding_box()
    assert preview["height"] == pytest.approx(preview["width"] / 1.4, abs=1)


def test_a_reviewed_clip_stays_in_sight_without_photos(live_server, page):
    _index(live_server["db"], *(
        (f"/photos/park/clip-{i:02}.mov", f"2025-06-01T00:{i:02}:00Z", {}) for i in range(60)))
    _hold_media(page)
    page.route("**/review?*", lambda route: route.fulfill(json={"rating": 4, "flag": "none", "keywords": []}))
    page.goto(live_server["url"] + "/library?date_from=2025-06-01&date_to=2025-06-01")
    expect(page.locator(".lv-video")).to_have_count(60)
    clip = page.locator(".lv-video", has_text="clip-05.mov")
    clip.scroll_into_view_if_needed()
    clip.locator("button").click()
    page.locator("#videoReview button").click()
    expect(page.locator("#videoStatus")).to_contain_text("Saved to")
    with page.expect_response("**/api/library/resolve"):
        page.locator("#videoClose").click()
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")
    expect(clip.locator("button")).to_be_focused()
    expect(clip).to_be_in_viewport()


def test_a_scan_that_outlasts_the_dialog_still_updates_the_grid(live_server, page):
    job = {"status": "running"}
    page.route("**/api/videos/scan", lambda route: route.fulfill(json={"job_id": "scan-1"}))
    page.route("**/api/jobs/scan-1", lambda route: route.fulfill(json=job))
    _open(page, live_server)
    page.locator(".lv-card > input").first.check()
    page.locator("#coverage").evaluate("() => document.getElementById('openVideos').click()")
    page.locator("#videoSource").fill("/photos/park")
    with page.expect_response("**/api/jobs/scan-1"):
        page.locator("#videoScan button").click()
    page.locator("#videoClose").click()
    page.locator(".lv-card > button").nth(1).focus()
    _index(live_server["db"], ("/photos/park/dawn.mov", "2024-03-10T08:01:30-08:00", {}))
    job.update(status="completed", result={"indexed": 1, "errors": [], "warnings": []})
    expect(page.locator(".lv-video strong")).to_have_text(["dawn.mov"])
    expect(page.locator(".lv-card > button").nth(1)).to_be_focused()
    expect(page.locator(".lv-card > input").first).to_be_checked()


def test_a_late_list_error_leaves_the_next_clip_alone(live_server, page, clips):
    held = []
    _hold_media(page)
    page.route("**/api/videos", lambda route: held.append(route))
    _open(page, live_server)
    page.locator(".lv-video button").nth(1).click()
    page.locator("#videoBack").click()
    expect(page.locator("#videoStatus")).to_have_text("Loading videos…")
    page.locator("#videoClose").click()
    page.locator(".lv-video button").first.click()
    expect(page.locator("#videoHeading")).to_have_text("night.mov")
    expect(page.locator("#videoStatus")).to_have_text("Damaged")
    with page.expect_event("requestfailed", lambda request: request.url.endswith("/api/videos")):
        held[0].abort()
    page.evaluate("new Promise(done => setTimeout(done, 100))")
    expect(page.locator("#videoStatus")).to_have_text("Damaged")


def test_clips_wait_for_the_photos_around_them(live_server, page):
    db, data = live_server["db"], live_server["data"]
    with db.transaction():
        for i in range(162):
            photo_ingest.add_photo(
                db, folder_id=data["folders"][0], filename=f"scroll-{i:03}.jpg", extension=".jpg", file_size=1,
                file_mtime=1, timestamp=f"2025-05-01T{i // 60:02}:{i % 60:02}:00")
    _index(db, ("/photos/park/first.mov", "2025-06-01T00:00:00Z", {}),
           ("/photos/park/middle.mov", "2025-05-01T00:30:30Z", {}),
           ("/photos/park/last.mov", "2020-01-01T00:00:00Z", {}))
    _open(page, live_server)
    videos = page.locator(".lv-video strong")
    expect(page.locator(".lv-card")).to_have_count(80)
    expect(videos).to_have_text(["first.mov"])
    expect(page.locator("#coverage")).to_contain_text("3 videos")
    page.locator(".lv-video button").focus()
    for _ in range(6):
        page.locator("#library main").evaluate("el => el.scrollTo(0, el.scrollHeight)")
        page.wait_for_timeout(100)
    expect(page.locator(".lv-card")).to_have_count(167)
    expect(videos).to_have_text(["first.mov", "middle.mov", "last.mov"])
    # Appending photos moves the clips but leaves the focus where it was.
    expect(page.locator(".lv-video", has_text="first.mov").locator("button")).to_be_focused()
    names = _names(page)
    at = names.index("middle.mov")
    assert names[at - 1:at + 2] == ["scroll-031.jpg", "middle.mov", "scroll-030.jpg"]


def test_play_rate_and_return_to_the_clip(live_server, page, tmp_path):
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("FFmpeg tools required")
    for name, minute in (("one.mp4", "00"), ("two.mp4", "01")):
        subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=320x180:r=24:d=3",
                        "-c:v", "libx264", "-threads", "2", "-metadata", f"creation_time=2024-03-10T08:{minute}:30Z",
                        str(tmp_path / name)], check=True)
    _open(page, live_server, "?panel=videos")
    page.locator("#videoSource").fill(str(tmp_path))
    page.locator("#videoScan button").click()
    expect(page.locator("#videoGrid button")).to_have_count(2, timeout=12000)
    page.locator("#videoClose").click()
    # The grid picks up the scan when the dialog closes.
    videos = page.locator(".lv-video")
    expect(videos.locator("strong")).to_have_text(["two.mp4", "one.mp4"])
    expect(videos.first).to_contain_text("▶ 0:03")
    expect(videos.first.locator("img")).to_have_js_property("naturalWidth", 384)

    page.locator(".lv-card > input").first.check()
    page.reload()
    videos.first.locator("button").click()
    expect(page.locator("#videoHeading")).to_have_text("two.mp4")
    page.wait_for_function("document.querySelector('#videoPlayer').readyState >= 1")
    page.locator("#videoRating").select_option("4")
    page.locator("#videoReview button").click()
    expect(page.locator("#videoStatus")).to_contain_text("Saved to two.mp4.xmp")
    page.locator("#videoNext").click()
    expect(page.locator("#videoHeading")).to_have_text("one.mp4")
    # The full list was never read, so going back to it reads it now.
    page.locator("#videoBack").click()
    expect(page.locator("#videoGrid button")).to_have_count(2)
    expect(page.locator("#videoGrid button", has_text="two.mp4")).to_contain_text("★★★★")
    page.locator("#videoClose").click()
    expect(videos.first.get_by_role("img", name="4 stars")).to_be_visible()
    expect(videos.first.locator("button")).to_be_focused()
    expect(page.locator(".lv-card > input").first).to_be_checked()
