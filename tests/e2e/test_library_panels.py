"""Manage videos and the review of pending changes, opened in the Library."""

import re
import shutil
import subprocess

import pytest
from playwright.sync_api import expect

from e2e.test_standing_notices import open_notices


def _library(page, live_server, query=""):
    page.goto(live_server["url"] + "/library" + query)
    expect(page.locator("#actionMenu")).to_have_js_property("inert", False)
    expect(page.locator(".lv-card")).to_have_count(5)


def _palette(page, name, item):
    page.keyboard.press("ControlOrMeta+K")
    page.locator("#cmdPaletteInput").fill(name)
    page.locator(f".cmd-palette-result[data-nav-id='{item}']").click()


@pytest.fixture
def clip(page, live_server, tmp_path):
    """One indexed three-second clip."""
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("FFmpeg tools required")
    path = tmp_path / "wildlife.mp4"
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=320x180:r=24:d=3",
                    "-c:v", "libx264", "-threads", "2", str(path)], check=True)
    _library(page, live_server, "?panel=videos")
    page.locator("#videoSource").fill(str(tmp_path))
    page.locator("#videoScan button").click()
    expect(page.locator("#videoGrid button")).to_have_count(1, timeout=12000)
    return page.request.get(live_server["url"] + "/api/videos").json()["clips"][0]


@pytest.mark.parametrize("panel,item,name,overlay", [
    ("videos", "videos", "Manage videos", "#videoLibrary"),
    ("sync", "sync", "Review pending changes", "#syncPreviewOverlay"),
])
def test_tasks_open_over_the_current_view(live_server, page, panel, item, name, overlay):
    # From another page the command goes to the Library and opens the panel.
    page.goto(live_server["url"] + "/settings")
    _palette(page, name, item)
    expect(page).to_have_url(re.compile("/library"))
    expect(page.locator(overlay)).to_be_visible()
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page).to_have_url(live_server["url"] + "/library")
    page.keyboard.press("Escape")
    expect(page.locator(overlay)).to_be_hidden()

    # In the Library it opens in place, and the checked photo stays checked.
    page.locator(".lv-card > input").first.check()
    page.evaluate("window.samePage = true")
    _palette(page, name, item)
    expect(page.locator(overlay)).to_be_visible()
    writes = []
    page.on("request", lambda req: writes.append(req.url) if "/api/batch/" in req.url else None)
    page.locator("body").press("5")
    page.keyboard.press("Escape")
    expect(page.locator(overlay)).to_be_hidden()
    expect(page.locator(".lv-card > input").first).to_be_checked()
    assert page.evaluate("window.samePage") is True
    assert not writes


def test_tools_menu_opens_videos_with_the_folder_in_view(live_server, page):
    folder = page.request.get(live_server["url"] + "/api/folders").json()[0]
    page.goto(live_server["url"] + f"/library?folder_id={folder['id']}")
    expect(page.locator("#actionMenu")).to_have_js_property("inert", False)
    page.locator("#libraryMaintenance > summary").click()
    page.locator("#openVideos").click()
    expect(page.locator("#videoLibrary")).to_be_visible()
    expect(page.locator("#videoSource")).to_have_value(folder["path"])
    # A reload shows the view again without the dialog.
    page.reload()
    expect(page.locator(".lv-card").first).to_be_visible()
    expect(page.locator("#videoLibrary")).to_be_hidden()


def test_linked_moment_opens_in_the_library(live_server, page, clip):
    page.goto(live_server["url"] + f"/library?video_id={clip['id']}&version={clip['version']}&seconds=1.5")
    expect(page.locator("#videoHeading")).to_have_text("wildlife.mp4")
    page.wait_for_function("Math.abs(document.querySelector('#videoPlayer').currentTime - 1.5) < 0.05")
    page.locator("#sightingSpecies").fill("Osprey")
    page.get_by_role("button", name="Confirm sighting").click()
    expect(page.locator("#sightingList")).to_contain_text("1.50s · Osprey")
    page.locator("#videoClose").click()
    expect(page.locator(".lv-card")).to_have_count(5)

    page.goto(live_server["url"] + "/life-list?classic=1")
    card = page.locator('.species-card[data-species="Osprey"]')
    card.locator("summary").click()
    card.locator("details a").click()
    expect(page).to_have_url(re.compile("/library"))
    expect(page.locator("#videoHeading")).to_have_text("wildlife.mp4")


def test_a_video_module_that_fails_to_load_says_so(live_server, context):
    page = context.new_page()
    page.route("**/static/videos/dialog.js", lambda route: route.abort())
    page.goto(live_server["url"] + "/library?panel=videos")
    expect(page.locator("#viewError")).to_contain_text("Video controls couldn’t load")
    expect(page.locator(".lv-card")).to_have_count(5)


def test_edits_show_as_pending_changes(live_server, page):
    _library(page, live_server)
    page.locator(".lv-card > input").first.check()
    page.keyboard.press("5")
    text = page.locator("#syncBannerText")
    expect(text).to_contain_text("1 change across 1 photo")
    open_notices(page)
    page.locator("#syncBannerReviewButton").click()
    expect(page.locator("#syncPreviewContent img[data-photo-id]")).to_have_count(1)
    page.locator("#syncPreviewContent img[data-photo-id]").click()
    expect(page.locator("#lightboxOverlay")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator("#syncPreviewOverlay")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator("#syncPreviewOverlay")).to_be_hidden()
    page.locator(".lv-card > input").nth(1).check()
    page.keyboard.press("4")
    expect(text).to_contain_text("across 2 photos")
