"""Exercise the complete Browse workflow with a real short camera clip."""

import shutil
import subprocess

import pytest
from playwright.sync_api import expect


def test_scan_seek_review_and_save(page, live_server, tmp_path):
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("FFmpeg tools required")
    clips = tmp_path / "clips"
    clips.mkdir()
    frames = tmp_path / "frames"
    frames.mkdir()
    clip = clips / "bird.mp4"
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=320x180:r=24:d=3",
                    "-c:v", "libx264", "-threads", "2", str(clip)], check=True)
    page.goto(live_server["url"] + "/browse?panel=videos")
    page.locator("#videoSource").fill(str(clips))
    page.locator("#videoScan button").click()
    page.locator("#videoGrid button").click(timeout=12000)
    page.wait_for_function("document.querySelector('#videoPlayer').readyState >= 1", timeout=8000)
    page.locator("#videoPlayer").evaluate("el => { el.currentTime = 1.5; }")
    page.locator("#videoFlag").select_option("flagged")
    page.locator("#videoRating").select_option("5")
    page.locator("#videoReview button").click()
    expect(page.locator("#videoStatus")).to_contain_text("Saved to bird.mp4.xmp")
    page.locator("#videoCapture").click()
    page.locator("#frameFolder").fill(str(frames))
    page.locator("#frameSubmit").click()
    expect(page.locator("#videoStatus a")).to_have_text("Open saved photo", timeout=15000)
    page.locator("#videoBack").click()
    expect(page.locator("#videoGrid button")).to_contain_text("★★★★★")
    page.locator("#videoClose").click()
    expect(page.locator("#videoLibrary")).not_to_be_visible()


def test_linked_moment_survives_fallback_to_playback_copy(page, live_server, tmp_path):
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("FFmpeg tools required")
    clip = tmp_path / "wildlife.mp4"
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=320x180:r=24:d=3",
                    "-c:v", "libx264", "-threads", "2", str(clip)], check=True)
    root = live_server["url"]
    page.goto(root + "/browse?panel=videos")
    page.locator("#videoSource").fill(str(tmp_path))
    page.locator("#videoScan button").click()
    expect(page.locator("#videoGrid button")).to_have_count(1, timeout=12000)
    indexed = page.request.get(root + "/api/videos").json()["clips"][0]

    body = clip.read_bytes()

    def serve_copy(route):
        # Stand in for a cached proxy, honoring Range so the browser can seek.
        header = route.request.headers.get("range", "")
        start, _, end = header.removeprefix("bytes=").partition("-")
        if not header:
            route.fulfill(status=200, body=body, headers={
                "Content-Type": "video/mp4", "Accept-Ranges": "bytes"})
            return
        first = int(start or 0)
        last = int(end) if end else len(body) - 1
        route.fulfill(status=206, body=body[first:last + 1], headers={
            "Content-Type": "video/mp4", "Accept-Ranges": "bytes",
            "Content-Range": f"bytes {first}-{last}/{len(body)}"})

    page.route("**/api/videos/*/stream?*", lambda route: route.abort())
    page.route("**/api/videos/*/proxy?*", serve_copy)
    page.goto(root + "/browse?video_id=" + str(indexed["id"])
              + "&version=" + indexed["version"] + "&seconds=1.5")
    expect(page.locator("#videoHeading")).to_have_text("wildlife.mp4")
    page.wait_for_function("document.querySelector('#videoPlayer').src.includes('/proxy?')")
    page.wait_for_function("document.querySelector('#videoPlayer').readyState >= 1")
    page.wait_for_function("Math.abs(document.querySelector('#videoPlayer').currentTime - 1.5) < 0.05")


def test_confirm_find_revisit_and_remove_video_sighting(page, live_server, tmp_path):
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("FFmpeg tools required")
    clip = tmp_path / "wildlife.mp4"
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=320x180:r=24:d=3",
                    "-c:v", "libx264", "-threads", "2", str(clip)], check=True)
    root = live_server["url"]
    page.route("**/api/videos/*/analysis?*", lambda route: route.fulfill(json={
        "samples": 3, "model": "test", "picks": [1.5],
        "moments": [{"seconds": 1.5, "subjects": [{"species": "Osprey"}]}],
    }))
    page.goto(root + "/browse?panel=videos")
    page.locator("#videoSource").fill(str(tmp_path))
    page.locator("#videoScan button").click()
    page.locator("#videoGrid button").click(timeout=12000)
    page.wait_for_function("document.querySelector('#videoPlayer').readyState >= 1")
    page.locator("#videoMoments button").click()
    expect(page.locator("#sightingSpecies")).to_have_value("Osprey")
    expect(page.locator("#sightingList button")).to_have_count(0)
    page.get_by_role("button", name="Confirm sighting").click()
    expect(page.locator("#sightingList")).to_contain_text("1.50s · Osprey")
    expect(page.locator("#grid > .browse-video-card")).to_contain_text("Osprey")
    page.locator("#videoBack").click()
    page.locator("#videoSearch").fill("Osprey")
    expect(page.locator("#videoGrid button")).to_have_count(1)

    page.goto(root + "/life-list?classic=1")
    expect(page.locator("#meta")).to_contain_text("confirmed identification")
    page.locator("#speciesSearch").fill("Osprey")
    # The debounced search replaces the cards, closing any open encounters.
    expect(page.locator("#meta")).to_contain_text("1 shown")
    card = page.locator('.species-card[data-species="Osprey"]')
    expect(card).to_contain_text("1 video encounter")
    card.locator("summary").click()
    card.locator("details a").click()
    expect(page.locator("#videoHeading")).to_have_text("wildlife.mp4")
    page.wait_for_function("Math.abs(document.querySelector('#videoPlayer').currentTime - 1.5) < 0.05")
    page.locator("#sightingList").get_by_role("button", name="Remove").click()
    expect(page.locator("#videoStatus")).to_have_text("Sighting removed.")
    expect(page.locator("#grid > .browse-video-card")).not_to_contain_text("Osprey")
    page.goto(root + "/life-list?classic=1")
    expect(page.locator("#meta")).to_contain_text("confirmed identification")
    expect(card).to_have_count(0)
