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
    page.goto(live_server["url"] + "/browse")
    page.locator("#openVideos").click()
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
