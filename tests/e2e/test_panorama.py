"""Browse selection through a real background stitch and saved image."""

import cv2
import numpy as np
import pytest
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders


@pytest.mark.parametrize("grid", ["browse", "library"])
def test_panorama_selection_folder_picker_and_real_stitch(live_server, page, tmp_path, grid):
    db = live_server["db"]
    folder = tmp_path / "Panorama photos"
    folder.mkdir()
    fid = workspace_folders.add_folder(db, str(folder))
    rng = np.random.default_rng(42)
    scene = cv2.GaussianBlur(rng.integers(0, 256, (300, 900, 3), dtype=np.uint8), (5, 5), 0)
    ids = []
    for i, pixels in enumerate((scene[:, :600], scene[:, 300:])):
        path = folder / f"landscape{i}.png"
        Image.fromarray(pixels).save(path)
        ids.append(
            photo_ingest.add_photo(
                db, folder_id=fid,
                filename=path.name,
                extension=".png",
                file_size=path.stat().st_size,
                file_mtime=path.stat().st_mtime,
                width=600,
                height=300,
                timestamp="2026-09-19T10:00:00",
            )
        )

    page.goto(f"{live_server['url']}/{grid}")
    if grid == "library":
        for pid in ids:
            page.locator(f'.lv-card[data-photo="{pid}"] input').first.check()
        page.locator("#actionMenu").click()
    else:
        cards = [page.locator(f'.grid-card[data-id="{pid}"]') for pid in ids]
        cards[0].click(button="right")
        item = page.locator(".vireo-ctx-menu").get_by_text("Create panorama…", exact=True)
        expect(item).to_have_count(0)
        page.keyboard.press("Escape")
        page.evaluate("pageModules.selection.clearSelection()")
        for card in cards:
            card.click(modifiers=["Meta"])
        page.locator("#batchMoreBtn").click()
        page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Composite images", exact=True).click()
    page.locator(".vireo-ctx-menu").get_by_text("Create panorama…", exact=True).click()
    expect(page.locator("#panoramaSelection")).to_have_text("2 photos selected")

    destination = page.locator("#panoramaDestination")
    destination.fill(str(folder))
    page.locator("#panoramaBrowse").click()
    expect(page.locator("#folderBrowserTitle")).to_have_text("Choose Output Folder")
    expect(page.locator("#folderBrowserPath")).to_have_text(str(folder))
    page.locator("#folderBrowserSelectBtn").click()
    expect(destination).to_have_value(str(folder))
    if grid == "browse":
        expect(page.locator("#exportDest")).to_have_value("")

    page.locator("#panoramaFormat").select_option("png")
    expect(page.locator("#panoramaInputSize option")).to_have_count(3)
    page.locator("#panoramaInputSize").select_option("0")
    expect(page.locator("#panoramaProjection")).to_have_value("spherical")
    page.locator("#panoramaProjection").select_option("cylindrical")
    page.locator("#panoramaReveal").uncheck()
    with page.expect_request("**/api/jobs/panorama") as launched:
        page.locator("#panoramaSubmit").click()
    assert launched.value.post_data_json["photo_ids"] == ids
    assert launched.value.post_data_json["projection"] == "cylindrical"
    assert launched.value.post_data_json["input_size"] == 0
    assert "align" not in launched.value.post_data_json
    expect(page.locator("#panoramaStatus")).to_contain_text("Saved", timeout=30000)
    output = next(folder.glob("*_panorama.png"))
    with Image.open(output) as img:
        assert img.width > 800
    expect(page.locator("#panoramaStatus")).to_contain_text(str(output))
    expect(page.locator("#panoramaSubmit")).to_be_enabled()


def test_panorama_api_failure_keeps_selection_and_allows_retry(live_server, page):
    page.goto(f"{live_server['url']}/browse")
    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    for index in (0, 1):
        cards.nth(index).click(modifiers=["Meta"])
    page.locator("#batchMoreBtn").click()
    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Composite images", exact=True).click()
    page.locator(".vireo-ctx-menu").get_by_text("Create panorama…", exact=True).click()
    page.route(
        "**/api/jobs/panorama",
        lambda route: route.fulfill(
            status=400,
            json={"error": "Choose an existing destination folder"},
        ),
    )
    page.locator("#panoramaSubmit").click()
    expect(page.locator("#panoramaStatus")).to_contain_text("Choose an existing destination folder")
    expect(page.locator("#panoramaSubmit")).to_be_enabled()
    expect(page.locator("#panoramaSelection")).to_have_text("2 photos selected")
    page.keyboard.press("Escape")
    expect(page.locator("#panoramaOverlay")).not_to_be_visible()


def test_hdr_selection_starts_hdr_job(live_server, page, tmp_path):
    page.goto(f"{live_server['url']}/browse")
    cards = page.locator(".grid-card")
    for index in (0, 1):
        cards.nth(index).click(modifiers=["Meta"])
    page.locator("#batchMoreBtn").click()
    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Composite images", exact=True).click()
    page.locator(".vireo-ctx-menu").get_by_text("Merge to HDR…", exact=True).click()
    expect(page.locator("#panoramaTitle")).to_have_text("Merge to HDR")
    expect(page.locator("#panoramaFormat")).to_be_hidden()
    expect(page.locator("#panoramaInputSize")).to_be_hidden()
    expect(page.locator("#fullInputSize")).to_be_visible()
    expect(page.locator("#panoramaProjection")).to_be_hidden()
    expect(page.locator("#hdrAlign")).to_be_checked()
    page.locator("#hdrAlign").uncheck()
    # The seeded photos have catalog-only source folders.
    page.locator("#panoramaDestination").fill(str(tmp_path))
    page.locator("#hdrFormat").select_option("hdr")
    with page.expect_request("**/api/jobs/hdr") as launched:
        page.locator("#panoramaSubmit").click()
    assert launched.value.post_data_json["format"] == "hdr"
    assert launched.value.post_data_json["align"] is False
    assert "projection" not in launched.value.post_data_json
    expect(page.locator("#panoramaStatus")).to_contain_text("shutter speed")


def test_focus_stack_selection_and_real_merge(live_server, page, tmp_path):
    db = live_server["db"]
    folder = tmp_path / "Bracket"
    folder.mkdir()
    fid = workspace_folders.add_folder(db, str(folder))
    rng = np.random.default_rng(5)
    # Fine texture over broad shapes, as a real subject has: alignment
    # compares the frames' shapes, which survive the out-of-focus blur.
    noise = rng.integers(0, 256, (300, 480, 3)).astype(np.float32)
    scene = sum(cv2.GaussianBlur(noise, (0, 0), sigma) * gain for sigma, gain in ((1.5, 0.4), (8, 2.0), (30, 6.0)))
    scene = cv2.normalize(scene, None, 0, 255, cv2.NORM_MINMAX).astype(np.uint8)
    soft = cv2.GaussianBlur(scene, (0, 0), 4)
    near, far = soft.copy(), soft.copy()
    near[:, :240], far[:, 240:] = scene[:, :240], scene[:, 240:]
    ids = []
    for i, pixels in enumerate((near, far)):
        path = folder / f"moth{i}.png"
        Image.fromarray(pixels).save(path)
        ids.append(
            photo_ingest.add_photo(
                db, folder_id=fid, filename=path.name, extension=".png",
                file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
                width=480, height=300, timestamp=f"2026-09-20T10:00:0{i}",
            )
        )

    page.goto(f"{live_server['url']}/browse")
    for pid in ids:
        page.locator(f'.grid-card[data-id="{pid}"]').click(modifiers=["Meta"])
    page.locator("#batchMoreBtn").click()
    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Composite images", exact=True).click()
    page.locator(".vireo-ctx-menu").get_by_text("Stack focus…", exact=True).click()
    expect(page.locator("#panoramaTitle")).to_have_text("Stack Focus")
    expect(page.locator("#panoramaSelection")).to_have_text("2 photos selected")
    expect(page.locator("#fullInputSize")).to_be_visible()
    expect(page.locator("#panoramaInputSize")).to_be_hidden()
    expect(page.locator("#hdrFormat")).to_be_hidden()
    page.locator("#panoramaFormat").select_option("png")
    page.locator("#fullInputSize").select_option("0")
    page.locator("#panoramaReveal").uncheck()
    with page.expect_request("**/api/jobs/focus-stack") as launched:
        page.locator("#panoramaSubmit").click()
    assert launched.value.post_data_json["photo_ids"] == ids
    assert launched.value.post_data_json["input_size"] == 0
    assert "align" not in launched.value.post_data_json
    expect(page.locator("#panoramaStatus")).to_contain_text("Saved", timeout=30000)
    output = folder / "moth0_stack.png"
    expect(page.locator("#panoramaStatus")).to_contain_text(str(output))
    with Image.open(output) as img:
        merged = np.asarray(img).astype(np.float32)
    # Both halves are sharp in the result; each source frame has one soft half.
    for half in (merged[:, :200], merged[:, 280:]):
        assert cv2.Laplacian(half.mean(axis=2), cv2.CV_32F).var() > 3 * cv2.Laplacian(
            soft.astype(np.float32).mean(axis=2), cv2.CV_32F).var()

    # Reopening for a panorama shows the panorama controls again.
    page.locator("#panoramaOverlay").get_by_role("button", name="Close").click()
    page.locator("#batchMoreBtn").click()
    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Composite images", exact=True).click()
    page.locator(".vireo-ctx-menu").get_by_text("Create panorama…", exact=True).click()
    expect(page.locator("#panoramaInputSize")).to_be_visible()
    expect(page.locator("#fullInputSize")).to_be_hidden()
