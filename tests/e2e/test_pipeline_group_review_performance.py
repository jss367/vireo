"""Keep comparison previews responsive while preserving original inspection."""

import io

import pytest
from PIL import Image
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """Pipeline Review's modules as ``pageModules.<file>`` and its state as
    ``pipelineReviewState`` after every navigation to it (see
    module_pages.py). Asks for ``browser`` first, as conftest's ``page``
    does, so the browser launches before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "pipeline-review", "pipelineReviewState")


def _open_review(page, live_server, *, count=3, eyes=False):
    ids = list(range(1, count + 1))
    photos = [
        {"id": pid, "filename": f"bird-{pid}.jpg", "label": "REVIEW", "width": 6000, "height": 4000}
        for pid in ids
    ]
    if eyes:
        for photo in photos:
            photo.update(eye_x=0.25 if photo["id"] % 2 else 0.75, eye_y=0.4)
    results = {
        "photos": photos,
        "encounters": [{
            "photo_ids": ids, "photo_count": count, "burst_count": 1,
            "species": [], "bursts": [{"photo_ids": ids}],
        }],
        "summary": {"total_photos": count, "encounter_count": 1, "burst_count": 1, "review_count": count},
    }
    page.route("**/api/pipeline/page-init*", lambda route: route.fulfill(json={
        "results": results, "workspace_overrides": {},
        "review_readiness": {"state": "ready", "total_photos": count},
    }))
    page.route("**/api/pipeline/group/state", lambda route: route.fulfill(json={
        "photos": {str(pid): {"flag": "none", "has_species_keyword": False} for pid in ids},
    }))
    previews = io.BytesIO()
    Image.new("RGB", (2560, 1707), "green").save(previews, "JPEG")
    originals = io.BytesIO()
    Image.new("RGB", (6000, 4000), "green").save(originals, "JPEG")
    image_requests = []

    def serve_image(route):
        image_requests.append(route.request.url)
        body = originals if "/original" in route.request.url else previews
        route.fulfill(body=body.getvalue(), content_type="image/jpeg")

    page.route("**/photos/*/preview?*", serve_image)
    page.route("**/photos/*/original*", serve_image)
    page.goto(f"{live_server['url']}/pipeline/review?enc=0&burst=0")
    page.wait_for_function("pageModules.groupSession.grmState.seeded && document.getElementById('grmLoupePhoto').naturalWidth === 2560")
    return image_requests


def test_group_review_loads_previews_and_keeps_original_inspection(live_server, page):
    requests = _open_review(page, live_server)
    expect(page.locator("#grmResSlider")).to_have_value("1")
    assert requests
    assert all("/preview?size=2560" in url for url in requests)
    expect(page.locator("#grmCandidates .grm-card")).to_have_count(3)

    # 1:1 inspection must load actual originals, not just magnify previews.
    page.keyboard.press("z")
    expect(page.locator("#grmResSlider")).to_have_value("3")
    page.wait_for_function("document.getElementById('grmLoupePhoto').naturalWidth === 6000")
    assert any("/original" in url for url in requests)

    page.locator("#grmResSlider").evaluate("el => { el.value = 1; el.dispatchEvent(new Event('input')); }")
    page.wait_for_function("document.getElementById('grmLoupePhoto').naturalWidth === 2560")


def test_group_review_coalesces_cursor_moves_using_latest_position(live_server, page):
    _open_review(page, live_server)
    result = page.evaluate("""async () => {
        // The strip is redrawn from an animation frame: count the frames the
        // page asks for and the ones that run.
        const originalFrame = window.requestAnimationFrame;
        let requested = 0;
        let draws = 0;
        window.requestAnimationFrame = callback => {
            requested++;
            return originalFrame.call(window, time => { draws++; callback(time); });
        };
        const zoomedBoxes = () => document.querySelectorAll('#grmOverlay .grm-card-img-box.zoomed').length;
        const loupe = document.getElementById('grmLoupeImg');
        const rect = loupe.getBoundingClientRect();
        for (let i = 1; i <= 80; i++) {
            loupe.dispatchEvent(new MouseEvent('mousemove', {
                clientX: rect.left + rect.width * i / 100,
                clientY: rect.top + rect.height * 0.4,
            }));
        }
        const beforeFrame = draws + zoomedBoxes();
        window.requestAnimationFrame = originalFrame;
        await new Promise(requestAnimationFrame);
        return {beforeFrame, requested, draws, x: pageModules.groupViewport.grmView.lastHoverX, y: pageModules.groupViewport.grmView.lastHoverY,
                zoomed: document.querySelectorAll('#grmOverlay .grm-card-img-box.zoomed').length};
    }""")
    assert result["beforeFrame"] == 0
    assert result["requested"] == 1
    assert result["draws"] == 1
    assert result["x"] == pytest.approx(80, abs=0.5)
    assert result["y"] == pytest.approx(40, abs=0.5)
    assert result["zoomed"] == 3


@pytest.mark.parametrize("finish", ["pageModules.groupViewport.grmLoupeReset()", "pageModules.groupSession.closeGroupReview()", "pageModules.groupSession.openGroupReview(0, 0)"])
def test_group_review_cancels_stale_cursor_frame(live_server, page, finish):
    _open_review(page, live_server)
    result = page.evaluate("""async finish => {
        // The cursor move asks for one animation frame; count whether that
        // frame's redraw still runs after the review is reset or reopened.
        const originalFrame = window.requestAnimationFrame;
        let requested = 0;
        let draws = 0;
        window.requestAnimationFrame = callback => {
            requested++;
            return originalFrame.call(window, time => { draws++; callback(time); });
        };
        const loupe = document.getElementById('grmLoupeImg');
        loupe.dispatchEvent(new MouseEvent('mousemove', {clientX: 200, clientY: 200}));
        window.requestAnimationFrame = originalFrame;
        const pending = requested === 1;
        eval(finish);
        await new Promise(requestAnimationFrame);
        return {pending, draws};
    }""", finish)
    assert result == {"pending": True, "draws": 0}


def test_burst_comparison_keeps_a_reference_and_linked_zoom(live_server, page):
    _open_review(page, live_server, eyes=True)
    overlay = page.locator("#grmOverlay")
    cards = overlay.locator(".grm-card:visible")
    crop = page.locator("#grmCropRegion")
    expect(crop).to_be_visible()
    # The first eye is a quarter of the way across the source image.
    inspector = page.locator("#grmLoupeImg").bounding_box()
    region = crop.bounding_box()
    assert region["x"] + region["width"] / 2 == pytest.approx(
        inspector["x"] + inspector["width"] / 4, abs=1
    )
    page.locator('[data-zoom="in"]').click()
    expect(page.locator('[data-zoom="reset"]')).to_have_text("125%")
    assert crop.bounding_box()["width"] == pytest.approx(region["width"] / 1.25, abs=1)
    def transforms():
        return overlay.locator(".grm-card img").evaluate_all(
            """images => images.map(img => {
              const matrix = new DOMMatrix(getComputedStyle(img).transform);
              return {scale: matrix.a, x: matrix.e};
            })"""
        )

    assert [transform["scale"] for transform in transforms()] == [1.25] * 3

    page.keyboard.press("p")
    page.keyboard.press("ArrowRight")
    page.keyboard.press("c")
    expect(overlay).to_have_attribute("data-layout", "pair")
    expect(cards).to_have_count(2)
    expect(cards.first.locator(".grm-card-data")).to_contain_text("Reference")
    page.keyboard.press("ArrowRight")
    expect(cards.first).to_have_attribute("data-number", "1")
    expect(cards.last).to_have_attribute("data-number", "3")
    assert cards.first.bounding_box()["x"] < cards.last.bounding_box()["x"]
    # Linked pan in Pair must leave the hidden second frame alone.
    before = transforms()
    box = cards.last.locator(".grm-card-img-box").bounding_box()
    page.mouse.move(box["x"] + 50, box["y"] + 50)
    page.keyboard.down("Alt")
    page.mouse.down()
    page.mouse.move(box["x"] + 70, box["y"] + 50)
    page.mouse.up()
    page.keyboard.up("Alt")
    after = transforms()
    assert [b["x"] - a["x"] for a, b in zip(before, after, strict=True)] == pytest.approx([20, 0, 20])
    page.locator("#grmResetAllOffsets").click()
    assert transforms() == before

    page.keyboard.press("x")
    page.keyboard.press("v")
    expect(cards).to_have_count(1)
    expect(cards.first).to_have_attribute("data-flag", "reject")
    page.locator("#grmFilmstrip button").nth(1).click()
    expect(cards.first).to_have_attribute("data-number", "2")
    page.keyboard.press("g")
    expect(cards).to_have_count(3)
    expect(cards.first).to_have_attribute("data-flag", "keep")
    expect(cards.last).to_have_attribute("data-flag", "reject")
    expect(page.locator('[data-zoom="reset"]')).to_have_text("125%")
    page.keyboard.press("e")
    expect(crop).to_be_hidden()
    expect(page.locator("#grmFitFrames")).to_have_attribute("aria-pressed", "true")


def test_burst_grid_fits_many_eyes_and_does_not_move_after_a_vote(live_server, page):
    page.set_viewport_size({"width": 1440, "height": 900})
    _open_review(page, live_server, count=24, eyes=True)
    cards = page.locator("#grmCandidates .grm-card")
    expect(cards).to_have_count(24)
    expect(page.locator(".grm-card-img-box.zoomed")).to_have_count(24)
    expect(cards.last).to_be_in_viewport(ratio=1)
    positions = "cards => cards.map(c => [c.dataset.photoId, c.offsetLeft, c.offsetTop])"
    initial = cards.evaluate_all(positions)
    cards.nth(10).locator('[data-vote="keep"]').click()
    cards.last.locator('[data-vote="reject"]').click()
    assert cards.evaluate_all(positions) == initial
    page.locator("#grmExpand").click()
    expect(page.locator("#grmLoupe")).to_be_hidden()
    expect(cards.last).to_be_in_viewport(ratio=1)
    page.locator("#grmThumbSizeSlider").evaluate(
        "el => { el.value = 300; el.dispatchEvent(new Event('input')); }"
    )
    expect(page.locator("#grmAutoSize")).to_have_attribute("aria-pressed", "false")
    expect(cards.first.locator(".grm-card-img-box")).to_have_css("width", "300px")
    page.locator("#grmAutoSize").click()
    expect(cards.last).to_be_in_viewport(ratio=1)
