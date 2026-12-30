import base64
import io
import json
import re
import time

import pytest
from PIL import Image
from playwright.sync_api import expect
from services import keyword_tagging, photo_ingest, workspace_folders

from e2e.library_requests import inspect_on_open
from e2e.viewport_test_support import install_viewport_test_helpers

_PNG_1X1 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8"
    "/x8AAwMCAO+/p9sAAAAASUVORK5CYII="
)


@pytest.fixture(autouse=True)
def _viewport_geometry_helpers(page):
    install_viewport_test_helpers(page)


def _png_bytes(size, color):
    buf = io.BytesIO()
    Image.new("RGB", size, color).save(buf, "PNG")
    return buf.getvalue()


def _use_single_preload_slot(page):
    """After each navigation, swap the lightbox's session for one with a
    one-slot pool, built from the same host options. The session holds no
    listeners and nothing has opened yet, so the swap is complete."""
    page.after_navigation.append(lambda page: page.evaluate(
        "() => { vireoLightboxSession = VireoLightboxSession.create({...lbSessionHost, preloadConcurrency: 1}); }"
    ))


def test_browse_lightbox_arrows_navigate(live_server, page):
    """On-screen ◄/► arrows in the lightbox navigate between photos opened from /browse.

    Regression: previously browse.html called openLightbox() without the photo-list
    argument, so _lightboxPhotoList stayed empty and lightboxNav() silently no-op'd.
    """
    url = live_server["url"]
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(
            body=base64.b64decode(_PNG_1X1), content_type="image/png"
        ),
    )
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_filename = first_card.get_attribute("data-filename")

    first_card.dblclick()

    overlay = page.locator("#lightboxOverlay")
    expect(overlay).to_have_class("lightbox-overlay active")

    filename_display = page.locator("#lightboxFilename")
    expect(filename_display).to_have_text(first_filename)

    counter = page.locator("#lightboxCounter")
    expect(counter).to_be_visible()
    expect(counter).to_contain_text("1 /")
    expect(counter).not_to_contain_text(first_filename)

    page.locator("#lightboxKeywordSection > summary").click()
    keywords = page.locator("#lightboxKeywords")
    expect(keywords).to_be_visible()
    expect(keywords).to_contain_text("Keywords")
    expect(keywords.locator(".lightbox-keyword")).to_have_text("Red-tailed Hawk")

    page.locator("[title='Next (→)']").click()

    expect(filename_display).not_to_have_text(first_filename)
    expect(counter).to_contain_text("2 /")
    expect(counter).not_to_contain_text(filename_display.text_content())
    expect(keywords).to_contain_text("None")
    expect(keywords.locator(".lightbox-keyword")).to_have_count(0)

    page.locator("[title='Previous (←)']").click()
    expect(filename_display).to_have_text(first_filename)
    expect(counter).to_contain_text("1 /")
    expect(counter).not_to_contain_text(first_filename)
    expect(keywords.locator(".lightbox-keyword")).to_have_text("Red-tailed Hawk")


def test_browse_lightbox_counter_counts_the_whole_result(live_server, page):
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    cards.first.dblclick()
    expect(page.locator("#lightboxCounter")).to_have_text("1 / 5")


def test_browse_lightbox_shows_exposure_and_keeps_labels_apart(live_server, page):
    """The sidebar shows the photo's exposure, a keyword name shows
    once, the backdrop hides the page, and the flag label is clear of the
    action bar."""
    db = live_server["db"]
    hawk = live_server["data"]["photos"][0]
    with db.conn:
        db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (
            json.dumps({"EXIF": {
                "FocalLength": 600, "FNumber": 6.3,
                "ExposureTime": 0.003125, "ISO": 64,
            }}),
            hawk,
        ))
    region = db.keywords.add("Lake County", kw_type="location")
    flat = db.keywords.add("Lake Park", kw_type="location")
    placed = db.keywords.add("Lake Park", parent_id=region, kw_type="location")
    assert flat != placed
    keyword_tagging.tag_photo(db, hawk, flat)
    keyword_tagging.tag_photo(db, hawk, placed)
    db.commit()

    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(
            body=base64.b64decode(_PNG_1X1), content_type="image/png"
        ),
    )
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    card = page.locator(".lv-card[data-filename='hawk1.jpg']")
    card.wait_for(state="visible")
    card.dblclick()

    exposure = page.locator("#lightboxExposure")
    expect(exposure).to_have_text("600mm · f/6.3 · 1/320s · ISO 64")
    expect(page.locator("#lightboxKeywords .lightbox-keyword")).to_have_text(
        ["Lake Park", "Red-tailed Hawk"]
    )

    flag = page.locator("#lightboxFlagStatus")
    expect(flag).to_have_text("No flag")
    layout = page.evaluate(
        """() => {
            const box = id => document.querySelector(id).getBoundingClientRect();
            const flag = box('#lightboxFlagStatus');
            const bar = box('.lightbox-bottom-bar');
            const counter = box('#lightboxCounter');
            return {
                flagAboveBar: flag.bottom <= bar.top,
                flagBesideCounter: flag.left >= counter.right && flag.top < counter.bottom,
                backdrop: getComputedStyle(document.getElementById('lightboxOverlay')).backgroundColor,
            };
        }"""
    )
    assert layout["flagAboveBar"] is True
    assert layout["flagBesideCounter"] is True
    # No alpha channel: the page behind does not show through.
    assert re.fullmatch(r"rgb\(\d+, \d+, \d+\)", layout["backdrop"])

    # A photo with no exposure data shows no exposure line.
    page.locator("[title='Next (→)']").click()
    expect(page.locator("#lightboxFilename")).not_to_have_text("hawk1.jpg")
    expect(exposure).to_be_hidden()
    expect(exposure).to_have_text("")


def test_browse_lightbox_full_request_carries_render_fingerprint(live_server, page):
    """The lightbox's /full request must carry an ``er`` fingerprint.

    ``serve_full`` answers ``Cache-Control: public, max-age=86400`` like
    thumbnails do, so a browser holding a day-old copy of a bare URL will
    serve the pre-edit pixels until that copy expires. The other mocks match
    `**/photos/*/full*`, which accepts a bare ``/full`` URL too, so a
    regression that dropped ``vireoRenderedUrl`` from ``_lbSrcUrl`` would
    leave every other lightbox test green while users again saw stale
    full-size images.
    """
    current_id = live_server["data"]["photos"][0]
    full_requests = []

    def serve_full(route):
        full_requests.append(route.request.url)
        route.fulfill(
            body=base64.b64decode(_PNG_1X1), content_type="image/png"
        )

    page.route("**/photos/*/full*", serve_full)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    page.wait_for_function(
        "photoId => vireoLightboxSession.displayedPhotoId() === photoId",
        arg=current_id,
    )

    photo_full_requests = [
        url for url in full_requests if f"/photos/{current_id}/full" in url
    ]
    assert photo_full_requests, (
        f"no /full request for the opened photo: {full_requests!r}"
    )
    assert any("er=" in url for url in photo_full_requests), (
        "lightbox /full request carried no er= fingerprint; a browser with a "
        f"24h-cached copy would never refetch: {photo_full_requests!r}"
    )


@pytest.mark.parametrize("score,expected", [
    (0.0, "eye score 0.000"), (1.0, "eye score 1.000"),
    (1.0579406023025513, "eye score 1.058"),
    (None, None), (float("nan"), None), (float("inf"), None),
])
def test_lightbox_eye_label_uses_raw_score(live_server, page, score, expected):
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    # Exercise the page's actual renderer with invalid values as well as
    # values representable in JSON (JSON cannot carry NaN/Infinity).
    page.evaluate("""async score => {
        const overlays = await import('/static/lightbox/overlays.js');
        overlays._lbRenderEyeCrosshair({id: 1, eye_x: 0.5, eye_y: 0.5, eye_conf: score});
    }""", score)
    label = page.locator("#lightboxEye .lb-eye-crosshair span")
    if expected is None:
        expect(label).to_have_count(0)
    else:
        expect(label).to_have_text(expected)
        expect(label).to_have_attribute("title", re.compile("not a probability"))


def test_lightbox_track_eye_keeps_eye_at_same_screen_position(
    live_server, page, tmp_path,
):
    """Track Eye offsets the next frame so burst inspection stays registered."""
    db = live_server["db"]
    folder_path = tmp_path / "eye-track"
    folder_path.mkdir()
    folder_id = workspace_folders.add_folder(db, str(folder_path), name="eye-track")
    photo_ids = []
    for index, eye in enumerate(((0.25, 0.40), (0.75, 0.65)), start=1):
        filename = f"eye-{index}.png"
        Image.new("RGB", (1200, 800), (30 * index, 80, 120)).save(
            folder_path / filename
        )
        photo_id = photo_ingest.add_photo(
            db, folder_id=folder_id,
            filename=filename,
            extension=".png",
            file_size=(folder_path / filename).stat().st_size,
            file_mtime=(folder_path / filename).stat().st_mtime,
            width=1200,
            height=800,
        )
        db.conn.execute(
            "UPDATE photos SET eye_x=?, eye_y=?, eye_conf=? WHERE id=?",
            (eye[0], eye[1], 0.98, photo_id),
        )
        photo_ids.append(photo_id)
    db.conn.commit()

    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.evaluate("localStorage.removeItem('vireo.lb.trackEye')")
    page.evaluate(
        """photos => openLightbox(photos[0].id, photos[0].filename, photos)""",
        [
            {"id": photo_ids[0], "filename": "eye-1.png"},
            {"id": photo_ids[1], "filename": "eye-2.png"},
        ],
    )
    page.wait_for_function(
        """photoId => {
            const img = document.getElementById('lightboxImg');
            return window._lbPhotoDataByPhoto[String(photoId)] &&
                img.complete && img.naturalWidth > 0 &&
                !window._lbVisualTransitionPending;
        }""",
        arg=photo_ids[0],
    )
    page.evaluate(
        """() => vireoLightboxViewport.applyView({
            zoom: 2,
            centerX: 0.40,
            centerY: 0.50,
            oneToOne: false,
            pending1To1: false,
        })"""
    )
    page.locator("#lightboxViewBtn").click()
    page.locator("#lightboxTrackEye").click()
    expect(page.locator("#lightboxTrackEye")).to_be_checked()
    page.locator("#lightboxViewBtn").click()
    assert page.evaluate("localStorage.getItem('vireo.lb.trackEye')") == "1"

    eye_screen_js = """() => {
        const data = window._lbPhotoDataByPhoto[String(vireoLightboxSession.requestedPhotoId())];
        const metrics = vireoLightboxViewport.layoutMetrics();
        const state = vireoLightboxViewport.currentView();
        const wrap = document.getElementById('lightboxWrap').getBoundingClientRect();
        return {
            x: wrap.left + wrap.width / 2 +
                (Number(data.eye_x) - state.centerX) * metrics.w * metrics.scale,
            y: wrap.top + wrap.height / 2 +
                (Number(data.eye_y) - state.centerY) * metrics.h * metrics.scale,
        };
    }"""
    before = page.evaluate(eye_screen_js)

    page.locator("#lightboxNext").click()
    page.wait_for_function(
        """photoId => vireoLightboxSession.requestedPhotoId() === photoId &&
            window._lbPhotoDataByPhoto[String(photoId)] &&
            !window._lbVisualTransitionPending &&
            vireoLightboxViewport.snapshot().pendingEye === null""",
        arg=photo_ids[1],
    )
    after = page.evaluate(eye_screen_js)

    assert abs(after["x"] - before["x"]) < 2
    assert abs(after["y"] - before["y"]) < 2


def test_user_pan_zoom_cancels_pending_eye_track(live_server, page):
    """Manual pan/zoom before the metadata callback lands must drop the
    armed eye alignment, otherwise vireoLightboxViewport.applyPendingEye later stomps
    the user's viewport with the previous photo's eye anchor."""
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(
            body=base64.b64decode(_PNG_1X1), content_type="image/png"
        ),
    )
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.wait_for(state="visible")

    state = page.evaluate(
        """() => {
            window._lbTrackEyeEnabled = true;
            vireoLightboxViewport.beginPhoto(vireoLightboxSession.requestedPhotoId(), {
                fallbackViewportState: {
                    zoom: 2, centerX: 0.5, centerY: 0.5,
                    oneToOne: false, pending1To1: false,
                },
                eyeTrackAnchor: {offsetX: 42, offsetY: 42}
            });
            const before = vireoLightboxViewport.snapshot();
            vireoLightboxViewport.cancelRestore();
            return {
                before,
                viewport: vireoLightboxViewport.snapshot().pendingRestore,
                eyeTrack: vireoLightboxViewport.snapshot().pendingEye,
            };
        }"""
    )

    assert state["before"]["pendingRestore"] is not None
    assert state["before"]["pendingEye"] is not None
    assert state["viewport"] is None
    assert state["eyeTrack"] is None


def test_browse_lightbox_same_photo_reopen_does_not_lock_controls(live_server, page):
    """Reopening the visible photo must not wait for a same-src load event."""
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(
            body=base64.b64decode(_PNG_1X1), content_type="image/png"
        ),
    )
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    page.locator(".lv-card").first.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth > 0;
        }"""
    )

    state = page.evaluate(
        """() => {
            const current = window._lightboxPhotoList.find(
                photo => photo.id === vireoLightboxSession.requestedPhotoId()
            );
            window.openLightbox(
                current.id,
                current.filename,
                window._lightboxPhotoList
            );
            return {
                pending: window._lbVisualTransitionPending,
                actionsInert: document.getElementById('lightboxActions').inert,
                sidebarInert: document.getElementById('lightboxSidebar').inert,
                inspectionInert: document.getElementById('lightboxInspection').inert,
            };
        }"""
    )

    assert state == {
        "pending": False,
        "actionsInert": False,
        "sidebarInert": False,
        "inspectionInert": False,
    }


def test_paired_source_switch_commits_after_load_and_uses_jpeg_dimensions(
    live_server, page, tmp_path,
):
    """Pair labels follow displayed pixels and failed switches preserve state."""
    db = live_server["db"]
    folder_path = tmp_path / "paired"
    folder_path.mkdir()
    folder_id = workspace_folders.add_folder(db, str(folder_path), name="paired")
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename="developed.nef",
        extension=".nef",
        file_size=1000,
        file_mtime=1.0,
        width=4000,
        height=3000,
    )
    db.conn.execute(
        "UPDATE photos SET companion_path='developed.jpg' WHERE id=?",
        (photo_id,),
    )
    db.detections.save(photo_id, [{
        "box": {"x": 0.1, "y": 0.2, "w": 0.3, "h": 0.4},
        "confidence": 0.95,
        "category": "animal",
    }], detector_model="test-detector")
    db.commit()
    db.conn.commit()

    jpeg = _png_bytes((200, 100), "green")
    raw = _png_bytes((100, 200), "red")
    fail_raw = {"enabled": False, "attempts": 0}
    hold_raw = {"enabled": False, "routes": []}

    def serve_pair(route):
        wants_raw = "source=raw" in route.request.url
        if wants_raw and hold_raw["enabled"]:
            hold_raw["routes"].append(route)
            return
        if wants_raw and fail_raw["enabled"]:
            fail_raw["attempts"] += 1
            route.abort()
            return
        body = raw if wants_raw else jpeg
        route.fulfill(body=body, content_type="image/png")

    pair_url = re.compile(
        rf"/(thumbnails/{photo_id}\.jpg|photos/{photo_id}/(full|original|preview))"
    )
    page.route(pair_url, serve_pair)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    card = page.locator(f'.lv-card[data-photo="{photo_id}"]')
    expect(card).to_be_visible()
    card.locator("input").first.check()
    preview_control = page.locator("#detailSourceControl")
    expect(preview_control).to_contain_text("Show RAW")
    preview_control.click()
    expect(preview_control).to_contain_text("Show JPEG")
    preview_control.click()
    expect(preview_control).to_contain_text("Show RAW")
    card.dblclick()

    control = page.locator("#lightboxSourceControl")
    image = page.locator("#lightboxImg")
    expect(control).to_be_visible()
    expect(control).to_have_text("Viewing JPEG · Show RAW")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.naturalWidth === 200 && img.naturalHeight === 100;
        }"""
    )
    assert image.evaluate("img => [img.naturalWidth, img.naturalHeight]") == [200, 100]
    assert page.evaluate(
        """() => [
            document.getElementById('lightboxTransform').style.width,
            document.getElementById('lightboxTransform').style.height
        ]"""
    ) == ["200px", "100px"]

    control.click()
    expect(control).to_have_text("Viewing RAW · Show JPEG")
    assert image.evaluate("img => [img.naturalWidth, img.naturalHeight]") == [100, 200]
    expect(page.locator("#lightboxDetections .lb-detection-box")).to_have_count(1)
    control.click()
    expect(control).to_have_text("Viewing JPEG · Show RAW")
    fail_raw["enabled"] = True
    attempts_before = fail_raw["attempts"]
    control.click()
    for _ in range(50):
        if fail_raw["attempts"] > attempts_before:
            break
        page.wait_for_timeout(100)
    assert fail_raw["attempts"] > attempts_before, (
        "Expected the RAW source request to be attempted so the abort "
        "path is exercised before asserting the state is unchanged."
    )
    expect(control).to_have_text("Viewing JPEG · Show RAW")
    assert image.evaluate("img => [img.naturalWidth, img.naturalHeight]") == [200, 100]

    fail_raw["enabled"] = False
    hold_raw["enabled"] = True
    control.click()
    expect(control).to_contain_text("Loading RAW")
    for _ in range(50):
        if hold_raw["routes"]:
            break
        page.wait_for_timeout(20)
    assert hold_raw["routes"], "expected the RAW probe request to be held"
    page.evaluate(
        """dataUrl => {
            vireoLightboxSession.begin(-1);
            document.getElementById('lightboxImg').src = dataUrl;
        }""",
        "data:image/png;base64," + _PNG_1X1,
    )
    page.wait_for_function(
        """() => document.getElementById('lightboxImg').naturalWidth === 1"""
    )
    hold_raw["routes"].pop(0).fulfill(body=raw, content_type="image/png")
    page.wait_for_timeout(100)
    assert image.get_attribute("src").startswith("data:image/png;base64,")
    assert page.evaluate(
        """photoId => (
            window._vireoPairSource(photoId) === 'jpeg' &&
            !window._vireoPairPendingSourceByPhoto[String(photoId)]
        )""",
        photo_id,
    )


def test_non_raw_jpeg_companions_do_not_enable_pair_controls(
    live_server, page, tmp_path,
):
    """Sidecars and reverse pair records must not become RAW/JPEG switches."""
    db = live_server["db"]
    folder_path = tmp_path / "non-pair"
    folder_path.mkdir()
    folder_id = workspace_folders.add_folder(db, str(folder_path), name="non-pair")
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename="developed.jpg",
        extension=".jpg",
        file_size=1000,
        file_mtime=1.0,
        width=200,
        height=100,
    )
    db.conn.execute(
        "UPDATE photos SET companion_path='developed.nef' WHERE id=?",
        (photo_id,),
    )
    db.conn.commit()

    image_requests = []

    def serve_image(route):
        image_requests.append(route.request.url)
        route.fulfill(body=_png_bytes((200, 100), "green"), content_type="image/png")

    page.route(
        re.compile(
            rf"/(thumbnails/{photo_id}\.jpg|photos/{photo_id}/(full|original|preview))"
        ),
        serve_image,
    )
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    card = page.locator(f'.lv-card[data-photo="{photo_id}"]')
    expect(card).to_be_visible()
    expect(card.locator(".pair-source-badge")).to_have_count(0)
    assert page.evaluate(
        """() => [
            window.vireoPhotoIsRawJpegPair({
                filename: 'developed.jpg', extension: '.jpg',
                companion_path: 'developed.nef'
            }),
            window.vireoPhotoIsRawJpegPair({
                filename: 'capture.nef', extension: '.nef',
                companion_path: 'capture.xmp'
            }),
            window.vireoPhotoIsRawJpegPair({
                filename: 'capture.NEF', companion_path: 'capture.JPEG'
            })
        ]"""
    ) == [False, False, True]

    card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    expect(page.locator("#lightboxSourceControl")).to_be_hidden()
    assert page.evaluate("photoId => window._vireoPairSource(photoId)", photo_id) is None
    assert image_requests
    assert all("source=" not in request_url for request_url in image_requests)


def test_browse_lightbox_filename_can_be_selected_without_resetting_zoom(
    live_server, page
):
    """Selecting the filename must not bubble into the lightbox zoom/close handlers."""
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_filename = first_card.get_attribute("data-filename")
    first_card.dblclick()

    overlay = page.locator("#lightboxOverlay")
    filename_display = page.locator("#lightboxFilename")
    expect(overlay).to_have_class("lightbox-overlay active")
    expect(filename_display).to_have_text(first_filename)

    page.evaluate(
        """() => {
            setViewportNativeZoomForTest(2);
            vireoLightboxViewport.setZoom(2, null, null);
        }"""
    )

    # A click is part of both double-click and drag-to-select interactions. It
    # previously reached closeLightbox(), which reset vireoLightboxViewport.zoom() to fit.
    filename_display.click()

    expect(overlay).to_have_class("lightbox-overlay active")
    assert page.evaluate("vireoLightboxViewport.zoom()") == 2
    assert filename_display.evaluate(
        "el => getComputedStyle(el).userSelect"
    ) == "text"
    assert filename_display.evaluate(
        "el => getComputedStyle(el).cursor"
    ) == "text"
    assert page.evaluate(
        """() => (
            document.getElementById('lightboxFlagStatus').getBoundingClientRect().bottom <=
            document.querySelector('.lightbox-bottom-bar').getBoundingClientRect().top
        )"""
    ) is True


def test_browse_lightbox_zoom_hud_controls_logarithmic_zoom(live_server, page):
    """The compact zoom HUD exposes fit, 1:1, steps, and a logarithmic slider."""
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1600" height="1200" '
        'viewBox="0 0 1600 1200"><rect width="1600" height="1200" fill="#274"/></svg>'
    )
    page.route(
        re.compile(r"/photos/\d+/(full|original|preview)"),
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()

    overlay = page.locator("#lightboxOverlay")
    badge = page.locator("#lightboxZoomBadge")
    popover = page.locator("#lightboxZoomPopover")
    slider = page.locator("#lightboxZoomSlider")
    expect(overlay).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1600 &&
                !window._lbVisualTransitionPending;
        }"""
    )

    # Make the scale deterministic: max zoom is four times native, so a
    # logarithmic slider midpoint maps sqrt(16) to the native zoom of 4.
    page.evaluate(
        """() => {
            vireoLightboxSession.cancelOriginal();
            window._lbScheduleSourceSwap = function() {};
            setViewportNativeZoomForTest(4);
            vireoLightboxViewport.setZoom(1, null, null);
        }"""
    )
    expect(badge).to_be_visible()
    expect(badge).to_have_text("Fit")
    expect(badge).to_have_attribute("aria-expanded", "false")

    badge.click()
    expect(popover).to_have_class("lightbox-zoom-popover open")
    expect(badge).to_have_attribute("aria-expanded", "true")
    expect(slider).to_have_attribute("aria-valuetext", "Fit")
    expect(page.locator("#lightboxZoomNativeStop")).to_be_visible()

    # Photo navigation freezes the outgoing frame until the incoming image is
    # ready. Every zoom input, including the labelled stops, must advertise
    # that temporarily inert state instead of appearing clickable.
    page.evaluate(
        """() => {
            window._lbVisualTransitionPending = true;
            vireoLightboxViewport.updateControls();
        }"""
    )
    expect(page.locator(".lb-zoom-stop-fit")).to_be_disabled()
    expect(page.locator("#lightboxZoomNativeStop")).to_be_disabled()
    page.evaluate(
        """() => {
            window._lbVisualTransitionPending = false;
            vireoLightboxViewport.updateControls();
        }"""
    )
    expect(page.locator(".lb-zoom-stop-fit")).to_be_enabled()
    expect(page.locator("#lightboxZoomNativeStop")).to_be_enabled()

    slider.evaluate(
        """el => {
            el.value = '500';
            el.dispatchEvent(new Event('input', {bubbles: true}));
        }"""
    )
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 4) < 0.01
    expect(badge).to_have_text("100%")
    expect(slider).to_have_attribute("aria-valuetext", "100%")

    page.locator("#lightboxZoomIn").click()
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 5) < 0.01
    expect(badge).to_have_text("125%")

    page.locator(".lb-zoom-stop-fit").click()
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 1) < 0.01
    expect(badge).to_have_text("Fit")

    # The labelled 1:1 stop uses the guarded high-resolution path rather than
    # merely enlarging a softer tier. Mark that tier current for this UI test.
    page.evaluate(
        """() => {
            setViewportNativeZoomForTest(4);
            window._lbCurrentSrcKey = window._lbPickSourceKey(vireoLightboxViewport.nativeZoom());
            vireoLightboxViewport.setZoom(2, null, null);
            document.getElementById('lightboxZoomNativeStop').click();
        }"""
    )
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 4) < 0.01
    expect(badge).to_have_text("100%")
    expect(overlay).to_have_class("lightbox-overlay active")

    page.evaluate("window.closeLightbox()")
    expect(popover).to_have_class("lightbox-zoom-popover")
    expect(badge).to_have_attribute("aria-expanded", "false")


@pytest.mark.parametrize("subjects_open", [False, True], ids=["subjects_collapsed", "subjects_expanded"])
def test_browse_lightbox_zoom_hud_keeps_near_fit_native_stop_separate(
    live_server, page, subjects_open
):
    """A near-fit native zoom keeps separate exact Fit and 1:1 actions."""
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1600" height="1200" '
        'viewBox="0 0 1600 1200"><rect width="1600" height="1200" fill="#274"/></svg>'
    )
    page.route(
        re.compile(r"/photos/\d+/(full|original|preview)"),
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()

    overlay = page.locator("#lightboxOverlay")
    expect(overlay).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1600 &&
                !window._lbVisualTransitionPending;
        }"""
    )

    # Subject data arrives asynchronously. Keep its panel present so it cannot
    # hide a pointer-interception regression by arriving after the zoom clicks.
    expect(page.locator("#lightboxSubjects")).to_be_visible()
    if subjects_open:
        page.locator("#lightboxSubjectSummary").click()

    # Put native zoom just above fit but below the track position where its 1:1
    # label would avoid overlapping Fit. The label is visually offset to 8%,
    # while each action retains its exact zoom target.
    page.evaluate(
        """() => {
            vireoLightboxSession.cancelOriginal();
            window._lbScheduleSourceSwap = function() {};
            setViewportNativeZoomForTest(1.05);
            window._lbCurrentSrcKey = window._lbPickSourceKey(vireoLightboxViewport.nativeZoom());
            vireoLightboxViewport.setZoom(1, null, null);
        }"""
    )
    page.locator("#lightboxZoomBadge").click()
    fit_stop = page.locator(".lb-zoom-stop-fit")
    native_stop = page.locator("#lightboxZoomNativeStop")
    expect(fit_stop).to_have_text("Fit")
    expect(native_stop).to_be_visible()
    assert native_stop.evaluate("el => el.style.left") == "8%"

    page.evaluate("() => vireoLightboxViewport.setZoom(1.05, null, null)")
    fit_stop.click()
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 1.0) < 0.001
    expect(page.locator("#lightboxZoomBadge")).to_have_text("Fit")

    native_stop.click()
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 1.05) < 0.01
    expect(page.locator("#lightboxZoomBadge")).to_have_text("100%")


def test_browse_lightbox_zoom_toggle_returns_to_fit_near_native(live_server, page):
    """The `z` toggle must return to exact fit from a nearby native zoom."""
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1600" height="1200" '
        'viewBox="0 0 1600 1200"><rect width="1600" height="1200" fill="#274"/></svg>'
    )
    page.route(
        re.compile(r"/photos/\d+/(full|original|preview)"),
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1600 &&
                !window._lbVisualTransitionPending;
        }"""
    )

    # A small gap between fit and native must not keep the toggle from returning
    # to exact fit.
    zoomed = page.evaluate(
        """() => {
            vireoLightboxSession.cancelOriginal();
            window._lbScheduleSourceSwap = function() {};
            setViewportNativeZoomForTest(1.05);
            window._lbCurrentSrcKey = window._lbPickSourceKey(vireoLightboxViewport.nativeZoom());
            vireoLightboxViewport.setZoom(vireoLightboxViewport.nativeZoom(), null, null);
            return vireoLightboxViewport.zoom();
        }"""
    )
    assert abs(zoomed - 1.05) < 0.01

    page.evaluate("() => window.toggleLightboxZoom()")
    fit_state = page.evaluate(
        """() => ({
            zoom: vireoLightboxViewport.zoom(),
            pending: vireoLightboxViewport.pendingOneToOne(),
        })"""
    )
    assert abs(fit_state["zoom"] - 1.0) < 0.001
    assert fit_state["pending"] is False

    # A pending 1:1 upgrade in the same range must also be cancellable via z.
    page.evaluate(
        """() => {
            vireoLightboxViewport.beginPhoto(vireoLightboxSession.requestedPhotoId(), {
                fallbackViewportState: {...vireoLightboxViewport.currentView(), oneToOne: true},
                preserveOneToOne: true
            });
        }"""
    )
    page.evaluate("() => window.toggleLightboxZoom()")
    cancelled = page.evaluate(
        """() => ({
            zoom: vireoLightboxViewport.zoom(),
            pending: vireoLightboxViewport.pendingOneToOne(),
        })"""
    )
    assert abs(cancelled["zoom"] - 1.0) < 0.001
    assert cancelled["pending"] is False


def test_browse_lightbox_hide_chrome_also_hides_zoom_popover(live_server, page):
    """Hide UI must close the zoom popover and hide its badge with the rest of the chrome."""
    image = _png_bytes((1600, 1200), "#274")
    page.route(
        re.compile(r"/photos/\d+/(full|original|preview)"),
        lambda route: route.fulfill(body=image, content_type="image/png"),
    )
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()

    overlay = page.locator("#lightboxOverlay")
    badge = page.locator("#lightboxZoomBadge")
    popover = page.locator("#lightboxZoomPopover")
    control = page.locator("#lightboxZoomControl")
    expect(overlay).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1600 &&
                !window._lbVisualTransitionPending;
        }"""
    )

    badge.click()
    expect(popover).to_have_class("lightbox-zoom-popover open")
    expect(badge).to_have_attribute("aria-expanded", "true")
    expect(control).to_be_visible()

    page.evaluate("() => window.toggleLightboxChrome()")
    expect(overlay).to_have_class("lightbox-overlay active lb-hide-chrome")
    # The persisted "Lightbox controls: Off" state must not leave the zoom
    # popover or its badge exposed over the image.
    expect(popover).to_have_class("lightbox-zoom-popover")
    expect(badge).to_have_attribute("aria-expanded", "false")
    expect(control).not_to_be_visible()

    page.evaluate("() => window.toggleLightboxChrome()")
    expect(overlay).to_have_class("lightbox-overlay active")
    expect(control).to_be_visible()
    # Chrome coming back must not silently reopen the popover.
    expect(popover).to_have_class("lightbox-zoom-popover")
    expect(badge).to_have_attribute("aria-expanded", "false")


def test_browse_lightbox_one_to_one_reuses_sharper_current_source(live_server, page):
    """1:1 must apply synchronously when the current source is already sharp enough."""
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1600" height="1200" '
        'viewBox="0 0 1600 1200"><rect width="1600" height="1200" fill="#274"/></svg>'
    )
    page.route(
        re.compile(r"/photos/\d+/(full|original|preview)"),
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1600 &&
                !window._lbVisualTransitionPending;
        }"""
    )

    # Simulate the case Codex flagged: /original is already loaded (e.g. from a
    # previous 1:1 view) but _lbPickSourceKey(vireoLightboxViewport.nativeZoom()) would pick a
    # lower-rank tier. The exact-key comparison would enter the deferred path
    # (badge stuck at 'Loading 1:1'); a rank comparison sees the current
    # source is already sharp enough and applies zoom synchronously.
    result = page.evaluate(
        """() => {
            vireoLightboxSession.cancelOriginal();
            setViewportNativeZoomForTest(1.5);
            vireoLightboxViewport.setZoom(1, null, null);
            vireoLightboxSession.cancelSwap();
            window._lbCurrentSrcKey = 'original';
            window._lbDesiredSrcKey = 'original';
            vireoLightboxViewport.cancelPendingZoom();
            // Sanity: the picked source key for this zoom must be lower rank
            // than 'original' or the test would trivially pass.
            const picked = window._lbPickSourceKey(vireoLightboxViewport.nativeZoom());
            const pickedRank = window._lbSrcRank(picked);
            const currentRank = window._lbSrcRank(window._lbCurrentSrcKey);
            window.setLightboxZoomToOneToOne();
            return {
                pickedLowerThanCurrent: pickedRank < currentRank,
                zoom: vireoLightboxViewport.zoom(),
                pending: vireoLightboxViewport.pendingOneToOne(),
                badge: document.getElementById('lightboxZoomBadge').textContent,
                desiredSource: window._lbDesiredSrcKey,
                swapPending: vireoLightboxSession.hasScheduledSwap(),
            };
        }"""
    )
    assert result["pickedLowerThanCurrent"] is True
    assert abs(result["zoom"] - 1.5) < 0.01
    assert result["pending"] is False
    assert result["badge"] != "Loading 1:1"
    assert result["desiredSource"] == "original"
    assert result["swapPending"] is False


def test_browse_lightbox_reserves_space_for_bottom_controls(live_server, page):
    """The fitted image stays above the toolbar and expands when it is hidden."""
    image = _png_bytes((1600, 1200), "#274")
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=image, content_type="image/png"),
    )
    page.set_viewport_size({"width": 800, "height": 800})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1600;
        }"""
    )
    page.wait_for_function(
        """() => {
            const wrapRect = document.getElementById('lightboxWrap').getBoundingClientRect();
            const imageRect = document.getElementById('lightboxTransform').getBoundingClientRect();
            return imageRect.top >= wrapRect.top - 1
                && imageRect.bottom <= wrapRect.bottom + 1;
        }"""
    )

    visible = page.evaluate(
        """() => {
            const wrap = document.getElementById('lightboxWrap');
            const bar = document.querySelector('.lightbox-bottom-bar');
            const image = document.getElementById('lightboxTransform');
            const wrapRect = wrap.getBoundingClientRect();
            const barRect = bar.getBoundingClientRect();
            const imageRect = image.getBoundingClientRect();
            return {
                wrapHeight: wrapRect.height,
                wrapBottom: wrapRect.bottom,
                barTop: barRect.top,
                imageBottom: imageRect.bottom,
                fitScale: vireoLightboxViewport.fitScale(),
            };
        }"""
    )
    assert visible["wrapBottom"] < visible["barTop"]
    assert visible["imageBottom"] <= visible["wrapBottom"] + 1

    page.locator("#lightboxViewBtn").click()
    page.locator("#lightboxToggleChrome").click()
    expect(page.locator("#lightboxOverlay")).to_have_class(
        "lightbox-overlay active lb-hide-chrome"
    )
    page.wait_for_function(
        """before => {
            const wrap = document.getElementById('lightboxWrap');
            return wrap.clientHeight > before.wrapHeight + 20
                && vireoLightboxViewport.fitScale() > before.fitScale;
        }""",
        arg=visible,
    )


def test_browse_lightbox_conditional_controls_keep_fitted_photo_size_stable(
    live_server, page,
):
    """Conditional bottom controls must not resize the fitted photo.

    A species-eligible photo shows a top-highlight control in the lightbox.
    Rejecting that photo hides the control after the flag write settles.  The
    bottom chrome may change internally, but its reserved viewport must remain
    stable so culling does not make the photo jump in size.
    """
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1600" height="1200" '
        'viewBox="0 0 1600 1200"><rect width="1600" height="1200" fill="#274"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()

    expect(page.locator(".lifelist-lb-panel")).to_be_visible()
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1600;
        }"""
    )
    before = page.evaluate(
        """() => ({
            wrapHeight: document.getElementById('lightboxWrap').clientHeight,
            fitScale: vireoLightboxViewport.fitScale(),
        })"""
    )

    second_id = live_server["data"]["photos"][1]
    page.keyboard.press("ArrowRight")
    page.wait_for_function(
        "photoId => vireoLightboxSession.displayedPhotoId() === photoId", arg=second_id
    )
    expect(page.locator(".lifelist-lb-panel")).to_be_hidden()
    page.wait_for_timeout(250)  # allow the debounced ResizeObserver refresh
    after_navigation = page.evaluate(
        """() => ({
            wrapHeight: document.getElementById('lightboxWrap').clientHeight,
            fitScale: vireoLightboxViewport.fitScale(),
        })"""
    )
    assert after_navigation["wrapHeight"] == before["wrapHeight"]
    assert abs(after_navigation["fitScale"] - before["fitScale"]) < 0.001

    first_id = live_server["data"]["photos"][0]
    page.keyboard.press("ArrowLeft")
    page.wait_for_function(
        "photoId => vireoLightboxSession.displayedPhotoId() === photoId", arg=first_id
    )
    expect(page.locator(".lifelist-lb-panel")).to_be_visible()

    page.keyboard.press("x")
    expect(page.locator("#lightboxFlagStatus")).to_have_text("Rejected")
    expect(page.locator(".lifelist-lb-panel")).to_be_hidden()
    page.wait_for_timeout(250)  # allow the debounced ResizeObserver refresh

    after = page.evaluate(
        """() => ({
            wrapHeight: document.getElementById('lightboxWrap').clientHeight,
            fitScale: vireoLightboxViewport.fitScale(),
        })"""
    )
    assert after["wrapHeight"] == before["wrapHeight"]
    assert abs(after["fitScale"] - before["fitScale"]) < 0.001


def test_browse_lightbox_view_menu_tracks_toolbar(live_server, page):
    """An open View menu stays anchored through viewport and control changes."""
    page.set_viewport_size({"width": 1000, "height": 700})
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.locator("#lightboxViewBtn").click()

    panel_tracks_button = """() => {
        const panel = document.getElementById('lightboxViewPanel');
        const button = document.getElementById('lightboxViewBtn');
        const p = panel.getBoundingClientRect();
        const b = button.getBoundingClientRect();
        const gutter = 8;
        const expectedLeft = Math.max(
            gutter,
            Math.min(b.left, Math.max(gutter, innerWidth - p.width - gutter)),
        );
        const expectedTop = Math.min(innerHeight - p.height - gutter, b.bottom + gutter);
        return panel.classList.contains('open')
            && Math.abs(p.left - expectedLeft) < 2
            && Math.abs(p.top - expectedTop) < 2
            && p.right <= innerWidth - gutter + 1;
    }"""
    page.wait_for_function(panel_tracks_button)

    # Narrowing the viewport condenses the toolbar and moves the View button.
    page.set_viewport_size({"width": 640, "height": 700})
    page.wait_for_function(panel_tracks_button)

    # A change to the sidebar source label must leave this menu anchored.
    page.evaluate(
        """() => {
            const source = document.getElementById('lightboxSourceControl');
            source.style.display = '';
            source.textContent = 'Viewing developed JPEG · Show original RAW';
        }"""
    )
    page.wait_for_function(panel_tracks_button)


# Gate two requests inside the page so the deep-link race is deterministic:
# hold /api/photos/<id> (the deep link's first await) and the first
# /api/photos/query POST (the workspace-scoped load a sort change starts while
# that await is pending). Patching window.fetch in an init script is enough —
# vireo-api.js captures window.fetch at load, which is after init scripts run.
_DEEP_LINK_REQUEST_GATE = """
(() => {
  const gate = { photoRelease: null, queryRelease: null, queryLanded: false };
  window.__vireoGate = gate;
  const targetPath = '/api/photos/__TARGET_ID__';
  const origFetch = window.fetch;
  window.fetch = function(input, init) {
    const self = this;
    const args = arguments;
    const url = String((input && input.url) || input || '');
    const method = String((init && init.method) || 'GET').toUpperCase();
    if (!gate.photoRelease && method === 'GET' && url.endsWith(targetPath)) {
      return new Promise(resolve => {
        gate.photoRelease = () => resolve(origFetch.apply(self, args));
      });
    }
    if (!gate.queryRelease && method === 'POST' && url.indexOf('/api/photos/query') !== -1) {
      return new Promise(resolve => {
        gate.queryRelease = () => resolve(
          origFetch.apply(self, args).then(async response => {
            // Body is buffered by the time a clone reads it, so this flips
            // once the app's own .text() is about to resolve too.
            try { await response.clone().text(); } catch (e) {}
            gate.queryLanded = true;
            return response;
          })
        );
      });
    }
    return origFetch.apply(self, args);
  };
})();
"""


def test_browse_lightbox_arrows_keep_one_to_one_on_photos_with_saved_edits(live_server, page):
    """A saved recipe carries ``version``; the lightbox's clipped copy does not.

    The clipped copy used to be written back onto the photo-list entry, so the
    next open fingerprinted it against the server's full recipe, saw an edit
    that never happened, and reloaded the render -- resetting 1:1 to fit.
    """
    url = live_server["url"]
    recipe = {"adjustments": {"exposure": 1.2, "shadows": 100.0}, "version": 1}
    buf = io.BytesIO()
    Image.new("RGB", (4000, 2000), (40, 120, 60)).save(buf, "JPEG", quality=50)
    jpeg = buf.getvalue()

    def _with_recipe(route):
        response = route.fetch()
        data = response.json()

        def _stamp(value):
            if isinstance(value, dict):
                if "id" in value and "filename" in value:
                    value["width"], value["height"] = 4000, 2000
                    value["edit_recipe"] = json.loads(json.dumps(recipe))
                    value.pop("render_key", None)
                for child in value.values():
                    _stamp(child)
            elif isinstance(value, list):
                for child in value:
                    _stamp(child)

        _stamp(data)
        route.fulfill(response=response, body=json.dumps(data), content_type="application/json")

    page.route(re.compile(r"/api/(library/resolve|photos/\d+$)"), _with_recipe)
    page.route(
        re.compile(r"/photos/\d+/(full|original|preview)"),
        lambda route: route.fulfill(body=jpeg, content_type="image/jpeg"),
    )

    inspect_on_open(page)
    page.goto(f"{url}/library")
    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function("vireoLightboxViewport.nativeZoom() > 1")

    page.keyboard.press("z")
    page.wait_for_function(
        "vireoLightboxViewport.isOneToOne() && !vireoLightboxViewport.pendingOneToOne()"
    )

    for _ in range(3):
        before = page.evaluate("vireoLightboxSession.requestedPhotoId()")
        with page.expect_response(re.compile(r"/api/photos/\d+$")):
            page.keyboard.press("ArrowRight")
        page.wait_for_function(
            "id => vireoLightboxSession.requestedPhotoId() !== id"
            " && vireoLightboxViewport.nativeZoom()"
            " && !vireoLightboxViewport.pendingOneToOne()",
            arg=before,
        )
        # Let the metadata response's recipe comparison run before asserting.
        page.wait_for_timeout(300)
        assert page.evaluate("vireoLightboxViewport.isOneToOne()") is True
        assert page.evaluate(
            "Math.abs(vireoLightboxViewport.zoom() - vireoLightboxViewport.nativeZoom()) < 0.01"
        )


def test_browse_lightbox_predecodes_adjacent_photo_for_current_source_tier(
    live_server, page
):
    """The next photo is decoded while the user is still viewing the current one."""
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/></svg>'
    )
    original_requests = []

    def serve_original(route):
        original_requests.append(route.request.url)
        route.fulfill(body=svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", serve_original)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")

    next_id = page.evaluate("window._lightboxPhotoList[1].id")
    page.evaluate("window._lbScheduleSourceSwap(100)")
    page.wait_for_function(
        """nextId => vireoLightboxSession.preloadStatus().adjacent.some(entry => (
            entry.photoId === nextId && entry.sourceKey === 'original' && entry.status === 'decoded'
        ))""",
        arg=next_id,
    )

    assert any(f"/photos/{next_id}/original" in url for url in original_requests)
    assert any(
        f"/photos/{next_id}/original" in url and "prefetch=1" in url
        for url in original_requests
    )
    assert "prefetch=1" in page.evaluate(
        "nextId => window._lbSrcUrl(nextId, 'original')", arg=next_id,
    )
    assert page.evaluate("vireoLightboxSession.requestedPhotoId()") != next_id


def test_browse_lightbox_warms_fit_window_and_reuses_it_on_reversal(live_server, page):
    """Fast steps and a reversal reuse decoded neighbors in a bounded window."""
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(
            body=base64.b64decode(_PNG_1X1), content_type="image/png"
        ),
    )
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").nth(1).dblclick()
    ids = page.evaluate("window._lightboxPhotoList.map(photo => photo.id)")
    page.wait_for_function(
        """ids => ids.every(id => vireoLightboxSession.preloadStatus().adjacent.some(
            entry => entry.photoId === id && entry.status === 'decoded'
        ))""",
        arg=[ids[0], *ids[2:5]],
    )
    assert page.evaluate("vireoLightboxSession.preloadStatus().adjacent.length") == 4

    # Two immediate steps use the head start built while viewing photo 2.
    for photo_id in ids[2:4]:
        page.keyboard.press("ArrowRight")
        page.wait_for_function(
            "id => vireoLightboxSession.displayedPhotoId() === id && !_lbVisualTransitionPending",
            arg=photo_id,
        )
        assert "prefetch=1" in page.locator("#lightboxImg").get_attribute("src")
    # The larger window still retains photo 1 after two forward steps.
    assert page.evaluate(
        "id => vireoLightboxSession.preloadStatus().adjacent.some(e => e.photoId === id && e.status === 'decoded')",
        ids[0],
    )
    assert page.evaluate("vireoLightboxSession.preloadStatus().adjacent.length") <= 5

    page.keyboard.press("ArrowLeft")
    page.wait_for_function("id => vireoLightboxSession.displayedPhotoId() === id", arg=ids[2])
    assert "prefetch=1" in page.locator("#lightboxImg").get_attribute("src")
    page.keyboard.press("Escape")
    assert page.evaluate("vireoLightboxSession.preloadStatus().adjacent.length") == 0


def test_browse_lightbox_queues_warmups_and_continues_past_failures(live_server, page):
    """A slow warmup permits cached neighbors to load; a rejected one gets a bounded retry."""
    held = []
    requests = []
    failing_id = None

    def serve_full(route):
        photo_id = int(re.search(r"/photos/(\d+)/", route.request.url)[1])
        if "prefetch=1" in route.request.url:
            requests.append(photo_id)
            if len(requests) == 1:
                held.append(route)
                return
            if photo_id == failing_id:
                route.fulfill(status=503, body="Busy")
                return
        route.fulfill(body=base64.b64decode(_PNG_1X1), content_type="image/png")

    page.route("**/photos/*/full*", serve_full)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").nth(1).dblclick()
    ids = page.evaluate("window._lightboxPhotoList.map(photo => photo.id)")
    failing_id = ids[2]
    page.wait_for_function(
        "vireoLightboxSession.preloadStatus().adjacent.some(entry => entry.status === 'loading')"
    )
    page.wait_for_timeout(200)
    assert requests[0] == failing_id
    assert set(requests) == {failing_id, ids[0], ids[3], ids[4]}
    assert len(held) == 1
    held.pop().fulfill(status=503, body="Busy")
    page.wait_for_function(
        """ids => ids.every(id => vireoLightboxSession.preloadStatus().adjacent.some(
            entry => entry.photoId === id && entry.status === 'decoded'
        ))""",
        arg=[ids[0], ids[3], ids[4]],
    )
    page.wait_for_function(
        "vireoLightboxSession.preloadStatus().exhaustedRetries > 0"
    )
    page.wait_for_timeout(800)
    assert requests.count(failing_id) == 2
    assert requests[0] == failing_id
    assert set(requests[:4]) == {failing_id, ids[0], ids[3], ids[4]}


def test_browse_lightbox_pauses_fit_warmups_during_source_upgrade(live_server, page):
    """Finishing a Fit warmup cannot queue more work ahead of a pending zoom image."""
    held_fit = []
    held_original = []
    fit_requests = []
    original_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000">'
        '<rect width="4000" height="2000" fill="#274"/></svg>'
    )

    def serve_full(route):
        """Hold the first neighboring preview until the zoom upgrade is pending."""
        if "prefetch=1" in route.request.url:
            fit_requests.append(route.request.url)
            if len(fit_requests) == 1:
                held_fit.append(route)
                return
        route.fulfill(body=base64.b64decode(_PNG_1X1), content_type="image/png")

    def serve_original(route):
        """Stall the visible upgrade while allowing later original warmups."""
        if "prefetch=1" not in route.request.url and not held_original:
            held_original.append(route)
            return
        route.fulfill(body=original_svg, content_type="image/svg+xml")

    page.route("**/photos/*/full*", serve_full)
    page.route("**/photos/*/original*", serve_original)
    # Saturate the pool with one held request to exercise the no-spare-slot path.
    _use_single_preload_slot(page)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    page.locator(".lv-card").nth(1).dblclick()
    page.wait_for_function(
        """_lbFullUsesOriginal === false && vireoLightboxSession.preloadStatus().adjacent.some(
            entry => entry.status === 'loading'
        )"""
    )
    page.evaluate("vireoLightboxViewport.setZoom(2)")
    page.wait_for_timeout(200)
    assert len(held_original) == 1
    assert page.evaluate("_lbCurrentSrcKey") == "full"
    assert page.evaluate("_lbDesiredSrcKey") == "original"
    assert len(held_fit) == 1
    held_fit.pop().fulfill(body=base64.b64decode(_PNG_1X1), content_type="image/png")
    page.wait_for_function(
        "vireoLightboxSession.preloadStatus().adjacent.some(entry => entry.status === 'decoded')"
    )
    page.wait_for_timeout(200)
    assert len(fit_requests) == 1

    held_original[0].fulfill(body=original_svg, content_type="image/svg+xml")
    page.wait_for_function(
        """_lbCurrentSrcKey === 'original' && vireoLightboxSession.preloadStatus().adjacent.some(
            entry => entry.sourceKey === 'original' && entry.status === 'decoded'
        )"""
    )


@pytest.mark.parametrize("failed_tier,needed_pixels", [("full", 100), ("2560", 2300), ("3840", 3200)])
@pytest.mark.parametrize("superseded", [False, True])
def test_browse_lightbox_resumes_warmups_after_source_failure(
    live_server, page, failed_tier, needed_pixels, superseded,
):
    """A failed tier releases the queue while retaining the usable original."""
    held_neighbor = []
    held_tier = []
    failure_enabled = False
    neighbor_requests = []
    original_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000">'
        '<rect width="4000" height="2000" fill="#274"/></svg>'
    )

    def serve_photo(route):
        """Keep one neighbor and the selected failing tier pending independently."""
        url = route.request.url
        speculative = "prefetch=1" in url
        if (failure_enabled and "/original" not in url and not speculative
                and not any(held.request.url == url for held in held_tier)):
            held_tier.append(route)
            return
        if "/original" in url:
            if speculative:
                neighbor_requests.append(url)
                if len(neighbor_requests) == 1:
                    held_neighbor.append(route)
                    return
            route.fulfill(body=original_svg, content_type="image/svg+xml")
        else:
            route.fulfill(
                body=original_svg.replace('width="4000"', 'width="1920"').replace('height="2000"', 'height="960"'),
                content_type="image/svg+xml",
            )

    page.route("**/photos/*/full*", serve_photo)
    page.route("**/photos/*/original*", serve_photo)
    page.route("**/photos/*/preview?*", serve_photo)
    # Saturate the pool with one held request to exercise the no-spare-slot path.
    _use_single_preload_slot(page)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    page.locator(".lv-card").nth(1).dblclick()
    page.wait_for_function("_lbFullUsesOriginal === false && _lbFullLongEdge !== null")
    page.evaluate("vireoLightboxViewport.setZoom(100)")
    page.wait_for_function(
        """_lbCurrentSrcKey === 'original' && vireoLightboxSession.preloadStatus().adjacent.some(
            entry => entry.sourceKey === 'original' && entry.status === 'loading'
        )"""
    )
    # Chromium serves a repeated <img> URL straight from the renderer's
    # in-memory image cache without any network request, so re-requesting the
    # /full tier the lightbox opened with would never reach the route (and so
    # could never fail). Stamp a fresh edit version on the photo so the tier
    # under test is genuinely fetched, as it is after an edit or cache eviction.
    page.evaluate("_lbEditVersionByPhoto[String(vireoLightboxSession.requestedPhotoId())] = 'retry'")
    failure_enabled = True
    target = "/full" if failed_tier == "full" else f"size={failed_tier}"
    with page.expect_request(lambda request: target in request.url and "prefetch=1" not in request.url):
        page.evaluate(
            "pixels => _lbScheduleSourceSwap(pixels / (_lbPhotoW * vireoLightboxViewport.fitScale() * devicePixelRatio))",
            needed_pixels,
        )
    assert page.evaluate("_lbDesiredSrcKey") == failed_tier
    assert len(held_neighbor) == 1
    held_neighbor[0].fulfill(body=original_svg, content_type="image/svg+xml")
    page.wait_for_function(
        "vireoLightboxSession.preloadStatus().adjacent.some(entry => entry.status === 'decoded')"
    )
    page.wait_for_timeout(200)
    assert len(neighbor_requests) == 1
    assert len(held_tier) == 1
    expected_source = "original"
    if superseded:
        expected_source, next_pixels = ("2560", 2300) if failed_tier == "3840" else ("3840", 3200)
        with page.expect_request(
            lambda request: f"size={expected_source}" in request.url and "prefetch=1" not in request.url
        ):
            page.evaluate(
                "pixels => _lbScheduleSourceSwap(pixels / (_lbPhotoW * vireoLightboxViewport.fitScale() * devicePixelRatio))",
                next_pixels,
            )
    held_tier[0].fulfill(status=503, body="Transient tier failure")
    if superseded:
        page.wait_for_timeout(200)
        assert page.evaluate("_lbDesiredSrcKey") == expected_source
        assert len(neighbor_requests) == 1
        assert len(held_tier) == 2
        held_tier[1].fulfill(body=original_svg, content_type="image/svg+xml")
    page.wait_for_function("_lbDesiredSrcKey === _lbCurrentSrcKey", timeout=5000)
    page.wait_for_function(
        """source => vireoLightboxSession.preloadStatus().adjacent.filter(
            entry => entry.sourceKey === source && entry.status === 'decoded'
        ).length === 2""",
        arg=expected_source,
    )
    assert page.evaluate("_lbCurrentSrcKey") == expected_source


@pytest.mark.parametrize("neighbor_fails", [False, True])
def test_browse_lightbox_original_waits_for_slow_neighbor_queue(live_server, page, neighbor_fails):
    """The original dwell cannot spend retries competing with slow Fit generation."""
    current_id = live_server["data"]["photos"][0]
    live_server["db"].conn.execute(
        "UPDATE photos SET width=4000, height=2000 WHERE id=?", (current_id,),
    )
    live_server["db"].conn.commit()
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960">'
        '<rect width="1920" height="960" fill="#274"/></svg>'
    )
    held_fit = []
    original_requests = []

    def serve_full(route):
        """Hold the first adjacent render longer than both original dwell attempts."""
        if "prefetch=1" in route.request.url and (
            not held_fit or (neighbor_fails and len(held_fit) == 1 and route.request.url == held_fit[0].request.url)
        ):
            held_fit.append(route)
            return
        route.fulfill(body=full_svg, content_type="image/svg+xml")

    def serve_original(route):
        """Record whether the original competes with a neighboring render."""
        original_requests.append(route.request.url)
        route.fulfill(body=full_svg, content_type="image/svg+xml")

    page.route("**/photos/*/full*", serve_full)
    page.route("**/photos/*/original*", serve_original)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    page.wait_for_function("vireoLightboxSession.preloadStatus().originalWaiting")
    page.wait_for_timeout(1600)
    assert len(held_fit) == 1
    assert original_requests == []
    if neighbor_fails:
        with page.expect_request(lambda request: request.url == held_fit[0].request.url):
            held_fit[0].fulfill(status=503, body="Temporary neighbor failure")
        # The request event can arrive before Playwright invokes its route
        # handler. Wait for the parked retry before inspecting or releasing it.
        deadline = time.monotonic() + 5
        while len(held_fit) < 2 and time.monotonic() < deadline:
            page.wait_for_timeout(10)
        assert original_requests == []
        assert len(held_fit) == 2
        held_fit[1].fulfill(body=full_svg, content_type="image/svg+xml")
    else:
        held_fit[0].fulfill(body=full_svg, content_type="image/svg+xml")
    page.wait_for_function("vireoLightboxSession.preloadStatus().original && vireoLightboxSession.preloadStatus().original.status === 'decoded'")
    assert len(original_requests) == 1
    assert "prefetch=1" in original_requests[0]


@pytest.mark.parametrize("retired_source", ["full", "original"])
@pytest.mark.parametrize("action", ["navigate", "zoom", "reopen"])
def test_browse_lightbox_keeps_pruned_request_in_flight_until_response(
    live_server, page, retired_source, action,
):
    """Changing the navigation window cannot reuse an occupied server slot."""
    current_id = live_server["data"]["photos"][0]
    live_server["db"].conn.execute(
        "UPDATE photos SET width=4000, height=2000 WHERE id=?", (current_id,),
    )
    live_server["db"].conn.commit()
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960">'
        '<rect width="1920" height="960" fill="#274"/></svg>'
    )
    held = []
    speculative_requests = []

    def serve_photo(route):
        """Keep one server response pending even after the viewer retires it."""
        if "prefetch=1" in route.request.url:
            speculative_requests.append(route.request.url)
            if f"/{retired_source}" in route.request.url and not held:
                held.append(route)
                return
        route.fulfill(body=svg, content_type="image/svg+xml")

    page.route("**/photos/*/full*", serve_photo)
    page.route("**/photos/*/original*", serve_photo)
    # Saturate the pool with one held request to exercise the no-spare-slot path.
    _use_single_preload_slot(page)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    page.locator(".lv-card").first.dblclick()
    page.wait_for_function(
        "source => vireoLightboxSession.preloadStatus().inFlight && vireoLightboxSession.preloadStatus().inFlight.sourceKey === source",
        arg=retired_source,
    )
    page.wait_for_timeout(100)
    assert len(held) == 1
    # Routed images may be transferred again when a decoded warmup becomes
    # visible; only a new URL represents extra background work here.
    before = set(speculative_requests)
    page.evaluate("window.__retiredWarmup = vireoLightboxSession.preloadStatus().inFlight")
    if action == "zoom":
        page.evaluate("vireoLightboxViewport.setZoom(100)")
        page.wait_for_function("_lbCurrentSrcKey === 'original'")
    else:
        if action == "reopen":
            page.keyboard.press("Escape")
        target_id = page.evaluate(
            """() => {
                var target = _lightboxPhotoList[3];
                openLightbox(target.id, target.filename, _lightboxPhotoList);
                return target.id;
            }"""
        )
        page.wait_for_function("id => vireoLightboxSession.displayedPhotoId() === id", arg=target_id)
    page.evaluate("vireoLightboxSession.clearAdjacent(); vireoLightboxSession.scheduleAdjacent(_lbCurrentSrcKey)")
    page.wait_for_timeout(1600)
    assert set(speculative_requests) == before
    assert page.evaluate("vireoLightboxSession.preloadStatus().inFlight !== null")
    held[0].fulfill(body=svg, content_type="image/svg+xml")
    page.wait_for_function(
        """action => vireoLightboxSession.preloadStatus().adjacent.some(
            entry => entry.photoId === _lightboxPhotoList[action === 'zoom' ? 1 : 4].id &&
                entry.sourceKey === (action === 'zoom' ? 'original' : 'full') && entry.status === 'decoded'
        ) && vireoLightboxSession.preloadStatus().inFlight === null""",
        arg=action,
    )
    # The wider window may reuse URLs already fetched before the hold.
    # The decoded entries above verify that the queue resumed either way.
    if action != "zoom":
        assert page.evaluate(
            "vireoLightboxSession.preloadStatus().adjacent.every(entry => entry.requestId !== window.__retiredWarmup.requestId)"
        )


def test_browse_lightbox_close_discards_pending_warmup_queue(live_server, page):
    """A late image completion after close cannot start the remaining warmups."""
    held = []

    def serve_full(route):
        if "prefetch=1" in route.request.url:
            held.append(route)
            return
        route.fulfill(body=base64.b64decode(_PNG_1X1), content_type="image/png")

    page.route("**/photos/*/full*", serve_full)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").nth(1).dblclick()
    page.wait_for_function(
        "vireoLightboxSession.preloadStatus().adjacent.some(entry => entry.status === 'loading')"
    )
    page.wait_for_timeout(100)
    assert len(held) == 3
    page.keyboard.press("Escape")
    for route in held:
        route.fulfill(body=base64.b64decode(_PNG_1X1), content_type="image/png")
    page.wait_for_timeout(200)
    assert len(held) == 3
    assert page.evaluate("vireoLightboxSession.preloadStatus().adjacent.length") == 0
    assert page.evaluate("vireoLightboxSession.preloadStatus().adjacentScheduled") is False


def test_browse_lightbox_preloads_current_original_after_preview_settles(
    live_server, page
):
    """The current photo's 100% source is decoded after a short dwell at Fit."""
    current_id = live_server["data"]["photos"][0]
    live_server["db"].conn.execute(
        "UPDATE photos SET width=4000, height=2000 WHERE id=?",
        (current_id,),
    )
    live_server["db"].conn.commit()
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960" '
        'viewBox="0 0 1920 960"><rect width="1920" height="960" fill="#274"/></svg>'
    )
    original_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/></svg>'
    )
    original_requests = []

    def serve_original(route):
        original_requests.append(route.request.url)
        route.fulfill(body=original_svg, content_type="image/svg+xml")

    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    page.route("**/photos/*/original*", serve_original)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")

    assert page.evaluate("vireoLightboxSession.requestedPhotoId()") == current_id
    page.wait_for_timeout(800)
    assert original_requests == []
    page.wait_for_function(
        """photoId => vireoLightboxSession.preloadStatus().original && (
            vireoLightboxSession.preloadStatus().original.photoId === photoId &&
            vireoLightboxSession.preloadStatus().original.status === 'decoded'
        )""",
        arg=current_id,
    )

    assert any(f"/photos/{current_id}/original" in url for url in original_requests)
    assert all("prefetch=1" in url for url in original_requests)
    assert "prefetch=1" in page.evaluate(
        "photoId => window._lbSrcUrl(photoId, 'original')", arg=current_id,
    )
    assert page.evaluate("window._lbCurrentSrcKey") == "full"


def test_browse_lightbox_waits_for_fit_image_before_preloading_original(
    live_server, page
):
    """A slow Fit render is not made slower by a competing original request."""
    current_id = live_server["data"]["photos"][0]
    db = live_server["db"]
    db.conn.execute(
        "UPDATE photos SET width=4000, height=2000 WHERE id=?",
        (current_id,),
    )
    db.conn.commit()
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960" '
        'viewBox="0 0 1920 960"><rect width="1920" height="960" fill="#274"/></svg>'
    )
    original_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/></svg>'
    )
    held_full = {}
    original_requests = []

    def hold_full(route):
        if f"/photos/{current_id}/full" in route.request.url:
            held_full["route"] = route
        else:
            # Neighbor warmups must finish before the current original starts.
            route.fulfill(body=full_svg, content_type="image/svg+xml")

    def serve_original(route):
        original_requests.append(route.request.url)
        route.fulfill(body=original_svg, content_type="image/svg+xml")

    page.route("**/photos/*/full*", hold_full)
    page.route("**/photos/*/original*", serve_original)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    page.wait_for_function("window._lbFullUsesOriginal === false")
    page.wait_for_timeout(800)

    assert "route" in held_full
    assert original_requests == []

    held_full.pop("route").fulfill(body=full_svg, content_type="image/svg+xml")
    page.wait_for_function(
        """photoId => vireoLightboxSession.preloadStatus().original && (
            vireoLightboxSession.preloadStatus().original.photoId === photoId &&
            vireoLightboxSession.preloadStatus().original.status === 'decoded'
        )""",
        arg=current_id,
    )


def test_browse_lightbox_skips_original_when_full_covers_one_to_one(
    live_server, page
):
    """Small photos stay on /full at 100%, so warming /original is wasteful."""
    current_id = live_server["data"]["photos"][0]
    db = live_server["db"]
    db.conn.execute(
        "UPDATE photos SET width=1600, height=800 WHERE id=?",
        (current_id,),
    )
    db.conn.commit()
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1600" height="800" '
        'viewBox="0 0 1600 800"><rect width="1600" height="800" fill="#274"/></svg>'
    )
    original_requests = []

    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )

    def serve_original(route):
        original_requests.append(route.request.url)
        route.fulfill(body=svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", serve_original)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    page.wait_for_function("vireoLightboxViewport.nativeZoom() !== null")
    page.wait_for_timeout(800)

    assert page.evaluate("window._lbPickSourceKey(vireoLightboxViewport.nativeZoom())") == "full"
    assert original_requests == []
    assert page.evaluate("vireoLightboxSession.preloadStatus().original") is None


def test_browse_lightbox_cancels_original_warmup_when_zoom_leaves_fit(
    live_server, page
):
    """A visible intermediate-tier upgrade takes priority over background warming."""
    current_id = live_server["data"]["photos"][0]
    db = live_server["db"]
    db.conn.execute(
        "UPDATE photos SET width=4000, height=2000 WHERE id=?",
        (current_id,),
    )
    db.conn.commit()
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960" '
        'viewBox="0 0 1920 960"><rect width="1920" height="960" fill="#274"/></svg>'
    )
    preview_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="2560" height="1280" '
        'viewBox="0 0 2560 1280"><rect width="2560" height="1280" fill="#274"/></svg>'
    )
    original_requests = []

    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    page.route(
        "**/photos/*/preview?size=2560*",
        lambda route: route.fulfill(body=preview_svg, content_type="image/svg+xml"),
    )

    def serve_original(route):
        original_requests.append(route.request.url)
        route.fulfill(body=preview_svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", serve_original)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    page.wait_for_function("vireoLightboxSession.preloadStatus().originalScheduled")

    selected_key = page.evaluate(
        """() => {
            let zoom = 1.01;
            while (zoom < vireoLightboxViewport.nativeZoom() && window._lbPickSourceKey(zoom) === 'full') {
                zoom += 0.05;
            }
            const key = window._lbPickSourceKey(zoom);
            vireoLightboxViewport.setZoom(zoom);
            return key;
        }"""
    )
    assert selected_key == "2560"
    page.wait_for_timeout(800)

    assert original_requests == []
    assert page.evaluate("vireoLightboxSession.preloadStatus().originalScheduled") is False
    assert page.evaluate("vireoLightboxSession.preloadStatus().original") is None


def test_browse_lightbox_does_not_preload_when_full_already_uses_original(
    live_server, page
):
    """Full-resolution preview mode must not request the original twice."""
    db = live_server["db"]
    db.catalog_settings.update(
        db.catalog_key,
        config_overrides={"preview_max_size": 0},
    )
    db.commit()
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/></svg>'
    )
    original_requests = []

    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )

    def serve_original(route):
        original_requests.append(route.request.url)
        route.fulfill(body=svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", serve_original)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function("window._lbFullUsesOriginal === true")
    page.wait_for_timeout(800)

    assert original_requests == []
    assert page.evaluate("vireoLightboxSession.preloadStatus().original") is None


def test_browse_lightbox_resize_deferred_during_transition_reapplies_after_load(
    live_server, page
):
    """A resize queued while a navigation transition is pending must re-run
    once the incoming photo decodes; otherwise a DPR/viewport change made
    just before navigation would leave the incoming image on a stale source
    tier until the user triggers another resize or zoom.
    """
    first_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/></svg>'
    )
    next_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="3000" height="3000" '
        'viewBox="0 0 3000 3000"><rect width="3000" height="3000" fill="#426"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=first_svg, content_type="image/svg+xml"),
    )

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")
    page.locator(".lv-card").nth(1).wait_for(state="visible")
    next_id = page.evaluate("Number(document.querySelectorAll('.lv-card')[1].dataset.photo)")
    # Keep the incoming preview cold so navigation waits for the held original.
    page.route(f"**/photos/{next_id}/full*", lambda route: route.abort())
    held_original = {}

    def hold_next_original(route):
        if f"/photos/{next_id}/original" in route.request.url:
            held_original["route"] = route
            return
        route.fulfill(body=first_svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", hold_next_original)

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 4000;
        }"""
    )

    # Prime the outgoing viewport so navigation triggers a real transition.
    page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            window._lbCurrentSrcKey = 'original';
            vireoLightboxViewport.applyView({
                zoom: vireoLightboxViewport.nativeZoom(),
                centerX: 0.24,
                centerY: 0.70,
                oneToOne: true,
            });
            vireoLightboxViewport.save(vireoLightboxSession.requestedPhotoId());
        }"""
    )

    # Instrument the deferred-refresh flush so we can verify it fires once the
    # transition ends. Observe source requests at the host boundary to verify
    # resize never reselects the frozen outgoing bitmap during the transition.
    page.evaluate(
        """() => {
            window.__flushCalls = 0;
            window.__originalFlush = vireoLightboxViewport.flushDeferredLayout;
            vireoLightboxViewport = Object.freeze({...vireoLightboxViewport, flushDeferredLayout: function() {
                window.__flushCalls += 1;
                return window.__originalFlush.apply(this, arguments);
            }});
            window.__sourceCallsWhilePending = 0;
            window.__originalSourceSwap = window._lbScheduleSourceSwap;
            window._lbScheduleSourceSwap = function() {
                if (window._lbVisualTransitionPending) {
                    window.__sourceCallsWhilePending += 1;
                }
                return window.__originalSourceSwap.apply(this, arguments);
            };
        }"""
    )

    # Kick off navigation and, while the transition is pending, queue a
    # resize-style refresh that requests a source-tier update. The 100ms
    # debounce timer will fire before the incoming image decodes.
    page.keyboard.press("ArrowRight")
    page.wait_for_function("() => window._lbVisualTransitionPending === true")
    page.evaluate(
        """() => {
            // Dispatch a window resize event; the lightbox resize handler
            // calls scheduleLightboxLayoutRefresh(true).
            window.dispatchEvent(new Event('resize'));
        }"""
    )

    # Let the debounce timer fire while the transition is still pending. The
    # early return preserves the deferred source-tier intent instead of
    # selecting a source for the frozen outgoing bitmap.
    page.wait_for_timeout(200)
    assert page.evaluate("window.__sourceCallsWhilePending") == 0
    assert page.evaluate("window.__flushCalls") == 0

    # Complete the incoming image load.
    held_original.pop("route").fulfill(
        body=next_svg, content_type="image/svg+xml"
    )
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return window._lbVisualTransitionPending === false
                && img && img.complete && img.naturalWidth === 3000;
        }"""
    )

    # handleInitialImageLoad drains the deferred refresh via the flush, which
    # in turn reschedules the resize handler so the incoming photo picks up
    # the queued source-tier update instead of dropping it on the floor.
    page.wait_for_function(
        "() => window.__flushCalls >= 1",
        timeout=1000,
    )
    page.evaluate(
        """() => {
            window._lbScheduleSourceSwap = window.__originalSourceSwap;
            delete window.__originalSourceSwap;
            vireoLightboxViewport = Object.freeze({...vireoLightboxViewport, flushDeferredLayout: window.__originalFlush});
            delete window.__originalFlush;
        }"""
    )


def test_browse_lightbox_mid_transition_save_keeps_navigation_handoff(
    live_server, page
):
    """A save while the outgoing bitmap is frozen keeps the handed-off viewport.

    Regression: while _lbVisualTransitionPending is true, vireoLightboxSession.requestedPhotoId()
    already points at the incoming photo but the DOM transform still belongs
    to the outgoing bitmap. The save must use the pending navigation handoff,
    rather than re-reading that transitional DOM state.
    """
    first_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/>'
        '<circle cx="1000" cy="1400" r="180" fill="#fff"/></svg>'
    )
    next_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="3000" height="3000" '
        'viewBox="0 0 3000 3000"><rect width="3000" height="3000" fill="#426"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=first_svg, content_type="image/svg+xml"),
    )

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")
    page.locator(".lv-card").nth(1).wait_for(state="visible")
    next_id = page.evaluate("Number(document.querySelectorAll('.lv-card')[1].dataset.photo)")
    # Keep the incoming preview cold so navigation waits for the held original.
    page.route(f"**/photos/{next_id}/full*", lambda route: route.abort())
    held_original = {}

    def hold_next_original(route):
        if f"/photos/{next_id}/original" in route.request.url:
            held_original["route"] = route
            return
        route.fulfill(body=first_svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", hold_next_original)

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 4000;
        }"""
    )

    outgoing = page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            window._lbCurrentSrcKey = 'original';
            vireoLightboxViewport.applyView({
                zoom: vireoLightboxViewport.nativeZoom(),
                centerX: 0.20,
                centerY: 0.75,
                oneToOne: true,
            });
            vireoLightboxViewport.save(vireoLightboxSession.requestedPhotoId());
            return vireoLightboxViewport.currentView();
        }"""
    )

    # Prime a distinctive old viewport for the incoming photo. Navigation
    # must ignore it in favor of the current outgoing viewport.
    incoming_id = page.evaluate("Number(document.querySelectorAll('.lv-card')[1].dataset.photo)")
    intended = {"zoom": 2.5, "centerX": 0.80, "centerY": 0.15}
    page.evaluate(
        """([id, state]) => {
            saveViewportForTest(id, {
                zoom: state.zoom,
                centerX: state.centerX,
                centerY: state.centerY,
                oneToOne: false,
                pending1To1: false,
            });
        }""",
        [incoming_id, intended],
    )

    page.locator("[title='Next (→)']").click()
    expect(page.locator("#lightboxCounter")).to_contain_text("1 /")
    page.wait_for_function("() => window._lbVisualTransitionPending === true")
    page.wait_for_function("() => vireoLightboxSession.requestedPhotoId() === Number(document.querySelectorAll('.lv-card')[1].dataset.photo)")
    page.wait_for_timeout(50)
    deadline = time.time() + 2
    while "route" not in held_original and time.time() < deadline:
        page.wait_for_timeout(10)
    assert "route" in held_original

    # Simulate the user pressing another arrow / closing the lightbox before
    # the incoming image finishes decoding: openLightbox / lightboxNav /
    # closeLightbox all call vireoLightboxViewport.save(vireoLightboxSession.requestedPhotoId()) in this
    # state. The DOM transform is still the outgoing bitmap's.
    saved_during_transition = page.evaluate(
        """(id) => {
            const returned = vireoLightboxViewport.save(id);
            return {
                returned: returned,
                stored: vireoLightboxViewport.savedView(id),
            };
        }""",
        incoming_id,
    )

    # The stored state for the incoming photo should be the pending handoff,
    # not the stale per-photo viewport primed above.
    stored = saved_during_transition["stored"]
    assert stored is not None
    assert abs(stored["zoom"] - outgoing["zoom"]) < 0.05
    assert abs(stored["centerX"] - outgoing["centerX"]) < 0.05
    assert abs(stored["centerY"] - outgoing["centerY"]) < 0.05
    assert abs(stored["centerX"] - intended["centerX"]) > 0.1

    held_original.pop("route").fulfill(
        body=next_svg, content_type="image/svg+xml"
    )
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return window._lbVisualTransitionPending === false
                && img && img.complete && img.naturalWidth === 3000;
        }"""
    )


def test_browse_lightbox_clears_transition_state_when_incoming_image_errors(
    live_server, page
):
    """A non-'original' image error must clear _lbVisualTransitionPending.

    Regression: handleInitialImageError's early-return path (taken when the
    failing tier isn't the /original fallback candidate) previously left
    _lbVisualTransitionPending true indefinitely. That kept the metadata
    callback skipping layout updates and made vireoLightboxViewport.save treat the
    incoming photo as still mid-transition, freezing the outgoing transform on
    screen until the lightbox was closed or another navigation succeeded.
    """
    first_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/>'
        '<circle cx="1000" cy="1400" r="180" fill="#fff"/></svg>'
    )

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")
    page.locator(".lv-card").nth(1).wait_for(state="visible")
    next_id = page.evaluate("Number(document.querySelectorAll('.lv-card')[1].dataset.photo)")

    def route_full(route):
        # Fail the incoming photo's /full tier; the outgoing photo's /full
        # still resolves normally so we can enter the mid-navigation window.
        if f"/photos/{next_id}/full" in route.request.url:
            route.fulfill(status=404, body=b"", content_type="text/plain")
            return
        route.fulfill(body=first_svg, content_type="image/svg+xml")

    page.route("**/photos/*/full*", route_full)

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 4000;
        }"""
    )

    # A fit-view navigation opens the incoming photo at _lbCurrentSrcKey='full'
    # with _lbVisualTransitionPending=true. The /full request then 404s, so
    # handleInitialImageError takes the non-'original' early-return path.
    page.locator("[title='Next (→)']").click()
    page.wait_for_function(
        "() => vireoLightboxSession.requestedPhotoId() === Number(document.querySelectorAll('.lv-card')[1].dataset.photo)"
    )

    page.wait_for_function(
        "() => window._lbVisualTransitionPending === false",
        timeout=3000,
    )
    expect(page.locator("#lightboxFilename")).to_have_text(
        page.locator(".lv-card").nth(1).get_attribute("data-filename")
    )
    expect(page.locator("#lightboxCounter")).to_contain_text("2 /")
    assert page.evaluate(
        "!document.getElementById('lightboxActions').inert"
    )

    # With the pending flag cleared, saving the current photo's viewport must
    # go through the normal (non-guard) path — the guard block only activates
    # while a transition is pending — so the incoming photo id is a legal
    # save target rather than a frozen-outgoing snapshot sink.
    saved = page.evaluate(
        """() => {
            const id = vireoLightboxSession.requestedPhotoId();
            const returned = vireoLightboxViewport.save(id);
            return {
                returned: returned,
                pendingFlag: window._lbVisualTransitionPending,
            };
        }"""
    )
    assert saved["pendingFlag"] is False
    assert saved["returned"] is not None


def test_browse_lightbox_defers_overlays_while_visual_transition_pending(
    live_server, page
):
    """Detection boxes must not paint against the frozen outgoing bitmap.

    Regression: while `_lbVisualTransitionPending` is true the transform is
    intentionally held on the outgoing image so the swap looks atomic. The
    metadata fetch usually resolves before the incoming bitmap decodes, and
    the metadata callback triggers `_lbLoadDetections` for the incoming
    photo. Without deferral the box overlays render into
    `#lightboxDetections` — a child of `#lightboxTransform` — using the
    incoming photo's coordinates but drawn over the still-frozen outgoing
    bitmap, briefly flashing next-photo boxes over the previous image.
    """
    first_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/>'
        '<circle cx="1000" cy="1400" r="180" fill="#fff"/></svg>'
    )
    next_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="3000" height="3000" '
        'viewBox="0 0 3000 3000"><rect width="3000" height="3000" fill="#426"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=first_svg, content_type="image/svg+xml"),
    )

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")
    page.locator(".lv-card").nth(1).wait_for(state="visible")
    next_id = page.evaluate("Number(document.querySelectorAll('.lv-card')[1].dataset.photo)")
    # Keep the incoming preview cold so navigation waits for the held original.
    page.route(f"**/photos/{next_id}/full*", lambda route: route.abort())

    held_original = {}

    def hold_next_original(route):
        if f"/photos/{next_id}/original" in route.request.url:
            held_original["route"] = route
            return
        route.fulfill(body=first_svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", hold_next_original)

    detection_requests = []

    def serve_detections(route):
        detection_requests.append(route.request.url)
        # Two boxes for the incoming photo, one for the outgoing photo so
        # differentiating between "no detections yet" and "outgoing detections
        # still showing" would be trivial had the regression re-surfaced.
        if f"/api/detections/{next_id}" in route.request.url:
            body = (
                '[{"box_x":0.1,"box_y":0.2,"box_w":0.15,"box_h":0.20,'
                '"category":"bird","detector_confidence":0.9},'
                '{"box_x":0.5,"box_y":0.6,"box_w":0.12,"box_h":0.10,'
                '"category":"bird","detector_confidence":0.8}]'
            )
        else:
            body = (
                '[{"box_x":0.3,"box_y":0.3,"box_w":0.1,"box_h":0.1,'
                '"category":"bird","detector_confidence":0.7}]'
            )
        route.fulfill(body=body, content_type="application/json")

    page.route("**/api/detections/*", serve_detections)

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 4000;
        }"""
    )
    # Trigger 1:1 so the arrow navigation opens the incoming photo at /original
    # (which we hold below to keep the transition pending).
    page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            window._lbCurrentSrcKey = 'original';
            vireoLightboxViewport.applyView({
                zoom: vireoLightboxViewport.nativeZoom(),
                centerX: 0.5,
                centerY: 0.5,
                oneToOne: true,
            });
            vireoLightboxViewport.save(vireoLightboxSession.requestedPhotoId());
        }"""
    )

    page.locator("[title='Next (→)']").click()
    expect(page.locator("#lightboxCounter")).to_contain_text("1 /")
    page.wait_for_function("() => window._lbVisualTransitionPending === true")
    page.wait_for_function("() => vireoLightboxSession.requestedPhotoId() === Number(document.querySelectorAll('.lv-card')[1].dataset.photo)")

    # Wait for the incoming photo's metadata /api/photos/{id} to have resolved
    # (which normally fires the detection load) while the image is still held.
    page.wait_for_function(
        """nextId => window._lbPhotoDataByPhoto
            && Object.prototype.hasOwnProperty.call(
                window._lbPhotoDataByPhoto, String(nextId)
            )""",
        arg=next_id,
    )

    deadline = time.time() + 2
    while "route" not in held_original and time.time() < deadline:
        page.wait_for_timeout(10)
    assert "route" in held_original

    # Give the deferred detection fetch a chance to have (incorrectly) fired.
    page.wait_for_timeout(80)

    during_pending = page.evaluate(
        """() => {
            const container = document.getElementById('lightboxDetections');
            return {
                pending: window._lbVisualTransitionPending,
                childCount: container ? container.childElementCount : -1,
                deferred: typeof window._lbDeferredOverlayApply === 'function',
            };
        }"""
    )
    assert during_pending["pending"] is True, (
        "test setup: transition should still be pending while image is held"
    )
    assert during_pending["childCount"] == 0, (
        "detection boxes rendered against the frozen outgoing transform"
    )
    assert during_pending["deferred"] is True, (
        "overlay render was not deferred while the transition was pending"
    )
    # And the network fetch itself should not have gone out yet for the
    # incoming photo — the deferral holds both the request and the render.
    assert not any(
        f"/api/detections/{next_id}" in url for url in detection_requests
    ), "detection request for the incoming photo fired while transition pending"

    held_original.pop("route").fulfill(
        body=next_svg, content_type="image/svg+xml"
    )

    page.wait_for_function(
        "() => window._lbVisualTransitionPending === false"
    )
    # Once the transition clears, the deferred overlay work runs and the
    # incoming photo's detection boxes render normally.
    page.wait_for_function(
        """() => {
            const container = document.getElementById('lightboxDetections');
            return container && container.childElementCount === 2;
        }""",
        timeout=3000,
    )
    assert any(
        f"/api/detections/{next_id}" in url for url in detection_requests
    ), "detection fetch never fired after transition cleared"


def test_browse_lightbox_pending_high_zoom_survives_native_zoom_race(live_server, page):
    """A saved zoom > 4 is not lost when native zoom is unknown at first apply.

    Race: if /api/photos/<id> resolves before the image load event,
    vireoLightboxViewport.applyPendingRestore runs while vireoLightboxViewport.nativeZoom() is null. The
    fallback max clamps zoom to 4, so the pending state must be kept (not
    cleared) so a later apply, once native zoom is known, can restore the
    original high zoom.
    """
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/>'
        '<circle cx="1000" cy="1400" r="180" fill="#fff"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.route(
        "**/photos/*/original*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 4000;
        }"""
    )

    # Establish native zoom and pick a target zoom > 4 that is within the
    # real max (nativeZoom * 4) so it would survive an accurate apply.
    setup = page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            const native = vireoLightboxViewport.nativeZoom();
            const target = Math.min(native * 2, native * 4 - 0.5);
            return {native: native, target: target};
        }"""
    )
    assert setup["native"] is not None and setup["native"] > 2.0
    assert setup["target"] > 4.0

    # Simulate the race: native zoom unknown when the pending high-zoom
    # state is applied (e.g. API fetch resolved before image load).
    degraded = page.evaluate(
        """(target) => {
            vireoLightboxViewport.invalidateGeometry();
            vireoLightboxViewport.beginPhoto(vireoLightboxSession.requestedPhotoId(), {
                fallbackViewportState: {
                zoom: target, centerX: 0.3, centerY: 0.6,
                oneToOne: false, pending1To1: false,
            }
            });
            const applied = vireoLightboxViewport.applyPendingRestore();
            return {
                applied: applied,
                zoom: vireoLightboxViewport.zoom(),
                stillPending: vireoLightboxViewport.snapshot().pendingRestore !== null,
            };
        }""",
        setup["target"],
    )
    assert degraded["applied"] is True
    # Clamped to the fallback max while native zoom was unknown...
    assert abs(degraded["zoom"] - 4.0) < 0.01
    # ...but the pending state must survive so it can be retried.
    assert degraded["stillPending"] is True

    # Native zoom becomes known (image load path): the high zoom is
    # restored accurately and the pending state is finally cleared.
    restored = page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            vireoLightboxViewport.applyPendingRestore();
            return {
                zoom: vireoLightboxViewport.zoom(),
                stillPending: vireoLightboxViewport.snapshot().pendingRestore !== null,
            };
        }"""
    )
    assert abs(restored["zoom"] - setup["target"]) < 0.1
    assert restored["stillPending"] is False


def test_browse_lightbox_manual_zoom_cancels_pending_restore(live_server, page):
    """A manual wheel zoom cancels a still-armed pending viewport restore.

    Regression: vireoLightboxViewport.snapshot().pendingRestore is intentionally kept until native
    zoom is known so a high-zoom restore survives the metadata/image-load
    race (see test above). But that same window let a later
    vireoLightboxViewport.applyPendingRestore() (image-load callback) snap the
    viewport back after the user had already zoomed the new photo. A
    user-driven viewport mutation must cancel the pending restore.
    """
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#274"/>'
        '<circle cx="1000" cy="1400" r="180" fill="#fff"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.route(
        "**/photos/*/original*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 4000;
        }"""
    )

    # Arm a high-zoom restore while native zoom is unknown — this is the
    # carried-navigation race where the pending state survives an async
    # retry (the precondition for the snap-back bug).
    setup = page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            const native = vireoLightboxViewport.nativeZoom();
            const target = Math.min(native * 2, native * 4 - 0.5);
            vireoLightboxViewport.invalidateGeometry();
            vireoLightboxViewport.beginPhoto(vireoLightboxSession.requestedPhotoId(), {
                fallbackViewportState: {
                zoom: target, centerX: 0.3, centerY: 0.6,
                oneToOne: false, pending1To1: false,
            }
            });
            vireoLightboxViewport.applyPendingRestore();
            return {
                native: native,
                target: target,
                stillPending: vireoLightboxViewport.snapshot().pendingRestore !== null,
            };
        }"""
    )
    assert setup["native"] is not None and setup["native"] > 2.0
    # Sanity: pending must survive the native-zoom race, else there is no bug.
    assert setup["stillPending"] is True

    # The user manually zooms out with the wheel over the image.
    page.locator("#lightboxWrap").hover()
    page.mouse.wheel(0, 600)

    after_wheel = page.evaluate(
        """() => ({
            zoom: vireoLightboxViewport.zoom(),
            stillPending: vireoLightboxViewport.snapshot().pendingRestore !== null,
        })"""
    )
    # The manual wheel zoom must have cancelled the pending restore...
    assert after_wheel["stillPending"] is False
    # ...and produced a zoom clearly distinct from the stale pending target.
    assert abs(after_wheel["zoom"] - setup["target"]) > 0.5

    # A later image-load retry (native zoom now known) must NOT snap the
    # viewport back to the stale pending state.
    retried = page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            const applied = vireoLightboxViewport.applyPendingRestore();
            return {applied: applied, zoom: vireoLightboxViewport.zoom()};
        }"""
    )
    assert retried["applied"] is False
    assert abs(retried["zoom"] - after_wheel["zoom"]) < 0.01


def test_browse_lightbox_one_to_one_nav_falls_back_when_original_fails(live_server, page):
    """1:1 arrow navigation falls back to /full when the original is unavailable."""
    image_body = base64.b64decode(_PNG_1X1)
    page.route("**/photos/*/original*", lambda route: route.fulfill(status=503, body="missing"))
    page.route("**/photos/*/full*", lambda route: route.fulfill(body=image_body, content_type="image/png"))

    url = live_server["url"]
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.evaluate(
        """() => {
            setViewportNativeZoomForTest(2);
            vireoLightboxViewport.setZoom(2);
            vireoLightboxViewport.cancelPendingZoom();
        }"""
    )

    page.locator("[title='Next (→)']").click()
    expect(page.locator("#lightboxCounter")).to_contain_text("2 /")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return window._lbCurrentSrcKey === 'full' && img && img.complete && img.naturalWidth > 0;
        }"""
    )
    assert "/full" in page.locator("#lightboxImg").get_attribute("src")


@pytest.mark.parametrize("late_metadata", [False, True], ids=["early-metadata", "late-metadata"])
@pytest.mark.parametrize("fallback_fails", [False, True], ids=["fallback-loads", "fallback-fails"])
def test_browse_lightbox_restored_pending_one_to_one_waits_for_fallback_after_initial_original_fails(
    live_server, page, late_metadata, fallback_fails
):
    """A restored pending 1:1 must not snap on /full after initial /original fails."""
    page.add_init_script(
        "Object.defineProperty(window, 'devicePixelRatio', { value: 1, configurable: true });"
    )
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="600" height="400" '
        'viewBox="0 0 600 400"><rect width="600" height="400" fill="#274"/></svg>'
    )
    fallback_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="2560" height="1600" '
        'viewBox="0 0 2560 1600"><rect width="2560" height="1600" fill="#642"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    held_initial = {}
    page.route("**/photos/1/full*", lambda route: held_initial.update(full=route))
    page.route("**/api/photos/1", lambda route: held_initial.update(metadata=route))

    def release_metadata():
        held_initial.pop("metadata").fulfill(
            json={
                "id": 1,
                "filename": "restored-pending.jpg",
                "width": 4000,
                "height": 2500,
                "flag": "none",
                "wildlife_excluded": False,
            }
        )
        page.wait_for_function("window._lbPhotoW === 4000")

    page.route("**/photos/*/original*", lambda route: route.abort())
    held_fallback = {}

    def hold_fallback(route):
        if "released" in held_fallback:
            route.fulfill(body=fallback_svg, content_type="image/svg+xml")
        else:
            held_fallback["route"] = route

    page.route("**/photos/*/preview?size=2560*", hold_fallback)
    page.route("**/photos/*/preview?size=3840*", hold_fallback)

    url = live_server["url"]
    page.set_viewport_size({"width": 900, "height": 700})
    inspect_on_open(page)
    page.goto(f"{url}/library")
    page.locator(".lv-card").first.wait_for(state="visible")

    page.evaluate(
        """() => {
            saveViewportForTest(Number(document.querySelector(".lv-card").dataset.photo), {
                zoom: 1,
                centerX: 0.5,
                centerY: 0.5,
                oneToOne: true,
                pending1To1: true,
            });
        }"""
    )
    page.locator(".lv-card").first.dblclick()
    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")

    deadline = time.monotonic() + 5
    while len(held_initial) < 2 and time.monotonic() < deadline:
        page.wait_for_timeout(25)
    assert "full" in held_initial and "metadata" in held_initial
    if not late_metadata:
        release_metadata()
    held_initial.pop("full").fulfill(body=full_svg, content_type="image/svg+xml")

    deadline = time.time() + 3
    while "route" not in held_fallback and time.time() < deadline:
        page.wait_for_timeout(25)
    assert "route" in held_fallback, page.evaluate(
        """() => ({
            pending: vireoLightboxViewport.pendingOneToOne(),
            zoom: vireoLightboxViewport.zoom(),
            nativeZoom: vireoLightboxViewport.nativeZoom(),
            currentSource: window._lbCurrentSrcKey,
            desiredSource: window._lbDesiredSrcKey,
            originalUnavailable: window._lbOriginalUnavailable,
            pendingViewport: vireoLightboxViewport.snapshot().pendingRestore,
            imgComplete: document.getElementById('lightboxImg')?.complete,
            naturalWidth: document.getElementById('lightboxImg')?.naturalWidth,
        })"""
    )

    # Metadata arriving while the sharper preview is held must not resolve
    # 1:1 from the small /full bitmap and cancel the fallback upgrade.
    if late_metadata:
        release_metadata()

    waiting = page.evaluate(
        """() => ({
            pending: vireoLightboxViewport.pendingOneToOne(),
            zoom: vireoLightboxViewport.zoom(),
            currentSource: window._lbCurrentSrcKey,
            desiredSource: window._lbDesiredSrcKey,
        })"""
    )
    assert waiting["pending"] is True
    assert abs(waiting["zoom"] - 1) < 0.001
    assert waiting["currentSource"] == "full"
    assert waiting["desiredSource"] in ("2560", "3840")

    if fallback_fails:
        held_fallback.pop("route").abort()
        page.wait_for_function("vireoLightboxViewport.pendingOneToOne() === false", timeout=3000)
        assert page.evaluate("window._lbDesiredSrcKey") == "full"
        assert page.evaluate("window._lbCurrentSrcKey") == "full"
        assert page.evaluate("vireoLightboxViewport.snapshot().oneToOneAnchor") is None
        assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 1) < 0.001
        expect(page.locator("#lightboxZoomBadge")).not_to_contain_text("Loading")
        return

    held_fallback["released"] = True
    held_fallback.pop("route").fulfill(
        body=fallback_svg, content_type="image/svg+xml"
    )
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return (window._lbCurrentSrcKey === '2560' || window._lbCurrentSrcKey === '3840')
                && vireoLightboxViewport.pendingOneToOne() === false
                && img && img.complete && img.naturalWidth === 2560
                && vireoLightboxViewport.nativeZoom()
                && Math.abs(vireoLightboxViewport.zoom() - vireoLightboxViewport.nativeZoom()) < 0.01;
        }""",
        timeout=8000,
    )


def test_browse_lightbox_one_to_one_uses_device_pixels_and_natural_layout(live_server, page):
    """1:1 uses natural image coordinates and maps source pixels to device pixels."""
    page.add_init_script(
        "Object.defineProperty(window, 'devicePixelRatio', { value: 2, configurable: true });"
    )
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#3a7"/>'
        '<path d="M0 0L4000 2000M4000 0L0 2000" stroke="#fff" stroke-width="12"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )
    page.route(
        "**/photos/*/original*",
        lambda route: route.fulfill(body=svg, content_type="image/svg+xml"),
    )

    # Late fixture metadata must not replace the synthetic image geometry
    # with null dimensions while native zoom or its source swap is pending.
    def force_photo_dims(route):
        resp = route.fetch()
        data = resp.json()
        data["width"] = 4000
        data["height"] = 2000
        route.fulfill(response=resp, json=data)

    page.route(re.compile(r"/api/photos/\d+$"), force_photo_dims)

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 4000;
        }"""
    )
    page.wait_for_function(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            return vireoLightboxViewport.nativeZoom() > 1;
        }"""
    )

    page.keyboard.press("z")
    # The /full source is already at the original's resolution, so the 1:1 snap
    # applies synchronously — but under CPU contention the 'z' keydown can be
    # processed slightly after page.keyboard.press resolves. Wait for the snap
    # to land before sampling layout so the metrics read can't race it.
    page.wait_for_function(
        """() => (
            vireoLightboxViewport.zoom() > 1.001 &&
            vireoLightboxViewport.nativeZoom() > 1 &&
            vireoLightboxViewport.fitScale() > 0 &&
            !vireoLightboxViewport.pendingOneToOne()
        )"""
    )
    metrics = page.evaluate(
        """() => {
            const t = document.getElementById('lightboxTransform');
            const rect = t.getBoundingClientRect();
            return {
                dpr: window.devicePixelRatio,
                zoom: vireoLightboxViewport.zoom(),
                nativeZoom: vireoLightboxViewport.nativeZoom(),
                fitScale: vireoLightboxViewport.fitScale(),
                styleWidth: t.style.width,
                styleHeight: t.style.height,
                rectWidth: rect.width,
                rectHeight: rect.height,
            };
        }"""
    )

    expected_native_zoom = (1 / metrics["dpr"]) / metrics["fitScale"]
    assert abs(metrics["nativeZoom"] - expected_native_zoom) < 0.01
    assert abs(metrics["zoom"] - metrics["nativeZoom"]) < 0.01
    assert metrics["styleWidth"] == "4000px"
    assert metrics["styleHeight"] == "2000px"
    assert abs(metrics["rectWidth"] - 2000) < 2
    assert abs(metrics["rectHeight"] - 1000) < 2


def test_browse_lightbox_pending_one_to_one_guard_schedules_sharper_source(
    live_server, page
):
    """If native 1:1 needs a sharper source, the guard must queue that source."""
    page.add_init_script(
        "Object.defineProperty(window, 'devicePixelRatio', { value: 2, configurable: true });"
    )
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960" '
        'viewBox="0 0 1920 960"><rect width="1920" height="960" fill="#274"/></svg>'
    )
    original_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#3a7"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    held_original = {}

    def hold_original(route):
        if "released" in held_original:
            route.fulfill(body=original_svg, content_type="image/svg+xml")
        elif "route" not in held_original:
            held_original["route"] = route
        else:
            route.fulfill(body=original_svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", hold_original)

    # Late fixture metadata must not replace the synthetic image geometry
    # with null dimensions while native zoom or its source swap is pending.
    def force_photo_dims(route):
        resp = route.fetch()
        data = resp.json()
        data["width"] = 4000
        data["height"] = 2000
        route.fulfill(response=resp, json=data)

    page.route(re.compile(r"/api/photos/\d+$"), force_photo_dims)

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    page.locator(".lv-card").first.wait_for(state="visible")
    page.locator(".lv-card").first.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1920;
        }"""
    )

    state = page.evaluate(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            window._lbCurrentSrcKey = 'full';
            window._lbDesiredSrcKey = 'full';
            vireoLightboxViewport.setZoom(1);
            vireoLightboxViewport.beginPhoto(vireoLightboxSession.requestedPhotoId(), {
                fallbackViewportState: {zoom: 1, oneToOne: true}
            });
            vireoLightboxViewport.recomputeNativeZoom();
            vireoLightboxViewport.applyPendingOneToOne();
            return {
                pending: vireoLightboxViewport.pendingOneToOne(),
                zoom: vireoLightboxViewport.zoom(),
                nativeZoom: vireoLightboxViewport.nativeZoom(),
                currentSource: window._lbCurrentSrcKey,
                desiredSource: window._lbDesiredSrcKey,
            };
        }"""
    )
    assert state["pending"] is True
    assert abs(state["zoom"] - 1) < 0.001
    assert state["nativeZoom"] > 1
    assert state["currentSource"] == "full"
    assert state["desiredSource"] == "original"

    deadline = time.time() + 2
    while "route" not in held_original and time.time() < deadline:
        page.wait_for_timeout(25)
    assert "route" in held_original

    held_original["released"] = True
    held_original.pop("route").fulfill(
        body=original_svg,
        content_type="image/svg+xml",
    )
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return window._lbCurrentSrcKey === 'original'
                && vireoLightboxViewport.pendingOneToOne() === false
                && img && img.complete && img.naturalWidth === 4000
                && Math.abs(vireoLightboxViewport.zoom() - vireoLightboxViewport.nativeZoom()) < 0.01;
        }"""
    )


def test_browse_lightbox_resize_preserves_deferred_one_to_one(live_server, page):
    """A viewport resize while 'loading 1:1' must not drop the deferred snap."""
    page.add_init_script(
        "Object.defineProperty(window, 'devicePixelRatio', { value: 2, configurable: true });"
    )
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960" '
        'viewBox="0 0 1920 960"><rect width="1920" height="960" fill="#274"/></svg>'
    )
    original_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="4000" height="2000" '
        'viewBox="0 0 4000 2000"><rect width="4000" height="2000" fill="#3a7"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    held_original = {}

    def hold_first_original(route):
        if "released" in held_original:
            route.fulfill(body=original_svg, content_type="image/svg+xml")
        elif "route" not in held_original:
            held_original["route"] = route
        else:
            route.fulfill(body=original_svg, content_type="image/svg+xml")

    page.route("**/photos/*/original*", hold_first_original)

    # The fixture photos are seeded without width/height, so /api/photos/<id>
    # returns width=null. When that async metadata fetch resolves it overwrites
    # the _lbPhotoW=4000 injected below with null (app: `_lbPhotoW = data.width
    # || null`), which nulls vireoLightboxViewport.nativeZoom(). Depending on whether that lands
    # before or after the native-zoom reads below, the test either crashed
    # ("None is not defined") or hung waiting for native zoom to settle. Force
    # real dimensions into the metadata response so _lbPhotoW stays 4000 and
    # native zoom is stable for the duration of the test.
    def force_photo_dims(route):
        resp = route.fetch()
        data = resp.json()
        data["width"] = 4000
        data["height"] = 2000
        route.fulfill(response=resp, json=data)

    page.route(re.compile(r"/api/photos/\d+$"), force_photo_dims)

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1920;
        }"""
    )
    page.wait_for_function(
        """() => {
            window._lbPhotoW = 4000;
            window._lbPhotoH = 2000;
            vireoLightboxViewport.recomputeNativeZoom();
            return vireoLightboxViewport.nativeZoom() > 1;
        }"""
    )

    page.keyboard.press("z")
    page.wait_for_function(
        "vireoLightboxViewport.pendingOneToOne() === true && window._lbDesiredSrcKey === 'original'"
    )
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 1) < 0.001
    assert page.evaluate("window._lbCurrentSrcKey") == "full"

    # Wait until the deferred swap has actually issued the held /original
    # request — i.e. we are genuinely in the "loading 1:1" state Codex flagged.
    # The swap is scheduled on a debounced timer, so allow generous headroom:
    # under CPU contention (e.g. a full e2e run) that timer plus the preloader
    # round-trip can take well over 2s, and a too-tight deadline here fails the
    # assert before the request is even captured.
    deadline = time.time() + 5
    while "route" not in held_original and time.time() < deadline:
        page.wait_for_timeout(25)
    assert "route" in held_original

    # Stash the pre-resize native zoom in a page variable rather than reading it
    # into Python and interpolating it back. During the deferred /original swap
    # vireoLightboxViewport.nativeZoom() can be transiently unset; a Python None then formats into the
    # wait expression as the literal `None`, which throws "None is not defined"
    # in JS. Guard that it is a finite number first, then compare in-page.
    page.wait_for_function(
        "typeof vireoLightboxViewport.nativeZoom() === 'number' && isFinite(vireoLightboxViewport.nativeZoom())"
    )
    page.evaluate("window._lbNativeZoomBaseline = vireoLightboxViewport.nativeZoom()")

    # Resize while the high-res source is still loading. The image is 4000px
    # wide so vireoLightboxViewport.fitScale() (hence vireoLightboxViewport.nativeZoom()) is width-constrained; shrinking
    # the viewport width forces a deterministic vireoLightboxViewport.nativeZoom() change once the
    # resize handler runs. The handler recomputes vireoLightboxViewport.nativeZoom() unconditionally
    # (before any pending-state logic), so the change below is a fix-independent
    # signal that the debounced handler has actually executed — no fixed sleep.
    page.set_viewport_size({"width": 640, "height": 800})
    page.wait_for_function(
        "Math.abs(vireoLightboxViewport.nativeZoom() - window._lbNativeZoomBaseline) > 0.1"
    )

    # The resize handler has now run while /original is still held. Pre-fix it
    # cleared vireoLightboxViewport.pendingOneToOne() and retargeted the swap back to /full, so releasing
    # /original below no longer snaps to 1:1 — the deferred zoom request was
    # silently dropped and the snap assertion times out (hard regression).
    original_route = held_original.pop("route")
    held_original["released"] = True
    original_route.fulfill(body=original_svg, content_type="image/svg+xml")

    # Post-fix the deferred intent survives the resize, so the lightbox still
    # snaps to true 1:1 on /original. Pre-fix this never completes (the snap was
    # dropped) and the wait times out — making the regression a hard failure.
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return window._lbCurrentSrcKey === 'original'
                && vireoLightboxViewport.pendingOneToOne() === false
                && img && img.complete && img.naturalWidth === 4000
                && Math.abs(vireoLightboxViewport.zoom() - vireoLightboxViewport.nativeZoom()) < 0.01;
        }""",
        timeout=8000,
    )


def test_browse_lightbox_does_not_retry_original_after_unavailable(live_server, page):
    """After /original fails, source selection should stay on preview/full tiers."""
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="8000" height="4000" '
        'viewBox="0 0 8000 4000"><rect width="8000" height="4000" fill="#246"/></svg>'
    )
    fallback_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="3840" height="1920" '
        'viewBox="0 0 3840 1920"><rect width="3840" height="1920" fill="#642"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    page.route(
        "**/photos/*/original*",
        lambda route: route.abort(),
    )
    page.route(
        "**/photos/*/preview?size=3840*",
        lambda route: route.fulfill(body=fallback_svg, content_type="image/svg+xml"),
    )

    url = live_server["url"]
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 8000;
        }"""
    )
    choices = page.evaluate(
        """() => {
            window._lbOriginalUnavailable = true;
            vireoLightboxViewport.setZoom(2);
            vireoLightboxViewport.invalidateGeometry();
            const unknownDimsChoice = window._lbPickSourceKey();
            window._lbPhotoW = 8000;
            window._lbPhotoH = 4000;
            window._lbFullLongEdge = 1000;
            setViewportFitScaleForTest(0.1);
            setViewportNativeZoomForTest(100);
            vireoLightboxViewport.setZoom(100);
            const largeNeededChoice = window._lbPickSourceKey();
            return { unknownDimsChoice, largeNeededChoice };
        }"""
    )

    assert choices["unknownDimsChoice"] == "full"
    assert choices["largeNeededChoice"] == "3840"

    page.evaluate(
        """() => {
            window._lbOriginalUnavailable = false;
            vireoLightboxViewport.setZoom(100);
            setViewportNativeZoomForTest(100);
            window._lbFullLongEdge = 1000;
            window._lbScheduleSourceSwap();
        }"""
    )
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return window._lbOriginalUnavailable &&
                   window._lbCurrentSrcKey === '3840' &&
                   img && img.complete && img.naturalWidth === 3840;
        }"""
    )


def test_browse_lightbox_waits_for_fallback_tier_after_original_fails(live_server, page):
    """If /original fails, deferred 1:1 waits for the best preview fallback."""
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960" '
        'viewBox="0 0 1920 960"><rect width="1920" height="960" fill="#246"/></svg>'
    )
    fallback_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="3840" height="1920" '
        'viewBox="0 0 3840 1920"><rect width="3840" height="1920" fill="#642"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    page.route("**/photos/*/original*", lambda route: route.abort())
    held_fallback = {}

    def hold_3840(route):
        if "released" in held_fallback:
            route.fulfill(body=fallback_svg, content_type="image/svg+xml")
        elif "route" not in held_fallback:
            held_fallback["route"] = route
        else:
            route.fulfill(body=fallback_svg, content_type="image/svg+xml")

    page.route("**/photos/*/preview?size=3840*", hold_3840)

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1920;
        }"""
    )

    page.evaluate(
        """() => {
            window._lbPhotoW = null;
            window._lbPhotoH = null;
            window._lbOriginalUnavailable = false;
            window._lbCurrentSrcKey = 'full';
            vireoLightboxViewport.invalidateGeometry();
            vireoLightboxViewport.setZoom(1);
            window.toggleLightboxZoom();
        }"""
    )

    deadline = time.time() + 2
    while "route" not in held_fallback and time.time() < deadline:
        page.wait_for_timeout(25)
    assert "route" in held_fallback
    waiting = page.evaluate(
        """() => ({
            pending: vireoLightboxViewport.pendingOneToOne(),
            zoom: vireoLightboxViewport.zoom(),
            currentSource: window._lbCurrentSrcKey,
            desiredSource: window._lbDesiredSrcKey,
        })"""
    )
    assert waiting["pending"] is True
    assert abs(waiting["zoom"] - 1) < 0.001
    assert waiting["currentSource"] == "full"
    assert waiting["desiredSource"] == "3840"

    before_resize_transform = page.evaluate("document.getElementById('lightboxTransform').style.transform")
    page.set_viewport_size({"width": 760, "height": 800})
    page.wait_for_function(
        "before => document.getElementById('lightboxTransform').style.transform !== before",
        arg=before_resize_transform,
    )
    after_resize = page.evaluate(
        """() => ({
            pending: vireoLightboxViewport.pendingOneToOne(),
            zoom: vireoLightboxViewport.zoom(),
            currentSource: window._lbCurrentSrcKey,
            desiredSource: window._lbDesiredSrcKey,
        })"""
    )
    assert after_resize["pending"] is True
    assert abs(after_resize["zoom"] - 1) < 0.001
    assert after_resize["currentSource"] == "full"
    assert after_resize["desiredSource"] == "3840"

    fallback_route = held_fallback.pop("route")
    held_fallback["released"] = True
    fallback_route.fulfill(body=fallback_svg, content_type="image/svg+xml")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return window._lbCurrentSrcKey === '3840'
                && vireoLightboxViewport.pendingOneToOne() === false
                && img && img.complete && img.naturalWidth === 3840
                && vireoLightboxViewport.zoom() > 1;
        }"""
    )


def test_browse_lightbox_ignores_stale_original_failure_after_nav(live_server, page):
    """A late /original error from the previous photo must not poison the next photo."""
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="8000" height="4000" '
        'viewBox="0 0 8000 4000"><rect width="8000" height="4000" fill="#246"/></svg>'
    )
    held_original = {}

    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )

    def hold_original(route):
        if "route" not in held_original:
            held_original["route"] = route
        else:
            route.abort()

    page.route("**/photos/*/original*", hold_original)

    url = live_server["url"]
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    # This test needs to own the one /original request it later aborts. The
    # normal fit-view warmup can otherwise win the route race under a slow CI
    # runner, leaving the actual source-swap request to fail immediately and
    # turning the final abort into an unrelated preload failure.
    page.evaluate("vireoLightboxSession = Object.freeze({...vireoLightboxSession, scheduleOriginal() {}})")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 8000;
        }"""
    )

    with page.expect_request("**/photos/*/original*"):
        page.evaluate(
            """() => {
                window._lbPhotoW = 8000;
                window._lbPhotoH = 4000;
                window._lbFullLongEdge = 1000;
                window._lbOriginalUnavailable = false;
                vireoLightboxViewport.setZoom(100);
                setViewportNativeZoomForTest(100);
                window._lbCurrentSrcKey = 'full';
                window._lbScheduleSourceSwap();
            }"""
        )
    deadline = time.time() + 2
    while "route" not in held_original and time.time() < deadline:
        page.wait_for_timeout(25)
    assert "route" in held_original

    page.evaluate(
        """() => {
            const next = window._lightboxPhotoList[1];
            window.openLightbox(next.id, next.filename, window._lightboxPhotoList);
        }"""
    )
    page.wait_for_function("vireoLightboxSession.requestedPhotoId() === window._lightboxPhotoList[1].id")
    with page.expect_event(
        "requestfailed",
        predicate=lambda request: "/original" in request.url,
    ):
        held_original.pop("route").abort()

    assert page.evaluate("window._lbOriginalUnavailable") is False


def test_browse_lightbox_deferred_one_to_one_survives_original_failure_to_fallback(
    live_server, page
):
    """Codex P2: a deferred 1:1 must not snap on the upscaled /full when
    /original fails while a higher preview tier is still being fetched.

    When the user presses z before photo dimensions are known and /original
    then fails, the error path reschedules to the sharpest remaining tier.
    The inline resolve must stay deferred while that upgrade is queued —
    otherwise it snaps on the upscaled /full (soft-1:1 flash) and its trailing
    reschedule retargets the swap back to /full, canceling the upgrade and
    stranding the user on /full forever.

    Integer-only tier math (600 -> 2560, devicePixelRatio 1) makes
    _lbPickSourceKey land deterministically so the regression is a hard
    failure rather than a float-boundary coin flip.
    """
    page.add_init_script(
        "Object.defineProperty(window, 'devicePixelRatio', { value: 1, configurable: true });"
    )
    # /full is a small upscaled preview (600px); 1:1 genuinely needs a higher
    # tier. With dims unknown the lightbox can't tell the photo is large, so on
    # /original failure _lbPickSourceKey(vireoLightboxViewport.nativeZoom()) reads the 600px /full
    # decode (== recorded _lbFullLongEdge) and returns 'full' — the boundary
    # that defeats the tier-rank guard the pre-fix code relied on.
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="600" height="400" '
        'viewBox="0 0 600 400"><rect width="600" height="400" fill="#274"/></svg>'
    )
    fallback_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="2560" height="1600" '
        'viewBox="0 0 2560 1600"><rect width="2560" height="1600" fill="#642"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    page.route("**/photos/*/original*", lambda route: route.abort())
    held_fallback = {}

    def hold_fallback(route):
        if held_fallback.get("released"):
            route.fulfill(body=fallback_svg, content_type="image/svg+xml")
        elif "route" not in held_fallback:
            held_fallback["route"] = route
        else:
            route.fulfill(body=fallback_svg, content_type="image/svg+xml")

    page.route(
        "**/photos/*/preview?size=2560*",
        hold_fallback,
    )
    page.route(
        "**/photos/*/preview?size=3840*",
        hold_fallback,
    )

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 600;
        }"""
    )

    # Simulate pressing z while photo dimensions are still unknown: bump
    # _lbOpenSeq so the in-flight /api/photos dims callback bails (it cannot
    # repopulate _lbPhotoW), then clear dims and toggle. With nativeZoom
    # unknown the deferred path schedules a swap to /original.
    page.evaluate(
        """() => {
            vireoLightboxSession.begin(vireoLightboxSession.requestedPhotoId());
            window._lbPhotoW = null;
            window._lbPhotoH = null;
            vireoLightboxViewport.invalidateGeometry();
            window._lbOriginalUnavailable = false;
            window._lbCurrentSrcKey = 'full';
            window.toggleLightboxZoom();
        }"""
    )
    page.wait_for_function(
        "vireoLightboxViewport.pendingOneToOne() === true && window._lbDesiredSrcKey === 'original'"
    )
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 1) < 0.001
    assert page.evaluate("window._lbCurrentSrcKey") == "full"

    # /original aborts. The fix must keep the deferral pending and retarget the
    # swap at the sharpest remaining preview tier (a real upgrade vs. /full).
    # Pre-fix the inline resolve snapped on /full (pickSourceKey == 'full', so
    # the tier-rank guard 0 < 0 did not defer) and its trailing reschedule
    # retargeted the swap back to 'full', so this state is never reached and
    # the wait fails fast.
    page.wait_for_function(
        """() => window._lbOriginalUnavailable === true
            && vireoLightboxViewport.pendingOneToOne() === true
            && window._lbCurrentSrcKey === 'full'
            && (window._lbDesiredSrcKey === '2560' || window._lbDesiredSrcKey === '3840')""",
        timeout=6000,
    )
    assert abs(page.evaluate("vireoLightboxViewport.zoom()") - 1) < 0.001

    # The queued state above is intentionally transient in production. Keep
    # the fallback decode parked until after it has been observed so a fast
    # runner cannot complete the swap and clear vireoLightboxViewport.pendingOneToOne() first.
    deadline = time.time() + 8
    while "route" not in held_fallback and time.time() < deadline:
        page.wait_for_timeout(25)
    assert "route" in held_fallback
    fallback_route = held_fallback.pop("route")
    held_fallback["released"] = True
    fallback_route.fulfill(body=fallback_svg, content_type="image/svg+xml")

    # Once the fallback tier becomes the current source the deferred snap
    # completes at true 1:1 on that tier — never stranded on the upscaled /full.
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return (window._lbCurrentSrcKey === '2560' || window._lbCurrentSrcKey === '3840')
                && vireoLightboxViewport.pendingOneToOne() === false
                && img && img.complete && img.naturalWidth === 2560
                && vireoLightboxViewport.nativeZoom()
                && Math.abs(vireoLightboxViewport.zoom() - vireoLightboxViewport.nativeZoom()) < 0.01;
        }""",
        timeout=8000,
    )


def test_browse_lightbox_resize_preserves_post_original_failure_fallback(
    live_server, page
):
    """Codex P2 (Thread 11): a viewport resize while the post-/original-failure
    fallback tier is still loading must not cancel that upgrade.

    Repro: press z with dims unknown -> /original aborts -> the error path
    keeps the deferral pending and queues the sharpest remaining preview tier
    (2560/3840). While that tier is still loading the user resizes. The resize
    recovery path used to re-derive the swap target from vireoLightboxViewport.nativeZoom(), which —
    because /original is unavailable and the current source is the upscaled
    /full — reflects the /full decode, so it re-picked 'full', canceled the
    in-flight fallback upgrade, and snapped a soft 1:1 on /full. Post-fix the
    deferred intent (and the higher-tier target) survives the resize.
    """
    full_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="960" '
        'viewBox="0 0 1920 960"><rect width="1920" height="960" fill="#246"/></svg>'
    )
    fallback_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="2560" height="1600" '
        'viewBox="0 0 2560 1600"><rect width="2560" height="1600" fill="#642"/></svg>'
    )
    page.route(
        "**/photos/*/full*",
        lambda route: route.fulfill(body=full_svg, content_type="image/svg+xml"),
    )
    page.route("**/photos/*/original*", lambda route: route.abort())
    held_fallback = {}

    def hold_fallback(route):
        # Hold the most recent fallback-tier request (2560 or 3840) until the
        # test explicitly releases it. The resize re-arms the swap, so a later
        # request supersedes the earlier held one — keep only the live route.
        if "released" in held_fallback:
            route.fulfill(body=fallback_svg, content_type="image/svg+xml")
        else:
            held_fallback["route"] = route

    page.route("**/photos/*/preview?size=2560*", hold_fallback)
    page.route("**/photos/*/preview?size=3840*", hold_fallback)

    url = live_server["url"]
    page.set_viewport_size({"width": 1000, "height": 800})
    inspect_on_open(page)
    page.goto(f"{url}/library")

    first_card = page.locator(".lv-card").first
    first_card.wait_for(state="visible")
    first_card.dblclick()

    expect(page.locator("#lightboxOverlay")).to_have_class("lightbox-overlay active")
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return img && img.complete && img.naturalWidth === 1920;
        }"""
    )

    page.evaluate(
        """() => {
            window._lbPhotoW = null;
            window._lbPhotoH = null;
            window._lbOriginalUnavailable = false;
            window._lbCurrentSrcKey = 'full';
            vireoLightboxViewport.invalidateGeometry();
            vireoLightboxViewport.setZoom(1);
            window.toggleLightboxZoom();
        }"""
    )

    # /original aborts; the deferred 1:1 must now be pending against the
    # sharpest remaining preview tier (a real upgrade vs. the /full it is on).
    deadline = time.time() + 3
    while "route" not in held_fallback and time.time() < deadline:
        page.wait_for_timeout(25)
    assert "route" in held_fallback
    waiting = page.evaluate(
        """() => ({
            pending: vireoLightboxViewport.pendingOneToOne(),
            zoom: vireoLightboxViewport.zoom(),
            currentSource: window._lbCurrentSrcKey,
            desiredSource: window._lbDesiredSrcKey,
        })"""
    )
    assert waiting["pending"] is True
    assert abs(waiting["zoom"] - 1) < 0.001
    assert waiting["currentSource"] == "full"
    assert waiting["desiredSource"] in ("2560", "3840")

    # Stash the pre-resize native zoom in a page variable rather than reading it
    # into Python and interpolating it back. While the fallback tier is loading
    # vireoLightboxViewport.nativeZoom() can be transiently unset; a Python None then formats into the
    # wait expression as the literal `None`, which throws "None is not defined"
    # in JS. Guard that it is a finite number first, then compare in-page.
    page.wait_for_function(
        "typeof vireoLightboxViewport.nativeZoom() === 'number' && isFinite(vireoLightboxViewport.nativeZoom())"
    )
    page.evaluate("window._lbNativeZoomBaseline = vireoLightboxViewport.nativeZoom()")

    # Resize while the fallback tier is still held. vireoLightboxViewport.recomputeNativeZoom runs
    # unconditionally at the top of the resize handler (before any pending-state
    # logic), so a deterministic change in vireoLightboxViewport.nativeZoom() is a fix-independent
    # signal that the debounced handler actually executed — no fixed sleep.
    page.set_viewport_size({"width": 640, "height": 800})
    page.wait_for_function(
        "Math.abs(vireoLightboxViewport.nativeZoom() - window._lbNativeZoomBaseline) > 0.1"
    )

    # The resize handler has now run while the fallback tier is still loading.
    # Pre-fix it canceled the upgrade and snapped a soft 1:1 on /full; post-fix
    # the deferred intent and the higher-tier target both survive.
    survived = page.evaluate(
        """() => ({
            pending: vireoLightboxViewport.pendingOneToOne(),
            zoom: vireoLightboxViewport.zoom(),
            currentSource: window._lbCurrentSrcKey,
            desiredSource: window._lbDesiredSrcKey,
        })"""
    )
    assert survived["pending"] is True
    assert abs(survived["zoom"] - 1) < 0.001
    assert survived["currentSource"] == "full"
    assert survived["desiredSource"] in ("2560", "3840")

    # Releasing the fallback tier lets the deferred 1:1 finally snap against it
    # — never stranded on the upscaled /full.
    held_fallback["released"] = True
    held_fallback.pop("route").fulfill(
        body=fallback_svg, content_type="image/svg+xml"
    )
    page.wait_for_function(
        """() => {
            const img = document.getElementById('lightboxImg');
            return (window._lbCurrentSrcKey === '2560' || window._lbCurrentSrcKey === '3840')
                && vireoLightboxViewport.pendingOneToOne() === false
                && img && img.complete && img.naturalWidth === 2560
                && vireoLightboxViewport.nativeZoom()
                && Math.abs(vireoLightboxViewport.zoom() - vireoLightboxViewport.nativeZoom()) < 0.01;
        }""",
        timeout=8000,
    )
