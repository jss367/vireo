import base64
import re

import pytest
from playwright.sync_api import expect

from e2e.library_requests import inspect_on_open
from e2e.module_pages import expose_page_modules, install_page_module_exposure

_PNG_1X1 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8"
    "/x8AAwMCAO+/p9sAAAAASUVORK5CYII="
)


@pytest.fixture
def page(browser, page):
    """Pipeline Review's modules as ``pageModules.<file>`` and its state as
    ``pipelineReviewState`` after every navigation to it (see
    module_pages.py). Asks for ``browser`` first, as conftest's ``page``
    does, so the browser launches before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "pipeline-review", "pipelineReviewState")


def _serve_group_review_photos_as_one_pixel(page):
    """Answer Group Review's preview and original requests with a 1x1 PNG, so
    its cards and loupe load an image of a known size without a photo file."""
    body = base64.b64decode(_PNG_1X1)
    for pattern in ("**/photos/*/preview?*", "**/photos/*/original*"):
        page.route(pattern, lambda route: route.fulfill(body=body, content_type="image/png"))


def test_lightbox_edit_opens_the_selected_photo_in_the_editor(live_server, page):
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    card = page.locator(".lv-card").first
    photo_id = card.get_attribute("data-photo")
    card.dblclick()

    expect(page.locator("#lightboxAdjustBtn, #lightboxAdjustPanel")).to_have_count(0)
    expect(page.locator("#lightboxToneCanvas, #lightboxAdjustmentImage")).to_have_count(0)
    edit = page.locator("#lightboxEditPhoto")
    expect(edit).to_have_text("Edit")
    edit.click()
    expect(page).to_have_url(f"{live_server['url']}/edit/{photo_id}")


def test_right_click_copies_and_pastes_development_settings(
    live_server, page
):
    """A grid photo's saved recipe can be copied onto selected targets."""
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    cards = page.locator(".lv-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 3
    alternate_id = int(cards.nth(0).get_attribute("data-photo"))
    source_id = int(cards.nth(1).get_attribute("data-photo"))
    target_ids = [
        alternate_id,
        int(cards.nth(2).get_attribute("data-photo")),
    ]

    alternate_response = page.request.put(
        f"{live_server['url']}/api/photos/{alternate_id}/edit-recipe",
        data={"recipe": {"adjustments": {"exposure": -0.5}}},
    )
    response = page.request.put(
        f"{live_server['url']}/api/photos/{source_id}/edit-recipe",
        data={"recipe": {"adjustments": {"exposure": 1.5}}},
    )
    assert alternate_response.ok
    assert response.ok

    # The recipes were added after Browse loaded, so its in-memory photo rows
    # are stale. Copy must stay available and fetch the exact right-clicked
    # photo's authoritative recipe, not the first item in the selection.
    cards.nth(0).click(modifiers=["Meta"])
    cards.nth(1).click(modifiers=["Meta"])
    cards.nth(1).click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    copy_item = menu.get_by_text("Copy edit settings", exact=True)
    expect(copy_item).not_to_have_class(re.compile(r"vireo-ctx-disabled"))
    copy_item.click()
    page.wait_for_function(
        """() => window.vireoEditNav.getCopiedRecipe()?.recipe
          ?.adjustments?.exposure === 1.5"""
    )

    # Reload to clear the source selection while retaining the shared recipe
    # clipboard, then select both targets and paste from their context menu.
    page.reload()
    cards = page.locator(".lv-card")
    cards.first.wait_for(state="visible")
    cards.nth(0).click(modifiers=["Meta"])
    cards.nth(2).click(modifiers=["Meta"])
    cards.nth(0).click(button="right")
    paste_item = page.locator(".vireo-ctx-menu").get_by_text(
        "Paste edit settings", exact=True
    )
    expect(paste_item).not_to_have_class(re.compile(r"vireo-ctx-disabled"))
    paste_item.click()
    expect(page.get_by_role('dialog')).to_contain_text('(saved edits)')
    page.get_by_role('dialog').get_by_role('button', name='Apply selected settings').click()

    for target_id in target_ids:
        page.wait_for_function(
            """async photoId => {
              const response = await fetch('/api/photos/' + photoId + '/edit-recipe');
              const data = await response.json();
              return data.recipe?.adjustments?.exposure === 1.5;
            }""",
            arg=target_id,
        )


def test_browse_selection_opens_burst_review(live_server, page):
    """Selected Browse photos can be opened as a temporary burst review group."""
    url = live_server["url"]
    inspect_on_open(page)
    page.goto(f"{url}/library")

    cards = page.locator(".lv-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 2

    cards.nth(0).click(modifiers=["Meta"])
    cards.nth(1).click(modifiers=["Meta"])
    assert page.locator(".lv-card input:checked").count() == 2

    expect(page.locator("#selectionStrip").get_by_role("button", name="Burst")).to_be_visible()
    page.locator("#selectionStrip").get_by_role("button", name="Burst").click()

    page.wait_for_function(
        """() => location.pathname === '/pipeline/review'
          && document.querySelector('#grmOverlay.open')
          && document.querySelector('#grmTitle')?.textContent === 'Review Selected Photos'""",
        timeout=5000,
    )
    expect(page.locator("#grmCount")).to_contain_text("unsorted")


def _wait_for_browse_burst(page):
    page.locator("#grmOverlay.open").wait_for()
    # Browse navigates via a button, bypassing the page.goto fixture hook.
    expose_page_modules(page, "pipeline-review")
    page.wait_for_function("() => pageModules.groupSession.grmState.seeded")


def test_browse_burst_stages_individual_votes_and_applies_the_whole_set(live_server, page):
    _serve_group_review_photos_as_one_pixel(page)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")
    photos = page.locator(".lv-card")
    for index in range(3):
        photos.nth(index).click(modifiers=["Meta"])
    page.locator("#selectionStrip").get_by_role("button", name="Burst").click()
    _wait_for_browse_burst(page)

    cards = page.locator("#grmCandidates .grm-card")
    order = cards.evaluate_all("cards => cards.map(card => Number(card.dataset.photoId))")
    assert len(order) == 3

    def flags():
        db = live_server["db"]
        return [db.conn.execute("SELECT flag FROM photos WHERE id = ?", (pid,)).fetchone()[0]
                for pid in order]

    saved = flags()
    # A tile's button affects only that photo even with a multi-selection.
    cards.nth(1).locator(".grm-card-img-box").click(modifiers=["Meta"])
    cards.first.locator('[data-vote="keep"]').click()
    expect(cards.first).to_have_attribute("data-flag", "keep")
    expect(cards.nth(1)).to_have_attribute("data-flag", "")
    cards.nth(1).locator('[data-vote="reject"]').click()
    cards.last.locator('[data-vote="keep"]').click()
    expect(page.locator("#grmCount")).to_have_text("2 picks, 1 rejects, 0 unsorted")
    assert cards.evaluate_all("cards => cards.map(card => Number(card.dataset.photoId))") == order

    page.locator("#grmShortlist").click()
    visible = page.locator(".grm-card:visible")
    expect(visible).to_have_count(2)
    expect(cards.nth(1)).to_be_hidden()
    visible.last.locator('[data-vote="reject"]').click()
    expect(visible).to_have_count(2)
    visible.last.locator('[data-vote="clear"]').click()
    expect(visible.last).to_have_attribute("data-flag", "")
    expect(page.locator("#grmCount")).to_have_text("1 picks, 1 rejects, 1 unsorted")
    assert flags() == saved

    # An out-of-view reject still belongs to the same pending change set.
    page.locator("#grmConfirmSpeciesChk").uncheck()
    page.locator("#grmApplyBtn").click()
    expect(page.locator("#grmOverlay")).to_be_hidden()
    assert flags() == ["flagged", "rejected", "none"]


def test_browse_selection_review_marks_the_active_photos_eye(live_server, page):
    """The eye marker follows the active photo within a selected review set."""
    _serve_group_review_photos_as_one_pixel(page)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    cards = page.locator(".lv-card")
    cards.first.wait_for(state="visible")
    photo_ids = [int(cards.nth(i).get_attribute("data-photo")) for i in range(2)]
    db = live_server["db"]
    db.conn.execute(
        "UPDATE photos SET eye_x = 0.2, eye_y = 0.4, eye_conf = 0.98 WHERE id = ?",
        (photo_ids[0],),
    )
    db.conn.execute(
        "UPDATE photos SET eye_x = 0.8, eye_y = 0.4, eye_conf = 0.98 WHERE id = ?",
        (photo_ids[1],),
    )
    db.conn.commit()

    cards.nth(0).click(modifiers=["Meta"])
    cards.nth(1).click(modifiers=["Meta"])
    page.locator("#selectionStrip").get_by_role("button", name="Burst").click()
    page.wait_for_function(
        "() => document.querySelector('#grmOverlay.open')",
        timeout=5000,
    )
    # The overlay opens before /group/state finishes seeding its selection.
    # Wait before clearing it, or a late seed can reselect the first photo
    # and turn the click below into a deselection (leaving the loupe empty).
    _wait_for_browse_burst(page)
    page.evaluate(
        """() => {
          pageModules.groupSession.grmState.selected = null;
          pageModules.groupSession.grmState.selectedIds.clear();
          pageModules.groupSession.grmState.selectionAnchor = null;
          pageModules.groupRender.renderGroupModal();
          pageModules.groupRender.grmRefreshSelectedLoupe();
        }"""
    )

    # Compare the markers in the full-frame inspector before aligning eyes.
    expect(page.locator("#grmEyeAlignBtn")).to_have_attribute("aria-pressed", "true")
    page.locator("#grmFitFrames").click()
    first = page.locator(
        f'#grmOverlay .grm-card[data-photo-id="{photo_ids[0]}"]'
    )
    second = page.locator(
        f'#grmOverlay .grm-card[data-photo-id="{photo_ids[1]}"]'
    )
    first.click()
    marker = page.locator("#grmSelectedEyeCrosshair")
    page.wait_for_function(
        """() => {
          const img = document.getElementById('grmLoupePhoto');
          return img.complete && img.naturalWidth > 0;
        }"""
    )
    expect(marker).to_be_visible()
    first_left = marker.evaluate("el => parseFloat(el.style.left)")

    second.click(modifiers=["Meta"])
    page.wait_for_function(
        "left => parseFloat(document.getElementById('grmSelectedEyeCrosshair').style.left) !== left",
        arg=first_left,
    )
    assert page.evaluate("pageModules.groupSession.grmState.selectedIds.size") == 2
    assert marker.evaluate("el => parseFloat(el.style.left)") > first_left

    loupe_box = page.locator("#grmLoupeImg").bounding_box()
    assert loupe_box is not None
    drag_x = loupe_box["x"] + loupe_box["width"] / 2
    drag_y = loupe_box["y"] + loupe_box["height"] / 2
    page.mouse.move(drag_x, drag_y)
    before_drag = marker.evaluate("el => parseFloat(el.style.left)")
    page.mouse.down()
    page.mouse.move(drag_x + 24, drag_y)
    page.mouse.up()
    after_drag = marker.evaluate("el => parseFloat(el.style.left)")
    assert after_drag > before_drag + 20

    page.evaluate(
        """() => {
          const active = pageModules.groupSession.grmState.items.find(item => item.id === pageModules.groupSession.grmState.selected);
          active.edit_recipe = {rotation: 90};
          pageModules.groupViewport.grmUpdateSelectedEyeCrosshair();
        }"""
    )
    expect(marker).to_be_hidden()


def test_browse_selection_review_centers_every_card_on_its_eye(live_server, page):
    """"Center on eyes" zooms each card on its own eye, not one shared spot."""
    _serve_group_review_photos_as_one_pixel(page)
    inspect_on_open(page)
    page.goto(f"{live_server['url']}/library")

    cards = page.locator(".lv-card")
    cards.first.wait_for(state="visible")
    photo_ids = [int(cards.nth(i).get_attribute("data-photo")) for i in range(3)]
    db = live_server["db"]
    for pid, (ex, ey) in zip(photo_ids, [(0.2, 0.4), (0.8, 0.7), (None, None)], strict=True):
        db.conn.execute(
            "UPDATE photos SET eye_x = ?, eye_y = ?, eye_conf = 0.98 WHERE id = ?",
            (ex, ey, pid),
        )
    db.conn.commit()

    for i in range(3):
        cards.nth(i).click(modifiers=["Meta"])
    page.locator("#selectionStrip").get_by_role("button", name="Burst").click()
    page.wait_for_function(
        "() => document.querySelector('#grmOverlay.open')",
        timeout=5000,
    )
    _wait_for_browse_burst(page)
    page.evaluate(
        """() => {
          pageModules.groupSession.grmState.selected = null;
          pageModules.groupSession.grmState.selectedIds.clear();
          pageModules.groupSession.grmState.selectionAnchor = null;
          pageModules.groupRender.renderGroupModal();
          pageModules.groupRender.grmRefreshSelectedLoupe();
        }"""
    )

    button = page.locator("#grmEyeAlignBtn")
    expect(button).to_have_attribute("aria-pressed", "true")
    expect(page.locator(".grm-fallback:visible")).to_have_count(1)
    page.locator("#grmFitFrames").click()
    expect(page.locator(".grm-fallback:visible")).to_have_count(0)
    expect(button).to_have_text("Center on eyes \u00b7 2 of 3")
    expect(button).to_be_enabled()

    page.locator(
        f'#grmOverlay .grm-card[data-photo-id="{photo_ids[0]}"]'
    ).click()
    page.wait_for_function(
        """() => {
          const img = document.getElementById('grmLoupePhoto');
          return img.complete && img.naturalWidth > 0;
        }"""
    )
    button.click()
    expect(button).to_have_text("Centered on eyes \u00b7 2 of 3")
    expect(button).to_have_attribute("aria-pressed", "true")

    def card_geometry(pid):
        return page.evaluate(
            r"""pid => {
              const card = document.querySelector(
                `#grmOverlay .grm-card[data-photo-id="${pid}"]`);
              const img = card.querySelector('img');
              const m = new DOMMatrix(getComputedStyle(img).transform);
              const photo = pageModules.groupSession.grmState.items.find(item => item.id === pid);
              return {
                tx: m.e, ty: m.f, s: m.a,
                w: parseFloat(card.dataset.natW), h: parseFloat(card.dataset.natH),
                eyeX: photo.eye_x, eyeY: photo.eye_y,
                cardW: pageModules.groupViewport.GRM_CARD_W, cardH: pageModules.groupViewport.GRM_CARD_H,
              };
            }""",
            pid,
        )

    for pid in photo_ids[:2]:
        g = card_geometry(pid)
        assert g["tx"] + g["eyeX"] * g["w"] * g["s"] == pytest.approx(
            g["cardW"] / 2, abs=0.5
        )
        assert g["ty"] + g["eyeY"] * g["h"] * g["s"] == pytest.approx(
            g["cardH"] / 2, abs=0.5
        )

    # A frame without a detection fits entirely inside its tile.
    g = card_geometry(photo_ids[2])
    assert g["s"] == pytest.approx(min(g["cardW"] / g["w"], g["cardH"] / g["h"]))
    assert g["tx"] == pytest.approx((g["cardW"] - g["w"] * g["s"]) / 2, abs=0.5)
    assert g["ty"] == pytest.approx((g["cardH"] - g["h"] * g["s"]) / 2, abs=0.5)

    # The inspector outlines the portion of the source shown in the tile.
    expect(page.locator("#grmCropRegion")).to_be_visible()
    page.locator(f'.grm-card[data-photo-id="{photo_ids[2]}"]').click()
    expect(page.locator("#grmCropRegion")).to_be_hidden()
    page.locator(f'.grm-card[data-photo-id="{photo_ids[0]}"]').click()
    expect(page.locator("#grmCropRegion")).to_be_visible()

    # Clicking the preview releases the pin and eye alignment with it.
    page.locator("#grmLoupeImg").click()
    expect(button).to_have_text("Center on eyes \u00b7 2 of 3")
    expect(button).to_have_attribute("aria-pressed", "false")
    page.mouse.move(0, 0)
    page.wait_for_function("() => pageModules.groupViewport.grmView.lastHoverX === null")
    g = card_geometry(photo_ids[0])
    assert g["tx"] == pytest.approx((g["cardW"] - g["w"] * g["s"]) / 2, abs=0.5)
