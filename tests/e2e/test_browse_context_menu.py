import base64
import re

import pytest
from playwright.sync_api import expect

from e2e.leaflet_stub import stub_leaflet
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


def test_right_click_photo_opens_menu(live_server, page):
    """Right-clicking a grid card opens the context menu with chips + key actions."""
    url = live_server["url"]
    page.goto(f"{url}/browse")

    first = page.locator(".grid-card").first
    first.wait_for(state="visible")
    first.click(button="right")

    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    # Rating chips row present. 6 rating chips (0..5) + 5 color chips +
    # 3 flag chips = 14 chips total; assert the count is clearly > 5 per plan.
    assert menu.locator(".vireo-ctx-chip").count() > 5
    expect(menu.get_by_text("Rank this burst", exact=True)).to_be_visible()
    # Key actions present.
    expect(menu.locator(".vireo-ctx-item", has_text="Reveal in")).to_be_visible()
    expect(menu.locator(".vireo-ctx-item", has_text="Copy path")).to_be_visible()
    expect(menu.locator(".vireo-ctx-item", has_text="Delete")).to_be_visible()
    expect(menu.get_by_text("Show on map", exact=True)).to_have_count(1)
    expect(menu.get_by_text("Copy edit settings", exact=True)).to_be_visible()
    for label in (
        "Paste edit settings", "Compare in pairs", "Review as a burst", "Composite images",
        "Filter to this burst", "Filter to this duplicate group",
    ):
        expect(menu.get_by_text(label, exact=True)).to_have_count(0)
    expect(menu.get_by_text("Edit photo", exact=True)).to_be_visible()
    expect(menu.locator(".vireo-ctx-disabled")).to_have_count(0)
    assert menu.evaluate("""menu => {
      const rows = Array.from(menu.children);
      return rows.every((row, index) => !row.classList.contains('vireo-ctx-sep') ||
        (index > 0 && index < rows.length - 1 &&
         !rows[index - 1].classList.contains('vireo-ctx-sep')));
    }""")


def test_lightbox_edit_opens_the_selected_photo_in_the_editor(live_server, page):
    page.goto(f"{live_server['url']}/browse")
    card = page.locator(".grid-card").first
    photo_id = card.get_attribute("data-id")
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
    page.goto(f"{live_server['url']}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 3
    alternate_id = int(cards.nth(0).get_attribute("data-id"))
    source_id = int(cards.nth(1).get_attribute("data-id"))
    target_ids = [
        alternate_id,
        int(cards.nth(2).get_attribute("data-id")),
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
    cards = page.locator(".grid-card")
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


def test_latest_development_settings_copy_wins(live_server, page):
    """An older, slower recipe response cannot replace the latest copy."""
    page.goto(f"{live_server['url']}/browse")
    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    photo_ids = [
        int(cards.nth(0).get_attribute("data-id")),
        int(cards.nth(1).get_attribute("data-id")),
    ]

    copied_exposure = page.evaluate(
        """async photoIds => {
          const originalSafeFetch = window.safeFetch;
          const pending = {};
          window.safeFetch = function(url, options, config) {
            const match = url.match(/^[/]api[/]photos[/]([0-9]+)[/]edit-recipe$/);
            if (match) {
              return new Promise(resolve => { pending[match[1]] = resolve; });
            }
            return originalSafeFetch(url, options, config);
          };
          try {
            const older = pageModules.selectionPanel.copyDevelopmentSettingsFromPhoto(photoIds[0]);
            const latest = pageModules.selectionPanel.copyDevelopmentSettingsFromPhoto(photoIds[1]);
            while (!pending[String(photoIds[0])] || !pending[String(photoIds[1])]) {
              await new Promise(resolve => setTimeout(resolve, 0));
            }
            pending[String(photoIds[1])]({
              recipe: {adjustments: {exposure: 1.5}},
            });
            await latest;
            pending[String(photoIds[0])]({
              recipe: {adjustments: {exposure: -0.5}},
            });
            await older;
            return window.vireoEditNav.getCopiedRecipe().recipe.adjustments.exposure;
          } finally {
            window.safeFetch = originalSafeFetch;
          }
        }""",
        photo_ids,
    )

    assert copied_exposure == 1.5


def test_later_cross_tab_development_settings_copy_wins(live_server, page):
    """A pending Browse fetch cannot overwrite a newer cross-tab copy."""
    page.goto(f"{live_server['url']}/browse")
    card = page.locator(".grid-card").first
    card.wait_for(state="visible")
    photo_id = int(card.get_attribute("data-id"))
    other_page = page.context.new_page()
    try:
        other_page.goto(f"{live_server['url']}/browse")
        other_page.locator(".grid-card").first.wait_for(state="visible")
        page.evaluate(
            """photoId => {
              const originalSafeFetch = window.safeFetch;
              window.__originalCopySafeFetch = originalSafeFetch;
              window.safeFetch = function(url, options, config) {
                if (url === '/api/photos/' + photoId + '/edit-recipe') {
                  return new Promise(resolve => { window.__resolveOldCopy = resolve; });
                }
                return originalSafeFetch(url, options, config);
              };
              window.__oldCopyPromise = pageModules.selectionPanel.copyDevelopmentSettingsFromPhoto(photoId);
            }""",
            photo_id,
        )
        page.wait_for_function("() => typeof window.__resolveOldCopy === 'function'")
        other_page.evaluate(
            """() => window.vireoEditNav.setCopiedRecipe(
              {adjustments: {exposure: 2.0}},
              {source: 'newer-tab.jpg', at: Date.now()}
            )"""
        )
        page.evaluate(
            """async () => {
              window.__resolveOldCopy({
                recipe: {adjustments: {exposure: -1.0}},
              });
              await window.__oldCopyPromise;
              window.safeFetch = window.__originalCopySafeFetch;
            }"""
        )

        assert page.evaluate(
            "() => window.vireoEditNav.getCopiedRecipe().recipe.adjustments.exposure"
        ) == 2.0
        assert other_page.evaluate(
            "() => window.vireoEditNav.getCopiedRecipe().source"
        ) == "newer-tab.jpg"
    finally:
        other_page.close()


def test_development_settings_paste_blocks_overlapping_requests(
    live_server, page
):
    page.goto(f"{live_server['url']}/browse")
    card = page.locator(".grid-card").first
    card.wait_for(state="visible")
    photo_id = int(card.get_attribute("data-id"))

    pending_state = page.evaluate(
        """async photoId => {
          await window.vireoEditNav.setCopiedRecipe({adjustments: {exposure: 1.0}});
          pageModules.selectionState.selection.clearBatch();
          pageModules.selectionState.selection.addToBatch(photoId);
          pageModules.selectionState.selection.focus(photoId);
          const originalSafeFetch = window.safeFetch;
          window.__originalPasteSafeFetch = originalSafeFetch;
          window.__pasteRequestCount = 0;
          window.safeFetch = function(url, options, config) {
            if (url === '/api/photos/edit-recipe/apply') {
              window.__pasteRequestCount += 1;
              return new Promise(resolve => { window.__resolvePaste = resolve; });
            }
            return originalSafeFetch(url, options, config);
          };
          window.__pastePromise = pageModules.selectionPanel.pasteEditSettingsToSelection();
          pageModules.selectionPanel.pasteEditSettingsToSelection();
          const pasteItem = pageModules.contextMenus.buildPhotoContextMenu([photoId], photoId)
            .find(item => item.label === 'Paste edit settings');
          return {
            requestCount: window.__pasteRequestCount,
            inFlight: pageModules.selectionPanel._browseDevelopmentPasteInFlight,
            menuHasPaste: !!pasteItem,
          };
        }""",
        photo_id,
    )
    assert pending_state == {
        "requestCount": 0,
        "inFlight": True,
        "menuHasPaste": False,
    }

    page.get_by_role('dialog').get_by_role('button', name='Apply selected settings').click()
    page.wait_for_function('window.__pasteRequestCount === 1')
    page.evaluate(
        """async () => {
          window.__resolvePaste({applied: [], skipped: [], count: 0, recipes: {}});
          await window.__pastePromise;
          window.safeFetch = window.__originalPasteSafeFetch;
        }"""
    )
    assert page.evaluate("() => pageModules.selectionPanel._browseDevelopmentPasteInFlight") is False


def test_view_on_map_context_action_targets_right_clicked_photo(live_server, page):
    """Browse's right-click Show on map action targets the context photo."""
    live_server["db"].conn.execute(
        "UPDATE photos SET latitude=?, longitude=?",
        (37.7749, -122.4194),
    )
    live_server["db"].conn.commit()
    url = live_server["url"]
    page.route("https://unpkg.com/**", stub_leaflet)
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    pid = int(cards.nth(1).get_attribute("data-id"))

    cards.nth(1).click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()

    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Locations", exact=True).click()
    menu.get_by_text("Show on map", exact=True).click()
    page.wait_for_url(f"**/map?photo_id={pid}")


def test_view_on_map_with_several_selected_photos_maps_just_those(live_server, page):
    """Show on map on a multi-selection opens a map of only the selected photos."""
    url = live_server["url"]
    for pid in live_server["data"]["photos"]:
        live_server["db"].conn.execute(
            "UPDATE photos SET latitude = 37.7749, longitude = -122.4194 WHERE id = ?",
            (pid,),
        )
    live_server["db"].conn.commit()
    page.route("https://unpkg.com/**", stub_leaflet)
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    selected = [int(cards.nth(i).get_attribute("data-id")) for i in (0, 1)]
    cards.nth(0).click(modifiers=["ControlOrMeta"])
    cards.nth(1).click(modifiers=["ControlOrMeta"])
    cards.nth(1).click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()

    for label in ("Edit photo", "Create virtual copy", "View versions", "Find similar"):
        expect(menu.get_by_text(label, exact=True)).to_have_count(0)
    for label in ("Rank these photos", "Compare in pairs", "Review as a burst", "Composite images"):
        expect(menu.get_by_text(label, exact=True)).to_be_visible()
    expect(menu.locator(".vireo-ctx-disabled")).to_have_count(0)

    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Locations", exact=True).click()
    menu.get_by_text("Show on map", exact=True).click()
    page.wait_for_url("**/map?source=selection")
    expect(page.locator("#mapStatus")).to_contain_text("Showing 2 of 2 selected photos")
    shown = sorted(
        int(card.get_attribute("data-id"))
        for card in page.locator(".sidebar-card").all()
    )
    assert shown == sorted(selected)


def test_show_on_map_explains_missing_coordinates(live_server, page):
    page.route("https://unpkg.com/**", stub_leaflet)
    page.goto(f"{live_server['url']}/browse")
    page.locator(".grid-card").first.click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    menu.get_by_role("menuitem", name="Locations", exact=True).click()
    menu.get_by_text("Show on map", exact=True).click()
    notice = page.locator("#mapFocusNotice")
    expect(notice).to_contain_text("has no map location")
    expect(notice.get_by_role("link", name="Assign a location in Browse")).to_be_visible()


@pytest.mark.parametrize("has_coordinates", [False, True])
def test_expanded_stack_member_map_action_uses_loaded_location(live_server, page, has_coordinates):
    from e2e.stack_seed import seed_browse_stack

    db = live_server["db"]
    ids = live_server["data"]["photos"][:3]
    seed_browse_stack(db, ids)
    member_id = ids[-1]
    if has_coordinates:
        db.conn.execute("UPDATE photos SET latitude = 1.5, longitude = 2.5 WHERE id = ?", (member_id,))
        db.conn.commit()
    page.route("https://unpkg.com/**", stub_leaflet)
    page.goto(f"{live_server['url']}/browse")
    page.locator("#browseStacksToggle").check()
    page.locator(".browse-stack-badge").click()
    member = page.locator(f'.browse-stack-member[data-id="{member_id}"]')
    expect(member).to_be_visible()
    assert page.evaluate("id => !browseState.photos.some(photo => photo.id === id)", member_id)
    member.click(button="right")
    item = page.locator(".vireo-ctx-menu").get_by_text("Show on map", exact=True)
    page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Locations", exact=True).click()
    item.click()
    page.wait_for_url(f"**/map?photo_id={member_id}")
    if not has_coordinates:
        expect(page.locator("#mapFocusNotice")).to_contain_text("has no map location")


def test_browse_selection_opens_burst_review(live_server, page):
    """Selected Browse photos can be opened as a temporary burst review group."""
    url = live_server["url"]
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 2

    cards.nth(0).click(modifiers=["Meta"])
    cards.nth(1).click(modifiers=["Meta"])
    assert page.evaluate("pageModules.selectionState.selection.batchIds.size") == 2

    expect(page.locator("#burstReviewBtn")).to_be_visible()
    page.locator("#burstReviewBtn").click()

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
    page.goto(f"{live_server['url']}/browse")
    photos = page.locator(".grid-card")
    for index in range(3):
        photos.nth(index).click(modifiers=["Meta"])
    page.locator("#burstReviewBtn").click()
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
    page.goto(f"{live_server['url']}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    photo_ids = [int(cards.nth(i).get_attribute("data-id")) for i in range(2)]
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
    page.locator("#burstReviewBtn").click()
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
    page.goto(f"{live_server['url']}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    photo_ids = [int(cards.nth(i).get_attribute("data-id")) for i in range(3)]
    db = live_server["db"]
    for pid, (ex, ey) in zip(photo_ids, [(0.2, 0.4), (0.8, 0.7), (None, None)], strict=True):
        db.conn.execute(
            "UPDATE photos SET eye_x = ?, eye_y = ?, eye_conf = 0.98 WHERE id = ?",
            (ex, ey, pid),
        )
    db.conn.commit()

    for i in range(3):
        cards.nth(i).click(modifiers=["Meta"])
    page.locator("#burstReviewBtn").click()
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


def test_right_click_rating_applies(live_server, page):
    """Clicking a rating chip applies the rating to the right-clicked photo."""
    url = live_server["url"]
    page.goto(f"{url}/browse")
    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    target = cards.nth(1)  # use a photo that starts with no rating
    pid = int(target.get_attribute("data-id"))

    target.click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()

    # Click the "3" chip in the rating row.
    menu.locator(".vireo-ctx-chip", has_text="3").first.click()
    expect(menu).to_be_hidden()

    # setRating writes to the server and updates the local photos array after
    # the fetch resolves. Poll the in-memory photo record for the new rating.
    page.wait_for_function(
        f"(browseState.photos.find(p => p.id === {pid}) || {{}}).rating === 3",
        timeout=3000,
    )


def test_right_click_outside_selection_replaces_selection(live_server, page):
    """Right-click on an unselected card replaces selection with that card."""
    url = live_server["url"]
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 3

    c2_id = int(cards.nth(2).get_attribute("data-id"))

    # Select cards 0 and 1.
    cards.nth(0).click()
    cards.nth(1).click(modifiers=["Meta"])
    # Right-click card 2, which is NOT in selection.
    cards.nth(2).click(button="right")

    expect(page.locator(".vireo-ctx-menu")).to_be_visible()
    # Selection should now be exactly card 2.
    assert page.evaluate("pageModules.selectionState.selection.batchIds.size") == 1
    assert page.evaluate(f"pageModules.selectionState.selection.batchIds.has({c2_id})") is True


def test_right_click_inside_selection_preserves_multi(live_server, page):
    """Right-click on a card already in the selection keeps the full set."""
    url = live_server["url"]
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 3

    c0_id = int(cards.nth(0).get_attribute("data-id"))
    c1_id = int(cards.nth(1).get_attribute("data-id"))

    # Build a 2-item selection via cmd-clicks so selectedPhotos holds both.
    cards.nth(0).click(modifiers=["Meta"])
    cards.nth(1).click(modifiers=["Meta"])
    assert page.evaluate("pageModules.selectionState.selection.batchIds.size") == 2

    # Right-click one of the already-selected cards; the set must survive.
    cards.nth(0).click(button="right")

    expect(page.locator(".vireo-ctx-menu")).to_be_visible()
    assert page.evaluate("pageModules.selectionState.selection.batchIds.size") == 2
    assert page.evaluate(f"pageModules.selectionState.selection.batchIds.has({c0_id})") is True
    assert page.evaluate(f"pageModules.selectionState.selection.batchIds.has({c1_id})") is True


def test_right_click_outside_selection_updates_detail(live_server, page):
    """Right-click on an unselected card refreshes the detail side-panel.

    Regression guard: before the fix, coercing selection on right-click would
    update `selectedPhotoId` but not reload the detail panel, leaving the
    panel stuck on the previously-focused photo.
    """
    url = live_server["url"]
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 3

    # Left-click card 0 to focus it and load its detail panel.
    cards.nth(0).click()
    c0_id = int(cards.nth(0).get_attribute("data-id"))
    page.wait_for_function(
        f"browseState.detailPhotoId === {c0_id}", timeout=3000
    )

    # Right-click a different card that is NOT in the selection.
    c2_id = int(cards.nth(2).get_attribute("data-id"))
    cards.nth(2).click(button="right")
    expect(page.locator(".vireo-ctx-menu")).to_be_visible()

    # Detail panel must now reflect the right-clicked photo.
    page.wait_for_function(
        f"browseState.detailPhotoId === {c2_id}", timeout=3000
    )


def test_right_click_updates_shift_range_anchor(live_server, page):
    """Right-click coercion must sync selectedIndex so Shift-range uses the
    right-clicked card as the anchor.

    Regression guard: before the fix, right-click set selectedPhotoId but left
    selectedIndex stale, so a subsequent Shift-click would range-select from
    the previously-focused card (or fail if selectedIndex was -1).
    """
    url = live_server["url"]
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")
    assert cards.count() >= 4

    # Left-click card 0 so selectedIndex = 0.
    cards.nth(0).click()
    assert page.evaluate("pageModules.selectionState.selection.anchorIndex") == 0

    # Right-click card 2 — coercion must update the anchor to index 2.
    cards.nth(2).click(button="right")
    expect(page.locator(".vireo-ctx-menu")).to_be_visible()
    assert page.evaluate("pageModules.selectionState.selection.anchorIndex") == 2

    # Dismiss the menu via Escape so the outside-click swallower doesn't
    # fire — an outside mousedown would eat the subsequent Shift-click.
    page.keyboard.press("Escape")
    expect(page.locator(".vireo-ctx-menu")).to_be_hidden()

    # Shift-click card 3 — the shift branch of selectPhoto must see the
    # anchor at 2, producing the range [2..3]. A stale anchor at 0 would
    # produce [0..3] and include cards 0 and 1.
    page.keyboard.down("Shift")
    cards.nth(3).click()
    page.keyboard.up("Shift")
    c0_id = int(cards.nth(0).get_attribute("data-id"))
    c1_id = int(cards.nth(1).get_attribute("data-id"))
    c2_id = int(cards.nth(2).get_attribute("data-id"))
    c3_id = int(cards.nth(3).get_attribute("data-id"))
    selected_array = page.evaluate("Array.from(pageModules.selectionState.selection.batchIds)")
    assert c2_id in selected_array, f"card 2 (id={c2_id}) missing from selection {selected_array}"
    assert c3_id in selected_array, f"card 3 (id={c3_id}) missing from selection {selected_array}"
    # Cards 0 and 1 must NOT be included — the anchor moved with the right-click.
    assert c0_id not in selected_array, f"stale anchor selected card 0 (id={c0_id}) {selected_array}"
    assert c1_id not in selected_array, f"stale anchor selected card 1 (id={c1_id}) {selected_array}"


def test_copy_path_menu_item_tolerates_missing_paths(live_server, page):
    """Clicking Copy path must not throw even if the API omits `path`.

    Regression guard for the Promise.allSettled refactor: the old
    Promise.all + .catch would swallow errors silently but a single
    rejection would drop the whole batch. With allSettled, each response
    is evaluated independently and the handler never throws.
    """
    url = live_server["url"]
    page.goto(f"{url}/browse")

    cards = page.locator(".grid-card")
    cards.first.wait_for(state="visible")

    cards.first.click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()

    photo_id = cards.first.get_attribute("data-id")
    page.route(f"**/api/photos/{photo_id}", lambda route: route.fulfill(json={}))
    copy_item = menu.locator(".vireo-ctx-item", has_text="Copy path")
    expect(copy_item).to_be_visible()

    # Collect JS page errors; clicking Copy path must not surface any.
    errors = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))

    copy_item.click()

    # Menu closes and no uncaught JS error was raised.
    expect(menu).to_be_hidden()
    expect(page.locator("#toastContainer")).to_contain_text("1 path could not be copied")
    assert errors == [], f"copyPhotoPaths raised: {errors}"


def test_more_menu_keyboard_reaches_sections_and_restores_focus(live_server, page):
    page.set_viewport_size({"width": 800, "height": 600})
    page.goto(live_server["url"] + "/browse")
    page.locator(".grid-card").first.click()
    more = page.locator("#batchMoreBtn")
    more.press("Enter")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_focused()
    files = menu.get_by_role("menuitem", name="Local storage", exact=True)
    expect(files).to_have_attribute("aria-expanded", "false")
    page.keyboard.press("End")
    expect(menu.get_by_text("Delete photo…", exact=True)).to_be_focused()
    page.keyboard.press("ArrowUp")
    expect(files).to_be_focused()
    page.keyboard.press("ArrowRight")
    first = menu.get_by_text("Cache originals for offline use", exact=True)
    expect(first).to_be_focused()
    page.keyboard.press("End")
    expect(menu.get_by_text("Release cached originals for 1 selected photo…", exact=True)).to_be_focused()
    page.keyboard.press("ArrowDown")
    expect(first).to_be_focused()
    page.keyboard.press("ArrowDown")
    expect(menu.get_by_text("Prepare full-resolution files", exact=True)).to_be_focused()
    page.keyboard.press("ArrowLeft")
    expect(files).to_be_focused()
    expect(files).to_have_attribute("aria-expanded", "false")
    page.keyboard.press("ArrowUp")
    page.keyboard.press("Enter")
    expect(menu.get_by_role("menu", name="Locations")).to_be_visible()
    page.keyboard.press("Escape")
    expect(menu).to_have_count(0)
    expect(more).to_be_focused()


def test_storage_flyout_follows_hover_across_neighboring_rows(live_server, page):
    page.set_viewport_size({"width": 1280, "height": 900})
    page.goto(live_server["url"] + "/browse")
    page.locator(".grid-card").first.click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    storage = menu.get_by_role("menuitem", name="Local storage", exact=True)
    locations = menu.get_by_role("menuitem", name="Locations", exact=True)
    flyout = menu.get_by_role("menu", name="Local storage")
    storage.scroll_into_view_if_needed()
    original = menu.bounding_box()
    page.clock.install()
    page.clock.pause_at(page.evaluate("Date.now() / 1000 + 1"))
    locations.hover()
    page.clock.fast_forward(100)
    storage.hover()
    page.clock.fast_forward(150)
    expect(locations).to_have_attribute("aria-expanded", "false")
    expect(storage).to_have_attribute("aria-expanded", "false")
    page.clock.fast_forward(50)
    expect(flyout).to_be_visible()
    assert menu.bounding_box() == original
    assert flyout.bounding_box()["x"] >= original["x"] + original["width"] - 1

    # Take longer than the hover delay crossing Locations toward the flyout.
    row = locations.bounding_box()
    for fraction in (0.65, 0.8, 0.95):
        page.mouse.move(row["x"] + fraction * row["width"], row["y"] + row["height"] / 2)
        page.clock.fast_forward(120)
    item = flyout.get_by_text("Prepare full-resolution files", exact=True)
    item.hover()
    page.clock.fast_forward(300)
    expect(item).to_be_visible()
    expect(locations).to_have_attribute("aria-expanded", "false")
    locations.hover()
    page.clock.fast_forward(200)
    expect(flyout).to_be_hidden()
    expect(locations).to_have_attribute("aria-expanded", "true")
    page.mouse.move(1, 1)
    page.clock.fast_forward(200)
    expect(locations).to_have_attribute("aria-expanded", "false")
    expect(menu).to_be_visible()


def test_flyout_click_opens_immediately_and_flips_at_window_edge(live_server, page):
    page.set_viewport_size({"width": 800, "height": 600})
    page.goto(live_server["url"] + "/browse")
    page.evaluate("""() => {
        openContextMenu({clientX:790, clientY:590}, [
            {label:'Storage', children:[{label:'Cache'}, {label:'Prepare'}, {label:'Release'}]},
        ]);
    }""")
    menu = page.locator(".vireo-ctx-menu")
    trigger = menu.get_by_role("menuitem", name="Storage")
    page.clock.install()
    page.clock.pause_at(page.evaluate("Date.now() / 1000 + 1"))
    trigger.click()
    flyout = menu.get_by_role("menu", name="Storage")
    expect(flyout).to_be_visible()
    box = flyout.bounding_box()
    assert box["x"] >= 0 and box["x"] + box["width"] <= menu.bounding_box()["x"] + 1
    assert box["y"] >= 0 and box["y"] + box["height"] <= 600
    trigger.click()
    page.clock.fast_forward(300)
    expect(flyout).to_be_visible()
    flyout.get_by_text("Release").click()
    expect(menu).to_have_count(0)
