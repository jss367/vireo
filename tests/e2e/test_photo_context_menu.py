"""Common commands on real photo surfaces, including pages without local writers."""

import re

import pytest
from playwright.sync_api import expect

from e2e.test_best_batch_keep_safety import _open_provisional_batch
from e2e.test_burst_group_context_menu import _open_burst_modal, _seed_burst_group
from e2e.test_cull_relational_rejects import _open_cull, _results
from e2e.test_duplicates_bulk_decide import _seed_scan_with_buckets
from e2e.test_highlights_best_decision import _seed_hawks
from e2e.test_misses_multi_select import _seed_misses
from e2e.test_pipeline_review_group_reject import _write_grouped_pipeline_cache
from e2e.test_review_queue import open_queue, seed_queue


def _serve_photos(page):
    page.route(re.compile(r"/photos/\d+/(full|preview|original)"), lambda route: route.fulfill(
        content_type="image/svg+xml", body='<svg xmlns="http://www.w3.org/2000/svg" width="650" height="430"/>'))


def _menu(page, locator):
    locator.first.evaluate("""el => el.dispatchEvent(new MouseEvent("contextmenu", {
        button: 2, clientX: 100, clientY: 100, bubbles: true, cancelable: true
    }))""")
    return _visible_menu(page)


def _photo_menu(page, photo):
    # Highlights can redraw the cards when edit suggestions arrive. Let
    # Playwright resolve the current image again if the old one detaches.
    photo.first.click(button="right")
    return _visible_menu(page)


def _visible_menu(page):
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    return menu


CHIP_NAMES = [
    "Clear rating", "Rate 1 star", "Rate 2 stars", "Rate 3 stars", "Rate 4 stars", "Rate 5 stars",
    "Clear color label", "Set red label", "Set yellow label", "Set green label", "Set blue label",
    "Set purple label",
]


def _assert_shared(menu, here=None):
    expect(menu.locator(".vireo-ctx-chip")).to_have_count(15)
    # A chip is one glyph, so its tooltip and accessible name carry the action.
    chips = menu.locator(".vireo-ctx-chip").evaluate_all(
        "chips => chips.map(chip => [chip.getAttribute('aria-label'), chip.title])")
    assert [name for name, _ in chips[:12]] == CHIP_NAMES, chips
    assert all(name and title for name, title in chips), chips
    assert {name for name, _ in chips[12:]} in (
        {"Save photo as pick", "Reject photo immediately", "Clear saved flag"},
        {"Stage photo as pick", "Stage photo rejection", "Clear staged decision"},
    ), chips
    labels = menu.locator(".vireo-ctx-item").all_text_contents()
    for name in ("Open in Browse", "Inspect", "Edit photo", "Find similar", "Copy path",
                 "Add keyword…", "Add to collection…", "Export…", "Send to iNaturalist"):
        assert labels.count(name) == (0 if name == here else 1), labels
    assert sum(label.startswith("Reveal in ") for label in labels) == 1


def _open_inat(page, url, pid):
    entry = {"species": "House Finch", "scientific_name": "Haemorhous mexicanus",
             "taxon_rank": "species", "taxon_id": 99, "inat_id": 100, "photo_count": 1,
             "best": {"id": pid, "filename": "chosen.jpg"}}
    page.route("**/api/life-list?*", lambda route: route.fulfill(json={"species": [entry]}))
    page.route("**/api/inat/account-species?*", lambda route: route.fulfill(json={
        "login": "birder", "taxon_ids": [], "refreshed_at": "2026-10-01T10:00:00Z",
    }))
    page.goto(f"{url}/inaturalist")
    page.get_by_label("iNaturalist username").fill("birder")
    page.get_by_role("button", name="Refresh observations").click()


@pytest.mark.parametrize(("path", "selector"), [
    ("highlights", '.highlights-card[data-photo-id="{id}"] img'),
    ("life-list?classic=1", '.species-card img[data-photo-id="{id}"]'),
    ("misses", '.miss-card[data-photo-id="{id}"] img'),
    ("cull", '.cull-card[data-photo-id="{id}"] img'),
    ("inaturalist", ".preview img"),
])
def test_photo_and_lightbox_actions_without_local_writers(live_server, page, path, selector):
    db, data, url = live_server["db"], live_server["data"], live_server["url"]
    pid = data["photos"][0]
    _serve_photos(page)
    if path == "cull":
        _open_cull(page, live_server, _results())
    elif path == "inaturalist":
        _open_inat(page, url, pid)
    else:
        if path == "misses":
            _seed_misses(db, [pid], "oof")
        else:
            _seed_hawks(db, data)
        page.goto(f"{url}/{path}")
    photo = page.locator(selector.format(id=pid))
    menu = _photo_menu(page, photo)
    _assert_shared(menu)
    with page.expect_response("**/api/batch/color_label") as color:
        menu.locator('[data-color="red"]').click()
    assert color.value.request.post_data_json == {"photo_ids": [pid], "color": "red"}
    assert color.value.json() == {"ok": True, "updated": 1}
    _photo_menu(page, photo).get_by_text("Inspect", exact=True).click()
    img = page.locator("#lightboxImg")
    expect(img).to_be_visible()
    menu = _menu(page, img)
    _assert_shared(menu, here="Inspect")
    with page.expect_response("**/api/batch/rating") as rating:
        menu.get_by_role("menuitem", name="Rate 2").click()
    assert rating.value.request.post_data_json == {"photo_ids": [pid], "rating": 2}
    assert db.photos.get(pid)["rating"] == 2


@pytest.mark.parametrize(("label", "dialog"), [
    ("Add keyword…", "Add keyword to 1 photo"),
    ("Add to collection…", "Add to collection · 1 photo"),
    ("Export…", "Review targets"),
])
@pytest.mark.parametrize("desktop", [False, True])
def test_review_opens_browse_dialog_for_clicked_photo(live_server, page, label, dialog, desktop):
    url = live_server["url"]
    page.goto(f"{url}/review")
    card = page.locator(".card[data-pred-id]").first
    menu = _menu(page, card)
    _assert_shared(menu)
    pid = int(card.locator("img[data-photo-id]").first.get_attribute("data-photo-id"))
    if desktop:
        menu.get_by_text("Inspect", exact=True).click()
        page.wait_for_function("nativeMenuActivePhotoIds().length === 1")
    with page.expect_popup() as popup:
        if desktop:
            command = {"Add keyword…": "photo_add_keyword", "Add to collection…": "photo_add_collection",
                       "Export…": "export_selected"}[label]
            page.evaluate("cmd => handleNativeMenuCommand(cmd)", command)
        else:
            menu.get_by_text(label, exact=True).click()
    browse = popup.value
    try:
        expect(browse.locator("#viewDialog")).to_contain_text(dialog)
        expect(browse).to_have_url(f"{url}/library")
        expect(browse.locator(f'.lv-card[data-photo="{pid}"]')).to_be_attached()
        browse.reload()
        expect(browse.locator(".lv-card").first).to_be_visible()
        expect(browse.locator("#viewDialog")).to_be_hidden()
    finally:
        browse.close()


def test_new_cards_inherit_menu_and_unrelated_targets_keep_native_menu(live_server, page):
    page.goto(f"{live_server['url']}/jobs")
    page.evaluate("""document.body.insertAdjacentHTML('beforeend', `
        <section data-photo-id="1"><img id="blob"><button id="other">Help</button>
          <img id="nested" src="/thumbnails/2.jpg">
          <img id="off" data-photo-menu="off" src="/thumbnails/2.jpg">
        </section>
        <img id="remote" src="https://example.invalid/thumbnails/2.jpg">
        <img id="video" src="/api/videos/1/frame">
        <img id="logo" src="/static/favicon.ico">`)""")
    for selector in ("#off", "#remote", "#video", "#logo", "#other"):
        page.locator(selector).dispatch_event("contextmenu")
        expect(page.locator(".vireo-ctx-menu")).to_have_count(0)
    _assert_shared(_menu(page, page.locator("#blob")))
    page.keyboard.press("Escape")
    with page.expect_response("**/api/batch/rating") as rating:
        _menu(page, page.locator("#nested")).get_by_role("menuitem", name="Rate 3").click()
    assert rating.value.request.post_data_json["photo_ids"] == [2]


def test_cull_reject_stays_pending_and_blocks_desktop_navigation(live_server, page):
    _open_cull(page, live_server, _results())
    page.evaluate("window.isVireoDesktop = () => true")
    card = page.locator('.cull-card[data-photo-id="2"]')
    _menu(page, card).get_by_role("menuitem", name="Stage photo rejection", exact=True).click()
    expect(card.locator(".cull-keeper")).to_contain_text("Will be rejected")
    menu = _menu(page, card)
    for label in ("Open in Browse", "Edit photo", "Export…"):
        expect(menu.get_by_text(label, exact=True)).to_have_attribute("aria-disabled", "true")
    assert live_server["db"].photos.get(2)["flag"] == "none"


def test_rapid_review_stages_the_clicked_frame(live_server, page, saved_pipeline_suggestions):
    _serve_photos(page)
    _write_grouped_pipeline_cache(live_server, live_server["data"]["photos"][:4])
    page.goto(f"{live_server['url']}/pipeline/rapid-review?enc=0&burst=0")
    expect(page.locator("#currentPhoto")).to_be_visible()
    expect(page.locator("#statusPill")).to_be_visible()
    _assert_shared(_menu(page, page.locator("#currentPhoto")))
    page.keyboard.press("Escape")
    frame = page.locator("#grmCandidates .grm-card").last
    pid = int(frame.get_attribute("data-photo-id"))
    menu = _menu(page, frame)
    expect(menu.get_by_role("menuitem", name="Clear staged decision", exact=True)).to_be_visible()
    menu.get_by_role("menuitem", name="Stage photo rejection", exact=True).click()
    expect(frame).to_have_attribute("data-flag", "reject")
    expect(page.locator("#applyBtn")).to_be_enabled()
    assert live_server["db"].photos.get(pid)["flag"] == "none"


def test_large_group_preview_retains_group_commands(live_server, page):
    _seed_burst_group(live_server["db"])
    page.goto(f"{live_server['url']}/review")
    _open_burst_modal(page)
    menu = _menu(page, page.locator("#grmLoupeImg"))
    _assert_shared(menu)
    expect(menu.get_by_text("Move to Picks")).to_be_visible()


def test_best_batch_rank_and_inspection_share_actions(live_server, page):
    _serve_photos(page)
    ids = _open_provisional_batch(live_server, page)
    for selector in ("#rankList .rank-card img", "#inspectImg"):
        _assert_shared(_menu(page, page.locator(selector)))
        page.keyboard.press("Escape")
    card = page.locator(f'#rankList .rank-card[data-photo-id="{ids[1]}"]')
    _menu(page, card).get_by_role("menuitem", name="Save photo as pick").click()
    expect(card.locator(".role")).to_have_text("#2 Kept by you")
    expect(page.locator("#inspectName")).to_have_text("frame1.jpg")
    assert live_server["db"].photos.get(ids[1])["flag"] == "flagged"


def test_duplicate_outside_library_only_allows_scoped_reveal(live_server, page, tmp_path):
    _, winners, losers = _seed_scan_with_buckets(
        live_server["db"], str(tmp_path / "originals"), str(tmp_path / "copies"), n_groups=1,
    )
    page.route(f"**/api/photos/{losers[0]}", lambda route: route.fulfill(status=404, json={"error": "not found"}))
    page.goto(f"{live_server['url']}/duplicates")
    menu = _menu(page, page.locator(f'.dup-card[data-photo-id="{losers[0]}"]'))
    expect(menu.get_by_text("Open in Browse")).to_have_attribute("title", re.compile("could not be opened in the library"))
    enabled = menu.locator('[aria-disabled="false"]')
    expect(enabled).to_have_count(1)
    expect(enabled).to_contain_text("Reveal in")
    page.keyboard.press("Escape")
    menu = _menu(page, page.locator(f'.dup-card[data-photo-id="{winners[0]}"]'))
    expect(menu.get_by_text("Open in Browse")).to_have_attribute("aria-disabled", "false")
    _assert_shared(menu)
    menu.get_by_role("menuitem", name="Rate 3").click()
    meta = page.locator(f'.dup-card[data-photo-id="{winners[0]}"] .meta')
    expect(meta).to_contain_text("3★")
    selected = page.locator(".group-check").first
    selected.check()
    page.evaluate("doUndo()")
    expect(meta).not_to_contain_text("3★")
    expect(selected).to_be_checked()
    page.evaluate("doRedo()")
    expect(meta).to_contain_text("3★")
    expect(selected).to_be_checked()


def test_compare_menu_targets_one_side_without_changing_the_grid_selection(live_server, page):
    _serve_photos(page)
    page.goto(f"{live_server['url']}/library")
    cards = page.locator(".lv-card")
    _assert_shared(_menu(page, cards.first), here="Open in Browse")
    page.keyboard.press("Escape")
    cards.nth(1).click(modifiers=["Meta"])
    selection = page.evaluate("Vireo.pageHook('getActiveSelection')()")
    assert len(selection) == 2
    page.locator("#selectionStrip").get_by_role("button", name="Compare").click()
    right = page.locator("#browseCompareImgB")
    expect(right).to_have_attribute("data-photo-id", re.compile(r"\d+"))
    pid = int(right.get_attribute("data-photo-id"))
    menu = _menu(page, right)
    _assert_shared(menu)
    with page.expect_response("**/api/batch/rating") as rating:
        menu.get_by_role("menuitem", name="Rate 3").click()
    assert rating.value.request.post_data_json == {"photo_ids": [pid], "rating": 3}
    expect(page.locator("#browseCompareMetaB")).to_contain_text("3 stars")
    assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == selection
    _menu(page, right).get_by_text("Add keyword…", exact=True).click()
    expect(page.locator("#browseCompareOverlay")).to_be_hidden()
    expect(page.locator("#viewDialog")).to_be_visible()
    expect(page.locator("#dialogBody")).to_contain_text("1 photo")


def test_cull_compare_menu_updates_the_badge_without_resetting_zoom(live_server, page):
    _serve_photos(page)
    _open_cull(page, live_server, _results())
    page.get_by_role("button", name="Compare: enc1-b.jpg").click()
    image = page.locator("#browseCompareImgB")
    expect(image).to_have_accessible_description("Undecided")
    image.dblclick()
    _menu(page, image).get_by_role("menuitem", name="Stage photo rejection").click()
    expect(image).to_have_accessible_description("REJECT")
    expect(page.locator("#browseCompareZoomB")).to_have_text("200%")
    assert live_server["db"].photos.get(2)["flag"] == "none"


def test_cull_inspection_menu_is_clickable_above_the_modal(live_server, page):
    _serve_photos(page)
    _open_cull(page, live_server, _results())
    card = page.locator('.cull-card[data-photo-id="2"]')
    # The card shows its tools while the pointer is over it.
    card.hover()
    card.locator('[data-cull-action="inspect"]').click()
    dialog = page.locator("#cullInspection")
    expect(dialog).to_be_visible()
    image = dialog.locator('.inspect-frame img[src*="/photos/2/"]')
    menu = _menu(page, image)
    _assert_shared(menu)
    menu.get_by_text("Inspect", exact=True).click()
    expect(dialog).to_be_hidden()
    expect(page.locator("#lightboxImg")).to_be_visible()


@pytest.mark.parametrize("lightbox", [False, True])
def test_queue_menu_preserves_a_flag_changed_elsewhere(live_server, page, tmp_path, lightbox):
    pids, _, collection = seed_queue(live_server, tmp_path)
    open_queue(page, live_server, collection)
    menu = _menu(page, page.locator("#rqFull"))
    if lightbox:
        menu.get_by_text("Inspect", exact=True).click()
        expect(page.locator("#lightboxImg")).to_be_visible()
        menu = _menu(page, page.locator("#lightboxImg"))
    db = live_server["db"]
    db.photo_review.set_flag(pids[0], "rejected")
    db.commit()
    with page.expect_response(f"**/api/photos/{pids[0]}/flag") as write:
        menu.get_by_role("menuitem", name="Clear saved flag").click()
    assert write.value.status == 409
    assert write.value.request.post_data_json["observed_flag"] == "flagged"
    assert db.photos.get(pids[0])["flag"] == "rejected"


def test_highlights_card_undo_restores_previous_pick(live_server, page):
    db = live_server["db"]
    pid = _seed_hawks(db, live_server["data"])[0]
    db.photo_review.set_flag(pid, "flagged")
    db.commit()
    page.goto(f"{live_server['url']}/highlights")
    photo = page.locator(f'.highlights-card[data-photo-id="{pid}"] img')
    _photo_menu(page, photo).get_by_role("menuitem", name="Reject photo immediately", exact=True).click()
    expect(page.locator("#highlightUndoBtn")).to_be_visible()
    assert db.photos.get(pid)["flag"] == "rejected"
    with page.expect_response(f"**/api/photos/{pid}/flag"):
        page.locator("#highlightUndoBtn").click()
    assert db.photos.get(pid)["flag"] == "flagged"
