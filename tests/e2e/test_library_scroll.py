"""Continuous browsing in the library photo grid and viewer."""

import queue
import threading

import pytest
from playwright.sync_api import expect
from services import photo_ingest
from testing.waits import synchronization_timeout
from web import library_views, media_thumbnails

from e2e.library_filters import add_rating_filter
from e2e.library_requests import hold, idle, settle, targets
from e2e.stack_seed import seed_browse_stack


@pytest.fixture
def large_library(live_server, page, tmp_path):
    """Two full batches and a short tail, with one folder spanning all three."""
    db = live_server["db"]
    folder = live_server["data"]["folders"][0]
    thumb = (tmp_path / "thumbs" / "1.jpg").read_bytes()
    ids = []
    with db.transaction():
        for i in range(162):
            pid = photo_ingest.add_photo(
                db, folder_id=folder, filename=f"bird{i:03}.jpg", extension=".jpg",
                file_size=1000 + i, file_mtime=1.0, timestamp=f"2025-04-10T{i // 60:02}:{i % 60:02}:00",
            )
            ids.append(pid)
            (tmp_path / "thumbs" / f"{pid}.jpg").write_bytes(thumb)
    page.set_viewport_size({"width": 1100, "height": 700})
    page.set_default_timeout(8000)
    return ids


def _bottom(page, container="#library main"):
    return page.locator(container).evaluate("el => el.scrollTop = el.scrollHeight - el.clientHeight")


def _pages(page):
    requests = []

    def record(request):
        if request.url.endswith("/api/library/resolve") and "page" in request.post_data_json:
            requests.append(request.post_data_json["page"])

    page.on("request", record)
    return requests


def test_filter_and_load_cached_photo_while_other_thumbnails_stall(
    live_server, page, large_library, monkeypatch,
):
    # Hold real HTTP connections. Intercepting with page.route would let
    # navigation bypass the browser's per-origin connection limit.
    started = []
    busy = threading.Event()
    release = threading.Event()
    serve = library_views._serve_photo_thumbnail

    def stall(get_db, config, db, photo_id, *args, **kwargs):
        if photo_id in large_library:
            started.append(photo_id)
            if len(started) >= 2:
                busy.set()
            assert release.wait(synchronization_timeout(30))
        return serve(get_db, config, db, photo_id, *args, **kwargs)

    monkeypatch.setattr(library_views, "_serve_photo_thumbnail", stall)
    try:
        page.goto(live_server["url"] + "/library", wait_until="domcontentloaded")
        cards = page.locator(".lv-card")
        expect(cards).to_have_count(80)
        assert busy.wait(synchronization_timeout())
        expect(cards.first.locator(".lv-thumbnail span")).to_have_text("Loading thumbnail…")
        cards.first.locator("button").focus()
        page.keyboard.press("p")
        expect(cards.first.locator("small")).to_contain_text("Pick")
        add_rating_filter(page, 4)
        expect(cards).to_have_count(1)
        expect(cards.first).to_contain_text("hawk1.jpg")
        page.wait_for_function("document.querySelector('.lv-card img').naturalWidth > 0")
        expect(cards.first.locator(".lv-thumbnail span")).to_be_hidden()
        assert len(started) == 2
    finally:
        release.set()


def test_fast_scroll_limits_abandoned_renders_and_retries_visible_photos(
    live_server, page, large_library, tmp_path, monkeypatch,
):
    # A narrow window scrolls the whole library instead of just the grid.
    page.set_viewport_size({"width": 640, "height": 800})
    newest = large_library[::-1]
    thumbs = tmp_path / "thumbs"
    cached = newest[49]
    for pid in newest:
        if pid != cached:
            (thumbs / f"{pid}.jpg").unlink()
    started = queue.Queue()
    release = threading.Event()

    def render(thumb):
        started.put(thumb.photo_id)
        assert release.wait(synchronization_timeout(30))
        return media_thumbnails._send_cached_thumbnail(thumb.thumb_dir, f"{cached}.jpg")

    monkeypatch.setattr(media_thumbnails, "_regenerate_thumbnail", render)
    try:
        page.goto(live_server["url"] + "/library", wait_until="domcontentloaded")
        cards = page.locator(".lv-card")
        expect(cards).to_have_count(80)
        for index in (0, 24):
            cards.nth(index).scroll_into_view_if_needed()
            for _ in range(2):
                pid = started.get(timeout=synchronization_timeout())
                assert abs(newest.index(pid) - index) < 10
        with page.expect_response(f"**/{newest[48]}/thumbnail?*") as busy:
            cards.nth(48).evaluate("card => card.scrollIntoView({block:'center'})")
        assert busy.value.status == 429
        assert busy.value.headers["cache-control"] == "no-store"
        assert busy.value.headers["retry-after"] == "1"
        page.wait_for_function("document.querySelectorAll('.lv-card img')[49].naturalWidth > 0")
        assert started.empty()
    finally:
        release.set()
    page.wait_for_function("document.querySelectorAll('.lv-card img')[48].naturalWidth > 0")


def test_panel_changes_keep_the_selected_photo_in_place(live_server, page, large_library):
    # A photo low in the window moves up to clear the selection strip when a
    # panel change makes it larger. Leave room for the larger card.
    page.set_viewport_size({"width": 1100, "height": 800})
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    target = cards.nth(35)
    target.evaluate("card => card.scrollIntoView({block:'center'})")
    target.locator("img").click()
    top = target.bounding_box()["y"]
    # Repeated round trips should not accumulate fractional scroll offsets.
    for selector in ("#toggleSidebar", "#toggleInspector"):
        toggle = page.locator(selector)
        for _ in range(4):
            expect(toggle).to_be_in_viewport()
            toggle.click()
            expect(target.locator("input")).to_be_checked()
            assert target.bounding_box()["y"] == pytest.approx(top, abs=1)


def test_scroll_appends_in_order_preserving_groups_selection_and_position(live_server, page, large_library):
    page.add_init_script("localStorage.setItem('vireo.library.viewGroup', 'folder')")
    requests = _pages(page)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    cards.first.locator("input").check()
    first = cards.first.element_handle()
    # Prefetch before the last row comes into view.
    position = page.locator("#library main").evaluate("el => el.scrollTop = el.scrollHeight - el.clientHeight - 500")
    expect(cards).to_have_count(160)
    assert page.locator("#library main").evaluate("el => el.scrollTop") == pytest.approx(position, abs=1)
    expect(page.locator("#viewResults h3")).to_have_count(1)
    _bottom(page)
    expect(cards).to_have_count(167)
    assert first.evaluate("el => el.isConnected && el.querySelector('input').checked")
    park = live_server["data"]["photos"][:3]
    yard = live_server["data"]["photos"][3:]
    assert cards.evaluate_all("els => els.map(el => +el.dataset.photo)") == [
        *reversed(large_library), *reversed(park), *reversed(yard),
    ]
    expect(page.locator("#viewResults h3")).to_have_text(["/photos/park", "/photos/yard"])
    cards.last.locator("input").check()
    actions = page.locator("#actionMenu")
    expect(actions).to_be_in_viewport()
    expect(page.locator("#selectedCount")).to_have_text("2")
    actions.click()
    expect(page.locator("#actionItems")).to_contain_text("2 selected photos")
    page.get_by_role("menuitem", name="Clear selection").click()
    expect(page.locator(".lv-card input:checked")).to_have_count(0)
    expect(cards.last).to_be_in_viewport()
    assert requests == [1, 2, 3]


def test_viewer_crosses_a_pending_batch_boundary_once(live_server, page, large_library):
    requests = _pages(page)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        _bottom(page)
    cards.nth(79).locator("button").dblclick()
    name = page.locator("#dialogBody h2")
    expect(name).to_have_text("bird082.jpg")
    move = page.get_by_role("button", name="Next", exact=True)
    move.click()
    expect(move).to_be_disabled()
    held[0].continue_()
    expect(name).to_have_text("bird081.jpg")
    page.get_by_role("button", name="Previous", exact=True).click()
    expect(name).to_have_text("bird082.jpg")
    assert requests == [1, 2]


def test_scroll_retries_in_place_and_cancels_on_filter_change(live_server, page, large_library):
    requests = _pages(page)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    page.route("**/api/library/resolve", lambda route: route.fulfill(status=503, json={"error": "Busy"}), times=1)
    _bottom(page)
    expect(page.locator("#laterResults")).to_contain_text("Busy")
    expect(cards).to_have_count(80)
    page.get_by_role("button", name="Retry", exact=True).click()
    expect(cards).to_have_count(160)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        _bottom(page)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    held[0].abort()
    expect(cards.first).to_contain_text("hawk1.jpg")
    expect(page.locator("#laterResults")).to_be_empty()
    expect(page.locator("#viewError")).to_be_hidden()
    assert requests == [1, 2, 2, 3, 1]


@pytest.mark.parametrize("checked", [False, True])
def test_scroll_up_after_reverse_sort_keeps_anchored_photo(live_server, page, large_library, checked):
    page.add_init_script("localStorage.setItem('vireo.library.viewGroup', 'folder')")
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    newest = page.locator(f'.lv-card[data-photo="{large_library[-1]}"]')
    if checked:
        newest.locator("input").check()
    page.locator("#viewSort").select_option("date")
    expect(cards).to_have_count(87)
    notice = page.locator(".lv-earlier")
    expect(notice).to_have_text("Scroll up for 80 earlier photos")
    expect(notice).to_be_in_viewport()
    expect(newest).to_be_in_viewport()
    expect(newest.locator("button")).to_be_focused()
    expect(newest.locator("input")).to_be_checked(checked=checked)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.locator("#library main").evaluate("el => el.scrollTop = 0")
    anchor = cards.first.element_handle()
    top = anchor.bounding_box()["y"]
    held[0].continue_()
    expect(cards).to_have_count(167)
    expect(notice).to_have_count(0)
    assert anchor.bounding_box()["y"] == pytest.approx(top, abs=1)
    expect(page.locator("#viewResults h3")).to_have_text(["/photos/park", "/photos/yard"])
    assert cards.evaluate_all("els => els.map(el => +el.dataset.photo)") == [
        *live_server["data"]["photos"][:3], *large_library, *live_server["data"]["photos"][3:],
    ]


def test_earlier_results_count_cards_when_stacked(live_server, page, large_library):
    seed_browse_stack(live_server["db"], large_library[:8])
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks', 'true')")
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(80)
    page.locator("#viewSort").select_option("date")
    notice = page.locator(".lv-earlier")
    expect(notice).to_have_text("Scroll up for 80 earlier cards")
    expect(notice).to_be_in_viewport()
    page.locator("#library main").evaluate("el => el.scrollTop = 0")
    expect(page.locator(".lv-card")).to_have_count(160)
    expect(notice).to_have_count(0)


def test_narrow_library_scroll_stops_at_stack_count(live_server, page, large_library):
    seed_browse_stack(live_server["db"], large_library[:8])
    page.set_viewport_size({"width": 650, "height": 760})
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks', 'true')")
    requests = _pages(page)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    _bottom(page, "#library")
    expect(cards).to_have_count(160)
    _bottom(page, "#library")
    expect(cards.last).to_be_in_viewport()
    expect(page.locator(".lv-stack summary")).to_have_text(["Show 8 frames"])
    cards.last.locator("button").dblclick()
    expect(page.locator("#dialogBody h2")).to_have_text("hawk1.jpg")
    expect(page.get_by_role("button", name="Next", exact=True)).to_have_count(0)
    assert requests == [1, 2]


def test_tall_window_loads_all_visible_groups_even_with_the_same_cover(live_server, page):
    from services import keyword_tagging

    db = live_server["db"]
    photo = live_server["data"]["photos"][0]
    with db.transaction():
        for i in range(83):
            keyword_tagging.tag_photo(db, photo, db.keywords.add(f"Field tag {i:02}"))
    requests = _pages(page)
    page.set_viewport_size({"width": 2400, "height": 2600})
    page.goto(live_server["url"] + "/library?tool=keywords")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(85)
    expect(cards.filter(has_text="Field tag")).to_have_count(83)
    assert requests == [1, 2]

    page.set_viewport_size({"width": 1000, "height": 700})
    target = cards.filter(has_text="Field tag 42")
    target.evaluate("el => el.scrollIntoView({block:'start'})")
    top = target.bounding_box()["y"]
    target.get_by_role("button", name="View photos").click()
    expect(cards).to_have_count(1)
    page.go_back()
    expect(target).to_be_in_viewport()
    assert target.bounding_box()["y"] == pytest.approx(top, abs=1)


def test_external_rating_preserves_scrolled_row(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    _bottom(page)
    expect(cards).to_have_count(160)
    photo = large_library[-97]
    target = page.locator(f'.lv-card[data-photo="{photo}"]')
    target.evaluate("el => el.scrollIntoView({block:'center'})")
    top = target.bounding_box()["y"]
    db = live_server["db"]
    with db.transaction():
        db.photo_review.set_rating(photo, 5)
    page.evaluate("window.dispatchEvent(new Event('focus'))")
    expect(target.locator("small")).to_contain_text("★ 5")
    assert target.bounding_box()["y"] == pytest.approx(top, abs=1)


def test_external_rating_ignores_offscreen_focused_photo(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    first = cards.first
    first.locator("button").first.focus()
    expect(first.locator("button").first).to_be_focused()
    _bottom(page)
    expect(cards).to_have_count(160)
    photo = large_library[-97]
    target = page.locator(f'.lv-card[data-photo="{photo}"]')
    target.evaluate("el => el.scrollIntoView({block:'center'})")
    expect(first).not_to_be_in_viewport()
    top = target.bounding_box()["y"]
    db = live_server["db"]
    with db.transaction():
        db.photo_review.set_rating(photo, 5)
    page.evaluate("window.dispatchEvent(new Event('focus'))")
    expect(target.locator("small")).to_contain_text("★ 5")
    assert target.bounding_box()["y"] == pytest.approx(top, abs=1)
    expect(first).not_to_be_in_viewport()


def test_back_after_filter_restores_the_visible_row_between_batches(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    _bottom(page)
    expect(cards).to_have_count(160)
    target = page.locator(f'.lv-card[data-photo="{large_library[-81]}"]')
    target.evaluate("el => el.scrollIntoView({block:'start'})")
    top = target.bounding_box()["y"]
    # A date in the sidebar filters the view. The sidebar scrolls by itself, so
    # choosing one does not move the grid.
    page.locator("#viewAxes summary", has_text="Dates").click()
    page.locator('#viewAxes [data-row="2024"]').click()
    expect(cards).to_have_count(5)
    page.go_back()
    expect(cards).to_have_count(160)
    expect(target).to_be_in_viewport()
    assert target.bounding_box()["y"] == pytest.approx(top, abs=1)
    page.get_by_role("button", name="Forward to next view").click()
    expect(cards).to_have_count(5)
    page.get_by_role("button", name="Back to previous view").click()
    expect(target).to_be_in_viewport()
    assert target.bounding_box()["y"] == pytest.approx(top, abs=1)


def test_selection_and_keyboard_navigation_span_batches(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_have_text("167")
    _bottom(page)
    expect(page.locator(".lv-card input:checked")).to_have_count(160)
    page.keyboard.press("Escape")
    cards.nth(78).locator("input").check()
    cards.nth(81).locator("img").click(modifiers=["Shift"])
    expect(page.locator(".lv-card input:checked")).to_have_count(4)
    page.keyboard.press("ArrowLeft")
    expect(page.locator(".lv-card input:checked")).to_have_count(0)
    page.keyboard.press("ArrowLeft")
    page.keyboard.press("e")
    expect(page.locator("#dialogBody h2")).to_have_text("bird082.jpg")
    page.keyboard.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("bird081.jpg")
    page.keyboard.press("Escape")
    expect(cards.nth(80).locator("button")).to_be_focused()


def test_keyboard_steps_past_a_loading_edge_and_outlives_slow_detail(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        cards.nth(79).locator("button").focus()
    page.keyboard.press("Shift+ArrowRight")
    held.pop().continue_()
    expect(cards.nth(80).locator("button")).to_be_focused()
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        page.keyboard.press("Enter")
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#dialogBody h2")).to_have_text("bird082.jpg")
    held.pop().continue_()
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#dialogBody h2")).to_have_text("bird083.jpg")


def test_inspection_crosses_a_page_boundary_and_rejects_a_stale_step(live_server, page, large_library, tmp_path):
    page.route("**/photos/*/full*", lambda route: route.fulfill(path=tmp_path / "thumbs" / "1.jpg"))
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    held = []
    page.route("**/api/library/resolve", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/library/resolve"):
        _bottom(page)
    cards.nth(79).locator("button").press("i")
    counter = page.locator("#lightboxCounter")
    expect(counter).to_have_text("80 / 167")
    page.keyboard.press("ArrowRight")
    page.keyboard.press("Escape")
    expect(cards.nth(79).locator("button")).to_be_focused()
    page.keyboard.press("i")
    expect(counter).to_have_text("80 / 167")
    held.pop().continue_()
    expect(cards).to_have_count(160)
    expect(page.locator("#lightboxFilename")).to_have_text("bird082.jpg")
    page.keyboard.press("ArrowRight")
    expect(counter).to_have_text("81 / 167")
    expect(page.locator("#lightboxFilename")).to_have_text("bird081.jpg")
    page.keyboard.press("Escape")
    expect(cards.nth(80).locator("button")).to_be_focused()


def test_library_photo_link_locates_a_later_page_without_loading_intermediate_pages(live_server, page, large_library):
    target = live_server["data"]["photos"][0]
    requests = _pages(page)
    page.goto(live_server["url"] + f"/library?photo_id={target}")
    expect(page.locator("#dialogBody h2")).to_have_text("hawk1.jpg")
    expect(page.locator(".lv-position")).to_have_text("167 / 167")
    page.keyboard.press("Escape")
    expect(page.locator(f'.lv-card[data-photo="{target}"] button')).to_be_focused()
    assert requests.count(1) == 1


def test_inspector_returns_to_unrendered_photo_after_deletion(live_server, page, large_library, tmp_path):
    page.route("**/photos/*/full*", lambda route: route.fulfill(path=tmp_path / "thumbs" / "1.jpg"))
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    cards.first.locator("input").check()
    # Leave the grid at the top so only Inspect loads the next photo.
    cards.nth(78).locator("button").evaluate("el => el.focus({preventScroll:true})")
    page.keyboard.press("i")
    expect(page.locator("#lightboxFilename")).to_have_text("bird083.jpg")
    expect(page.locator("#lightboxImg")).to_be_visible()
    page.evaluate("window.handleNativeMenuCommand('photo_delete')")
    page.locator("#deleteConfirmBtn").click()
    expect(page.locator("#lightboxFilename")).to_have_text("bird082.jpg")
    page.keyboard.press("ArrowRight")
    expect(page.locator("#lightboxFilename")).to_have_text("bird081.jpg")
    target = page.locator(f'.lv-card[data-photo="{large_library[81]}"] button')
    expect(target).to_have_count(0)
    page.keyboard.press("Escape")
    expect(target).to_be_focused()
    expect(cards.first.locator("input")).to_be_checked()


@pytest.mark.parametrize("entry", ["viewer", "menu"])
def test_editor_follows_the_entire_filtered_order(live_server, page, large_library, entry):
    page.add_init_script("localStorage.setItem('vireo.library.viewSort','date')")
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    page.locator("#findPhotos").fill("bird")
    expect(page.locator("#coverage")).to_contain_text("162 photos")
    expect(cards.first).to_contain_text("bird000.jpg")
    if entry == "viewer":
        cards.first.locator("button").first.dblclick()
        page.get_by_role("button", name="Edit photo", exact=True).click()
    else:
        cards.first.click(button="right")
        page.get_by_role("menuitem", name="Edit photo", exact=True).click()
    expect(page.locator("#editorNavPos")).to_have_text("1 / 162")
    # Open the last loaded photo with the same editor navigation state.
    page.goto(live_server["url"] + f"/edit/{large_library[79]}")
    expect(page.locator("#editorNavPos")).to_have_text("80 / 162")
    page.locator("#nextBtn").click()
    page.wait_for_url(f"**/edit/{large_library[80]}")
    expect(page.locator("#editorNavPos")).to_have_text("81 / 162")
    page.get_by_test_id("nav-browse").click()
    expect(page.locator("#findPhotos")).to_have_value("bird")
    expect(page.locator(f'.lv-card[data-photo="{large_library[80]}"] button').first).to_be_focused()


def test_inspect_one_card_tail_waits_for_previous_and_keeps_offline_rows(live_server, page, large_library, tmp_path):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][0],))
        db.conn.execute("UPDATE photos SET rating=5 WHERE filename LIKE 'bird%' AND filename!='bird000.jpg'")
    page.route("**/photos/*/full*", lambda route: route.fulfill(path=tmp_path / "thumbs" / "1.jpg"))
    page.goto(live_server["url"] + "/library")
    add_rating_filter(page, 5)
    expect(page.locator("#coverage")).to_contain_text("161 offline")
    requests = _pages(page)
    pending = []

    def pause_previous(route):
        if route.request.post_data_json.get("page") == 2 and not pending:
            pending.append(route)
        else:
            route.continue_()

    page.route("**/api/library/resolve", pause_previous)
    cards = page.locator(".lv-card")
    cards.first.locator("input").check()
    with page.expect_request(lambda r: r.url.endswith("/library/resolve") and r.post_data_json.get("page") == 2):
        page.locator("#viewSort").select_option("date")
    expect(cards).to_have_count(1)
    cards.first.locator("button").press("i")
    counter = page.locator("#lightboxCounter")
    expect(counter).to_have_text("161 / 161")
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#lightboxFilename")).to_have_text("bird161.jpg")
    pending[0].continue_()
    expect(counter).to_have_text("160 / 161")
    expect(page.locator("#lightboxFilename")).to_have_text("bird160.jpg")
    page.keyboard.press("ArrowRight")
    expect(counter).to_have_text("161 / 161")
    page.keyboard.press("Escape")
    expect(cards.last.locator("button")).to_be_focused()
    expect(cards.last.locator("input")).to_be_checked()
    expect(cards.last).to_be_in_viewport()
    assert requests == [1, 2]


def test_loading_stack_above_viewport_preserves_visible_row(live_server, page, large_library):
    seed_browse_stack(live_server["db"], large_library[-6:])
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    stack = page.locator(".lv-stack")
    with hold(page, "**/api/library/resolve", "page") as pending:
        stack.locator("summary").click()
    target = cards.nth(46)
    target.evaluate("node=>node.scrollIntoView({block:'center'})")
    settle(page)
    before = target.bounding_box()["y"]
    pending[0].continue_()
    expect(stack.locator(".lv-frame")).to_have_count(6)
    settle(page)
    assert target.bounding_box()["y"] == pytest.approx(before, abs=2)


@pytest.mark.parametrize("two", [True, False])
def test_linked_photo_keeps_offset_when_filters_come_off_quickly(live_server, page, large_library, two):
    pid = large_library[43]
    page.goto(live_server["url"] + f"/library?keyword=bird&focus={pid}")
    target = page.locator(f'.lv-card[data-photo="{pid}"]')
    expect(target).to_be_in_viewport()
    if two:
        page.evaluate("VireoFilter.addRule('rating','>=',0)")
        idle(page)
        _bottom(page)
        expect(target).to_have_count(1)
    target.evaluate("el=>el.scrollIntoView({block:'center'})")
    target.locator("img").click()
    settle(page)
    before = target.bounding_box()["y"]
    with hold(page, "**/api/library/resolve", "page") as pending:
        page.evaluate("VireoFilter.quickSearch('')")
    assert pending[0].request.post_data_json["anchor"] == pid
    if two:
        page.evaluate("document.querySelector('.vf-chip-x').click()")
        idle(page)
        pending[0].fulfill(json={"photos": []})
    else:
        pending[0].continue_()
    expect(page.locator("#coverage")).to_contain_text("167 photos")
    settle(page)
    expect(target).to_be_in_viewport()
    assert targets(page) == [pid]
    assert target.bounding_box()["y"] == pytest.approx(before, abs=3)


def _search_and_check(page, live_server, index):
    """Search for the last 62 photos and check one far down the results."""
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(80)
    page.locator("#findPhotos").fill("bird1")
    expect(page.locator(".lv-card")).to_have_count(62)
    target = page.locator(".lv-card").nth(index)
    target.evaluate("node => node.scrollIntoView({block:'center'})")
    target.locator("input").check()
    settle(page)
    return target, int(target.get_attribute("data-photo"))


def _neighbors_in_view(page, pid, ids):
    expect(page.locator(f'.lv-card[data-photo="{pid}"]')).to_be_in_viewport(ratio=1)
    index = ids.index(pid)
    for near in ids[index - 1:index + 2]:
        expect(page.locator(f'.lv-card[data-photo="{near}"]')).to_be_in_viewport()


@pytest.mark.parametrize("inspector", [True, False])
@pytest.mark.parametrize("width", [1100, 700])
def test_search_stays_in_reach_and_clearing_it_keeps_the_checked_photo_in_place(
    live_server, page, large_library, width, inspector,
):
    page.set_viewport_size({"width": width, "height": 700})
    page.add_init_script(f"localStorage.setItem('vireo.library.inspectorOpen','{str(inspector).lower()}')")
    target, pid = _search_and_check(page, live_server, 45)
    clear = page.get_by_role("button", name="Clear search", exact=True)
    expect(page.locator("#findPhotos")).to_be_in_viewport(ratio=1)
    expect(clear).to_be_in_viewport(ratio=1)
    before = target.bounding_box()["y"]
    clear.click()
    expect(page.locator("#coverage")).to_contain_text("167 photos")
    settle(page)
    assert targets(page) == [pid]
    after = page.locator(f'.lv-card[data-photo="{pid}"]')
    assert after.bounding_box()["y"] == pytest.approx(before, abs=3)


@pytest.mark.parametrize("index", [2, 45])
def test_clearing_search_after_scrolling_away_returns_to_the_checked_photo(
    live_server, page, large_library, index,
):
    page.set_viewport_size({"width": 1100, "height": 1000})
    target, pid = _search_and_check(page, live_server, index)
    if index < 40:
        _bottom(page)
    else:
        page.locator("#library main").evaluate("el => el.scrollTop = 0")
    settle(page)
    expect(target).not_to_be_in_viewport()
    page.get_by_role("button", name="Clear search", exact=True).click()
    expect(page.locator("#coverage")).to_contain_text("167 photos")
    settle(page)
    assert targets(page) == [pid]
    _neighbors_in_view(page, pid, large_library)


def test_clearing_search_returns_to_a_checked_photo_on_a_later_page(live_server, page, large_library):
    page.set_viewport_size({"width": 1100, "height": 1000})
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(80)
    page.locator("#findPhotos").fill("bird0")
    expect(page.locator("#coverage")).to_contain_text("100 photos")
    pid = large_library[30]
    page.locator(f'.lv-card[data-photo="{pid}"] input').check()
    page.locator("#library main").evaluate("el => el.scrollTop = 0")
    settle(page)
    page.get_by_role("button", name="Clear search", exact=True).click()
    expect(page.locator("#coverage")).to_contain_text("167 photos")
    settle(page)
    assert targets(page) == [pid]
    _neighbors_in_view(page, pid, large_library)
    assert page.locator(f'.lv-card[data-photo="{pid}"]').get_attribute("data-page") == "2"


def test_clearing_search_returns_to_a_checked_stack_without_opening_it(live_server, page, large_library):
    seed_browse_stack(live_server["db"], large_library[104:110])
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(80)
    page.locator("#findPhotos").fill("bird1")
    expect(page.locator(".lv-card")).to_have_count(57)
    card = page.locator(".lv-card:has(.lv-stack)")
    card.locator("input").first.check()
    page.locator("#library main").evaluate("el => el.scrollTop = 0")
    settle(page)
    expect(card).not_to_be_in_viewport()
    page.get_by_role("button", name="Clear search", exact=True).click()
    expect(page.locator("#coverage")).to_contain_text("167 photos")
    settle(page)
    expect(card).to_be_in_viewport()
    expect(page.locator(".lv-stack[open]")).to_have_count(0)


def test_search_suggestions_close_when_the_photos_scroll(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    search = page.locator("#findPhotos")
    suggestions = page.locator("#libraryFilters .vf-search-suggest")
    search.fill("bird1")
    expect(cards).to_have_count(62)
    expect(suggestions).to_be_visible()
    cards.nth(20).evaluate("node => node.scrollIntoView({block:'center'})")
    expect(suggestions).to_be_hidden()
    # A click then acts on the photo under the pointer, which stays put.
    settle(page)
    before = cards.nth(20).bounding_box()
    page.mouse.click(before["x"] + 18, before["y"] + 18)
    expect(cards.nth(20).locator("input")).to_be_checked()
    settle(page)
    assert cards.nth(20).bounding_box()["y"] == pytest.approx(before["y"], abs=2)
    # The search closes its own list shortly after losing focus.
    expect(suggestions).to_have_attribute("hidden", "")
    search.focus()
    expect(suggestions).to_be_hidden()
    search.fill("bird14")
    expect(cards).to_have_count(10)
    settle(page)
    expect(suggestions).to_be_visible()


def test_arrow_keys_keep_the_focused_photo_below_the_pinned_search(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    cards.nth(30).evaluate("node => node.scrollIntoView({block:'start'})")
    cards.nth(30).locator("button").first.focus()
    for _ in range(3):
        page.keyboard.press("ArrowUp")
        settle(page)
        bar = page.locator(".lv-search").bounding_box()
        assert page.locator(".lv-card:focus-within").bounding_box()["y"] >= bar["y"] + bar["height"] - 1


def test_changing_tools_after_scrolling_away_does_not_jump_to_the_checked_photo(live_server, page, large_library):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    cards.first.locator("input").check()
    checked = int(cards.first.get_attribute("data-photo"))
    cards.nth(60).evaluate("node => node.scrollIntoView({block:'center'})")
    settle(page)
    with page.expect_request(lambda r: r.url.endswith("/api/library/resolve") and "page" in r.post_data_json) as sent:
        page.evaluate("Vireo.pageHook('openLibraryTool')('process')")
    assert sent.value.post_data_json["anchor"] != checked
