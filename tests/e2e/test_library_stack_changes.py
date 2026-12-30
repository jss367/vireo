"""Stack membership, partial reads, commands and catalog-only deletion."""

import pytest
from playwright.sync_api import expect
from services import photo_ingest

from e2e.library_filters import add_rating_filter
from e2e.library_requests import card_id, hold, idle, settle, targets
from e2e.stack_seed import seed_browse_stack
from e2e.test_library_recovery import _home, _pictures
from e2e.test_library_scroll import large_library as large_library

READ = "**/api/library/resolve"


def _stack(live_server, page):
    ids = live_server["data"]["photos"][:3]
    seed_browse_stack(live_server["db"], ids)
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    cards = _home(live_server, page, 3)
    return cards, cards.last, ids


def _inspect_delete(page):
    page.evaluate("window.handleNativeMenuCommand('photo_delete')")
    expect(page.locator("#deleteModal")).to_be_visible()
    expect(page.locator("input[name=deleteMode][value=vireo]")).to_be_checked()
    page.locator("#deleteConfirmBtn").click()


def _grid_delete(page, native):
    if native:
        page.evaluate("window.handleNativeMenuCommand('photo_delete')")
    else:
        page.locator("#actionMenu").click()
        page.get_by_role("menuitem", name="Delete 3 photos…").click()


@pytest.mark.parametrize("companion", ["loaded", "outside", "unloaded"])
def test_inspect_recounts_only_matching_companions(live_server, page, companion):
    db = live_server["db"]
    folder = live_server["data"]["folders"][0]
    ids = []
    with db.transaction():
        for name, year in [("pair.nef", 2099), ("pair.jpg", 2000 if companion == "unloaded" else 2098)]:
            ids.append(photo_ingest.add_photo(db, folder_id=folder, filename=name, extension=name[-4:],
                                              file_size=1200, file_mtime=1.0, timestamp=f"{year}-01-01T00:00:00"))
        db.conn.execute("UPDATE photos SET companion_path='pair.jpg',rating=5 WHERE id=?", (ids[0],))
        if companion == "unloaded":
            for i in range(80):
                photo_ingest.add_photo(db, folder_id=folder, filename=f"extra{i}.jpg", extension=".jpg",
                                       file_size=1200, file_mtime=1.0, timestamp="2023-01-01T00:00:00")
    _pictures(page)
    cards = _home(live_server, page, 80 if companion == "unloaded" else 7)
    if companion == "outside":
        add_rating_filter(page, 4)
        expect(cards).to_have_count(2)
    remaining = {"loaded": 5, "outside": 1, "unloaded": 85}[companion]
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxFilename")).to_have_text("pair.nef")
    expect(page.locator("#lightboxImg")).to_be_visible()
    _inspect_delete(page)
    if remaining == 1:
        expect(page.locator("#lightboxCounter")).to_be_hidden()
    else:
        expect(page.locator("#lightboxCounter")).to_have_text(f"1 / {remaining}")
    expect(page.locator("#lightboxFilename")).to_have_text("hawk1.jpg" if companion == "outside" else "robin2.jpg")
    page.keyboard.press("Escape")
    expect(cards).to_have_count(min(80, remaining))
    assert not db.conn.execute("SELECT id FROM photos WHERE id IN (?,?)", ids).fetchall()


def test_two_inspect_deletes_ignore_first_recount(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxImg")).to_be_visible()
    with hold(page, READ, "page") as old:
        _inspect_delete(page)
    snapshot = old[0].fetch()
    expect(page.locator("#lightboxFilename")).to_have_text("robin1.jpg")
    _inspect_delete(page)
    expect(page.locator("#lightboxCounter")).to_have_text("1 / 3")
    old[0].fulfill(response=snapshot)
    settle(page)
    expect(page.locator("#lightboxCounter")).to_have_text("1 / 3")
    page.keyboard.press("Escape")
    expect(cards).to_have_count(3)


def test_delete_sole_match_retires_all_targets(live_server, page):
    _pictures(page)
    cards = _home(live_server, page)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(1)
    cards.first.locator("button").press("i")
    expect(page.locator("#lightboxImg")).to_be_visible()
    _inspect_delete(page)
    expect(cards).to_have_count(0)
    assert not targets(page)


@pytest.mark.parametrize("native", [False, True])
def test_delete_unexpanded_stack_checks_all_companions(live_server, page, native):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET companion_path='side.nef' WHERE id=?", (live_server["data"]["photos"][1],))
    cards, stack, ids = _stack(live_server, page)
    stack.locator("input").check()
    with page.expect_response("**/api/photos/companion-count") as response:
        _grid_delete(page, native)
    assert set(response.value.request.post_data_json["photo_ids"]) == set(ids)
    assert response.value.json()["count"] == 1
    expect(page.locator("#deleteModal")).to_contain_text("3 photos")
    expect(page.locator("input[name=deleteMode][value=vireo]")).to_be_checked()
    page.locator("#deleteConfirmBtn").click()
    expect(cards).to_have_count(2)
    assert not targets(page)
    assert not db.conn.execute("SELECT id FROM photos WHERE id IN (?,?,?)", ids).fetchall()


def test_dismissed_count_cannot_arm_delete_on_next_selection(live_server, page):
    cards, stack, ids = _stack(live_server, page)
    stack.locator("input").check()
    with hold(page, "**/api/photos/companion-count") as pending:
        _grid_delete(page, False)
    page.keyboard.press("Escape")
    cards.first.locator("img").click()
    pending[0].fulfill(json={"count": 0})
    settle(page)
    expect(page.locator("#deleteModal")).to_be_hidden()
    assert targets(page) == [card_id(cards.first)]
    assert all(live_server["db"].photos.get(pid) for pid in ids)


def test_inspect_delete_promotes_surviving_stack(live_server, page):
    _pictures(page)
    cards, stack, ids = _stack(live_server, page)
    cover = card_id(stack)
    stack.locator("input").check()
    stack.locator("button").first.press("i")
    expect(page.locator("#lightboxImg")).to_be_visible()
    _inspect_delete(page)
    expect(page.locator("#lightboxCounter")).to_contain_text("/ 3")
    page.keyboard.press("Escape")
    expect(stack.locator("summary")).to_contain_text("2 frames")
    expect(cards).to_have_count(3)
    assert card_id(stack) in set(ids) - {cover}
    assert set(targets(page)) == set(ids) - {cover}


@pytest.mark.parametrize("missing", [False, True])
def test_expansion_recovers_without_showing_a_partial_stack(live_server, page, missing):
    _, stack, ids = _stack(live_server, page)
    with hold(page, READ, "page") as held:
        stack.locator("summary").click()
    if missing:
        response = held[0].fetch().json()
        response["photos"].pop()
        held[0].fulfill(json=response)
    else:
        held[0].fulfill(status=503, json={"error": "Busy"})
    expect(stack).to_contain_text("membership changed" if missing else "Busy")
    frames = stack.locator(".lv-frame")
    expect(frames).to_have_count(0)
    stack.get_by_role("button", name="Retry").click()
    expect(frames).to_have_count(3)
    assert {card_id(frame) for frame in frames.all()} == set(ids)


def test_only_last_stack_expansion_can_install_frames(live_server, page):
    _, stack, ids = _stack(live_server, page)
    pending = []
    for _ in range(2):
        with hold(page, READ, "page") as held:
            stack.locator("summary").click()
        pending.append(held[0])
        stack.locator("summary").click()
        expect(stack.locator(".lv-frames")).to_be_empty()
    stack.locator("summary").click()
    frames = stack.locator(".lv-frame")
    expect(frames).to_have_count(3)
    saved = frames.first.element_handle()
    for route in reversed(pending):
        route.fulfill(json={"photos": []})
    settle(page)
    expect(frames).to_have_count(3)
    assert saved.evaluate("el=>el.isConnected")
    assert {card_id(frame) for frame in frames.all()} == set(ids)


@pytest.mark.parametrize("expanded", [False, True])
def test_checked_stack_survives_viewer_and_sort(live_server, page, expanded):
    cards, stack, ids = _stack(live_server, page)
    cover = card_id(stack)
    stack.locator("input").check()
    if expanded:
        stack.locator("summary").click()
        expect(stack.locator(".lv-frame")).to_have_count(3)
    stack.locator("button").first.dblclick()
    expect(page.locator(".lv-position")).to_have_text("3 / 3")
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    page.keyboard.press("Escape")
    expect(cards.nth(1).locator("button")).to_be_focused()
    assert set(targets(page)) == set(ids)
    page.locator("#viewSort").select_option("date")
    expect(cards.first.locator("summary")).to_contain_text("3 frames")
    assert card_id(cards.first) == cover
    expect(cards.first.locator("input")).to_be_checked()
    expect(cards.first.locator("details")).to_have_js_property("open", False)
    assert set(targets(page)) == set(ids)


def test_frame_range_and_stack_ownership(live_server, page):
    cards, stack, ids = _stack(live_server, page)
    cards.first.locator("img").click()
    expect(page.locator("#inspectorBody")).to_contain_text("robin2.jpg")
    stack.locator("img").click()
    expect(page.locator("#inspectorTitle")).to_contain_text("3 photos")
    expect(page.locator("#inspectorBody .li-photo")).to_have_count(0)
    stack.locator("summary").click()
    frames = stack.locator(".lv-frame")
    page.locator("#clearSelection").click()
    frames.first.locator("img").click()
    cards.nth(1).locator("img").click(modifiers=["Shift"])
    assert set(targets(page)) == {card_id(cards.nth(1)), card_id(frames.first)}
    add_rating_filter(page, 5)
    expect(cards).to_have_count(0)
    expect(page.locator("#coverage")).to_contain_text("0 photos")
    page.locator("#viewStacks").uncheck()
    idle(page)
    assert not targets(page)


def test_map_uses_member_coordinates_not_cover(live_server, page):
    db = live_server["db"]
    _, stack, ids = _stack(live_server, page)
    member = next(i for i in ids if i != card_id(stack))
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=1, longitude=2 WHERE id=?", (member,))
    stack.locator("summary").click()
    stack.locator(f'.lv-frame[data-photo="{member}"] img').click(button="right")
    page.route("https://unpkg.com/**", lambda route: route.abort())
    page.get_by_role("menuitem", name="Show on map").click()
    expect(page.locator("#toolSummary")).to_contain_text("1 with coordinates")
    expect(page.locator("#coverage")).to_contain_text("1 photo")


@pytest.mark.parametrize("grow", [False, True])
def test_undo_restores_only_original_stack_selection(live_server, page, grow):
    db = live_server["db"]
    cards, stack, ids = _stack(live_server, page)
    stack.locator("input").check()
    stack.locator("button").first.press("6")
    expect(stack).to_have_attribute("data-color-label", "red")
    idle(page)
    if grow:
        with db.transaction():
            other = photo_ingest.add_photo(db, folder_id=live_server["data"]["folders"][0],
                                           filename="new.jpg", extension=".jpg", file_size=123,
                                           file_mtime=1.0, timestamp="2024-03-10T08:00:03")
        seed_browse_stack(db, [*ids, other])
    with hold(page, READ, "page") as pending:
        page.locator("#historyUndoBtn").click()
    assert set(pending[0].request.post_data_json["retain"]) == set(ids)
    pending[0].continue_()
    idle(page)
    expect(cards).to_have_count(3)
    expect(stack).not_to_have_attribute("data-color-label", "red")
    expect(stack.locator("input")).to_have_js_property("indeterminate", grow)
    assert set(targets(page)) == set(ids)
    stack.locator("summary").click()
    frames = stack.locator(".lv-frame")
    expect(frames).to_have_count(4 if grow else 3)
    expect(frames.locator("input:checked")).to_have_count(3)
    expect(stack.locator('.lv-frame[data-color-label="red"]')).to_have_count(0)


@pytest.mark.parametrize("action", ["click", "context", "stack"])
def test_new_selection_owns_commands_during_frame_restore(live_server, page, action):
    cards, stack, ids = _stack(live_server, page)
    stack.locator("summary").click()
    frame = stack.locator(".lv-frame").last
    frame.locator("img").click()
    frame.locator("button").first.press("6")
    expect(frame).to_have_attribute("data-color-label", "red")
    idle(page)
    frame.locator("button").first.focus()
    pending = []

    def hold_frames(route):
        if route.request.post_data_json.get("size") == 200:
            pending.append(route)
        else:
            route.continue_()

    page.route(READ, hold_frames)
    with page.expect_request(lambda r: r.url.endswith("/library/resolve") and r.post_data_json.get("size") == 200):
        page.keyboard.press("ControlOrMeta+z")
    dest = stack if action == "stack" else cards.first
    dest.locator("button").first.click(button="left" if action == "click" else "right")
    expected = set(ids) if action == "stack" else {card_id(dest)}
    assert set(targets(page)) == expected
    pending[0].continue_()
    expect(stack.locator(".lv-frame")).to_have_count(3)
    assert set(targets(page)) == expected
    if action != "click":
        expect(page.locator(".vireo-ctx-menu")).to_be_visible()
    else:
        expect(dest.locator("button")).to_be_focused()


@pytest.mark.parametrize("edit", ["keyword", "rating"])
def test_edit_invalidates_expansion_before_any_frame_arrives(live_server, page, edit):
    db = live_server["db"]
    _, stack, ids = _stack(live_server, page)
    stack.locator("input").check()
    with hold(page, READ, "page") as pending:
        stack.locator("summary").click()
    stale = pending[0].fetch()
    if edit == "keyword":
        tag = page.locator("#libraryInspector").get_by_placeholder("Add keyword")
        tag.fill("American Robin")
        with page.expect_response("**/api/batch/keyword"):
            tag.press("Enter")
        expect(stack).to_contain_text("American Robin")
    else:
        with db.transaction():
            for pid in ids:
                db.photo_review.set_rating(pid, 5)
        page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
        expect(stack).to_contain_text("★ 5")
    idle(page)
    pending[0].fulfill(response=stale)
    settle(page)
    expect(stack.locator(".lv-frame")).to_have_count(0)
    stack.locator("summary").click()
    frames = stack.locator(".lv-frame")
    expect(frames).to_have_count(3)
    expect(frames.filter(has_text="American Robin" if edit == "keyword" else "★ 5")).to_have_count(3)
    assert set(targets(page)) == set(ids)


def test_collapsed_stack_select_all_and_export_use_cover_first(live_server, page, tmp_path):
    from PIL import Image

    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(tmp_path), live_server["data"]["folders"][0]))
    for i in range(1, 4):
        Image.new("RGB", (90, 80), "teal").save(tmp_path / f"hawk{i}.jpg")
    cards, stack, ids = _stack(live_server, page)
    cover = card_id(stack)
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_have_text("5")
    assert targets(page)[:3] == [card_id(cards.first), card_id(cards.nth(1)), cover]
    assert set(targets(page)[2:]) == set(ids)
    page.locator("#clearSelection").click()
    stack.locator("input").check()
    expect(stack.locator(".lv-frame")).to_have_count(0)
    page.locator("#actionMenu").click()
    with page.expect_response("**/api/library/preview") as preview:
        page.get_by_role("menuitem", name="Export…", exact=True).click()
    selected = preview.value.request.post_data_json["selection"]
    assert selected[0] == cover and set(selected) == set(ids)
    dialog = page.locator("#viewDialog")
    dialog.locator("#exportDest").fill(str(tmp_path / "out"))
    with page.expect_request("**/api/jobs/export/preflight") as plan:
        dialog.get_by_role("button", name="Check export").click()
    assert plan.value.post_data_json["library_manifest"] == preview.value.json()["token"]
    expect(dialog).to_contain_text("3 files")
    for i in range(1, 4):
        expect(dialog).to_contain_text(f"hawk{i}")


@pytest.mark.parametrize("survive", [0, 2, 3])
def test_moved_stack_follows_surviving_checks_in_bounded_reads(live_server, page, large_library, survive):
    db = live_server["db"]
    ids = live_server["data"]["photos"][:3]
    seed_browse_stack(db, ids)
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating=4")
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    page.add_init_script("localStorage.setItem('vireo.library.viewSort','date')")
    cards = _home(live_server, page, 80)
    add_rating_filter(page, 4)
    idle(page)
    stack = cards.filter(has=page.locator("summary"))
    expect(stack).to_have_count(1)
    stack.locator("input").check()
    cover = card_id(stack)
    keep = [pid for pid in ids if pid != cover] if survive == 2 else ids[:survive]
    seed_browse_stack(db, ids, start="2025-04-10T01:59:20")
    with db.transaction():
        for pid in set(ids) - set(keep):
            db.photo_review.set_rating(pid, 0)
    reads = []
    page.on("request", lambda r: reads.append(r.post_data_json) if r.url.endswith("/library/resolve") else None)
    page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    idle(page)
    # Checking the stack also asks whether its photos can be edited, and that
    # request can still be on its way out here. Only grid reads have a page.
    grid = [r for r in reads if "page" in r]
    assert set(grid[0]["retain"]) == set(ids)
    assert set(targets(page)) == set(keep)
    if keep:
        expect(stack).to_be_in_viewport()
        expect(stack.locator("input").first).to_be_checked()
        assert card_id(stack) in keep
    else:
        expect(stack).to_have_count(0)
        expect(page.locator("#selectedCount")).to_be_hidden()
    assert len(grid) <= 2


def test_oversize_stack_revalidates_past_thousand_without_sending_oversize_retain(live_server, page):
    db = live_server["db"]
    ids = []
    with db.transaction():
        for i in range(1002):
            ids.append(photo_ingest.add_photo(db, folder_id=live_server["data"]["folders"][0],
                                              filename=f"burst{i}.jpg", extension=".jpg", file_size=1000,
                                              file_mtime=1, timestamp="2026-01-01T00:00:00"))
        db.conn.execute("UPDATE photos SET rating=4 WHERE filename LIKE 'burst%'")
    seed_browse_stack(db, ids)
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    cards = _home(live_server, page, 6)
    add_rating_filter(page, 4)
    expect(cards).to_have_count(2)
    stack = cards.filter(has=page.locator("summary"))
    stack.locator("input").check()
    assert set(targets(page)) == set(ids)
    page.locator("#viewSort").select_option("date")
    expect(cards.last.locator("summary")).to_contain_text("1002 frames")
    checked = targets(page)
    assert len(checked) == 1002
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating=0 WHERE filename LIKE 'burst%'")
        db.photo_review.set_rating(checked[-1], 4)
    reads = []
    page.on("request", lambda r: reads.append(r.post_data_json) if r.url.endswith("/library/resolve") else None)
    page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    expect(page.locator("#selectedCount")).to_have_text("1")
    assert targets(page) == checked[-1:]
    expect(cards.last.locator("input")).to_be_checked()
    assert all("retain" not in query for query in reads)
    assert sum(bool(r.get("ids_only")) for r in reads) == 1
