"""Real folder moves, offline recovery, and racing Library reads."""

import pytest
from move import move_folder
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.library_requests import card_id, hold, idle, settle, targets
from e2e.test_library_filter_transitions import READ, _collection, _folder, _link
from e2e.test_library_recovery import _home

ACTIVITY = "**/api/library/views?activity=1"
NAVIGATION = "**/api/library/navigation"


def _poll(page):
    page.evaluate("window.dispatchEvent(new Event('focus'))")


def _health(server, index, status, version):
    db = server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status=? WHERE id=?", (status, server["data"]["folders"][index]))
        db.conn.execute("INSERT OR REPLACE INTO db_meta(key,value) VALUES('folder_health_version',?)", (str(version),))


@pytest.mark.parametrize("switch", [False, True])
def test_archive_merge_follows_day_until_user_navigates(live_server, page, tmp_path, switch):
    db = live_server["db"]
    source = tmp_path / "staging/import-test/Brazil"
    destination = tmp_path / "NAS/Brazil"

    def seed(root, filename):
        day = root / "2026-12-13"
        day.mkdir(parents=True)
        parent = workspace_folders.add_folder(db, str(root), name=root.name)
        leaf = workspace_folders.add_folder(db, str(day), name=day.name, parent_id=parent)
        image = day / filename
        image.write_bytes(b"bird")
        photo = photo_ingest.add_photo(db, leaf, filename, ".jpg", 4, image.stat().st_mtime)
        return parent, leaf, photo

    _, existing, older = seed(destination, "morning.jpg")
    stage, staged, newer = seed(source, "evening.jpg")
    cards = _link(live_server, page, f"folder_id={staged}")
    expect(cards).to_have_count(1)
    cards.first.locator("input").check()
    other = _folder(live_server, page)
    expect(other).to_be_visible()
    archive = "**/api/folders?with_workspace=1&archive_since=*"
    pending = []

    def folders(route):
        pending.append(route)
        if len(pending) == 1:
            route.fulfill(status=503, json={"error": "Busy"})

    page.route(archive, folders)
    with page.expect_response(archive) as rejected:
        result = move_folder(db, stage, str(destination.parent), merge=True, allow_tracked_merge=True)
        assert result["merge"]["merged_folders"] == 2
        _poll(page)
    assert rejected.value.status == 503
    rejected.value.finished()
    settle(page)
    assert targets(page) == [newer]
    if len(pending) == 1:
        with page.expect_request(archive):
            _poll(page)
    settle(page)
    response = pending[1].fetch()
    if switch:
        other.click()
        expect(cards).to_have_count(3)
    pending[1].fulfill(response=response)
    settle(page)
    idle(page)
    if switch:
        expect(cards).to_have_count(3)
        assert not targets(page)
        expect(page.locator("#filterChips")).to_contain_text("park")
    else:
        expect(cards).to_have_count(2)
        assert {card_id(card) for card in cards.all()} == {older, newer}
        assert targets(page) == [newer]
        assert page.evaluate("history.state.scope.view.choices.folders.id") == existing


@pytest.mark.parametrize("empty", [True, False])
def test_normal_poll_retries_failed_health_refresh_with_latest_snapshot(live_server, page, empty):
    ids = live_server["data"]["photos"]
    collection = _collection(live_server, ids)
    _health(live_server, 0, "missing", 8)
    cards = _link(live_server, page, f"collection_id={collection}")
    expect(cards).to_have_count(5)
    if empty:
        page.locator("#findPhotos").fill("gull")
        expect(cards).to_have_count(0)
        with live_server["db"].transaction():
            live_server["db"].conn.execute("UPDATE photos SET filename='gull.jpg' WHERE id=?", (ids[0],))
    else:
        cards.last.locator("input").check()
    _health(live_server, 0, "ok", 9)
    with hold(page, READ, "page") as failed:
        _poll(page)
    failed[0].fulfill(status=503, json={"error": "Busy"})
    expect(page.locator("#viewError")).to_contain_text("Busy")
    _health(live_server, 1, "missing", 10)
    _poll(page)
    expect(page.locator("#viewError")).to_be_hidden()
    expect(page.locator("#coverage")).to_contain_text("1 available" if empty else "2 offline")
    expect(cards).to_have_count(1 if empty else 5)
    if not empty:
        assert targets(page) == [ids[0]]
        expect(cards.last.locator("input")).to_be_checked()


def test_manual_health_update_beats_old_poll_without_losing_leaf(live_server, page):
    folder = live_server["data"]["folders"][0]
    cards = _link(live_server, page, f"folder_id={folder}")
    expect(cards).to_have_count(3)
    cards.last.locator("input").check()
    pid = card_id(cards.last)
    with hold(page, ACTIVITY) as old:
        _poll(page)
    snapshot = old[0].fetch()
    _health(live_server, 1, "missing", 11)
    with page.expect_response(lambda r: r.url.endswith("/library/resolve") and "page" in r.request.post_data_json):
        page.evaluate("document.dispatchEvent(new Event('vireo:folder-health-changed'))")
    idle(page)
    old[0].fulfill(response=snapshot)
    settle(page)
    expect(_folder(live_server, page)).to_have_attribute("aria-pressed", "true")
    expect(cards).to_have_count(3)
    assert targets(page) == [pid]


def test_folder_retry_and_relocation_without_health_version_change(live_server, page):
    cards = _home(live_server, page)
    folder = _folder(live_server, page)
    expect(folder).to_be_visible()
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET path='/new/home',name='home' WHERE id=?", (live_server["data"]["folders"][0],))
    attempts = []

    def fail_folder(route):
        if route.request.post_data_json["section"] == "folders" and not attempts:
            attempts.append(route)
            route.fulfill(status=503, json={"error": "Unavailable"})
        else:
            route.continue_()

    page.route(NAVIGATION, fail_folder)
    _poll(page)
    expect(page.locator("#viewAxes")).to_contain_text("Unavailable")
    idle(page)
    _poll(page)
    expect(folder).to_contain_text("home")
    folder.click()
    expect(cards).to_have_count(3)


def test_folder_count_precedes_summary_and_old_tree_cannot_replace_filter(live_server, page):
    with hold(page, "**/api/library/inspector", "summary") as summary:
        cards = _link(live_server, page, "")
    folder = _folder(live_server, page)
    expect(folder).to_have_attribute("aria-label", "park · 3 photos")
    summary[0].continue_()
    pending = []

    def pause_folder(route):
        if route.request.post_data_json["section"] == "folders" and not pending:
            pending.append(route)
        else:
            route.continue_()

    page.route(NAVIGATION, pause_folder)
    search = page.locator("#findPhotos")
    search.fill("hawk1")
    expect(cards).to_have_count(1)
    snapshot = pending[0].fetch()
    search.fill("hawk")
    expect(cards).to_have_count(3)
    expect(folder).to_have_attribute("aria-label", "park · 3 photos")
    pending[0].fulfill(response=snapshot)
    settle(page)
    expect(folder).to_have_attribute("aria-label", "park · 3 photos")
    expect(search).to_have_value("hawk")
