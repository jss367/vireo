"""Keep the photo, edit targets and position stable in the default Library."""

import re

import pytest
from PIL import Image
from playwright.sync_api import expect
from services import keyword_tagging, photo_ingest, workspace_folders

from e2e.in_page_dialogs import accept_dialog
from e2e.library_filters import add_filter
from e2e.library_requests import card_id, hold, idle, settle, targets
from e2e.stack_seed import seed_browse_stack
from e2e.test_library_recovery import _home
from e2e.test_library_scroll import _pages


@pytest.mark.parametrize("stack", [False, True])
def test_rating_after_viewing_targets_last_photo(live_server, page, stack):
    db, ids = live_server["db"], live_server["data"]["photos"]
    if stack:
        seed_browse_stack(db, ids[:3])
        page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    cards = _home(live_server, page, 3 if stack else 5)
    before = {pid: db.photos.get(pid)["rating"] for pid in ids}
    origin = cards.last if stack else cards.first
    origin.locator("button").first.dblclick()
    expect(page.locator("#dialogBody .lv-position")).to_be_visible()
    page.keyboard.press("ArrowLeft" if stack else "ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    page.keyboard.press("Escape" if stack else "g")
    expect(cards.nth(1).locator("button").first).to_be_focused()
    with page.expect_request("**/api/library/preview") as plan, page.expect_response("**/api/batch/rating") as reply:
        page.keyboard.press("3")
    assert reply.value.ok
    assert plan.value.post_data_json["selection"] == [ids[-2]]
    assert {pid: db.photos.get(pid)["rating"] for pid in ids} == {**before, ids[-2]: 3}


def test_viewer_navigation_preserves_deliberate_checks(live_server, page):
    cards = _home(live_server, page)
    for card in [cards.first, cards.last]:
        card.locator("input").check()
    cards.first.locator("img").dblclick()
    expect(page.locator("#dialogBody h2")).to_have_text("robin2.jpg")
    page.keyboard.press("ArrowRight")
    expect(page.locator("#dialogBody h2")).to_have_text("robin1.jpg")
    page.keyboard.press("g")
    expect(cards.nth(1).locator("button").first).to_be_focused()
    expect(cards.first.locator("input")).to_be_checked()
    expect(cards.last.locator("input")).to_be_checked()
    expect(cards.nth(1).locator("input")).not_to_be_checked()


@pytest.mark.parametrize("cancel", [False, True])
def test_native_zoom_waits_for_original_pixels(live_server, page, tmp_path, cancel):
    original = tmp_path / "original.jpg"
    Image.new("RGB", (3200, 2400)).save(original)
    preview = tmp_path / "preview.jpg"
    Image.new("RGB", (1200, 900)).save(preview)
    held = []
    page.route("**/api/library/media/*/*/preview?*", lambda route: route.fulfill(path=preview))
    url = "**/api/library/media/*/*/original?v=*"
    page.route(url, lambda route: held.append(route))
    cards = _home(live_server, page)
    cards.first.locator("img").dblclick()
    image = page.locator(".lv-stage img")
    expect(image).to_have_js_property("naturalWidth", 1200)
    fit = image.get_attribute("style")
    with page.expect_request(url):
        page.keyboard.press("z")
    expect(page.locator("#dialogBody")).to_contain_text("Loading full resolution")
    assert image.get_attribute("style") == fit
    if cancel:
        page.keyboard.press("z")
    held.pop().fulfill(path=original)
    expect(image).to_have_js_property("naturalWidth", 3200)
    if cancel:
        expect(image).to_have_attribute("style", fit)
    else:
        # The image uses object-fit: contain, so its box includes the black bars.
        pixel = image.evaluate("""el => {
            const fit = Math.min(el.clientWidth / el.naturalWidth, el.clientHeight / el.naturalHeight);
            return fit * new DOMMatrix(getComputedStyle(el).transform).a * devicePixelRatio;
        }""")
        assert pixel == pytest.approx(1, abs=0.001)


def test_inspector_remembers_histogram_across_single_and_batch(live_server, page, tmp_path):
    second, first = live_server["data"]["photos"][-2:]
    Image.new("RGB", (100, 80), "black").save(tmp_path / "thumbs" / f"{first}.jpg")
    Image.new("RGB", (100, 80), "white").save(tmp_path / "thumbs" / f"{second}.jpg")
    cards = _home(live_server, page)
    cards.first.locator("img").click()
    plot = page.locator("#libraryInspector .lv-histogram")
    plot.locator("summary").click()
    expect(plot.locator("small")).to_contain_text("Near black ~100.0%")
    cards.nth(1).locator("img").click()
    expect(page.locator("#inspectorBody")).to_contain_text("robin1.jpg")
    expect(plot.locator("small")).to_contain_text("Near channel limit ~100.0%")
    cards.nth(2).locator("input").check()
    expect(plot).to_have_count(0)
    cards.nth(2).locator("input").uncheck()
    expect(plot.locator("small")).to_contain_text("Near channel limit ~100.0%")
    plot.locator("summary").click()
    cards.first.locator("img").click()
    expect(page.locator("#inspectorBody")).to_contain_text("robin2.jpg")
    expect(plot).to_have_js_property("open", False)


def test_enter_retries_failed_keyword_lookup(live_server, page):
    cards = _home(live_server, page)
    cards.first.locator("input").check()
    tag = page.locator("#libraryInspector").get_by_placeholder("Add keyword")
    url = "**/api/library/keyword-choices?*"
    page.route(url, lambda r: r.abort(), times=1)
    tag.fill("Red")
    expect(page.locator(".li-choices").filter(has_text="Try typing again")).to_be_visible()
    with page.expect_request(url):
        tag.press("Enter")
    expect(page.locator("#libraryInspector .li-tag").filter(has_text="Red")).to_be_visible()


def _folder(live_server, path):
    path.mkdir(parents=True)
    db = live_server["db"]
    fid = workspace_folders.add_folder(db, str(path), name=path.name)
    with db.transaction():
        photo_ingest.add_photo(
            db, folder_id=fid, filename=f"sample{fid}.jpg", extension=".jpg", file_size=1000,
            file_mtime=1.0, timestamp="2026-12-13T00:00:00",
        )
    return fid


def test_folder_status_distinguishes_staging_and_opens_transfer(live_server, page, tmp_path):
    db = live_server["db"]
    day = "Brazil/2026/2026-12-13"
    staged = _folder(live_server, tmp_path / "staging/import-current" / day)
    archived = _folder(live_server, tmp_path / "staging-backup" / day)
    root = tmp_path / "staging/import-kept-locally"
    pending = _folder(live_server, root / day)
    destination = "/Volumes/Photography/Brazil"
    _pending_archive(db, db.catalog_key, root, destination)
    _home(live_server, page, 8)
    title = page.locator("#viewAxes summary", has_text="Folders").first
    if not title.evaluate("t=>t.parentElement.open"):
        title.click()

    def row(fid):
        return page.locator(f'#viewAxes button[data-row="{fid}"]').filter(has_text="2026-12-13")

    expect(row(staged)).to_contain_text("Staged")
    expect(row(staged)).to_have_accessible_name(re.compile("Staged"))
    expect(row(archived)).to_have_text("2026-12-13")
    expect(row(pending)).to_contain_text("Waiting for NAS transfer")
    expect(row(pending)).to_have_accessible_name(re.compile("Waiting for NAS transfer.*" + destination))
    transfer = page.get_by_role("button", name="NAS transfer options")
    expect(transfer).to_have_accessible_name(re.compile("NAS transfer options.*" + destination))
    transfer.click()
    expect(page.locator(".pending-archive-destination").filter(has_text=destination)).to_be_visible()


def _tagging_grid(live_server, page, field):
    _seed_filtered_library(live_server["db"], live_server["data"]["folders"][0])
    page.set_viewport_size({"width": 1400, "height": 800})
    cards = _home(live_server, page, 80)
    page.wait_for_function("window.VireoFilter && VireoFilter.isReady()")
    if field == "species":
        add_filter(page, "Missing species")
        expect(page.locator("#coverage")).to_contain_text("163")
    else:
        rule = ["keyword", "is", "Marsh"] if field == "keyword" else ["rating", ">=", 0]
        with page.expect_response(lambda r: r.url.endswith("library/resolve") and "page" in r.request.post_data_json):
            page.evaluate("args => VireoFilter.addRule(...args)", rule)
        expect(page.locator("#viewResults")).to_have_js_property("inert", False)
    card = cards.nth(30)
    card.evaluate("n=>n.scrollIntoView({block:'center'})")
    card.locator("img").click()
    expect(page.locator("#libraryInspector").get_by_placeholder("Add keyword")).to_be_visible()
    return cards


@pytest.mark.parametrize("action", ["add", "remove", "scroll", "unrelated"])
def test_keyword_edit_keeps_scroll_position(live_server, page, action):
    cards = _tagging_grid(live_server, page, "rating" if action == "unrelated" else "keyword")
    photo = cards.nth(30).get_attribute("data-photo")
    inspector = page.locator("#libraryInspector")
    main = page.locator("#library main")
    before = main.evaluate("n=>n.scrollTop")
    assert before > 400
    queries = _pages(page)
    held = []

    def hold_page(route):
        if "page" in route.request.post_data_json:
            held.append(route)
        else:
            route.continue_()

    if action == "remove":
        inspector.get_by_role("button", name="Remove Marsh").click()
        accept_dialog(page)
        expect(page.locator("#coverage")).to_contain_text("159")
        expect(page.locator(f'.lv-card[data-photo="{photo}"]')).to_have_count(0)
    else:
        tag = inspector.get_by_placeholder("Add keyword")
        tag.fill("Late light")
        if action == "scroll":
            page.route("**/api/library/resolve", hold_page)
            with page.expect_request(lambda r: r.url.endswith("library/resolve") and "page" in r.post_data_json):
                tag.press("Enter")
            before = main.evaluate("n=>n.scrollTop+=950")
            held.pop().continue_()
        else:
            tag.press("Enter")
        expect(inspector.locator(".li-tag").filter(has_text="Late light")).to_be_visible()
        if action == "unrelated":
            assert not queries
    assert main.evaluate("n=>n.scrollTop") == pytest.approx(before, abs=2)


def test_tag_refresh_follows_scrolling_into_another_page(live_server, page):
    cards = _tagging_grid(live_server, page, "keyword")
    cards.last.evaluate("n=>n.scrollIntoView()")
    expect(cards).to_have_count(160)
    cards.nth(30).evaluate("n=>n.scrollIntoView({block:'center'})")
    tag = page.locator("#libraryInspector").get_by_placeholder("Add keyword")
    tag.fill("Late light")
    held = []

    def hold_first(route):
        if not held and "page" in route.request.post_data_json:
            held.append(route)
        else:
            route.continue_()

    page.route("**/api/library/resolve", hold_first)
    with page.expect_request(lambda r: r.url.endswith("library/resolve") and "page" in r.post_data_json):
        tag.press("Enter")
    later = cards.nth(125)
    later.evaluate("n=>n.scrollIntoView({block:'center'})")
    photo = later.get_attribute("data-photo")
    before = later.bounding_box()
    boundary = cards.nth(80).bounding_box()["x"]
    held[0].continue_()
    expect(page.locator("#libraryInspector .li-tag").filter(has_text="Late light")).to_be_visible()
    restored = page.locator(f'.lv-card[data-photo="{photo}"]')
    expect(restored).to_be_in_viewport()
    assert restored.bounding_box() == pytest.approx(before, abs=2)
    page.locator("#library main").evaluate("el => el.scrollTop = 0")
    expect(cards).to_have_count(160)
    assert cards.nth(80).bounding_box()["x"] == pytest.approx(boundary, abs=1)


def test_tag_refresh_keeps_expanded_member_checked(live_server, page):
    db, ids = live_server["db"], live_server["data"]["photos"][:3]
    seed_browse_stack(db, ids)
    with db.transaction():
        keyword = db.keywords.add("Marsh")
        for pid in ids:
            keyword_tagging.tag_photo(db, pid, keyword)
    page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    cards = _home(live_server, page, 3)
    page.wait_for_function("window.VireoFilter && VireoFilter.isReady()")
    page.evaluate("() => VireoFilter.addRule('keyword','is','Marsh')")
    expect(cards).to_have_count(1)
    cards.locator("summary").click()
    member = cards.locator(".lv-frame").nth(1)
    member.locator("img").click()
    pid = member.get_attribute("data-photo")
    tag = page.locator("#libraryInspector").get_by_placeholder("Add keyword")
    tag.fill("In flight")
    tag.press("Enter")
    expect(page.locator("#libraryInspector .li-tag").filter(has_text="In flight")).to_be_visible()
    expect(member).to_be_visible()
    expect(member).to_have_attribute("data-photo", pid)
    expect(member.locator("input")).to_be_checked()
    expect(page.locator("#selectedCount")).to_have_text("1")


@pytest.mark.parametrize("batch", [False, True])
def test_species_edit_removes_matches_in_place(live_server, page, batch):
    cards = _tagging_grid(live_server, page, "species")
    if batch:
        cards.nth(31).locator("img").click(modifiers=["ControlOrMeta"])
        expect(page.locator("#selectedCount")).to_have_text("2")
    main = page.locator("#library main")
    tag = page.locator("#libraryInspector").get_by_placeholder("Add keyword")
    expect(tag).to_be_visible()
    before = main.evaluate("n=>n.scrollTop")
    assert before > 400
    tag.fill("American Robin")
    tag.press("Enter")
    expect(page.locator("#coverage")).to_contain_text("161" if batch else "162")
    expect(page.locator("#selectedCount")).to_be_hidden()
    assert main.evaluate("n=>n.scrollTop") == pytest.approx(before, abs=2)


@pytest.mark.parametrize("supersede", [True, False])
def test_late_keyword_refresh_reads_only_visible_batch_or_yields_to_search(live_server, page, supersede):
    cards = _tagging_grid(live_server, page, "keyword")
    cards.last.evaluate("n=>n.scrollIntoView()")
    expect(cards).to_have_count(160)
    target = cards.nth(129)
    target.evaluate("el=>el.scrollIntoView({block:'center'})")
    target.locator("img").click()
    pid = card_id(target)
    top = target.bounding_box()["y"]
    tag = page.locator("#libraryInspector").get_by_placeholder("Add keyword")
    tag.fill("Late light")
    reads = _pages(page)
    with hold(page, "**/api/library/resolve", "page") as pending:
        tag.press("Enter")
    assert reads == [2]
    if supersede:
        page.locator("#findPhotos").fill("marsh001")
        expect(cards).to_have_count(1)
        pending[0].fulfill(json={"photos": []})
        settle(page)
        expect(cards).to_contain_text("marsh001.jpg")
        assert not targets(page)
    else:
        pending[0].continue_()
        idle(page)
        expect(page.locator("#libraryInspector")).to_contain_text("Late light")
        restored = page.locator(f'.lv-card[data-photo="{pid}"]')
        assert restored.bounding_box()["y"] == pytest.approx(top, abs=2)
        assert targets(page) == [pid]
        assert reads == [2]


@pytest.mark.parametrize("all_removed", [False, True])
def test_revalidate_unloaded_tagged_frames_after_membership_change(live_server, page, all_removed):
    cards = _tagging_grid(live_server, page, "keyword")
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#selectedCount")).to_have_text("160")
    before = targets(page)
    assert card_id(cards.first) != before[-1]
    with hold(page, "**/api/library/resolve", "page") as pending:
        page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    db = live_server["db"]
    with db.transaction():
        db.conn.executemany("DELETE FROM photo_keywords WHERE photo_id=?", [(i,) for i in (before if all_removed else before[-2:])])
    pending[0].continue_()
    idle(page)
    assert targets(page) == ([] if all_removed else before[:-2])
    if all_removed:
        expect(cards).to_have_count(0)
        expect(page.locator(".lv-empty")).to_contain_text("No matching photos")
        expect(page.locator("#selectedCount")).to_be_hidden()
    else:
        expect(page.locator("#coverage")).to_contain_text("158 photos")
        expect(cards.locator("input:checked")).to_have_count(80)


def _seed_filtered_library(db, folder_id, count=160):
    """Photos that all match one keyword, so a keyword filter is scrollable."""
    kw = db.keywords.add("Marsh")
    db.commit()
    for i in range(count):
        pid = photo_ingest.add_photo(
            db, folder_id=folder_id,
            filename=f"marsh{i:03d}.jpg",
            extension=".jpg",
            file_size=1000,
            file_mtime=1.0,
            timestamp=f"2024-05-01T{i // 60:02d}:{i % 60:02d}:00",
        )
        keyword_tagging.tag_photo(db, pid, kw)
        db.commit()
    return kw


def _pending_archive(db, workspace_id, staging, destination):
    db.conn.execute(
        "INSERT INTO pending_archives "
        "(id, workspace_id, destination, staging_destination, target_json) "
        "VALUES (?, ?, ?, ?, '{}')",
        ("import-kept-locally", workspace_id, destination, str(staging)),
    )
    db.conn.commit()
