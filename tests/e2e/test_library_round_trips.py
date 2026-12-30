"""The installed application's Browse entry owns the selected photo IDs."""

import json
import re
from urllib.parse import parse_qs, urlsplit

import config
import pytest
from playwright.sync_api import expect


def _home(live_server, page):
    page.set_default_timeout(10000)
    config.save({**config.load(), "setup_complete": True})
    page.goto(live_server["url"] + "/")
    page.wait_for_url("**/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    page.locator("#findPhotos").fill("hawk")
    expect(cards).to_have_count(3)
    expect(page.locator("#actionMenu")).to_have_js_property("inert", False)
    return cards


def _check(cards):
    for i in (0, 2):
        cards.nth(i).locator("input").first.check()
    return [int(cards.nth(i).get_attribute("data-photo")) for i in (0, 2)]


def _go(page, name):
    page.locator("#navOverflowBtn").click()
    page.locator("#navPageResults button").filter(has_text=re.compile("^" + re.escape(name) + "(?:📌)?$")).click()


def _back(page):
    expect(page.locator("#navTabStrip a").first).to_be_visible()
    if page.locator("#navPhotoView").is_visible():
        _go(page, "Browse")
    else:
        page.locator("#navLibrary").click()


def _action(page, label):
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name=label, exact=True).click()


def _assert_targets(page, ids, label="Export…"):
    expect(page.locator("#findPhotos")).to_have_value("hawk")
    expect(page.locator(".lv-card")).to_have_count(3)
    expect(page.locator(".lv-card input:checked")).to_have_count(len(ids))
    with page.expect_response("**/api/library/preview") as preview:
        _action(page, label)
    assert preview.value.request.post_data_json["selection"] == ids
    assert preview.value.json()["count"] == len(ids)
    # The settings form changes the dialog height after the preview response.
    form = {"Export…": "#libraryExportEditor", "Process…": "#libraryProcessEditor"}.get(label)
    if form:
        expect(page.locator("#dialogBody " + form)).to_be_visible()
    page.locator("#closeViewDialog").click()
    expect(page.locator("#viewDialog")).to_be_hidden()


@pytest.mark.parametrize("destination,path", [
    ("Highlights", "/highlights"),
    ("Website", "/website"),
    ("Card cleanup", "/card-cleanup"),
    ("Duplicates", "/duplicates"),
    ("Edit", "/edit"),
    ("Import", "/import"),
    ("Jobs", "/jobs"),
    ("Folders and history", "/library-tools"),
    ("Lightroom", "/lightroom"),
    ("Logs", "/logs"),
    ("Organize", "/move"),
    ("Review by encounter", "/pipeline/review"),
    ("Review queues", "/pipeline/rapid-review"),
    ("Settings", "/settings"),
    ("Shortcuts", "/shortcuts"),
    ("Storage", "/storage"),
    ("System Health", "/system-health"),
    ("Rank these photos", "/best-batch?*"),
    ("Review as a burst", "/pipeline/review?*"),
])
def test_library_actions_still_target_checked_ids_on_return(live_server, page, destination, path):
    cards = _home(live_server, page)
    ids = _check(cards)
    if destination in ("Rank these photos", "Review as a burst"):
        _action(page, destination)
    else:
        _go(page, destination)
    page.wait_for_url(live_server["url"] + path)
    if destination == "Review as a burst":
        page.locator("#grmOverlay .grm-close").click()
    if destination == "Website":
        expect(page.locator("#siteScope")).to_contain_text("3 source photos")
    _back(page)
    _assert_targets(page, ids)
    if destination == "Jobs":
        _assert_targets(page, ids, "Process…")
        _assert_targets(page, ids, "Fixed collection…")


def test_refresh_rechecks_membership_and_never_broadens_empty_selection(live_server, page):
    cards = _home(live_server, page)
    ids = _check(cards)
    with page.expect_response("**/api/library/resolve"):
        page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    _assert_targets(page, ids)
    page.reload()
    _assert_targets(page, ids)
    from services import catalog_deletion

    catalog_deletion.delete_photos(live_server["db"], ids[:1])
    page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    expect(cards).to_have_count(2)
    expect(page.locator(f'.lv-card[data-photo="{ids[1]}"] input').first).to_be_checked()
    catalog_deletion.delete_photos(live_server["db"], ids[1:])
    page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    expect(cards).to_have_count(1)
    expect(page.locator(".lv-card input:checked")).to_have_count(0)
    _action(page, "Export…")
    expect(page.locator("#dialogBody")).to_contain_text("None of the photos you checked")
    expect(page.get_by_role("button", name="Preview all 1 photo")).to_be_visible()


def test_refresh_of_a_revised_saved_view_still_checks_membership(live_server, page):
    cards = _home(live_server, page)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("Hawks")
    page.get_by_role("button", name="Save new live view", exact=True).click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Hawks")
    ids = _check(cards)
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE library_views SET name='Raptors', revision=revision+1 WHERE name='Hawks'")
    page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    page.locator("#viewError").get_by_role("button", name="Retry").click()
    expect(page.locator("#navPhotoView option:checked")).to_have_text("Raptors")
    _assert_targets(page, ids)


def test_editor_uses_the_filtered_order_and_browse_returns_to_the_checks(live_server, page):
    cards = _home(live_server, page)
    cards.first.click(button="right")
    page.get_by_role("menuitem", name="Edit photo", exact=True).click()
    expect(page.locator("#editorNavPos")).to_have_text("1 / 3")
    page.locator("#nextBtn").click()
    expect(page.locator("#editorNavPos")).to_have_text("2 / 3")
    page.get_by_role("button", name="Back", exact=True).click()
    expect(cards).to_have_count(3)
    ids = _check(cards)
    cards.first.locator("button").first.dblclick()
    page.get_by_role("button", name="Edit photo", exact=True).click()
    expect(page.locator("#editorNavPos")).to_have_text("1 / 3")
    page.locator("#nextBtn").click()
    expect(page.locator("#editorNavPos")).to_have_text("2 / 3")
    page.get_by_test_id("nav-browse").click()
    expect(cards.nth(1).locator("button").first).to_be_focused()
    _assert_targets(page, ids)


def test_outside_photo_link_preserves_the_return_view(live_server, page):
    ids = _check(_home(live_server, page))
    photo = live_server["data"]["photos"][-1]
    link = live_server["url"] + f"/library?photo_id={photo}"
    page.goto(link)
    expect(page.locator("#dialogBody h2")).to_contain_text("robin")
    page.locator("#closeViewDialog").click()
    _assert_targets(page, ids)
    for action, title in [("keyword", "Add keyword to 1 photo"), ("collection", "Add to collection · 1 photo")]:
        page.goto(link + "&photo_action=" + action)
        expect(page.locator("#dialogBody")).to_contain_text(title)
        expect(page).not_to_have_url(re.compile("photo_action"))
        page.locator("#closeViewDialog").click()
        _assert_targets(page, ids)
    with page.expect_request("**/api/library/preview") as preview:
        page.goto(link + "&photo_action=export")
    assert preview.value.post_data_json["selection"] == [photo]
    expect(page.locator("#dialogBody #libraryExportEditor")).to_be_visible()
    page.locator("#closeViewDialog").click()
    _assert_targets(page, ids)


def test_closing_a_photo_link_records_the_restored_view_in_history(live_server, page):
    cards = _home(live_server, page)
    photo = live_server["data"]["photos"][-1]
    page.goto(live_server["url"] + f"/library?photo_id={photo}")
    expect(page.locator("#dialogBody h2")).to_contain_text("robin")
    page.locator("#closeViewDialog").click()
    expect(page.locator("#findPhotos")).to_have_value("hawk")
    expect(cards).to_have_count(3)
    # The entry the link opened on now holds the restored view, not All photos.
    state = page.evaluate("history.state")
    assert state["linkedPhoto"] is False
    assert "hawk" in json.dumps(state["scope"])
    page.locator("#findPhotos").fill("robin")
    expect(cards).to_have_count(2)
    page.go_back()
    expect(page.locator("#findPhotos")).to_have_value("hawk")
    expect(cards).to_have_count(3)
    page.reload()
    expect(page.locator("#findPhotos")).to_have_value("hawk")
    expect(cards).to_have_count(3)


def test_browser_back_rechecks_changed_members_and_keeps_tabs_independent(live_server, page):
    from services import catalog_deletion

    cards = _home(live_server, page)
    ids = _check(cards)
    _go(page, "Jobs")
    page.wait_for_url("**/jobs")
    other = page.context.new_page()
    try:
        other.goto(live_server["url"] + "/library")
        expect(other.locator(".lv-card")).to_have_count(5)
        expect(other.locator(".lv-card input:checked")).to_have_count(0)
    finally:
        other.close()
    catalog_deletion.delete_photos(live_server["db"], ids[:1])
    page.go_back()
    expect(cards).to_have_count(2)
    with page.expect_request("**/api/library/preview") as preview:
        _action(page, "Export…")
    assert preview.value.post_data_json["selection"] == ids[1:]


def test_composites_capture_exactly_the_checked_frames(live_server, page):
    cards = _home(live_server, page)
    ids = _check(cards)
    for label, job in [("Merge to HDR…", "hdr"), ("Stack focus…", "focus-stack"), ("Create panorama…", "panorama")]:
        url = "**/api/jobs/" + job
        page.route(url, lambda route: route.fulfill(status=400, json={"error": "Choose another folder"}))
        _action(page, label)
        expect(page.locator("#panoramaSelection")).to_have_text("2 photos selected")
        with page.expect_request(url) as submit:
            page.locator("#panoramaSubmit").click()
        assert submit.value.post_data_json["photo_ids"] == ids
        expect(page.locator("#panoramaStatus")).to_have_text("Choose another folder")
        page.locator("#panoramaClose").click()
    _assert_targets(page, ids)


@pytest.mark.parametrize("menu", ["card", "actions"])
def test_view_versions_opens_the_picker(live_server, page, menu):
    card = _home(live_server, page).first
    if menu == "card":
        card.click(button="right")
        page.get_by_role("menuitem", name="View versions", exact=True).click()
    else:
        card.locator("input").first.check()
        _action(page, "View versions")
    expect(page.locator("#editorVersionSelect")).to_be_visible()


def test_create_virtual_copy_in_library_and_reopen_it(live_server, page):
    cards = _home(live_server, page)
    card = cards.first
    pid = card.get_attribute("data-photo")
    card.click(button="right")
    with page.expect_response(f"**/api/photos/{pid}/versions") as created:
        page.get_by_role("menuitem", name="Create virtual copy", exact=True).click()
    assert created.value.ok
    page.wait_for_url(f"**/edit/{pid}?version=*")
    version = parse_qs(urlsplit(page.url).query)["version"][0]
    expect(page.locator("#editorVersionSelect")).to_have_value(version)
    page.get_by_role("button", name="Back", exact=True).click()
    expect(cards).to_have_count(3)
    expect(card.locator(".lv-badges")).to_contain_text("1 virtual copy")
    card.locator("button").first.dblclick()
    page.get_by_role("combobox", name="Version", exact=True).select_option(version)
    expect(page.get_by_role("button", name="Edit copy")).to_be_enabled()


@pytest.mark.parametrize("tool", ["Calendar heatmap", "Detection boxes", "Detailed grid"])
def test_detailed_tools_use_the_filtered_view_and_return_to_the_batch(live_server, page, tool):
    ids = _check(_home(live_server, page))
    page.locator("#libraryMaintenance summary").click()
    page.get_by_role("button", name=tool, exact=True).click()
    if tool == "Calendar heatmap":
        days = page.locator(".lv-months [data-date]")
        expect(days.first).to_be_visible()
        assert sum(int(title.split(" · ")[1].split()[0]) for title in days.evaluate_all(
            "days => days.map(day => day.title)")) == 3
        page.locator("#closeViewDialog").click()
    elif tool == "Detection boxes":
        boxes = page.locator(".lv-card .lv-detections rect")
        expect(boxes.first).to_be_visible()
        page.locator("#detectionGrid").click()
        expect(boxes).to_have_count(0)
    else:
        expect(page.locator(".grid-card")).to_have_count(3)
        _back(page)
    _assert_targets(page, ids)


def test_evidence_and_collection_tools_are_reachable_with_a_return_path(live_server, page):
    from services import keyword_tagging

    db = live_server["db"]
    pid, support = live_server["data"]["photos"][:2]
    with db.transaction():
        db.collections.add("Field picks", json.dumps([{"field": "extension", "op": "is", "value": ".jpg"}]))
        species = db.keywords.add("Mallard", is_species=True)
        keyword_tagging.tag_photo(db, pid, species, provenance={
            "method": "adjacent_frames", "reason": "Same bird", "reviewer": "Observer",
            "supporting_photo_ids": [support],
        })
    cards = _home(live_server, page)
    cards.last.click(button="right")
    page.get_by_role("menuitem", name="Species evidence and predictions…").click()
    evidence = page.locator(".species-provenance").filter(has_text="Mallard")
    expect(evidence.get_by_label("Reason or explanation")).to_have_value("Same bird")
    supporting_frame = evidence.get_by_role("link", name=f"Supporting frame {support}")
    expect(supporting_frame).to_have_attribute("href", f"/library?photo_id={support}")
    expect(page.locator("#viewDialog")).to_be_visible()
    evidence.get_by_label("Reason or explanation").fill("Checked the wing markings")
    evidence.get_by_role("button", name="Save species evidence").click()
    expect(evidence.get_by_text("Reason: Checked the wing markings", exact=True)).to_be_visible()
    expect(page.locator("#viewDialog .prediction-row").first).to_contain_text("Red-tailed Hawk")
    assert urlsplit(page.url).path == "/library"
    supporting_frame.click()
    expect(page.locator("#viewDialog")).to_have_attribute("data-photo-id", str(support))
    page.locator("#closeViewDialog").click()
    expect(page.locator("#findPhotos")).to_have_value("hawk")
    expect(cards).to_have_count(3)
    expect(cards.last.locator("input").first).to_be_checked()
    page.locator("#clearSelection").click()
    ids = _check(cards)
    page.locator("#libraryMaintenance summary").click()
    page.get_by_role("button", name="Manage smart collections…").click()
    page.get_by_role("region", name="Field picks").get_by_role("button", name="Edit rules…").click()
    expect(page.locator("#collectionName")).to_have_value("Field picks")
    assert urlsplit(page.url).path == "/library"
    page.keyboard.press("Escape")
    expect(page.locator("#viewDialog")).to_be_visible()
    page.locator("#closeViewDialog").click()
    _assert_targets(page, ids)


def test_open_smart_collection_in_library_and_return_to_original_checks(live_server, page):
    db = live_server["db"]
    with db.transaction():
        collection = db.collections.add("One shoot", json.dumps([{"field": "rating", "op": "is", "value": 4}]))
    cards = _home(live_server, page)
    ids = _check(cards)
    page.locator("#libraryMaintenance summary").click()
    page.get_by_role("button", name="Manage smart collections…").click()
    page.get_by_role("searchbox", name="Find a smart collection").fill("shoot")
    page.get_by_role("region", name="One shoot").get_by_role("button", name="Browse photos").click()
    expect(page.locator("#viewDialog")).to_be_hidden()
    expected = db.collections.get_photo_ids(collection)
    expect(cards).to_have_count(len(expected))
    assert {int(pid) for pid in cards.evaluate_all("cards => cards.map(card => card.dataset.photo)")} == set(expected)
    expect(cards.locator("input:checked")).to_have_count(0)
    page.go_back()
    _assert_targets(page, ids)


def test_place_suggestion_is_limited_to_the_inspected_photo(live_server, page):
    pid = live_server["data"]["photos"][0]
    with live_server["db"].transaction():
        live_server["db"].conn.execute("UPDATE photos SET latitude=1.5, longitude=2.5 WHERE id=?", (pid,))
    page.route("**/api/places/reverse-geocode?*", lambda route: route.fulfill(
        json={"place_id": "test-park", "summary": "Test park"}))
    page.route("**/api/batch/location", lambda route: route.fulfill(json={"updated": 1}))
    cards = _home(live_server, page)
    cards.last.locator("input").first.check()
    lookup = page.get_by_role("button", name="Suggest place from GPS")
    with page.expect_request("**/api/places/reverse-geocode?*") as geocode:
        lookup.click()
    assert parse_qs(urlsplit(geocode.value.url).query) == {"lat": ["1.5"], "lng": ["2.5"]}
    accept = page.get_by_role("button", name="Accept place", exact=True)
    expect(accept).to_be_visible()
    cards.first.locator("input").first.check()
    expect(accept).to_have_count(0)
    cards.first.locator("input").first.uncheck()
    lookup.click()
    with page.expect_request("**/api/batch/location") as save:
        accept.click()
    body = save.value.post_data_json
    assert body["photo_ids"] == [pid] and body["place_id"] == "test-park"
    assert body["only_unlocated"] and body["require_editable"] and body["inspector_revision"]


def test_folder_menu_targets_the_clicked_folder(live_server, page):
    park = live_server["data"]["folders"][0]
    archive = {"id": "local", "name": "Park", "state": "sending", "folder_ids": [park], "photo_count": 3}
    page.route("**/api/import/pending-archives", lambda route: route.fulfill(json={"items": [archive]}))
    ids = _check(_home(live_server, page))
    folders = page.locator("#viewAxes details:not(.lv-range)", has=page.locator("summary", has_text="Folders"))
    if folders.get_attribute("open") is None:
        folders.locator("summary").click()
    expect(folders.get_by_text("Sending to NAS")).to_be_visible()
    folders.get_by_role("button", name="Manage folder park").click()
    expect(page.get_by_role("menuitem", name="View NAS transfer…")).to_be_visible()
    expect(page.get_by_role("menuitem", name="Rescan this folder")).to_be_visible()
    assert urlsplit(page.url).path == "/library"
    page.get_by_role("menuitem", name="View NAS transfer…").click()
    expect(page.locator('#pendingArchiveItems details[data-archive-id="local"]')).to_have_attribute("open", "")
    folders.get_by_role("button", name="Manage folder park").click()
    page.route("**/api/folders/*/rescan", lambda route: route.fulfill(json={"ok": True}))
    with page.expect_request(f"**/api/folders/{park}/rescan") as sent:
        page.get_by_role("menuitem", name="Rescan this folder").click()
    assert sent.value.post_data_json == {"incremental": True}
    _assert_targets(page, ids)


@pytest.mark.parametrize("tool,command,target", [
    ("Dashboard", "Classification inventory · whole library", "#classInvSection"),
    ("Process", "Library subject evidence", "#subjectCounts[open]"),
    ("Process", "Collections, labels and maintenance…", "#radioCollection"),
])
def test_maintenance_tools_are_reachable(live_server, page, tool, command, target):
    ids = _check(_home(live_server, page))
    _go(page, tool)
    page.get_by_role("button", name=command).click()
    if target == "#radioCollection":
        expect(page.locator(target).locator("..")).to_be_visible()
    else:
        expect(page.locator(target)).to_be_visible()
    if target == "#classInvSection":
        expect(page.locator("#classInvSummary")).to_contain_text("predictions")
    if target == "#subjectCounts[open]":
        expect(page.locator("#subjectCountsResult")).to_contain_text("active mask mismatches")
    _back(page)
    _assert_targets(page, ids)


def test_map_missing_coordinates_refines_the_current_view(live_server, page):
    db = live_server["db"]
    located = live_server["data"]["photos"][0]
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=2, longitude=3 WHERE id=?", (located,))
    cards = _home(live_server, page)
    _go(page, "Map")
    page.get_by_role("button", name="Browse photos without coordinates").click()
    expect(cards).to_have_count(2)
    expect(page.locator(f'.lv-card[data-photo="{located}"]')).to_have_count(0)
    expect(page.locator("#findPhotos")).to_have_value("hawk")


@pytest.mark.parametrize("panel", ["sync", "videos"])
def test_secondary_browse_panels_preserve_library_targets(live_server, page, panel):
    ids = _check(_home(live_server, page))
    if panel == "videos":
        page.locator("#libraryMaintenance summary").click()
        page.get_by_role("button", name="Manage videos…").click()
        expect(page.locator("#videoLibrary")).to_be_visible()
        page.locator("#videoClose").click()
    else:
        page.keyboard.press("ControlOrMeta+K")
        page.locator("#cmdPaletteInput").fill("Review pending changes")
        page.locator(".cmd-palette-result[data-nav-id='sync']").click()
        expect(page.locator("#syncPreviewOverlay")).to_be_visible()
        page.locator("#syncPreviewCloseButton").click()
    _back(page)
    _assert_targets(page, ids)


def test_pair_badge_follows_the_source_in_inspect(live_server, page):
    import io

    from PIL import Image

    db = live_server["db"]
    pid = live_server["data"]["photos"][0]
    with db.transaction():
        db.conn.execute(
            "UPDATE photos SET filename='hawk1.nef', extension='.nef', companion_path='hawk1.jpg' WHERE id=?",
            (pid,),
        )
    image = io.BytesIO()
    Image.new("RGB", (320, 200), "teal").save(image, "PNG")
    page.route(f"**/photos/{pid}/full*", lambda route: route.fulfill(body=image.getvalue(), content_type="image/png"))
    cards = _home(live_server, page)
    card = cards.filter(has_text="hawk1.nef")
    badge = card.locator("[data-pair-source-id]")
    expect(badge).to_have_text("JPEG · RAW pair")
    card.locator("button").first.dblclick()
    page.locator(".lv-inspect").click()
    control = page.locator("#lightboxSourceControl")
    expect(control).to_have_text("Viewing JPEG · Show RAW")
    full = page.locator("#lightboxImg")
    expect(full).to_have_js_property("naturalWidth", 320)
    raw = io.BytesIO()
    Image.new("RGB", (640, 400), "green").save(raw, "PNG")
    held = []
    path = f"**/photos/{pid}/full*source=raw*"
    page.route(path, lambda route: route.fulfill(body=raw.getvalue(), content_type="image/png"))
    page.route(path, lambda route: held.append(route), times=2)
    for fail in (True, False):
        # A failed probe restores the JPEG at a new render URL. Its old
        # naturalWidth can still be visible while that request is in flight.
        full.evaluate("image => image.decode()")
        expect(control).to_be_enabled()
        with page.expect_request(path):
            control.press("Enter")
        expect(control).to_contain_text("Loading RAW")
        expect(full).to_have_js_property("naturalWidth", 320)
        expect(badge).to_have_text("JPEG · RAW pair")
        if fail:
            held.pop().abort()
            expect(control).to_have_text("Viewing JPEG · Show RAW")
            expect(full).to_have_js_property("naturalWidth", 320)
        else:
            held.pop().fulfill(body=raw.getvalue(), content_type="image/png")
    expect(full).to_have_js_property("naturalWidth", 640)
    expect(control).to_have_text("Viewing RAW · Show JPEG")
    expect(badge).to_have_text("RAW · JPEG pair")


def test_editing_an_expanded_stack_follows_the_frame_order(live_server, page):
    from e2e.stack_seed import seed_browse_stack

    seed_browse_stack(live_server["db"], live_server["data"]["photos"][:3])
    cards = _home(live_server, page)
    page.locator("#viewSort").select_option("date")
    expect(cards.first).to_contain_text("hawk1.jpg")
    page.locator("#viewStacks").check()
    expect(cards).to_have_count(1)
    stack = cards.locator(".lv-stack")
    if stack.get_attribute("open") is None:
        stack.locator("summary").click()
    frames = cards.locator(".lv-frame")
    expect(frames).to_have_count(3)
    last = frames.last.get_attribute("data-photo")
    frames.nth(1).click(button="right")
    page.get_by_role("menuitem", name="Edit photo", exact=True).click()
    expect(page.locator("#editorNavPos")).to_have_text("2 / 3")
    page.locator("#nextBtn").click()
    page.wait_for_url(f"**/edit/{last}")
    page.get_by_test_id("nav-browse").click()
    expect(page.locator("#findPhotos")).to_have_value("hawk")
    expect(page.locator("#selectedCount")).to_have_text("1")


def _fixed_review(page):
    """Check two frames, fix them as a review set and return it with their IDs."""
    ids = _check(page.locator(".lv-card"))
    _action(page, "Fixed collection…")
    page.locator("#viewDialog").get_by_label("Collection name", exact=True).fill("Checked frames")
    with page.expect_response("**/api/library/collections") as created:
        page.get_by_role("button", name="Create collection", exact=True).click()
    return created.value.json(), ids


def _shows_the_review(page, photo, ids):
    """The Library shows the linked photo, with only the fixed review's photos behind it."""
    expect(page.locator("#viewDialog")).to_be_visible()
    expect(page.locator("#viewDialog")).to_have_attribute("data-photo-id", str(photo))
    assert urlsplit(page.url).path == "/library"
    page.locator("#closeViewDialog").click()
    expect(page.locator("#viewDialog")).to_be_hidden()
    expect(page.locator(".lv-card")).to_have_count(len(ids))
    expect(page.locator(f'.lv-card[data-photo="{photo}"]')).to_have_count(1)
    shown = page.locator(".lv-card").evaluate_all("cards => cards.map(card => Number(card.dataset.photo))")
    assert sorted(shown) == sorted(ids)
    expect(page.locator("#filterChips")).to_contain_text("Checked frames")


def test_review_photo_links_retain_the_window_and_reject_nonmembers(live_server, page):
    _home(live_server, page)
    review, ids = _fixed_review(page)
    token = review["review"]
    base = live_server["url"] + f"/library?collection_id={review['collection']}&photo_id="
    outside = live_server["data"]["photos"][-1]
    page.goto(base + f"{outside}&library_review={token}")
    expect(page.locator("#viewError")).to_contain_text("Some photos left this view")
    expect(page.locator(".lv-card")).to_have_count(0)
    page.goto(base + f"{ids[0]}&library_review=expired")
    expect(page.locator("#viewError")).to_contain_text("review is no longer available")
    expect(page.locator(".lv-card")).to_have_count(0)
    page.goto(base + f"{ids[0]}&library_review={token}")
    _shows_the_review(page, ids[0], ids)
    # The set is now this tab's view, so another page and Browse return to it.
    page.goto(live_server["url"] + "/settings")
    page.locator("#navLibrary").click()
    expect(page.locator(".lv-card")).to_have_count(len(ids))


def test_a_reopened_review_names_the_set_above_the_grid(live_server, page):
    _home(live_server, page)
    _, ids = _fixed_review(page)
    page.goto(live_server["url"] + "/library")
    page.locator("#libraryMaintenance > summary").click()
    page.locator("#reopenReview").click()
    page.locator("#viewDialog").get_by_role("button", name="Browse", exact=True).click()
    expect(page.locator(".lv-card")).to_have_count(len(ids))
    page.locator("#filterChips").get_by_role("button", name="Checked frames (2) ×", exact=True).click()
    expect(page.locator(".lv-card")).to_have_count(len(live_server["data"]["photos"]))


def test_audit_opens_a_photo_in_the_library_and_back_returns_to_the_findings(live_server, page):
    _home(live_server, page)
    review, ids = _fixed_review(page)
    db = live_server["db"]
    # A quality score with no measured subject is a finding for each photo.
    with db.transaction():
        db.conn.execute("UPDATE photos SET quality_score=0.5")
    audit = f"/audit?collection_id={review['collection']}&library_review={review['review']}"
    page.goto(live_server["url"] + audit + "#subjects")
    page.locator("#btnSubjects").click()
    findings = page.locator("#subjectContent details", has_text="Quality scores from a different subject")
    expect(findings.locator("summary")).to_contain_text(f"({len(ids)})", timeout=15000)
    findings.locator("summary").click()
    findings.locator(f'a[href*="photo_id={ids[1]}&"]').click()
    _shows_the_review(page, ids[1], ids)
    page.go_back()
    expect(page.locator("#auditScope")).to_contain_text("Fixed review · Checked frames")


def test_back_from_an_audit_photo_leaves_the_earlier_view_and_checks_alone(live_server, page):
    _home(live_server, page)
    review, ids = _fixed_review(page)
    page.goto(live_server["url"] + f"/library?collection_id={review['collection']}&photo_id={ids[0]}"
              f"&library_review={review['review']}")
    expect(page.locator("#viewDialog")).to_be_visible()
    page.goto(live_server["url"] + "/settings")
    page.locator("#navLibrary").click()
    _assert_targets(page, ids)


def test_leaving_during_refresh_keeps_the_checked_targets(live_server, page):
    ids = _check(_home(live_server, page))
    held = []

    def delay_refresh(route):
        body = route.request.post_data_json
        if not held and body.get("page") and body.get("retain"):
            held.append(route)
        else:
            route.continue_()

    page.route("**/api/library/resolve", delay_refresh)
    with page.expect_request(lambda r: r.url.endswith("/api/library/resolve") and "retain" in r.post_data_json):
        page.evaluate("document.dispatchEvent(new Event('photo:metadatachanged'))")
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "true")
    _go(page, "Jobs")
    page.wait_for_url("**/jobs")
    assert held
    page.unroute("**/api/library/resolve", delay_refresh)
    _back(page)
    for label in ["Export…", "Process…", "Fixed collection…"]:
        _assert_targets(page, ids, label)


def test_editor_reload_uses_this_tabs_filtered_order(live_server, page, tmp_path):
    from PIL import Image

    db = live_server["db"]
    with db.transaction():
        for row in list(db.conn.execute("SELECT id, name FROM folders")):
            folder = tmp_path / row["name"]
            folder.mkdir(parents=True, exist_ok=True)
            db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(folder), row["id"]))
            for pic in db.conn.execute("SELECT filename FROM photos WHERE folder_id=?", (row["id"],)):
                Image.new("RGB", (520, 360), (73, 12, 96)).save(folder / pic["filename"])
    cards = _home(live_server, page)
    first = cards.first.get_attribute("data-photo")

    def edit(tab, card):
        card.click(button="right")
        tab.get_by_role("menuitem", name="Edit photo", exact=True).click()
        expect(tab.locator("#exportBtn")).to_be_enabled()

    edit(page, cards.first)
    expect(page.locator("#editorNavPos")).to_have_text("1 / 3")
    page.wait_for_function("document.querySelector('#editorImg').naturalWidth > 0")
    second = page.context.new_page()
    try:
        second.goto(live_server["url"] + "/library")
        expect(second.locator(".lv-card")).to_have_count(5)
        edit(second, second.locator(f'.lv-card[data-photo="{first}"]'))
        expect(second.locator("#editorNavPos")).to_have_text("3 / 5")
        expect(page.locator("#editorNavPos")).to_have_text("1 / 3")
        page.reload()
        expect(page.locator("#exportBtn")).to_be_enabled()
        expect(page.locator("#editorNavPos")).to_have_text("1 / 3")
        expect(page.locator("#prevBtn")).to_be_disabled()
        page.locator("#nextBtn").click()
        expect(page.locator("#editorNavPos")).to_have_text("2 / 3")
        expect(second.locator("#editorNavPos")).to_have_text("3 / 5")
    finally:
        second.close()


@pytest.mark.parametrize("surface", ["library", "browse"])
@pytest.mark.parametrize("visual_only", [True, False])
def test_visual_collection_keeps_search_on_update(live_server, page, surface, visual_only):
    db = live_server["db"]
    _home(live_server, page)
    visual = {"prompt": "flying hawk", "strength": "strict"}
    rules = [] if visual_only else [{"field": "extension", "op": "is", "value": ".jpg"}]
    with db.transaction():
        cid = db.collections.add("Hawk flight", json.dumps(rules), visual_json=json.dumps(visual))
    if surface == "library":
        page.locator("#libraryMaintenance summary").click()
        page.locator("#manageCollections").click()
        group = page.get_by_role("region", name="Hawk flight")
        expect(group).to_contain_text("Includes a visual search")
        group.get_by_role("button", name="Edit rules…").click()
    else:
        page.goto(live_server["url"] + "/browse?panel=collections#collectionList")
        page.locator("#collectionList .tree-item", has_text="Hawk flight").click(button="right")
        page.get_by_role("menuitem", name="Edit rules", exact=True).click()
    expect(page.locator("#collectionPrompt")).to_have_value(visual["prompt"])
    expect(page.locator("#collectionStrength")).to_have_value(visual["strength"])
    expect(page.locator("#rulePreview")).to_contain_text("Before visual search")
    with page.expect_response(f"**/api/collections/{cid}") as wrote:
        page.locator("#collectionSaveBtn").click()
    assert wrote.value.ok
    assert "visual" not in wrote.value.request.post_data_json
    row = db.collections.get(cid)
    assert json.loads(row["visual_json"]) == visual
    assert json.loads(row["rules"]) == rules
    assert urlsplit(page.url).path == "/" + surface


def _change_history(page, operation):
    shortcut = {"undo": "ControlOrMeta+z", "redo": "ControlOrMeta+Shift+z"}[operation]
    with page.expect_response("**/api/" + operation) as change:
        page.keyboard.press(shortcut)
    assert change.value.json()["ok"]
    page.wait_for_function("!window.vireoHistoryBusy()")


def _undo_prediction(page, restored_button):
    _change_history(page, "undo")
    expect(restored_button).to_be_visible()
    expect(restored_button).to_be_enabled()
    expect(page.locator("#viewDialog [data-decision]")).to_have_count(0)


@pytest.mark.parametrize("action", ["accept", "reject"])
def test_decide_prediction_in_library(live_server, page, action):
    cards = _home(live_server, page)
    photo = int(cards.first.get_attribute("data-photo"))
    cards.first.click(button="right")
    page.get_by_role("menuitem", name="Species evidence and predictions…").click()
    row = page.locator("#viewDialog .prediction-row").filter(has_text="Red-tailed Hawk")
    decide = row.get_by_role("button", name=action.title(), exact=True)
    with page.expect_response("**/api/predictions/batch-" + action) as saved:
        decide.click()
    assert saved.value.ok
    assert saved.value.json()[action + "ed"] == 1
    if action == "accept":
        assert saved.value.request.post_data_json["expected_species"] == "Red-tailed Hawk"
    expect(row.locator(".prediction-status-tag")).to_have_text(action + "ed")
    evidence = page.locator("#viewDialog .species-provenance").filter(has_text="Red-tailed Hawk")
    _undo_prediction(page, decide)
    expect(evidence).to_have_count(0)
    _change_history(page, "redo")
    expect(row.locator(".prediction-status-tag")).to_have_text(action + "ed")
    if action == "accept":
        expect(evidence).to_be_visible()
    page.locator("#closeViewDialog").click()
    _assert_targets(page, [photo])


def test_prediction_retry_stays_on_the_same_photo(live_server, page):
    cards = _home(live_server, page)
    photo = cards.first.get_attribute("data-photo")
    path = f"**/api/predictions?photo_ids={photo}"
    page.route(path, lambda route: route.abort(), times=1)
    cards.first.click(button="right")
    page.get_by_role("menuitem", name="Species evidence and predictions…").click()
    dialog = page.locator("#viewDialog")
    with page.expect_response(path) as retry:
        dialog.get_by_role("button", name="Retry predictions").click()
    assert retry.value.ok
    expect(dialog.locator(".prediction-row").filter(has_text="Red-tailed Hawk")).to_be_visible()
    expect(dialog.get_by_role("button", name="Retry predictions")).to_have_count(0)


def test_prediction_group_targets_checked_frames(live_server, page):
    cards = _home(live_server, page)
    ids = _check(cards)
    cards.first.click(button="right")
    with page.expect_request("**/api/selection/prediction-suggestions") as loaded:
        page.get_by_role("menuitem", name="Review predictions…").click()
    assert loaded.value.post_data_json["photo_ids"] == ids
    row = page.locator("#viewDialog .prediction-row").filter(has_text="Red-tailed Hawk")
    expect(row.get_by_role("button", name="Show 2 photos")).to_be_visible()
    accept = row.get_by_role("button", name="Accept on all 2")
    with page.expect_response("**/api/predictions/batch-accept") as saved:
        accept.click()
    assert saved.value.ok
    body = saved.value.request.post_data_json
    assert body["photo_ids"] == ids
    assert body["expected_species"] == "Red-tailed Hawk"
    expect(page.locator("#viewDialog .prediction-list")).to_contain_text("No pending predictions")
    _undo_prediction(page, accept)
    _change_history(page, "redo")
    expect(page.locator("#viewDialog .prediction-list")).to_contain_text("No pending predictions")
    page.locator("#closeViewDialog").click()
    _assert_targets(page, ids)

    # Undo in another dialog must not bring back the closed prediction panel.
    _action(page, "Fixed collection…")
    create = page.get_by_role("button", name="Create collection", exact=True)
    expect(create).to_be_visible()
    page.locator("#closeViewDialog").focus()
    _change_history(page, "undo")
    expect(create).to_be_visible()


def test_manage_smart_collection_without_leaving_library(live_server, page):
    ids = _check(_home(live_server, page))
    db = live_server["db"]
    page.locator("#libraryMaintenance summary").click()
    page.locator("#manageCollections").click()
    page.get_by_role("button", name="New smart collection…").click()
    page.locator("#collectionModal").get_by_label("Collection name", exact=True).fill("Hawk flight")
    page.locator('#ruleRows [data-rule-key="value"]').fill("Hawk")
    page.locator("#collectionVisualEnabled").check()
    page.locator("#collectionPrompt").fill("landing")
    page.locator("#collectionStrength").select_option("broad")
    with page.expect_response(lambda r: r.url.endswith("/api/collections") and r.request.method == "POST") as created:
        page.locator("#collectionSaveBtn").click()
    assert created.value.ok
    cid = created.value.json()["id"]
    group = page.get_by_role("region", name="Hawk flight", exact=True)
    expect(group.get_by_text("Includes a visual search")).to_be_visible()
    expect(group.get_by_text("Location tools")).to_have_count(0)
    with page.expect_response(f"**/api/collections/{cid}/duplicate") as copied:
        group.get_by_role("button", name="Duplicate").click()
    copy_id = copied.value.json()["id"]
    duplicate = page.get_by_role("region", name="Hawk flight (copy)", exact=True)
    duplicate.get_by_role("button", name="Edit rules…").click()
    expect(page.locator("#collectionStrength")).to_have_value("broad")
    page.locator("#collectionVisualEnabled").uncheck()
    expect(page.locator("#rulePreview")).to_have_text("Matches: 1 photo")
    page.locator("#collectionSaveBtn").click()
    expect(duplicate.get_by_text("Location tools")).to_be_visible()
    assert db.collections.get(copy_id)["visual_json"] is None
    duplicate.get_by_role("button", name="Rename…").click()
    page.locator("#viewDialog").get_by_label("Collection name").fill("Landing")
    page.get_by_role("button", name="Rename", exact=True).click()
    renamed = page.get_by_role("region", name="Landing", exact=True)
    renamed.get_by_role("button", name="Delete…").click()
    page.get_by_role("button", name="Delete collection", exact=True).click()
    expect(group).to_be_visible()
    assert db.collections.get(copy_id) is None
    assert json.loads(db.collections.get(cid)["visual_json"]) == {"prompt": "landing", "strength": "broad"}
    page.locator("#closeViewDialog").click()
    _assert_targets(page, ids)


def test_stale_collection_editor_cannot_replace_a_newer_search(live_server, page):
    db = live_server["db"]
    with db.transaction():
        cid = db.collections.add("Flight", "[]", visual_json=json.dumps({"prompt": "hawk"}))
    _home(live_server, page)
    page.locator("#libraryMaintenance summary").click()
    page.locator("#manageCollections").click()
    page.get_by_role("region", name="Flight", exact=True).get_by_role("button", name="Edit rules…").click()
    page.locator("#collectionPrompt").fill("robin")
    with db.transaction():
        db.collections.update(cid, visual_json=json.dumps({"prompt": "kite"}))
    page.locator("#collectionSaveBtn").click()
    expect(page.locator("#collectionWarning")).to_contain_text("Collection changed")
    assert json.loads(db.collections.get(cid)["visual_json"]) == {"prompt": "kite"}


def test_disconnected_folder_keeps_checked_frames_until_reconnection(live_server, page, tmp_path):
    db = live_server["db"]
    folder_ids = live_server["data"]["folders"]
    folders = [tmp_path / name for name in ("park", "yard")]
    with db.transaction():
        for fid, path in zip(folder_ids, folders, strict=True):
            path.mkdir()
            db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(path), fid))
    cards = _home(live_server, page)
    ids = _check(cards)

    def check_folder_health(count):
        result = page.evaluate("window.safeFetch('/api/folders/check-health', {method:'POST'})")
        assert len(result["missing"]) == count
        with page.expect_response("**/api/library/resolve"):
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        expect(page.locator("#coverage")).to_contain_text(f"{3 * count} offline")
        expect(cards.locator("input:checked")).to_have_count(2)

    detached = folders[0].rename(tmp_path / "disconnected")
    check_folder_health(1)
    expect(page.locator(".lv-card[data-offline]")).to_have_count(3)
    detached.rename(folders[0])
    check_folder_health(0)
    _assert_targets(page, ids)


def test_folder_local_copy_uses_the_selected_root(live_server, page, tmp_path):
    source = tmp_path / "park"
    source.mkdir()
    original = source / "hawk1.jpg"
    original.write_bytes(b"original from the selected root")
    destination = tmp_path / "local"
    destination.mkdir()
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(source), live_server["data"]["folders"][0]))
    ids = _check(_home(live_server, page))
    folders = page.locator("#viewAxes details:not(.lv-range)", has=page.locator("summary", has_text="Folders"))
    if folders.get_attribute("open") is None:
        folders.locator("summary").click()
    folders.get_by_role("button", name="Manage folder park").click()
    page.get_by_role("menuitem", name="Work Locally…").click()
    modal = page.locator("#stageLocalFoldersModal")
    modal.locator("[data-local-destination-base]").fill(str(destination))
    expect(modal.locator("[data-local-destination-preview]")).to_contain_text(str(destination / "park"))
    modal.get_by_role("button", name="Copy Locally", exact=True).click()
    expect(page.locator("#toastContainer")).to_contain_text("Local folder update complete", timeout=15000)
    assert (destination / "park" / "hawk1.jpg").read_bytes() == original.read_bytes()
    expect(folders.get_by_text("Working locally", exact=True)).to_be_visible()
    folders.get_by_role("button", name="Manage folder park").click()
    expect(page.get_by_role("menuitem", name="Manage local copy…")).to_be_visible()
    page.keyboard.press("Escape")
    with page.expect_response("**/api/library/preview") as preview:
        _action(page, "Export…")
    assert preview.value.request.post_data_json["selection"] == ids
    assert not preview.value.json()["blocked"]
    expect(page.locator("#libraryExportEditor")).to_be_visible()
