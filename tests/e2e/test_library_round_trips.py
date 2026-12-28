"""The installed application's Browse entry owns the selected photo IDs."""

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
    ("Species", "/highlights"),
    ("Website", "/website"),
    ("Card cleanup", "/card-cleanup"),
    ("Duplicates", "/duplicates"),
    ("Edit", "/edit"),
    ("Import", "/import"),
    ("Jobs", "/jobs"),
    ("Library tools", "/library-tools"),
    ("Lightroom", "/lightroom"),
    ("Logs", "/logs"),
    ("Organize", "/move"),
    ("Review", "/pipeline/review"),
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
        page.locator("#refreshView").click()
    _assert_targets(page, ids)
    page.reload()
    _assert_targets(page, ids)
    from services import catalog_deletion

    catalog_deletion.delete_photos(live_server["db"], ids[:1])
    page.locator("#refreshView").click()
    expect(cards).to_have_count(2)
    expect(page.locator(f'.lv-card[data-photo="{ids[1]}"] input').first).to_be_checked()
    catalog_deletion.delete_photos(live_server["db"], ids[1:])
    page.locator("#refreshView").click()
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
    page.locator("#refreshView").click()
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


@pytest.mark.parametrize("tool", ["Calendar heatmap", "Detection boxes", "Detailed grid and badges"])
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
    import json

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
    expect(evidence.get_by_role("link", name=f"Supporting frame {support}")).to_be_visible()
    expect(page.locator("#viewDialog")).to_be_visible()
    evidence.get_by_label("Reason or explanation").fill("Checked the wing markings")
    evidence.get_by_role("button", name="Save species evidence").click()
    expect(evidence.get_by_text("Reason: Checked the wing markings", exact=True)).to_be_visible()
    page.get_by_role("button", name="Review predictions in detailed grid…").click()
    expect(page.locator("#detailKeywords .species-provenance").first).to_be_visible()
    _back(page)
    expect(cards).to_have_count(3)
    expect(cards.last.locator("input").first).to_be_checked()
    page.locator("#clearSelection").click()
    ids = _check(cards)
    page.locator("#libraryMaintenance summary").click()
    page.get_by_role("button", name="Manage smart collections…").click()
    page.get_by_role("region", name="Field picks").get_by_role("button", name="Edit rules…").click()
    expect(page.locator("#collectionName")).to_have_value("Field picks")
    page.keyboard.press("Escape")
    _back(page)
    _assert_targets(page, ids)


def test_open_smart_collection_in_library_and_return_to_original_checks(live_server, page):
    import json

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
    assert parse_qs(urlsplit(page.url).query)["folder_id"] == [str(park)]
    page.keyboard.press("Escape")
    _back(page)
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
    control.click()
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


def test_review_photo_links_retain_the_window_and_reject_nonmembers(live_server, page):
    ids = _check(_home(live_server, page))
    _action(page, "Fixed collection…")
    page.get_by_label("Collection name", exact=True).fill("Checked frames")
    with page.expect_response("**/api/library/collections") as created:
        page.get_by_role("button", name="Create collection", exact=True).click()
    review = created.value.json()
    token = review["review"]
    base = live_server["url"] + f"/library?collection_id={review['collection']}&photo_id="
    outside = live_server["data"]["photos"][-1]
    page.goto(base + f"{outside}&library_review={token}")
    expect(page.locator("#viewError")).to_contain_text("Some photos left this view")
    expect(page.locator(".lv-card")).to_have_count(0)
    page.goto(base + f"{ids[0]}&library_review=expired")
    expect(page.locator("#viewError")).to_contain_text("review is no longer available")
    with page.expect_request("**/api/browse/init?*") as opened:
        page.goto(base + f"{ids[0]}&library_review={token}")
    assert opened.value.headers["x-vireo-review"] == token
    expect(page.locator(f'.grid-card[data-id="{ids[0]}"]')).to_be_visible()
    expect(page.locator(f'.grid-card[data-id="{outside}"]')).to_have_count(0)
    _back(page)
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
        page.locator("#refreshView").click()
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "true")
    _go(page, "Jobs")
    page.wait_for_url("**/jobs")
    assert held
    page.unroute("**/api/library/resolve", delay_refresh)
    _back(page)
    for label in ["Export…", "Process…", "Fixed collection…"]:
        _assert_targets(page, ids, label)
