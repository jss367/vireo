"""Reviewing one set must never authorize a different write."""

import json
from urllib.parse import parse_qs, urlparse

import pytest
from playwright.sync_api import expect

from e2e.in_page_dialogs import ACCEPT, CANCEL, DIALOG
from e2e.test_highlights_best_decision import _seed_hawks
from e2e.test_photo_context_menu import _menu, _serve_photos
from e2e.test_pipeline_rapid_review import _goto_rapid_review, _mock_pipeline_rapid_review


def test_replace_only_the_confirmed_collection(live_server, page):
    db = live_server["db"]
    _seed_hawks(db, live_server["data"])
    _serve_photos(page)
    page.goto(live_server["url"] + "/highlights")
    page.locator(".highlights-card").first.wait_for()
    page.locator("#saveBtn").click()
    name = page.locator("#saveNameInput")
    expect(name).to_be_visible()
    original = name.input_value()
    rules = json.dumps([{"field": "rating", "op": ">=", "value": 3}])
    first = db.collections.add(original, rules)
    second = db.collections.add("Other smart", rules)
    db.commit()
    page.reload()
    page.locator(".highlights-card").first.wait_for()
    page.locator("#saveBtn").click()
    warning = page.locator("#saveDuplicateWarning")
    expect(warning).to_contain_text(original)
    name.fill("New name")
    expect(page.locator("#replaceBtn")).to_be_hidden()
    name.fill(" Other smart ")
    expect(warning).to_contain_text("Other smart")
    expect(warning).not_to_contain_text(original)
    page.locator("#replaceBtn").click()
    expect(page.locator(DIALOG)).to_contain_text("smart collection")
    expect(page.locator(DIALOG)).to_contain_text("Other smart")
    page.locator(CANCEL).click()
    assert db.collections.get(second)["rules"] == rules

    page.locator("#replaceBtn").click()
    expect(page.locator(DIALOG)).to_be_visible()
    db.collections.update(second, name="Renamed elsewhere")
    db.commit()
    with page.expect_response(f"**/api/collections/{second}") as attempt:
        page.locator(ACCEPT).click()
    assert attempt.value.status == 409
    assert db.collections.get(second)["rules"] == rules
    expect(name).to_be_visible()
    expect(page.locator("#replaceBtn")).to_be_hidden()
    name.fill(original)
    page.locator("#replaceBtn").click()
    with page.expect_response(f"**/api/collections/{first}") as attempt:
        page.locator(ACCEPT).click()
    assert attempt.value.ok
    new_rules = json.loads(db.collections.get(first)["rules"])
    assert new_rules[0]["field"] == "photo_ids"
    assert sorted(new_rules[0]["value"]) == live_server["data"]["photos"]


def test_save_copy_keeps_the_visual_definition(live_server, page):
    db = live_server["db"]
    _seed_hawks(db, live_server["data"])
    visual = json.dumps({"prompt": "bird on a wire", "strength": 0.5})
    original = db.collections.add("Wires", "[]", visual)
    db.commit()
    _serve_photos(page)
    page.goto(live_server["url"] + "/highlights")
    page.locator(".highlights-card").first.wait_for()
    page.locator("#saveBtn").click()
    page.locator("#saveNameInput").fill("Wires")
    page.locator("#replaceBtn").click()
    expect(page.locator(DIALOG)).to_contain_text("visual collection")
    expect(page.locator(DIALOG)).to_contain_text(f"{len(live_server['data']['photos'])} visible photos")
    page.locator(CANCEL).click()
    with page.expect_response("**/api/highlights/save") as save:
        page.get_by_text("Save a copy", exact=True).click()
    assert save.value.ok
    assert db.collections.get(original)["visual_json"] == visual
    copy = db.collections.get(save.value.json()["id"])
    assert copy["name"] == "Wires (2)"
    assert copy["visual_json"] is None
    assert json.loads(copy["rules"])[0]["field"] == "photo_ids"


@pytest.mark.parametrize("direction", ["use_xmp", "use_db"])
def test_bulk_drift_requires_scan_and_explicit_direction(live_server, page, direction):
    rows = [
        dict(
            photo_id=i,
            filename=f"bird{i}.jpg",
            field="keywords",
            db_value=["A"],
            xmp_value=["B"],
            resolutions=["use_xmp", "use_db"] if i == 1 else [],
        )
        for i in [1, 2]
    ]
    requests = []

    def repair(route):
        requests.append(route.request.post_data_json)
        route.fulfill(json={"ok": True, "resolved": 1, "skipped": 1})

    page.route("**/api/audit/drift?review=1", lambda r: r.fulfill(json={"rows": rows, "review_token": "scan1"}))
    page.route("**/api/audit/resolve-all", repair)
    page.goto(live_server["url"] + "/audit")
    button = page.locator("#btnSyncAllFromXmp" if direction == "use_xmp" else "#btnSyncAllToXmp")
    expect(button).to_be_disabled()
    page.locator("#btnDrift").click()
    expect(button).to_be_enabled()
    button.click()
    expect(page.locator(DIALOG)).to_contain_text("bird1.jpg")
    expect(page.locator(DIALOG)).to_contain_text("1 photo will be skipped")
    expect(page.locator(DIALOG)).to_contain_text("immediately" if direction == "use_xmp" else "next metadata sync")
    page.locator(CANCEL).click()
    assert not requests
    button.click()
    with page.expect_response("**/api/audit/resolve-all"):
        page.locator(ACCEPT).click()
    assert requests == [{"direction": direction, "review_token": "scan1"}]


def test_reopened_location_review_keeps_its_own_selection(live_server, page):
    _serve_photos(page)
    page.route("https://**", lambda route: route.abort())
    db = live_server["db"]
    db.conn.execute("UPDATE photos SET latitude=37+id, longitude=-122+id")
    db.commit()

    def visit(start):
        page.goto(live_server["url"] + "/browse")
        cards = page.locator(".grid-card")
        cards.nth(start).click()
        cards.nth(start + 1).click(modifiers=["Shift"])
        ids = page.evaluate("Vireo.pageHook('getActiveSelection')()")
        with page.expect_request("**/api/location-review/preview") as preview:
            menu = _menu(page, cards.nth(start))
            menu.get_by_role("menuitem", name="Locations", exact=True).click()
            menu.get_by_text("Name locations from GPS", exact=True).click()
        assert preview.value.post_data_json["photo_ids"] == ids
        return page.url, ids

    first, ids = visit(0)
    second, others = visit(2)
    assert first != second and set(ids).isdisjoint(others)
    page.go_back()
    page.go_back()
    expect(page).to_have_url(first)
    with page.expect_request("**/api/location-review/preview") as preview:
        page.reload()
    assert preview.value.post_data_json["photo_ids"] == ids
    page.route("**/api/workspaces/active?include_folders=0", lambda r: r.fulfill(json={"id": 999}))
    page.reload()
    expect(page.locator("#locationReviewEmptyMessage")).to_contain_text("expired")
    page.unroute("**/api/workspaces/active?include_folders=0")
    token = parse_qs(urlparse(first).query)["selection"][0]
    page.evaluate("key => sessionStorage.removeItem(key)", f"vireoLocationReview:{db.active_workspace_id}:{token}")
    page.reload()
    expect(page.locator("#locationReviewEmptyMessage")).to_contain_text("expired")
    expect(page.locator("#locationReviewCollection")).to_have_value("")
    page.goto(first + "&mode=time&scope=all")
    expect(page.locator("#locationReviewEmptyMessage")).to_contain_text("expired")
    expect(page.locator("#locationReviewCollection")).to_have_value("")


def _stage_reject(page, live_server):
    results = {
        "photos": [{"id": i, "filename": f"{i}.jpg", "label": "REVIEW", "flag": "none"} for i in (1, 2, 3)],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 2,
                "species": [],
                "bursts": [{"photo_ids": [1, 2]}, {"photo_ids": [3]}],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 3, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(page, results=results)
    _goto_rapid_review(page, live_server)
    expect(page.locator(".decision-btn.reject")).to_be_enabled()
    page.keyboard.press("x")
    expect(page.locator("#rejectCount")).to_have_text("1")


@pytest.mark.parametrize("exit_action", ["See in encounter", "All bursts", "Escape", "sidebar", "desktop", "tab"])
def test_rapid_review_protects_pending_changes(live_server, page, exit_action):
    _stage_reject(page, live_server)
    rows = page.locator("#burstList .burst-row")
    rows.first.click()
    expect(page.locator("#rejectCount")).to_have_text("1")
    prompt = page.locator("#queuePrompt")
    expect(prompt).to_be_hidden()
    writes = []
    page.on("request", lambda r: writes.append(r.url) if r.url.endswith("/group/apply") else None)

    def leave():
        if exit_action == "Escape":
            page.keyboard.press("Escape")
        elif exit_action == "desktop":
            page.evaluate("() => { window.handleNativeMenuCommand('navigate', '/browse'); }")
        elif exit_action == "tab":
            page.get_by_test_id("nav-browse").click()
        elif exit_action == "sidebar":
            rows.nth(1).click()
        elif exit_action == "See in encounter":
            page.get_by_role("button", name=exit_action, exact=True).click()
        else:
            page.get_by_text(exit_action, exact=True).click()
        expect(prompt).to_be_visible()

    leave()
    prompt.get_by_text("Stay").click()
    expect(page.locator("#rejectCount")).to_have_text("1")
    leave()
    prompt.get_by_text("Discard", exact=True).click()
    if exit_action == "sidebar":
        expect(page.locator("#filename")).to_have_text("3.jpg")
    elif exit_action in ("desktop", "tab"):
        page.wait_for_url("**/browse")
    elif exit_action == "See in encounter":
        page.wait_for_url("**/pipeline/review?enc=0&burst=0")
    else:
        page.wait_for_url("**/pipeline/review")
    assert writes == []


def test_rapid_review_failed_apply_preserves_work_and_can_retry(live_server, page):
    _stage_reject(page, live_server)
    apply_url = "**/api/pipeline/group/apply"
    page.route(apply_url, lambda r: r.fulfill(status=409, json={"error": "Try again"}), times=1)
    for status in (409, 200):
        page.locator("#burstList .burst-row").nth(1).click()
        with page.expect_response(apply_url) as response:
            page.locator('[data-queue-choice="apply"]').click()
        assert response.value.status == status
        assert response.value.request.post_data_json["rejects"] == [1]
        if status == 409:
            expect(page.locator("#rejectCount")).to_have_text("1")
            expect(page.locator("#applyBtn")).to_be_enabled()
    expect(page.locator("#filename")).to_have_text("3.jpg")


def test_species_edit_survives_shortcut_and_canceled_tab_close(live_server, page):
    _mock_pipeline_rapid_review(page)
    _goto_rapid_review(page, live_server)
    expect(page.locator(".decision-btn.reject")).to_be_enabled()
    species = page.locator("#speciesInput")
    species.fill("Wood Duck")
    page.get_by_test_id("nav-browse").wait_for()
    page.keyboard.press("ControlOrMeta+2")
    page.locator('[data-queue-choice="stay"]').click()
    expect(species).to_have_value("Wood Duck")

    dialogs = []

    def keep_work(dialog):
        dialogs.append(dialog.type)
        dialog.dismiss()

    page.on("dialog", keep_work)
    with page.expect_event("dialog"):
        page.close(run_before_unload=True)
    assert dialogs == ["beforeunload"]
    expect(species).to_have_value("Wood Duck")


def test_switch_workspace_waits_for_rapid_review_decision(live_server, page):
    _stage_reject(page, live_server)
    activations = []

    def activate(route):
        activations.append(route.request.url)
        route.fulfill(json={"restore_path": "/browse"})

    page.route("**/api/workspaces/*/activate", activate)
    for choice in ("stay", "discard"):
        page.get_by_test_id("workspace-dropdown").click()
        page.locator(".ws-menu-item", has_text="Field Work").click()
        expect(page.locator("#queuePrompt")).to_be_visible()
        assert not activations
        page.locator(f'[data-queue-choice="{choice}"]').click()
        if choice == "stay":
            expect(page.locator("#rejectCount")).to_have_text("1")
    page.wait_for_url("**/browse")
    assert len(activations) == 1


def test_failed_species_edit_keeps_original_burst_and_draft(live_server, page):
    _stage_reject(page, live_server)
    species = page.locator("#speciesInput")
    species.fill("Wood Duck")
    page.route("**/api/encounters/species", lambda r: r.fulfill(status=409, json={"error": "Try again"}))
    page.locator("#burstList .burst-row").nth(1).click()
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator('[data-queue-choice="apply"]').click()
    expect(page.locator("#filename")).to_have_text("1.jpg")
    expect(page.locator("#applyBtn")).to_be_enabled()
    expect(species).to_have_value("Wood Duck")
