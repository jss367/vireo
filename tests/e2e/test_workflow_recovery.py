"""Recovery from refused writes, lost receipts and unavailable analysis."""

import re

import pytest
from playwright.sync_api import expect

from e2e.seeded_species import link_seeded_species


def test_shortcut_failed_save_and_later_edits_converge(live_server, page):
    pending = []

    def config(route):
        if route.request.method == "POST" and route.request.post_data_json["keyboard_shortcuts"]["navigation"]["dashboard"] == "shift+d":
            route.fulfill(json={"ok": True})
        elif route.request.method == "POST":
            pending.append(route)
        else:
            route.continue_()

    page.route("**/api/config", config)
    page.goto(f"{live_server['url']}/shortcuts")
    key = page.locator('.shortcut-key-btn[data-ctx="navigation"][data-action="dashboard"]')

    def assign(letter):
        key.click()
        page.keyboard.press(letter)

    assign("Shift+n")
    expect(key).to_have_text("Shift+N")
    expect(page.locator("#shortcutSave")).to_contain_text("Saving")
    pending.pop().fulfill(status=503, json={"error": "Disk unavailable"})
    expect(page.locator("#shortcutSave")).to_contain_text("Disk unavailable")
    expect(key.locator("..")).to_contain_text("Last saved Unassigned")
    page.locator("#shortcutRetry").click()
    assign("Shift+d")
    assert len(pending) == 1
    with page.expect_request(lambda req: req.url.endswith("/api/config") and req.method == "POST"):
        pending.pop().fulfill(json={"ok": True})
    expect(page.locator("#shortcutSave")).to_contain_text("Shortcuts saved")
    page.keyboard.press("Shift+n")
    expect(page).to_have_url(re.compile("/shortcuts$"))
    page.keyboard.press("Shift+d")
    expect(page).to_have_url(re.compile("/dashboard$"))


@pytest.mark.parametrize("entry", ["menu", "toolbar"])
def test_keyword_retype_retries_only_failures(live_server, page, entry):
    writes = []
    loads = []
    records = [{"id": i, "name": name, "type": "general", "photo_count": 1}
               for i, name in enumerate(["Alpha", "Beta", "Gamma"], 1)]

    def identities(route):
        loads.append(True)
        route.fulfill(json=[dict(row, members=[row]) for row in records])

    def write(route):
        kid = int(route.request.url.split("/")[-1])
        writes.append(kid)
        if kid == 3 and writes.count(3) == 1:
            route.fulfill(status=409, json={"error": "Type conflict"})
            return
        if kid == 2:
            records.pop(1)
        route.fulfill(json={"merged": kid == 2})

    page.route("**/api/keywords/identities", identities)
    page.route(re.compile(r"/api/keywords/\d+$"), write)
    page.goto(f"{live_server['url']}/keywords")
    for kid in (1, 2, 3):
        page.locator(f'tr[data-id="{kid}"] .kw-cb').check()
    if entry == "menu":
        page.locator('tr[data-id="1"]').click(button="right")
        page.locator(".vireo-ctx-chip", has_text="location").click()
    else:
        page.select_option("#kwBulkType", "location")
        page.locator("#kwBulkApply").click()
    result = page.locator("#kwTypeResult")
    expect(result).to_contain_text("1 changed, 1 merged, 1 failed")
    expect(result).to_contain_text("Gamma: Type conflict")
    assert len(loads) == 2
    expect(page.locator("tr[data-id]")).to_have_count(2)
    expect(page.locator(".kw-cb:checked")).to_have_count(1)
    expect(page.locator('tr[data-id="3"] .kw-cb')).to_be_checked()
    result.get_by_role("button").click()
    expect(result).to_contain_text("0 failed")
    assert writes == [1, 2, 3, 3]


def _lightroom(live_server, page):
    page.route("**/api/import/preview", lambda route: route.fulfill(json={
        "catalogs": [{"catalog": "Birds.lrcat", "total_files": 2, "matched_files": 2,
                      "unmatched_files": 0, "keyword_count": 1}], "conflict_count": 0,
    }))
    page.goto(f"{live_server['url']}/lightroom")
    page.fill("#catalogInput", "Birds.lrcat")
    page.click("#lrAddBtn")
    page.click("#lrPreviewBtn")
    page.check('[name="strategy"][value="prefer_last"]')
    page.click("#lrImportBtn")


def test_lightroom_refusal_preserves_preview(live_server, page):
    page.route("**/api/jobs/import", lambda route: route.fulfill(status=409, json={"error": "Busy"}))
    _lightroom(live_server, page)
    expect(page.locator("#lrStatus")).to_contain_text("Busy")
    page.click("#lrReturn")
    expect(page.locator("#previewBody")).to_contain_text("Birds.lrcat")
    expect(page.locator('[value="prefer_last"]')).to_be_checked()


@pytest.mark.parametrize("lost", ["receipt", "stream"])
def test_lightroom_recovers_the_original_import(live_server, page, lost):
    launches = []

    def launch(route):
        launches.append(route.request.post_data_json["launch_id"])
        if lost == "receipt":
            route.abort()
        else:
            route.fulfill(json={"job_id": "right"})

    def jobs(route):
        rows = [{"type": "import", "id": "wrong", "config": {}}]
        if launches:
            rows.append({"type": "import", "id": "right", "config": {"launch_id": launches[0]}})
        route.fulfill(json={"active": rows, "history": []})

    page.route("**/api/jobs/import", launch)
    page.route("**/api/jobs", jobs)
    page.route("**/api/jobs/right/stream", lambda route: route.abort())
    page.route("**/api/jobs/right", lambda route: route.fulfill(json={
        "status": "completed", "result": {"imported": 1, "skipped": 1},
    }))
    _lightroom(live_server, page)
    expect(page.locator("#lrResult")).to_contain_text("Skipped: 1")
    expect(page.locator("#lrJobLink")).to_have_attribute("href", "/jobs?job=right")
    expect(page.locator("#lrDoneBtn")).to_be_visible()
    assert len(launches) == 1


@pytest.mark.parametrize(("path", "endpoint", "process_href"), [
    ("/pipeline/rapid-review", "results", "/library?tool=process&source=library"),
    ("/cull", "cull-results", "/pipeline"),
])
@pytest.mark.parametrize(("state", "href"), [
    ("error", None), ("empty", "/import"), ("insufficient", None), ("computable", "/pipeline/review"),
])
def test_review_recovery_uses_readiness_only_when_missing(live_server, page, path, endpoint, process_href, state, href):
    def results(route):
        if state == "error":
            route.fulfill(status=503, json={"error": "Paused"})
        elif endpoint == "results":
            route.fulfill(status=404, json={"error": "No pipeline results"})
        else:
            route.fulfill(json={"results": None})

    page.route("**/api/pipeline/" + endpoint, results)
    page.route("**/api/pipeline/page-init?include=readiness", lambda route: route.fulfill(
        json={"review_readiness": {"state": state}}))
    page.goto(live_server["url"] + path)
    notice = page.locator("#cullContent" if path == "/cull" else ".empty-state[role=status]")
    if state == "insufficient":
        href = process_href
    if href:
        expect(notice.locator("a")).to_have_attribute("href", href)
    else:
        expect(notice.get_by_role("button", name="Retry")).to_be_visible()
        expect(notice.locator("a")).to_have_count(0)


def test_restore_resends_the_last_confirmed_shortcuts(live_server, page):
    writes = []

    def save(route):
        if route.request.method != "POST":
            route.continue_()
            return
        writes.append(route.request.post_data_json["keyboard_shortcuts"]["navigation"]["dashboard"])
        if len(writes) == 1:
            route.abort()
        else:
            route.fulfill(json={"ok": True})

    page.route("**/api/config", save)
    page.goto(f"{live_server['url']}/shortcuts")
    key = page.locator('.shortcut-key-btn[data-ctx="navigation"][data-action="dashboard"]')
    key.click()
    page.keyboard.press("Shift+n")
    expect(key).to_have_text("Shift+N")
    page.click("#shortcutRestore")
    expect(page.locator("#shortcutSaveMessage")).to_have_text("Shortcuts saved.")
    expect(key).to_have_text("Unassigned")
    assert writes == ["shift+n", ""]


def test_lightroom_unknown_receipt_does_not_authorize_another_import(live_server, page):
    page.route("**/api/jobs/import", lambda route: route.abort())
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": []}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[]))
    _lightroom(live_server, page)
    expect(page.locator("#lrCheck")).to_be_visible()
    expect(page.locator("#lrReturn")).to_be_hidden()
    expect(page.locator("#lrImportBtn")).to_be_hidden()
    expect(page.locator("#lrJobLink")).to_have_attribute("href", re.compile(r"^/jobs\?type=import&since=\d+$"))
    page.click("#lrJobLink")
    expect(page.locator("#filterType")).to_have_value("import")
    expect(page.locator("#jobsSince")).to_be_visible()


def test_lightroom_canceled_job_can_be_dismissed(live_server, page):
    page.route("**/api/jobs/import", lambda route: route.fulfill(json={"job_id": "cancelled-import"}))
    page.route("**/api/jobs/cancelled-import/stream", lambda route: route.abort())
    page.route("**/api/jobs/cancelled-import", lambda route: route.fulfill(json={"status": "cancelled"}))
    _lightroom(live_server, page)
    expect(page.locator("#lrStatus")).to_contain_text("Canceled")
    page.click("#lrDoneBtn")
    expect(page.locator("#lrPhase1")).to_be_visible()


def test_unknown_delete_stays_locked_and_links_only_to_recent_deletions(live_server, page):
    deletes = []
    page.route("**/api/card-cleanup/scan", lambda route: route.fulfill(json={"job_id": "scan-1"}))
    page.route("**/api/jobs/scan-1/stream", lambda route: route.abort())
    page.route("**/api/jobs/scan-1", lambda route: route.fulfill(json={"status": "completed"}))
    page.route("**/api/card-cleanup/scan-1/manifest", lambda route: route.fulfill(json={
        "source_root": "/example/card", "revision": 1, "entries": [],
        "totals": {"deletable": {"count": 1, "bytes": 123}},
    }))

    def delete(route):
        deletes.append(route.request.post_data_json)
        route.fulfill(status=503, json={"error": "Reply lost"})

    page.route("**/api/card-cleanup/delete", delete)
    page.goto(f"{live_server['url']}/card-cleanup")
    page.fill("#card-cleanup-source", "/example/card")
    page.click("#card-cleanup-scan-btn")
    link = page.locator("#cleanupJobLink")
    expect(link).to_have_attribute("href", "/jobs?job=scan-1")
    page.click("#card-cleanup-delete-btn")
    page.click("#card-cleanup-confirm-btn")
    expect(page.locator("#card-cleanup-error")).to_contain_text("cannot tell whether")
    expect(link).to_have_attribute("href", re.compile(r"^/jobs\?type=card-cleanup-delete&since=\d+$"))
    expect(page.locator("#card-cleanup-delete-btn")).to_be_disabled()
    expect(page.locator("#card-cleanup-scan-btn")).to_be_disabled()
    assert len(deletes) == 1


def test_publish_keeps_the_job_link_after_stream_failure(live_server, page, tmp_path):
    link_seeded_species(live_server["db"])
    page.route("**/api/jobs/publish-site", lambda route: route.fulfill(json={"job_id": "my-publish"}))
    page.route("**/api/jobs/my-publish/stream", lambda route: route.abort())
    page.goto(f"{live_server['url']}/website")
    page.fill("#publishDest", str(tmp_path))
    page.click("#publishSubmitBtn")
    expect(page.locator("#publishStatus")).to_contain_text("Lost track")
    expect(page.locator("#publishCheckJob")).to_have_attribute("href", "/jobs?job=my-publish")
