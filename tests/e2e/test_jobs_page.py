import re

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """The Jobs page's modules as ``pageModules.<file>`` and its state as
    ``jobsState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "jobs", "jobsState")


def test_system_history_is_opt_in_but_direct_links_open_it(live_server, page):
    job = _move_folder_job(live_server, {})
    job.update(id="maintenance", type="retained-cache-maintenance", status="completed",
               origin="system", summary="Removed 0 generated files")
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": []}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(
        json=[] if "origin=user" in route.request.url else [job]))
    with page.expect_response("**/api/jobs/history?limit=100&origin=user*"):
        page.goto(f"{live_server['url']}/jobs")
    row = page.locator('.job-list-item[data-job-id="maintenance"]')
    expect(page.locator("#filterOrigin")).to_have_value("user")
    expect(row).to_have_count(0)
    page.locator("#filterOrigin").select_option("system")
    expect(row).to_be_visible()
    page.goto(f"{live_server['url']}/jobs?job=maintenance")
    expect(row).to_have_class(re.compile(r"\bselected\b"))


def test_jobs_exposes_retained_import_outside_recent_history(live_server, page):
    db = live_server["db"]
    ws = db.catalog_key
    db.conn.executemany(
        "INSERT INTO job_history (id, type, workspace_id, status, started_at, result, config, tree) "
        "VALUES (?, ?, ?, 'completed', ?, '{}', '{}', '[]')",
        [("card-import", "import", ws, "2026-01-01T12:00:00")] + [
            (f"retry-{i}", "analysis-retry", ws, f"2026-01-02T12:{i // 60:02d}:{i % 60:02d}")
            for i in range(100)
        ],
    )
    db.commit()
    url = f"{live_server['url']}/jobs"
    page.goto(url)
    older = page.get_by_role("button", name="Load older jobs")
    item = page.locator('.job-list-item[data-job-id="card-import"]')
    expect(older).to_be_visible()
    expect(item).to_have_count(0)
    older.click()
    expect(item).to_be_visible()
    expect(older).to_have_count(0)
    item.click()
    expect(item).to_have_class(re.compile(r"\bselected\b"))

    page.goto(url + "?job=card-import")
    expect(item).to_have_class(re.compile(r"\bselected\b"))
    page.evaluate("pageModules.polling.fetchHistory()")
    expect(item).to_have_class(re.compile(r"\bselected\b"))


def test_active_jobs_follow_origin_filter(live_server, page):
    root = dict(_move_folder_job(live_server, {}), id="manual", origin="user")
    child = dict(root, id="follow-up", parent_job_id=root["id"], status="queued")
    system = dict(root, id="automatic", origin="system")
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": [root, child, system]}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[]))
    page.goto(f"{live_server['url']}/jobs")
    origin = page.locator("#filterOrigin")
    rows = page.locator('[data-job-source="active"]')
    cards = page.locator("#jobDetailPane .job-card")
    badge = page.locator("#runningBadge")
    expect(origin).to_have_value("user")
    expect(rows).to_have_count(2)
    expect(rows.filter(has=page.locator(".job-origin-chip", has_text="Vireo"))).to_have_count(0)
    expect(page.locator('#queueList [data-job-id="follow-up"]')).to_be_visible()
    expect(cards).to_have_count(1)
    expect(badge).to_have_text("2")

    origin.select_option("")
    expect(rows).to_have_count(3)
    expect(cards).to_have_count(2)
    expect(badge).to_have_text("3")
    page.locator("#queueHeader").click()
    expect(cards).to_have_count(1)
    expect(cards).to_contain_text("Queued")

    page.goto(f"{live_server['url']}/jobs?job=automatic")
    expect(page.locator('[data-job-id="automatic"]')).to_have_class(re.compile(r"\bselected\b"))
    origin.select_option("user")
    expect(rows).to_have_count(2)
    expect(cards).to_have_count(1)
    expect(page.locator("#jobsExcluded")).to_be_visible()
    page.get_by_role("button", name="Show selected job").click()
    expect(page.locator("#jobsExcluded")).to_be_hidden()
    expect(rows).to_have_count(3)
    origin.select_option("system")
    expect(rows).to_have_count(1)
    expect(page.locator('[data-job-id="automatic"]')).to_be_visible()
    expect(cards).to_have_count(1)
    expect(badge).to_have_text("1")


def test_finished_selected_job_in_both_snapshots_is_not_reported_excluded(live_server, page):
    # /api/jobs keeps recently finished jobs, so the same job arrives as two
    # separate objects: a terminal one in "active" and a row in history.
    job = dict(_move_folder_job(live_server, {}), id="just-done", status="completed",
               origin="user", finished_at="2026-08-16T21:40:00", duration=307)
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": [dict(job)]}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[dict(job)]))
    page.goto(f"{live_server['url']}/jobs?job=just-done")
    row = page.locator('[data-job-source="history"][data-job-id="just-done"]')
    expect(row).to_be_visible()
    expect(row).to_have_class(re.compile(r"\bselected\b"))
    expect(page.locator("#jobsExcluded")).to_be_hidden()


@pytest.mark.parametrize("result", [
    {"error": "Not enough free space on this computer for temporary processing. Free up space or import fewer photos."},
    {"error": "Temporary storage is unavailable", "import_not_started": True, "ok": False},
])
def test_import_failure_before_copy_offers_retry(live_server, page, result):
    from job_runner.outcome import attach_result_text

    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", progress={}, result=result, config={
        "sources": ["/Volumes/CARD/DCIM"], "destination": "/Volumes/Photos/Archive",
        "local_processing": True, "after_import": 1,
        "include_paths": ["/Volumes/CARD/DCIM/selected.jpg"],
        "previewed_count": 2, "checked_count": 1, "skip_duplicates": False,
    })
    attach_result_text(job)
    captured = []

    def retry(route):
        captured.append(route.request.post_data_json)
        route.fulfill(status=400, json={"error": "Still not enough space"})

    page.route("**/api/jobs/import-photos", retry)
    recovery_options = {"direct_to_nas_allowed": True, "resume_allowed": False}
    page.route("**/api/import/*/recovery-options", lambda route: route.fulfill(json=recovery_options))
    _serve_jobs_page(live_server, page, job, history=True)
    button = page.get_by_role("button", name="Retry import", exact=True)
    expect(button).to_be_visible()
    expect(page.locator("#jobDetailPane")).to_contain_text(result["error"])
    expect(page.locator("#jobDetailPane").get_by_role("link", name="View recent logs")).to_have_attribute("href", "/logs")
    expect(page.locator("#jobDetailPane")).not_to_contain_text("Retry 0 failed")
    button.click()
    expect(button).to_have_text("Retry import")
    expect(button).to_be_enabled()
    assert len(captured) == 1
    assert captured[0]["parent_import_job_id"] == job["id"]
    assert captured[0]["include_paths"] == job["config"]["include_paths"]
    assert captured[0]["local_processing"] is True
    assert captured[0]["skip_duplicates"] is False
    direct = page.get_by_role("button", name="Retry directly to NAS", exact=True)
    expect(direct).to_be_visible()
    job["import_recovery_options"] = recovery_options
    direct.click()
    expect(direct).to_be_enabled()
    expect(direct).to_have_text("Retry directly to NAS")
    assert len(captured) == 2
    assert captured[1]["local_processing"] is False
    assert captured[1]["defer_nas_transfer"] is False
    assert captured[1]["retry_direct_to_nas"] is True
    assert captured[1]["include_paths"] == job["config"]["include_paths"]
    assert captured[1]["destination"] == job["config"]["destination"]

    # A cancelled descendant's files still need regular local recovery.
    child = {**job, "id": "cancelled-retry", "status": "cancelled", "config": {
        **job["config"], "parent_import_job_id": job["id"],
    }, "result": {"cancelled": True, "photo_ids": [123], "tags_applied": False,
                   "chained": False, "landed_files": {"/local/photo.jpg": [1, 2, "hash"]}}}
    page.evaluate("rows => { jobsState.historyJobs = rows; pageModules.detail.renderHistoryDetail(rows[0]); }", [job, child])
    expect(button).to_be_visible()
    expect(direct).to_have_count(0)
    before_copy = {**child, "id": "before-copy-child", "status": "failed",
                   "result": {"import_not_started": True}}
    grandchild = {**child, "config": {**child["config"], "parent_import_job_id": before_copy["id"]}}
    page.evaluate("rows => { jobsState.historyJobs = rows; pageModules.detail.renderHistoryDetail(rows[0]); }", [job, grandchild, before_copy])
    expect(direct).to_have_count(0)
    page.evaluate("rows => { jobsState.historyJobs = rows; pageModules.detail.renderHistoryDetail(rows[0]); }", [job, before_copy])
    expect(direct).to_be_visible()
    before_copy["result"] = {"never_started": True}
    page.evaluate("rows => { jobsState.historyJobs = rows; pageModules.detail.renderHistoryDetail(rows[0]); }", [job, grandchild, before_copy])
    expect(direct).to_have_count(0)
    page.evaluate("rows => { jobsState.historyJobs = rows; pageModules.detail.renderHistoryDetail(rows[0]); }", [job, before_copy])
    expect(direct).to_be_visible()

    # A completed child owns the recovery; the old row points to it.
    child = {**job, "id": "finished-retry", "status": "completed",
             "started_at": "2026-08-16T22:00:00", "config": {
                 **job["config"], "parent_import_job_id": job["id"],
             }, "result": {"ok": True, "tags_applied": True, "chained": True}}
    page.evaluate("rows => { jobsState.historyJobs = rows; pageModules.detail.renderHistoryDetail(rows[0]); }", [job, child])
    expect(button).to_have_count(0)
    expect(direct).to_have_count(0)
    expect(page.get_by_role("button", name="Show that import")).to_be_visible()


def test_failed_import_retry_recovers_after_pending_redraw(live_server, page):
    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", progress={},
               config={"sources": ["/card"], "destination": "/nas", "local_processing": True},
               result={"import_not_started": True, "error": "No space"})
    pending = []
    page.route("**/api/import/*/recovery-options", lambda route: route.fulfill(json={
        "direct_to_nas_allowed": True, "resume_allowed": False,
    }))
    page.route("**/api/jobs/import-photos", lambda route: pending.append(route))
    _serve_jobs_page(live_server, page, job, history=True)
    page.get_by_role("button", name="Retry import", exact=True).click()
    page.evaluate("() => pageModules.detail.renderHistoryDetail(jobsState.historyJobs[0])")
    expect(page.get_by_role("button", name="Retry in progress…", exact=True)).to_be_disabled()
    pending[0].fulfill(status=400, json={"error": "Still no space"})
    expect(page.get_by_role("button", name="Retry import", exact=True)).to_be_enabled()
    expect(page.get_by_role("button", name="Retry directly to NAS", exact=True)).to_be_enabled()
    with page.expect_request("**/api/jobs/import-photos"):
        page.get_by_role("button", name="Retry directly to NAS", exact=True).click()
    page.evaluate("() => pageModules.detail.renderHistoryDetail(jobsState.historyJobs[0])")
    pending[1].fulfill(status=400, json={"error": "NAS offline"})
    expect(page.get_by_role("button", name="Retry import", exact=True)).to_be_enabled()
    expect(page.get_by_role("button", name="Retry directly to NAS", exact=True)).to_be_enabled()


@pytest.mark.parametrize("allowed_at_render", [False, True])
def test_direct_nas_retry_uses_live_server_eligibility(live_server, page, allowed_at_render):
    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", result={"import_not_started": True, "ok": False},
               config={"sources": ["/card"], "destination": "/nas", "local_processing": True})
    checks = []
    posts = []

    def options(route):
        checks.append(route.request.url)
        route.fulfill(json={"direct_to_nas_allowed": allowed_at_render and len(checks) == 1,
                            "resume_allowed": False})

    def retry(route):
        posts.append(route.request.post_data_json)
        route.fulfill(status=400, json={"error": "Unexpected import request"})

    page.route("**/api/import/*/recovery-options", options)
    page.route("**/api/jobs/import-photos", retry)
    _serve_jobs_page(live_server, page, job, history=True)
    page.wait_for_function("jobsState.historyJobs[0].import_recovery_options !== undefined")
    direct = page.get_by_role("button", name="Retry directly to NAS", exact=True)
    if allowed_at_render:
        expect(direct).to_be_visible()
        direct.click()
    expect(direct).to_have_count(0)
    expect(page.get_by_role("button", name="Retry import", exact=True)).to_be_enabled()
    assert len(checks) == (2 if allowed_at_render else 1)
    assert not posts


@pytest.mark.parametrize("failure", ["network", "server", "invalid"])
def test_direct_nas_click_check_recovers_after_unavailable_response(live_server, page, failure):
    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", result={"import_not_started": True, "ok": False},
               config={"sources": ["/card"], "destination": "/nas", "local_processing": True})
    checks = []
    posts = []

    def options(route):
        checks.append(route.request.url)
        if len(checks) == 2:
            if failure == "network":
                route.abort("failed")
            elif failure == "invalid":
                route.fulfill(json={})
            else:
                route.fulfill(status=503, json={"error": "Recovery check temporarily unavailable."})
        else:
            route.fulfill(json={"direct_to_nas_allowed": True, "resume_allowed": False})

    def retry(route):
        posts.append(route.request.post_data_json)
        route.fulfill(status=400, json={"error": "Unexpected import request"})

    page.route("**/api/import/*/recovery-options", options)
    page.route("**/api/jobs/import-photos", retry)
    _serve_jobs_page(live_server, page, job, history=True)
    direct = page.get_by_role("button", name="Retry directly to NAS", exact=True)
    expect(direct).to_be_visible()
    direct.click()
    check_again = page.get_by_role("button", name="Check again", exact=True)
    expect(check_again).to_be_visible()
    expect(direct).to_have_count(0)
    expect(page.get_by_role("button", name="Retry import", exact=True)).to_be_enabled()
    check_again.click()
    expect(direct).to_be_visible()
    expect(check_again).to_have_count(0)
    assert len(checks) == 3
    assert not posts


def test_completed_move_source_cleanup_requires_review_and_opt_in(live_server, page):
    job = _move_folder_job(live_server, {"folder_template": "%Y-%m-%d"})
    job.update(status="completed", result={
        "moved": 1357, "errors": [],
        "source_cleanup": {"state": "remaining", "file_count": 2, "xmp_count": 2},
    })
    requests = []

    def cleanup(route):
        requests.append(route.request.method)
        if route.request.method == "GET":
            if "summary=1" in route.request.url:
                route.fulfill(json={"state": "remaining", "file_count": 2, "xmp_count": 2})
                return
            route.fulfill(json={
                "state": "remaining", "file_count": 2, "xmp_count": 2,
                "review_token": "reviewed-files", "directories": [],
                "files": [{"name": "DSC_1808.xmp", "size": 265},
                          {"name": "DSC_1811.xmp", "size": 18634}],
            })
        else:
            assert route.request.post_data_json == {
                "confirm_trash": True, "review_token": "reviewed-files",
            }
            route.fulfill(json={"state": "removed", "trashed": 2, "failures": []})

    page.route("**/api/jobs/*/source-cleanup*", cleanup)
    _serve_jobs_page(live_server, page, job, history=True)
    panel = page.get_by_role("region", name="Original folder cleanup")
    expect(panel).to_contain_text("2 XMP metadata files")
    expect(panel.get_by_role("checkbox")).to_have_count(0)
    assert requests == ["GET"]
    panel.get_by_role("button", name="Review remaining files").click()
    checkbox = panel.get_by_role("checkbox")
    expect(checkbox).not_to_be_checked()
    button = panel.get_by_role("button", name="Clean up original folder")
    expect(button).to_be_disabled()
    expect(panel).to_contain_text("DSC_1811.xmp")
    assert requests == ["GET", "GET"]
    checkbox.check()
    expect(button).to_be_enabled()
    checkbox.uncheck()
    expect(button).to_be_disabled()
    checkbox.check()
    button.click()
    expect(panel).to_contain_text("The original folder has been removed.")
    expect(panel.get_by_role("checkbox")).to_have_count(0)
    assert requests == ["GET", "GET", "POST"]


def test_source_cleanup_changed_folder_requires_a_new_review(live_server, page):
    job = _move_folder_job(live_server, {"folder_template": "%Y-%m-%d"})
    job.update(status="completed", result={"moved": 1, "errors": []})

    def cleanup(route):
        if "summary=1" in route.request.url:
            route.fulfill(json={"state": "remaining", "file_count": 1, "xmp_count": 1})
        elif route.request.method == "POST":
            route.fulfill(status=409, json={"error": "The folder changed. Review remaining files again before cleaning up"})
        else:
            route.fulfill(json={
                "state": "remaining", "file_count": 1, "xmp_count": 1,
                "files": [{"name": "orphan.xmp", "size": 200}],
                "review_token": "token", "directories": [],
            })

    page.route("**/api/jobs/*/source-cleanup*", cleanup)
    _serve_jobs_page(live_server, page, job, history=True)
    panel = page.get_by_role("region", name="Original folder cleanup")
    panel.get_by_role("button", name="Review remaining files").click()
    panel.get_by_role("checkbox").check()
    panel.get_by_role("button", name="Clean up original folder").click()
    expect(panel.get_by_role("alert")).to_contain_text("The folder changed")
    expect(panel.get_by_role("checkbox")).to_have_count(0)
    panel.get_by_role("button", name="Review remaining files").click()
    expect(panel.get_by_role("checkbox")).not_to_be_checked()


def test_source_cleanup_refreshes_stale_move_result_after_reload(live_server, page):
    job = _move_folder_job(live_server, {"folder_template": "%Y-%m-%d"})
    job.update(status="completed", result={
        "moved": 1, "errors": [],
        "source_cleanup": {"state": "remaining", "file_count": 49, "xmp_count": 49},
    })
    page.route("**/api/jobs/*/source-cleanup?summary=1",
               lambda route: route.fulfill(json={"state": "removed", "file_count": 0}))
    _serve_jobs_page(live_server, page, job, history=True)
    panel = page.get_by_role("region", name="Original folder cleanup")
    expect(panel).to_contain_text("The original folder has been removed.")
    expect(panel).not_to_contain_text("49")
    page.reload()
    page.locator('.job-list-item[data-job-id="' + job["id"] + '"]').click()
    expect(panel).to_contain_text("The original folder has been removed.")
    expect(panel.get_by_role("button", name="Review remaining files")).to_have_count(0)


def test_idle_sleep_indicator_and_tooltip_in_jobs_header(live_server, page):
    keeping_awake = True
    job = _move_folder_job(live_server, {})
    page.route(
        "**/api/jobs",
        lambda route: route.fulfill(
            json={"active": [job], "keeping_awake": keeping_awake},
        ),
    )
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[]))
    page.goto(f"{live_server['url']}/jobs")

    header = page.locator(".jobs-list-header")
    indicator = header.get_by_text("Preventing idle sleep", exact=True)
    tooltip = header.get_by_role("tooltip")
    expect(header.locator("#runningBadge")).to_have_text("1")
    expect(indicator).to_be_visible()
    expect(indicator).to_have_accessible_description("Closing the laptop lid can still interrupt jobs.")
    expect(tooltip).to_be_hidden()

    indicator.hover()
    expect(tooltip).to_be_visible()
    tooltip.hover()
    expect(tooltip).to_be_visible()
    header.locator("#runningBadge").hover()
    expect(tooltip).to_be_hidden()

    page.locator("#filterOrigin").select_option("system")
    expect(header.locator("#runningBadge")).to_be_hidden()
    expect(indicator).to_be_visible()
    indicator.focus()
    expect(tooltip).to_be_visible()
    indicator.press("Escape")
    expect(tooltip).to_be_hidden()
    expect(indicator).to_be_focused()
    indicator.hover()
    expect(tooltip).to_be_visible()

    keeping_awake = False
    page.evaluate("pageModules.polling.fetchJobs()")
    expect(indicator).to_be_hidden()
    expect(tooltip).to_be_hidden()


def _move_folder_job(live_server, config):
    base = {
        "folder_id": 42,
        "destination": "/Volumes/Photos/Archive",
        "source_path": "/Volumes/Camera/Paris",
        "resolved_destination": "/Volumes/Photos/Archive",
        "merge": False,
    }
    base.update(config)
    return {
        "id": "move-folder-route-test",
        "type": "move-folder",
        "status": "running",
        "started_at": "2026-08-16T21:34:53",
        "finished_at": None,
        "duration": None,
        "progress": {
            "current": 31,
            "total": 503,
            "current_file": "DSC_5656.NEF",
            "phase": "Organizing by capture date",
        },
        "result": None,
        "errors": [],
        "config": base,
        "workspace_id": live_server["db"].catalog_key,
        "steps": [],
        "pausable": False,
    }


def _serve_jobs_page(live_server, page, job, *, history=False):
    """Serve one job either as an active job (default) or as a history row.

    History jobs need a click flow to reach the detail card, so this helper
    also opens the detail pane for that case.
    """
    active_jobs = [] if history else [job]
    history_jobs = [job] if history else []
    page.route(
        "**/api/jobs",
        lambda route: route.fulfill(
            status=200,
            content_type="application/json",
            json={
                "active": active_jobs,
                "active_workspace_id": live_server["db"].catalog_key,
                "workspace_names": {},
                "keeping_awake": True,
            },
        ),
    )
    page.route(
        "**/api/jobs/history?*",
        lambda route: route.fulfill(
            status=200, content_type="application/json", json=history_jobs
        ),
    )
    page.goto(f"{live_server['url']}/jobs")
    if history:
        # Wait for the history row to render, then open its detail card.
        page.locator(
            '.job-list-item[data-job-id="' + job["id"] + '"]'
        ).click()


@pytest.mark.parametrize("resumable", [True, False])
@pytest.mark.parametrize("recorded", [True, False])
def test_import_resume_checks_pipeline_outside_history_window(live_server, page, resumable, recorded):
    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", result={
        "interrupted": True, "photo_ids": [1], "tags_applied": True,
    }, config={
        "sources": ["/card"], "destination": "/archive", "chain_already_ran": recorded,
        "chain_process_job_ids": ["old-pipeline"] if recorded else [],
    })
    requests = []

    def options(route):
        requests.append(route.request.url)
        route.fulfill(json={"direct_to_nas_allowed": False, "resume_allowed": resumable})

    page.route("**/api/import/*/recovery-options", options)
    _serve_jobs_page(live_server, page, job, history=True)
    page.wait_for_function("jobsState.historyJobs[0].import_resume_allowed === " + str(resumable).lower())
    assert requests
    resume = page.get_by_role("button", name="Resume import", exact=True)
    if resumable:
        expect(resume).to_be_visible()
    else:
        expect(resume).to_have_count(0)


@pytest.mark.parametrize("taken_over", [False, True])
@pytest.mark.parametrize("response_status", [200, 409])
def test_interrupted_failed_files_wait_for_recovery_and_show_conflict(live_server, page, taken_over, response_status):
    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", result={
        "interrupted": True, "photo_ids": [1], "failed": 2,
    }, config={"sources": ["/card"], "destination": "/archive"})
    pending = []
    page.route("**/api/import/*/recovery-options", lambda route: pending.append(route))
    _serve_jobs_page(live_server, page, job, history=True)
    pane = page.locator("#jobDetailPane")
    expect(pane).to_contain_text("Checking recovery options…")
    expect(pane.locator("[data-retry-import-job]")).to_have_count(0)
    assert pending
    options = {"direct_to_nas_allowed": False, "resume_allowed": False,
               "error": "This import already started processing its photos."}
    if taken_over:
        options.update(taken_over_by_job_id="later-import", takeover="done")
    pending[0].fulfill(status=response_status, json=options)
    expect(pane).not_to_contain_text("Checking recovery options…")
    expect(pane).to_contain_text(options["error"])
    expect(pane.locator("[data-retry-import-job]")).to_have_count(0)
    expect(pane.locator('[data-show-job="later-import"]')).to_have_count(1 if taken_over else 0)


@pytest.mark.parametrize("failure", ["network", "server", "invalid"])
def test_import_recovery_check_can_retry_after_connection_failure(live_server, page, failure):
    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", result={
        "interrupted": True, "photo_ids": [1], "failed": 2,
    }, config={"sources": ["/card"], "destination": "/archive"})
    checks = []
    import_requests = []

    def options(route):
        checks.append(route.request.url)
        if len(checks) == 1:
            if failure == "network":
                route.abort("failed")
            elif failure == "invalid":
                route.fulfill(json={})
            else:
                route.fulfill(status=503, json={"error": "Recovery check temporarily unavailable."})
        else:
            route.fulfill(json={"direct_to_nas_allowed": False, "resume_allowed": True})

    def retry(route):
        import_requests.append(route.request.post_data_json)
        route.fulfill(status=400, json={"error": "Unexpected import request"})

    page.route("**/api/import/*/recovery-options", options)
    page.route("**/api/jobs/import-photos", retry)
    _serve_jobs_page(live_server, page, job, history=True)
    pane = page.locator("#jobDetailPane")
    check_again = page.get_by_role("button", name="Check again", exact=True)
    expect(check_again).to_be_visible()
    expect(pane.locator("[data-retry-import-job]")).to_have_count(0)
    check_again.click()
    expect(page.get_by_role("button", name="Resume import", exact=True)).to_be_visible()
    expect(check_again).to_have_count(0)
    assert len(checks) == 2
    assert not import_requests


def test_move_folder_job_shows_source_and_destination(live_server, page):
    """History entries predating the plan snapshot keep the generic note."""
    job = _move_folder_job(live_server, {"folder_template": "%Y/%Y-%m-%d"})
    _serve_jobs_page(live_server, page, job)

    move_route = page.locator(".job-move-route")
    expect(move_route).to_be_visible()
    expect(move_route.locator(".job-move-route-label")).to_have_text(
        ["From", "To"]
    )
    expect(move_route.locator(".job-move-route-path")).to_have_text(
        ["/Volumes/Camera/Paris", "/Volumes/Photos/Archive"]
    )
    expect(move_route.locator(".job-move-route-note")).to_contain_text(
        "Organizing photos into capture-date folders using %Y/%Y-%m-%d"
    )


def test_move_folder_job_shows_the_single_capture_date_folder(
    live_server, page,
):
    """One capture date: "To" is the date folder itself, and says so.

    While the move is live, the counts are the pre-move plan, so the note
    labels them as planned rather than claiming every photo already landed.
    """
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "resolved_destination": "/Volumes/Photos/Archive/2026-09-12",
        "date_destinations": [{
            "path": "/Volumes/Photos/Archive/2026-09-12",
            "relative_path": "2026-09-12",
            "photo_count": 499,
        }],
        "date_destination_count": 1,
        "date_photo_count": 499,
    })
    _serve_jobs_page(live_server, page, job)

    move_route = page.locator(".job-move-route")
    expect(move_route.locator(".job-move-route-path")).to_have_text(
        ["/Volumes/Camera/Paris", "/Volumes/Photos/Archive/2026-09-12"]
    )
    expect(move_route.locator(".job-move-route-note")).to_contain_text(
        "All 499 photos planned to land in this single folder"
    )
    expect(move_route.locator(".job-move-route-dates")).to_have_count(0)


def test_move_folder_job_lists_the_capture_date_folders(live_server, page):
    """Several capture dates: "To" is the root, with the fan-out listed.

    Live counts are the plan, so the header says "planned" — not that the
    photos have already been split.
    """
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "date_destinations": [
            {
                "path": "/Volumes/Photos/Archive/2026-09-12",
                "relative_path": "2026-09-12",
                "photo_count": 300,
            },
            {
                "path": "/Volumes/Photos/Archive/2026-09-13",
                "relative_path": "2026-09-13",
                "photo_count": 199,
            },
        ],
        "date_destination_count": 5,
        "date_photo_count": 700,
    })
    _serve_jobs_page(live_server, page, job)

    move_route = page.locator(".job-move-route")
    expect(move_route.locator(".job-move-route-path")).to_have_text(
        ["/Volumes/Camera/Paris", "/Volumes/Photos/Archive"]
    )
    expect(move_route.locator(".job-move-route-note")).to_contain_text(
        "700 photos planned across 5 capture-date folders under this path"
    )
    expect(move_route.locator(".job-move-route-dates li")).to_have_text([
        "2026-09-12 · 300 photos",
        "2026-09-13 · 199 photos",
        "+ 3 more folders",
    ])


def test_move_folder_job_reports_partial_single_landing_after_completion(
    live_server, page,
):
    """Completed history uses ``result`` to show what actually landed.

    ``move_folder_by_date`` skips missing sources and destination collisions,
    so a "planned 499, moved 497" split is real. The note must not claim all
    499 landed when only 497 did.
    """
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "resolved_destination": "/Volumes/Photos/Archive/2026-09-12",
        "date_destinations": [{
            "path": "/Volumes/Photos/Archive/2026-09-12",
            "relative_path": "2026-09-12",
            "photo_count": 499,
        }],
        "date_destination_count": 1,
        "date_photo_count": 499,
    })
    job["status"] = "completed"
    job["finished_at"] = "2026-08-16T21:39:12"
    job["result"] = {
        "moved": 497,
        "errors": ["skipped 2 photos"],
        "destinations": [{
            "path": "/Volumes/Photos/Archive/2026-09-12",
            "planned": 499,
            "moved": 497,
        }],
        "destination_count": 1,
    }
    _serve_jobs_page(live_server, page, job, history=True)

    move_route = page.locator(".job-move-route")
    expect(move_route.locator(".job-move-route-note")).to_contain_text(
        "497 of 499 photos landed in this single folder"
    )


def test_move_folder_job_reports_partial_fanout_after_completion(
    live_server, page,
):
    """Completed fan-out: header shows moved of planned, per-folder rows
    say how many actually moved when it differs from the plan."""
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "date_destinations": [
            {
                "path": "/Volumes/Photos/Archive/2026-09-12",
                "relative_path": "2026-09-12",
                "photo_count": 300,
            },
            {
                "path": "/Volumes/Photos/Archive/2026-09-13",
                "relative_path": "2026-09-13",
                "photo_count": 199,
            },
        ],
        "date_destination_count": 2,
        "date_photo_count": 499,
    })
    job["status"] = "completed"
    job["finished_at"] = "2026-08-16T21:39:12"
    job["result"] = {
        "moved": 495,
        "errors": ["skipped 4 photos"],
        "destinations": [
            {
                "path": "/Volumes/Photos/Archive/2026-09-12",
                "planned": 300,
                "moved": 300,
            },
            {
                "path": "/Volumes/Photos/Archive/2026-09-13",
                "planned": 199,
                "moved": 195,
            },
        ],
        "destination_count": 2,
    }
    _serve_jobs_page(live_server, page, job, history=True)

    move_route = page.locator(".job-move-route")
    expect(move_route.locator(".job-move-route-note")).to_contain_text(
        "495 of 499 photos landed in 2 capture-date folders"
    )
    expect(move_route.locator(".job-move-route-dates li")).to_have_text([
        "2026-09-12 · 300 photos",
        "2026-09-13 · 195 of 199 photos moved",
    ])


def test_move_folder_job_prefers_the_result_over_the_stale_plan(
    live_server, page,
):
    """A re-plan between enqueue and run must not leave history lying.

    The worker re-plans when it starts, so a capture-time edit landing in
    between can send every photo somewhere the enqueue-time snapshot never
    named. The finished route is drawn from ``result.destinations``, so "To"
    names the folder that actually received the photos — and the plan's own
    folder count is stated as a plain fact rather than dropped.
    """
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "date_destinations": [
            {
                "path": "/Volumes/Photos/Archive/2026-09-12",
                "relative_path": "2026-09-12",
                "photo_count": 300,
            },
            {
                "path": "/Volumes/Photos/Archive/2026-09-13",
                "relative_path": "2026-09-13",
                "photo_count": 199,
            },
        ],
        "date_destination_count": 2,
        "date_photo_count": 499,
    })
    job["status"] = "completed"
    job["finished_at"] = "2026-08-16T21:39:12"
    job["result"] = {
        "moved": 499,
        "errors": [],
        # The worker put everything in one corrected date folder.
        "destinations": [{
            "path": "/Volumes/Photos/Archive/2026-09-11",
            "planned": 499,
            "moved": 499,
        }],
        "destination_count": 1,
    }
    _serve_jobs_page(live_server, page, job, history=True)

    move_route = page.locator(".job-move-route")
    expect(move_route.locator(".job-move-route-path")).to_have_text(
        ["/Volumes/Camera/Paris", "/Volumes/Photos/Archive/2026-09-11"]
    )
    note = move_route.locator(".job-move-route-note")
    expect(note).to_contain_text("All 499 photos landed in this single folder")
    # One folder here is the run's outcome, not proof the template collapses
    # to one path, so the note must not explain it that way.
    expect(note).to_contain_text("the plan at start had 2 folders")
    expect(note).not_to_contain_text("resolves to one path")


def test_move_folder_job_names_every_folder_the_move_actually_used(
    live_server, page,
):
    """A finished fan-out lists the result's folders, not the plan's."""
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "resolved_destination": "/Volumes/Photos/Archive/2026-09-12",
        "date_destinations": [{
            "path": "/Volumes/Photos/Archive/2026-09-12",
            "relative_path": "2026-09-12",
            "photo_count": 499,
        }],
        "date_destination_count": 1,
        "date_photo_count": 499,
    })
    job["status"] = "completed"
    job["finished_at"] = "2026-08-16T21:39:12"
    job["result"] = {
        "moved": 499,
        "errors": [],
        "destinations": [
            {
                "path": "/Volumes/Photos/Archive/2026-09-12",
                "planned": 300,
                "moved": 300,
            },
            {
                "path": "/Volumes/Photos/Archive/2026-09-13",
                "planned": 199,
                "moved": 199,
            },
        ],
        "destination_count": 2,
    }
    _serve_jobs_page(live_server, page, job, history=True)

    move_route = page.locator(".job-move-route")
    # Two landing folders means there is no single "To" path; the selected
    # root is the honest answer even though the plan named one folder.
    expect(move_route.locator(".job-move-route-path")).to_have_text(
        ["/Volumes/Camera/Paris", "/Volumes/Photos/Archive"]
    )
    expect(move_route.locator(".job-move-route-note")).to_contain_text(
        "All 499 photos landed in 2 capture-date folders"
    )
    expect(move_route.locator(".job-move-route-dates li")).to_have_text([
        "2026-09-12 · 300 photos",
        "2026-09-13 · 199 photos",
        "Planned at start: 1 folder",
    ])


def test_move_folder_job_does_not_count_a_folder_that_got_nothing(
    live_server, page,
):
    """A group whose photos were all skipped is not a landing folder.

    ``move_folder_by_date`` still reports that destination with ``moved: 0``
    (a missing source or a same-name file at the destination skips the photo
    rather than failing the job), so the header counts only the folders that
    received photos while the list still shows the empty one for what it is.
    """
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "date_destinations": [
            {
                "path": "/Volumes/Photos/Archive/2026-09-12",
                "relative_path": "2026-09-12",
                "photo_count": 300,
            },
            {
                "path": "/Volumes/Photos/Archive/2026-09-13",
                "relative_path": "2026-09-13",
                "photo_count": 199,
            },
        ],
        "date_destination_count": 2,
        "date_photo_count": 499,
    })
    job["status"] = "completed"
    job["finished_at"] = "2026-08-16T21:39:12"
    job["result"] = {
        "moved": 300,
        "errors": ["199 photos already exist at the destination"],
        "destinations": [
            {
                "path": "/Volumes/Photos/Archive/2026-09-12",
                "planned": 300,
                "moved": 300,
            },
            {
                "path": "/Volumes/Photos/Archive/2026-09-13",
                "planned": 199,
                "moved": 0,
            },
        ],
        "destination_count": 2,
    }
    _serve_jobs_page(live_server, page, job, history=True)

    move_route = page.locator(".job-move-route")
    expect(move_route.locator(".job-move-route-note")).to_contain_text(
        "300 of 499 photos landed in 1 capture-date folder"
    )
    expect(move_route.locator(".job-move-route-dates li")).to_have_text([
        "2026-09-12 · 300 photos",
        "2026-09-13 · 0 of 199 photos moved",
    ])


def test_move_folder_job_counts_against_the_plan_the_worker_used(
    live_server, page,
):
    """A photo scanned in after enqueue must not produce "500 of 499".

    The worker re-plans, so its plan can contain photos the enqueue-time
    snapshot never saw. ``moved`` is counted against that plan, so the
    denominator has to come from the result's ``planned`` counts too.
    """
    job = _move_folder_job(live_server, {
        "folder_template": "%Y-%m-%d",
        "resolved_destination": "/Volumes/Photos/Archive/2026-09-12",
        "date_destinations": [{
            "path": "/Volumes/Photos/Archive/2026-09-12",
            "relative_path": "2026-09-12",
            "photo_count": 499,
        }],
        "date_destination_count": 1,
        "date_photo_count": 499,
    })
    job["status"] = "completed"
    job["finished_at"] = "2026-08-16T21:39:12"
    job["result"] = {
        "moved": 500,
        "errors": [],
        "destinations": [{
            "path": "/Volumes/Photos/Archive/2026-09-12",
            "planned": 500,
            "moved": 500,
        }],
        "destination_count": 1,
    }
    _serve_jobs_page(live_server, page, job, history=True)

    note = page.locator(".job-move-route .job-move-route-note")
    expect(note).to_contain_text("All 500 photos landed in this single folder")
    expect(note).not_to_contain_text("of 499")


def test_status_bar_shows_stage_photos_overall_percent_and_errors(live_server, page):
    """The bottom status line reads a Process run in photos, a percent and errors.

    The run's overall current/total are stage weights (74 of 104), which mean
    nothing to a user, and the failures used to show only on the Jobs page."""
    from datetime import datetime, timedelta

    started_at = (datetime.now() - timedelta(minutes=10)).isoformat()
    job = {
        "id": "pipeline-status-bar",
        "type": "pipeline", "status": "running", "started_at": started_at,
        "workspace_id": live_server["db"].catalog_key,
        "config": {}, "errors": [],
        "progress": {
            "phase": "Extracting features (SAM2 + DINOv2)", "stage_id": "extract_masks",
            "current": 74, "total": 104, "rate": 87.2, "rate_unit": "per_minute",
        },
        "steps": [
            {"id": "scan", "label": "Check metadata", "status": "completed",
             "progress": {"current": 1965, "total": 1965}, "error_count": 0},
            {"id": "extract_masks", "label": "Extract features", "status": "running",
             "started_at": started_at,
             "progress": {"current": 641, "total": 1965}, "error_count": 193},
        ],
    }
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": [job], "history": []}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[]))
    page.goto(f"{live_server['url']}/jobs")

    summary = page.locator("#jobSummary")
    expect(summary).to_have_text(
        "Process photos — Extracting features (SAM2 + DINOv2) · This phase: 641/1,965 (33%)"
        " · Overall: 71% · 193 errors · 87 files/min"
    )
    expect(summary.locator(".job-summary-errors")).to_have_text("193 errors")
    expect(page.locator("body")).not_to_contain_text("weighted points")

    page.locator("#bpArrow").click()
    row = page.locator("#bpJobsList .bp-compact-job")
    expect(row).to_contain_text("This phase: 641/1,965 (33%) · Overall: 71%")
    expect(row.locator(".bp-job-errors")).to_have_text("193 errors")


def test_label_preparation_shows_progress_and_one_estimate(live_server, page):
    from datetime import datetime, timedelta

    started_at = (datetime.now() - timedelta(minutes=10)).isoformat()
    job = {
        "id": "pipeline-label-preparation",
        "type": "pipeline", "status": "running", "started_at": started_at,
        "workspace_id": live_server["db"].catalog_key,
        "config": {"collection_name": "One photo"}, "errors": [],
        "progress": {
            "phase": "Preparing species labels for BioCLIP-2.5",
            "current": 16, "total": 104,
            "phase_current": 100, "phase_total": 1419, "phase_label": "Species labels",
        },
        "steps": [{
            "id": "model_loader", "label": "Load models", "status": "running",
            "started_at": started_at,
            "progress": {"current": 100, "total": 1419, "unit": "labels"},
            "current_file": "100 / 1,419 labels ready · about 127 min remaining",
        }],
    }
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": [job], "history": []}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[]))
    page.goto(f"{live_server['url']}/jobs")
    step = page.locator('[data-step-id="model_loader"]')
    expect(step).to_be_visible()
    expect(step.locator('.tree-step-current-file')).to_have_text(job["steps"][0]["current_file"])
    expect(step.locator('.tree-step-progress-text').first).to_have_text('This phase: 100 / 1,419')
    # The run's overall 16 / 104 are stage weights, not photos or labels.
    expect(page.locator('.job-detail-meta')).to_contain_text('Overall: 15%')
    expect(page.locator('.job-detail-meta')).not_to_contain_text('16 / 104')
    expect(page.locator('.job-detail-meta')).to_contain_text('This phase (Species labels): 7%')
    # The browser must not invent a second estimate from total elapsed time,
    # which includes cached labels and time spent paused.
    expect(step.locator('.tree-step-throughput')).to_have_count(0)


def test_routine_maintenance_history_toggle(live_server, page):
    db = live_server["db"]
    db.conn.executemany(
        "INSERT INTO job_history (id, type, status, origin, started_at, result) "
        "VALUES (?, 'retained-cache-maintenance', 'completed', 'system', '2026-08-18', ?)",
        [("routine-check", '{"noop":true}'), ("cache-changed", '{"noop":false}')],
    )
    db.conn.commit()
    page.goto(f"{live_server['url']}/jobs")
    page.locator("#filterOrigin").select_option("system")
    routine = page.locator('[data-job-id="routine-check"]')
    changed = page.locator('[data-job-id="cache-changed"]')
    toggle = page.get_by_label("Include routine maintenance in history")
    expect(changed).to_be_visible()
    expect(routine).to_have_count(0)
    toggle.check()
    expect(routine).to_be_visible()
    toggle.uncheck()
    expect(routine).to_have_count(0)
    expect(changed).to_be_visible()


def test_jobs_retry_when_only_video_failed(live_server, page):
    job = _move_folder_job(live_server, {})
    job.update(type="import", status="failed", progress={},
               config={"sources": ["/card"], "destination": "/archive", "include_videos": True},
               result={"ok": False, "failed": 0, "videos": {"errors": ["Drive offline"]}})
    page.route("**/api/import/*/recovery-options", lambda route: route.fulfill(json={"retryable": True}))
    page.route("**/api/jobs/import-photos", lambda route: route.fulfill(status=400, json={"error": "Offline"}))
    _serve_jobs_page(live_server, page, job, history=True)
    with page.expect_request("**/api/jobs/import-photos") as request:
        page.get_by_role("button", name="Retry 1 failed file", exact=True).click()
    assert request.value.post_data_json["include_videos"] is True


def test_job_type_and_history_outcomes(live_server, page):
    root = dict(_move_folder_job(live_server, {}), id="move", origin="user")
    queued = dict(root, id="queued", type="pipeline", status="queued")
    history = [
        dict(root, id="partial", status="completed", coverage_incomplete=True),
        dict(root, id="completed", status="completed"),
        dict(root, id="cancelled", status="cancelled"),
        dict(root, id="interrupted", status="failed", result={"interrupted": True}),
        dict(root, id="failed", status="failed"),
    ]
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": [root, queued]}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=history))
    page.goto(f"{live_server['url']}/jobs")
    expect(page.locator("#runningBadge")).to_have_text("2")
    page.select_option("#filterType", "move-folder")
    expect(page.locator("#runningBadge")).to_have_text("1")
    expect(page.locator("#jobDetailPane .job-card")).to_have_count(1)
    for job in history:
        page.select_option("#filterStatus", job["id"])
        expect(page.locator('[data-job-source="history"]')).to_have_attribute("data-job-id", job["id"])
        expect(page.locator('[data-job-source="active"]')).to_have_attribute("data-job-id", "move")
    page.locator('[data-job-id="failed"]').click()
    page.select_option("#filterStatus", "partial")
    expect(page.locator("#jobsExcluded")).to_be_visible()
    page.locator("[data-reveal-job]").click()
    expect(page.locator('.selected[data-job-id="failed"]')).to_be_visible()


def test_queue_shows_plans_and_waiting_processes_without_giving_plans_controls(live_server, page):
    base = dict(_move_folder_job(live_server, {}), type="pipeline", status="queued")
    active = [dict(base, id="later", queue_position=2, can_run_next=True),
              dict(base, id="next", queue_position=1, origin="system")]
    plans = [{"type": "publish-site", "title": "Website <export>", "after": "After processing",
              "source": "Photo workflow"}]
    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": active, "planned": plans}))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=[]))
    page.goto(f"{live_server['url']}/jobs")
    queue = page.locator("#queueList")
    expect(queue).to_contain_text("1 hidden by filters")
    queue.get_by_role("button", name="Show all").click()
    expect(page.locator("#queueHeader")).to_have_text("Queue (3)")
    expect(queue.locator("[data-job-id]").first).to_have_attribute("data-job-id", "next")
    expect(page.locator("#activeList [data-job-id]")).to_have_count(0)
    expect(queue.locator(".job-plan")).to_contain_text("Website <export>")
    queue.locator(".job-plan").click()
    detail = page.locator("#jobDetailPane")
    expect(detail.locator(".queue-plans")).to_contain_text("Photo workflow")
    expect(detail.locator(".queue-plans button")).to_have_count(0)
    expect(detail.locator("[data-run-next]")).to_have_attribute("data-run-next", "later")
    page.select_option("#filterType", "publish-site")
    expect(queue.locator("[data-job-id]")).to_have_count(0)
    expect(detail.locator(".job-card")).to_have_count(0)
    expect(detail).to_contain_text("After processing")
    plans.clear()
    active[:] = [dict(base, id="export", type="publish-site", status="running")]
    page.evaluate("pageModules.polling.fetchJobs()")
    expect(queue).to_contain_text("Nothing queued.")
    expect(detail).to_contain_text("Nothing queued.")
    expect(page.locator("#activeList [data-job-id]")).to_have_attribute("data-job-id", "export")


def test_recent_jobs_link_limits_active_and_history_by_workspace_time_and_type(live_server, page):
    job = dict(_move_folder_job(live_server, {}), type="card-cleanup-delete",
               started_at=page.evaluate("new Date().toISOString()"))
    active = [dict(job, id="right"), dict(job, id="other-workspace", workspace_id=999),
              dict(job, id="other", type="card-cleanup-scan")]
    finished = dict(job, status="completed")
    history = [dict(finished, id="new"), dict(finished, id="old", started_at="2010-01-01T00:00:00")]
    page.route("**/api/jobs", lambda route: route.fulfill(json={
        "active": active, "active_workspace_id": job["workspace_id"],
    }))
    page.route("**/api/jobs/history?*", lambda route: route.fulfill(json=history))
    since = page.evaluate("Date.now() - 60000")
    page.goto(f"{live_server['url']}/jobs?type=card-cleanup-delete&since={since}")
    expect(page.locator("#runningBadge")).to_have_text("1")
    expect(page.locator('[data-job-source="active"]')).to_have_attribute("data-job-id", "right")
    expect(page.locator('[data-job-source="history"]')).to_have_attribute("data-job-id", "new")
    page.click("#jobsSince")
    expect(page.locator("#runningBadge")).to_have_text("2")
    expect(page.locator('[data-job-source="history"]')).to_have_count(2)


def test_split_import_lost_response_links_to_continuation_outside_window(live_server, page):
    stopped = dict(_move_folder_job(live_server, {}), id="split", type="import-parts", status="failed",
                   result={"photos_remaining": 2})
    later = dict(stopped, id="later", parent_job_id="split", result={"photos_remaining": 0})

    def history(route):
        route.fulfill(json=[later] if "include_job_id=later" in route.request.url else [stopped])

    def continued(route):
        stopped["continuation_job_id"] = later["id"]
        route.abort("failed")

    page.route("**/api/jobs", lambda route: route.fulfill(json={"active": []}))
    page.route("**/api/jobs/history?*", history)
    page.route("**/api/jobs/import-parts/split/continue", continued)
    page.goto(f"{live_server['url']}/jobs?job=split")
    pane = page.locator("#jobDetailPane")
    pane.locator('[data-continue-parts="split"]').click()
    pane.locator('[data-show-job="later"]').click()
    expect(page.locator('.job-list-item[data-job-id="later"]')).to_have_class(re.compile(r"\bselected\b"))
    expect(pane.locator("[data-continue-parts]")).to_have_count(0)
