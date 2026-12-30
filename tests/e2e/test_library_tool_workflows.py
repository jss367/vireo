"""Exercise the everyday routes as well as the specialist screens behind them."""

from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest


def _open(live_server, page, tool="browse"):
    page.set_default_timeout(10000)
    page.goto(live_server["url"] + "/library?tool=" + tool)
    expect(page.locator("#viewResults")).to_have_attribute("aria-busy", "false")


def _check(page, name):
    page.locator(".lv-card", has_text=name).locator("input[type=checkbox]").first.check()


def test_life_list_search_opens_confirmed_preset(live_server, page):
    _open(live_server, page)
    page.locator("#navOverflowBtn").click()
    page.locator("#navPageSearch").fill("life list")
    expect(page.locator("#navPageResults button").first).to_have_text("Life List")
    page.locator("#navPageSearch").press("Enter")
    expect(page.locator("#speciesPreset")).to_have_value("life")
    expect(page.locator(".species-bar h1")).to_have_text("Life List")
    expect(page.locator("#confirmationFilter")).to_have_value("life")
    page.locator("#speciesChecklist").click()
    expect(page.locator(".lv-checklist")).to_be_visible()
    expect(page.locator("#sizeLabel")).to_be_hidden()


def test_restore_selected_commands_and_predictions(live_server, page):
    _open(live_server, page)
    _check(page, "hawk1.jpg")
    _check(page, "hawk2.jpg")
    strip = page.locator("#selectionStrip")
    expect(strip).to_contain_text("2 selected")
    expect(strip.get_by_role("button", name="Compare")).to_be_visible()
    expect(page.locator("#inspectorBody")).to_contain_text("Accept on all 2")
    strip.get_by_role("button", name="Export").click()
    expect(page.locator("#dialogBody")).to_contain_text("2 photos")
    expect(strip).to_be_hidden()
    page.locator("#closeViewDialog").click()
    expect(strip).to_be_visible()
    page.locator("#clearSelection").click()
    expect(strip).to_be_hidden()


def test_direct_inspect_is_a_remembered_choice(live_server, page):
    _open(live_server, page)
    page.locator("#libraryMaintenance summary").click()
    page.locator("#inspectOnOpen").check()
    page.reload()
    page.locator(".lv-card").first.locator("img").dblclick()
    expect(page.locator("#lightboxOverlay")).to_be_visible()
    expect(page.locator("#viewDialog")).to_be_hidden()


def test_process_settings_retry_without_leaving_the_workspace(live_server, page):
    page.route("**/api/processes", lambda route: route.fulfill(status=503, json={"error": "Busy"}), times=1)
    _open(live_server, page, "process")
    plan = page.locator("#processWorkspace")
    preview = plan.get_by_role("button", name="Preview process")
    expect(plan.get_by_role("alert")).to_contain_text("Could not load process settings")
    expect(preview).to_be_disabled()
    plan.get_by_role("button", name="Retry").click()
    expect(preview).to_be_enabled()
    expect(plan.get_by_role("alert")).to_have_count(0)
    plan.get_by_role("button", name="Review plan").click()
    expect(page.get_by_role("button", name="Start process")).to_be_visible()


def test_process_stages_on_entry_follow_the_checked_photo(live_server, page):
    _open(live_server, page, "process")
    plan = page.locator("#processWorkspace")
    expect(plan.locator("#strategySelect")).to_be_enabled()
    expect(plan.locator("#enableClassify")).to_be_visible()
    plan.locator("#enableGroup").check()
    _check(page, "hawk1.jpg")
    expect(plan).to_contain_text("1 photo selected of 5")
    expect(plan.locator(".lv-target-samples img")).to_have_count(1)
    plan.get_by_role("button", name="Review plan").click()
    expect(page.locator("#dialogBody")).to_contain_text("1 photo · 0 offline skipped")
    expect(page.get_by_role("button", name="Start process")).to_be_visible()
    page.locator("#closeViewDialog").click()
    expect(plan.locator("#enableGroup")).to_be_checked()


def test_location_and_output_preview_update_while_editing(live_server, page, tmp_path):
    db = live_server["db"]
    Image.new("RGB", (80, 50), "white").save(tmp_path / "hawk1.jpg")
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(tmp_path), live_server["data"]["folders"][0]))
        db.conn.execute("UPDATE photos SET latitude=1,longitude=2 WHERE filename='hawk1.jpg'")
    page.clock.install()
    checks = []
    page.on("request", lambda request: checks.append(request.post_data_json)
            if request.url.endswith("/jobs/export/preflight") else None)
    _open(live_server, page)
    _check(page, "hawk1.jpg")
    page.locator("#selectionStrip").get_by_role("button", name="Export").click()
    summary = page.locator(".lv-output-preview")
    page.locator("#exportMetadataLocation").uncheck()
    expect(summary).to_contain_text("1 with GPS")
    expect(summary).to_contain_text("Location omitted")
    expect(summary).to_contain_text("1 name change")
    page.locator("#exportMetadataLocation").check()
    page.locator("#exportTemplate").fill("{original}_edited")
    expect(summary).to_contain_text("Location included")
    expect(summary).to_contain_text("hawk1_edited.jpg")
    expect(summary).to_contain_text("0 name changes")
    assert checks and all(item.get("preview_only") for item in checks)
    checks.clear()
    # Review immediately, before the pending live preview timer can fire.
    page.evaluate("""() => {
        const field = document.getElementById('exportTemplate');
        field.value = '{original}_final';
        field.dispatchEvent(new Event('input', {bubbles: true}));
        document.getElementById('exportSubmitBtn').click();
    }""")
    expect(page.locator(".lv-job-review")).to_contain_text("hawk1_final.jpg")
    page.clock.fast_forward(1000)
    assert len(checks) == 1 and "preview_only" not in checks[0]
    page.get_by_role("button", name="Back to settings").click()
    expect(summary).to_contain_text("hawk1_final.jpg")
    assert not (tmp_path / "hawk1_edited.jpg").exists()


def test_dashboard_location_gap_and_month_open_matching_photos(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=3,longitude=5 WHERE filename LIKE 'hawk%'")
    _open(live_server, page, "dashboard")
    gap = page.locator(".lv-attention button", has_text="No coordinates")
    expect(gap).to_contain_text("2")
    gap.click()
    expect(page.locator(".lv-card")).to_have_count(2)
    page.go_back()
    page.locator(".lv-trend-bars button").first.click()
    expect(page.locator(".lv-card")).to_have_count(3)


def test_manage_keywords_mode_survives_navigation(live_server, page):
    _open(live_server, page, "keywords")
    page.get_by_role("button", name="Manage keywords", exact=True).click()
    expect(page.locator("#keywordManager")).to_be_visible()
    page.reload()
    expect(page.locator("#keywordManager")).to_be_visible()
    page.locator("#backToKeywords").click()
    expect(page.locator(".lv-keyword-modes")).to_be_visible()
    page.reload()
    expect(page.locator(".lv-keyword-modes")).to_be_visible()


def test_browse_density_and_narrow_window(live_server, page):
    db = live_server["db"]
    with db.transaction():
        for index in range(12):
            photo_ingest.add_photo(db, folder_id=live_server["data"]["folders"][0],
                                   filename=f"flight{index}.jpg", extension=".jpg",
                                   file_size=1, file_mtime=1, timestamp=f"2024-05-10T14:00:{index:02}")
    page.set_viewport_size({"width": 1360, "height": 850})
    _open(live_server, page)
    expect(page.locator(".lv-card")).to_have_count(17)
    visible = page.locator(".lv-thumbnail").evaluate_all("""nodes => nodes.filter(node => {
        const bounds = node.getBoundingClientRect();
        return bounds.top >= 0 && bounds.bottom <= innerHeight - 28;
    }).length""")
    assert visible >= 9
    page.set_viewport_size({"width": 480, "height": 850})
    expect(page.locator("#libraryInspector")).to_be_hidden()
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")


def test_review_queues_distinguish_the_analysis_source_from_browse(live_server, page):
    page.goto(live_server["url"] + "/pipeline/rapid-review")
    notice = page.locator(".empty-state", has_text="Run mask extraction")
    expect(notice).to_contain_text("Whole library · 5 photos")
    notice.get_by_role("link", name="Open Process").click()
    expect(page.locator("#processTarget")).to_contain_text("5 photos available")


def test_import_result_can_be_saved_as_a_view(live_server, page):
    db = live_server["db"]
    with db.transaction():
        batch = db.collections.add_import("Birding trip", live_server["data"]["photos"][:2])
    page.goto(live_server["url"] + "/import")
    page.evaluate("""async () => {
        const {renderResult} = await import('/static/import/results.js');
        renderResult({collection_error:'Database busy', imported:2, failed:0, folders:[]}, 'completed');
    }""")
    expect(page.locator("#importCollectionError")).to_contain_text("Database busy")
    expect(page.locator("#openImportBatch")).to_be_hidden()
    page.evaluate("""async id => {
        const {renderResult} = await import('/static/import/results.js');
        renderResult({collection_id:id, imported:2, failed:0, folders:[]}, 'completed');
    }""", batch)
    expect(page.locator("#importCollectionError")).to_be_hidden()
    page.locator("#openImportBatch").click()
    expect(page.locator(".lv-card")).to_have_count(2)
    page.locator("#saveView").click()
    page.get_by_label("View name").fill("Saturday trip")
    page.get_by_text("Save snapshot", exact=True).click()
    expect(page.locator("#savedViews")).to_contain_text("Saturday trip")
