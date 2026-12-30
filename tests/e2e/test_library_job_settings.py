"""Process and Export settings operate on an already chosen Library view."""

from PIL import Image
from playwright.sync_api import expect


def _capture_start(page, endpoint):
    requests = []

    def record(route):
        requests.append(route.request.post_data_json)
        route.fulfill(json={"job_id": 7})

    page.route("**/api/jobs/" + endpoint, record)
    return requests


def _open(live_server, page, action):
    page.set_default_timeout(6000)
    page.goto(f"{live_server['url']}/library?tool={action}")
    expect(page.locator(".lv-card")).to_have_count(5)
    pid = live_server["data"]["photos"][0]
    card = page.locator(f'.lv-card[data-photo="{pid}"] input')
    card.check()
    with page.expect_request("**/api/library/preview") as preview:
        page.get_by_role("button", name=f"Preview {action}…").click()
    assert preview.value.post_data_json["selection"] == [pid]
    expect(page.locator("#dialogBody")).to_contain_text("1 photo · 0 offline skipped")
    return card


def _save_export(page, name):
    page.locator("#exportPresetSaveBtn").click()
    page.locator("#exportPresetDialogName").fill(name)
    page.locator("#exportPresetDialogSubmitBtn").click()
    expect(page.locator("#exportPresetDialog")).to_be_hidden()
    expect(page.locator("#exportPreset")).to_have_value("saved:" + name)


def test_export_preset_and_metadata_are_reviewed_on_the_same_selection(live_server, page, tmp_path):
    db = live_server["db"]
    Image.new("RGB", (100, 80), "green").save(tmp_path / "hawk1.jpg")
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(tmp_path), live_server["data"]["folders"][0]))
    response = page.request.post(live_server["url"] + "/api/export/presets", data={
        "name": "Main", "settings": {"metadata_fields": ["species", "location"], "quality": 78},
    })
    assert response.ok, response.text()
    started = _capture_start(page, "export")
    selected = _open(live_server, page, "export")
    dialog = page.locator("#viewDialog")
    preset = dialog.locator("#exportPreset")
    expect(preset).to_have_value("saved:Main")
    page.set_viewport_size({"width": 390, "height": 760})
    assert dialog.evaluate("element => element.scrollWidth <= element.clientWidth")
    page.set_viewport_size({"width": 1100, "height": 820})
    expect(dialog.locator("#exportMetadataLocation")).to_be_checked()
    expect(dialog.locator("#exportQuality")).to_have_value("78")
    preset.select_option("web-jpg")
    expect(dialog.locator("#exportResize")).to_have_value("2048")
    expect(dialog.locator("#exportMetadataLocation")).to_be_checked()
    dialog.locator("#exportMetadataCamera").check()
    dialog.locator("#exportSubfolder").check()
    dialog.locator("#exportSubfolderName").fill("Share")
    dialog.locator("#exportDest").fill(str(tmp_path / "out"))
    dialog.locator("#exportTemplate").fill("{original}_")
    dialog.get_by_role("button", name="{date}").click()
    expect(preset).to_have_value("custom")
    _save_export(page, "Field notes")
    preset.select_option("saved:Main")
    expect(dialog.locator("#exportMetadataCamera")).not_to_be_checked()
    preset.select_option("saved:Field notes")
    with page.expect_request("**/api/jobs/export/preflight") as check:
        dialog.get_by_role("button", name="Check export").click()
    body = check.value.post_data_json
    assert body["metadata_fields"] == ["species", "location", "camera"]
    assert body["preset_name"] == "Field notes"
    assert body["max_size"] == 2048 and body["quality"] == 85
    assert body["subfolder_name"] == "Share" and body["export_to_subfolder"]
    assert body["naming_template"] == "{original}_{date}"
    assert body["library_manifest"] and "photo_ids" not in body
    expect(dialog).to_contain_text("1 file")
    expect(dialog).to_contain_text("with GPS available")
    expect(dialog).to_contain_text("hawk1_2024-03-10.jpg")
    assert not started
    dialog.get_by_role("button", name="Back to settings").click()
    dialog.locator("#exportMetadataLocation").uncheck()
    dialog.locator("#exportResize").select_option("custom")
    dialog.locator("#exportResizeCustom").fill("24")
    dialog.get_by_role("button", name="Check export").click()
    expect(dialog).to_contain_text("whole number")
    dialog.locator("#exportResizeCustom").fill("1700")
    with page.expect_request("**/api/jobs/export/preflight") as updated:
        dialog.get_by_role("button", name="Check export").click()
    second = updated.value.post_data_json
    assert second["library_manifest"] == body["library_manifest"]
    assert second["metadata_fields"] == ["species", "camera"]
    assert second["max_size"] == 1700 and second["preset_name"] is None
    expect(dialog).not_to_contain_text("with GPS available")
    expect(dialog).not_to_contain_text("Location is unchecked")
    dialog.get_by_role("button", name="Start export").click()
    expect(dialog).to_contain_text("Job submitted")
    assert started == [second]
    dialog.locator("#closeViewDialog").click()
    expect(selected).to_be_checked()


def test_process_stages_models_and_defaults_stay_bound_to_the_plan(live_server, page):
    started = _capture_start(page, "pipeline")
    selected = _open(live_server, page, "process")
    dialog = page.locator("#viewDialog")
    picker = dialog.locator("#strategySelect")
    picker.select_option(label="Identify birds")
    dialog.locator("#btnProcessSaveNew").click()
    expect(dialog.locator("#processEditorName")).to_be_focused()
    page.keyboard.press("Shift+Tab")
    expect(dialog.locator("#processEditorSubmitBtn")).to_be_focused()
    page.keyboard.press("Escape")
    expect(dialog.locator("#processEditorModal")).to_be_hidden()
    expect(picker).to_be_visible()
    expect(dialog.locator("#enableSpeciesReview")).to_be_checked()
    expect(dialog.locator("#enableMisses")).to_be_disabled()
    dialog.locator("#enableGroup").check()
    expect(dialog.locator("#enableSpeciesReview")).to_be_hidden()
    dialog.locator("#enableMisses").check()
    dialog.locator("#enableExtract").check()
    dialog.locator("#enableEyeKeypoints").check()
    dialog.locator("#enableClassify").uncheck()
    expect(dialog.locator("#enableExtract")).to_be_disabled()
    expect(dialog.locator("#enableEyeKeypoints")).not_to_be_checked()
    expect(dialog.locator("#enableMisses")).not_to_be_checked()
    dialog.locator("#enableClassify").check()
    dialog.locator("#enableExtract").check()
    dialog.locator("#enableEyeKeypoints").check()
    dialog.locator("#enableMisses").check()
    dialog.locator("#modelPicker input").first.check()
    dialog.get_by_text("More options for this run").click()
    dialog.locator("#chkReclassify").check()
    dialog.locator("#chkDownloadTaxonomy").uncheck()
    dialog.get_by_text("Extraction defaults for this catalog").click()
    sam = dialog.locator("#cfgSam2")
    variant = "sam2-tiny" if sam.input_value() != "sam2-tiny" else "sam2-small"
    sam.select_option(variant)
    dialog.get_by_role("button", name="Review plan").click()
    expect(dialog).to_contain_text("Save or revert")
    dialog.get_by_role("button", name="Save extraction defaults").click()
    expect(dialog).to_contain_text("Saved for this catalog.")
    with page.expect_response("**/api/pipeline/plan") as plan:
        dialog.get_by_role("button", name="Review plan").click()
    body = plan.value.request.post_data_json
    description = plan.value.json()["run"]
    assert body.pop("describe_run") is True
    assert body["library_manifest"] and "photo_ids" not in body and "process_id" not in body
    assert body["eye_detect_override"] and body["miss_enabled"]
    assert body["review_mode"] is None
    assert body["model_ids"] and body["reclassify"] and not body["download_taxonomy"]
    assert description["settings"]["sam2_variant"] == variant
    assert description["photo_count"] == 1
    assert not started
    # Two clicks in one turn still post only the reviewed request once.
    submit = dialog.get_by_role("button", name="Start process")
    expect(submit).to_be_enabled()
    submit.evaluate("button => { button.click(); button.click(); }")
    expect(dialog).to_contain_text("Job submitted")
    assert started == [{**body, "expected_run": description}]
    dialog.locator("#closeViewDialog").click()
    expect(selected).to_be_checked()


def test_a_saved_preset_never_refreshes_changed_photo_targets(live_server, page):
    _open(live_server, page, "export")
    _save_export(page, "Share")
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET file_size = 2000 WHERE id=?", (live_server["data"]["photos"][0],))
    page.get_by_role("button", name="Check export").click()
    expect(page.locator("#dialogError")).to_contain_text("Photos changed")
    expect(page.get_by_role("button", name="Start export")).to_have_count(0)


def test_a_blocked_process_plan_can_be_edited_but_never_started(live_server, page):
    _open(live_server, page, "process")
    page.route("**/api/pipeline/plan", lambda route: route.fulfill(json={
        "stages": {"Classify": {"state": "blocked", "detail": {"label_read_error": "Cannot read species list"}}},
        "run": {"photo_count": 1},
    }))
    page.locator("#strategySelect").select_option(label="Identify birds")
    page.get_by_role("button", name="Review plan").click()
    expect(page.locator("#dialogBody")).to_contain_text("Cannot read species list")
    expect(page.get_by_role("button", name="Start process")).to_be_disabled()
    page.get_by_role("button", name="Back to settings").click()
    expect(page.locator("#strategySelect option:checked")).to_have_text("Identify birds")


def test_changed_extraction_defaults_require_a_new_review(live_server, page):
    _open(live_server, page, "process")
    page.locator("#strategySelect").select_option(label="Identify birds")
    page.locator("#enableExtract").check()
    page.get_by_text("Extraction defaults for this catalog").click()
    sam = page.locator("#cfgSam2")
    original = sam.input_value()
    sam.select_option("sam2-tiny" if original != "sam2-tiny" else "sam2-small")
    page.get_by_role("button", name="Save extraction defaults").click()
    expect(page.locator("#extractionStatus")).to_contain_text("Saved for this catalog.")
    # Another settings editor changed the saved default before we reviewed it.
    assert page.request.post(live_server["url"] + "/api/pipeline/config", data={"sam2_variant": original}).ok
    page.get_by_role("button", name="Review plan").click()
    expect(page.locator("#dialogError")).to_contain_text("Other settings changed")
    expect(page.get_by_role("button", name="Start process")).to_have_count(0)


def test_history_starts_at_review_with_the_previous_settings(live_server, page, tmp_path):
    page.set_default_timeout(6000)
    pid = live_server["data"]["photos"][0]
    path = str(tmp_path / "example.jpg")
    row = {
        "id": "example", "path": path, "original_path": path, "width": 120, "height": 80,
        "version": None, "preset": None, "exported_at": "2026-03-10T10:45:00Z",
        "edit_status": "current", "file_status": "present",
        "settings": {"destination": str(tmp_path), "export_to_subfolder": False, "subfolder_name": "exported",
                     "format": "jpg", "quality": 78, "max_size": None, "naming_template": "{date}/{original}",
                     "metadata_fields": ["location"], "reveal_after_export": False},
    }
    page.route(f"**/api/photos/{pid}/exports", lambda route: route.fulfill(json={"exports": [row]}))
    page.route("**/api/jobs/export/preflight", lambda route: route.fulfill(json={
        "metadata": {"description": "Location"}, "rename_count": 0,
        "location_summary": {"photo_count": 1, "gps_count": 1, "place_count": 1},
    }))
    page.goto(live_server["url"] + "/library")
    page.locator(f'.lv-card[data-photo="{pid}"] img').dblclick()
    page.locator(".export-history summary").click()
    with page.expect_request("**/api/jobs/export/preflight") as check:
        page.get_by_role("button", name="Re-export…").click()
    expect(page.locator("#dialogBody")).to_contain_text("Quality 78")
    expect(page.get_by_role("button", name="Start export")).to_be_enabled()
    assert check.value.post_data_json["metadata_fields"] == ["location"]
    page.get_by_role("button", name="Back to settings").click()
    expect(page.locator("#exportTemplate")).to_have_value("{date}/{original}")
    expect(page.locator("#exportMetadataLocation")).to_be_checked()


def _export_checked(page):
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name="Export…", exact=True).click()


def test_custom_export_restores_applied_fields_and_time_without_date(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    cards.first.locator("input").check()
    _export_checked(page)
    destination = page.locator("#viewDialog #exportDest")
    expect(destination).to_have_value("")
    expect(destination).to_have_attribute("placeholder", "Same folder as each original")
    expect(page.locator("#exportSubfolder")).not_to_be_checked()
    page.locator("#browseExportDestination").click()
    expect(page.locator("#folderBrowser")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator("#folderBrowser")).to_be_hidden()
    expect(destination).to_be_visible()
    page.locator("#closeViewDialog").click()
    assert page.request.post(live_server["url"] + "/api/export/presets", data={
        "name": "Print", "settings": {"quality": 76, "metadata_fields": ["location", "capture_date"]},
    }).ok
    _export_checked(page)
    preset = page.locator("#viewDialog #exportPreset")
    preset.select_option("saved:Print")
    date = page.locator("#exportMetadataCaptureDate")
    time = page.locator("#exportMetadataCaptureTime")
    expect(date).to_be_checked()
    date.uncheck()
    time.check()
    page.locator("#exportSubfolder").check()
    expect(preset).to_have_value("custom")
    for reload in (False, True):
        page.locator("#closeViewDialog").click()
        if reload:
            page.reload()
            expect(cards).to_have_count(5)
            cards.first.locator("input").check()
        _export_checked(page)
        expect(preset).to_have_value("custom")
        expect(page.locator("#exportQuality")).to_have_value("76")
        expect(page.locator("#exportMetadataLocation")).to_be_checked()
        expect(page.locator("#exportSubfolder")).to_be_checked()
        expect(time).to_be_checked()
        expect(date).not_to_be_checked()


def test_export_waits_for_presets_after_failure_and_reopen(live_server, page, tmp_path):
    chosen = str(tmp_path / "chosen")  # Presets need an absolute path on every platform.
    assert page.request.post(live_server["url"] + "/api/export/presets", data={
        "name": "Main", "settings": {"destination": chosen, "quality": 71},
    }).ok
    page.goto(live_server["url"] + "/library")
    page.locator(".lv-card").first.locator("input").check()
    page.route("**/api/export/presets", lambda r: r.fulfill(status=503, json={"error": "Busy"}), times=1)
    _export_checked(page)
    expect(page.locator("#dialogError")).to_contain_text("Could not load export presets")
    expect(page.locator("#exportSubmitBtn")).to_be_disabled()
    page.locator("#closeViewDialog").click()
    _export_checked(page)
    expect(page.locator("#viewDialog #exportSubmitBtn")).to_be_enabled()
    expect(page.locator("#exportPreset")).to_have_value("saved:Main")
    expect(page.locator("#exportDest")).to_have_value(chosen)
    expect(page.locator("#exportQuality")).to_have_value("71")


def test_export_ignores_preview_from_closed_dialog(live_server, page):
    from e2e.library_requests import hold, settle

    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    cards.first.locator("input").check()
    with hold(page, "**/api/library/preview") as old:
        _export_checked(page)
    response = old[0].fetch()
    page.locator("#closeViewDialog").click()
    cards.last.locator("input").check()
    _export_checked(page)
    dialog = page.locator("#viewDialog")
    expect(dialog).to_contain_text("2 photos")
    dialog.locator("#exportDest").fill("/new")
    old[0].fulfill(response=response)
    settle(page)
    expect(dialog).to_contain_text("2 photos")
    expect(dialog.locator("#exportDest")).to_have_value("/new")
