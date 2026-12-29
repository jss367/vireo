import hashlib
import os
from pathlib import Path

import pytest
from playwright.sync_api import expect

from e2e.in_page_dialogs import answer_dialogs
from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """The Storage page's modules as ``pageModules.<file>`` and its state as
    ``storageState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "storage", "storageState")


def test_storage_drive_actions_match_the_processing_files_on_each_drive(live_server, page):
    page.goto(f"{live_server['url']}/storage")
    expect(page.locator("#storageGrid")).to_contain_text("Thumbnails")
    page.evaluate("""pageModules.drives.renderDrives([
        {name:'Cache', items:[{name:'Label Embeddings', path:'/cache/labels', size:123}]},
        {name:'Lists', items:[{name:'Species lists', path:'/data/lists', size:123}]}
    ])""")
    groups = page.locator("#driveUsage details")
    expect(groups.nth(0).locator("a")).to_have_attribute("href", "#matrixContent")
    expect(groups.nth(1).locator("a")).to_have_attribute("href", "/settings?category=identification#labelsContent")
    expect(page.locator("#driveUsage a[href='#masksCard']")).to_have_count(0)


def test_storage_marks_only_external_editor_files_for_separate_backup(live_server, page):
    root = Path(live_server["app"].config["THUMB_CACHE_DIR"]).parent
    for name in ("external-edits", "external-dng", "edit-masks"):
        folder = root / name
        folder.mkdir(exist_ok=True)
        (folder / "example").write_bytes(b"data")

    page.goto(f"{live_server['url']}/storage")
    catalog = page.locator("#driveUsage details").filter(has_text="Catalog & edits")
    catalog.locator("summary").click()
    expect(catalog.get_by_text("Editing masks", exact=False)).to_be_visible()
    marked = page.locator("#driveUsage code").filter(has_text="Separate backup required")
    expect(marked).to_have_count(2)
    expect(marked).to_contain_text(["External editor files", "External editor files"])
    expect(catalog.get_by_role("link", name="Back up the catalog")).to_be_visible()


def test_storage_shows_named_categories_and_escaped_file_paths(live_server, page):
    db_path = live_server["db"]._db_path
    # Literal angle brackets are invalid in Windows filenames. Encoded markup
    # still catches missing HTML escaping: its displayed path must stay exact.
    backup = Path(f"{db_path}.bak-&lt;img src=x onerror=alert(1)&gt;")
    backup.write_bytes(b"backup" * 1024)
    originals = Path(live_server["app"].config["THUMB_CACHE_DIR"]).parent / "originals"
    originals.mkdir(exist_ok=True)
    (originals / "1.display.jpg").write_bytes(b"render" * 1024)

    page.goto(f"{live_server['url']}/storage")
    expect(page.locator("#storageGrid")).to_contain_text("Catalog backups")
    expect(page.locator("#storageGrid")).to_contain_text("Full-resolution renders")
    expect(page.locator("#storageGrid")).not_to_contain_text("Other Vireo Data")
    details = page.locator("#storageBreakdown details").filter(has_text="Catalog backups")
    card = page.locator("#storageGrid .stat-card").filter(has_text="Catalog backups")
    card.get_by_role("button", name="Review before removing").click()
    expect(details.locator("summary")).to_be_focused()
    expect(details.locator("summary")).to_be_in_viewport()
    expect(details.locator("code").filter(has_text=backup.name)).to_be_visible()
    expect(details.locator(".storage-breakdown-row").filter(has_text=backup.name)).to_contain_text("6 KB")
    expect(details.locator("img")).to_have_count(0)


@pytest.mark.parametrize(("include_render", "notes"), [(False, "notes"), (True, "notes"), (True, "")])
def test_storage_review_opens_breakdown_for_unlisted_files(live_server, page, include_render, notes):
    originals = Path(live_server["app"].config["THUMB_CACHE_DIR"]).parent / "originals"
    originals.mkdir(exist_ok=True)
    (originals / "notes.txt").write_text(notes)
    if include_render:
        (originals / "1.display.jpg").write_bytes(b"render")

    page.goto(f"{live_server['url']}/storage")
    retained = page.locator("#retainedStorageItems details").filter(has_text="Full-resolution renders")
    expect(retained.locator("summary")).to_be_visible()
    card = page.locator("#storageGrid .stat-card").filter(has_text="Full-resolution renders")
    card.get_by_role("button", name="Review before removing").click()
    breakdown = page.locator("#storageBreakdown details").filter(has_text="Full-resolution renders")
    expect(breakdown.locator("summary")).to_be_focused()
    expect(breakdown.locator("code").filter(has_text=str(originals))).to_be_visible()


def test_storage_revisit_reuses_measurements_until_refresh(live_server, page):
    root = Path(live_server["app"].config["THUMB_CACHE_DIR"]).parent
    renders = root / "originals"
    renders.mkdir(exist_ok=True)
    (renders / "1.display.jpg").write_bytes(b"x" * 1024)
    url = live_server["url"]
    page.goto(f"{url}/storage")
    breakdown = page.locator("#storageBreakdown details").filter(has_text="Full-resolution renders")
    retained = page.locator("#retainedStorageItems details").filter(has_text="Full-resolution renders")
    expect(breakdown.locator("summary")).to_contain_text("1 KB")
    expect(retained.locator("summary")).to_contain_text("1 KB")

    page.goto(f"{url}/settings")
    (renders / "2.display.jpg").write_bytes(b"x" * 2048)
    page.goto(f"{url}/storage")
    expect(breakdown.locator("summary")).to_contain_text("1 KB")
    expect(retained.locator("summary")).to_contain_text("1 KB")

    page.locator("#refreshStorageBtn").click()
    expect(breakdown.locator("summary")).to_contain_text("3 KB")
    expect(retained.locator("summary")).to_contain_text("3 KB")


def test_existing_model_cache_cleanup_confirms_and_keeps_weights(live_server, page, tmp_path, monkeypatch):
    import models

    cache = tmp_path / "hub"
    blob = cache / "models--jss367--vireo-onnx-models/blobs" / hashlib.sha256(b"cached").hexdigest()
    blob.parent.mkdir(parents=True)
    blob.write_bytes(b"cached")
    link = cache / "models--jss367--vireo-onnx-models/snapshots/rev/bioclip-2/image_encoder.onnx"
    link.parent.mkdir(parents=True)
    try:
        link.symlink_to(os.path.relpath(blob, link.parent))
    except OSError:
        pytest.skip("Hugging Face cache cleanup requires symlinks")
    monkeypatch.setenv("HF_HUB_CACHE", str(cache))
    weights = Path(models.DEFAULT_MODELS_DIR) / "bioclip-2/image_encoder.onnx"
    before = weights.read_bytes()
    page.goto(f"{live_server['url']}/storage")
    page.locator('[data-storage-manage="hf-cache"]').click()
    button = page.locator("#hfCacheRemoveInstalled")
    expect(button).to_be_enabled()
    answer_dialogs(page, accept=False, times=1)
    button.click()
    assert blob.exists()
    answer_dialogs(page, times=1)
    button.click()
    expect(page.locator("#hfCacheRows")).to_contain_text("No Vireo models")
    assert not blob.exists()
    assert weights.read_bytes() == before
    if screenshot := os.environ.get("VIREO_MIGRATION_SCREENSHOT"):
        page.screenshot(path=screenshot)


def test_storage_card_shortcuts(live_server, page, tmp_path):
    mask = tmp_path / "mask.png"
    mask.write_bytes(b"mask")
    db = live_server["db"]
    db.masks_features.upsert_mask(
        live_server["data"]["photos"][0], "sam2-small", str(mask),
        "megadetector-v6", (0.1, 0.1, 0.8, 0.8),
    )
    db.commit()
    page.goto(f"{live_server['url']}/storage")

    page.get_by_role("button", name="Adjust storage limit").click()
    limit = page.get_by_role("spinbutton", name="Working-copy storage limit in GB")
    expect(limit).to_be_focused()
    expect(limit).to_be_in_viewport()
    expect(page.locator("#applyWorkingCopyLimitBtn")).to_be_disabled()

    page.get_by_role("button", name="Review masks").click()
    expect(page.locator("#masksModal")).to_be_visible()
    expect(page.locator("#masksModalRows")).to_contain_text("sam2-small")


@pytest.mark.parametrize("already_deleted", [False, True])
def test_stale_mask_cleanup_reports_actual_result(live_server, page, tmp_path, already_deleted):
    db = live_server["db"]
    mask = tmp_path / "masks" / "stale.png"
    mask.parent.mkdir(exist_ok=True)
    mask.write_bytes(b"mask")
    db.masks_features.upsert_mask(
        live_server["data"]["photos"][0], "sam2-small", str(mask),
        "megadetector-v6", (0.1, 0.1, 0.8, 0.8),
    )
    db.commit()
    page.goto(f"{live_server['url']}/storage")
    page.get_by_role("button", name="Delete stale (1)").click()
    expect(page.get_by_text("Each photo’s active mask is kept.", exact=False)).to_be_visible()
    if already_deleted:
        # Another tab cleaned up while the confirmation was open.
        response = page.request.post(f"{live_server['url']}/api/storage/masks/delete-stale")
        assert response.json()["deleted"] == 1
    page.get_by_role("button", name="Delete masks", exact=True).click()
    message = "No stale masks were eligible for deletion." if already_deleted else "Deleted 1 stale mask."
    expect(page.get_by_text(message, exact=True)).to_be_visible()
    expect(page.locator("#masksCard")).to_contain_text("No SAM masks yet.")
    expect(page.get_by_role("button", name="Delete stale")).to_have_count(0)
    assert not mask.exists()


def test_quota_apply_aborts_when_pending_storage_autosave_fails(
    live_server, page,
):
    """A failed queued autosave must prevent the quota POST and stay editable."""
    posted_payloads = []

    def config_route(route, request):
        if request.method != "POST":
            route.continue_()
            return
        payload = request.post_data_json
        posted_payloads.append(payload)
        if "working_copy_cache_max_mb" in payload:
            route.fulfill(status=200, json={"ok": True})
        else:
            route.fulfill(status=500, json={"error": "autosave failed"})

    page.route("**/api/config", config_route)
    page.goto(f"{live_server['url']}/storage", timeout=5000)

    page.evaluate(
        """async () => {
          document.getElementById('cfgPreviewCacheMaxMb').value = '123';
          pageModules.config.saveStorageConfig();
          await pageModules.workingCopyLimit.commitWorkingCopyLimit(40960, { confirmed: false });
        }"""
    )

    assert posted_payloads
    assert not any(
        "working_copy_cache_max_mb" in payload for payload in posted_payloads
    )
    expect(page.locator("#cfgWorkingCopyCacheMaxGb")).to_be_enabled()
    expect(page.locator("body")).to_contain_text(
        "the working-copy limit was not updated"
    )


def test_retained_storage_lists_files_and_confirms_cleanup_in_page(live_server, page):
    root = Path(live_server["app"].config["THUMB_CACHE_DIR"]).parent
    render = root / "originals" / "1.display.jpg"
    render.parent.mkdir(exist_ok=True)
    render.write_bytes(b"render" * 1024)
    page.goto(f"{live_server['url']}/storage")
    details = page.locator("#retainedStorageItems details").filter(has_text="Full-resolution renders")
    expect(details).to_contain_text("6 KB")
    card = page.locator("#storageGrid .stat-card").filter(has_text="Full-resolution renders")
    card.get_by_role("button", name="Review before removing").click()
    expect(details.locator("summary")).to_be_focused()
    expect(details.locator("summary")).to_be_in_viewport()
    expect(details).to_contain_text("1.display.jpg")
    details.get_by_role("button", name="Clear full-resolution renders").click()
    expect(page.locator("#retainedActionModal")).to_be_visible()
    page.locator("#retainedActionCancel").click()
    assert render.exists()
    details.get_by_role("button", name="Clear full-resolution renders").click()
    page.locator("#retainedActionConfirm").click()
    expect(page.locator("#retainedStorageStatus")).to_contain_text("completed")
    assert not render.exists()
    expect(page.locator("#retainedStorageItems")).to_contain_text("Grouping undo snapshots")
    if screenshot := os.environ.get("VIREO_STORAGE_SCREENSHOT"):
        page.locator("#retainedCacheLimit").scroll_into_view_if_needed()
        page.screenshot(path=screenshot)


def test_storage_retention_limits_apply_to_global_settings(live_server, page):
    page.goto(f"{live_server['url']}/storage")
    expect(page.locator("#retainedCacheLimit")).to_have_value("10240")
    page.locator("#retainedCacheLimit").fill("2048")
    page.locator("#retainedCacheAge").fill("45")
    page.locator("#groupingHistoryLimit").fill("64")
    page.get_by_role("button", name="Apply retention limits").click()
    expect(page.locator("#retainedActionDescription")).to_contain_text("library")
    page.locator("#retainedActionConfirm").click()
    expect(page.locator("#retainedStorageStatus")).to_contain_text("completed")
    result = page.evaluate("safeFetch('/api/storage/retained')")
    assert result["policy"] == {"retained_cache_max_mb": 2048, "retained_cache_max_age_days": 45, "grouping_history_max_mb": 64}


def test_storage_sort_preserves_load_errors_and_recovers(live_server, page):
    fail_storage = True

    def storage_route(route):
        if fail_storage:
            route.fulfill(status=503, json={"error": "Storage unavailable"})
        else:
            route.continue_()

    page.route("**/api/storage", storage_route)
    page.goto(f"{live_server['url']}/storage")
    grid = page.locator("#storageGrid")
    sort = page.get_by_label("Sort by", exact=True)
    expect(grid).to_have_text("Failed to load storage info")
    expect(sort).to_be_disabled()
    page.evaluate("pageModules.overview.renderStorageCards()")
    expect(grid).to_have_text("Failed to load storage info")

    fail_storage = False
    page.evaluate("pageModules.panel.loadStoragePanel()")
    expect(sort).to_be_enabled()
    expect(grid.locator(".stat-card").first).to_be_visible()
    sort.select_option("name")

    fail_storage = True
    page.evaluate("pageModules.panel.loadStoragePanel()")
    expect(sort).to_be_disabled()
    page.evaluate("pageModules.overview.renderStorageCards()")
    expect(grid).to_have_text("Failed to load storage info")
    expect(grid.locator(".stat-card")).to_have_count(0)

    fail_storage = False
    page.evaluate("pageModules.panel.loadStoragePanel()")
    expect(sort).to_be_enabled()
    expect(sort).to_have_value("name")
    expect(grid.locator(".stat-card").first).to_be_visible()


def test_storage_can_recheck_thumbnail_records(live_server, page):
    from vireo.tests.wait import wait_for_job_via_runner

    db = live_server['db']
    pid = live_server['data']['photos'][0]
    cache = Path(live_server['app'].config['THUMB_CACHE_DIR'])
    (cache / f'{pid}.jpg').write_bytes(b'cached')
    db.caches.clear_thumbnail_path(pid)
    db.commit()
    page.goto(f"{live_server['url']}/storage")
    button = page.get_by_role('button', name='Recheck thumbnails', exact=True)
    expect(button).to_be_visible()
    expect(page.get_by_text('Check cached thumbnail presence across all views', exact=False)).to_be_visible()
    with page.expect_response('**/api/thumbnail-cache/recheck') as response:
        button.click()
    assert response.value.status == 202
    job = wait_for_job_via_runner(live_server['app']._job_runner, response.value.json()['job_id'])
    assert job['status'] == 'completed', job
    assert db.photos.get(pid)['thumb_path'] == f'{pid}.jpg'
    expect(button).to_be_enabled()
    if screenshot := os.environ.get('VIREO_THUMBNAIL_RECHECK_SCREENSHOT'):
        button.scroll_into_view_if_needed()
        page.screenshot(path=screenshot)


def test_storage_reviews_unused_species_files_and_protects_unknowns(live_server, page, tmp_path, monkeypatch):
    from services import storage_cleanup

    original = storage_cleanup.default_path
    monkeypatch.setattr(storage_cleanup, "default_path", lambda k: str(tmp_path) if k == "data" else original(k))
    folder = tmp_path / "tol-artifacts" / "bioclip-2.5-vith14"
    folder.mkdir(parents=True)
    content = b"published" * 1024
    files = {name: (len(content), hashlib.sha256(content).hexdigest()) for name in storage_cleanup._TOL_FILES}
    monkeypatch.setattr(storage_cleanup, "_TOL_FILES", files)
    for name in files:
        (folder / name).write_bytes(content)
    unknown = tmp_path / "notes.txt"
    unknown.write_text("private notes")
    (tmp_path / "runtime.lock").write_text("123")

    page.goto(f"{live_server['url']}/storage")
    for category in ("Other files", "Application settings and support files"):
        details = page.locator("#storageBreakdown details").filter(has_text=category)
        expect(details.locator("[data-storage-cleanup]")).to_have_count(0)
        expect(details.locator("summary")).to_be_visible()
    expect(page.locator("#storageBreakdown .storage-breakdown-row").filter(has_text="notes.txt")
           .locator("[data-storage-location]")).to_have_count(1)
    card = page.locator("#storageGrid .stat-card").filter(has_text="Unused species identification data")
    card.get_by_role("button", name="Review files").click()
    remove = page.get_by_role("button", name="Remove · 18 KB")
    expect(remove).to_be_visible()
    answer_dialogs(page, accept=False, times=1)
    remove.click()
    assert len(list(folder.iterdir())) == 2
    answer_dialogs(page, times=1)
    remove.click()
    expect(card).to_have_count(0)
    assert not list(folder.iterdir())
    assert unknown.read_text() == "private notes"


def test_review_cleanup_and_apply_policy(live_server, page):
    url = live_server["url"]
    page.goto(url + "/storage")
    expect(page.locator("#driveUsage h2").first).to_contain_text("in Vireo")
    expect(page.locator("#policyChoice")).to_have_value("balanced")
    page.locator("#policyChoice").select_option("small")
    answer_dialogs(page, accept=False, times=1)
    page.locator("#applyPolicy").click()
    expect(page.locator("#applyPolicy")).to_be_enabled()
    assert page.request.get(url + "/api/config").json()["working_copy_cache_max_mb"] == 20480
    answer_dialogs(page, times=1)
    page.locator("#applyPolicy").click()
    expect(page.locator("#cfgWorkingCopyCacheMaxGb")).to_have_value("4")
    config = page.request.get(url + "/api/config").json()
    expect(page.locator("#retainedCacheLimit")).to_have_value("2048")
    expect(page.locator("#retainedCacheAge")).to_have_value("7")
    assert config["retained_cache_max_age_days"] == 7
    assert config["preview_cache_max_mb"] == 4096
    page.locator("#clearSafeCachesBtn").click()
    expect(page.locator("#cleanupPlan")).to_be_visible()
    expect(page.locator("#cleanupChoices")).to_contain_text("Thumbnails")
    expect(page.locator("#reviewDownloads")).to_be_hidden()
    page.locator("#cleanupMode").select_option("more")
    expect(page.locator("#reviewDownloads")).to_be_visible()
    page.locator("#cleanupMode").select_option("custom")
    expect(page.locator("#applyCleanup")).to_be_disabled()
    page.locator("#cancelCleanup").click()
    expect(page.locator("#cleanupReview")).to_be_hidden()
    if screenshot := os.environ.get("VIREO_REVIEW_SCREENSHOT"):
        page.screenshot(path=screenshot)


def test_backup_controls_and_settings_filters(live_server, page, tmp_path):
    url = live_server["url"]
    assert page.request.patch(url + "/api/settings/catalog", data={"key":"classification_threshold", "value":0.6}).ok
    page.goto(url + "/settings#catalogBackupsSection")
    expect(page.locator("#cfgBackupKeep")).to_have_value("3")
    expect(page.locator("#secondaryStatus")).to_contain_text("off")
    page.locator("#cfgBackupKeep").fill("6")
    with page.expect_response(lambda r: r.url.endswith("/api/config") and r.request.method == "POST"):
        page.locator("#cfgBackupKeep").blur()
    expect(page.locator("#catalogBackupsSummary")).to_contain_text("newest 6")
    page.locator("#secondaryFolder").fill(str(tmp_path))
    answer_dialogs(page, times=1)
    page.locator("#saveSecondary").click()
    expect(page.locator("#secondaryStatus")).to_contain_text("Vireo backups")
    if screenshot := os.environ.get("VIREO_REVIEW_SCREENSHOT"):
        page.screenshot(path=screenshot + ".settings.png")
    page.get_by_role("link",name="Library overrides",exact=True).click()
    expect(page.locator("#setting-classification_threshold")).to_be_visible()
    expect(page.locator("#setting-catalog_backup_keep")).to_be_hidden()
    page.locator('.scope-tab[data-scope="global"]').click()
    expect(page.locator("#settingFilter")).to_have_value("all")
    assert "filter=overrides" not in page.url
    page.locator("#settingFilter").select_option("changed")
    expect(page.locator("#setting-catalog_backup_keep")).to_be_visible()
    page.get_by_role("searchbox",name="Search settings").fill("thumbnail")
    page.locator("#settingsResults button").filter(has_text="Saved thumbnail resolution").click()
    page.wait_for_url("**/storage#cfgThumbSize")
    expect(page.locator("#cfgThumbSize")).to_be_in_viewport()


def test_custom_cleanup_only_clears_reviewed_files(live_server, page, tmp_path, monkeypatch):
    import classifier

    labels = tmp_path / "species_labels"
    labels.mkdir()
    monkeypatch.setattr(classifier, "CACHE_DIR", str(labels))
    generated = labels / ("a" * 64 + ".npy")
    generated.write_bytes(b"label" * 1024)
    unknown = labels / "notes.npy"
    unknown.write_bytes(b"keep this")
    page.goto(live_server["url"] + "/storage")
    page.locator("#clearSafeCachesBtn").click()
    page.locator("#cleanupMode").select_option("custom")
    expect(page.locator("#applyCleanup")).to_be_disabled()
    page.locator('#cleanupChoices input[value="embeddings"]').check()
    expect(page.locator("#applyCleanup")).to_contain_text("5 KB")
    assert generated.exists()
    page.locator("#applyCleanup").click()
    expect(page.locator("#reviewProgress")).to_contain_text("Removed 1 file")
    assert not generated.exists()
    assert unknown.read_bytes() == b"keep this"
