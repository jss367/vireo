import json
from pathlib import Path

from playwright.sync_api import expect
from services import workspace_folders

from e2e.browser_doubles import fulfill_sse, record_toasts, toasts

CONFIRM_DIALOG = "#vireoConfirmDialog"


def _answer_in_page(page, answer="accept"):
    """Answer the in-page question Work Locally asks before a sync or discard."""
    page.locator(f"{CONFIRM_DIALOG} [data-vireo-confirm={answer}]").click()
    expect(page.locator(CONFIRM_DIALOG)).to_have_count(0)


def test_work_locally_full_cycle(live_server, page, tmp_path):
    """Stage a library folder locally, edit a file, and sync it back — driving
    only the UI: buttons, confirm dialogs, and the live progress panel."""
    db = live_server["db"]
    source = tmp_path / "nas-src"
    source.mkdir()
    (source / "bird.jpg").write_bytes(b"original-bytes")

    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    folder_id = workspace_folders.add_folder(db, str(source), name="nas-src")


    page.goto(f"{live_server['url']}/library-tools", timeout=5000)

    work_locally = page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]')
    expect(work_locally).to_be_visible(timeout=5000)
    expect(page.get_by_role("button", name="Work on all folders locally", exact=True)).to_be_visible()
    assert "workspace" not in page.locator("#localWorkspaceContent").inner_text().lower()
    work_locally.click()
    modal = page.locator("#stageLocalFoldersModal")
    expect(modal).to_have_class("modal-overlay open")
    chosen_parent = tmp_path / "chosen-local-storage"
    chosen_parent.mkdir()
    modal.locator("[data-local-destination-base]").fill(str(tmp_path))
    modal.locator("[data-browse-local-destination]").click()
    page.locator(".folder-browser-item", has_text=chosen_parent.name).click()
    expect(page.locator("#folderBrowserPath")).to_have_text(str(chosen_parent))
    page.locator("#folderBrowserSelectBtn").click()
    expect(modal.locator("[data-local-destination-base]")).to_have_value(str(chosen_parent))
    expect(modal.locator("[data-local-destination-preview]")).to_contain_text(
        str(chosen_parent / "nas-src")
    )
    modal.get_by_role("button", name="Copy Locally", exact=True).click()

    panel = page.locator("#localWorkspaceContent")
    expect(panel).to_contain_text("using local storage", timeout=15000)

    local_path = db.conn.execute("SELECT path FROM folders WHERE id=?", (folder_id,)).fetchone()["path"]
    assert local_path == str(chosen_parent / "nas-src")
    Path(local_path, "bird.jpg").write_bytes(b"edited-locally")

    page.get_by_role("button", name="Sync Back", exact=True).click()
    _answer_in_page(page)
    expect(page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]')).to_be_visible(timeout=15000)

    assert (source / "bird.jpg").read_bytes() == b"edited-locally"
    restored = db.conn.execute("SELECT path FROM folders WHERE id=?", (folder_id,)).fetchone()["path"]
    assert restored == str(source)


def test_sync_back_replaces_folder_actions_with_live_progress(
    live_server, page, tmp_path, monkeypatch
):
    """The folder row acknowledges a sync immediately and tracks its job."""
    import threading

    import web.local_folder as local_folder_web

    db = live_server["db"]
    source = tmp_path / "inline-progress-source"
    source.mkdir()
    (source / "bird.jpg").write_bytes(b"original")
    workspace_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(workspace_id)
    folder_id = workspace_folders.add_folder(db, str(source), name="inline-progress-source")

    page.goto(f"{live_server['url']}/library-tools", timeout=5000)
    page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]').click()
    modal = page.locator("#stageLocalFoldersModal")
    destination = tmp_path / "inline-progress-local"
    modal.locator("[data-local-destination-base]").fill(str(destination))
    modal.get_by_role("button", name="Copy Locally", exact=True).click()
    expect(page.get_by_text("Local", exact=True)).to_be_visible(timeout=15000)

    local_path = db.conn.execute(
        "SELECT path FROM folders WHERE id=?", (folder_id,)
    ).fetchone()["path"]
    Path(local_path, "bird.jpg").write_bytes(b"edited")

    real_sync_folder = local_folder_web.sync_folder
    progress_sent = threading.Event()
    release_sync = threading.Event()

    def paused_sync_folder(*args, **kwargs):
        kwargs["progress"](3, 10, "bird.jpg")
        progress_sent.set()
        assert release_sync.wait(timeout=10)
        return real_sync_folder(*args, **kwargs)

    monkeypatch.setattr(local_folder_web, "sync_folder", paused_sync_folder)

    try:
        page.get_by_role("button", name="Sync Back", exact=True).click()
        _answer_in_page(page)

        row = page.locator(".workspace-folder-row-stacked")
        status = row.locator(".workspace-folder-job").first
        expect(status).to_be_visible(timeout=5000)
        expect(status).to_have_attribute("data-local-folder-root-id", str(folder_id))
        expect(status).to_contain_text("Syncing inline-progress-source to source")
        expect(status).to_contain_text("3 / 10 files")
        panel = page.locator("#localWorkspaceContent")
        expect(panel).to_contain_text("Syncing inline-progress-source to source")
        expect(panel).to_contain_text("3 / 10 files")
        assert progress_sent.is_set()
        expect(status.get_by_role("link", name="View Jobs")).to_have_attribute(
            "href", "/jobs"
        )
        expect(row.get_by_role("button", name="Sync Back", exact=True)).to_have_count(0)
        expect(row.get_by_role("button", name="Discard", exact=True)).to_have_count(0)

        # A bulk job gives several rows the same job ID. Progress for one root
        # must not overwrite another root's status.
        page.evaluate(
            """([jobId, rootId]) => {
                const current = document.querySelector('.workspace-folder-job');
                const other = current.cloneNode(true);
                other.id = 'other-folder-job';
                other.dataset.localFolderRootId = String(Number(rootId) + 1);
                other.querySelector('.workspace-folder-job-phase').textContent = 'Waiting for its turn';
                current.parentElement.appendChild(other);
                window.dispatchEvent(new CustomEvent('vireo:local-folder-job-progress', {
                    detail: {
                        jobId,
                        progress: {
                            root_folder_id: rootId,
                            phase: 'Publishing this folder',
                            current: 4,
                            total: 10
                        }
                    }
                }));
            }""",
            [status.get_attribute("data-local-folder-job-id"), folder_id],
        )
        expect(status).to_contain_text("Publishing this folder")
        expect(page.locator("#other-folder-job")).to_contain_text("Waiting for its turn")
    finally:
        release_sync.set()

    expect(
        page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]')
    ).to_be_visible(timeout=15000)


def test_bulk_sync_snapshot_marks_an_already_completed_folder(
    live_server, page, tmp_path
):
    """A late subscriber reconstructs completed per-folder progress from steps."""
    import os
    import threading

    from services.local_folder import stage_folder

    db = live_server["db"]
    workspace_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(workspace_id)
    folder_ids = []
    for name in ("first-source", "second-source"):
        source = tmp_path / name
        source.mkdir()
        (source / "bird.jpg").write_bytes(b"original")
        folder_ids.append(workspace_folders.add_folder(db, str(source), name=name))

    vireo_dir = os.path.dirname(live_server["app"].config["THUMB_CACHE_DIR"])
    local_base = str(tmp_path / "bulk-local")
    for folder_id in folder_ids:
        stage_folder(db, folder_id, vireo_dir, local_base=local_base)


    started = threading.Event()
    release = threading.Event()
    runner = live_server["app"]._job_runner

    def paused_bulk_sync(job):
        runner.set_steps(
            job["id"],
            [
                {"id": f"folder-{folder_ids[0]}", "label": "Sync first-source to source"},
                {"id": f"folder-{folder_ids[1]}", "label": "Sync second-source to source"},
            ],
        )
        runner.update_step(job["id"], f"folder-{folder_ids[0]}", status="running")
        runner.update_step(
            job["id"],
            f"folder-{folder_ids[0]}",
            status="completed",
            progress={"current": 1, "total": 1},
        )
        runner.update_step(job["id"], f"folder-{folder_ids[1]}", status="running")
        job["progress"].update(
            {
                "root_folder_id": folder_ids[1],
                "phase": "Checking second-source for conflicts",
            }
        )
        # Publish before the page subscribes. The browser must reconstruct the
        # first folder from the job snapshot's completed step.
        runner.push_event(job["id"], "progress", dict(job["progress"]))
        started.set()
        assert release.wait(timeout=10)
        return {"ok": True}

    job_id = runner.start(
        "work-locally-folder-sync",
        paused_bulk_sync,
        workspace_id=workspace_id,
        config={"root_folder_ids": folder_ids},
    )
    try:
        assert started.wait(timeout=2)
        page.goto(f"{live_server['url']}/library-tools", timeout=5000)
        first = page.locator(
            f'.workspace-folder-job[data-local-folder-job-id="{job_id}"]'
            f'[data-local-folder-root-id="{folder_ids[0]}"]'
        )
        second = page.locator(
            f'.workspace-folder-job[data-local-folder-job-id="{job_id}"]'
            f'[data-local-folder-root-id="{folder_ids[1]}"]'
        )
        expect(first).to_contain_text("Sync first-source to source complete", timeout=5000)
        expect(first).to_contain_text("1 / 1 files")
        expect(second).to_contain_text("Checking second-source for conflicts")
    finally:
        release.set()


def test_work_locally_explains_processing_blocker(live_server, page, tmp_path):
    """A running pipeline disables local-copy controls with a visible reason."""
    import threading

    from services.local_folder import stage_folder

    db = live_server["db"]
    source = tmp_path / "nas-blocked"
    source.mkdir()
    (source / "bird.jpg").write_bytes(b"original-bytes")
    recovery_source = tmp_path / "nas-recovery"
    recovery_source.mkdir()
    (recovery_source / "fox.jpg").write_bytes(b"original-bytes")
    workspace_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(workspace_id)
    folder_id = workspace_folders.add_folder(db, str(source), name="nas-blocked")
    recovery_folder_id = workspace_folders.add_folder(
        db, str(recovery_source), name="nas-recovery"
    )
    stage_folder(db, recovery_folder_id, str(tmp_path))
    db.conn.execute(
        "UPDATE local_folders SET state='staging' WHERE root_folder_id=?",
        (recovery_folder_id,),
    )
    db.conn.commit()


    started = threading.Event()
    release = threading.Event()

    def processing(_job):
        started.set()
        assert release.wait(timeout=10)
        return {"ok": True}

    job_id = live_server["app"]._job_runner.start(
        "pipeline", processing, workspace_id=workspace_id
    )
    try:
        assert started.wait(timeout=2)
        page.goto(f"{live_server['url']}/library-tools", timeout=5000)

        panel = page.locator("#localWorkspaceContent")
        expect(panel).to_contain_text(
            "Process photos is running. Work Locally will be available when it finishes or is cancelled.",
            timeout=5000,
        )
        expect(panel.get_by_role("link", name="View Jobs")).to_be_visible()
        folder_action = page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]')
        cleanup_action = page.get_by_role("button", name="Clean Up", exact=True)
        expect(folder_action).to_be_disabled()
        expect(cleanup_action).to_be_disabled()

        release.set()
        expect(folder_action).to_be_enabled(timeout=10000)
        expect(cleanup_action).to_be_enabled(timeout=10000)
        expect(panel).not_to_contain_text("Pipeline is running", timeout=10000)
    finally:
        release.set()
        live_server["app"]._job_runner.cancel_job(job_id)


def test_open_work_locally_dialog_disables_when_processing_starts(
    live_server, page, tmp_path
):
    """A blocker discovered after preflight disables the open copy dialog."""
    import threading

    db = live_server["db"]
    source = tmp_path / "nas-late-blocker"
    source.mkdir()
    (source / "bird.jpg").write_bytes(b"original-bytes")
    workspace_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(workspace_id)
    folder_id = workspace_folders.add_folder(db, str(source), name="nas-late-blocker")

    page.goto(f"{live_server['url']}/library-tools", timeout=5000)
    page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]').click()
    modal = page.locator("#stageLocalFoldersModal")
    copy_button = modal.get_by_role("button", name="Copy Locally", exact=True)
    expect(copy_button).to_be_enabled(timeout=5000)

    started = threading.Event()
    release = threading.Event()

    def processing(_job):
        started.set()
        assert release.wait(timeout=10)
        return {"ok": True}

    job_id = live_server["app"]._job_runner.start(
        "pipeline", processing, workspace_id=workspace_id
    )
    try:
        assert started.wait(timeout=2)
        page.evaluate("() => window.vireoLocalFolders.load()")
        expect(copy_button).to_be_disabled()
        expect(modal.locator("#stageLocalFoldersError")).to_contain_text(
            "Process photos is running. Work Locally will be available when it finishes or is cancelled."
        )

        release.set()
        expect(copy_button).to_be_enabled(timeout=10000)
    finally:
        release.set()
        live_server["app"]._job_runner.cancel_job(job_id)


def test_library_tools_only_shows_catalog_controls(live_server, page):
    page.goto(f"{live_server['url']}/library-tools", timeout=5000)
    expect(page.get_by_role("heading", name="Folders and history")).to_be_visible()
    expect(page.locator("#workspacesContent")).to_have_count(0)
    expect(page.get_by_role("link", name="Manage library folders and automatic imports")).to_be_visible()


def test_library_tools_waits_for_identification_settings_and_recovers_from_failure(live_server, page):
    url = live_server["url"]
    api = url + "/api/catalog/subject-types"
    assert page.request.put(api, data={"types": ["individual"]}).ok
    held = []
    page.route("**/api/catalog/subject-types", lambda route: held.append(route), times=1)
    with page.expect_request(api):
        page.goto(url + "/library-tools")
    save = page.locator("#saveSubjectTypesBtn")
    individual = page.locator('[data-subject-type="individual"]')
    expect(save).to_be_disabled()
    expect(individual).to_be_disabled()
    held[0].fulfill(status=503, json={"error": "Unavailable"})
    expect(page.locator("#subjectTypesStatus")).to_contain_text("Could not load")
    expect(individual).to_be_disabled()
    page.get_by_role("button", name="Retry").click()
    expect(individual).to_be_checked()
    expect(save).to_be_enabled()
    expect(page.locator("#retrySubjectTypes")).to_be_hidden()
    page.locator('[data-subject-type="taxonomy"]').check()
    with page.expect_response(lambda r: r.url == api and r.request.method == "PUT"):
        save.click()
    expect(page.locator("#subjectTypesStatus")).to_contain_text("Saved")
    assert page.request.get(api).json()["types"] == ["individual", "taxonomy"]


def test_library_tools_can_retry_a_failed_folder_list(live_server, page):
    page.route("**/api/catalog", lambda route: route.fulfill(status=503, json={"error": "Unavailable"}))
    page.goto(live_server["url"] + "/library-tools")
    folders = page.locator("#wsFoldersContent")
    expect(folders).to_contain_text("Could not load linked folders")
    page.unroute("**/api/catalog")
    folders.get_by_role("button", name="Retry").click()
    expect(folders.locator("[data-remove-folder]")).to_have_count(len(live_server["data"]["folders"]))


def test_library_tools_distinguishes_folder_links_from_independent_photos(live_server, page):
    db = live_server["db"]
    first = live_server["data"]["photos"][0]
    with db.transaction():
        db.library.retain_photos([first])
    page.goto(live_server["url"] + "/library-tools")
    for folder in live_server["data"]["folders"]:
        page.locator(f'button[data-remove-folder="{folder}"]').click()
        expect(page.locator(CONFIRM_DIALOG)).to_contain_text("separately")
        _answer_in_page(page)
    expect(page.locator("#wsFoldersContent")).to_contain_text("No folders linked")
    expect(page.locator("#wsFoldersContent")).not_to_contain_text("No folders in this library")
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(1)
    expect(page.locator(".lv-card")).to_contain_text("hawk1.jpg")


def test_local_copy_status_survives_reopening_library_tools(live_server, page, tmp_path):
    """Reopening the library keeps the managed copy visible and controllable."""
    db = live_server["db"]
    source = tmp_path / "shared-source"
    source.mkdir()
    (source / "bird.jpg").write_bytes(b"original")
    first = db.catalog_key
    db.commit()
    folder_id = workspace_folders.add_folder(db, str(source), name="shared-source", link_to_workspace=False)
    workspace_folders.add_workspace_folder(db, first, folder_id)

    page.goto(f"{live_server['url']}/library-tools", timeout=5000)
    page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]').click()
    page.locator("#stageLocalFoldersModal").get_by_role(
        "button", name="Copy Locally", exact=True
    ).click()
    expect(page.get_by_text("Local", exact=True)).to_be_visible(timeout=15000)

    local_row = page.locator(".workspace-folder-row-stacked")
    expect(local_row).to_have_count(1)
    main_box = local_row.locator(".workspace-folder-main").bounding_box()
    actions_box = local_row.locator(".workspace-folder-actions").bounding_box()
    assert main_box is not None
    assert actions_box is not None
    assert actions_box["y"] >= main_box["y"] + main_box["height"]

    page.reload(timeout=5000)
    expect(page.get_by_text("Local", exact=True)).to_be_visible(timeout=5000)
    page.get_by_role("button", name="Discard", exact=True).click()
    _answer_in_page(page)
    expect(page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]')).to_be_visible(timeout=15000)
    assert (source / "bird.jpg").read_bytes() == b"original"


def test_sync_asks_before_deleting_a_file_the_trash_refused(live_server, page, tmp_path):
    """A sync whose Trash step kept a file ends by asking. Declining sends
    nothing; accepting finishes the sync with the count the question listed."""
    db = live_server["db"]
    source = tmp_path / "trash-refused-source"
    source.mkdir()
    (source / "bird.jpg").write_bytes(b"original")
    (source / "culled.jpg").write_bytes(b"culled")
    workspace_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(workspace_id)
    folder_id = workspace_folders.add_folder(db, str(source), name="trash-refused-source")

    page.goto(f"{live_server['url']}/library-tools", timeout=5000)
    page.locator(f'button[data-local-action="stage"][data-folder-id="{folder_id}"]').click()
    modal = page.locator("#stageLocalFoldersModal")
    modal.locator("[data-local-destination-base]").fill(str(tmp_path / "trash-refused-local"))
    modal.get_by_role("button", name="Copy Locally", exact=True).click()
    expect(page.get_by_text("Local", exact=True)).to_be_visible(timeout=15000)
    local_path = db.conn.execute(
        "SELECT path FROM folders WHERE id=?", (folder_id,)
    ).fetchone()["path"]
    Path(local_path, "culled.jpg").unlink()

    # The server's side of a sync whose Trash step kept culled.jpg.
    kept = {"path": str(source / "culled.jpg"), "error": "Network volume Trash operation failed"}
    sync_requests = []

    def start_sync(route):
        sync_requests.append(json.loads(route.request.post_data))
        route.fulfill(status=202, content_type="application/json", body=json.dumps(
            {"job_id": f"sync-ui-test-{len(sync_requests)}", "folder_ids": [folder_id]}
        ))

    def refused_sync(route):
        fulfill_sse(route, "complete", {
            "status": "failed", "errors": [f"{kept['path']}: {kept['error']}"],
            "result": {
                "ok": False, "trash_failed": [kept], "trash_failed_total": 1,
                "folders": [{"root_folder_id": folder_id, "trash_failed": [kept], "trash_failed_total": 1}],
            },
        })

    page.route("**/api/catalog/local-folders/sync", start_sync)
    page.route("**/api/jobs/sync-ui-test-1/stream", refused_sync)
    page.route("**/api/jobs/sync-ui-test-2/stream", refused_sync)
    page.route("**/api/jobs/sync-ui-test-3/stream", lambda route: route.abort())
    record_toasts(page)

    page.get_by_role("button", name="Sync Back", exact=True).click()
    expect(page.locator(f"{CONFIRM_DIALOG} .vireo-confirm-text").last).to_contain_text(
        "1 file that is no longer in the local copy will be moved to the Trash on source storage."
    )
    expect(page.locator(f"{CONFIRM_DIALOG} [data-vireo-confirm=accept]")).to_have_text(
        "Sync and move 1 source file to the Trash"
    )
    _answer_in_page(page)

    # The job ends, and the page asks before anything is deleted permanently.
    expect(page.locator(f"{CONFIRM_DIALOG} h3")).to_have_text("Delete permanently instead?")
    expect(page.locator(f"{CONFIRM_DIALOG} .vireo-confirm-text").first).to_contain_text(
        "1 source file could not be moved to the Trash and was kept."
    )
    expect(page.locator(f"{CONFIRM_DIALOG} .vireo-confirm-details li")).to_have_text(
        [f"{kept['path']} — {kept['error']}"]
    )
    assert sync_requests == [
        {"folder_ids": [folder_id], "confirmed_deletion_counts": {str(folder_id): 1}}
    ]
    _answer_in_page(page, "cancel")
    page.wait_for_function("window.__toasts.some(toast => toast.type === 'warning')")
    assert len(sync_requests) == 1
    [kept_toast] = [toast for toast in toasts(page) if toast["type"] == "warning"]
    assert kept_toast["message"] == (
        "1 source file could not be moved to the Trash and was kept. "
        "The sync is not finished. Sync back again to retry the Trash."
    )

    # Asked again on the next sync, a yes sends the permanent delete with the
    # number of files the question listed.
    page.get_by_role("button", name="Sync Back", exact=True).click()
    _answer_in_page(page)
    expect(page.locator(f"{CONFIRM_DIALOG} h3")).to_have_text("Delete permanently instead?")
    assert len(sync_requests) == 2
    with page.expect_request("**/api/catalog/local-folders/sync") as permanent:
        _answer_in_page(page)
    assert permanent.value.post_data_json == {
        "folder_ids": [folder_id],
        "confirmed_deletion_counts": {str(folder_id): 1},
        "delete_permanently": True,
        "permanent_deletion_counts": {str(folder_id): 1},
    }
