
from playwright.sync_api import expect


def _check_folder_health(page, *, reload=False):
    # The launch only acknowledges the job. Its report contains the folder snapshot.
    with (
        page.expect_response("**/api/jobs/*/reports/response") as report,
        page.expect_response("**/api/jobs/folder-health") as launch,
    ):
        page.evaluate("loadMissingFolders()" if reload else "openMissingFoldersModal()")
    assert launch.value.status == 202
    job_id = launch.value.json()["job_id"]
    assert report.value.url.endswith(f"/api/jobs/{job_id}/reports/response")
    assert report.value.ok
    return report.value.json()


def test_check_health_dispatch_ignores_unlinked_folder_flips(
    live_server, page, tmp_path
):
    """Health checks scan every folder. Changes to unlinked folders must leave Browse intact."""
    db = live_server["db"]
    park = tmp_path / "park"
    yard = tmp_path / "yard"
    park.mkdir()
    yard.mkdir()
    folder_ids = live_server["data"]["folders"]
    db.conn.execute(
        "UPDATE folders SET path = ?, status = 'ok' WHERE id = ?",
        (str(park), folder_ids[0]),
    )
    db.conn.execute(
        "UPDATE folders SET path = ?, status = 'ok' WHERE id = ?",
        (str(yard), folder_ids[1]),
    )

    # Health checks also see catalog folders outside the library.
    db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES (?, ?, 'ok')",
        (str(tmp_path / "gone-field-folder"), "field"),
    )
    db.conn.commit()

    page.goto(f"{live_server['url']}/library")
    page.wait_for_function(
        "typeof _missingFoldersLastIds !== 'undefined' && "
        "_missingFoldersLastIds !== null && _missingFoldersLastIds.length === 0"
    )
    expect(page.locator(".lv-card")).to_have_count(5)

    # Instrument the dispatch: the event must NOT fire, since only the
    # unlinked folder transitioned and the library's missing
    # set is still empty.
    page.evaluate(
        "window._folderHealthEvents = 0;"
        "document.addEventListener('vireo:folder-health-changed', "
        "  function() { window._folderHealthEvents++; });"
    )

    health_report = _check_folder_health(page)

    assert health_report["changed"] == 1
    assert page.evaluate("window._folderHealthEvents") == 0
    # And the grid stays exactly as it was — no reset, no scope loss.
    expect(page.locator(".lv-card")).to_have_count(5)


def test_check_health_null_baseline_ignores_unlinked_folder_flip(
    live_server, page, tmp_path
):
    """The null-baseline fallback in loadMissingFolders() must gate on
    ``workspace_changed``, not on the global ``changed`` count.

    Regression (Codex review r3686191131): when the user opened the
    missing-folders modal before any /api/folders/missing poll or
    /api/browse/init seeded ``_missingFoldersLastIds``, the modal POST
    ran with ``prevIds === null`` and dispatched
    ``vireo:folder-health-changed`` whenever ``data.changed > 0`` — even
    when only an unlinked folder changed. That would reset the
    active Browse grid, selection, and detail panel for a change that
    never touched the active dataset.
    """
    db = live_server["db"]
    park = tmp_path / "park"
    yard = tmp_path / "yard"
    park.mkdir()
    yard.mkdir()
    folder_ids = live_server["data"]["folders"]
    db.conn.execute(
        "UPDATE folders SET path = ?, status = 'ok' WHERE id = ?",
        (str(park), folder_ids[0]),
    )
    db.conn.execute(
        "UPDATE folders SET path = ?, status = 'ok' WHERE id = ?",
        (str(yard), folder_ids[1]),
    )

    # Health checks also see catalog folders outside the library.
    db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES (?, ?, 'ok')",
        (str(tmp_path / "gone-field-folder"), "field"),
    )
    db.conn.commit()

    page.goto(f"{live_server['url']}/library")
    # Wait for the grid to fully render.
    expect(page.locator(".lv-card")).to_have_count(5)

    # Force null-baseline: reset the snapshot AFTER load so the modal
    # POST hits the fallback branch. Then instrument the dispatch.
    page.evaluate(
        "_missingFoldersLastIds = null;"
        "window._folderHealthEvents = 0;"
        "document.addEventListener('vireo:folder-health-changed', "
        "  function() { window._folderHealthEvents++; });"
    )

    health_report = _check_folder_health(page)

    # The server reports a global change (an unlinked folder changed)
    # but the library diff is empty.
    assert health_report["changed"] == 1
    assert health_report["workspace_changed"] is False
    # The null-baseline fallback saw workspace_changed=false and did not
    # dispatch. The grid stays as-is; no reset, no scope loss.
    assert page.evaluate("window._folderHealthEvents") == 0
    expect(page.locator(".lv-card")).to_have_count(5)
