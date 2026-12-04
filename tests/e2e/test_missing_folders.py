import os
import re
from threading import Event

from flask import has_request_context, request
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.in_page_dialogs import answer_dialogs, dialogs


def _open_missing_folders(live_server, page):
    page.goto(f"{live_server['url']}/browse")
    page.evaluate("openMissingFoldersModal()")
    button = page.get_by_role("button", name="Remove All", exact=True)
    expect(button).to_be_visible()
    return button


def test_remove_all_missing_folders(live_server, page, tmp_path):
    db = live_server["db"]
    parent = live_server["data"]["folders"][0]
    child = workspace_folders.add_folder(db, "/photos/park/nested", name="nested", parent_id=parent)
    photo_ingest.add_photo(db, child, "nested.jpg", ".jpg", 1000, 1.0)
    existing = tmp_path / "existing"
    existing.mkdir()
    original = existing / "keep.jpg"
    original.write_bytes(b"original")
    healthy = workspace_folders.add_folder(db, str(existing), name="existing")
    healthy_photo = photo_ingest.add_photo(db, healthy, original.name, ".jpg", 8, 1.0)

    button = _open_missing_folders(live_server, page)
    expect(page.locator("#missingFoldersList .missing-folder-row")).to_have_count(3)
    answer_dialogs(page)
    button.click()
    expect(page.locator("#missingFoldersList")).to_have_text("✓All folders are accounted for.")
    expect(button).to_be_hidden()
    confirmations = dialogs(page)
    assert len(confirmations) == 1
    assert "3 missing folders" in confirmations[0]
    assert "6 photos" in confirmations[0]
    assert "won't be touched" in confirmations[0]
    assert [row[0] for row in db.conn.execute("SELECT id FROM folders")] == [healthy]
    assert [row[0] for row in db.conn.execute("SELECT id FROM photos")] == [healthy_photo]
    assert original.read_bytes() == b"original"


def test_cancel_remove_all_missing_folders(live_server, page):
    button = _open_missing_folders(live_server, page)
    answer_dialogs(page, accept=False)
    button.click()
    expect(page.locator("#missingFoldersList .missing-folder-row")).to_have_count(2)
    expect(button).to_be_enabled()
    assert live_server["db"].conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0] == 5


def test_remove_all_failure_refreshes_remaining_folders(live_server, page):
    button = _open_missing_folders(live_server, page)
    failed_id = live_server["data"]["folders"][1]
    page.route(
        f"**/api/folders/{failed_id}",
        lambda route: route.fulfill(
            status=409, json={"error": "This folder has a shared local copy."}
        ),
    )
    answer_dialogs(page)
    button.click()
    expect(page.locator("#missingFoldersList .missing-folder-row")).to_have_count(1)
    expect(button).to_be_enabled()
    expect(page.locator("#missingFoldersList")).to_contain_text("/photos/yard")
    assert live_server["db"].conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0] == 2

    page.unroute(f"**/api/folders/{failed_id}")
    button.click()
    expect(page.locator("#missingFoldersList")).to_have_text("✓All folders are accounted for.")
    expect(button).to_be_hidden()


def test_slow_folder_reports_live_progress(live_server, page, monkeypatch):
    release = Event()
    real_exists = os.path.exists

    def wait_for_yard(path):
        if path == "/photos/yard" and has_request_context() and request.endpoint == "folders.api_folders_check_health":
            assert release.wait(15)
        return real_exists(path)

    monkeypatch.setattr(os.path, "exists", wait_for_yard)
    page.goto(f"{live_server['url']}/browse")
    page.evaluate("void openMissingFoldersModal()")
    dialog = page.locator("#missingFoldersList")
    try:
        expect(dialog).to_contain_text("Checked 1 of 2 folders · 1 missing in this workspace")
        expect(dialog.get_by_role("progressbar")).to_have_attribute("value", "1")
        expect(dialog).to_contain_text(re.compile(r"Checking /photos/yard · waiting [1-9]\d* seconds"))
    finally:
        release.set()
    expect(dialog.locator(".missing-folder-row")).to_have_count(2)
    expect(dialog.get_by_role("progressbar")).to_have_count(0)
