from pathlib import Path

import pytest
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.in_page_dialogs import (
    DESKTOP_NATIVE_DIALOGS,
    DIALOG,
    accept_dialog,
    answer_dialogs,
    dismiss_dialog,
)


@pytest.fixture
def cached_photo(live_server, tmp_path):
    from offline_cache import cache_photo_original

    db = live_server["db"]
    folder = tmp_path / "source"
    folder.mkdir()
    source = folder / "bird.jpg"
    Image.new("RGB", (100, 100), "green").save(source)
    folder_id = workspace_folders.add_folder(db, str(folder), name="Release test photos")
    pid = photo_ingest.add_photo(db, folder_id, source.name, ".jpg", file_size=source.stat().st_size, file_mtime=source.stat().st_mtime)
    thumb_dir = Path(live_server["app"].config["THUMB_CACHE_DIR"])
    Image.new("RGB", (100, 100), "green").save(thumb_dir / f"{pid}.jpg")
    base = thumb_dir.parent
    result = cache_photo_original(db, db.photos.get(pid), str(base), {folder_id: str(folder)})
    return {"id": pid, "folder_id": folder_id, "source": source, "cached": Path(result["path"])}


def test_storage_links_each_kind_of_local_original_to_its_controls(live_server, page, cached_photo):
    root = Path(live_server["app"].config["THUMB_CACHE_DIR"]).parent
    for kind in ("staging", "local-folders"):
        folder = root / kind
        folder.mkdir(exist_ok=True)
        (folder / "original.jpg").write_bytes(b"original")

    url = live_server["url"]
    page.goto(url + "/library")
    expect(page.locator(".lv-card").first).to_be_visible()
    page.goto(url + "/storage")
    photos = page.locator("#driveUsage details").filter(has_text="Offline Originals")
    photos.locator("summary").click()
    photos.get_by_role("link", name="Review cached originals").click()
    expect(page.locator("#releaseLocalOriginalsBtn")).to_be_in_viewport()
    assert cached_photo["cached"].exists()
    expect(page.locator(DIALOG)).to_have_count(0)
    photos.get_by_role("button", name="Inspect local imports").click()
    imports = page.locator("#storageBreakdown details").filter(has_text="Local import originals")
    expect(imports.locator("summary")).to_be_focused()
    expect(imports.locator("code")).to_be_visible()
    photos.get_by_role("link", name="Manage local copies").click()
    expect(page).to_have_url(url + "/library-tools#work-locally")
    expect(page.locator("#work-locally")).to_be_visible()
    expect(page.locator("#navLibrary")).to_be_visible()


def test_storage_releases_all_cached_originals(live_server, page, cached_photo):
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto(f"{live_server['url']}/storage")
    button = page.get_by_role("button", name="Release cached originals across the library…")
    expect(button).to_be_visible()
    expect(page.locator("#storageGrid")).to_contain_text("Release when done")
    button.click()
    assert "all cached photos in the library" in accept_dialog(page)
    expect(page.locator("#toastContainer")).to_contain_text("1 cached original released")
    expect(page.locator("#storageGrid")).not_to_contain_text("Offline Originals")
    assert cached_photo["source"].is_file()
    assert not cached_photo["cached"].exists()
    assert not errors


@pytest.mark.parametrize("scope", ["selection", "folder"])
def test_browse_releases_originals_from_context_menu(live_server, page, cached_photo, scope):
    page.goto(f"{live_server['url']}/library")
    if scope == "selection":
        page.locator(f'.lv-card[data-photo="{cached_photo["id"]}"]').click(button="right")
        page.locator(".vireo-ctx-menu").get_by_role("menuitem", name="Local storage", exact=True).click()
    else:
        from e2e.test_library_navigation import _library_section
        folders = _library_section(page, "Folders")
        folders.locator(f'[data-row="manage-{cached_photo["folder_id"]}"]').click()
    target = "for 1 selected photo" if scope == "selection" else "in this folder and subfolders"
    item = page.locator(".vireo-ctx-menu").get_by_text(f"Release cached originals {target}…", exact=True)
    expect(item).to_be_visible()
    answer_dialogs(page, times=1)
    item.click()
    expect(page.locator("#toastContainer")).to_contain_text("1 cached original released")
    assert cached_photo["source"].is_file()
    assert not cached_photo["cached"].exists()


def test_release_asks_before_removing_cached_originals_in_the_desktop_app(live_server, page, cached_photo):
    """In the desktop app a native confirm() answers yes without showing
    anything, so the cached originals would be removed on one click."""
    started = []
    page.on("request", lambda request: started.append(request.url)
            if request.url.endswith("/api/jobs/release-local-originals") else None)
    page.add_init_script(DESKTOP_NATIVE_DIALOGS)
    page.goto(f"{live_server['url']}/storage")
    button = page.get_by_role("button", name="Release cached originals across the library…")

    button.click()
    expect(page.locator(f"{DIALOG} h3")).to_contain_text("Release cached originals for")
    expect(page.locator(DIALOG)).to_contain_text("1 cached original to check")
    expect(page.locator(DIALOG)).to_contain_text("Work Locally folders stay intact")
    # No job starts while the question is open, or after it is declined.
    assert started == []
    dismiss_dialog(page)
    expect(button).to_be_enabled()
    assert started == []
    assert cached_photo["cached"].exists()

    button.click()
    accept_dialog(page)
    expect(page.locator("#toastContainer")).to_contain_text("1 cached original released")
    assert len(started) == 1
    assert cached_photo["source"].is_file()
    assert not cached_photo["cached"].exists()
