"""Library > Local storage must respect the clicked selection and confirm release."""

from pathlib import Path

from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.in_page_dialogs import DESKTOP_NATIVE_DIALOGS, DIALOG, accept_dialog, dismiss_dialog


def _storage_menu(page, photo):
    page.locator(f'.lv-card[data-photo="{photo}"] img').first.click(button="right")
    menu = page.locator(".vireo-ctx-menu")
    menu.get_by_role("menuitem", name="Local storage", exact=True).click()
    return menu


def test_cache_and_release_only_selected_originals(live_server, page, tmp_path):
    db = live_server["db"]
    source = tmp_path / "originals"
    source.mkdir()
    folder = workspace_folders.add_folder(db, str(source), name="Storage test")
    thumbs = Path(live_server["app"].config["THUMB_CACHE_DIR"])
    photos = []
    for color in ["blue", "green"]:
        path = source / f"{color}.jpg"
        Image.new("RGB", (32, 32), color).save(path)
        photo = photo_ingest.add_photo(
            db, folder, path.name, ".jpg", file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
        )
        (thumbs / f"{photo}.jpg").write_bytes(path.read_bytes())
        photos.append(photo)
    db.commit()
    page.add_init_script(DESKTOP_NATIVE_DIALOGS)
    page.goto(f"{live_server['url']}/library")
    for photo in photos:
        page.locator(f'.lv-card[data-photo="{photo}"] input').check()
    menu = _storage_menu(page, photos[0])
    expect(menu.get_by_role("menuitem", name="Prepare full-resolution files", exact=True)).to_be_visible()
    with page.expect_request("**/api/jobs/offline-cache") as cache:
        menu.get_by_text("Cache originals for offline use", exact=True).click()
    assert cache.value.post_data_json["photo_ids"] == photos
    assert cache.value.post_data_json["preparation_token"]
    expect(page.locator("#toastContainer")).to_contain_text("Offline caching complete")
    cached = [thumbs.parent / db.caches.offline_original_get(pid)["original_path"] for pid in photos]
    for copy, color in zip(cached, ["blue", "green"], strict=True):
        assert copy.read_bytes() == (source / f"{color}.jpg").read_bytes()

    page.locator("#clearSelection").click()
    item = "Release cached originals for 1 selected photo…"
    menu = _storage_menu(page, photos[0])
    with page.expect_request("**/api/storage/release-preview") as preview:
        menu.get_by_text(item, exact=True).click()
    expect(page.locator(DIALOG)).to_contain_text("1 cached original to check")
    assert preview.value.post_data_json["photo_ids"] == [photos[0]]
    dismiss_dialog(page)
    assert all(copy.is_file() for copy in cached)
    _storage_menu(page, photos[0]).get_by_text(item, exact=True).click()
    with page.expect_request("**/api/jobs/release-local-originals") as released:
        accept_dialog(page)
    assert released.value.post_data_json == preview.value.post_data_json
    expect(page.locator("#toastContainer")).to_contain_text("1 cached original released")
    assert not cached[0].exists()
    assert cached[1].is_file()
    assert (source / "blue.jpg").is_file()


def test_storage_menu_uses_unchecked_photo_outside_selection(live_server, page):
    page.goto(f"{live_server['url']}/library")
    a, b, c, *_ = live_server["data"]["photos"]
    for photo in [a, b]:
        page.locator(f'.lv-card[data-photo="{photo}"] input').check()
    page.route("**/api/jobs/offline-cache", lambda r: r.fulfill(status=503, json={"error": "Busy"}))
    menu = _storage_menu(page, c)
    with page.expect_request("**/api/jobs/offline-cache") as job:
        menu.get_by_text("Cache originals for offline use", exact=True).click()
    assert job.value.post_data_json["photo_ids"] == [c]
    expect(page.locator("#viewError")).to_contain_text("Busy")
