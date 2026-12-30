"""The desktop deletion dialog can rescue a real offline original before removal."""
from pathlib import Path

import pytest
from offline_cache import cache_photo_original
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders


@pytest.mark.parametrize("picker_fails", [False, True])
def test_cancel_save_and_remove_offline_photo(live_server, page, tmp_path, picker_fails):
    db = live_server["db"]
    folder = tmp_path / "source"
    folder.mkdir()
    source = folder / "bird.jpg"
    source.write_bytes(b"only surviving photo")
    source.with_suffix(".xmp").write_bytes(b"metadata")
    fid = workspace_folders.add_folder(db, str(folder))
    pid = photo_ingest.add_photo(db, folder_id=fid, filename=source.name, extension=".jpg",
                                 file_size=source.stat().st_size, file_mtime=source.stat().st_mtime)
    db.commit()
    cache_photo_original(db, db.photos.get(pid), str(tmp_path), {fid: str(folder)})
    cached = tmp_path / db.caches.offline_original_get(pid)["original_path"]
    folder.rename(tmp_path / "disconnected")
    page.goto(f"{live_server['url']}/library")
    dialog = page.locator("#vireoConfirmDialog")

    def ask():
        page.evaluate("id => showDeleteDialog([id], 0, null)", pid)
        page.locator("#deleteConfirmBtn").click()
        expect(dialog).to_contain_text("bird.jpg")
        expect(dialog.get_by_text("Cancel")).to_be_focused()

    ask()
    page.keyboard.press("Escape")
    expect(page.locator("#deleteModal")).to_be_hidden()
    assert cached.is_file() and db.photos.get(pid) is not None

    # The native picker failed. Recover through a manual destination without
    # authorizing the pending removal or touching the only surviving copy.
    if picker_fails:
        page.evaluate("""() => {
            window.isVireoDesktop = () => true;
            window.pickDirectory = async () => { throw new Error('Picker unavailable'); };
        }""")
    ask()
    dialog.get_by_text("Save a Copy…").click()
    destination = tmp_path / "saved"
    destination.mkdir()
    dialog.locator("input").fill(str(destination))
    dialog.get_by_role("button", name="Save", exact=True).click()
    expect(dialog).to_contain_text("Offline copies saved")
    saved = Path(dialog.locator("li").inner_text())
    assert saved.parent == destination
    assert (saved / "bird.jpg").read_bytes() == cached.read_bytes()
    assert (saved / "bird.xmp").read_bytes() == b"metadata"
    dialog.get_by_text("OK").click()
    expect(page.locator("#deleteModal")).to_be_hidden()
    assert db.photos.get(pid) is not None

    ask()
    dialog.get_by_role("button", name="Remove Anyway").click()
    expect(page.locator("#deleteModal")).to_be_hidden()
    assert db.photos.get(pid) is None and not cached.exists()
    assert (saved / "bird.jpg").read_bytes() == b"only surviving photo"


def test_remove_all_orphans_offers_to_save_a_batch(live_server, page, tmp_path):
    db = live_server["db"]
    source = tmp_path / "originals-test"
    source.mkdir()
    fid = workspace_folders.add_folder(db, str(source))
    ids = []
    for name in ("hawk.jpg", "heron.jpg"):
        photo = source / name
        photo.write_bytes(name.encode())
        pid = photo_ingest.add_photo(db, folder_id=fid, filename=name, extension=".jpg",
                                     file_size=photo.stat().st_size, file_mtime=photo.stat().st_mtime)
        db.commit()
        cache_photo_original(db, db.photos.get(pid), str(tmp_path), {fid: str(source)})
        photo.unlink()
        ids.append(pid)
    page.goto(f"{live_server['url']}/audit")
    page.locator('.tab[data-tab="orphans"]').click()
    page.locator("#btnOrphans").click()
    expect(page.locator("#orphanContent")).to_contain_text("heron.jpg")
    page.locator("#btnRemoveAllOrphans").click()
    dialog = page.locator("#vireoConfirmDialog")
    expect(dialog).to_contain_text("2 photos")
    destination = tmp_path / "saved"
    destination.mkdir()
    page.evaluate("""folder => {
        window.isVireoDesktop = () => true;
        window.pickDirectory = async () => folder;
    }""", str(destination))
    dialog.get_by_text("Save Copies…").click()
    expect(dialog).to_contain_text("Offline copies saved")
    assert sorted(p.read_bytes() for p in destination.rglob("*.jpg")) == [b"hawk.jpg", b"heron.jpg"]
    assert all(db.photos.get(pid) is not None for pid in ids)
