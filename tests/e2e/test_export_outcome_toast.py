"""After Export is clicked, the user is told how the export job ended."""

import pytest
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders


@pytest.fixture
def field_photos(live_server, tmp_path):
    db = live_server["db"]
    folder = tmp_path / "field"
    folder.mkdir()
    folder_id = workspace_folders.add_folder(db, str(folder))
    ids = []
    for index, name in enumerate(["kestrel-a.jpg", "kestrel-b.jpg"]):
        path = folder / name
        Image.new("RGB", (240, 160), (90 + index * 40, 110, 80)).save(path)
        ids.append(photo_ingest.add_photo(
            db, folder_id=folder_id, filename=name, extension=".jpg",
            file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
            width=240, height=160,
        ))
    return {"ids": ids, "folder": folder}


def _open_browse_export(page, live_server, ids):
    page.add_init_script("localStorage.setItem('vireo.library.viewSort','date')")
    page.goto(live_server["url"] + "/library")
    for pid in ids:
        page.locator(f'.lv-card[data-photo="{pid}"]').click(modifiers=["Meta"])
    page.locator("#selectionStrip").get_by_role("button", name="Export", exact=True).click()
    expect(page.locator("#exportSubmitBtn")).to_be_visible()


def _expect_toast(page, kind, summary):
    """Check the toast says ``summary``, open its notification details and
    return the full message shown there."""
    toast = page.locator(f'#toastContainer [data-type="{kind}"]')
    expect(toast.locator("span")).to_have_text(summary, timeout=15000)
    toast.get_by_role("button", name="View notification details").click()
    entry = page.locator("#notificationList details[open] p")
    expect(entry).to_have_count(1)
    return entry


def test_browse_export_reports_where_the_photos_went(live_server, page, field_photos, monkeypatch):
    import export

    revealed = []
    monkeypatch.setattr(export, "reveal_export_folders", lambda paths: revealed.append(paths) or True)
    _open_browse_export(page, live_server, field_photos["ids"])
    dest = field_photos["folder"].parent / "out"
    dest.mkdir()
    with page.expect_response(lambda r: r.url.endswith("/api/jobs/export/preflight")):
        page.locator("#exportDest").fill(str(dest))
    page.locator("#exportSubmitBtn").click()
    page.get_by_role("button", name="Start export").click()
    expect(page.locator("#viewDialog")).to_contain_text("Follow progress in Jobs")
    page.locator("#closeViewDialog").click()

    label = page.evaluate("window.VIREO_REVEAL_LABEL")
    reveal = page.locator("#toastContainer").get_by_role("button", name=label, exact=True)
    with page.expect_response("**/reveal-export"):
        reveal.click(timeout=15000)
    assert revealed == [[str(dest)]]
    details = _expect_toast(
        page, "success", "Exported 2 photos. No metadata selected.",
    )
    expect(details).to_have_text(
        f"Exported 2 photos to {dest}. Metadata: none selected (metadata-free export)"
    )
    page.reload()
    page.locator("#notificationsToggle").click()
    with page.expect_response("**/reveal-export"):
        page.locator("#notificationList").get_by_role("button", name=label, exact=True).click()
    assert revealed == [[str(dest)], [str(dest)]]


def test_reveal_can_retry_after_the_export_drive_returns(live_server, page, field_photos, monkeypatch):
    import export

    revealed = []
    monkeypatch.setattr(export, "reveal_exported_files", lambda paths: revealed.extend(paths) or True)
    _open_browse_export(page, live_server, field_photos["ids"][:1])
    dest = field_photos["folder"].parent / "out"
    dest.mkdir()
    with page.expect_response("**/api/jobs/export/preflight"):
        page.locator("#exportDest").fill(str(dest))
    page.locator("#exportSubmitBtn").click()
    page.get_by_role("button", name="Start export").click()
    expect(page.locator("#viewDialog")).to_contain_text("Follow progress in Jobs")
    page.locator("#closeViewDialog").click()
    _expect_toast(page, "success", "Exported 1 photo. No metadata selected.")

    offline = dest.rename(dest.with_name("unplugged"))
    history = page.locator("#notificationList")
    reveal = history.get_by_role("button", name=page.evaluate("window.VIREO_REVEAL_LABEL"), exact=True)
    reveal.click()
    expect(history.get_by_role("alert")).to_contain_text("missing or its drive is offline")
    expect(reveal).to_be_enabled()
    assert not revealed
    offline.rename(dest)
    with page.expect_response("**/reveal-export"):
        reveal.click()
    expect(history.get_by_role("alert")).to_have_count(0)
    assert revealed == [str(dest / "kestrel-a.jpg")]


def test_library_export_stops_when_the_original_folder_goes_offline(
    live_server, page, field_photos,
):
    _open_browse_export(page, live_server, field_photos["ids"][:1])
    folder = field_photos["folder"]
    # The drive holding the originals drops off while the modal is open.
    folder.rename(folder.parent / "unplugged")
    page.locator("#exportSubmitBtn").click()

    # Library catches the change at preflight, before an export job can start.
    expect(page.locator("#dialogError")).to_contain_text("storage changed")
    label = page.evaluate("window.VIREO_REVEAL_LABEL")
    expect(page.locator("#notificationList, #toastContainer").get_by_role("button", name=label)).to_have_count(0)
    assert not folder.exists()


def test_photo_editor_export_reports_its_outcome(live_server, page, field_photos):
    pid = field_photos["ids"][0]
    page.goto(f"{live_server['url']}/edit/{pid}")
    expect(page.locator("#editorFilename")).to_have_text("kestrel-a.jpg")
    page.locator("#exportBtn").click()
    expect(page.locator("#exportOverlay")).to_have_class("modal-overlay open")
    folder = field_photos["folder"]
    folder.rename(folder.parent / "unplugged")
    page.locator("#exportSubmitBtn").click()

    details = _expect_toast(
        page, "error", "Nothing was exported. 1 photo failed. No metadata selected.",
    )
    expect(details).to_contain_text("original folder is offline")
