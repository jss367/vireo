"""The same history follows a photo through the Library, Browse, and Edit."""

import json

from PIL import Image
from playwright.sync_api import expect

from e2e.library_filters import add_filter
from vireo.tests.wait import wait_for_job_via_runner


def test_export_from_editor_then_reuse_and_relink(live_server, page, tmp_path):
    page.set_default_timeout(7500)
    root = live_server["url"]
    pid = live_server["data"]["photos"][0]
    db = live_server["db"]
    source = tmp_path / "source"
    source.mkdir()
    Image.new("RGB", (120, 80), "green").save(source / "hawk1.jpg")
    with db.transaction():
        db.conn.execute(
            "UPDATE folders SET path=? WHERE id=?", (str(source), live_server["data"]["folders"][0])
        )

    dest = tmp_path / "exports"
    settings = {
        "destination": str(dest),
        "quality": 78,
        "format": "jpg",
        "naming_template": "{date}/{original}",
        "export_to_subfolder": False,
        "subfolder_name": "exported",
        "max_size": None,
        "reveal_after_export": False,
        "metadata_fields": [],
    }
    page.route(
        "**/api/export/presets",
        lambda route: route.fulfill(json={"presets": [{"name": "Main", "settings": settings}]}),
    )
    page.goto(f"{root}/edit/{pid}")
    history = page.locator(".export-history")
    trigger = page.get_by_role("button", name="Publication history")
    viewport = page.viewport_size
    page.set_viewport_size({"width": 390, "height": 840})
    trigger.click()
    expect(history).to_be_visible()
    box = history.bounding_box()
    assert box["x"] >= 0 and box["x"] + box["width"] <= 390
    page.keyboard.press("Escape")
    expect(history).to_be_hidden()
    page.set_viewport_size(viewport)
    trigger.click()
    expect(history).to_contain_text("No recorded publications")
    page.locator("#exportBtn").click()
    expect(history).to_be_hidden()
    page.locator("#exportPreset").select_option("saved:Main")
    page.locator("#exportSubmitBtn").click()
    trigger.click()
    expect(history.locator(".eh-path")).to_contain_text("hawk1.jpg", timeout=15000)
    expect(history).to_contain_text("120 × 80")
    expect(history).to_contain_text("Main")
    history.get_by_text("Re-export…").click()
    expect(history).to_be_hidden()
    expect(page.locator("#exportPreset")).to_have_value("saved:Main")
    page.locator("#exportOverlay [data-export-cancel]").click()
    settings["quality"] = 50
    exported = dest / "2024-03-10" / "hawk1.jpg"
    moved = exported.rename(dest / "moved.jpg")

    page.goto(f"{root}/library")
    page.locator(f'.lv-card[data-photo="{pid}"] img').dblclick()
    history.locator("summary").click()
    expect(history).to_contain_text("File unavailable")
    history.get_by_text("Locate…").click()
    history.get_by_placeholder("Full path to moved file").fill(str(moved))
    history.get_by_text("Verify and relink").click()
    expect(history.locator(".eh-path")).to_have_text(str(moved))
    history.get_by_text("Re-export…").click()
    page.get_by_role("button", name="Back to settings").click()
    expect(page.locator("#exportDest")).to_have_value(str(dest))
    expect(page.locator("#exportQuality")).to_have_value("78")
    expect(page.locator("#exportPreset")).to_have_value("custom")
    assert page.evaluate("localStorage.getItem('vireo.export.lastPreset')") == "saved:Main"
    expect(page.locator("#exportTemplate")).to_have_value("{date}/{original}")
    page.locator("#exportSubmitBtn").click()
    page.get_by_role("button", name="Start export").click()
    expect(page.locator("#dialogBody")).to_contain_text("Follow progress in Jobs")
    expect(page.locator("#toastContainer")).to_contain_text("exported", ignore_case=True,timeout=15000)
    page.locator("#closeViewDialog").click()
    page.locator(f'.lv-card[data-photo="{pid}"] img').dblclick()
    history.locator("summary").click()
    expect(history.locator("article")).to_have_count(2, timeout=15000)
    assert moved.is_file() and exported.is_file()

    page.goto(f"{root}/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    add_filter(page, "Exported")
    expect(page.locator(".lv-card")).to_have_count(1)
    page.locator(".lv-card img").dblclick()
    history.locator("summary").click()
    expect(history.locator("article")).to_have_count(2)
    # The download goes through fetch (which carries any review scope header),
    # not a plain link navigation to the API.
    expect(history.locator('a[href*="/exports?download=1"]')).to_have_count(0)
    with (
        page.expect_request(f"{root}/api/photos/{pid}/exports?download=1") as fetched,
        page.expect_download() as download,
    ):
        history.get_by_role("button", name="Download history (JSON)").click()
    assert fetched.value.resource_type == "fetch"
    assert download.value.suggested_filename == f"photo-{pid}-exports.json"
    records = json.loads(download.value.path().read_text())["exports"]
    assert [record["path"] for record in records] == [str(exported), str(moved)]
    # Downloading must leave the open panel's records and controls in place.
    expect(history.locator("article")).to_have_count(2)
    expect(history.get_by_text("Re-export…").first).to_be_visible()
    expect(history.get_by_role("button", name="Download history (JSON)")).to_be_visible()
    history.get_by_text("Re-export…").first.click()
    expect(page.locator("#dialogBody")).to_contain_text("Quality 78")
    expect(page.get_by_role("button", name="Start export")).to_be_enabled()
    expect(page.locator("#dialogBody")).to_contain_text("1 renamed")
    numbered = exported.with_name("hawk1_2.jpg")
    assert not numbered.exists()
    with page.expect_response(f"{root}/api/jobs/export") as started:
        page.get_by_role("button", name="Start export").click()
    job = wait_for_job_via_runner(live_server["app"]._job_runner, started.value.json()["job_id"])
    assert job["status"] == "completed", job
    assert numbered.is_file() and exported.is_file() and moved.is_file()
    latest = db.photo_exports.records(pid)[0]
    assert latest["path"] == str(numbered)

    page.goto(f"{root}/library?source=library")
    card = page.locator(f'.lv-card[data-photo="{pid}"]')
    expect(card).to_be_visible()
    # A pair discovered after the grid loaded must be reflected at right-click.
    with db.transaction():
        db.conn.execute(
            "UPDATE photos SET filename='hawk1.NEF', extension='.nef', companion_path='hawk1.jpg' WHERE id=?",
            (pid,),
        )
    page.evaluate("window.VIREO_REVEAL_LABEL = 'Reveal in Finder'")
    menu = page.locator(".vireo-ctx-menu")
    page.route("**/api/files/reveal", lambda route: route.fulfill(json={"ok": True}))
    page.route("**/exports/*/reveal", lambda route: route.fulfill(json={"ok": True}))
    card.click(button="right")
    expect(menu.get_by_text("Reveal in Finder", exact=True)).to_be_visible()
    expect(menu.get_by_text("Reveal latest JPEG export in Finder")).to_be_visible()
    with page.expect_request(f"{root}/api/files/reveal") as pair:
        menu.get_by_text("Reveal paired JPEG in Finder").click()
    assert pair.value.post_data_json == {"photo_id": pid, "target": "paired_jpeg"}
    card.click(button="right")
    with page.expect_request(f"{root}/api/photos/{pid}/exports/{latest['id']}/reveal"):
        menu.get_by_text("Reveal latest JPEG export in Finder").click()
    other = live_server["data"]["photos"][1]
    with page.expect_response(f"{root}/api/photos/{other}/reveal-targets"):
        page.locator(f'.lv-card[data-photo="{other}"]').click(button="right")
    expect(menu.get_by_text("Reveal in Finder", exact=True)).to_be_visible()
    expect(menu.get_by_text("JPEG in Finder")).to_have_count(0)
    expect(menu.get_by_text("JPEG Export in Finder")).to_have_count(0)
