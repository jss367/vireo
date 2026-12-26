"""Library actions keep the view and explicitly checked photos throughout a task."""

from PIL import Image
from playwright.sync_api import expect


def _checked(live_server, page):
    page.set_default_timeout(6000)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    for card in (cards.first, cards.last):
        card.locator("input").check()
    return [int(card.get_attribute("data-photo")) for card in (cards.first, cards.last)]


def _action(page, label):
    page.locator("#actionMenu").click()
    page.get_by_role("menuitem", name=label, exact=True).click()
    return page.locator("#dialogBody")


def _open_tool(page, name):
    page.locator("#navOverflowBtn").click()
    page.locator("#navPageResults button", has_text=name).first.click()


def test_switching_tools_retains_checks_and_revalidates_on_back(live_server, page):
    ids = _checked(live_server, page)
    _open_tool(page, "Dashboard")
    expect(page.locator("#viewResults tbody")).not_to_have_count(0)
    expect(page.locator("#selectedCount")).to_have_text("2")
    with page.expect_request("**/api/library/preview") as preview:
        _action(page, "Export…")
    assert preview.value.post_data_json["selection"] == ids
    page.locator("#closeViewDialog").click()
    page.go_back()
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    _open_tool(page, "Dashboard")
    page.locator("#clearSelection").click()
    expect(page.locator("#selectedCount")).to_be_hidden()
    _open_tool(page, "Browse")
    expect(page.locator(".lv-card")).to_have_count(5)
    expect(page.locator(".lv-card input:checked")).to_have_count(0)


def test_inspector_loads_searchable_metadata_and_histogram_on_demand(live_server, page, tmp_path):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("""UPDATE photos SET camera_model='Field camera', iso=1250,
            exif_data='{"EXIF":{"WhiteBalance":"Manual","ExposureMode":"Auto"}}'""")
    thumb = tmp_path / "black.jpg"
    Image.new("RGB", (120, 100), "black").save(thumb)
    page.route("**/api/library/media/*/*/thumbnail*", lambda route: route.fulfill(path=thumb))
    reads = []
    page.on("request", lambda r: reads.append(r.post_data_json["metadata_id"]) if
            r.url.endswith("/api/library/inspector") and "metadata_id" in r.post_data_json else None)
    ids = _checked(live_server, page)
    page.locator(".lv-card input").last.uncheck()
    inspector = page.locator("#libraryInspector")
    expect(inspector.locator(".li-file")).to_contain_text("Field camera")
    expect(inspector.locator(".li-file")).to_contain_text("ISO 1250")
    inspector.get_by_text("Histogram", exact=True).click()
    expect(inspector.locator(".lv-histogram small")).to_contain_text("Near black ~100.0%")
    assert not reads
    inspector.get_by_text("Metadata and XMP", exact=True).click()
    inspector.get_by_label("Search metadata").fill("manual")
    expect(inspector.locator(".li-embedded")).to_contain_text("WhiteBalance")
    expect(inspector.locator(".li-embedded")).not_to_contain_text("ExposureMode")
    expect(inspector.locator(".li-sidecar")).to_contain_text("No sidecar found")
    assert reads == [ids[0]]


def test_capture_time_reviews_the_exact_changes_and_rejects_stale_preview(live_server, page):
    ids = _checked(live_server, page)
    panel = _action(page, "Adjust capture time…")
    panel.get_by_label("Correction").select_option("set_offset")
    panel.get_by_label("UTC offset").fill("-03:00")
    panel.get_by_role("button", name="Preview changes").click()
    expect(panel.locator("tbody")).to_contain_text("-03:00")
    apply = panel.get_by_role("button", name="Apply to 2 photos")
    expect(apply).to_be_visible()
    panel.get_by_label("Shift in minutes").fill("60")
    expect(apply).to_have_count(0)
    with page.expect_response("**/api/capture-time/preview") as preview:
        panel.get_by_role("button", name="Preview changes").click()
    expect(panel.locator("tbody")).to_contain_text("11:01:00")
    # Another window has changed a photo since the user saw the preview.
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2025-06-01T08:00:00' WHERE id=?", (ids[0],))
    with page.expect_response("**/api/jobs/capture-time") as job:
        apply.click()
    assert job.value.request.post_data_json == {
        "mode": "set_offset", "shift_minutes": 60, "target_offset": "-03:00", "keep_backups": False,
        "photo_ids": ids, "expected_state": preview.value.json()["expected_state"],
    }
    assert job.value.status == 409
    expect(apply).to_have_count(0)
    expect(page.locator("#dialogError")).to_contain_text("Review the photos again")


def test_batch_editor_and_collection_use_the_same_checked_targets(live_server, page):
    db = live_server["db"]
    with db.transaction():
        collection = db.collections.add("Field trip", '[{"field":"photo_ids","value":[2]}]')
    ids = _checked(live_server, page)
    _action(page, "Edit selected photos…")
    editor = page.locator("dialog.development-dialog")
    field = editor.get_by_label("Numeric adjustment value")
    expect(field).to_be_enabled()
    with page.expect_request("**/api/photos/edit-recipe/apply") as apply:
        field.fill("0.3")
        field.press("Tab")
    assert apply.value.post_data_json["photo_ids"] == ids
    assert apply.value.post_data_json["require_editable"]
    expect(editor.get_by_role("status")).to_have_text("Updated 2 photos.")
    editor.get_by_role("button", name="Done").click()
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
    panel = _action(page, "Add to collection…")
    panel.get_by_label("Collection", exact=True).select_option(label="Field trip")
    panel.get_by_role("button", name="Add to collection", exact=True).click()
    expect(page.locator("#viewDialog")).to_be_hidden()
    assert sorted(db.collections.get_photo_ids(collection)) == sorted([2, *ids])
    expect(page.locator(".lv-card input:checked")).to_have_count(2)
