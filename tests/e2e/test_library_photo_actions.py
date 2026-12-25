"""The Library viewer keeps the photographer on the chosen frame and view."""

import re

import pytest
from PIL import Image
from playwright.sync_api import expect
from services import keyword_tagging, photo_ingest, species_choices, workspace_folders


def _add_frame(live_server, tmp_path, name="hawk1.jpg"):
    db = live_server["db"]
    # The catalog already has a hawk1.jpg in another folder.
    path = tmp_path / name
    if path.suffix == ".dng":
        from vireo.tests.test_raw_precision import write_dng

        write_dng(path)
        width, height = 512, 64
    else:
        width, height = 600, 400
        Image.new("RGB", (width, height), (80, 120, 160)).save(path)
    folder = workspace_folders.add_folder(db, str(tmp_path))
    pid = photo_ingest.add_photo(
        db, folder_id=folder, filename=path.name, extension=path.suffix,
        file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
        width=width, height=height, timestamp="2025-12-15T12:46:27",
    )
    with db.transaction():
        keyword_tagging.tag_photo(db, pid, db.keywords.add("Red-tailed Hawk", is_species=True))
    return pid


@pytest.mark.parametrize("name", ["hawk1.jpg", "hawk1.dng"])
def test_edit_crop_and_return_to_exact_library_photo(live_server, page, tmp_path, name):
    pid = _add_frame(live_server, tmp_path, name)
    db = live_server["db"]
    with db.transaction():
        species_choices.choose_best(db, "Red-tailed Hawk", pid)
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(6)
    page.locator("#findPhotos").fill("hawk1")
    page.locator("#findPhotos").press("Enter")
    expect(page.locator(".lv-card")).to_have_count(2)
    card = page.locator(f'.lv-card[data-photo="{pid}"]')
    card.get_by_role("checkbox").check()
    old_thumbnail = card.locator("img").get_attribute("data-thumbnail-src")
    assert old_thumbnail
    card.locator("button").first.click()
    panel = page.locator("#dialogBody")
    panel.get_by_role("button", name="Edit photo").click()
    expect(page).to_have_url(live_server["url"] + f"/edit/{pid}")
    expect(page.locator("#editorFilename")).to_have_text(name)
    page.wait_for_function('document.getElementById("editorImg").naturalWidth > 0')
    page.locator("#cropW").fill("65")
    page.locator("#cropW").press("Tab")
    with page.expect_response(lambda r: r.url.endswith(f"/photos/{pid}/edit-recipe") and r.request.method == "PUT") as save:
        page.locator("#saveBtn").click()
    assert save.value.ok
    expect(page.locator("#saveBtn")).to_be_disabled()
    with page.expect_response("**/api/library/resolve") as returning:
        page.get_by_role("button", name="Back", exact=True).click()
    assert returning.value.ok, (returning.value.text(), returning.value.request.post_data, page.url)
    expect(panel.locator(".lv-photo-title")).to_have_attribute("data-photo-id", str(pid))
    expect(panel).to_contain_text("2025-12-15")
    expect(panel.get_by_role("combobox", name="Compare highlights in")).to_have_value("view")
    expect(page.locator(".lv-card")).to_have_count(2)
    expect(card.locator("img")).not_to_have_attribute("data-thumbnail-src", old_thumbnail)
    expect(card.get_by_role("checkbox")).to_be_checked()
    expect(panel.locator(".lv-highlights")).to_contain_text("Highlight 1 of 1 · Best")
    assert species_choices.ranked_in_scope(db, "Red-tailed Hawk") == [pid]
    assert db.get_photo_edit_recipe(pid)["crop"]["w"] == 0.65
    assert db.get_photo_edit_recipe(live_server["data"]["photos"][0]) is None


def test_change_highlight_order_and_refresh_group(live_server, page, tmp_path):
    pid = _add_frame(live_server, tmp_path)
    db = live_server["db"]
    old = live_server["data"]["photos"][0]
    with db.transaction():
        species_choices.choose_best(db, "Red-tailed Hawk", old)
    page.goto(live_server["url"] + "/library")
    page.locator(f'.lv-card[data-photo="{pid}"] button').first.click()
    controls = page.locator(".lv-highlights")
    controls.get_by_role("button", name="Add to Highlights").click()
    expect(controls).to_contain_text("Highlight 2 of 2")
    controls.get_by_text("View highlights (2)").click()
    strip = controls.locator(".lv-highlight-strip button")
    expect(strip).to_have_count(2)
    expect(strip.first.locator("img")).to_have_attribute("data-thumbnail-src", re.compile(rf"/{old}/thumbnail"))
    # Thumbnails load only near the visible part of the viewer.
    strip.first.scroll_into_view_if_needed()
    expect(strip.first.locator("img")).to_have_attribute("src", re.compile(r"^blob:"))
    expect(strip.last).to_have_attribute("aria-current", "true")
    controls.get_by_role("button", name="Move up").click()
    expect(strip.first).to_have_attribute("aria-current", "true")
    expect(strip.first.locator("img")).to_have_attribute("data-thumbnail-src", re.compile(rf"/{pid}/thumbnail"))
    expect(controls).to_contain_text("Highlight 1 of 2")
    controls.get_by_role("button", name="Move down").click()
    expect(controls).to_contain_text("Highlight 2 of 2")
    controls.get_by_role("button", name="Make best").click()
    expect(controls).to_contain_text("Highlight 1 of 2")
    strip.last.click()
    expect(page.locator(".lv-photo-title")).to_have_attribute("data-photo-id", str(old))
    expect(strip.last).to_have_attribute("aria-current", "true")
    expect(strip.first).to_be_visible()
    page.locator("#closeViewDialog").click()
    page.goto(live_server["url"] + "/library?tool=highlights")
    group = page.locator(".lv-card").filter(has_text="Red-tailed Hawk")
    expect(group).to_have_attribute("data-photo", str(pid))
    group.locator("button").first.click()
    controls.get_by_role("button", name="Remove from Highlights").click()
    expect(controls).to_contain_text("Removed from Highlights")
    page.locator("#closeViewDialog").click()
    expect(group).to_have_attribute("data-photo", str(old))


def test_choose_an_editable_copy_but_keep_snapshots_read_only(live_server, page, tmp_path):
    pid = _add_frame(live_server, tmp_path)
    db = live_server["db"]
    with db.transaction():
        copy = db.photo_versions.create(pid, {}, "Closer")
        db.photo_versions.create(pid, {}, "Before", kind="snapshot")
    page.goto(live_server["url"] + "/library")
    page.locator(f'.lv-card[data-photo="{pid}"] button').first.click()
    versions = page.locator("#dialogBody").get_by_role("combobox", name="Version")
    versions.select_option(label="Before")
    expect(page.get_by_role("button", name="Edit photo", exact=True)).to_be_disabled()
    versions.select_option(label="Closer")
    page.get_by_role("button", name="Edit copy", exact=True).click()
    expect(page).to_have_url(re.compile(rf"/edit/{pid}\?version={copy['id']}$"))
    expect(page.locator("#editorSubhead")).to_contain_text("Closer")


def test_choose_the_species_and_comparison_scope(live_server, page, tmp_path):
    pid = _add_frame(live_server, tmp_path)
    db = live_server["db"]
    old = live_server["data"]["photos"][0]
    with db.transaction():
        keyword_tagging.tag_photo(db, pid, db.keywords.add("American Robin", is_species=True))
        species_choices.choose_best(db, "Red-tailed Hawk", old)
    page.goto(live_server["url"] + "/library")
    frame = page.locator(f'.lv-card[data-photo="{pid}"] button').first
    frame.click()
    page.get_by_role("button", name="Narrow to 2025-12-15").click()
    expect(page.locator(".lv-card")).to_have_count(1)
    frame.click()
    controls = page.locator(".lv-highlights")
    controls.get_by_role("combobox", name="Species").select_option(label="Red-tailed Hawk")
    compare = controls.get_by_role("combobox", name="Compare highlights in")
    expect(compare).to_have_value("view")
    controls.get_by_role("button", name="Make best").click()
    expect(controls).to_contain_text("Highlight 1 of 1")
    expect(controls).to_contain_text("Choose All photos to compare with 1 more highlight.")
    compare.select_option("library")
    expect(controls).to_contain_text("Tied for best")
    controls.get_by_text("View highlights (2)").click()
    expect(controls.get_by_role("button", name=re.compile("Outside this view"))).to_be_disabled()
    controls.get_by_role("button", name="Make best").click()
    expect(controls).to_contain_text("Highlight 1 of 2 · Best")
    assert species_choices.ranked_in_scope(db, "Red-tailed Hawk") == [pid, old]
    assert species_choices.ranked_in_scope(db, "American Robin") == []
    page.get_by_role("button", name="Edit photo", exact=True).click()
    expect(page.locator("#editorFilename")).to_have_text("hawk1.jpg")
    page.get_by_role("button", name="Back", exact=True).click()
    expect(compare).to_have_value("library")
    expect(controls.get_by_role("combobox", name="Species")).to_have_value("Red-tailed Hawk")
    expect(controls.locator(".lv-highlight-strip")).to_be_visible()
    page.keyboard.press("ControlOrMeta+z")
    expect(controls).to_contain_text("Tied for best")
    expect(compare).to_have_value("library")
    page.keyboard.press("ControlOrMeta+Shift+z")
    expect(controls).to_contain_text("Highlight 1 of 2 · Best")
    page.goto(live_server["url"] + "/library?tool=highlights")
    page.locator(".lv-card").filter(has_text="Red-tailed Hawk").locator("button").first.click()
    expect(controls.get_by_role("combobox", name="Species")).to_have_value("Red-tailed Hawk")
