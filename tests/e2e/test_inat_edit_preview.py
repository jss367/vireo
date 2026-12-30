"""Review the full frame and outgoing crop before sharing a photo."""

import json
from urllib.parse import parse_qs, urlsplit

import pytest
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.in_page_dialogs import accept_dialog

EDIT = {"crop": {"x": 0.25, "y": 0, "w": 0.5, "h": 1}, "adjustments": {"exposure": 0.3}}


@pytest.fixture
def photo(live_server, tmp_path):
    folder = tmp_path / "photos"
    folder.mkdir()
    path = folder / "bird.jpg"
    Image.new("RGB", (600, 400), color="teal").save(path)
    db = live_server["db"]
    return photo_ingest.add_photo(
        db, folder_id=workspace_folders.add_folder(db, str(folder)), filename=path.name,
        extension=".jpg", file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
        width=600, height=400,
    )


def _recipe(image):
    query = parse_qs(urlsplit(image.get_attribute("src")).query)
    return json.loads(query["recipe"][0])


@pytest.mark.parametrize("mode", ["quick", "direct"])
def test_saved_edit_shows_the_uncropped_original_and_the_outgoing_crop(live_server, page, photo, mode):
    db = live_server["db"]
    db.set_photo_edit_recipe(photo, EDIT)
    db.commit()
    page.route(f"**/api/inat/prepare/{photo}", lambda r: r.fulfill(json={**r.fetch().json(), "mode": mode}))
    page.goto(f"{live_server['url']}/inaturalist")
    page.evaluate("id => submitToInat(id)", photo)
    original = page.get_by_alt_text("Unedited full frame")
    outgoing = page.get_by_alt_text("Your saved edit preview")
    expect(page.locator(".inat-edit-label")).to_have_text("Your edits")
    expect(page.get_by_text("Keep editing", exact=True)).to_have_count(0)
    expect(page.locator("#inatAuto0")).to_have_count(0)
    assert _recipe(original) == {}
    assert _recipe(outgoing) == db.get_photo_edit_recipe(photo)
    for image in (original, outgoing):
        expect(image).to_be_visible()
        image.evaluate("img => img.decode()")
        assert image.evaluate("img => getComputedStyle(img).objectFit") == "contain"
    assert original.evaluate("img => img.naturalWidth / img.naturalHeight") == pytest.approx(1.5, abs=0.01)
    assert outgoing.evaluate("img => img.naturalWidth / img.naturalHeight") == pytest.approx(0.75, abs=0.01)
    assert outgoing.bounding_box()["height"] > original.bounding_box()["height"] * 2


def test_unedited_photo_shows_full_size_preview_in_a_short_window(live_server, page, photo):
    page.set_viewport_size({"width": 1024, "height": 670})
    page.route(f"**/api/inat/prepare/{photo}", lambda r: r.fulfill(json={"filename": "bird.jpg", "mode": "direct"}))
    page.goto(f"{live_server['url']}/library")
    page.evaluate("id => submitToInat(id)", photo)
    expect(page.locator(".inat-edit-label")).to_have_text("Original")
    expect(page.get_by_alt_text("Unedited full frame")).to_be_in_viewport(ratio=1)
    outgoing = page.get_by_alt_text("Original photo", exact=True)
    expect(outgoing).to_be_in_viewport(ratio=1)
    assert _recipe(outgoing) == {}
    expect(page.locator("#inatAuto0")).to_have_count(0)


def _automatic(page, photo, mode):
    page.route(f"**/api/inat/prepare/{photo}", lambda r: r.fulfill(json={
        "filename": "bird.jpg", "mode": mode, "publication_recipe": EDIT, "publication_token": "suggestion",
        "latitude": 30, "longitude": -100, "species_options": [
            {"species": name, "scientific_name": name, "source": "confirmed"}
            for name in ["House Finch", "Purple Finch"]
        ],
    }), times=1)


def test_continue_automatic_edit_and_return_to_observation(live_server, page, photo):
    _automatic(page, photo, "direct")
    page.route("**/api/inat/submit", lambda r: r.fulfill(json={"observation_url": "https://www.inaturalist.org/1"}))
    page.goto(f"{live_server['url']}/library?tool=inaturalist")
    page.evaluate("id => submitToInat(id)", photo)
    expect(page.locator(".inat-edit-label")).to_have_text("Automatic edits")
    page.locator("#inatSpecies0").select_option("1")
    page.locator("#inatDesc0").fill("Feeding near the trail")
    page.locator("#inatIncludeLocation0").uncheck()
    page.get_by_role("button", name="Keep editing").click()
    expect(page.locator("#exposureValue")).to_have_text("0.3")
    expect(page.locator("#saveBtn")).to_be_enabled()
    assert live_server["db"].get_photo_edit_recipe(photo) is None
    page.locator("#exposureRange").press("ArrowRight")
    with page.expect_response(f"**/api/photos/{photo}/edit-recipe") as save:
        page.locator("#saveBtn").click()
    assert save.value.ok
    assert save.value.request.post_data_json["expected_recipe"] is None
    saved = save.value.json()["recipe"]
    assert saved["crop"] == EDIT["crop"]
    assert saved["adjustments"]["exposure"] > 0.3
    page.get_by_role("button", name="Back to iNaturalist").click()
    expect(page.locator(".inat-edit-label")).to_have_text("Your edits")
    assert _recipe(page.get_by_alt_text("Your saved edit preview")) == saved
    expect(page.locator("#inatTaxon0")).to_have_value("Purple Finch")
    expect(page.locator("#inatDesc0")).to_have_value("Feeding near the trail")
    expect(page.locator("#inatIncludeLocation0")).not_to_be_checked()
    with page.expect_request("**/api/inat/submit") as submit:
        page.locator("#inatSubmitBtn").click()
    assert submit.value.post_data_json["publication_token"] != "suggestion"
    assert submit.value.post_data_json["photo_id"] == photo
    assert submit.value.post_data_json["latitude"] is None


def test_discard_editor_draft_keeps_batch_choices(live_server, page, photo):
    _automatic(page, 1, "quick")
    _automatic(page, photo, "quick")
    page.goto(f"{live_server['url']}/library")
    page.evaluate("id => submitToInatBatch([1, id])", photo)
    page.locator("#inatAuto0").uncheck()
    page.locator("#inatTab1").click()
    page.locator("#inatIncludeLocation1").uncheck()
    page.locator("#inatQuickToken").fill("private-value")
    page.get_by_role("button", name="Keep editing").click()
    expect(page.locator("#exposureValue")).to_have_text("0.3")
    assert "private-value" not in page.evaluate("JSON.stringify(sessionStorage)")
    page.get_by_role("button", name="Back to iNaturalist").click()
    accept_dialog(page)
    expect(page.locator(".inat-edit-label")).to_have_text(["Original", "Automatic edits"])
    expect(page.locator("#inatAuto0")).not_to_be_checked()
    expect(page.locator("#inatAuto1")).to_be_checked()
    expect(page.locator("#inatIncludeLocation1")).not_to_be_checked()
    assert live_server["db"].get_photo_edit_recipe(photo) is None


def test_preview_retry_and_automatic_edit_switch(live_server, page, photo):
    _automatic(page, photo, "direct")
    page.route(f"**/photos/{photo}/edit-preview?size=720*", lambda r: r.fulfill(status=503), times=1)
    page.goto(f"{live_server['url']}/library")
    page.evaluate("id => submitToInat(id)", photo)
    preview = page.locator(".inat-outgoing")
    preview.get_by_role("button", name="Preview unavailable · Retry").click()
    expect(preview).to_have_attribute("aria-busy", "false")
    expect(preview.get_by_alt_text("Automatic edit preview")).to_be_visible()
    choice = page.get_by_label("Use automatic edit")
    choice.uncheck()
    expect(page.locator(".inat-edit-label")).to_have_text("Original")
    expect(page.get_by_role("button", name="Keep editing")).to_be_hidden()
    expect(preview.get_by_alt_text("Original photo")).to_be_visible()
    assert _recipe(preview.locator("img")) == {}
    choice.check()
    expect(page.locator(".inat-edit-label")).to_have_text("Automatic edits")
    expect(page.get_by_role("button", name="Keep editing")).to_be_visible()
    expect(preview.get_by_alt_text("Automatic edit preview")).to_be_visible()
    assert _recipe(preview.locator("img")) == EDIT


def test_automatic_draft_cannot_replace_an_edit_saved_elsewhere(live_server, page, photo):
    _automatic(page, photo, "direct")
    page.goto(f"{live_server['url']}/library")
    page.evaluate("id => submitToInat(id)", photo)
    page.get_by_role("button", name="Keep editing").click()
    expect(page.locator("#exposureValue")).to_have_text("0.3")
    db = live_server["db"]
    db.set_photo_edit_recipe(photo, {"adjustments": {"exposure": -1}})
    db.commit()
    page.locator("#saveBtn").click()
    expect(page.locator("#editorStatus")).to_contain_text("This photo's edit changed")
    assert db.get_photo_edit_recipe(photo)["adjustments"]["exposure"] == -1
    page.get_by_role("button", name="Back to iNaturalist").click()
    accept_dialog(page)
    expect(page.locator(".inat-edit-label")).to_have_text("Your edits")
    assert _recipe(page.get_by_alt_text("Your saved edit preview")) == db.get_photo_edit_recipe(photo)
