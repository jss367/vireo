"""A region the detector labeled person or vehicle can be kept as an animal in one click."""
from PIL import Image
from playwright.sync_api import expect
from services import detection_store, photo_ingest, workspace_folders

from e2e.module_pages import import_page_modules

NOTE = (
    "[person_vehicle_only] 1 photo has no subject because the detector found only "
    "a person or vehicle in it. It was not checked for an animal, because iNat21 "
    "cannot run that check."
)


def _person_only_photo(db, tmp_path):
    folder_path = tmp_path / "toucans"
    folder_path.mkdir()
    path = folder_path / "toucan.jpg"
    Image.new("RGB", (640, 400), (80, 110, 90)).save(path)
    folder = workspace_folders.add_folder(db, str(folder_path))
    photo = photo_ingest.add_photo(
        db, folder, path.name, extension=".jpg", file_size=path.stat().st_size,
        file_mtime=path.stat().st_mtime, width=640, height=400,
    )
    (region,) = detection_store.write_detection_batch(db, photo, "megadetector-v6", [
        {"box": {"x": .1, "y": .2, "w": .5, "h": .6}, "confidence": .44, "category": "person"},
    ])
    db.commit()
    return photo, region


def _open_subjects(page, photo):
    page.evaluate("pid => openLightbox(pid, 'toucan.jpg')", photo)
    expect(page.locator("#lightboxSubjects")).to_be_visible()
    if not page.locator("#lightboxSubjectTools").evaluate("el => el.open"):
        page.locator("#lightboxSubjectSummary").click()


def test_keep_a_person_region_as_an_animal_and_undo(live_server, page, tmp_path):
    db = live_server["db"]
    photo, region = _person_only_photo(db, tmp_path)
    page.goto(live_server["url"] + "/browse")
    _open_subjects(page, photo)

    expect(page.locator("#lightboxSubjectSummary")).to_have_text("Subjects (0) · 1 person/vehicle")
    unkept = page.locator("#lightboxSubjectUnkept")
    expect(unkept).to_contain_text("The detector labeled these regions person or vehicle, so they are not subjects:")
    expect(unkept).to_contain_text("person · 44% · not checked for an animal")
    expect(page.locator("#lightboxSubjectStatus")).to_contain_text(
        'The detector found only a person or vehicle here. If one of those regions holds an animal, choose "This is an animal".',
    )
    page.wait_for_function(
        "(() => { const img = document.querySelector('#lightboxSubjectUnkept img');"
        " return img && img.complete && img.naturalWidth > 0; })()",
    )

    unkept.get_by_role("button", name="This is an animal").click()
    expect(page.locator('#toastContainer [data-type="success"]')).to_contain_text(
        "Region kept as an animal subject. Run Process on this photo to identify it "
        "and measure its mask and quality. Undo returns it to the detector's label.",
    )
    expect(page.locator(".lb-subject-card")).to_have_count(1)
    expect(unkept).to_be_empty()
    expect(page.locator("#lightboxSubjectSummary")).to_have_text("Subjects (1)")
    details = page.locator("#lightboxSubjectDetails")
    expect(details).to_contain_text("Detector region labeled person, kept because you marked it as an animal")
    expect(details).to_contain_text(
        "Not identified yet. Run Process on this photo to identify this region and measure its mask and quality.",
    )
    assert db.detections.row(region)["category"] == "animal"

    page.locator("#lightboxImg").click(button="right")
    page.locator(".vireo-ctx-item", has_text="Show processing steps").click()
    expect(page.locator("#pipelineContent")).to_contain_text(
        "megadetector-v6 44% as person, kept: you marked it as an animal",
    )

    # One Undo step returns the region to the detector's label.
    assert page.request.post(live_server["url"] + "/api/undo").ok
    assert db.detections.row(region)["category"] == "person"
    page.goto(live_server["url"] + "/browse")
    _open_subjects(page, photo)
    expect(page.locator("#lightboxSubjectUnkept")).to_contain_text("person · 44% · not checked for an animal")
    expect(page.locator(".lb-subject-card")).to_have_count(0)


REMOVED = (
    "Removed 2 unreviewed species predictions from this region, which is no longer an "
    "animal subject. Keeping it as an animal again does not bring them back: run "
    "Process to identify it."
)


def _classify(db, region):
    """What a Process run stores for a kept region."""
    db.predictions.add(region, "Toco Toucan", 0.8, "BioCLIP", labels_fingerprint="fp1")
    db.predictions.add(
        region, "Keel-billed Toucan", 0.1, "BioCLIP", labels_fingerprint="fp1", status="alternative",
    )
    db.model_runs.record_classifier_run(region, "BioCLIP", "fp1", 2)
    db.commit()


def test_taking_a_keep_back_says_its_predictions_were_removed(live_server, page, tmp_path):
    db = live_server["db"]
    photo, region = _person_only_photo(db, tmp_path)
    page.goto(live_server["url"] + "/browse")
    _open_subjects(page, photo)
    unkept = page.locator("#lightboxSubjectUnkept")

    unkept.get_by_role("button", name="This is an animal").click()
    expect(page.locator(".lb-subject-card")).to_have_count(1)
    _classify(db, region)
    # The Undo button follows the keep at once; it sits behind the lightbox.
    expect(page.locator("#historyUndoBtn")).to_be_enabled()
    page.keyboard.press("Escape")
    expect(page.locator("#lightboxOverlay")).to_be_hidden()
    page.locator("#historyUndoBtn").click()
    expect(page.locator('#toastContainer [data-type="info"]')).to_contain_text(REMOVED)
    # The removal toast precedes the end of Undo, which blocks new verdicts.
    expect(page.locator("#historyRedoBtn")).to_be_enabled()
    _open_subjects(page, photo)
    expect(unkept).to_contain_text("person · 44%")
    assert db.predictions.id_for_key(region, "BioCLIP", "fp1", "Toco Toucan") is None

    # Rejecting a kept region withdraws the keep too.
    unkept.get_by_role("button", name="This is an animal").click()
    expect(page.locator(".lb-subject-card")).to_have_count(1)
    _classify(db, region)
    page.locator("#toastContainer").evaluate("el => el.replaceChildren()")
    page.locator(".lb-subject-item .lb-subject-reject").click()
    expect(page.locator('#toastContainer [data-type="success"]')).to_contain_text(
        "Region rejected as not an animal. Undo restores it.",
    )
    expect(page.locator('#toastContainer [data-type="info"]')).to_contain_text(REMOVED)
    assert db.predictions.id_for_key(region, "BioCLIP", "fp1", "Toco Toucan") is None


def test_process_note_links_to_the_photos_in_browse(live_server, page, tmp_path):
    db = live_server["db"]
    photo, _region = _person_only_photo(db, tmp_path)
    page.goto(live_server["url"] + "/pipeline")
    import_page_modules(page, "pipeline", ["progress"])

    page.evaluate("pageModules.progress._showPipelineNotes(['[taxonomy] ran without the taxonomy'], true)")
    expect(page.locator("#pipelineNoteBanner")).to_be_visible()
    expect(page.locator("#pipelineNotePersonVehicleLink")).to_be_hidden()

    page.evaluate("note => pageModules.progress._showPipelineNotes([note], true)", NOTE)
    expect(page.locator("#pipelineNoteText")).to_have_text(NOTE.removeprefix("[person_vehicle_only] "))
    link = page.locator("#pipelineNotePersonVehicleLink")
    expect(link).to_have_text("Show photos with only a person or vehicle region in Browse →")
    link.click()
    page.wait_for_url("**/browse?filters=*")
    # Browse reports the workspace's total before the filter from the link is
    # applied, so the count is read once it has settled.
    expect(page.locator(".vf-total strong")).to_have_text("1")
    expect(page.locator(".vf-chips")).to_contain_text("Only a person or vehicle region")
    expect(page.locator(f'.grid-card[data-id="{photo}"]')).to_be_visible()
