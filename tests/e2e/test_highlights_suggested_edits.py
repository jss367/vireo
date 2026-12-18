"""Highlights shows the edits Vireo prepared and lets the user decide each one.

Opening the page starts no work: photos without a suggestion are counted and
prepared only when the user asks. A prepared suggestion shows on the card,
opens in a review dialog, and becomes the photo's edit only through Accept.
"""
import os
import re

import numpy as np
from labels_fingerprint import TOL_SENTINEL
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.module_pages import expose_page_modules

NAVIGATION_TIMEOUT_MS = 10_000
JOB_TIMEOUT_MS = 30_000


def _seed_owls(live_server, tmp_path):
    """Two scored photos of one species with real files, a located bird and
    room for a crop; returns their ids, best score first."""
    db = live_server["db"]
    folder = tmp_path / "owls"
    folder.mkdir()
    folder_id = workspace_folders.add_folder(db, str(folder), name="owls")
    ramp = np.linspace(20, 150, 800, dtype=np.uint8)
    pixels = np.stack([np.tile(ramp, (600, 1))] * 3, axis=-1)
    thumb_dir = live_server["app"].config["THUMB_CACHE_DIR"]
    owls = []
    for index, name in enumerate(["owl1.jpg", "owl2.jpg"]):
        Image.fromarray(pixels).save(folder / name, "JPEG", quality=90)
        stat = os.stat(folder / name)
        pid = photo_ingest.add_photo(
            db, folder_id=folder_id, filename=name, extension=".jpg",
            file_size=stat.st_size, file_mtime=stat.st_mtime, timestamp=f"2024-07-01T09:0{index}:00",
        )
        Image.new("RGB", (100, 100), color="green").save(os.path.join(thumb_dir, f"{pid}.jpg"))
        db.conn.execute(
            "UPDATE photos SET width = 6000, height = 4500, quality_score = ? WHERE id = ?",
            (0.9 - index * 0.1, pid),
        )
        det_ids = db.detections.save(pid, [
            {"box": {"x": .4, "y": .4, "w": .2, "h": .2}, "confidence": .95, "category": "animal"},
        ], detector_model="test-detector")
        db.predictions.add(
            detection_id=det_ids[0], species="Barred Owl", confidence=0.93,
            model="BioCLIP-2", labels_fingerprint=TOL_SENTINEL,
        )
        owls.append(pid)
    db.commit()
    return owls


def _goto_highlights(page, base_url):
    page.goto(f"{base_url}/highlights", timeout=NAVIGATION_TIMEOUT_MS)
    expose_page_modules(page, "highlights", "highlightsState")


def _owl_card(page, photo_id):
    return page.locator(f'section.bucket .highlights-card[data-photo-id="{photo_id}"]').first


def _edit_suggestion_jobs(app):
    return [job for job in app._job_runner.list_jobs() if job.get("type") == "edit-suggestions"]


def test_suggested_edits_are_prepared_on_request_then_accepted_or_discarded(
    live_server, page, tmp_path,
):
    db = live_server["db"]
    first, second = _seed_owls(live_server, tmp_path)
    _goto_highlights(page, live_server["url"])

    # Opening the page counts the photos without a suggestion and starts nothing.
    missing = page.locator("#suggestionMissingText")
    expect(missing).to_have_text(re.compile(r"top photos here have no suggested edit yet\."), timeout=5000)
    expect(page.locator("#suggestionReviewLink")).to_be_hidden()
    assert _edit_suggestion_jobs(live_server["app"]) == []
    assert db.edit_suggestions.get(first) is None

    page.locator("#suggestionPrepareBtn").click()
    review_link = page.locator("#suggestionReviewLink")
    expect(review_link).to_have_text(re.compile(r"suggested edits? to review"), timeout=JOB_TIMEOUT_MS)
    expect(_owl_card(page, first).locator(".suggestion-badge")).to_have_text("Suggested edit", timeout=JOB_TIMEOUT_MS)
    expect(_owl_card(page, second).locator(".suggestion-badge")).to_be_visible(timeout=JOB_TIMEOUT_MS)
    # The card shows the proposed frame, and nothing is the photo's edit yet.
    expect(_owl_card(page, first).locator("img.suggested")).to_have_attribute(
        "src", re.compile(rf"/api/edit-suggestions/{first}/image\?revision=.+&cropped=1"),
    )
    assert db.get_photo_edit_recipe(first) is None

    # The badge opens the review on that photo, with the crop drawn on the frame.
    _owl_card(page, first).locator(".suggestion-badge").click()
    dialog = page.locator("#suggestionModal")
    expect(dialog).to_be_visible()
    expect(page.locator("#suggestionTitle")).to_have_text("owl1.jpg")
    expect(page.locator("#suggestionCropOutline")).to_be_visible()
    expect(page.locator("#suggestionSummary")).to_contain_text("crop to")
    page.locator("#suggestionBefore").click()
    expect(page.locator("#suggestionStageLabel")).to_have_text("Before")
    expect(page.locator("#suggestionImage")).to_have_attribute("src", re.compile(rf"/photos/{first}/edit-preview"))
    page.locator("#suggestionBefore").click()

    # Accept without the crop saves the adjustments only, as the photo's edit.
    page.locator("#suggestionIncludeCrop").uncheck()
    expect(page.locator("#suggestionCropOutline")).to_be_hidden()
    page.locator("#suggestionAccept").click()
    expect(page.locator("#suggestionTitle")).to_have_text("owl2.jpg", timeout=5000)
    recipe = db.get_photo_edit_recipe(first)
    assert recipe and recipe.get("adjustments") and "crop" not in recipe

    # Discard removes the suggestion, and Undo brings it back.
    page.locator("#suggestionDiscard").click()
    expect(dialog).to_be_hidden(timeout=5000)
    assert db.edit_suggestions.get(second)["status"] == "dismissed"
    undo = page.locator("#suggestionPageUndo")
    expect(undo).to_contain_text("Discarded the suggested edit for owl2.jpg.")
    undo.get_by_role("button", name="Undo").click()
    expect(_owl_card(page, second).locator(".suggestion-badge")).to_be_visible(timeout=5000)
    assert db.edit_suggestions.get(second)["status"] == "open"
    assert db.get_photo_edit_recipe(second) is None
    expect(_owl_card(page, first).locator(".suggestion-badge")).to_have_count(0)


def test_a_late_decision_leaves_the_review_opened_meanwhile_alone(live_server, page, tmp_path):
    """A Discard that answers after its review was closed removes only the
    photo it decided, not whichever photo a newer review is showing."""
    db = live_server["db"]
    first, second = _seed_owls(live_server, tmp_path)
    _goto_highlights(page, live_server["url"])
    page.locator("#suggestionPrepareBtn").click()
    expect(_owl_card(page, first).locator(".suggestion-badge")).to_be_visible(timeout=JOB_TIMEOUT_MS)
    expect(_owl_card(page, second).locator(".suggestion-badge")).to_be_visible(timeout=JOB_TIMEOUT_MS)

    held = []
    page.route("**/api/edit-suggestions/*/discard", lambda route: held.append(route))
    _owl_card(page, first).locator(".suggestion-badge").click()
    expect(page.locator("#suggestionTitle")).to_have_text("owl1.jpg")
    page.locator("#suggestionDiscard").click()
    expect(page.locator("#suggestionDiscard")).to_be_disabled()
    page.wait_for_function("() => true")  # let the route handler record the request
    page.keyboard.press("Escape")
    expect(page.locator("#suggestionModal")).to_be_hidden()

    _owl_card(page, second).locator(".suggestion-badge").click()
    expect(page.locator("#suggestionTitle")).to_have_text("owl2.jpg")
    expect(page.locator("#suggestionPosition")).to_have_text("2 of 2")
    expect(page.locator("#suggestionDiscard")).to_be_enabled()

    assert len(held) == 1
    held[0].continue_()
    expect(page.locator("#suggestionPosition")).to_have_text("1 of 1", timeout=5000)
    expect(page.locator("#suggestionTitle")).to_have_text("owl2.jpg")
    expect(page.locator("#suggestionModal")).to_be_visible()
    assert db.edit_suggestions.get(first)["status"] == "dismissed"
    assert db.edit_suggestions.get(second)["status"] == "open"
    expect(_owl_card(page, first).locator(".suggestion-badge")).to_have_count(0)


def test_an_undone_edit_makes_the_photo_eligible_again(live_server, page, tmp_path):
    """Undo and redo change which photos can take a suggestion without
    changing the photos or flags on the page, so the status is read again."""
    db = live_server["db"]
    first, _second = _seed_owls(live_server, tmp_path)
    db.conn.execute(
        "INSERT INTO photo_edit_recipes (photo_id, recipe_json) VALUES (?, ?)",
        (first, '{"adjustments": {"exposure": 0.5}}'),
    )
    db.commit()
    statuses = []
    page.on("request", lambda request: statuses.append(request.url)
            if request.url.endswith("/api/edit-suggestions/status") else None)
    _goto_highlights(page, live_server["url"])
    expect(page.locator("#suggestionPrepareBtn")).to_be_visible(timeout=5000)
    # The fixture's own photos count as missing too, so look for this one.
    is_missing = "(id) => window.highlightsState.suggestionsMissing.includes(id)"
    assert page.evaluate(is_missing, first) is False
    reads = len(statuses)

    # The edit goes away, as an undo of it would remove it.
    db.conn.execute("DELETE FROM photo_edit_recipes WHERE photo_id = ?", (first,))
    db.commit()
    page.evaluate("async () => { await window.pageModules.loading.highlightsAfterHistoryChange(); }")
    page.wait_for_function(is_missing, arg=first, timeout=5000)
    assert len(statuses) > reads


def test_a_reload_showing_the_same_photos_keeps_the_pending_status_answer(live_server, page, tmp_path):
    """The status read is about the photos on the page. A reload that shows
    the same ones while it is in flight must still end with the line drawn."""
    _seed_owls(live_server, tmp_path)
    held, later = [], []

    def hold_first(route):
        # Hold the first status read only; any later one goes straight through.
        if held:
            later.append(route.request.post_data)
            route.continue_()
        else:
            held.append(route)

    page.route("**/api/edit-suggestions/status", hold_first)
    _goto_highlights(page, live_server["url"])
    page.wait_for_function("() => window.highlightsState.suggestionStatusKey !== null")
    first_data = page.evaluate_handle("() => window.highlightsState.currentData")
    page.evaluate("async () => { await window.pageModules.loading.loadHighlights(); }")
    assert page.evaluate("(first) => window.highlightsState.currentData !== first", first_data)
    # The reload showed the same photos, so it asked nothing new.
    assert len(held) == 1 and later == []

    expect(page.locator("#suggestionPrepareBtn")).to_be_hidden()
    held[0].continue_()
    expect(page.locator("#suggestionPrepareBtn")).to_be_visible(timeout=5000)
    expect(page.locator("#suggestionMissingText")).to_have_text(
        re.compile(r"top photos here have no suggested edit yet\."),
    )


def test_the_review_follows_a_replaced_suggestion_and_keeps_a_failed_undo(live_server, page, tmp_path):
    """The dialog decides only the suggestion it shows, keeps the keyboard
    inside it, and keeps Undo when the request behind it fails."""
    from app_paths import media_root
    from services import edit_suggestions

    db = live_server["db"]
    first, second = _seed_owls(live_server, tmp_path)
    _goto_highlights(page, live_server["url"])
    page.locator("#suggestionPrepareBtn").click()
    expect(_owl_card(page, first).locator(".suggestion-badge")).to_be_visible(timeout=JOB_TIMEOUT_MS)
    expect(_owl_card(page, second).locator(".suggestion-badge")).to_be_visible(timeout=JOB_TIMEOUT_MS)
    expect(page.locator("#suggestionJob")).to_be_hidden(timeout=JOB_TIMEOUT_MS)

    _owl_card(page, first).locator(".suggestion-badge").click()
    shown = db.edit_suggestions.get(first)["revision"]
    image = page.locator("#suggestionImage")
    expect(image).to_have_attribute("src", re.compile(shown))
    # Tab never leaves the dialog for the page behind it.
    for _ in range(14):
        page.keyboard.press("Tab")
        assert page.evaluate("() => document.getElementById('suggestionModal').contains(document.activeElement)")

    # The photo is analyzed again and its suggestion prepared again.
    db.detections.save(first, [
        {"box": {"x": .4, "y": .4, "w": .2, "h": .2}, "confidence": .95, "category": "animal"},
        {"box": {"x": .05, "y": .05, "w": .04, "h": .04}, "confidence": .6, "category": "animal"},
    ], detector_model="test-detector")
    db.commit()
    media = media_root(live_server["app"].config["THUMB_CACHE_DIR"])
    assert edit_suggestions.prepare_photo(db, first, media) in ("ready", "none")
    replaced = db.edit_suggestions.get(first)
    assert replaced["revision"] != shown
    page.evaluate("async () => { await window.pageModules.suggestions.refreshSuggestions({force: true}); }")
    if replaced["status"] == "open":
        # The dialog draws the suggestion a decision would now be about.
        expect(image).to_have_attribute("src", re.compile(replaced["revision"]))
    else:
        expect(page.locator("#suggestionTitle")).to_have_text("owl2.jpg")

    # A failed Undo keeps its button; the second try restores the suggestion.
    if page.locator("#suggestionTitle").inner_text() != "owl2.jpg":
        page.locator("#suggestionNext").click()
    expect(page.locator("#suggestionTitle")).to_have_text("owl2.jpg")
    page.locator("#suggestionDiscard").click()
    expect(page.locator("#suggestionPageUndo")).to_contain_text("owl2.jpg")
    failed = []
    page.route(
        "**/api/edit-suggestions/*/restore",
        lambda route: route.continue_() if failed else (failed.append(1), route.abort())[0],
    )
    undo = page.locator("#suggestionPageUndo").get_by_role("button", name="Undo")
    undo.evaluate("button => button.click()")
    page.wait_for_function("() => true")
    expect(undo).to_be_enabled(timeout=5000)
    assert db.edit_suggestions.get(second)["status"] == "dismissed"
    undo.evaluate("button => button.click()")
    expect(_owl_card(page, second).locator(".suggestion-badge")).to_be_visible(timeout=5000)
    assert db.edit_suggestions.get(second)["status"] == "open"
