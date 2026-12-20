"""Highlights names what it could not decide.

A photo whose classifier is split between two species sits in a row titled
with both, and one button labels the whole row. Photos with a lone weak
guess and photos with no guess each get their own row.
"""
import re

import pytest
from playwright.sync_api import expect
from services import photo_ingest

from e2e.module_pages import expose_page_modules

SOCIAL, RUSTY = "Social Flycatcher", "Rusty-margined Flycatcher"


def _photo(db, folder_id, name, guesses):
    pid = photo_ingest.add_photo(
        db, folder_id=folder_id, filename=name, extension=".jpg",
        file_size=1000, file_mtime=1.0, timestamp="2024-03-10T08:03:00",
    )
    db.conn.execute("UPDATE photos SET quality_score = 0.7 WHERE id = ?", (pid,))
    if not guesses:
        db.commit()
        return pid
    det_id = db.detections.save(
        pid,
        [{"box": {"x": 0.1, "y": 0.1, "w": 0.5, "h": 0.5}, "confidence": 0.95, "category": "animal"}],
        detector_model="test-detector",
    )[0]
    for rank, (species, confidence) in enumerate(guesses):
        db.predictions.add(
            detection_id=det_id, species=species, confidence=confidence, model="BioCLIP-2",
            status="pending" if rank == 0 else "alternative",
        )
    db.commit()
    return pid


def _row(page, title):
    return page.locator("section.bucket").filter(
        has=page.locator(".bucket-title", has_text=title),
    )


def test_a_row_between_two_species_is_labeled_in_one_click(live_server, page):
    db = live_server["db"]
    folder_id = live_server["data"]["folders"][0]
    pair_ids = [
        _photo(db, folder_id, "split-a.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)]),
        _photo(db, folder_id, "split-b.jpg", [(RUSTY, 0.6), (SOCIAL, 0.2)]),
    ]
    _photo(db, folder_id, "weak.jpg", [("Limpkin", 0.4)])
    _photo(db, folder_id, "no-animal.jpg", [])
    # A sure guess for the whole frame, beside a region Vireo has no guess
    # for: no confidence setting gives it a species row.
    beside = _photo(db, folder_id, "beside.jpg", [])
    db.detections.save(
        beside, [{"box": {"x": 0.2, "y": 0.2, "w": 0.3, "h": 0.3}, "confidence": 0.9, "category": "animal"}],
        detector_model="test-detector",
    )
    whole = db.detections.save(
        beside, [{"box": {"x": 0, "y": 0, "w": 1, "h": 1}, "confidence": 0, "category": "animal"}],
        detector_model="full-image",
    )[0]
    db.predictions.add(detection_id=whole, species="Hoatzin", confidence=0.95, model="BioCLIP-2")
    db.commit()

    page.goto(f"{live_server['url']}/highlights")
    expose_page_modules(page, "highlights", "highlightsState")

    pair = _row(page, f"Can't decide: {RUSTY} or {SOCIAL}")
    expect(pair).to_have_count(1)
    expect(pair.locator(".bucket-meta")).to_contain_text("2 photos")
    expect(pair.locator(".bucket-meta")).to_contain_text("the two relative scores add up to 80% on average")
    expect(pair.locator(".card-chip.burst")).to_have_text("+1 in burst")
    pair.locator(".bucket-expand").click()
    expect(pair.locator(".burst-mates-divider")).to_contain_text("1 photo")
    # Each card's two confidences run in the title's species order.
    expect(pair.locator(".highlights-card .card-chip.conf")).to_have_text(["30% · 50%", "60% · 20%"])

    weak = _row(page, "Guesses below the minimum score")
    expect(weak.locator(".bucket-meta")).to_contain_text("the guess for each is under 70%")
    expect(weak.locator(".bucket-decision")).to_contain_text("1 has only a top guess stored")
    expect(weak.locator(".highlights-card .card-chip")).to_have_text(["Limpkin 40%"])
    expect(_row(page, "No species guess").locator(".card-filename")).to_have_text(["no-animal.jpg"])
    set_aside = _row(page, "Guesses Vireo set aside")
    expect(set_aside.locator(".card-filename")).to_have_text(["beside.jpg"])
    expect(set_aside.locator(".bucket-meta")).to_contain_text("lowering the minimum score cannot give it a species row")
    expect(set_aside.locator(".card-chip.conf")).to_have_attribute(
        "title", re.compile("has no guess for it.*Hoatzin at 95%"),
    )

    # Labeling the collapsed row still includes the hidden frame.
    pair.locator(".bucket-expand").click()
    expect(pair.locator(".highlights-card")).to_have_count(1)
    pair.get_by_role("button", name=f"Label all 2 {SOCIAL}").click()

    labeled = _row(page, SOCIAL).filter(has_not=page.locator(".bucket-title", has_text="Can't decide"))
    expect(labeled.locator(".bucket-meta")).to_contain_text("2 photos")
    expect(_row(page, "Can't decide")).to_have_count(0)
    expect(page.locator(".notification-toast").filter(has_text=f"Labeled 2 photos {SOCIAL}")).to_have_count(1)
    for pid in pair_ids:
        assert {kw["name"] for kw in db.photo_keywords.get_for_photo(pid)} == {SOCIAL}

    # The whole row was one step.
    page.locator("#historyUndoBtn").click()
    expect(_row(page, f"Can't decide: {RUSTY} or {SOCIAL}").locator(".bucket-meta")).to_contain_text("2 photos")
    for pid in pair_ids:
        assert db.photo_keywords.get_for_photo(pid) == []


@pytest.mark.parametrize(("title", "guesses"), [
    ("Guesses below the minimum score", [("Limpkin", 0.4)]),
    ("No species guess", []),
])
def test_unidentified_burst_follows_expansion_picks_and_rejects(live_server, page, title, guesses):
    db = live_server["db"]
    folder = live_server["data"]["folders"][0]
    first, second = [_photo(db, folder, f"burst-{i}.jpg", guesses) for i in (1, 2)]
    page.goto(f"{live_server['url']}/highlights")
    row = _row(page, title)
    expect(row.locator(".card-filename")).to_have_text(["burst-1.jpg"])
    expect(row.locator(".card-chip.burst")).to_have_text("+1 in burst")
    visible = "() => import('/static/highlights/save.js').then(m => m.collectVisiblePhotoIds())"
    saved = page.evaluate(visible)
    assert first in saved and second not in saved

    row.locator(".bucket-expand").click()
    expect(row.locator(".card-filename")).to_have_text(["burst-1.jpg", "burst-2.jpg"])
    assert second in page.evaluate(visible)
    row.locator(f'[data-photo-id="{second}"].highlights-card').click()
    expect(page.locator("#lightboxFilename")).to_contain_text("burst-2.jpg")
    page.keyboard.press("p")
    page.keyboard.press("Escape")
    expect(row.locator(".card-filename")).to_have_text(["burst-2.jpg", "burst-1.jpg"])
    row.locator(".bucket-expand").click()
    expect(row.locator(".card-filename")).to_have_text(["burst-2.jpg"])

    row.locator(".highlights-card").click()
    expect(page.locator("#lightboxFilename")).to_contain_text("burst-2.jpg")
    page.keyboard.press("x")
    page.keyboard.press("Escape")
    expect(row.locator(".card-filename")).to_have_text(["burst-1.jpg"])
    expect(row.locator(".bucket-meta")).to_contain_text("1 photo")
    expect(row.locator(".card-chip.burst")).to_have_count(0)
    expect(row.locator(".bucket-expand")).to_have_count(0)


def test_rejecting_the_only_loaded_card_fetches_the_next_burst_frame(live_server, page):
    db = live_server["db"]
    folder = live_server["data"]["folders"][0]
    _photo(db, folder, "first.jpg", [])
    _photo(db, folder, "second.jpg", [])
    page.route("**/api/highlights?*", lambda route: route.continue_(
        url=re.sub(r"limit_per_bucket=\d+", "limit_per_bucket=1", route.request.url),
    ))
    page.goto(f"{live_server['url']}/highlights")
    row = _row(page, "No species guess")
    expect(row.locator(".card-chip.burst")).to_have_text("+1 in burst")
    row.locator(".highlights-card").click()
    expect(page.locator("#lightboxFilename")).to_contain_text("first.jpg")
    page.keyboard.press("x")
    page.keyboard.press("Escape")
    expect(row.locator(".card-filename")).to_have_text(["second.jpg"])
    expect(row.locator(".bucket-expand")).to_have_count(0)


def test_species_score_threshold_shows_percent_and_sends_ratio(live_server, page):
    page.goto(f"{live_server['url']}/highlights")
    expect(page.locator("#confidenceValue")).to_have_text("70%")
    slider = page.get_by_label("Min relative species score")
    with page.expect_request(lambda r: "/api/highlights?" in r.url and "confidence_threshold=0.75" in r.url):
        slider.press("ArrowRight")
    expect(page.locator("#confidenceValue")).to_have_text("75%")
    expect(page.locator("#qualityValue")).to_have_text("0.00")
