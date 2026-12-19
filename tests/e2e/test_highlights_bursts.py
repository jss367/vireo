"""Highlights shows each burst once before a row is expanded.

Two of the three park hawks are a second apart, so they are one burst. The
row shows the better of them with a count, then the third hawk; expanding it
shows the other frame under its own divider.
"""
from playwright.sync_api import expect
from services.species_choices import add_highlight

from e2e.module_pages import expose_page_modules

NAVIGATION_TIMEOUT_MS = 10_000


def _seed_hawk_burst(db, data):
    """hawk1 and hawk2 one second apart, hawk3 five minutes later; best
    score first."""
    hawk_kid = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("Red-tailed Hawk",)
    ).fetchone()["id"]
    hawks = data["photos"][:3]
    times = ("2024-03-10T08:00:00", "2024-03-10T08:00:01", "2024-03-10T08:05:00")
    for i, pid in enumerate(hawks):
        db.conn.execute(
            "UPDATE photos SET quality_score = ?, timestamp = ? WHERE id = ?",
            (0.9 - i * 0.1, times[i], pid),
        )
        db.conn.execute(
            "INSERT OR IGNORE INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
            (pid, hawk_kid),
        )
    db.conn.commit()
    return hawks


def _goto_highlights(page, base_url):
    page.goto(f"{base_url}/highlights", timeout=NAVIGATION_TIMEOUT_MS)
    expose_page_modules(page, "highlights", "highlightsState")


def _hawk_row(page):
    return page.locator("section.bucket").filter(has_text="Red-tailed Hawk")


def _card_ids(row):
    return [int(pid) for pid in row.locator(".highlights-card").evaluate_all(
        "cards => cards.map(card => card.getAttribute('data-photo-id'))"
    )]


def test_a_row_shows_one_card_per_burst_until_it_is_expanded(live_server, page):
    best, same_burst, later = _seed_hawk_burst(live_server["db"], live_server["data"])

    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    expect(row.locator(".highlights-card")).to_have_count(2, timeout=5000)
    assert _card_ids(row) == [best, later]
    chip = row.locator(f'.highlights-card[data-photo-id="{best}"] .card-chip.burst')
    expect(chip).to_have_text("+1 in burst")
    expect(row.locator(f'.highlights-card[data-photo-id="{later}"] .card-chip.burst')).to_have_count(0)
    expect(row.locator(".burst-mates-divider")).to_have_count(0)
    # The row still counts every photo, and the button says how many are hidden.
    expect(row.locator(".bucket-meta")).to_contain_text("3 photos")
    expand = row.locator(".bucket-expand")
    expect(expand).to_have_text("+ 1 more")

    expand.click()

    expect(row.locator(".highlights-card")).to_have_count(3)
    assert _card_ids(row) == [best, later, same_burst]
    expect(row.locator(".burst-mates-divider")).to_have_text("More from the bursts above — 1 photo")
    expect(row.locator(".bucket-expand")).to_have_text("Show fewer")

    row.locator(".bucket-expand").click()
    expect(row.locator(".highlights-card")).to_have_count(2)


def test_rejecting_the_card_that_stands_for_a_burst_shows_the_next_frame(live_server, page):
    best, same_burst, later = _seed_hawk_burst(live_server["db"], live_server["data"])

    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    expect(row.locator(".highlights-card")).to_have_count(2, timeout=5000)

    row.locator(f'.highlights-card[data-photo-id="{best}"]').click()
    expect(page.locator("#lightboxFilename")).to_contain_text("hawk1.jpg")
    page.keyboard.press("x")
    page.keyboard.press("Escape")

    # The burst's other frame takes its place, with nothing left to count.
    expect(row.locator(f'.highlights-card[data-photo-id="{same_burst}"]')).to_be_visible(timeout=5000)
    expect(row.locator(".highlights-card")).to_have_count(2)
    assert _card_ids(row) == [same_burst, later]
    expect(row.locator(".card-chip.burst")).to_have_count(0)
    expect(row.locator(".bucket-expand")).to_have_count(0)


def test_rejecting_a_highlight_that_joined_two_frames_shows_both(live_server, page):
    """Frames at 0, 8 and 16 seconds are one burst only through the middle
    one. It is a highlight, so the row never moved it down, and rejecting it
    leaves the other two in bursts of their own."""
    db = live_server["db"]
    first, middle, last = _seed_hawk_burst(db, live_server["data"])
    for pid, taken in ((first, "08:00:00"), (middle, "08:00:08"), (last, "08:00:16")):
        db.conn.execute("UPDATE photos SET timestamp = ? WHERE id = ?", (f"2024-03-10T{taken}", pid))
    db.conn.commit()
    # Added behind the first one, so the first stands for the burst and the
    # middle frame carries no count of its own.
    with db.transaction():
        add_highlight(db, "Red-tailed Hawk", first)
    with db.transaction():
        add_highlight(db, "Red-tailed Hawk", middle)

    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    expect(row.locator(".highlights-card")).to_have_count(2, timeout=5000)
    assert _card_ids(row) == [first, middle]
    expect(row.locator(f'.highlights-card[data-photo-id="{first}"] .card-chip.burst')).to_have_text("+1 in burst")
    expect(row.locator(f'.highlights-card[data-photo-id="{middle}"] .card-chip.burst')).to_have_count(0)

    row.locator(f'.highlights-card[data-photo-id="{middle}"]').click()
    expect(page.locator("#lightboxFilename")).to_contain_text("hawk2.jpg")
    page.keyboard.press("x")
    page.keyboard.press("Escape")

    expect(row.locator(f'.highlights-card[data-photo-id="{last}"]')).to_be_visible(timeout=5000)
    assert _card_ids(row) == [first, last]
    expect(row.locator(".card-chip.burst")).to_have_count(0)


def test_saving_the_page_takes_the_cards_it_shows(live_server, page):
    best, same_burst, later = _seed_hawk_burst(live_server["db"], live_server["data"])

    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    expect(row.locator(".highlights-card")).to_have_count(2, timeout=5000)

    shown = page.evaluate(
        "() => import('/static/highlights/save.js').then(m => m.collectVisiblePhotoIds())"
    )
    assert best in shown and later in shown
    assert same_burst not in shown
