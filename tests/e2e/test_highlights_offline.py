"""Species lists the photos of an unplugged drive and opens them read-only.

Every folder is marked missing, as it is while the drive that holds the
library is unplugged. The hawks keep their row, each card says Offline, and
the open photo cannot be chosen, relabeled or rejected. The highlight chosen
before keeps its place and its reorder buttons.
"""
from playwright.sync_api import expect

from e2e.module_pages import expose_page_modules

NAVIGATION_TIMEOUT_MS = 10_000


def _seed_offline_hawks(db, data):
    """Three confirmed hawks, best score first, one of them a highlight, in
    folders that are then marked missing."""
    hawk_kid = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("Red-tailed Hawk",)
    ).fetchone()["id"]
    hawks = data["photos"][:3]
    times = ("2024-03-10T08:00:00", "2024-03-10T09:00:00", "2024-03-10T10:00:00")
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
    with db.transaction():
        db.set_species_representative("Red-tailed Hawk", hawks[1])
        db.conn.execute("UPDATE folders SET status = 'missing'")
    return hawks


def test_species_shows_offline_photos_read_only(live_server, page):
    db = live_server["db"]
    best, highlight, third = _seed_offline_hawks(db, live_server["data"])

    page.goto(f"{live_server['url']}/highlights", timeout=NAVIGATION_TIMEOUT_MS)
    expose_page_modules(page, "highlights", "highlightsState")

    row = page.locator("section.bucket").filter(has_text="Red-tailed Hawk")
    cards = row.locator(".highlights-card")
    expect(cards).to_have_count(3, timeout=5000)
    expect(row.locator(".card-chip.offline")).to_have_text(["Offline"] * 3)
    expect(page.locator("#meta")).to_contain_text("in offline folders")
    # The chosen highlight still leads its row and can still be reordered.
    expect(cards.first).to_have_attribute("data-photo-id", str(highlight))
    expect(cards.first.locator(".best-ribbon")).to_have_text("Highlight 1")
    expect(row.locator(".highlight-order")).to_have_count(1)

    row.locator(f'.highlights-card[data-photo-id="{best}"] img').click()

    panel = page.locator("#highlightLightboxPanel")
    expect(panel).to_contain_text("Original offline")
    expect(panel.locator("button")).to_have_count(0)
    # The lightbox's own keys change nothing either.
    page.keyboard.press("x")
    page.keyboard.press("Escape")
    expect(page.locator("#lightboxOverlay")).not_to_have_class("active")

    cards.first.locator("img").click()
    expect(panel).to_contain_text("Original offline")
    expect(panel.locator("button")).to_have_text(["Highlighted", "Move Up", "Move Down", "Best of all time"])
    page.keyboard.press("Escape")
    flags = [
        row["flag"] for row in db.conn.execute(
            "SELECT COALESCE(flag, 'none') AS flag FROM photos WHERE id IN (?, ?, ?)",
            (best, highlight, third),
        )
    ]
    assert flags == ["none", "none", "none"]
