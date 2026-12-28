"""Species lists the photos of an unplugged drive and opens them read-only.

Every folder is marked missing, as it is while the drive that holds the
library is unplugged. The hawks keep their row, each card says Offline, and
the open photo cannot be chosen, relabeled or rejected. The highlight chosen
before keeps its place and its reorder buttons. A photo named in the reason
for the best photo opens read-only too, even beyond the loaded page.
"""
import re

from playwright.sync_api import expect
from services.species_choices import choose_best

from e2e.module_pages import expose_page_modules

NAVIGATION_TIMEOUT_MS = 10_000


def _seed_hawks(db, data):
    """Three confirmed hawks, best score first."""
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
    return hawks


def _unplug_every_folder(db):
    with db.transaction():
        db.conn.execute("UPDATE folders SET status = 'missing'")


def _flags(db, photo_ids):
    return [
        row["flag"] for row in db.conn.execute(
            "SELECT COALESCE(flag, 'none') AS flag FROM photos WHERE id IN (?, ?, ?)", photo_ids,
        )
    ]


def test_species_shows_offline_photos_read_only(live_server, page):
    db = live_server["db"]
    best, highlight, third = _seed_hawks(db, live_server["data"])
    with db.transaction():
        db.set_species_representative("Red-tailed Hawk", highlight)
    _unplug_every_folder(db)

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
    assert _flags(db, (best, highlight, third)) == ["none", "none", "none"]


def test_a_reason_link_opens_an_offline_photo_beyond_the_loaded_page_read_only(live_server, page):
    db = live_server["db"]
    best, second, other = _seed_hawks(db, live_server["data"])
    with db.transaction():
        choose_best(db, "Red-tailed Hawk", best, over=[], reason=f"Sharper than [photo:{other}].")
    _unplug_every_folder(db)
    page.route("**/api/highlights?*", lambda route: route.continue_(
        url=re.sub(r"limit_per_bucket=\d+", "limit_per_bucket=1", route.request.url),
    ))

    page.goto(f"{live_server['url']}/highlights", timeout=NAVIGATION_TIMEOUT_MS)
    expose_page_modules(page, "highlights", "highlightsState")

    row = page.locator("section.bucket").filter(has_text="Red-tailed Hawk")
    expect(row.locator(".highlights-card")).to_have_count(1, timeout=5000)
    link = row.locator(".bucket-decision").get_by_role("button", name="hawk3.jpg")
    link.click()
    filename = page.locator("#lightboxFilename")
    expect(filename).to_contain_text("hawk3.jpg")
    # The reject key does nothing to the linked photo, also after arrowing
    # to the best photo and back.
    page.keyboard.press("x")
    page.keyboard.press("ArrowLeft")
    expect(filename).to_contain_text("hawk1.jpg")
    page.keyboard.press("ArrowRight")
    expect(filename).to_contain_text("hawk3.jpg")
    page.keyboard.press("x")
    page.keyboard.press("Escape")
    expect(page.locator("#lightboxOverlay")).not_to_have_class("active")
    expect(link).to_be_visible()
    assert _flags(db, (best, second, other)) == ["none", "none", "none"]
