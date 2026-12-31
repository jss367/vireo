"""Independent camera references and checks on delivered and displayed pixels."""

from io import BytesIO
from pathlib import Path

import numpy as np
from PIL import Image, ImageOps
from services import keyword_tagging

REFERENCES = Path(__file__).with_name("photo_references")
REPORT = Path(__file__).resolve().parents[2] / "build" / "photo-review"


def compare(reference, actual, label, *, screen=False):
    """Compare spatial RGB averages, preserving both tone and composition.

    JPEG compression and browser resampling vary. Average into small tiles to
    tolerate them, retaining enough detail to catch a displaced crop or tint.
    The screen budget also allows small badges over the corners of a card.
    """
    ratio = (actual.width / actual.height) / (reference.width / reference.height)
    assert abs(ratio - 1) < 0.025, f"{label}: distorted {actual.size} vs {reference.size}"

    def tiles(image):
        reduced = image.convert("RGB").resize((36, 24), Image.Resampling.BOX)
        return np.asarray(reduced, dtype=float)

    difference = tiles(actual) - tiles(reference)
    bias = abs(difference.mean(axis=(0, 1))).max()
    error = abs(difference).mean()
    tail = np.percentile(abs(difference), 95)
    limits = (10, 14, 45) if screen else (5, 7, 22)
    assert bias <= limits[0] and error <= limits[1] and tail <= limits[2], (
        f"{label}: RGB bias {bias:.1f}, mean error {error:.1f}, "
        f"95th percentile {tail:.1f} exceed {limits}"
    )


def rendered(client, path):
    with client.get(path) as response:
        assert response.status_code == 200, (path, response.status_code)
        with Image.open(BytesIO(response.data)) as image:
            return ImageOps.exif_transpose(image).convert("RGB")


def check_views(client, pid, reference, folder):
    folder.mkdir(exist_ok=True, parents=True)
    reference.save(folder / "reference.jpg", quality=92)
    for view, path in [
        ("thumbnail", f"/thumbnails/{pid}.jpg"),
        ("preview", f"/photos/{pid}/preview?size=1920"),
        ("full", f"/photos/{pid}/full"),
        ("original", f"/photos/{pid}/original"),
    ]:
        image = rendered(client, path)
        minimum = min(max(reference.size), 300 if view == "thumbnail" else 1200)
        assert max(image.size) >= minimum, f"{path} returned a low-resolution image {image.size}"
        image.thumbnail((1200, 1200))
        image.save(folder / f"{view}.jpg", quality=92)
        compare(reference, image, f"{folder.name}/{view}")


def feature(db, pid, species):
    key = db.keywords.add(species, is_species=True)
    keyword_tagging.tag_photo(db, pid, key)
    db.conn.execute("UPDATE photos SET quality_score=0.95 WHERE id=?", (pid,))
    db.commit()


def capture(page, server, pid, reference, folder, *, baseline=False):
    """Use compositor screenshots so CSS effects and covering elements count."""
    # Imported here so unit tests can use ``compare`` without Playwright installed.
    from playwright.sync_api import expect

    page.set_viewport_size({"width": 1440, "height": 960})
    folder.mkdir(exist_ok=True, parents=True)
    page.add_init_script("localStorage.setItem('vireo.library.inspectOnOpen','true')")
    browse = f'.lv-card[data-photo="{pid}"]'
    for view, selector in [
        ("browse", browse),
        ("lightbox", "#lightboxImg"),
        ("highlights", f'.highlights-card[data-photo-id="{pid}"]'),
    ]:
        if view == "lightbox":
            page.locator(browse).dblclick()
            expect(page.locator("#lightboxOverlay")).to_be_visible()
            photo = page.locator(selector)
        else:
            route = "/library" if view == "browse" else "/highlights?classic=1"
            page.goto(server["url"] + route)
            if view == "highlights":
                # These fixtures have no suggested edit. The status response
                # redraws their cards, replacing the first image on screen.
                expect(page.locator("#suggestionMissing")).to_be_visible()
            card = page.locator(selector).first
            photo = card.locator("img").first
        expect(photo).to_be_visible()
        if view == "lightbox":
            page.wait_for_function(
                "document.querySelector('#lightboxImg').naturalWidth >= 1200", timeout=20000,
            )
        expect(photo).not_to_have_js_property("naturalWidth", 0, timeout=15000)
        expect(photo).to_have_js_property("complete", True, timeout=15000)
        page.mouse.move(0, 0)
        pixels = photo.screenshot(animations="disabled", timeout=10000)
        screenshot = Image.open(BytesIO(pixels)).convert("RGB")
        screenshot.save(folder / f"{view}-photo.png")
        scene = page.screenshot(path=folder / f"{view}.png", animations="disabled")
        assert screenshot.width >= (600 if view == "lightbox" else 120), view
        compare(reference, screenshot, view, screen=True)
        if baseline:
            # Low-resolution page references intentionally ignore glyph rasterization.
            layout = Image.open(BytesIO(scene)).convert("RGB").resize((144, 96))
            layout.save(folder / f"{view}-layout.png")
            with Image.open(REFERENCES / f"{view}-layout.png") as expected:
                compare(expected, layout, f"{view} layout")
