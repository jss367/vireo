"""Words in place of the browser's broken-image icon for a photo image that
failed to load, on the pages that ask for them with ``data-photo-fallback``."""

import re

import pytest
from playwright.sync_api import expect

PLACEHOLDER = re.compile(r'^url\("data:image/svg\+xml,')
REVIEW_PAGES = [
    "/review", "/pipeline/review", "/cull", "/misses", "/pipeline/rapid-review", "/id-conflicts",
]
ADD_IMAGE = """([parent, src, style]) => {
  const image = document.createElement('img');
  image.id = 'probe' + document.images.length;
  image.alt = 'DSC_0001.NEF';
  image.style.cssText = style || '';
  image.src = src;
  document.querySelector(parent).append(image);
  return image.id;
}"""


def _add_image(page, parent, src, style=""):
    return page.locator("#" + page.evaluate(ADD_IMAGE, [parent, src, style]))


def _failed(image):
    expect(image).to_have_js_property("complete", True)
    expect(image).to_have_js_property("naturalWidth", 0)


@pytest.fixture
def offline_media(page):
    """Every photo image request fails, as for an offline photo with nothing cached."""
    for pattern in ("**/thumbnails/**", "**/photos/*/preview*", "**/api/library/media/**"):
        page.route(pattern, lambda route: route.fulfill(status=404, body=""))
    return page


@pytest.mark.parametrize("path", REVIEW_PAGES)
def test_review_pages_label_a_photo_image_that_failed(live_server, offline_media, path):
    page = offline_media
    page.goto(f"{live_server['url']}{path}")

    thumbnail = _add_image(page, "body", "/thumbnails/987654.jpg", "display:block;width:120px;height:80px")
    preview = _add_image(page, "body", "/photos/987654/preview?size=1920", "display:block;width:120px;height:80px")

    expect(thumbnail).to_have_attribute("data-photo-unavailable", "thumbnail")
    expect(preview).to_have_attribute("data-photo-unavailable", "preview")
    expect(thumbnail).to_have_css("content", PLACEHOLDER)
    # The image still reports that nothing loaded, which page code reads.
    _failed(thumbnail)


def test_placeholder_keeps_an_inline_image_box_and_goes_when_a_source_loads(live_server, offline_media):
    page = offline_media
    page.goto(f"{live_server['url']}/id-conflicts")

    image = _add_image(page, "body", "/thumbnails/987654.jpg", "width:120px;height:80px")

    expect(image).to_have_attribute("data-photo-unavailable", "thumbnail")
    box = image.bounding_box()
    assert (round(box["width"]), round(box["height"])) == (120, 80)

    image.evaluate("i => { i.src = 'data:image/gif;base64,R0lGODlhAQABAAAAACwAAAAAAQABAAAC'; }")
    expect(image).to_have_js_property("naturalWidth", 1)
    expect(image).not_to_have_attribute("data-photo-unavailable", re.compile(""))
    expect(image).to_have_css("content", "normal")


def test_only_photo_images_in_an_opted_in_container_are_labeled(live_server, offline_media):
    page = offline_media
    page.route("**/static/no-such-image.png", lambda route: route.fulfill(status=404, body=""))
    page.goto(f"{live_server['url']}/id-conflicts")

    other = _add_image(page, "body", "/static/no-such-image.png")
    in_lightbox = _add_image(page, "#lightboxOverlay", "/thumbnails/987654.jpg")
    labeled = _add_image(page, "body", "/thumbnails/987654.jpg")
    expect(labeled).to_have_attribute("data-photo-unavailable", "thumbnail")
    for image in (other, in_lightbox):
        _failed(image)
        expect(image).not_to_have_attribute("data-photo-unavailable", re.compile(""))

    # Settings has not asked for the placeholder.
    page.goto(f"{live_server['url']}/settings")
    plain = _add_image(page, "body", "/thumbnails/987654.jpg")
    _failed(plain)
    expect(plain).not_to_have_attribute("data-photo-unavailable", re.compile(""))


def test_library_viewer_labels_a_photo_with_nothing_cached(live_server, offline_media):
    from e2e.test_library_recovery import _home

    page = offline_media
    cards = _home(live_server, page)
    cards.first.dblclick()

    image = page.locator("#dialogBody img.lv-large")
    expect(image).to_have_attribute("data-photo-unavailable", re.compile("thumbnail|preview"))
    expect(image).to_have_css("content", PLACEHOLDER)
