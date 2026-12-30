"""Lightbox playback of saved edits and handoff to the full photo editor."""

import io
import re
from urllib.parse import parse_qs, urlparse

import pytest
from image_edits import apply_recipe
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, subject_masks, workspace_folders

from e2e.library_requests import inspect_on_open


def _gradient():
    image = Image.new('RGB', (256, 64))
    image.putdata([(x, x // 2, 255 - x) for _y in range(64) for x in range(256)])
    return image


@pytest.fixture
def adjustment_photo(live_server, tmp_path):
    folder = tmp_path / 'adjustment-photos'
    folder.mkdir()
    path = folder / 'gradient.png'
    _gradient().save(path)
    db = live_server['db']
    folder_id = workspace_folders.add_folder(db, str(folder))
    return photo_ingest.add_photo(
        db, folder_id=folder_id, filename=path.name, extension='.png',
        file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
        width=256, height=64,
    )


def _open(page, live_server, photo_id):
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    # Opening through the card supplies the saved recipe and render key to
    # the very first image request, even if the detail response is slow.
    page.locator(f'.lv-card[data-photo="{photo_id}"]').dblclick()
    page.wait_for_function("""id => {
      const img = document.getElementById('lightboxImg');
      return _lbPhotoDataByPhoto[id] && img.complete && img.naturalWidth > 0;
    }""", arg=photo_id)


@pytest.mark.parametrize('adjustments', [
    {'exposure': -1},
    {'exposure': 1, 'tone_curve': {'midtones': 65}},
    {'shadows': 70, 'highlights': -70},
])
def test_lightbox_displays_saved_pixels_with_rotation_and_crop(
    live_server, page, adjustment_photo, adjustments,
):
    recipe = {
        'rotation': 90, 'crop': {'x': 0.1, 'y': 0.1, 'w': 0.8, 'h': 0.8},
        'adjustments': adjustments,
    }
    db = live_server['db']
    stored = db.set_photo_edit_recipe(adjustment_photo, recipe)
    db.commit()
    expected = apply_recipe(_gradient(), stored)
    _open(page, live_server, adjustment_photo)
    image = page.locator('#lightboxImg')
    expect(image).to_have_attribute('src', re.compile(r'[?&]er='))
    assert image.evaluate('img => [img.naturalWidth, img.naturalHeight]') == list(expected.size)
    # Compare several points across the rotated gradient. The displayed JPEG
    # can differ slightly from the uncompressed reference.
    pixels = image.evaluate("""img => {
      const canvas = document.createElement('canvas');
      canvas.width = img.naturalWidth;
      canvas.height = img.naturalHeight;
      const ctx = canvas.getContext('2d');
      ctx.drawImage(img, 0, 0);
      return [0.1, 0.5, 0.9].map(y => Array.from(ctx.getImageData(
        canvas.width / 2, canvas.height * y, 1, 1
      ).data.slice(0, 3)));
    }""")
    for y, actual in zip((0.1, 0.5, 0.9), pixels, strict=True):
        target = expected.getpixel((expected.width // 2, int(expected.height * y)))
        assert actual == pytest.approx(target, abs=6)
    assert db.get_photo_edit_recipe(adjustment_photo) == stored


@pytest.fixture
def paired_adjustment_photo(live_server, page, adjustment_photo):
    db = live_server['db']
    db.conn.execute(
        "UPDATE photos SET filename='gradient.nef', extension='.nef', companion_path='gradient.jpg' WHERE id=?",
        (adjustment_photo,),
    )
    db.conn.commit()
    raw = io.BytesIO()
    jpeg = io.BytesIO()
    Image.new('RGB', (256, 64), 'red').save(raw, 'PNG')
    Image.new('RGB', (64, 256), 'green').save(jpeg, 'PNG')
    page.route(
        re.compile(rf'/(thumbnails/{adjustment_photo}\.jpg|photos/{adjustment_photo}/(full|original|preview))'),
        lambda route: route.fulfill(
            body=raw.getvalue() if 'source=raw' in route.request.url else jpeg.getvalue(),
            content_type='image/png',
        ),
    )
    return adjustment_photo


def test_switching_sources_preserves_saved_edits_without_writing(
    live_server, page, paired_adjustment_photo,
):
    photo_id = paired_adjustment_photo
    db = live_server['db']
    stored = db.set_photo_edit_recipe(photo_id, {'adjustments': {'exposure': -2}})
    db.commit()
    writes = []
    page.on('request', lambda req: writes.append(req.url)
            if req.method == 'PUT' and req.url.endswith('/edit-recipe') else None)
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    page.evaluate("id => openLightbox(id, 'gradient.nef')", photo_id)
    source = page.locator('#lightboxSourceControl')
    image = page.locator('#lightboxImg')
    expect(source).to_have_text('Viewing JPEG · Show RAW')
    for target, other, width in [('RAW', 'JPEG', 256), ('JPEG', 'RAW', 64)]:
        source.click()
        expect(source).to_have_text(f'Viewing {target} · Show {other}')
        query = parse_qs(urlparse(image.get_attribute('src')).query)
        assert query['source'] == [target.lower()]
        assert query['er']
        assert image.evaluate('img => img.naturalWidth') == width
        expect(page.locator('#lightboxEditPhoto')).to_be_enabled()
    assert not writes
    assert db.get_photo_edit_recipe(photo_id) == stored


def test_failed_jpeg_switch_reloads_raw_edit_saved_during_switch(
    live_server, page, paired_adjustment_photo,
):
    photo_id = paired_adjustment_photo
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    page.evaluate("id => openLightbox(id, 'gradient.nef')", photo_id)
    source = page.locator('#lightboxSourceControl')
    expect(source).to_have_text('Viewing JPEG · Show RAW')
    source.click()
    expect(source).to_have_text('Viewing RAW · Show JPEG')
    old_url = page.locator('#lightboxImg').get_attribute('src')

    held_jpeg = []
    page.route('**/photos/*/full?*source=jpeg*', lambda route: held_jpeg.append(route))
    source.click()
    expect(source).to_contain_text('Loading JPEG')
    # Browse can learn of an edit while the JPEG probe is in flight. A failed
    # switch must restore the RAW with its latest recipe fingerprint.
    saved = page.request.put(
        f"{live_server['url']}/api/photos/{photo_id}/edit-recipe",
        data={'recipe': {'adjustments': {'exposure': 2}}},
    )
    assert saved.ok, saved.text()
    page.evaluate("([id, recipe]) => vireoRememberPhotoEditRecipe(id, recipe)",
                  [photo_id, saved.json()['recipe']])
    expected_url = page.evaluate("""oldUrl => vireoRenderedUrl(
      _vireoBaseRenderedUrl(oldUrl), vireoLightboxSession.requestedPhotoId()
    )""", old_url)
    assert 'er' in parse_qs(urlparse(expected_url).query)
    assert held_jpeg
    with page.expect_request(lambda request: request.url.endswith(expected_url)):
        held_jpeg[0].abort()
    expect(source).to_have_text('Viewing RAW · Show JPEG')
    expect(page.locator('#lightboxImg')).to_have_attribute('src', expected_url)
    expect(page.locator('#lightboxEditPhoto')).to_be_enabled()


def _masked_recipe(live_server, page, photo_id, mask_dir):
    """Store a recipe with a masked (``local``) section on the photo, as the
    Photo Editor would, and return it as the server normalized it."""
    db = live_server['db']
    mask_path = mask_dir / f'{photo_id}.sam2-small.png'
    mask = Image.new('L', (256, 64))
    mask.paste(255, (0, 0, 128, 64))
    mask.save(mask_path)
    db.masks_features.upsert_mask(
        photo_id, 'sam2-small', str(mask_path), 'megadetector-v6', (0.0, 0.0, 0.5, 1.0),
    )
    subject_masks.set_active_mask_variant(db, photo_id, 'sam2-small')
    db.commit()
    snapshot = page.request.post(f"{live_server['url']}/api/photos/{photo_id}/local-mask/snapshot")
    assert snapshot.ok, snapshot.text()
    saved = page.request.put(
        f"{live_server['url']}/api/photos/{photo_id}/edit-recipe",
        data={'recipe': {
            'adjustments': {'contrast': 10},
            'local': {
                'mask': snapshot.json()['mask'],
                'regions': [{'region': 'subject', 'adjustments': {'exposure': 0.5}}],
            },
        }},
    )
    assert saved.ok, saved.text()
    return saved.json()['recipe']


@pytest.mark.parametrize('recipe_handed_over_again', [False, True])
def test_edit_opens_complete_recipe_and_preserves_masked_adjustments(
    live_server, page, adjustment_photo, tmp_path, recipe_handed_over_again,
):
    stored = _masked_recipe(live_server, page, adjustment_photo, tmp_path)
    _open(page, live_server, adjustment_photo)
    if recipe_handed_over_again:
        page.evaluate(
            "([id, recipe]) => vireoRememberPhotoEditRecipe(id, recipe)",
            [adjustment_photo, stored],
        )
    assert page.evaluate('id => _lbHeldEditRecipe(id)', adjustment_photo) == stored
    page.locator('#lightboxEditPhoto').click()
    expect(page).to_have_url(f"{live_server['url']}/edit/{adjustment_photo}")
    expect(page.locator('#contrastRange')).to_have_value('10')
    page.locator('#exposureRange').fill('1')
    with page.expect_response(
        lambda response: response.request.method == 'PUT' and response.url.endswith('/edit-recipe')
    ) as save:
        page.locator('#saveBtn').click()
    assert save.value.ok, save.value.text()
    sent = save.value.request.post_data_json['recipe']
    assert sent.get('local') == stored['local']
    assert sent['adjustments'] == {'contrast': 10, 'exposure': 1}
    saved = live_server['db'].get_photo_edit_recipe(adjustment_photo)
    assert saved['local'] == stored['local']
    assert saved['adjustments'] == {'contrast': 10, 'exposure': 1}


def test_stale_detail_response_keeps_sections_the_lightbox_does_not_edit(
    live_server, page, adjustment_photo, tmp_path,
):
    """An older detail response cannot replace a newer complete recipe."""
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    detail_url = f"{live_server['url']}/api/photos/{adjustment_photo}"
    stale = page.request.get(detail_url)
    assert stale.ok and not stale.json()['edit_recipe']
    held = []
    page.route(detail_url, lambda route: held.append(route), times=1)
    with page.expect_request(detail_url):
        page.evaluate("id => openLightbox(id, 'gradient.png')", adjustment_photo)
    stored = _masked_recipe(live_server, page, adjustment_photo, tmp_path)
    page.evaluate(
        "([id, recipe]) => vireoRefreshEditRecipeCache({[id]: recipe})",
        [adjustment_photo, stored],
    )
    held[0].fulfill(response=stale)
    page.wait_for_function("""id => {
      const img = document.getElementById('lightboxImg');
      return img.complete && img.naturalWidth > 0 && _lbPhotoDataByPhoto[id]?.width === 256;
    }""", arg=adjustment_photo)
    assert page.evaluate('id => _lbPhotoDataByPhoto[id].edit_recipe', adjustment_photo) == stored
    assert page.evaluate('id => _lbHeldEditRecipe(id)', adjustment_photo) == stored
    expect(page.locator('#lightboxImg')).to_have_attribute('src', re.compile(r'[?&]er='))


def test_crop_save_preserves_a_newer_recipe_received_while_loading(
    live_server, page, adjustment_photo, tmp_path,
):
    """The crop entry points still accept complete recipes, including local masks."""
    _open(page, live_server, adjustment_photo)
    recipe_url = f"{live_server['url']}/api/photos/{adjustment_photo}/edit-recipe"
    stale = page.request.get(recipe_url)
    assert stale.ok and not stale.json()['recipe']
    held = []
    page.route(recipe_url, lambda route: held.append(route), times=1)
    with page.expect_request(recipe_url):
        page.evaluate('() => { window.cropOpened = openCropEditor(); }')
    stored = _masked_recipe(live_server, page, adjustment_photo, tmp_path)
    page.evaluate(
        "([id, recipe]) => vireoRefreshEditRecipeCache({[id]: recipe})",
        [adjustment_photo, stored],
    )
    held[0].fulfill(response=stale)
    page.evaluate("""async () => {
      await window.cropOpened;
      cropRotate(90);
      await saveCropEditor();
    }""")
    saved = live_server['db'].get_photo_edit_recipe(adjustment_photo)
    assert saved == {**stored, 'rotation': 90}
