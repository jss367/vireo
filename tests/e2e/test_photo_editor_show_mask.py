"""Show Mask draws the subject mask before any local slider moves."""

import io

import numpy as np
import pytest
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest, subject_masks, workspace_folders

from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """The Photo Editor's modules as ``pageModules.<file>`` and its state as
    ``editorState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "photo-editor", "editorState")


@pytest.fixture
def masked_photo(live_server, tmp_path):
    folder = tmp_path / 'masked-photos'
    folder.mkdir()
    path = folder / 'heron.png'
    Image.new('RGB', (256, 128), (120, 140, 160)).save(path)
    db = live_server['db']
    folder_id = workspace_folders.add_folder(db, str(folder))
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename=path.name, extension='.png',
        file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
        width=256, height=128,
    )
    arr = np.zeros((128, 256), dtype=np.uint8)
    arr[:, :128] = 255
    mask_path = folder / f'{photo_id}.sam2-small.png'
    Image.fromarray(arr, 'L').save(mask_path)
    db.masks_features.upsert_mask(
        photo_id, 'sam2-small', str(mask_path), 'megadetector-v6',
        (0.0, 0.0, 0.5, 1.0),
    )
    subject_masks.set_active_mask_variant(db, photo_id, 'sam2-small')
    db.commit()
    return photo_id


def test_show_mask_before_any_local_adjustment(live_server, page, masked_photo):
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    expect(page.locator('#editorFilename')).to_have_text('heron.png')
    page.wait_for_function('!editorState.loading')
    expect(page.locator('#localBand')).to_be_visible()

    with page.expect_response('**/edit-mask-preview?*') as resp:
        page.locator('#maskOverlayBtn').click()
    assert resp.value.ok
    overlay = page.locator('#maskOverlayImg')
    expect(overlay).to_be_visible()
    alpha = np.asarray(Image.open(io.BytesIO(resp.value.body())))[..., 3]
    width = alpha.shape[1]
    assert alpha[:, : width * 2 // 5].mean() > 60
    assert alpha[:, width * 3 // 5:].mean() < 5

    # Moving only Feather re-requests the overlay at the new feather.
    with page.expect_response(
        lambda r: '/edit-mask-preview?' in r.url and 'feather=60' in r.url
    ) as feathered:
        page.locator('#featherRange').evaluate(
            """el => {
                el.value = '60';
                el.dispatchEvent(new Event('input', {bubbles: true}));
            }"""
        )
    assert feathered.value.ok
    expect(overlay).to_be_visible()

    page.locator('#maskOverlayBtn').click()
    expect(overlay).to_be_hidden()


def test_background_smoothing_save_reload_undo_and_off(live_server, page, masked_photo, tmp_path):
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    page.wait_for_function('!editorState.loading')
    expect(page.locator('#backgroundDenoiseValue')).to_have_text('Off')
    page.locator('#backgroundDenoiseRange').fill('65')
    page.wait_for_function('editorState.recipe.local?.background_denoise === 65')
    expect(page.locator('#maskOverlayBtn')).to_have_text('Show Protection')
    with page.expect_response('**/edit-mask-preview?*') as overlay:
        page.locator('#maskOverlayBtn').click()
    assert overlay.value.ok
    with page.expect_response('**/edit-preview?*preview_session=*') as preview:
        page.evaluate('pageModules.preview.updatePreview()')
    assert preview.value.ok
    assert page.evaluate('pageModules.save.saveRecipe()') is True
    recipe = live_server['db'].get_photo_edit_recipe(masked_photo)
    assert recipe['local']['background_denoise'] == 65
    assert recipe['local']['regions'] == []
    page.reload()
    page.wait_for_function('!editorState.loading')
    expect(page.locator('#backgroundDenoiseRange')).to_have_value('65')
    expect(page.locator('#saveBtn')).to_be_disabled()
    page.locator('#backgroundDenoiseRange').scroll_into_view_if_needed()
    page.screenshot(path=str(tmp_path / 'background-smoothing.png'))
    page.locator('#backgroundDenoiseRange').fill('0')
    expect(page.locator('#backgroundDenoiseValue')).to_have_text('Off')
    assert page.evaluate('pageModules.save.saveRecipe()') is True
    assert live_server['db'].get_photo_edit_recipe(masked_photo) is None
    assert page.evaluate('doUndo()') is True
    expect(page.locator('#backgroundDenoiseRange')).to_have_value('65')
    assert page.evaluate('doRedo()') is True
    expect(page.locator('#backgroundDenoiseRange')).to_have_value('0')


def test_background_smoothing_does_not_clear_other_local_edits(live_server, page, masked_photo):
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    page.wait_for_function('!editorState.loading')
    page.evaluate("pageModules.localAdjustments.setLocalAdjustment('subject', 'exposure', '1', true)")
    page.wait_for_function('!!editorState.recipe.local')
    page.locator('#backgroundDenoiseRange').fill('50')
    page.locator('#backgroundDenoiseRange').fill('0')
    assert page.evaluate('editorState.recipe.local.regions') == [
        {'region': 'subject', 'adjustments': {'exposure': 1}},
    ]
    assert page.evaluate('editorState.recipe.local.background_denoise') is None
    page.locator('#backgroundDenoiseRange').fill('50')
    page.get_by_role('button', name='Reset Local', exact=True).click()
    expect(page.locator('#backgroundDenoiseRange')).to_have_value('0')
    assert page.evaluate('editorState.recipe.local') is None


@pytest.mark.parametrize('zero_region_first', [False, True])
def test_feather_only_does_not_freeze_an_obsolete_active_mask(
    live_server, page, masked_photo, tmp_path, zero_region_first,
):
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    page.wait_for_function('!editorState.loading')
    expect(page.locator('#localBand')).to_be_visible()
    page.locator('#maskOverlayBtn').click()
    if zero_region_first:
        page.evaluate("pageModules.localAdjustments.setLocalAdjustment('subject', 'exposure', 1, true)")
        page.wait_for_function('!!editorState.recipe.local')
        page.evaluate("pageModules.localAdjustments.setLocalAdjustment('subject', 'exposure', 0, true)")
        assert page.evaluate('editorState.localMask') is None
        assert not page.evaluate('!!editorState.recipe.local')
    with page.expect_response(lambda r: '/edit-mask-preview?' in r.url and 'feather=60' in r.url):
        page.locator('#featherRange').evaluate("el => {el.value='60'; el.dispatchEvent(new Event('input', {bubbles:true}));}")
    assert page.evaluate('editorState.localMask') is None
    assert not page.evaluate('!!editorState.recipe.local')
    # Extraction publishes a different active generation before the first
    # region adjustment. The new overlay and the adjustment must both use it.
    replacement = tmp_path / 'new-right-mask.png'
    arr = np.zeros((128, 256), dtype=np.uint8)
    arr[:, 128:] = 255
    Image.fromarray(arr, 'L').save(replacement)
    db = live_server['db']
    db.masks_features.upsert_mask(
        masked_photo, 'sam2-small', str(replacement), 'megadetector-v6',
        (0.0, 0.0, 0.5, 1.0),
    )
    db.commit()
    with page.expect_response(lambda r: '/edit-mask-preview?' in r.url and 'feather=61' in r.url) as live:
        page.locator('#featherRange').evaluate("el => {el.value='61'; el.dispatchEvent(new Event('input', {bubbles:true}));}")
    live_alpha = np.asarray(Image.open(io.BytesIO(live.value.body())))[..., 3]
    assert live_alpha[:, 3 * live_alpha.shape[1] // 5:].mean() > 60
    with page.expect_response('**/edit-mask-preview?*') as frozen:
        page.evaluate("pageModules.localAdjustments.setLocalAdjustment('subject', 'exposure', 1, true)")
    frozen_alpha = np.asarray(Image.open(io.BytesIO(frozen.value.body())))[..., 3]
    assert np.array_equal(live_alpha, frozen_alpha)


def test_feather_drag_debounces_live_overlay_requests(live_server, page, masked_photo):
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    page.wait_for_function('!editorState.loading')
    with page.expect_response('**/edit-mask-preview?*'):
        page.locator('#maskOverlayBtn').click()
    requests = []
    page.on('request', lambda request: requests.append(request.url)
            if '/edit-mask-preview?' in request.url else None)
    with page.expect_response(lambda r: '/edit-mask-preview?' in r.url and 'feather=80' in r.url):
        page.locator('#featherRange').evaluate("""el => {
            for (let v = 1; v <= 80; v++) {
                el.value = String(v);
                el.dispatchEvent(new Event('input', {bubbles: true}));
            }
        }""")
    assert len(requests) == 1
    assert 'feather=80' in requests[0]
    assert page.evaluate('editorState.localMask') is None


def test_named_ranges_preview_sample_persist_and_undo(live_server, page, masked_photo):
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    page.wait_for_function('!editorState.loading && document.querySelector("#editorImg").naturalWidth')
    with page.expect_response(lambda r: 'range_index=' in r.url) as overlay:
        page.locator('#addRange').click()
    assert overlay.value.ok
    assert overlay.value.headers['content-type'] == 'image/png'
    alpha = np.asarray(Image.open(io.BytesIO(overlay.value.body())))[..., 3]
    assert alpha[:, :110].min() > 140 and alpha[:, 140:].max() == 0
    page.locator('#rangeName').fill('Blue feathers')
    page.locator('#rangeName').blur()
    page.locator('#rangeLow').fill('30')
    page.locator('#rangeHigh').fill('80')
    page.locator('#rangeSoftness').fill('5')
    page.locator('#rangeExposure').fill('1')
    page.locator('#rangePick').click()
    page.wait_for_function('pageModules.zoom.editorImageMatchesZoomRecipe(document.querySelector("#editorImg"))')
    page.locator('#editorImg').click(force=True)
    expect(page.locator('#rangePickStatus')).to_contain_text('Hue sampled')
    assert abs(float(page.locator('#rangeHue').input_value()) - 210) < 6
    page.locator('#rangeWidth').fill('45')
    page.locator('#rangeOverlayBtn').click()
    expect(page.locator('#maskOverlayImg')).to_be_hidden()
    page.locator('#addRange').click()
    page.locator('#rangeRegion').select_option('background')
    page.locator('#rangeMode').select_option('subtract')
    page.locator('#rangeHigh').fill('25')
    page.locator('#rangeSaturation').fill('-50')
    page.locator('#rangeNoiseReduction').fill('50')
    page.locator('#rangeSharpen').fill('-10')
    page.locator('#local_subject_sharpenRange').fill('10')
    assert page.evaluate('pageModules.save.saveRecipe()') is True
    recipe = live_server['db'].get_photo_edit_recipe(masked_photo)
    first, second = recipe['local']['ranges']
    assert first['name'] == 'Blue feathers'
    assert first['adjustments'] == {'exposure': 1}
    assert first['width'] == 45 and first['low'] == 30 and first['high'] == 80
    assert second['region'] == 'background' and second['mode'] == 'subtract'
    assert second['adjustments'] == {'saturation': -50, 'noise_reduction': 50, 'sharpen': -10}
    assert recipe['local']['regions'][0]['adjustments'] == {'sharpen': 10}
    page.reload()
    page.wait_for_function('!editorState.loading')
    expect(page.locator('#rangeSelect option')).to_have_count(2)
    expect(page.locator('#rangeName')).to_have_value('Blue feathers')
    expect(page.locator('#rangeExposure')).to_have_value('1')
    expect(page.locator('#rangeSharpen')).to_have_value('0')
    expect(page.locator('#rangeNoiseReduction')).to_have_value('0')
    expect(page.locator('#saveBtn')).to_be_disabled()
    page.locator('#rangeSelect').select_option('1')
    expect(page.locator('#rangeSaturation')).to_have_value('-50')
    expect(page.locator('#rangeNoiseReduction')).to_have_value('50')
    expect(page.locator('#rangeSharpen')).to_have_value('-10')
    with page.expect_response(lambda r: 'range_index=' in r.url) as inverse:
        page.locator('#rangeOverlayBtn').click()
    alpha = np.asarray(Image.open(io.BytesIO(inverse.value.body())))[..., 3]
    assert alpha[:, :110].max() == 0 and alpha[:, 140:].min() > 140
    page.locator('#removeRange').click()
    expect(page.locator('#rangeSelect option')).to_have_count(1)
    assert page.evaluate("pageModules.history.changeLocalHistory('undo')") is True
    expect(page.locator('#rangeSelect option')).to_have_count(2)
    page.get_by_role('button', name='Reset Local', exact=True).click()
    expect(page.locator('#rangeFields')).to_be_hidden()
    assert page.evaluate('editorState.recipe.local') is None


def test_range_detail_is_visible_in_the_live_preview_and_after_reopening(live_server, page, masked_photo, tmp_path):
    # Two identical patches of grain isolate the filter from the source.
    grain = np.random.default_rng(3).integers(104, 152, size=(128, 128), dtype=np.uint8)
    Image.fromarray(np.tile(grain, (1, 2))).convert('RGB').save(tmp_path / 'masked-photos' / 'heron.png')
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    page.wait_for_function('!editorState.loading && document.querySelector("#editorImg").naturalWidth')
    page.locator('#addRange').click()
    page.locator('#rangeSharpen').fill('85')
    page.locator('#addRange').click()
    page.locator('#rangeRegion').select_option('background')
    page.locator('#rangeNoiseReduction').fill('90')
    page.locator('#rangeOverlayBtn').click()

    def displayed_pixels():
        page.wait_for_function('''() => {
            const img = document.querySelector("#editorImg");
            return !editorState.loading && img.naturalWidth && pageModules.zoom.editorImageMatchesZoomRecipe(img);
        }''')
        pixels = page.locator('#editorImg').evaluate('''image => {
            const canvas = document.createElement('canvas');
            canvas.width = image.naturalWidth;
            canvas.height = image.naturalHeight;
            const context = canvas.getContext('2d');
            context.drawImage(image, 0, 0);
            return Array.from(context.getImageData(0, 0, 256, 128).data.filter((_, i) => i % 4 === 0));
        }''')
        return np.array(pixels).reshape(128, 256)

    preview = displayed_pixels()
    assert preview[:, :120].std() > grain.std() * 1.3
    assert preview[:, 136:].std() < grain.std() * .7
    assert page.evaluate('pageModules.save.saveRecipe()') is True
    page.reload()
    np.testing.assert_array_equal(displayed_pixels(), preview)


def test_local_section_keeps_snapshot_and_ranges_while_off(live_server, page, masked_photo):
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    expect(page.locator('#localBand')).to_be_visible()
    page.locator('#addRange').click()
    page.locator('#rangeExposure').fill('1')
    page.locator('#local_background_shadowsRange').fill('15')
    eye = page.locator('#localBand .section-eye')
    expect(page.locator('#maskOverlayImg')).to_be_visible()
    local = page.evaluate('editorState.recipe.local')
    assert local['ranges'][0]['adjustments'] == {'exposure': 1}
    eye.click()
    expect(page.locator('#maskOverlayImg')).to_be_hidden()
    assert page.evaluate('pageModules.recipe.previewRecipe()') == {}
    assert page.evaluate('pageModules.save.saveRecipe()') is True
    saved = live_server['db'].get_photo_edit_recipe(masked_photo)
    assert saved['disabled']['local'] == local
    assert 'local' not in saved
    page.reload()
    expect(eye).to_have_attribute('aria-pressed', 'false')
    expect(page.locator('#rangeExposure')).to_have_value('1')
    eye.click()
    assert page.evaluate('pageModules.recipe.previewRecipe().local') == local
    expect(page.locator('#local_background_shadowsRange')).to_have_value('15')


def test_auto_subject_freezes_one_lift_and_switching_styles_removes_it(live_server, page, masked_photo, tmp_path):
    image = Image.new('RGB', (256, 128), (224,) * 3)
    image.paste((62,) * 3, (0, 0, 128, 128))
    image.paste((18,) * 3, (0, 0, 128, 28))
    image.save(tmp_path / 'masked-photos' / 'heron.png')
    page.goto(f"{live_server['url']}/edit/{masked_photo}")
    page.wait_for_function('!editorState.loading && editorState.localAvailable')
    button = page.locator('#autoToneSubjectBtn')
    status = page.locator('#autoToneStatus')
    button.click()
    expect(status).to_contain_text('Lifted subject shadows')
    expect(page.locator('#rangeExposure')).to_have_value('0.55')
    local = page.evaluate('editorState.recipe.local')
    assert local['mask']['ref'] and len(local['ranges']) == 1
    button.click()
    expect(status).to_contain_text('No change')
    assert page.evaluate('editorState.recipe.local') == local
    page.locator('#autoToneGentleBtn').click()
    expect(status).to_contain_text('Gentle')
    assert not page.evaluate('editorState.recipe.local')
