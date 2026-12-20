"""Inspect one animal at a time in the shared lightbox."""

from PIL import Image
from playwright.sync_api import expect
from services import detection_store, photo_ingest, subject_identifications, workspace_folders

from vireo.tests.reviewer_helpers import original_frame_detections


def _scene(server, folder):
    db = server['db']
    path = folder / 'birds.jpg'
    Image.new('RGB', (1200, 900), (72, 90, 81)).save(path)
    folder_id = workspace_folders.add_folder(db, str(folder))
    photo = photo_ingest.add_photo(db, folder_id, path.name, extension='.jpg',
                                  file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
                                  width=1200, height=900)
    detections = original_frame_detections(path, [
        {'box': {'x': .1, 'y': .2, 'w': .35, 'h': .52}, 'confidence': .96, 'category': 'animal'},
        {'box': {'x': .6, 'y': .2, 'w': .3, 'h': .48}, 'confidence': .91, 'category': 'animal'},
    ])
    left, right = detection_store.write_detection_batch(db, photo, 'megadetector-v6', detections)
    db.predictions.add(left, 'European Bee-eater', .92, 'bioclip', taxonomy={'scientific_name': 'Merops apiaster'})
    db.predictions.add(right, 'European Bee-eater', .85, 'bioclip', taxonomy={'scientific_name': 'Merops apiaster'})
    db.predictions.add(right, 'Blue-tailed Bee-eater', .72, 'inat21')
    db.commit()
    return photo


def _open(page, server, photo, route='/browse', read_only=False):
    page.goto(server['url'] + route)
    page.evaluate("""([id, other, readOnly]) => openLightbox(id, null, [{id}, {id: other}],
                     {readOnly, readOnlyMessage: 'Outside this review'})""",
                  [photo, server['data']['photos'][1], read_only])
    page.locator('#lightboxIdentify').click()
    return page.locator('#lightboxInspector')


def _click(panel, name):
    panel.get_by_role('button', name=name, exact=True).click(timeout=5000)


def test_choose_animal_confirm_correct_and_undo(live_server, tmp_path, page):
    db = live_server['db']
    photo = _scene(live_server, tmp_path)
    before = subject_identifications.subjects(db, photo)
    panel = _open(page, live_server, photo)
    expect(panel.locator('.id-subject canvas')).to_have_count(2)
    pins = page.locator('#lightboxPins button')
    pins.nth(1).click()
    expect(panel).to_contain_text('Subject 2 of 2')
    expect(panel).to_contain_text('Merops apiaster')
    expect(panel).to_contain_text('Models disagree')
    expect(panel).to_contain_text('inat21 suggests Blue-tailed Bee-eater')
    _click(panel, 'Blue-tailed Bee-eater')
    expect(panel.locator('h2')).to_have_text('Blue-tailed Bee-eater')
    assert subject_identifications.subjects(db, photo) == before
    _click(panel, 'Confirm ID')
    expect(panel.locator('.id-status')).to_have_text('Confirmed')
    expect(page.locator('#lightboxKeywords')).to_contain_text('Blue-tailed Bee-eater')
    left, right = subject_identifications.subjects(db, photo)
    assert left == before[0]
    assert right['species'] == 'Blue-tailed Bee-eater'
    assert {p['status'] for p in db.predictions.get_rows(photo_ids=[photo])} == {'pending'}
    _click(panel, 'Change ID')
    _click(panel, 'Find another species')
    panel.get_by_label('Species name').fill('Little Bee-eater')
    _click(panel, 'Use this name')
    _click(panel, 'Confirm ID')
    expect(panel.locator('.id-status')).to_have_text('Confirmed')
    expect(panel.locator('h2')).to_have_text('Little Bee-eater')
    _click(panel, 'Undo last ID')
    expect(panel.locator('h2')).to_have_text('Blue-tailed Bee-eater')
    _click(panel, 'Next subject →')
    expect(panel).to_contain_text('Subject 1 of 2')
    assert subject_identifications.subjects(db, photo)[0] == before[0]


def test_tentative_unknown_and_revisit_across_pages(live_server, tmp_path, page):
    db = live_server['db']
    photo = _scene(live_server, tmp_path)
    panel = _open(page, live_server, photo, '/review')
    _click(panel, 'Save possibilities')
    panel.get_by_label('Possible species').nth(1).fill('Blue-cheeked Bee-eater')
    panel.get_by_label('Why are you unsure?').fill('Backlit')
    panel.get_by_label('What would help?').fill('View of throat')
    _click(panel, 'Save as tentative')
    expect(panel.locator('.id-status')).to_have_text('Tentative')
    _click(panel, 'Next subject →')
    _click(panel, 'Leave unknown')
    expect(panel.locator('h2')).to_have_text('Unknown')
    assert not db.photo_keywords.get_for_photo(photo)
    page.keyboard.press('ArrowRight')
    expect(panel).to_contain_text('Verify the original frame')
    expect(page.locator('#lightboxPins button')).to_have_count(0)
    page.keyboard.press('ArrowLeft')
    expect(panel.locator('h2')).to_have_text('Unknown')
    _click(panel, 'Revisit')
    _click(panel, 'Confirm ID')
    expect(panel.locator('.id-status')).to_have_text('Confirmed')
    panel = _open(page, live_server, photo, '/highlights')
    expect(panel.locator('.id-status')).to_have_text('Tentative')
    expect(panel).to_contain_text('Backlit')
    expect(panel).to_contain_text('View of throat')
    _click(panel, 'Resolve or edit')
    _click(panel, 'Blue-cheeked Bee-eater')
    _click(panel, 'Confirm ID')
    expect(panel).to_contain_text('2 reviewed')
    expect(panel.locator('.id-status')).to_have_text('Confirmed')
    assert {r['species'] for r in subject_identifications.subjects(db, photo)} == {
        'Blue-cheeked Bee-eater', 'European Bee-eater',
    }


def test_read_only_markers_zoom_and_frame_mismatch(live_server, tmp_path, page):
    photo = _scene(live_server, tmp_path)
    panel = _open(page, live_server, photo, read_only=True)
    expect(panel).to_contain_text('Outside this review')
    expect(panel.get_by_text('Confirm ID')).to_have_count(0)
    _click(panel, 'Hide markers')
    expect(page.locator('#lightboxPins')).to_be_hidden()
    _click(panel, 'Show markers')
    pin = page.locator('#lightboxPins button').first
    expect(pin).to_be_visible()
    _click(panel, 'Zoom to subject')
    expect(page.locator('#lightboxWrap')).to_have_class('lightbox-img-wrap zoomed')
    page.locator('.id-subject').nth(1).click()
    expect(panel).to_contain_text('Subject 2 of 2')
    page.evaluate('setLightboxReadOnlyMode(false)')
    expect(panel.get_by_text('Confirm ID')).to_be_visible()
    page.locator('#lightboxPhotoMode').click()
    expect(pin).to_be_hidden()
    page.evaluate('closeLightbox()')
    Image.new('RGB', (904, 900), 'white').save(tmp_path / 'birds.jpg')
    panel = _open(page, live_server, photo)
    expect(panel).to_contain_text('The original frame changed')
    expect(panel.get_by_text('Confirm ID')).to_have_count(0)
    expect(page.locator('#lightboxPins button')).to_have_count(0)


def test_a_stale_tab_cannot_overwrite_a_newer_subject_decision(live_server, tmp_path, page):
    db = live_server['db']
    photo = _scene(live_server, tmp_path)
    panel = _open(page, live_server, photo)
    expect(panel.get_by_text('Confirm ID')).to_be_visible()
    row = subject_identifications.subjects(db, photo)[0]
    subject_identifications.decide(db, photo, {
        'observed_workspace_id': db.require_workspace_id(), 'review_version': row['review_version'],
        'detection_id': row['detection_id'], 'status': 'unknown',
    })
    _click(panel, 'Confirm ID')
    expect(panel.get_by_role('alert')).to_contain_text('identification changed')
    _click(panel, 'Reload subjects')
    expect(panel.locator('h2')).to_have_text('Unknown')
    assert not db.photo_keywords.get_for_photo(photo)


def test_detached_decision_uses_saved_region_and_can_be_cleared(live_server, tmp_path, page):
    db = live_server['db']
    photo = _scene(live_server, tmp_path)
    row = subject_identifications.subjects(db, photo)[1]
    saved = subject_identifications.decide(db, photo, {
        'observed_workspace_id': db.require_workspace_id(), 'review_version': row['review_version'],
        'detection_id': row['detection_id'], 'status': 'confirmed', 'species': 'Little Bee-eater',
    })
    db.detections.clear(photo)
    db.commit()
    panel = _open(page, live_server, photo)
    expect(panel).to_contain_text('No matching detection')
    expect(panel.locator('.id-subject canvas')).to_have_count(1)
    expect(panel.locator('h2')).to_have_text('Little Bee-eater')
    _click(panel, 'Clear decision')
    with page.expect_request('**/subject-identifications') as write:
        _click(panel, 'Clear decision')
    assert write.value.post_data_json['observation_id'] == saved['observation_id']
    assert 'detection_id' not in write.value.post_data_json
    expect(panel).to_contain_text('No localized subjects')
    assert not db.photo_keywords.get_for_photo(photo)


def test_late_original_never_shows_on_another_photo(live_server, tmp_path, page):
    photo = _scene(live_server, tmp_path)
    held = []
    page.route(f'**/photos/{photo}/preview?view=subject*', lambda route: held.append(route))
    with page.expect_request(f'**/photos/{photo}/preview?view=subject*'):
        panel = _open(page, live_server, photo)
    page.keyboard.press('ArrowRight')
    expect(panel).to_contain_text('Verify the original frame')
    with page.expect_response(f'**/photos/{photo}/preview?view=subject*'):
        held[0].continue_()
    expect(panel.get_by_text('Confirm ID')).to_have_count(0)
    expect(page.locator('#lightboxPins button')).to_have_count(0)


def test_edited_photo_uses_original_crop_and_preserves_unsaved_names(live_server, tmp_path, page):
    db = live_server['db']
    photo = _scene(live_server, tmp_path)
    db.set_photo_edit_recipe(photo, {'crop': {'x': .1, 'y': .1, 'w': .4, 'h': .7}})
    db.commit()
    panel = _open(page, live_server, photo)
    panel.get_by_text('View original crop').click(timeout=5000)
    expect(panel.locator('details canvas')).to_be_visible()
    expect(page.locator('#lightboxPins')).to_be_hidden()
    _click(panel, 'Save possibilities')
    panel.get_by_label('Possible species').nth(1).fill('Green Bee-eater')
    panel.locator('.id-subject').nth(1).click()
    expect(panel).to_contain_text('Models disagree')
    panel.locator('.id-subject').first.click()
    expect(panel.get_by_label('Possible species').nth(1)).to_have_value('Green Bee-eater')
    assert all(row['status'] == 'unreviewed' for row in subject_identifications.subjects(db, photo))


def test_undo_last_id_does_not_undo_a_later_rating(live_server, tmp_path, page):
    db = live_server['db']
    photo = _scene(live_server, tmp_path)
    panel = _open(page, live_server, photo)
    _click(panel, 'Confirm ID')
    expect(panel.locator('.id-status')).to_have_text('Confirmed')
    stars = page.get_by_role('group', name='Star rating')
    stars.get_by_role('button', name='4 stars').click()
    expect(stars).to_have_attribute('aria-busy', 'false')
    with page.expect_response('**/api/undo') as response:
        _click(panel, 'Undo last ID')
    assert response.value.status == 409
    expect(stars.locator('button.lit')).to_have_count(4)
    assert subject_identifications.subjects(db, photo)[0]['status'] == 'confirmed'
