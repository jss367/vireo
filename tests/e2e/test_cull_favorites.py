"""Favorites-first culling: scope, existing picks, comparison and explicit rejection."""
import io
import json
import re

import pytest
from PIL import Image
from playwright.sync_api import expect

from e2e.in_page_dialogs import answer_dialogs
from e2e.module_pages import install_page_module_exposure


def _comparison_image(route):
    route.fulfill(content_type='image/svg+xml', body='<svg xmlns="http://www.w3.org/2000/svg" width="800" height="600"/>')


@pytest.fixture
def page(browser, page):
    """The Cull page's modules as ``pageModules.<file>`` and its state as
    ``cullState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    # The synthetic encounters include photos with no original on disk.
    page.route('**/photos/*/full', _comparison_image)
    return install_page_module_exposure(page, "cull", "cullState")


def _results():
    photos = []
    encounters = []
    for _index, (species, date, count) in enumerate([
        ('Great blue heron', '2024-03-10', 9),
        ('Great blue heron', '2024-03-11', 3),
        ('American robin', '2024-03-10', 3),
    ]):
        ids = []
        for number in range(count):
            photo_id = len(photos) + 1
            ids.append(photo_id)
            photos.append({
                'id': photo_id, 'filename': f'{species}-{photo_id}.jpg',
                'timestamp': f'{date}T08:00:{number:02}',
                'confirmed_species': species, 'species_top5': [[species, 0.99]],
                'label': 'KEEP', 'automatic_keep_eligible': True, 'quality_composite': 0.99 - number / 100,
                # Four confirmed picks must survive both the AI rejection
                # label and the three-suggestion limit.
                'flag': 'flagged' if photo_id in [1, 2, 3, 4] else 'none',
                'flag_confirmation_status': 'confirmed' if photo_id in [1, 2, 3, 4] else 'unverified',
            })
        encounters.append({
            'photo_ids': ids, 'species': [species], 'burst_count': 2,
            'bursts': [{'photo_ids': ids[:2]}, {'photo_ids': ids[2:]}],
            'time_range': [f'{date}T08:00:00', f'{date}T08:00:09'],
        })
    for p in photos[:4]:
        p['label'] = 'REJECT'
    photos[8]['label'] = 'REJECT'
    return {'photos': photos, 'encounters': encounters, 'summary': {}}


def _open(page, live_server, results=None, requests=None, cards=None):
    results = results or _results()
    page.route('**/api/pipeline/cull-results', lambda route: route.fulfill(json={'results': results}))

    def recompute(route):
        body = route.request.post_data_json
        if requests is not None:
            requests.append(body)
        ids = body.get('photo_ids', [p['id'] for p in results['photos']])
        scoped = json.loads(json.dumps(results))
        scoped['photos'] = [p for p in scoped['photos'] if p['id'] in ids]
        for encounter in scoped['encounters']:
            encounter['photo_ids'] = [i for i in encounter['photo_ids'] if i in ids]
        route.fulfill(json=scoped)

    page.route('**/api/pipeline/regroup-live', recompute)
    page.route('**/api/pipeline/reflow', recompute)
    page.goto(live_server['url'] + '/cull')
    expect(page.locator('.cull-card')).to_have_count(cards if cards is not None else len(results['photos']))


def _select(page, name):
    page.locator('#cullSpeciesSummary').click()
    page.locator('#cullSpeciesOptions label').filter(has_text=name).locator('input').check()
    page.locator('#cullSpeciesSummary').click()
    expect(page.locator('#cullStatus')).to_contain_text('Analysis complete')


def _card(page, photo_id):
    return page.locator(f'.cull-card[data-photo-id="{photo_id}"]')


def test_favorites_include_all_existing_picks_and_only_three_suggestions_per_day(live_server, page):
    _open(page, live_server)
    heron = page.locator('.species-section').filter(has_text='Great blue heron')
    expect(heron.locator('.cull-favorite-card')).to_have_count(10)  # 4 picks + 3 per day
    expect(heron.locator('.cull-favorite-card').filter(has_text='Picked by you')).to_have_count(4)
    expect(heron.locator('.cull-favorite-card').filter(has_text='Suggested')).to_have_count(6)
    expect(_card(page, 8)).to_have_class('cull-card review')
    expect(_card(page, 9)).to_have_class('cull-card review')  # AI REJECT stays undecided
    expect(page.locator('#cullReviewRejected')).to_have_count(0)
    expect(_card(page, 1)).to_contain_text('Picked by you')


@pytest.mark.parametrize('confirmation', [None, 'unverified'])
def test_unconfirmed_flags_do_not_count_as_existing_picks(live_server, page, confirmation):
    results = _results()
    for photo in results['photos'][:4]:
        if confirmation is None:
            photo.pop('flag_confirmation_status')
        else:
            photo['flag_confirmation_status'] = confirmation
    # Neither a bare keep flag nor a bare reject flag proves a user decision.
    results['photos'][3]['flag'] = 'rejected'
    _open(page, live_server, results)
    heron = _section(page, 'Great blue heron')
    expect(heron.locator('.cull-favorite-card')).to_have_count(6)
    expect(heron.locator('.cull-favorite-card').filter(has_text='Picked by you')).to_have_count(0)
    for photo_id in [1, 2, 3, 4]:
        expect(_card(page, photo_id)).to_have_class('cull-card review')
        expect(_card(page, photo_id)).to_contain_text('Undecided')
    expect(page.locator('#cullReviewRejected')).to_have_count(0)


def test_species_dates_scope_analysis_and_apply_without_touching_other_photos(live_server, page):
    requests = []
    _open(page, live_server, requests=requests)
    _select(page, 'Great blue heron')
    page.locator('#cullDateFrom').fill('2024-03-11')
    page.locator('#cullDateTo').fill('2024-03-11')
    expect(page.locator('.cull-card')).to_have_count(3)
    expect(page.locator('#applyBtn')).to_be_enabled()
    assert requests[-1]['photo_ids'] == [10, 11, 12]
    assert requests[-1]['save_cache'] is False
    assert 'collection_id' not in requests[-1]
    posted = []
    page.route('**/api/culling/apply', lambda route: (posted.append(route.request.post_data_json), route.fulfill(json={'ok': True})))
    _card(page, 10).get_by_role('button', name='Reject', exact=True).click()
    answer_dialogs(page)
    page.locator('#applyBtn').click()
    expect(page.locator('#cullStatus')).to_contain_text('Flags saved')
    # The reject is recorded against the kept photo of its encounter, by the
    # measurement the two share (both are in one encounter: the quality rank).
    assert posted == [{'keepers': [11, 12], 'rejects': [10], 'unflag': [], 'rejections': [{
        'photo_id': 10, 'keeper_photo_id': 11,
        'comparison': {'basis': 'quality', 'measurement_name': 'quality rank in encounter',
                       'photo': 0.99, 'keeper': 0.98, 'scope': 'encounter'},
    }]}]
    page.get_by_role('button', name='Clear filters', exact=True).click()
    expect(page.locator('.cull-card')).to_have_count(15)
    expect(_card(page, 1)).to_contain_text('Picked by you')


def test_species_picker_matches_all_search_terms_in_one_name(live_server, page):
    results = _results()
    results['photos'][0]['confirmed_species'] = 'Black-crowned night heron'
    results['photos'][1]['confirmed_species'] = 'Black skimmer'
    _open(page, live_server, results)
    page.locator('#cullSpeciesSummary').click()
    search = page.locator('#cullSpeciesSearch')
    options = page.locator('#cullSpeciesOptions label')
    for query in ['black heron', '  HERON   Black ', 'black-crowned']:
        search.fill(query)
        expect(options).to_have_text(['Black-crowned night heron (1)'])
    search.fill('skimmer heron')
    expect(options).to_have_count(0)
    search.clear()
    expect(options).to_have_count(4)


def test_species_picker_sorts_by_count_or_name(live_server, page):
    _open(page, live_server)
    page.locator('#cullSpeciesSummary').click()
    options = page.locator('#cullSpeciesOptions label')
    sort = page.get_by_label('Sort by', exact=True)
    expect(options).to_have_text(['Great blue heron (12)', 'American robin (3)'])
    sort.select_option('fewest')
    expect(options).to_have_text(['American robin (3)', 'Great blue heron (12)'])
    sort.select_option('most')
    sort.select_option('name')
    expect(options).to_have_text(['American robin (3)', 'Great blue heron (12)'])


def test_multi_species_selection_keeps_favorites_separate_and_can_expand_again(live_server, page):
    requests = []
    _open(page, live_server, requests=requests)
    _select(page, 'Great blue heron')
    expect(page.locator('.species-section')).to_have_count(1)
    _select(page, 'American robin')
    expect(page.locator('.species-section')).to_have_count(2)
    assert set(requests[-1]['photo_ids']) == set(range(1, 16))
    page.get_by_role('button', name='Clear filters', exact=True).click()
    expect(page.locator('.species-section')).to_have_count(2)
    assert 'photo_ids' not in requests[-1]


def _section(page, species):
    # Match on the header: a two-species card names the other species too.
    return page.locator('.species-section').filter(
        has=page.locator('.species-name', has_text=species))


def _two_species_results():
    """A heron-and-robin frame (confirmed both) and one whose two boxes
    carry different top predictions, among single-species frames."""
    results = _results()
    photos = {p['id']: p for p in results['photos']}
    photos[13]['confirmed_species_list'] = ['American robin', 'Great blue heron']
    photos[14].pop('confirmed_species')
    photos[14]['species_top5'] = [['American robin', 0.9], ['Great blue heron', 0.7]]
    photos[14]['subjects'] = [
        {'detection_id': 1, 'predictions': [['American robin', 0.9, 'm']]},
        {'detection_id': 2, 'predictions': [['Great blue heron', 0.7, 'm']]},
    ]
    return results


def test_two_species_photo_is_listed_under_each_species_and_counted_once(live_server, page):
    results = _two_species_results()
    _open(page, live_server, results, cards=17)
    heron = _section(page, 'Great blue heron')
    robin = _section(page, 'American robin')
    expect(heron.locator('.species-stats')).to_contain_text('14 photos')
    expect(robin.locator('.species-stats')).to_contain_text('3 photos')
    expect(page.locator('.summary-bar [data-view="all"]')).to_contain_text('15')
    expect(page.locator('.summary-stat').filter(has_text='Under 2+ species')).to_contain_text('2')
    expect(heron.locator('.cull-card[data-photo-id="13"]')).to_contain_text('Also under American robin')
    expect(robin.locator('.cull-card[data-photo-id="14"]')).to_contain_text('Also under Great blue heron')

    # One decision covers both listings; the page-wide count stays at one.
    heron.locator('.cull-card[data-photo-id="14"]').get_by_role('button', name='Reject', exact=True).click()
    expect(page.locator('.cull-card[data-photo-id="14"].reject')).to_have_count(2)
    expect(page.locator('#cullReviewRejected')).to_have_text('Review rejected (1)')

    page.locator('#cullSpeciesSummary').click()
    expect(page.locator('#cullSpeciesOptions label').filter(has_text='American robin')).to_have_text('American robin (3)')
    expect(page.locator('#cullSpeciesOptions label').filter(has_text='Great blue heron')).to_have_text('Great blue heron (14)')
    page.locator('#cullSpeciesSummary').click()

    posted = []
    page.route('**/api/culling/apply', lambda route: (posted.append(route.request.post_data_json), route.fulfill(json={'ok': True})))
    answer_dialogs(page)
    page.locator('#applyBtn').click()
    expect(page.locator('#cullStatus')).to_contain_text('Flags saved')
    assert posted[0]['rejects'] == [14]
    assert len(posted[0]['keepers']) == len(set(posted[0]['keepers']))


def test_species_filter_finds_a_two_species_photo_under_either_species(live_server, page):
    requests = []
    _open(page, live_server, _two_species_results(), requests, cards=17)
    _select(page, 'American robin')
    expect(page.locator('.species-section')).to_have_count(1)
    expect(page.locator('.cull-card')).to_have_count(3)
    assert set(requests[-1]['photo_ids']) == {13, 14, 15}


def test_pinning_a_favorite_survives_recompute_and_filter_changes(live_server, page):
    _open(page, live_server)
    _card(page, 9).get_by_role('button', name='Add favorite', exact=True).click()
    expect(_card(page, 9)).to_contain_text('Picked by you')
    page.get_by_role('button', name='Analyze again', exact=True).click()
    expect(page.locator('#cullStatus')).to_contain_text('1 pinned decision kept')
    expect(_card(page, 9)).to_contain_text('Picked by you')
    _select(page, 'American robin')
    expect(_card(page, 9)).to_have_count(0)
    page.get_by_role('button', name='Clear filters', exact=True).click()
    expect(_card(page, 9)).to_contain_text('Picked by you')
    assert page.evaluate('cullState.cullManualDecisions[9]') == 'keep'


def _frame(width):
    buf = io.BytesIO()
    Image.new('RGB', (width, width * 2 // 3), 'green').save(buf, format='JPEG')
    return buf.getvalue()


def _compare_frames(page):
    preview, original = _frame(960), _frame(3600)
    page.route('**/photos/*/full', lambda route: route.fulfill(content_type='image/jpeg', body=preview))
    page.route('**/photos/*/original', lambda route: route.fulfill(content_type='image/jpeg', body=original))


def test_comparison_preserves_reference_navigation_and_links_zoom(live_server, page):
    _compare_frames(page)
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    _open(page, live_server)
    _card(page, 2).get_by_role('button', name='Select reference:', exact=False).click()
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    expect(page.locator('#browseCompareOverlay')).to_have_class('browse-compare-overlay active')
    assert not errors, errors
    expect(page.locator('#browseCompareImgA')).to_have_attribute('data-photo-id', '2')
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '8')
    expect(page.get_by_role('button', name='Add to favorites', exact=True)).to_be_enabled()
    page.locator('#browseCompareImgA').dblclick()
    expect(page.locator('#browseCompareZoomA')).to_have_text('200%')
    expect(page.locator('#browseCompareZoomB')).to_have_text('200%')
    page.keyboard.press('ArrowRight')
    expect(page.locator('#browseCompareImgA')).to_have_attribute('data-photo-id', '2')
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '9')
    page.get_by_role('button', name='Add to favorites', exact=True).click()
    expect(_card(page, 9)).to_contain_text('Picked by you')
    expect(page.locator('#browseCompareImgA')).to_have_attribute('data-photo-id', '2')
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '8')
    page.keyboard.press('Escape')
    expect(page.locator('#browseCompareOverlay')).to_have_class('browse-compare-overlay')


def test_reject_cannot_advance_again_before_the_next_photo_loads(live_server, page):
    results = _results()
    for photo in results['photos'][7:9]:
        photo.update(flag='rejected', flag_confirmation_status='confirmed')
    pending = []
    page.route('**/photos/9/full', lambda route: pending.append(route))
    _open(page, live_server, results)
    _card(page, 2).get_by_role('button', name='Select reference:', exact=False).click()
    page.locator('#cullReviewRejected').click()
    page.locator('.cull-reject-preview').first.click()
    actions = page.locator('.cull-compare-actions')
    reject = actions.get_by_role('button', name='Reject', exact=True)
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '8')
    with page.expect_request('**/photos/9/full'):
        reject.click()
    expect(page.locator('#browseCompareImgB')).to_be_hidden()
    expect(page.locator('#browseCompareWrapB')).to_contain_text('Loading')
    expect(page.locator('#cullCompareBadgeB')).to_be_hidden()
    expect(page.locator('#cullCompareBadgeA')).to_be_visible()
    expect(page.locator('#browseCompareImgA')).to_be_visible()
    expect(actions.locator('button:enabled')).to_have_count(0)
    # Dispatch even to a disabled button to exercise the decision guard.
    reject.dispatch_event('click')
    assert page.evaluate('cullState.cullManualDecisions') == {'8': 'reject'}
    assert page.evaluate('cullState.cullRejectKeepers') == {'8': 2}
    _comparison_image(pending.pop())
    expect(reject).to_be_enabled()
    expect(page.locator('#browseCompareImgB')).to_be_visible()
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '9')
    reject.click()
    assert page.evaluate('cullState.cullRejectKeepers') == {'8': 2, '9': 2}


@pytest.mark.parametrize('reopen', [False, True], ids=['next', 'close-and-reopen'])
def test_superseded_decode_cannot_unlock_the_new_comparison(live_server, page, reopen):
    _open(page, live_server)
    # Resolve the first decode after navigating while the second is still pending.
    page.evaluate('''() => {
        const decode = HTMLImageElement.prototype.decode;
        window.reveal = {};
        HTMLImageElement.prototype.decode = async function() {
            const id = this.dataset.photoId;
            await decode.call(this);
            if (this.id === 'browseCompareImgB') {
                await new Promise(resolve => { reveal[id] = resolve; });
            }
        };
    }''')
    _card(page, 1).get_by_role('button', name='Select reference:', exact=False).click()
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    page.wait_for_function('!!window.reveal[8]')
    if reopen:
        page.keyboard.press('Escape')
        _card(page, 9).get_by_role('button', name='Compare:', exact=False).click()
    else:
        page.locator('#browseCompareNext').click()
    page.wait_for_function('!!window.reveal[9]')
    page.evaluate('window.reveal[8]()')
    right = page.locator('#browseCompareImgB')
    expect(right).to_have_attribute('data-photo-id', '9')
    expect(right).to_be_hidden()
    reject = page.locator('.cull-compare-actions').get_by_role('button', name='Reject', exact=True)
    expect(reject).to_be_disabled()
    page.evaluate('window.reveal[9]()')
    expect(right).to_be_visible()
    expect(reject).to_be_enabled()
    reject.click()
    assert page.evaluate('cullState.cullRejectKeepers') == {'9': 1}


def test_failed_reference_blocks_decisions_until_retry(live_server, page):
    _open(page, live_server)
    _card(page, 1).get_by_role('button', name='Select reference:', exact=False).click()
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    reject = page.locator('.cull-compare-actions').get_by_role('button', name='Reject', exact=True)
    expect(reject).to_be_enabled()
    page.route('**/photos/2/full', lambda route: route.fulfill(status=404), times=1)
    page.locator('#cullCompareReference').select_option('2')
    left = page.locator('#browseCompareWrapA')
    expect(left).to_contain_text('Photo unavailable')
    expect(page.locator('#browseCompareImgA')).to_be_hidden()
    expect(reject).to_be_disabled()
    reject.dispatch_event('click')
    assert page.evaluate('cullState.cullManualDecisions') == {}
    left.get_by_role('button', name='Try again').click()
    expect(reject).to_be_enabled()
    expect(page.locator('#browseCompareImgA')).to_be_visible()
    expect(page.locator('.browse-compare-zoom-badge')).to_have_text(['Fit', 'Fit'])
    reject.click()
    assert page.evaluate('cullState.cullRejectKeepers') == {'8': 2}


def test_comparison_badges_follow_cull_decisions_and_the_selected_reference(live_server, page):
    results = _results()
    results['photos'][8].update(flag='rejected', flag_confirmation_status='confirmed')
    _open(page, live_server, results)
    page.locator('#cullReviewRejected').click()
    page.get_by_role('button', name='Inspect Great blue heron-9.jpg', exact=True).click()
    left = page.locator('#browseCompareWrapA .cull-compare-badge')
    right = page.locator('#browseCompareWrapB .cull-compare-badge')
    expect(left).to_be_visible()
    expect(left).to_have_text('KEEP')
    expect(right).to_be_visible()
    expect(right).to_have_text('REJECT')
    expect(page.locator('#browseCompareImgA')).to_have_accessible_description('KEEP')
    expect(page.locator('#browseCompareImgB')).to_have_accessible_description('REJECT')

    page.get_by_label('Favorite reference').select_option('5')
    expect(left).to_have_text('Suggested keep')
    expect(right).to_have_text('REJECT')
    page.keyboard.press('Escape')

    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    expect(right).to_have_text('Undecided')
    page.locator('#browseCompareNext').click()
    expect(right).to_have_text('REJECT')
    page.locator('.cull-compare-actions').get_by_role('button', name='Keep undecided').click()
    expect(right).to_have_text('Undecided')
    expect(page.locator('#browseCompareMetaB')).not_to_contain_text('rejected')
    page.locator('.cull-compare-actions').get_by_role('button', name='Reject', exact=True).click()
    expect(right).to_have_text('REJECT')


def test_apply_leaves_unreviewed_photos_unflagged(live_server, page):
    _open(page, live_server)
    posted = []
    page.route('**/api/culling/apply', lambda route: (posted.append(route.request.post_data_json), route.fulfill(json={'ok': True})))
    answer_dialogs(page)
    page.locator('#applyBtn').click()
    expect(page.locator('#cullStatus')).to_contain_text('Flags saved')
    assert posted[0]['rejects'] == []
    assert 8 not in posted[0]['keepers'] and 9 not in posted[0]['keepers']


def test_rejected_review_counts_companions_and_retains_failed_deletions(live_server, page):
    _open(page, live_server)
    _card(page, 8).get_by_role('button', name='Reject', exact=True).click()
    _card(page, 9).get_by_role('button', name='Reject', exact=True).click()
    page.locator('#cullReviewRejected').click()
    expect(page.locator('#cullRejectedCount')).to_have_text('2 rejected photos in this selection')
    page.route('**/api/photos/companion-count', lambda route: route.fulfill(json={'count': 2}))
    page.locator('#cullDeleteRejected').click()
    expect(page.locator('#deleteModal')).to_have_class('modal-overlay open')
    expect(page.locator('#deleteCompanionLabel')).to_contain_text('2 companion files')
    assert page.evaluate('_deletePhotoIds') == [8, 9]
    # Exercise the callback with the same partial-failure result the existing
    # deletion job returns, without touching any real source files.
    page.evaluate('''() => { _deleteCallback({deleted: 1, failed_photo_ids: [9]}); hideDeleteModal(); }''')
    expect(_card(page, 8)).to_have_count(0)
    expect(_card(page, 9)).to_have_class('cull-card reject')
    assert 8 not in page.evaluate('cullState.cullSourceResults.photos.map(p => p.id)')


def test_missing_dates_and_empty_scope_do_not_fall_back_to_all_photos(live_server, page):
    results = _results()
    results['photos'][0]['timestamp'] = None
    requests = []
    _open(page, live_server, results, requests)
    page.locator('#cullDateFrom').fill('2024-03-11')
    expect(page.locator('#applyBtn')).to_be_enabled()
    assert requests[-1]['photo_ids'] == [10, 11, 12]
    page.locator('#cullDateFrom').fill('2025-01-01')
    expect(page.locator('.cull-card')).to_have_count(0)
    expect(page.locator('#applyBtn')).not_to_be_visible()
    assert len(requests) == 1
    page.get_by_role('button', name='Clear filters', exact=True).click()
    expect(_card(page, 1)).to_contain_text('Picked by you')


def test_favorites_prefer_different_encounters_before_adjacent_frames(live_server, page):
    results = _results()
    results['photos'] = results['photos'][4:8]
    for photo in results['photos']:
        photo['flag'] = 'none'
    results['encounters'] = [
        {'photo_ids': [5, 6], 'species': ['Great blue heron']},
        {'photo_ids': [7], 'species': ['Great blue heron']},
        {'photo_ids': [8], 'species': ['Great blue heron']},
    ]
    _open(page, live_server, results)
    expect(_card(page, 5)).to_contain_text('Suggested')
    expect(_card(page, 7)).to_contain_text('Suggested')
    expect(_card(page, 8)).to_contain_text('Suggested')
    expect(_card(page, 6)).to_contain_text('Undecided')


def test_lightbox_flag_changes_move_the_photo_into_favorites(live_server, page):
    _open(page, live_server)
    page.evaluate("document.dispatchEvent(new CustomEvent('lightbox:flagchanged', {detail: {photoId: 9, flag: 'flagged'}}))")
    expect(_card(page, 9)).to_contain_text('Picked by you')
    assert page.evaluate('cullState.cullSourceResults.photos.find(p => p.id === 9).flag') == 'flagged'


def test_late_analysis_cannot_replace_a_new_empty_selection(live_server, page):
    _open(page, live_server)
    pending = []
    page.route('**/api/pipeline/regroup-live', lambda route: pending.append(route))
    page.locator('#cullDateTo').fill('2024-03-10')
    page.wait_for_function('cullState.cullAnalysisPending === 1')
    page.locator('#cullDateFrom').fill('2025-01-01')
    expect(page.locator('.cull-card')).to_have_count(0)
    pending[0].fulfill(json=_results())
    page.wait_for_function('cullState.cullAnalysisPending === 0')
    expect(page.locator('.cull-card')).to_have_count(0)
    expect(page.locator('#applyBtn')).not_to_be_visible()


def test_failed_scoped_analysis_requires_a_successful_retry_before_apply(live_server, page):
    _open(page, live_server)
    page.route('**/api/pipeline/regroup-live', lambda route: route.fulfill(status=503, json={'error': 'Try again'}))
    page.locator('#cullDateFrom').fill('2024-03-11')
    expect(page.locator('#cullStatus')).to_contain_text('Try again')
    expect(page.locator('#applyBtn')).to_be_disabled()
    page.route('**/api/pipeline/regroup-live', lambda route: route.fulfill(json=_results()))
    page.get_by_role('button', name='Retry analysis', exact=True).click()
    expect(page.locator('#applyBtn')).to_be_enabled()
    expect(page.locator('.cull-card')).to_have_count(3)


def test_collection_and_date_filters_analyze_only_their_intersection(live_server, page):
    page.route('**/api/dashboard/options', lambda route: route.fulfill(json={'collections': [{'id': 123, 'name': 'Heron outing'}]}))
    requests = []
    _open(page, live_server, requests=requests)
    results = _results()
    collection_ids = [1, 2, 9, 10]

    def scoped_collection(route):
        body = route.request.post_data_json
        requests.append(body)
        ids = body.get('photo_ids', collection_ids)
        response = json.loads(json.dumps(results))
        response['photos'] = [p for p in response['photos'] if p['id'] in ids]
        route.fulfill(json=response)

    page.route('**/api/pipeline/regroup-live', scoped_collection)
    page.locator('#cullDateFrom').fill('2024-03-11')
    expect(page.locator('#applyBtn')).to_be_enabled()
    page.locator('#cullCollection').select_option('123')
    expect(page.locator('.cull-card')).to_have_count(1)
    expect(page.locator('#applyBtn')).to_be_enabled()
    assert requests[-2]['collection_id'] == 123
    assert requests[-1]['photo_ids'] == [10]
    assert 'collection_id' not in requests[-1]


def test_date_can_be_chosen_before_the_first_analysis(live_server, page):
    page.route('**/api/pipeline/cull-results', lambda route: route.fulfill(json={'results': None}))
    requests = []
    results = _results()

    def analyze(route):
        body = route.request.post_data_json
        requests.append(body)
        route.fulfill(json=results)

    page.route('**/api/pipeline/regroup-live', analyze)
    page.goto(live_server['url'] + '/cull')
    page.locator('#cullDateFrom').fill('2024-03-11')
    page.get_by_role('button', name='Analyze for Culling', exact=True).click()
    expect(page.locator('#applyBtn')).to_be_enabled()
    expect(page.locator('.cull-card')).to_have_count(3)
    assert len(requests) == 2
    assert 'photo_ids' not in requests[0]
    assert requests[1]['photo_ids'] == [10, 11, 12]


@pytest.mark.parametrize('picks', [True, False])
def test_cull_header_leaves_the_first_screen_to_the_photos(live_server, page, picks):
    """The first photo starts in the top 45% of a laptop window, with or
    without favorites, and the totals read as one line."""
    results = _results()
    if not picks:
        # No pick and nothing eligible to suggest: the Favorites block is empty.
        for photo in results['photos']:
            photo.update(flag='none', flag_confirmation_status='unverified',
                         label='REVIEW', automatic_keep_eligible=False)
    page.set_viewport_size({'width': 1440, 'height': 900})
    _open(page, live_server, results)

    first = page.locator('.cull-card img').first.bounding_box()
    assert first['y'] <= 405, first
    assert page.locator('.summary-bar').bounding_box()['height'] <= 44
    expect(page.locator('#cullScope')).to_contain_text('15 photos')

    heron = _section(page, 'Great blue heron')
    favorites = heron.locator('.cull-favorites')
    if picks:
        expect(favorites.locator('.cull-favorite-card')).to_have_count(10)
    else:
        expect(favorites).to_contain_text('No favorites yet')
        expect(favorites.locator('.cull-card')).to_have_count(0)
        assert favorites.bounding_box()['height'] <= 52


def test_inspect_pair_sequence_manual_center_and_flip(live_server, page):
    buf = io.BytesIO()
    Image.new('RGB', (256, 256), 'green').save(buf, format='JPEG')
    jpeg = buf.getvalue()
    page.route('**/photos/*/preview?size=1920&view=source', lambda r: r.fulfill(content_type='image/jpeg', body=jpeg))

    def crop(route):
        manual = 'center=' in route.request.url
        route.fulfill(content_type='image/jpeg', body=jpeg, headers={
            'X-Vireo-Focus-Basis': 'point' if manual else 'eye',
            'X-Vireo-Focus-Raster-Size': '1000,1000', 'X-Vireo-Focus-Window': '372,372,628,628',
            'X-Vireo-Focus-Center': '.5,.5', 'X-Vireo-Focus-Original-Scale': '1',
            **({} if manual else {'X-Vireo-Focus-Eye-Detail': '42', 'X-Vireo-Focus-Eye-Box': '.48,.48,.04,.04'}),
        })
    page.route('**/photos/*/focus-crop?*', crop)
    _open(page, live_server)
    _card(page, 2).get_by_role('button', name='Select reference:', exact=False).click()
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    page.get_by_role('button', name='Inspect pair').click()
    panes = page.locator('#cullInspectPair article')
    expect(panes.first).to_contain_text('heron-2.jpg')
    expect(page.locator('#cullBlink')).to_be_enabled()
    page.keyboard.press('Shift+F')
    expect(page.locator('#cullBlinkView')).to_contain_text('heron-2.jpg')
    page.keyboard.press('Shift+F')
    expect(page.locator('#cullBlinkView')).to_contain_text('heron-8.jpg')
    # F alone expands the dialog and leaves the crops as they were.
    page.keyboard.press('f')
    expect(page.locator('#cullInspection')).to_have_class(re.compile(r'\bcull-expanded\b'))
    expect(page.locator('#cullBlinkView')).to_contain_text('heron-8.jpg')
    page.keyboard.press('f')
    expect(page.locator('#cullInspection')).not_to_have_class(re.compile(r'\bcull-expanded\b'))
    page.get_by_label('Show sharpness measurements').check()
    expect(panes.last.locator('small')).to_contain_text('eye detail 42')
    expect(panes.last.locator('.inspect-eye')).to_be_visible()
    panes.last.locator('.inspect-frame img').click()
    expect(panes.last).to_contain_text('Manual location')
    expect(panes.last.locator('.inspect-eye')).to_be_hidden()
    expect(panes.last.locator('small')).not_to_contain_text('eye detail')
    page.locator('#cullFilm button').last.click()
    expect(panes.last).to_contain_text('heron-9.jpg')
    page.keyboard.press('Escape')
    expect(page.locator('#cullInspection')).not_to_be_visible()
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '8')


def test_cull_focus_crops_follow_the_swapped_pair_reference(live_server, page):
    _open(page, live_server)
    _card(page, 2).get_by_role('button', name='Select reference:', exact=False).click()
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    page.get_by_role('button', name='Inspect pair').click()
    panes = page.locator('#cullInspectPair article')
    page.locator('#grmFilmstrip [data-frame="2"]').click()
    expect(panes.first).to_contain_text('heron-8.jpg')
    expect(panes.last).to_contain_text('heron-2.jpg')
    page.locator('#grmFilmstrip [data-frame="7"]').click()
    expect(panes.first).to_contain_text('heron-8.jpg')
    expect(panes.last).to_contain_text('heron-7.jpg')
    page.locator('#cullFilm button').last.click()
    expect(panes.first).to_contain_text('heron-8.jpg')
    expect(panes.last).to_contain_text('heron-9.jpg')
    expect(page.locator('#grmFilmstrip .reference')).to_have_attribute('data-frame', '8')


def test_view_species_header_and_inspect_burst_run_from_card_data(live_server, page):
    """Rendered cards and species headers carry data attributes, not inline
    handlers: View opens the lightbox on the card's scene group, the header
    collapses its species, and Inspect burst opens the inspector."""
    _open(page, live_server)
    _card(page, 8).locator('.cull-image-button').hover()
    _card(page, 8).get_by_role('button', name='View', exact=True).click()
    expect(page.locator('#lightboxOverlay')).to_have_class(re.compile(r'\bactive\b'))
    assert page.evaluate('_lightboxPhotoList.map(p => p.id)') == list(range(1, 10))
    page.keyboard.press('Escape')
    expect(page.locator('#lightboxOverlay')).not_to_have_class(re.compile(r'\bactive\b'))

    heron = _section(page, 'Great blue heron')
    expect(heron.locator('.species-body')).to_be_visible()
    heron.locator('.species-name').click()
    expect(heron.locator('.species-body')).to_be_hidden()
    assert page.evaluate('cullState.expandedSpecies[0]') is False
    heron.locator('.species-header').click()
    expect(heron.locator('.species-body')).to_be_visible()

    _card(page, 8).locator('.cull-image-button').hover()
    _card(page, 8).get_by_role('button', name='Inspect burst', exact=True).click()
    expect(page.locator('#cullInspection')).to_be_visible()
    expect(page.locator('#cullInspectPair article').last).to_contain_text('heron-8.jpg')


def test_cull_burst_grid_pins_without_writing_and_keeps_the_compared_favorite(live_server, page):
    results = _results()
    for photo in results['photos']:
        photo.update(eye_x=.4, eye_y=.3)
    writes = []
    page.on('request', lambda request: writes.append(request.url) if '/api/culling/apply' in request.url else None)
    _open(page, live_server, results)
    _card(page, 8).locator('.cull-image-button').hover()
    _card(page, 8).get_by_role('button', name='Inspect burst', exact=True).click()
    cards = page.locator('#grmCandidates .grm-card')
    expect(cards).to_have_count(7)
    expect(page.locator('#grmEyeAlignBtn')).to_have_attribute('aria-pressed', 'true')
    eighth = cards.locator('xpath=self::*[@data-photo-id="8"]')
    eighth.locator('[data-vote="keep"]').click()
    expect(eighth).to_have_attribute('data-flag', 'keep')
    expect(page.locator('#cullPinStatus')).to_contain_text('Pinned')
    page.locator('#cullReleasePin').click()
    expect(eighth).to_have_attribute('data-flag', '')
    page.keyboard.press('v')
    expect(page.locator('#grmCandidates .grm-card:visible')).to_have_count(1)
    page.keyboard.press('Escape')
    _card(page, 2).get_by_role('button', name='Select reference:', exact=False).click()
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    page.get_by_role('button', name='Inspect pair').click()
    expect(page.locator('#grmOverlay')).to_have_attribute('data-layout', 'pair')
    expect(cards.first).to_have_attribute('data-photo-id', '2')
    eighth.locator('[data-vote="reject"]').click()
    expect(eighth).to_have_attribute('data-flag', 'reject')
    assert page.evaluate("cullState.cullRejectKeepers[8]") == 2
    assert page.evaluate("cullState.cullManualDecisions[8]") == 'reject'
    assert writes == []


def _guided_review():
    photos = []
    for pid, flag in enumerate(['flagged', 'rejected', 'none', 'rejected', 'rejected'], start=1):
        photo = {
            'id': pid, 'filename': f'warbler-{pid}.jpg', 'flag': flag, 'flag_confirmation_status': 'unverified',
            'confirmed_species': 'Yellow-rumped warbler', 'timestamp': '2026-12-27T23:59:59-08:00',
            'comparable_quality': {'detail': 1234, 'score': 0.72, 'measurement_name': 'Tenengrad'},
        }
        if flag != 'none':
            photo['flag_suggestion'] = {'flag': flag, 'source': 'Assistant', 'reason': 'A short note. More evidence.'}
        photos.append(photo)
    return {'photos': photos, 'encounters': [{'photo_ids': [1, 2, 3]}, {'photo_ids': [4, 5]}]}


def test_cull_fixed_selection_reviews_before_saving_and_keeps_deletion_separate(live_server, page):
    analysis, saved, removals = [], [], []
    page.route('**/api/pipeline/regroup-live', lambda route: analysis.append(route))
    page.route('**/api/culling/apply', lambda route: (saved.append(route.request.post_data_json), route.fulfill(json={'ok': True})))
    page.route('**/api/photos/companion-count', lambda route: removals.append(route))
    with page.expect_request('**/api/pipeline/regroup-live'):
        page.goto(live_server['url'] + '/cull?collection_id=42')
    expect(page.locator('#cullStatus')).to_have_class('is-running')
    expect(page.locator('#cullAnalyze')).to_be_disabled()
    expect(page.locator('#cullFilters')).to_be_hidden()
    assert analysis[0].request.post_data_json['collection_id'] == 42
    analysis[0].fulfill(json=_guided_review())
    expect(page.locator('#cullStatus')).to_have_class('is-ready')
    expect(page.locator('#cullTitle')).to_have_text('Yellow-rumped warbler')
    expect(page.locator('#cullScope')).to_have_text('December 27, 2026 · 5 photos')
    expect(page.locator('#applyBtn')).to_be_hidden()
    expect(page.locator('.cull-favorites h2')).to_have_text('Recommended keepers 1')
    expect(_card(page, 1).locator('.cull-reason')).to_be_hidden()
    _card(page, 1).locator('.cull-detail summary').click()
    expect(_card(page, 1).locator('.cull-reason')).to_contain_text('More evidence.')
    expect(_card(page, 1).get_by_text('Subject detail', exact=False)).to_be_visible()

    page.get_by_role('button', name='Review suggested rejects').click()
    expect(page.locator('.cull-card')).to_have_count(3)
    expect(page.locator('#cullReviewRejected')).to_have_count(0)
    _card(page, 2).get_by_role('button', name='Compare:', exact=False).click()
    expect(page.locator('#browseCompareImgA')).to_have_attribute('data-photo-id', '1')
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '2')
    expect(page.locator('#browseCompareWrapA .cull-compare-badge')).to_have_text('Suggested keep')
    expect(page.locator('#browseCompareWrapB .cull-compare-badge')).to_have_text('Suggested reject')
    page.locator('.cull-compare-actions').get_by_role('button', name='Keep undecided').click()
    # Removing a candidate advances to the next reject without skipping it.
    expect(page.locator('#browseCompareImgB')).to_have_attribute('data-photo-id', '4')
    page.keyboard.press('Escape')
    page.get_by_role('button', name='Accept 2 rejects').click()
    expect(page.locator('#cullContent')).to_contain_text('All suggested rejects reviewed')
    expect(page.locator('#applyBtn')).to_have_text('Save flags (3)')
    assert not saved and not removals

    page.locator('#cullReviewRejected').click()
    expect(page.locator('#cullRejectedPhotos img')).to_have_count(2)
    expect(page.locator('#cullDeleteRejected')).to_have_text('Delete 2 rejected photos…')
    page.get_by_role('button', name='Back to culling').click()
    page.locator('#applyBtn').click()
    expect(page.locator('#vireoConfirmDialog')).to_contain_text('1 unaccepted suggestion left unchanged')
    assert not saved and not removals
    page.locator('#vireoConfirmDialog [data-vireo-confirm=accept]').click()
    expect(page.locator('#cullStatus')).to_contain_text('Flags saved')
    assert saved[0]['keepers'] == []
    assert saved[0]['rejects'] == [4, 5]
    assert saved[0]['unflag'] == [2]
    assert not removals


def test_cull_grid_wraps_and_grouping_preserves_burst_navigation(live_server, page):
    page.set_viewport_size({'width': 860, 'height': 760})
    _open(page, live_server, _guided_review())
    for width in [860, 390]:
        page.set_viewport_size({'width': width, 'height': 760})
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        assert page.locator('.pose-strip').evaluate_all('grids => grids.every(g => g.scrollWidth <= g.clientWidth)')
        assert _card(page, 5).bounding_box()['y'] > _card(page, 2).bounding_box()['y']
    page.get_by_role('button', name='Group by encounter').click()
    expect(page.locator('.pose-group')).to_have_count(2)
    page.keyboard.press('ArrowRight')
    expect(page.locator('.pose-group.focused')).to_contain_text('Encounter 2')
    page.locator('[data-cull-action="group"]').click()
    expect(page.locator('.pose-group')).to_have_count(0)
    _card(page, 4).locator('.cull-image-button').hover()
    _card(page, 4).get_by_role('button', name='View', exact=True).click()
    assert page.evaluate('_lightboxPhotoList.map(p => p.id)') == [4, 5]


@pytest.mark.browser_context_args(device_scale_factor=2)
def test_compare_pan_and_actual_size_survive_reject_and_navigation(live_server, page):
    _compare_frames(page)
    _open(page, live_server)
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    left = page.locator('#browseCompareImgA')
    right = page.locator('#browseCompareImgB')
    badges = page.locator('.browse-compare-zoom-badge')
    controls = page.get_by_role('group', name='Linked zoom')
    expect(controls).to_be_visible()
    expect(badges).to_have_text(['Fit', 'Fit'])
    left.click()
    expect(badges).to_have_text(['100%', '100%'])
    dpr = page.evaluate('devicePixelRatio')
    assert dpr == 2
    assert left.bounding_box()['width'] * dpr == pytest.approx(3600, abs=0.1)

    def centers():
        return page.locator('.browse-compare-image').evaluate_all("""images => images.map(img => {
            const box = img.getBoundingClientRect(), pane = img.parentElement.getBoundingClientRect();
            return [box.x - pane.x + (box.width - pane.width)/2, box.y - pane.y + (box.height - pane.height)/2];
        })""")

    for side in ['B', 'A']:
        pane = page.locator('#browseCompareWrap' + side).bounding_box()
        x, y = pane['x'] + pane['width']/2, pane['y'] + pane['height']/2
        before = centers()
        page.mouse.move(x, y)
        page.mouse.down()
        page.mouse.move(x + 45, y + 30, steps=5)
        page.mouse.up()
        expect(badges).to_have_text(['100%', '100%'])
        for (x0, y0), (x1, y1) in zip(before, centers(), strict=True):
            assert (x1-x0, y1-y0) == pytest.approx((45, 30), abs=1)

    reference = page.locator('#browseCompareNameA').text_content()
    panned = centers()
    page.locator('.cull-compare-actions').get_by_role('button', name='Reject', exact=True).click()
    expect(right).to_have_attribute('data-photo-id', '9')
    expect(badges).to_have_text(['100%', '100%'])
    assert centers() == panned
    expect(page.locator('#browseCompareNameA')).to_have_text(reference)
    page.locator('#browseComparePrev').click()
    expect(right).to_have_attribute('data-photo-id', '8')
    expect(badges).to_have_text(['100%', '100%'])
    assert centers() == panned

    controls.get_by_role('button', name='400%').click()
    expect(badges).to_have_text(['400%', '400%'])
    assert right.bounding_box()['width'] * dpr == pytest.approx(14400, abs=0.1)
    controls.get_by_role('button', name='200%').click()
    expect(badges).to_have_text(['200%', '200%'])
    slider = controls.get_by_role('slider')
    slider.press('ArrowLeft')
    expect(right).to_have_attribute('data-photo-id', '8')
    expect(badges.first).not_to_have_text('200%')
    assert badges.first.text_content() == badges.last.text_content()
    controls.get_by_role('button', name='Fit').click()
    expect(badges).to_have_text(['Fit', 'Fit'])
    controls.get_by_role('button', name='100% · 1:1').click()
    expect(badges).to_have_text(['100%', '100%'])
    page.keyboard.press('Escape')
    _card(page, 9).get_by_role('button', name='Compare:', exact=False).click()
    expect(badges).to_have_text(['Fit', 'Fit'])


def test_compare_retains_detail_while_originals_change_or_fail(live_server, page):
    _compare_frames(page)
    delayed = []
    previews, originals = [], []
    page.route('**/photos/8/original', lambda route: delayed.append(route))
    page.route('**/photos/9/full', lambda route: previews.append(route))
    # Chromium can request the same original again for the visible image after
    # the preload finishes. Delay only the preload and serve both the same frame.
    original = _frame(2400)
    page.route('**/photos/9/original', lambda route: route.fulfill(content_type='image/jpeg', body=original))
    page.route('**/photos/9/original', lambda route: originals.append(route), times=1)
    _open(page, live_server)
    _card(page, 1).get_by_role('button', name='Select reference:', exact=False).click()
    page.evaluate("""() => {
        const decode = HTMLImageElement.prototype.decode;
        HTMLImageElement.prototype.decode = function() {
            if (this.id === 'browseCompareImgB' && this.src.endsWith('/9/full')) {
                window.decodingNextPreview = true;
            }
            return decode.call(this);
        };
    }""")
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    badges = page.locator('.browse-compare-zoom-badge')
    right = page.locator('#browseCompareImgB')
    controls = page.get_by_role('group', name='Linked zoom')
    with page.expect_request('**/photos/8/original'):
        controls.get_by_role('button', name='200%').click()
    expect(badges).to_have_text(['200%', 'Loading original…'])
    reject = page.locator('.cull-compare-actions').get_by_role('button', name='Reject', exact=True)
    with page.expect_request('**/photos/9/full'), page.expect_request('**/photos/9/original'):
        reject.click()
    expect(right).to_have_attribute('data-photo-id', '9')
    page.wait_for_function('window.decodingNextPreview')
    expect(right).to_be_hidden()
    expect(reject).to_be_disabled()
    originals[0].fulfill(content_type='image/jpeg', body=original)
    expect(right).to_be_visible()
    expect(reject).to_be_enabled()
    expect(page.locator('#cullCompareStatusB')).to_be_empty()
    previews[0].abort()
    expect(badges).to_have_text(['200%', '200%'])
    delayed[0].fulfill(content_type='image/jpeg', body=_frame(3600))
    page.set_viewport_size({'width': 992, 'height': 700})
    page.wait_for_function("Math.abs(document.querySelector('#browseCompareImgB').getBoundingClientRect().width - 4800) < 0.1")
    expect(right).to_have_attribute('src', live_server['url'] + '/photos/9/original')
    right.dispatch_event('wheel', {'deltaY': -100, 'clientX': 750, 'clientY': 300})
    expect(badges).to_have_text(['232%', '232%'])
    # Use a fresh photo. WebKit can reuse the just-completed request for 8.
    page.route('**/photos/2/original', lambda route: route.fulfill(status=404))
    page.get_by_label('Favorite reference').select_option('2')
    expect(badges).to_have_text(['Preview only', '232%'])
    expect(page.locator('#browseCompareImgA')).to_have_attribute('src', '/photos/2/full')
    reject.click()
    assert page.evaluate('cullState.cullRejectKeepers') == {'8': 1, '9': 2}


def test_compare_preview_keeps_native_zoom_while_original_is_pending(live_server, page):
    _compare_frames(page)
    originals = []
    page.route('**/photos/9/original', lambda route: originals.append(route))
    results = _results()
    results['photos'][8].update(width=3600, height=2400)
    _open(page, live_server, results)
    _card(page, 8).get_by_role('button', name='Compare:', exact=False).click()
    page.get_by_role('group', name='Linked zoom').get_by_role('button', name='200%').click()
    expect(page.locator('#browseCompareZoomB')).to_have_text('200%')

    with page.expect_request('**/photos/9/original'):
        page.locator('#browseCompareNext').click()
    right = page.locator('#browseCompareImgB')
    expect(right).to_have_attribute('src', '/photos/9/full')
    expect(right).to_be_visible()
    expect(page.locator('#browseCompareZoomB')).to_have_text('Loading original…')
    expect(page.locator('.cull-compare-actions').get_by_role('button', name='Reject', exact=True)).to_be_enabled()
    assert right.bounding_box()['width'] * page.evaluate('devicePixelRatio') == pytest.approx(7200, abs=0.1)
    originals[0].fulfill(content_type='image/jpeg', body=_frame(3600))
