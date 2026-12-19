"""Subject uncertainty persists without accepting the proposed species."""

from playwright.sync_api import expect


def test_questionable_detections_and_revisitable_uncertainty(page, live_server):
    db = live_server['db']
    pid = live_server['data']['photos'][0]
    det = db.conn.execute('SELECT id FROM detections WHERE photo_id=?', (pid,)).fetchone()[0]
    db.predictions.add(det, 'American Golden-Plover', .9994, 'BioCLIP-2.5')
    db.predictions.add(det, 'Black-bellied Plover', .3651, 'test second classifier')
    db.commit()
    before_keywords = [tuple(row) for row in db.photo_keywords.get_for_photo(pid)]
    before_flag = db.photos.get(pid)['flag']
    page.goto(live_server['url'] + f'/review?photo_id={pid}')
    expect(page.locator('.card')).to_have_count(3)
    page.locator('#reviewEvidenceFilter').select_option('questionable')
    expect(page.locator('.card')).to_have_count(1)
    card = page.locator('.card')
    expect(card).to_contain_text('99.94% relative score')
    expect(card).to_contain_text('Models disagree on this region')
    expect(card).to_contain_text('test second classifier: Black-bellied Plover · 36.51% relative score')
    card.get_by_text('Score, subject and location evidence').click()
    expect(card).to_contain_text('not a probability of correct identification')
    expect(card).to_contain_text('Vireo has no usable location for this photo')
    card.get_by_role('button', name='Not enough evidence', exact=True).click()
    expect(card).to_contain_text('Saved subject assessment: not enough evidence')
    expect(card.locator('.btn-accept')).to_have_count(0)
    expect(page.locator('#acceptAllBtn')).to_be_hidden()
    assert db.photos.get(pid)['flag'] == before_flag
    assert [tuple(row) for row in db.photo_keywords.get_for_photo(pid)] == before_keywords
    page.reload()
    expect(page.locator('#reviewEvidenceFilter')).to_have_value('questionable')
    expect(page.locator('.card')).to_have_count(1)
    expect(page.locator('.card')).to_contain_text('Saved subject assessment: not enough evidence')
    page.locator('.card').get_by_role('button', name='Clear assessment / revisit').click()
    expect(page.locator('.card')).to_contain_text('Saved subject assessment: unreviewed')
    expect(page.locator('.card .btn-accept')).to_have_count(1)


def test_card_says_what_inaturalist_lists_near_the_photo_without_changing_the_queue(page, live_server):
    """The nearby-species sentence comes from stored lists; opening Review asks iNaturalist nothing
    (the root conftest fails a test that does) and the fact moves no card."""
    from datetime import UTC, datetime

    from location_cells import cell_for

    db = live_server['db']
    hawk, _hawk2, _hawk3, robin, _robin2 = live_server['data']['photos']
    cell = cell_for(32.7157, -117.1611)
    for pid in (hawk, robin):
        db.conn.execute('UPDATE photos SET latitude=32.7157, longitude=-117.1611 WHERE id=?', (pid,))
    db.conn.execute(
        """UPDATE predictions SET taxonomy_kingdom='Animalia', taxonomy_class='Aves',
               scientific_name=CASE species WHEN 'Red-tailed Hawk' THEN 'Buteo jamaicensis'
                                            ELSE 'Turdus migratorius' END""")
    fetched = datetime.now(UTC).isoformat(timespec='seconds')
    db.location_checklists.store(
        cell.key, 'birds', latitude=cell.latitude, longitude=cell.longitude, radius_km=50,
        species=[{'taxon_id': 5212, 'scientific_name': 'Buteo jamaicensis',
                  'common_name': 'Red-tailed Hawk', 'rank': 'species', 'count': 4321}],
        fetched_at=fetched)
    db.commit()

    page.goto(live_server['url'] + '/review')
    expect(page.locator('.card')).to_have_count(5)
    order = page.locator('.card').evaluate_all('cards => cards.map(card => card.dataset.predId || card.id)')

    card = page.locator('.card', has_text='hawk1.jpg')
    card.get_by_text('Score, subject and location evidence').click()
    expect(card).to_contain_text(
        'iNaturalist has 4,321 research-grade observations of Red-tailed Hawk (Buteo jamaicensis) within '
        "50 km of this photo's location rounded to a half-degree grid (32.75, -117.25) (checked ")
    checked = card.get_by_role('link', name='What Vireo checked')
    assert checked.get_attribute('href') == (
        'https://www.inaturalist.org/observations?lat=32.75&lng=-117.25&radius=50'
        '&quality_grade=research&taxon_id=5212')
    # The link opens through the system-browser bridge (a plain target=_blank
    # anchor does nothing in the desktop app). Record the call instead of opening it.
    page.evaluate('''() => { window.__opened = [];
        window.openExternalLink = (event, url) => { event.preventDefault(); window.__opened.push(url); return false; }; }''')
    checked.click()
    assert page.evaluate('window.__opened') == [checked.get_attribute('href')]

    robin_card = page.locator('.card', has_text='robin1.jpg')
    robin_card.get_by_text('Score, subject and location evidence').click()
    expect(robin_card).to_contain_text('is not among the 1 bird species iNaturalist lists')
    expect(robin_card).to_contain_text('That does not rule it out')
    # Not recorded nearby is context: the card keeps its Accept button, gains
    # no review reason and stays out of Questionable detections.
    expect(robin_card.locator('.btn-accept')).to_have_count(1)
    expect(robin_card.locator('.evidence-reasons')).to_have_count(0)
    assert page.locator('.card').evaluate_all(
        'cards => cards.map(card => card.dataset.predId || card.id)') == order
    page.locator('#reviewEvidenceFilter').select_option('questionable')
    expect(page.locator('.card', has_text='robin1.jpg')).to_have_count(0)

    # A photo with no position says so instead of naming a result.
    page.locator('#reviewEvidenceFilter').select_option('all')
    unlocated = page.locator('.card', has_text='hawk2.jpg')
    unlocated.get_by_text('Score, subject and location evidence').click()
    expect(unlocated).to_contain_text('Vireo has no usable location for this photo')
