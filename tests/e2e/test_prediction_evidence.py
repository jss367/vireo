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
    expect(card).to_contain_text('BioCLIP-2.5 · Candidate')
    expect(card).not_to_contain_text('probability of correct identification')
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


REASON = "Not on iNaturalist's list of species recorded near this photo's location"
SAN_DIEGO = (32.7157, -117.1611)


def _locate_birds(db, photo_ids):
    """Give the photos a position and their seeded predictions a class and a scientific name."""
    for pid in photo_ids:
        db.conn.execute('UPDATE photos SET latitude=?, longitude=? WHERE id=?', (*SAN_DIEGO, pid))
    db.conn.execute(
        """UPDATE predictions SET taxonomy_kingdom='Animalia', taxonomy_class='Aves',
               scientific_name=CASE species WHEN 'Red-tailed Hawk' THEN 'Buteo jamaicensis'
                                            ELSE 'Turdus migratorius' END""")
    db.commit()


def _store_birds(db, species):
    """Store iNaturalist's answer for the birds around the photos' grid cell, as a Process run would."""
    from datetime import UTC, datetime

    from location_cells import cell_for

    cell = cell_for(*SAN_DIEGO)
    db.location_checklists.store(
        cell.key, 'birds', latitude=cell.latitude, longitude=cell.longitude, radius_km=50,
        species=species, fetched_at=datetime.now(UTC).isoformat(timespec='seconds'))
    db.commit()


HAWK = {'taxon_id': 5212, 'scientific_name': 'Buteo jamaicensis', 'common_name': 'Red-tailed Hawk',
        'rank': 'species', 'count': 4321}
RUFOUS_BACKED = {'taxon_id': 12716, 'scientific_name': 'Turdus rufopalliatus',
                 'common_name': 'Rufous-backed Robin', 'rank': 'species', 'count': 37}


def _card_ids(page):
    return page.locator('.card').evaluate_all('cards => cards.map(card => card.dataset.predId || card.id)')


def test_card_not_on_the_nearby_list_gains_a_review_reason_and_nothing_else_changes(page, live_server):
    """The nearby-species sentence comes from stored lists; opening Review asks iNaturalist nothing
    (the root conftest fails a test that does). A pending prediction that is not on the list gains
    one review reason, which lists its card under Questionable detections; its place in the queue,
    its status, its Accept button and the photo's keywords stay as they were."""
    db = live_server['db']
    hawk, _hawk2, _hawk3, robin, _robin2 = live_server['data']['photos']
    _locate_birds(db, (hawk, robin))
    keywords = [tuple(row) for row in db.photo_keywords.get_for_photo(robin)]
    statuses = [tuple(row) for row in db.conn.execute('SELECT * FROM prediction_review ORDER BY 1, 2')]

    # Before any list is stored: the queue's order, and nothing questionable.
    page.goto(live_server['url'] + '/review')
    expect(page.locator('.card')).to_have_count(5)
    order = _card_ids(page)
    expect(page.locator('.evidence-reasons')).to_have_count(0)
    accept = page.locator('.card', has_text='robin1.jpg').locator('.btn-accept').inner_text()
    predicted = page.locator('.card', has_text='robin1.jpg').locator('.card-prediction').inner_text()

    _store_birds(db, [HAWK, RUFOUS_BACKED])
    page.reload()
    expect(page.locator('.card')).to_have_count(5)
    assert _card_ids(page) == order

    card = page.locator('.card', has_text='hawk1.jpg')
    card.get_by_text('Score, subject and location evidence').click()
    expect(card).to_contain_text(
        'iNaturalist has 4,321 research-grade observations of Red-tailed Hawk (Buteo jamaicensis) within '
        "50 km of this photo's location rounded to a half-degree grid (32.75, -117.25) (checked ")
    expect(card.locator('.evidence-reasons')).to_have_count(0)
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
    expect(robin_card.locator('.evidence-reasons li')).to_have_text([REASON])
    robin_card.get_by_text('Score, subject and location evidence').click()
    expect(robin_card).to_contain_text('is not among the 2 bird species iNaturalist lists')
    # What the list holds of the same genus is a sentence, placed before the caveat.
    expect(robin_card).to_contain_text(
        'The only Turdus species on that list is Rufous-backed Robin (Turdus rufopalliatus), with 37 '
        'research-grade observations. That does not rule it out')
    # It is not an action: the card still has its one Accept, for the species it predicted.
    expect(robin_card.locator('.btn-accept')).to_have_text([accept])
    expect(robin_card.locator('.card-prediction')).to_have_text(predicted)
    expect(robin_card.locator('button', has_text='Rufous-backed')).to_have_count(0)
    expect(robin_card.locator('button', has_text='rufopalliatus')).to_have_count(0)

    # Questionable detections now lists that card, and only that one.
    page.locator('#reviewEvidenceFilter').select_option('questionable')
    expect(page.locator('.card')).to_have_count(1)
    expect(page.locator('.card')).to_contain_text('robin1.jpg')
    expect(page.locator('.card .btn-accept')).to_have_count(1)

    # A photo with no position says so instead of naming a result, and has no reason.
    page.locator('#reviewEvidenceFilter').select_option('all')
    expect(page.locator('.card')).to_have_count(5)
    assert _card_ids(page) == order
    unlocated = page.locator('.card', has_text='hawk2.jpg')
    unlocated.get_by_text('Score, subject and location evidence').click()
    expect(unlocated).to_contain_text('Vireo has no usable location for this photo')
    expect(unlocated.locator('.evidence-reasons')).to_have_count(0)

    # Reading the evidence decided nothing and tagged nothing.
    assert [tuple(row) for row in db.photo_keywords.get_for_photo(robin)] == keywords
    assert [tuple(row) for row in db.conn.execute('SELECT * FROM prediction_review ORDER BY 1, 2')] == statuses


def test_comparison_box_says_what_the_list_holds_for_each_models_species(page, live_server):
    """Two models name different species for one region and the stored list has one of them:
    each species carries its result, a sentence says so, and neither card moves or is chosen."""
    from labels_fingerprint import TOL_SENTINEL

    db = live_server['db']
    robin = live_server['data']['photos'][3]
    _locate_birds(db, (robin,))
    detection = db.conn.execute('SELECT id FROM detections WHERE photo_id=?', (robin,)).fetchone()[0]
    db.predictions.add(
        detection, 'Rufous-backed Robin', .4, 'iNat21', labels_fingerprint=TOL_SENTINEL,
        taxonomy={'kingdom': 'Animalia', 'class': 'Aves', 'scientific_name': 'Turdus rufopalliatus'})
    db.commit()

    page.goto(live_server['url'] + f'/review?photo_id={robin}')
    expect(page.locator('.card')).to_have_count(2)
    order = _card_ids(page)
    expect(page.locator('.card').first).to_contain_text('Models disagree on this region')
    expect(page.locator('.candidate-nearby')).to_have_count(0)
    expect(page.locator('.location-comparison')).to_have_count(0)

    _store_birds(db, [RUFOUS_BACKED])
    page.reload()
    expect(page.locator('.card')).to_have_count(2)
    assert _card_ids(page) == order
    for index in range(2):
        card = page.locator('.card').nth(index)
        # The candidates keep the order they had, each with what the list says of it.
        expect(card.locator('.species-evidence li:has(.candidate-nearby)')).to_have_text([
            "BioCLIP-2: American Robin · 92.00% relative score · not on iNaturalist's nearby list",
            'iNat21: Rufous-backed Robin · 40.00% relative score · 37 research-grade observations nearby',
        ])
        expect(card.locator('.location-comparison')).to_have_text(
            'Nearby observations tell these candidates apart. Rufous-backed Robin (iNat21) has 37 '
            "research-grade observations on iNaturalist near this photo's location. American Robin "
            "(BioCLIP-2) is not on iNaturalist's list for that location.")
        expect(card).to_contain_text(
            'Nearby means research-grade iNaturalist observations within 50 km of this photo’s location '
            'rounded to a half-degree grid. A species missing from that list is not ruled out.')
        # Neither candidate is chosen: each card keeps its own Accept.
        expect(card.locator('.btn-accept')).to_have_count(1)
    assert not db.conn.execute(
        "SELECT 1 FROM prediction_review WHERE status IN ('accepted', 'rejected')").fetchall()


def test_relative_species_score_keeps_precision_across_views(page, live_server):
    db = live_server["db"]
    url = live_server["url"]
    pid = live_server["data"]["photos"][0]
    db.conn.execute(
        "UPDATE predictions SET confidence = 0.9994 WHERE detection_id IN "
        "(SELECT id FROM detections WHERE photo_id = ?)", (pid,),
    )
    db.commit()
    db.catalog_settings.update(db.catalog_key, config_overrides={
        "browse_card_fields": ["filename", "prediction_confidence"],
    })
    db.commit()
    page.goto(f"{url}/library")
    card = page.locator(f'.lv-card[data-photo="{pid}"]')
    expect(card).to_contain_text("Species score 99.94%")
    page.goto(f"{url}/review?photo_id={pid}")
    expect(page.locator(".card").first).to_contain_text("99.94% relative score")
    page.goto(f"{url}/id-conflicts")
    expect(page.locator(f'tr[data-photo-id="{pid}"] .pred-confidence').first).to_have_text("99.94% relative")
