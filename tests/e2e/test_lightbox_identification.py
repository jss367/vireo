"""Lightbox identification stays on the reviewed subject and photo."""

import json

from playwright.sync_api import expect
from services import keyword_tagging

from e2e.library_requests import inspect_on_open


def _open(page, ids, *, read_only=False):
    page.evaluate(
        """([ids, readOnly]) => openLightbox(ids[0], null, ids.map(id => ({id})),
            {readOnly, readOnlyMessage: 'Outside this review'})""",
        [ids, read_only],
    )
    expect(page.locator('#lightboxSubjects')).to_be_visible()


def _second_subject(db, photo_id):
    [detection_id] = db.detections.save(photo_id, [
        {'box': {'x': .7, 'y': .2, 'w': .2, 'h': .3}, 'confidence': .91, 'category': 'animal'},
    ], detector_model='another-detector')
    return detection_id


def _change(page, species):
    page.locator('#lightboxChangeSpecies').click()
    form = page.locator('#lightboxSpeciesForm')
    form.get_by_label('Species name').fill(species)
    form.get_by_role('button', name='Save').click()


def test_species_lookup_keeps_the_highlighted_prediction(live_server, page):
    held = []
    page.route("**/api/species/search?*", lambda route: held.append(route))
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    _open(page, live_server["data"]["photos"][1:2])
    page.locator("#lightboxChangeSpecies").click()
    field = page.locator("#lightboxSpeciesInput")
    with page.expect_request("**/api/species/search?*"):
        field.fill("hawk red")
    field.press("ArrowDown")
    selected = page.get_by_role("option", name="Red-tailed Hawk", selected=True)
    expect(selected).to_be_visible()
    held[0].fulfill(json=["Red-tailed Hawk", "Red-shouldered Hawk"])
    expect(page.get_by_role("option", name="Red-shouldered Hawk")).to_be_visible()
    expect(selected).to_be_visible()
    field.press("Enter")
    expect(field).to_have_value("Red-tailed Hawk")


def test_search_for_a_species_with_separate_words(live_server, page):
    db = live_server["db"]
    name = "Black-crowned Night Heron"
    db.keywords.add(name, is_species=True)
    db.commit()
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    _open(page, live_server["data"]["photos"][1:2])
    page.locator("#lightboxChangeSpecies").click()
    field = page.locator("#lightboxSpeciesForm").get_by_label("Species name")
    field.fill("heron BLACK")
    choice = page.get_by_role("option", name=name, exact=True)
    expect(choice).to_be_visible()
    field.press("ArrowDown")
    field.press("Enter")
    expect(field).to_have_value(name)
    expect(choice).to_be_hidden()
    expect(page.locator("#lightboxSpeciesForm")).to_be_visible()
    field.fill("black heron")
    choice.click()
    expect(field).to_have_value(name)


def test_confirm_uses_the_displayed_consensus_on_one_frame_then_change_and_undo(live_server, page):
    db = live_server['db']
    first, other = live_server['data']['photos'][1:3]
    for row in db.predictions.get_rows(photo_ids=[first, other]):
        db.predictions.update_group_info(
            row['detection_id'], row['model'], 'burst', 2, 3, json.dumps({'Cooper’s Hawk': 2, 'Red-tailed Hawk': 1}),
        )
    db.commit()
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    _open(page, [first, other])
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('Cooper’s Hawk')
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Suggested')
    expect(page.locator('#lightboxPrediction')).to_contain_text('Burst consensus')
    page.locator('#lightboxConfirmSpecies').click()
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Confirmed')
    expect(page.locator('#lightboxConfirmSpecies')).to_be_hidden()
    expect(page.locator('#lightboxKeywords')).to_contain_text('Cooper')
    rows = {row['photo_id']: row for row in db.predictions.get_rows(photo_ids=[first, other])}
    assert rows[first]['status'] == 'accepted'
    assert rows[other]['status'] == 'pending'
    assert not db.species_provenance.assignments(other)
    _change(page, 'Blue Jay')
    expect(page.locator('#lightboxSpeciesName')).to_have_text('Blue Jay')
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Confirmed')
    [saved] = db.species_provenance.assignments(first)
    assert saved['species'] == 'Blue Jay'
    assert saved['detection_id'] == rows[first]['detection_id']
    assert saved['method'] == 'direct_visual'
    assert page.evaluate('doUndo()')
    expect(page.locator('#lightboxSpeciesLabel')).to_contain_text('Cooper')
    assert not db.species_provenance.assignments(other)


def test_mark_unknown_defers_the_subject_and_can_be_revisited(live_server, page):
    db = live_server['db']
    photo_id = live_server['data']['photos'][1]
    [row] = db.predictions.get_rows(photo_ids=[photo_id])
    page.goto(live_server['url'] + '/review')
    _open(page, [photo_id])
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Suggested')
    page.locator('#lightboxChangeSpecies').click()
    page.get_by_role('button', name='Mark unknown').click()
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('Unknown')
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Deferred')
    expect(page.locator('#lightboxConfirmSpecies')).to_be_hidden()
    assert db.predictions.evidence_review(row['detection_id'])['decision'] == 'not_enough_evidence'
    assert db.predictions.get_rows(photo_ids=[photo_id])[0]['status'] == 'pending'
    assert not db.species_provenance.assignments(photo_id)
    page.evaluate('closeLightbox()')
    _open(page, [photo_id])
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('Unknown')
    page.get_by_role('button', name='Revisit', exact=True).click()
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Suggested')
    expect(page.locator('#lightboxConfirmSpecies')).to_be_enabled()
    assert db.predictions.evidence_review(row['detection_id'])['decision'] == 'unreviewed'


def test_navigation_and_read_only_invalidate_species_changes_before_apply(live_server, page):
    first, other = live_server['data']['photos'][1], live_server['data']['photos'][4]
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    _open(page, [first, other], read_only=True)
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Suggested')
    expect(page.locator('#lightboxConfirmSpecies')).to_be_disabled()
    expect(page.locator('#lightboxChangeSpecies')).to_be_disabled()
    page.evaluate('setLightboxReadOnlyMode(false)')
    held = []
    page.route('**/api/encounters/species', lambda route: held.append(route))
    with page.expect_request('**/api/encounters/species'):
        _change(page, 'Blue Jay')
    assert held[0].request.post_data_json['preview'] is True
    page.evaluate('lightboxNav(1)')
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('American Robin')
    expect(page.locator('#lightboxConfirmSpecies')).to_be_enabled()
    with page.expect_response('**/api/encounters/species'):
        held[0].continue_()
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('American Robin')
    expect(page.locator('#lightboxSpeciesForm')).to_be_hidden()
    assert len(held) == 1
    assert not live_server['db'].species_provenance.assignments(first)


def test_correcting_the_primary_keeps_another_animals_species(live_server, page):
    db = live_server['db']
    photo_id = live_server['data']['photos'][1]
    [first] = db.predictions.get_rows(photo_ids=[photo_id])
    second = _second_subject(db, photo_id)
    db.predictions.add(second, 'American Robin', .91, 'bioclip')
    keyword_tagging.tag_photo(db, photo_id, db.keywords.add('House Finch', is_species=True),
                              provenance={'method': 'direct_visual', 'detection_id': second})
    db.commit()
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    _open(page, [photo_id])
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Suggested')
    expect(page.locator('#lightboxSpeciesName')).to_have_text('Red-tailed Hawk')
    _change(page, 'Blue Jay')
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Confirmed')
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('Blue Jay')
    page.locator('#lightboxSubjectSummary').click()
    page.locator('.lb-subject-card').nth(1).click()
    expect(page.locator('#lightboxSpeciesName')).to_have_text('House Finch')
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Confirmed')
    _change(page, 'Pine Siskin')
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('Pine Siskin')
    assert {a['detection_id']: a['species'] for a in db.species_provenance.assignments(photo_id)} == {
        first['detection_id']: 'Blue Jay', second: 'Pine Siskin',
    }


def test_saved_model_proposal_still_requires_confirmation(live_server, page):
    db = live_server['db']
    photo_id = live_server['data']['photos'][1]
    [row] = db.predictions.get_rows(photo_ids=[photo_id])
    keyword_tagging.tag_photo(db, photo_id, db.keywords.add(row['species'], is_species=True),
                              provenance={'method': 'model_proposed', 'detection_id': row['detection_id']})
    db.commit()
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    _open(page, [photo_id])
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Suggested')
    page.locator('#lightboxConfirmSpecies').click()
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Confirmed')
    assert db.predictions.get_rows(photo_ids=[photo_id])[0]['status'] == 'accepted'
    assert page.evaluate('doUndo()')
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Suggested')
    [tag] = db.species_provenance.assignments(photo_id)
    assert tag['method'] == 'model_proposed'


def test_changing_one_of_two_subjects_with_the_same_tag_keeps_the_shared_tag(live_server, page):
    db = live_server['db']
    photo_id = live_server['data']['photos'][0]
    [first] = db.predictions.get_rows(photo_ids=[photo_id])
    db.predictions.update_status(first['id'], 'accepted')
    other = _second_subject(db, photo_id)
    db.predictions.add(other, first['species'], .94, 'bioclip', status='accepted')
    db.commit()
    inspect_on_open(page)
    page.goto(live_server['url'] + '/library')
    _open(page, [photo_id])
    expect(page.locator('#lightboxSpeciesStatus')).to_have_text('Confirmed')
    _change(page, 'Red-shouldered Hawk')
    expect(page.locator('#lightboxSpeciesLabel')).to_have_text('Red-shouldered Hawk')
    assert set(db.photo_species.get_species_for_photos([photo_id])[photo_id]) == {
        first['species'], 'Red-shouldered Hawk',
    }
