"""Pick library values without typing filter syntax or internal IDs."""
import json
import re

import pytest
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.test_browse_filterbar import _open_browse, _wait_total


def _add_picker(page, field):
    page.click('.vf-filters-btn')
    page.click('.vf-add-filter')
    page.click(f'[data-add-field="{field}"]')
    picker = page.locator('.vf-value-picker')
    picker.locator('summary').click()
    return picker


@pytest.mark.parametrize('field', ['camera_make', 'camera_model', 'lens', 'species', 'keyword'])
def test_multi_value_picker_search_selection_and_exclusion(live_server, page, field):
    db = live_server['db']
    if field in ['species', 'keyword']:
        first, second = 'Red-tailed Hawk', 'American Robin'
        first_total, both_total, remaining = 1, 2, 3
    else:
        db.conn.execute(f"UPDATE photos SET {field} = CASE WHEN id=? THEN 'Alpha' ELSE 'Beta' END",
                        (live_server['data']['photos'][0],))
        db.conn.commit()
        first, second = 'Alpha', 'Beta'
        first_total, both_total, remaining = 1, 5, 0
    _open_browse(page, live_server)
    picker = _add_picker(page, field)
    expect(page.locator('[data-action="op"]')).to_have_value('in')
    picker.get_by_role('checkbox', name=first, exact=True).check()
    _wait_total(page, first_total)
    search = picker.get_by_role('searchbox')
    search.fill(second)
    picker.get_by_role('checkbox', name=second, exact=True).check()
    _wait_total(page, both_total)
    expect(picker.get_by_role('button', name='Remove ' + first, exact=True)).to_be_visible()
    page.locator('[data-action="op"]').select_option('not_in')
    _wait_total(page, remaining)
    picker.get_by_role('button', name='Remove ' + first, exact=True).click()
    page.locator('[data-action="op"]').select_option('is')
    expect(picker.get_by_role('radio', name=second, exact=True)).to_be_checked()
    page.locator('[data-action="op"]').select_option('contains')
    expect(page.locator('[data-action="value-input"]')).to_have_value(second)
    expect(picker).to_have_count(0)


@pytest.mark.parametrize("field", ["species", "keyword"])
def test_species_choices_match_separate_words(live_server, page, field):
    _open_browse(page, live_server)
    picker = _add_picker(page, field)
    search = picker.get_by_role("searchbox")
    hawk = picker.get_by_role("checkbox", name="Red-tailed Hawk", exact=True)
    search.fill("robin red")
    expect(hawk).to_have_count(0)
    search.fill("hawk RED")
    expect(hawk).to_be_visible()
    expect(picker.get_by_role("checkbox", name="American Robin", exact=True)).to_have_count(0)
    hawk.check()
    _wait_total(page, 1)


def test_classifier_picker_uses_models_in_predictions(live_server, page):
    page.goto(live_server['url'] + '/review')
    page.wait_for_function('VireoFilter.isReady()')
    picker = _add_picker(page, 'classifier_model')
    picker.get_by_role('radio', name='BioCLIP-2', exact=True).check()
    assert page.evaluate('VireoFilter.getUserRules().rules[0]') == {
        'field': 'classifier_model', 'op': 'is', 'value': 'BioCLIP-2'}
    page.locator('[data-action="op"]').select_option('contains')
    expect(page.locator('[data-action="value-input"]')).to_have_value('BioCLIP-2')


def test_folder_picker_hierarchy_search_and_subtree(live_server, page):
    db = live_server['db']
    child = workspace_folders.add_folder(db, '/photos/park/nest', parent_id=live_server['data']['folders'][0], name='nest')
    photo_ingest.add_photo(db, folder_id=child, filename='nest.jpg', extension='.jpg', file_size=1, file_mtime=1)
    _open_browse(page, live_server)
    picker = _add_picker(page, 'folder')
    expect(picker.get_by_role('radio', name='nest', exact=True)).to_be_visible()
    picker.get_by_role('button', name='Collapse park', exact=True).click()
    expect(picker.get_by_role('radio', name='nest', exact=True)).to_have_count(0)
    picker.get_by_role('searchbox').fill('NEST photos')
    expect(picker.get_by_role('radio', name='nest', exact=True)).to_be_visible()
    picker.get_by_role('radio', name='/photos/park', exact=True).check()
    _wait_total(page, 4)
    expect(picker).to_contain_text('Includes the selected folder and its subfolders.')
    page.locator('[data-action="op"]').select_option('not_under')
    _wait_total(page, 2)


def test_picker_restores_saved_values_without_case_duplicates(live_server, page):
    db = live_server['db']
    db.conn.execute("UPDATE photos SET camera_model='Alpha'")
    db.conn.commit()
    _open_browse(page, live_server)
    page.evaluate("VireoFilter.loadExpression([{field:'camera_model', op:'in', value:['ALPHA','Absent']}])")
    page.click('.vf-filters-btn')
    picker = page.locator('.vf-value-picker')
    picker.locator('summary').click()
    expect(picker.locator('.vf-choice-status')).to_have_text('')
    expect(picker.get_by_role('checkbox', name='ALPHA', exact=True)).to_have_count(1)
    expect(picker.get_by_role('checkbox', name='Absent', exact=True)).to_be_checked()
    with page.expect_response(lambda r: '/api/catalog' in r.url and r.request.method == 'PUT'):
        picker.get_by_role('button', name='Remove ALPHA', exact=True).click()
    page.reload()
    page.wait_for_function('VireoFilter.isReady()')
    page.click('.vf-filters-btn')
    picker.locator('summary').click()
    expect(picker.get_by_role('checkbox', name='Absent', exact=True)).to_be_checked()


def test_picker_search_ignores_stale_results_and_does_not_edit_rule(live_server, page):
    held = []
    page.route('**/api/filters/values?field=camera_model*', lambda route: held.append(route))
    _open_browse(page, live_server)
    picker = _add_picker(page, 'camera_model')
    expect(picker).to_contain_text('Loading choices')
    page.wait_for_timeout(200)
    picker.get_by_role('searchbox').fill('new')
    page.wait_for_timeout(250)
    assert len(held) == 2
    held[1].fulfill(json={'values': [{'value': 'New', 'count': 1}]})
    expect(picker.get_by_role('checkbox', name='New', exact=True)).to_be_visible()
    held[0].fulfill(json={'values': [{'value': 'Old', 'count': 1}]})
    expect(picker.get_by_role('checkbox', name='Old', exact=True)).to_have_count(0)
    # Searching picked nothing, so the rule still has no value and is not
    # part of the expression in force.
    assert page.evaluate('VireoFilter.getUserRules().rules') == []
    expect(page.locator('.vf-chip.unset')).to_contain_text('Camera model: nothing chosen')


def _query_total(page, act):
    """Run ``act`` and return the total of the photo query it starts."""
    with page.expect_response(
            lambda r: '/api/photos/query' in r.url and r.request.method == 'POST') as info:
        result = act()
    return info.value.json()['total'], result


def test_filter_with_nothing_chosen_is_not_applied(live_server, page):
    _open_browse(page, live_server)
    cards = page.locator('#grid > .grid-card')
    badge = page.locator('.vf-filters-btn .vf-count')
    note = page.locator('.vf-rule-note')
    chip = page.locator('.vf-chip')

    total, picker = _query_total(page, lambda: _add_picker(page, 'species'))
    assert total == 5
    # The photo count can arrive before the picker opens and loads its choices.
    # Changing the operator replaces the picker, so wait for its first render.
    hawk = picker.get_by_role('checkbox', name='Red-tailed Hawk', exact=True)
    expect(hawk).to_be_visible()
    expect(cards).to_have_count(5)
    expect(chip).to_have_class(re.compile(r'\bunset\b'))
    expect(chip).to_contain_text('Species: nothing chosen')
    expect(note).to_have_text('Not applied until you choose a value.')
    expect(badge).to_be_hidden()
    expect(page.locator('.vf-save-collection')).to_be_hidden()
    assert page.evaluate('[VireoFilter.getRules(), VireoFilter.hasFilters()]') == [[], False]

    # One value picked from a radio list is the same control with the same
    # empty state.
    total, _ = _query_total(
        page, lambda: page.locator('[data-action="op"]').select_option('is'))
    assert total == 5
    expect(picker.get_by_role('radio', name='Red-tailed Hawk', exact=True)).to_be_visible()
    expect(note).to_be_visible()
    _query_total(page, lambda: page.locator('[data-action="op"]').select_option('in'))

    total, _ = _query_total(page, hawk.check)
    assert total == 1
    expect(cards).to_have_count(1)
    expect(chip).not_to_have_class(re.compile(r'\bunset\b'))
    expect(note).to_be_hidden()
    expect(badge).to_have_text('1')
    assert page.evaluate('VireoFilter.hasFilters()') is True

    total, _ = _query_total(page, hawk.uncheck)
    assert total == 5
    expect(cards).to_have_count(5)
    expect(chip).to_contain_text('Species: nothing chosen')
    # The unfinished rule is still in the bar for Clear to remove.
    expect(page.locator('.vf-clear')).to_be_visible()


def test_quick_filter_reads_past_a_rule_with_nothing_chosen(live_server, page):
    _open_browse(page, live_server)
    picked = page.locator('.vf-shortcuts [data-value="flagged"]')
    page.evaluate(
        "VireoFilter.loadExpression([{field: 'flag', op: 'in', value: ['flagged']},"
        " {field: 'flag', op: 'in', value: []}])")
    # The first clause filters for Picked, so the button reads on, and the
    # click turns that filter off instead of filling the unfinished rule.
    expect(picked).to_have_attribute('aria-pressed', 'true')
    picked.click()
    expect(picked).to_have_attribute('aria-pressed', 'false')
    assert page.evaluate('VireoFilter.getRules()') == []
    # With no clause in force, the unfinished rule takes the next click.
    picked.click()
    expect(picked).to_have_attribute('aria-pressed', 'true')
    assert page.evaluate('VireoFilter.getUserRules().rules') == [
        {'field': 'flag', 'op': 'in', 'value': ['flagged']}]
    expect(page.locator('.vf-chip')).to_have_count(1)


def test_backslash_does_not_pause_a_rule_with_nothing_chosen(live_server, page):
    _open_browse(page, live_server)
    page.evaluate("VireoFilter.loadExpression([{field: 'species', op: 'in', value: []}])")
    expect(page.locator('.vf-mute')).to_be_hidden()
    expect(page.locator('.vf-handoff')).to_be_hidden()
    page.locator('#grid').focus()
    page.keyboard.press('\\')
    expect(page.locator('.vf-toast')).to_contain_text('No filters to pause')
    assert page.evaluate('VireoFilter.isMuted()') is False


def test_group_holding_only_an_unset_rule_is_not_applied(live_server, page):
    _open_browse(page, live_server)
    total, _ = _query_total(page, lambda: page.evaluate(
        "VireoFilter.loadExpression({mode: 'any', rules: ["
        "{mode: 'any', rules: [{field: 'species', op: 'in', value: []}]}]})"))
    assert total == 5
    expect(page.locator('#grid > .grid-card')).to_have_count(5)


def test_empty_hand_picked_set_still_matches_nothing(live_server, page):
    _open_browse(page, live_server)
    total, _ = _query_total(page, lambda: page.evaluate(
        "VireoFilter.loadExpression([{field: 'photo_ids', op: 'in', value: []}])"))
    assert total == 0
    expect(page.locator('.vf-chip')).not_to_have_class(re.compile(r'\bunset\b'))


def test_saved_collection_leaves_out_a_rule_with_nothing_chosen(live_server, page):
    _open_browse(page, live_server)
    page.evaluate(
        "VireoFilter.loadExpression([{field: 'flag', op: 'is', value: 'flagged'},"
        " {field: 'species', op: 'in', value: []}])")
    page.click('.vf-filters-btn')
    page.locator('.vf-save-collection').click()
    expect(page.locator('.vf-save-preview')).not_to_contain_text('nothing chosen')
    page.locator('.vf-save-name').fill('Flagged')
    with page.expect_request(
            lambda r: r.url.endswith('/api/collections') and r.method == 'POST') as info:
        page.locator('.vf-save-confirm').click()
    assert info.value.post_data_json['rules'] == {
        'mode': 'all', 'rules': [{'field': 'flag', 'op': 'is', 'value': 'flagged'}]}


def test_picker_retry_and_empty_results(live_server, page):
    page.route('**/api/filters/values?field=lens*', lambda route: route.fulfill(status=500, json={'error': 'Unavailable'}))
    _open_browse(page, live_server)
    picker = _add_picker(page, 'lens')
    expect(picker).to_contain_text('Could not load choices')
    page.unroute('**/api/filters/values?field=lens*')
    picker.get_by_role('button', name='Retry', exact=True).click()
    expect(picker).to_contain_text('No choices in this library')


@pytest.mark.parametrize('kind,label', [
    ('burst', 'Filter to this burst'),
    ('duplicate', 'Filter to this duplicate group'),
])
def test_photo_group_actions_avoid_typing_identifiers(live_server, page, kind, label):
    from e2e.stack_seed import seed_browse_stack
    db = live_server['db']
    ids = live_server['data']['photos'][:2]
    if kind == 'burst':
        seed_browse_stack(db, ids)
    else:
        db.conn.execute('UPDATE photos SET file_hash=? WHERE id IN (?, ?)', ('group-test', *ids))
        db.conn.commit()
    _open_browse(page, live_server)
    page.locator('#browseStacksToggle').check()
    card = page.locator('#grid .grid-card').filter(has=page.locator('.browse-stack-badge')).first
    expect(card).to_be_visible()
    card.click(button='right')
    page.locator('.vireo-ctx-item', has_text=label).click()
    page.wait_for_function('VireoFilter.getUserRules().rules.some(r => r.field === "photo_ids")')
    rule = page.evaluate('VireoFilter.getUserRules().rules.find(r => r.field === "photo_ids")')
    assert set(rule['value']) == set(ids)
    expect(page.locator('.vf-chips')).to_contain_text('2 selected photos')
    page.locator('#browseStacksToggle').uncheck()
    _wait_total(page, 2)
    page.click('.vf-filters-btn')
    expect(page.locator('.vf-identity-row')).to_contain_text('2 selected photos')
    expect(page.locator('.vf-rule-tree input[type="text"]')).to_have_count(0)
    page.click('.vf-add-filter')
    expect(page.locator('[data-add-field="burst_id"]')).to_have_count(0)
    expect(page.locator('[data-add-field="duplicate_group"]')).to_have_count(0)


def test_saved_multi_value_rules_survive_collection_editor(live_server, page):
    rules = {'mode': 'all', 'rules': [
        {'field': 'keyword', 'op': 'in', 'value': ['Red-tailed Hawk', 'American Robin']},
    ]}
    cid = live_server['db'].collections.add('Selected birds', json.dumps(rules))
    live_server["db"].commit()
    _open_browse(page, live_server)
    page.evaluate('cid => pageModules.collectionEditor.editCollection(cid)', cid)
    expect(page.locator('.collection-preserved-rule')).to_contain_text('Red-tailed Hawk, American Robin')
    assert page.evaluate('pageModules.collectionEditor.serializeCollectionRules()') == rules


def test_taxonomic_group_picker_names_combines_and_excludes(live_server, page):
    db = live_server['db']
    db.conn.executemany(
        'INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?,?,?,?,?,?)',
        [(901, 3, 'Aves', 'Birds', 'class', None),
         (902, 5067, 'Accipitridae', 'Hawks, Eagles, and Kites', 'family', 901),
         (903, 5212, 'Buteo jamaicensis', 'Red-tailed Hawk', 'species', 902),
         (904, 15977, 'Turdidae', 'Thrushes', 'family', 901),
         (905, 12727, 'Turdus migratorius', 'American Robin', 'species', 904)])
    for taxon, name in [(903, 'Red-tailed Hawk'), (905, 'American Robin')]:
        db.conn.execute('UPDATE keywords SET taxon_id = ?, is_species = 1 WHERE name = ?', (taxon, name))
    db.conn.commit()
    _open_browse(page, live_server)
    picker = _add_picker(page, 'taxon')
    picker.get_by_role('searchbox').fill('accip')
    expect(picker.locator('.vf-choice')).to_have_count(1)
    picker.get_by_role('checkbox', name='Hawks, Eagles, and Kites Accipitridae, family', exact=True).check()
    _wait_total(page, 1)
    picker.get_by_role('searchbox').fill('thrush')
    picker.get_by_role('checkbox', name='Thrushes Turdidae, family', exact=True).check()
    _wait_total(page, 2)
    # The chip and the selected values show names, including after a reload.
    chip = page.locator('.vf-chip', has_text='Taxonomic group')
    expect(chip).to_contain_text('Taxonomic group is one of Hawks, Eagles, and Kites, Thrushes')
    page.locator('[data-action="op"]').select_option('not_in')
    _wait_total(page, 3)
    expect(picker).to_contain_text('Photos without an identification stay in.')
    picker.get_by_role('button', name='Remove Thrushes', exact=True).click()
    _wait_total(page, 4)
    assert page.evaluate('VireoFilter.getUserRules().rules[0]') == {
        'field': 'taxon', 'op': 'not_in', 'value': ['inat:5067'],
        'value_labels': {'inat:5067': 'Hawks, Eagles, and Kites'}}
