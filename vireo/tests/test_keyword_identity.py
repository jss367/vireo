import json

import pytest
from db import Database
from keyword_identity import (
    grouped_keywords,
    keyword_paths,
    location_candidates,
    merge_keywords,
    path_key,
    preview_keyword_merge,
    reconcile_location,
    resolve_import_path,
)
from library_setup import unlink_library_folders
from repositories.sync import SyncRepository
from services import dashboard_stats, keyword_tagging, photo_ingest, photo_locations, workspace_folders


@pytest.fixture
def catalog(tmp_path):
    db = Database(str(tmp_path / 'identity.db'))
    ws = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws)
    folder = workspace_folders.add_folder(db, str(tmp_path / 'photos'), name='Photos')
    workspace_folders.add_workspace_folder(db, ws, folder)
    photos = [photo_ingest.add_photo(db, folder_id=folder, filename=f'{i}.jpg', extension='.jpg',
                           file_size=10, file_mtime=1,
                           timestamp=f'2024-0{6 if i < 2 else 7}-15T10:00:00')
              for i in range(3)]
    yield db, photos
    db.close()


def species_pair(db):
    taxon = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) VALUES ('Testus bird', 'Test bird', 'species', 123)"
    ).lastrowid
    parent = db.keywords.add('Imported birds')
    root = db.keywords.add('Test bird', is_species=True)
    leaf = db.keywords.add('Test Bird', parent_id=parent, is_species=True)
    db.commit()
    db.conn.execute('UPDATE keywords SET taxon_id = ? WHERE id IN (?, ?)', (taxon, root, leaf))
    db.conn.commit()
    return root, leaf


def place_pair(db, name='Lake Hodges', nested=False):
    parent = db.keywords.add('Imported places') if nested else None
    source = db.keywords.add(name, parent_id=parent, kw_type='general')
    db.commit()
    target = db.upsert_place_chain({
        'place_id': 'test-place', 'name': name, 'lat': 33.06, 'lng': -117.11,
        'address_components': [{'name': 'San Diego', 'types': ['locality']}],
    })
    db.commit()
    return source, target, parent


def test_identity_counts_filters_and_paths(catalog):
    db, photos = catalog
    root, leaf = species_pair(db)
    keyword_tagging.tag_photo(db, photos[0], root)
    keyword_tagging.tag_photo(db, photos[0], leaf)
    keyword_tagging.tag_photo(db, photos[1], root)
    keyword_tagging.tag_photo(db, photos[2], leaf)
    db.commit()
    group = next(g for g in grouped_keywords(db) if g['identity'] == 'inat:123')
    assert group['photo_count'] == 3
    assert {m['id'] for m in group['members']} == {root, leaf}
    assert group['paths'] == [['Test bird'], ['Imported birds', 'Test Bird']]
    stats = dashboard_stats.get_dashboard_stats(db, date_to='2024-06-30')['top_keywords']
    assert len(stats) == 1
    assert stats[0]['identity'] == group['identity']
    assert stats[0]['photo_count'] == 2
    assert dashboard_stats.get_dashboard_stats(db)['keyword_count'] == 1
    assert db.keywords.count_in_workspace() == 1
    rules = [{'field': 'keyword_identity', 'op': 'equals', 'value': group['identity']},
             {'field': 'timestamp', 'op': '<=', 'value': '2024-06-30'}]
    assert set(db.collections.query_photo_ids(rules)) == set(photos[:2])
    db.conn.execute("UPDATE folders SET status = 'missing'")
    db.conn.commit()
    assert dashboard_stats.get_dashboard_stats(db)['top_keywords'][0]['photo_count'] == 3


def test_unproven_same_names_and_conflicting_source_taxa_stay_separate(catalog):
    db, photos = catalog
    root, leaf = species_pair(db)
    db.conn.execute('UPDATE keywords SET source_taxon_id = 999 WHERE id = ?', (leaf,))
    for photo, kid in zip(photos, [root, leaf, db.keywords.add('Test bird', kw_type='general')], strict=True):
        keyword_tagging.tag_photo(db, photo, kid)
        db.commit()
    assert len(dashboard_stats.get_dashboard_stats(db)['top_keywords']) == 3
    parent = db.keywords.add('Another place')
    a = db.keywords.add('Springfield', kw_type='location')
    b = db.keywords.add('Springfield', parent_id=parent, kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], a)
    keyword_tagging.tag_photo(db, photos[0], b)
    db.commit()
    assert len([k for k in dashboard_stats.get_dashboard_stats(db)['top_keywords'] if k['name'] == 'Springfield']) == 2


def test_dashboard_uses_a_label_tagged_in_the_selected_date_range(catalog):
    db, photos = catalog
    root, leaf = species_pair(db)
    keyword_tagging.tag_photo(db, photos[0], root)
    keyword_tagging.tag_photo(db, photos[2], leaf)
    db.commit()
    entry, = dashboard_stats.get_dashboard_stats(db, date_from='2024-07-01')['top_keywords']
    assert entry['name'] == 'Test Bird'
    assert entry['id'] == leaf
    assert entry['photo_count'] == 1


def test_dashboard_does_not_borrow_species_labels_from_unlinked_folders(catalog):
    db, photos = catalog
    root, leaf = species_pair(db)
    keyword_tagging.tag_photo(db, photos[0], leaf)
    db.commit()
    folder = workspace_folders.add_folder(db, '/other-vocabulary', name='Other', link_to_workspace=False)
    photo = photo_ingest.add_photo(db, folder_id=folder, filename='other.jpg', extension='.jpg', file_size=10, file_mtime=1)
    keyword_tagging.tag_photo(db, photo, root)
    db.commit()
    entry, = dashboard_stats.get_dashboard_stats(db)['top_keywords']
    assert entry['id'] == leaf
    assert entry['name'] == 'Test Bird'
    assert entry['name'] == next(g for g in grouped_keywords(db) if g['identity'] == entry['identity'])['name']


@pytest.mark.parametrize('nested', [False, True])
def test_location_reconciliation_preserves_provenance_and_import_path(catalog, nested):
    db, photos = catalog
    source, target, parent = place_pair(db, nested=nested)
    keyword_tagging.tag_photo(db, photos[0], source, source='manual')
    keyword_tagging.tag_photo(db, photos[0], target, source='accept')
    keyword_tagging.tag_photo(db, photos[1], source)
    keyword_tagging.tag_photo(db, photos[2], target)
    db.commit()
    preview = location_candidates(db)
    assert len(preview) == 1
    assert preview[0]['source_count'] == 2
    assert preview[0]['combined_count'] == 3
    reconcile_location(db, source, target)
    assert db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (source,)).fetchone() is None
    assert db.keywords.add('Lake Hodges', parent_id=parent, _resolve_alias=True) == target
    assert photo_locations.get_assigned_photo_location(db, photos[1])['place_id'] == 'test-place'
    assert db.conn.execute('SELECT source FROM photo_keywords WHERE photo_id = ? AND keyword_id = ?',
                           (photos[0], target)).fetchone()[0] == 'manual'
    assert db.conn.execute("SELECT COUNT(*) FROM pending_changes WHERE change_type = 'location'").fetchone()[0] == 2
    group = next(g for g in grouped_keywords(db) if g['id'] == target)
    assert preview[0]['source_path'] in group['paths']
    assert group['photo_count'] == 3
    assert location_candidates(db) == []
    # Remember the resolution after reopening, not just within an import run.
    path = db.conn.execute('PRAGMA database_list').fetchone()['file']
    with Database(path) as reopened:
        assert reopened.keywords.add('Lake Hodges', parent_id=parent, _resolve_alias=True) == target


def test_reconciliation_rejects_changed_or_unlinked_candidates(catalog):
    db, photos = catalog
    source, target, _ = place_pair(db)
    keyword_tagging.tag_photo(db, photos[0], source)
    child = db.keywords.add('A sublocation', parent_id=source)
    db.commit()
    with pytest.raises(ValueError):
        reconcile_location(db, source, target)
    assert db.conn.execute('SELECT COUNT(*) FROM keyword_import_aliases').fetchone()[0] == 0
    db.conn.execute('DELETE FROM keywords WHERE id = ?', (child,))
    db.conn.commit()
    unlink_library_folders(db)
    with pytest.raises(ValueError):
        reconcile_location(db, source, target)


def test_reconciliation_rolls_back_alias_and_tags_if_queueing_fails(catalog, monkeypatch):
    db, photos = catalog
    source, target, _ = place_pair(db)
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    def fail(*args, **kwargs):
        raise RuntimeError('queue failed')
    monkeypatch.setattr(SyncRepository, 'queue', fail)
    with pytest.raises(RuntimeError, match='queue failed'):
        reconcile_location(db, source, target)
    assert db.conn.execute('SELECT COUNT(*) FROM keyword_import_aliases').fetchone()[0] == 0
    assert db.conn.execute('SELECT keyword_id FROM photo_keywords WHERE photo_id = ?', (photos[0],)).fetchone()[0] == source


def test_catalog_import_does_not_attach_flat_and_hierarchical_leaf(catalog, monkeypatch):
    from importer import execute_import
    db, photos = catalog
    row = db.conn.execute('SELECT f.path, p.filename FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?',
                          (photos[0],)).fetchone()
    monkeypatch.setattr('importer.read_catalog', lambda *args, **kwargs: {
        row['path'] + '/' + row['filename']: {
            'flat_keywords': {'Lake Hodges'},
            'hierarchical_keywords': {'Imported places|Lake Hodges'},
        },
    })
    execute_import(['dummy.lrcat'], db, write_xmp=False)
    leaves = [k for k in db.photo_keywords.get_for_photo(photos[0]) if k['name'] == 'Lake Hodges']
    assert len(leaves) == 1
    assert leaves[0]['parent_id'] is not None
    target = db.upsert_place_chain({'place_id': 'test-place', 'name': 'Lake Hodges', 'lat': 33, 'lng': -117,
                                    'address_components': []})
    db.commit()
    reconcile_location(db, leaves[0]['id'], target)
    execute_import(['dummy.lrcat'], db, write_xmp=False)
    assert [k['id'] for k in db.photo_keywords.get_for_photo(photos[0])] == [target]


def test_identity_and_reconciliation_api(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    photos = [r['id'] for r in db.conn.execute('SELECT id FROM photos ORDER BY id LIMIT 2')]
    source, target, _ = place_pair(db)
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    assert client.get('/api/keywords/identities').status_code == 200
    preview = client.get('/api/keywords/location-matches').get_json()
    assert any(c['source_id'] == source for c in preview)
    assert client.post('/api/keywords/reconcile-location', json={'source_id': True, 'target_id': target}).status_code == 400
    response = client.post('/api/keywords/reconcile-location', json={'source_id': source, 'target_id': target})
    assert response.status_code == 200
    assert client.post('/api/keywords/reconcile-location', json={'source_id': source, 'target_id': target}).status_code == 400


def test_reconciliation_accepts_an_existing_descendant_location(catalog):
    db, photos = catalog
    source, target, _ = place_pair(db)
    child = db.upsert_place_chain({'name': 'Picnic area', 'place_id': 'picnic-place',
                                   'lat': 33.1, 'lng': -117.1, 'address_components': []})
    db.commit()
    db.conn.execute('UPDATE keywords SET parent_id = ? WHERE id = ?', (target, child))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    db.set_photo_location(photos[0], child)
    db.commit()
    assert location_candidates(db)[0]['conflicting_photo_count'] == 0
    reconcile_location(db, source, target)
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {target, child}
    assert photo_locations.get_assigned_photo_location(db, photos[0])['place_id'] == 'picnic-place'


def test_reconciliation_does_not_override_a_different_assigned_place(catalog):
    db, photos = catalog
    source, target, _ = place_pair(db)
    other = db.upsert_place_chain({'name': 'Another lake', 'place_id': 'another-place',
                                  'lat': 40, 'lng': -100, 'address_components': []})
    db.commit()
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    db.set_photo_location(photos[0], other)
    db.commit()
    assert location_candidates(db)[0]['conflicting_photo_count'] == 1
    with pytest.raises(ValueError, match='different linked place'):
        reconcile_location(db, source, target)
    assert photo_locations.get_assigned_photo_location(db, photos[0])['place_id'] == 'another-place'


@pytest.mark.parametrize('nested', [False, True])
@pytest.mark.parametrize('flat_present', [False, True])
def test_rescanning_and_syncing_renamed_place_keep_confirmed_import_alias(catalog, nested, flat_present):
    from pathlib import Path

    from scanner.keywords import _import_keywords_for_photo
    from sync import sync_from_xmp
    from xmp import write_sidecar

    db, photos = catalog
    source, target, parent = place_pair(db, nested=nested)
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    reconcile_location(db, source, target)
    db.update_keyword(target, name='Lake Hodges Preserve')
    db.commit()
    folder = Path(db.conn.execute('SELECT path FROM folders LIMIT 1').fetchone()[0])
    folder.mkdir()
    sidecar = folder / '0.xmp'
    hierarchy = 'Imported places|Lake Hodges' if nested else 'Lake Hodges'
    write_sidecar(str(sidecar), {'Lake Hodges'} if flat_present else set(), {hierarchy})
    _import_keywords_for_photo(db, photos[0], str(sidecar))
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {target}
    sync_from_xmp(db, [photos[0]])
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {target}
    keyword_tagging.untag_photo(db, photos[0], target)
    db.commit()
    sync_from_xmp(db, [photos[0]])
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {target}


@pytest.mark.parametrize('nested', [False, True])
def test_manual_keyword_addition_does_not_resolve_import_aliases(catalog, nested):
    db, photos = catalog
    source, target, parent = place_pair(db, nested=nested)
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    reconcile_location(db, source, target)
    manual = db.keywords.add('Lake Hodges', parent_id=parent)
    keyword_tagging.tag_photo(db, photos[1], manual)
    db.commit()
    assert manual != target
    keyword = db.conn.execute('SELECT type, place_id FROM keywords WHERE id = ?', (manual,)).fetchone()
    assert keyword['type'] == 'general'
    assert keyword['place_id'] is None
    assert photo_locations.get_assigned_photo_location(db, photos[1]) is None
    assert db.keywords.add('Lake Hodges', parent_id=parent, _resolve_alias=True) == target


def test_api_add_keyword_does_not_attach_reconciled_place_for_homonym(app_and_db):
    """Codex flagged the /api/photos/<id>/keywords entry point: an untyped
    manual add of a homonym must not silently attach the reconciled place
    and reassign the photo's map/GPS location. Exercise the HTTP boundary
    to catch a future regression where the handler grows an opt-in flag.
    """
    app, db = app_and_db
    client = app.test_client()
    source, target, _ = place_pair(db)
    seed_photo, target_photo = [
        r['id'] for r in db.conn.execute(
            'SELECT id FROM photos ORDER BY id LIMIT 2'
        )
    ]
    keyword_tagging.tag_photo(db, seed_photo, source)
    db.commit()
    reconcile_location(db, source, target)
    before = {k['id'] for k in db.photo_keywords.get_for_photo(target_photo)}
    response = client.post(
        f'/api/photos/{target_photo}/keywords',
        json={'name': 'Lake Hodges'},
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload['ok'] is True
    kid = payload['keyword_id']
    assert kid != target
    row = db.conn.execute(
        'SELECT type, place_id FROM keywords WHERE id = ?', (kid,),
    ).fetchone()
    assert row['place_id'] is None
    assert row['type'] != 'location'
    tagged = {k['id'] for k in db.photo_keywords.get_for_photo(target_photo)}
    assert target not in tagged
    assert tagged - before == {kid}


def test_leaf_import_alias_does_not_reparent_new_subtrees(catalog):
    db, photos = catalog
    source, target, _ = place_pair(db)
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    reconcile_location(db, source, target)
    imported_parent = db.keywords.add('Lake Hodges', _resolve_alias=False)
    child = db.keywords.add('Picnic area', parent_id=imported_parent)
    db.commit()
    assert imported_parent != target
    assert db.conn.execute('SELECT parent_id FROM keywords WHERE id = ?', (child,)).fetchone()[0] == imported_parent


def test_linking_a_place_to_an_existing_place_preserves_import_aliases(catalog):
    db, photos = catalog
    source, target, parent = place_pair(db, nested=True)
    keyword_tagging.tag_photo(db, photos[0], source)
    db.commit()
    reconcile_location(db, source, target)
    details = {'name': 'Lake Hodges Preserve', 'place_id': 'corrected-place',
               'lat': 33, 'lng': -117, 'address_components': []}
    survivor = db.upsert_place_chain(details)
    db.commit()
    result = db.keyword_provenance.link_keyword_to_place(target, details)
    db.commit()
    assert result == {'keyword_id': survivor, 'merged': True}
    assert db.conn.execute('SELECT keyword_id FROM keyword_import_aliases').fetchone()[0] == survivor
    assert db.keywords.add('Lake Hodges', parent_id=parent, _resolve_alias=True) == survivor
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {survivor}


@pytest.mark.parametrize('reader', ['scanner', 'embedded', 'sync', 'catalog'])
@pytest.mark.parametrize('existing_place', [False, True])
def test_import_rejects_conflicting_confirmed_locations_before_changing_tags(catalog, monkeypatch, reader, existing_place):
    from pathlib import Path

    from importer import execute_import
    from scanner.keywords import _import_embedded_keywords_for_photo, _import_keywords_for_photo
    from sync import sync_from_xmp
    from xmp import write_sidecar

    db, photos = catalog
    targets = []
    for index, state in enumerate(['Illinois', 'Missouri']):
        parent = db.keywords.add(state)
        source = db.keywords.add('Springfield', parent_id=parent)
        db.commit()
        target = db.upsert_place_chain({'name': 'Springfield', 'place_id': f'springfield-{index}',
                                        'lat': 38 + index, 'lng': -90, 'address_components': []})
        db.commit()
        keyword_tagging.tag_photo(db, photos[index], source)
        db.commit()
        reconcile_location(db, source, target)
        targets.append(target)
    original = db.keywords.add('Original keyword')
    keyword_tagging.tag_photo(db, photos[2], original)
    db.commit()
    if existing_place:
        keyword_tagging.tag_photo(db, photos[2], targets[0])
        db.commit()
    before = {k['id'] for k in db.photo_keywords.get_for_photo(photos[2])}
    hierarchy = {'Missouri|Springfield'} if existing_place else {'Illinois|Springfield', 'Missouri|Springfield'}
    # Including Springfield keeps an existing same-name location during
    # Sync from XMP too; adding the other alias must not leave both assigned.
    flat = {'Springfield', 'Do not partially import'}
    folder = Path(db.conn.execute('SELECT path FROM folders LIMIT 1').fetchone()[0])
    folder.mkdir()
    sidecar = folder / '2.xmp'
    write_sidecar(str(sidecar), flat, hierarchy)
    if reader == 'catalog':
        monkeypatch.setattr('importer.read_catalog', lambda *args, **kwargs: {
            str(folder / '2.jpg'): {'flat_keywords': flat, 'hierarchical_keywords': hierarchy},
        })
        result = execute_import(['dummy.lrcat'], db, write_xmp=False)
        assert result['failed'] == 1
        assert result['imported'] == 0
    elif reader == 'embedded':
        # Keywords inside the file are a second, older copy: a conflict skips
        # this photo's embedded keywords instead of failing the whole scan.
        file_meta = {'XMP': {'Subject': sorted(flat), 'HierarchicalSubject': sorted(hierarchy)}}
        assert _import_embedded_keywords_for_photo(db, photos[2], file_meta) is False
    else:
        with pytest.raises(ValueError, match='different linked places'):
            if reader == 'scanner':
                _import_keywords_for_photo(db, photos[2], str(sidecar))
            else:
                sync_from_xmp(db, [photos[2]])
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[2])} == before


def _sidecar_with_marker(path, *, marker, owned, flat, hierarchical):
    """Write a sidecar with an explicit Vireo location-keyword ownership marker."""
    from xmp import (
        LOCATION_KEYWORDS_MARKER,
        LOCATION_KEYWORDS_OWNED,
        SidecarEditor,
    )

    editor = SidecarEditor(str(path))
    editor.add_keywords(flat_keywords=set(flat), hierarchical_keywords=set(hierarchical))
    desc = editor.document.description()
    desc.set(LOCATION_KEYWORDS_MARKER, marker)
    if owned is not None:
        desc.set(LOCATION_KEYWORDS_OWNED, owned)
    editor.document.dirty = True
    editor.commit()


def test_drop_stale_vireo_location_keywords_keeps_a_users_flat_leaf(catalog, tmp_path):
    """A queued change does not drop a flat leaf Vireo never claimed to own."""
    from keyword_identity import drop_stale_vireo_location_keywords

    db, photos = catalog
    db.pending_changes.queue(photos[0], 'location', 'effective')
    db.commit()
    sidecar = tmp_path / 'photo.xmp'
    _sidecar_with_marker(
        sidecar,
        marker='United States|California|Kumeyaay Lake',
        owned='hier',
        flat={'Kumeyaay Lake', 'House finch'},
        hierarchical={'United States|California|Kumeyaay Lake', 'Birds|House finch'},
    )
    flat, hier = drop_stale_vireo_location_keywords(
        db, photos[0], str(sidecar),
        {'Kumeyaay Lake', 'House finch'},
        ['United States|California|Kumeyaay Lake', 'Birds|House finch'],
    )
    assert flat == {'Kumeyaay Lake', 'House finch'}
    assert 'United States|California|Kumeyaay Lake' not in hier
    assert 'Birds|House finch' in hier


def test_drop_stale_vireo_location_keywords_keeps_a_users_hierarchy(catalog, tmp_path):
    """A queued change does not drop a hierarchy Vireo never claimed to own."""
    from keyword_identity import drop_stale_vireo_location_keywords

    db, photos = catalog
    db.pending_changes.queue(photos[0], 'location', 'effective')
    db.commit()
    sidecar = tmp_path / 'photo.xmp'
    _sidecar_with_marker(
        sidecar,
        marker='United States|California|Kumeyaay Lake',
        owned='flat',
        flat={'Kumeyaay Lake'},
        hierarchical={'United States|California|Kumeyaay Lake'},
    )
    flat, hier = drop_stale_vireo_location_keywords(
        db, photos[0], str(sidecar),
        {'Kumeyaay Lake'},
        ['United States|California|Kumeyaay Lake'],
    )
    assert flat == set()
    assert hier == ['United States|California|Kumeyaay Lake']


def test_drop_stale_vireo_location_keywords_legacy_marker_drops_both(catalog, tmp_path):
    """A sidecar written before the ownership record keeps the old behaviour."""
    from keyword_identity import drop_stale_vireo_location_keywords

    db, photos = catalog
    db.pending_changes.queue(photos[0], 'location', 'effective')
    db.commit()
    sidecar = tmp_path / 'photo.xmp'
    _sidecar_with_marker(
        sidecar,
        marker='United States|California|Kumeyaay Lake',
        owned=None,  # legacy: companion attribute absent
        flat={'Kumeyaay Lake'},
        hierarchical={'United States|California|Kumeyaay Lake'},
    )
    flat, hier = drop_stale_vireo_location_keywords(
        db, photos[0], str(sidecar),
        {'Kumeyaay Lake'},
        ['United States|California|Kumeyaay Lake'],
    )
    assert flat == set()
    assert hier == []

def test_manual_merge_preview_and_sidecar_updates(catalog):
    db, photos = catalog
    source = db.keywords.add('Wing St. Canyon', kw_type='location')
    target = db.keywords.add('Wing Street Canyon', kw_type='location')
    db.update_keyword(target, latitude=32.7447, longitude=-117.2186)
    keyword_tagging.tag_photo(db, photos[0], source, source='manual')
    keyword_tagging.tag_photo(db, photos[0], target, source='accept')
    keyword_tagging.tag_photo(db, photos[1], source)
    keyword_tagging.tag_photo(db, photos[2], target)
    db.commit()
    ws = db._ws_id()
    other = db.catalog_key
    db.commit()
    folder = db.conn.execute('SELECT folder_id FROM photos WHERE id = ?', (photos[0],)).fetchone()[0]
    workspace_folders.add_workspace_folder(db, other, folder)
    selection = [source, target]
    preview = preview_keyword_merge(db, selection, target)
    assert preview['combined_count'] == 3
    assert (preview['latitude'], preview['longitude']) == (32.7447, -117.2186)
    assert db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (source,)).fetchone()
    assert not db.conn.execute('SELECT 1 FROM pending_changes').fetchone()
    merge_keywords(db, selection, target, preview['preview_token'])
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (source,)).fetchone()
    assert {r['photo_id'] for r in db.conn.execute('SELECT photo_id FROM photo_keywords WHERE keyword_id = ?', (target,))} == set(photos)
    assert db.conn.execute('SELECT source FROM photo_keywords WHERE photo_id = ? AND keyword_id = ?', (photos[0], target)).fetchone()[0] == 'manual'
    for workspace in (ws, other):
        pending = {(r['photo_id'], r['change_type'], r['value']) for r in db.conn.execute(
            'SELECT * FROM pending_changes WHERE workspace_id = ?', (workspace,))}
        for photo in photos[:2]:
            assert (photo, 'keyword_remove_flat', 'Wing St. Canyon') in pending
            assert (photo, 'keyword_add', 'Wing Street Canyon') in pending
        for photo in photos:
            assert (photo, 'location', 'effective') in pending


def test_manual_merge_general_into_linked_place_remembers_import(catalog):
    db, photos = catalog
    source, target, parent = place_pair(db, name='Whatcom Falls Park', nested=True)
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    assert db.keywords.add('Whatcom Falls Park', parent_id=parent, _resolve_alias=True) == target
    assert photo_locations.get_assigned_photo_location(db, photos[0])['place_id'] == 'test-place'


def test_manual_merge_multiple_keywords_and_coordinate_pair(catalog):
    db, photos = catalog
    ids = [db.keywords.add(name, kw_type='location') for name in ('Short', 'Long', 'Alternative')]
    for photo, kid in zip(photos, ids, strict=True):
        keyword_tagging.tag_photo(db, photo, kid)
        db.commit()
    db.update_keyword(ids[0], latitude=99)
    db.update_keyword(ids[1], latitude=32, longitude=-117)
    db.commit()
    preview = preview_keyword_merge(db, ids, ids[0])
    assert (preview['latitude'], preview['longitude']) == (32, -117)
    merge_keywords(db, ids, ids[0], preview['preview_token'])
    row = db.conn.execute('SELECT * FROM keywords WHERE id = ?', (ids[0],)).fetchone()
    assert (row['latitude'], row['longitude']) == (32, -117)
    assert all(db.photo_keywords.get_for_photo(p)[0]['id'] == ids[0] for p in photos)


def test_manual_merge_stale_preview_and_rollback(catalog, monkeypatch):
    db, photos = catalog
    source, target, _ = place_pair(db)
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    ids = [source, target]
    preview = preview_keyword_merge(db, ids, target)
    keyword_tagging.tag_photo(db, photos[2], source)
    db.commit()
    with pytest.raises(ValueError, match='changed'):
        merge_keywords(db, ids, target, preview['preview_token'])
    preview = preview_keyword_merge(db, ids, target)
    def fail(*args, **kwargs):
        raise RuntimeError('queue failed')
    monkeypatch.setattr(SyncRepository, 'queue', fail)
    with pytest.raises(RuntimeError, match='queue failed'):
        merge_keywords(db, ids, target, preview['preview_token'])
    assert db.photo_keywords.get_for_photo(photos[0])[0]['id'] == source
    assert not db.conn.execute('SELECT 1 FROM keyword_import_aliases').fetchone()
    assert not db.conn.execute('SELECT 1 FROM pending_changes').fetchone()


@pytest.mark.parametrize('case', ['species', 'photo_conflict', 'alias', 'outside_library', 'overlap'])
def test_manual_merge_rejects_unsafe_selection(catalog, case):
    db, photos = catalog
    source, target, _ = place_pair(db)
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    if case == 'species':
        db.conn.execute('UPDATE keywords SET is_species = 1 WHERE id = ?', (source,))
    elif case in ('photo_conflict', 'alias'):
        other = db.upsert_place_chain({'place_id': 'other-place', 'name': 'Other lake', 'lat': 34, 'lng': -116, 'address_components': []})
        db.commit()
        if case == 'photo_conflict':
            keyword_tagging.tag_photo(db, photos[0], other)
            db.commit()
        else:
            from keyword_identity import path_key
            db.conn.execute('INSERT INTO keyword_import_aliases VALUES (?, ?, ?)', (path_key(['Lake Hodges']), '["Lake Hodges"]', other))
    elif case == 'outside_library':
        unlink_library_folders(db)
    elif case == 'overlap':
        # The source's subtree contains the row being kept, so absorbing it
        # would write the survivor as its own parent.
        db.conn.execute('UPDATE keywords SET parent_id = ? WHERE id = ?', (source, target))
    db.conn.commit()
    with pytest.raises(ValueError):
        preview_keyword_merge(db, [source, target], target)
    assert db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (source,)).fetchone()


def _nested_place_branches(db):
    """A junk-rooted duplicate branch beside a clean one, as geocoding leaves it."""
    junk = db.keywords.add('92004', kw_type='location')
    stray = db.keywords.add('Borrego Springs', parent_id=junk, kw_type='location')
    road = db.keywords.add('Unnamed Road', parent_id=stray, kw_type='location')
    trailhead = db.keywords.add('Trailhead', parent_id=road, kw_type='location')
    county = db.keywords.add('San Diego County', kw_type='location')
    kept = db.keywords.add('Borrego Springs', parent_id=county, kw_type='location')
    db.commit()
    return stray, kept, road, trailhead


def test_manual_merge_reparents_a_whole_subtree(catalog):
    """A duplicate branch merges children and all; the preview's predicted
    paths are the paths the write path actually produces, and every photo
    tagged on a moved descendant gets its sidecar hierarchy rewritten even
    though its own flat keyword never changed."""
    db, photos = catalog
    stray, kept, road, trailhead = _nested_place_branches(db)
    keyword_tagging.tag_photo(db, photos[0], trailhead)
    keyword_tagging.tag_photo(db, photos[1], kept)
    db.commit()
    preview = preview_keyword_merge(db, [stray, kept], kept)

    assert [(c['id'], c['outcome'], c['to_path']) for c in preview['children']] == [
        (road, 'move', ['San Diego County', 'Borrego Springs', 'Unnamed Road']),
    ]
    assert preview['children'][0]['photo_count'] == 1
    predicted = {int(k): v[1] for k, v in preview['path_changes'].items()}
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])

    rows = [dict(r) for r in db.conn.execute('SELECT * FROM keywords')]
    actual = keyword_paths(rows)
    assert all(actual[kid] == path for kid, path in predicted.items())
    assert actual[trailhead] == [
        'San Diego County', 'Borrego Springs', 'Unnamed Road', 'Trailhead']
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (stray,)).fetchone()

    merges = [json.loads(r['value']) for r in db.conn.execute(
        "SELECT value FROM pending_changes WHERE photo_id = ? AND change_type = 'keyword_merge'",
        (photos[0],))]
    moved = next(m for m in merges if m['target_id'] == trailhead)
    assert moved['source_path'] == [
        '92004', 'Borrego Springs', 'Unnamed Road', 'Trailhead']
    assert moved['target_path'] == actual[trailhead]
    assert db.conn.execute(
        "SELECT 1 FROM pending_changes WHERE photo_id = ? AND change_type = 'location'",
        (photos[0],)).fetchone()


def test_manual_merge_child_collisions_match_the_write_path(catalog):
    """The preview replays the merge's own collision rules, so what it says
    about each colliding child is what the merge does: same type collapses,
    a distinct Google place under the same name survives under a suffix."""
    db, photos = catalog
    old = db.keywords.add('Park', kw_type='location')
    new = db.keywords.add('Parc', kw_type='location')
    twin_old = db.keywords.add('Trail', parent_id=old, kw_type='location')
    twin_new = db.keywords.add('Trail', parent_id=new, kw_type='location')
    place_old = db.keywords.add('Overlook', parent_id=old, kw_type='location')
    place_new = db.keywords.add('Overlook', parent_id=new, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'place-aaaaaaaa' WHERE id = ?", (place_old,))
    db.conn.execute("UPDATE keywords SET place_id = 'place-bbbbbbbb' WHERE id = ?", (place_new,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], twin_old)
    keyword_tagging.tag_photo(db, photos[1], twin_new)
    keyword_tagging.tag_photo(db, photos[2], place_old)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    outcomes = {c['id']: (c['outcome'], c['new_name']) for c in preview['children']}
    assert outcomes[twin_old] == ('merge', 'Trail')
    assert outcomes[place_old] == ('rename', 'Overlook (aaaaaaaa)')

    merge_keywords(db, [old, new], new, preview['preview_token'])
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (twin_old,)).fetchone()
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?', (twin_new,))} == {
        photos[0], photos[1]}
    survivor = db.conn.execute(
        'SELECT name, parent_id FROM keywords WHERE id = ?', (place_old,)).fetchone()
    assert (survivor['name'], survivor['parent_id']) == ('Overlook (aaaaaaaa)', new)
    assert db.conn.execute(
        'SELECT place_id FROM keywords WHERE id = ?', (place_new,)).fetchone()[0] == 'place-bbbbbbbb'



def test_manual_merge_at_the_root_collapses_a_whole_duplicate_chain(catalog):
    """Geocoding can leave a second copy of a whole place chain under a junk
    root. Merging the two roots has to cascade all the way down in one pass,
    and each collapsing level has to name the keyword it lands in rather than
    reporting a destination it no longer has."""
    db, photos = catalog
    junk = db.keywords.add('92004', kw_type='location')
    db.commit()
    stray = junk
    for name in ('United States', 'California', 'Borrego Springs'):
        stray = db.keywords.add(name, parent_id=stray, kw_type='location')
        db.commit()
    trailhead = db.keywords.add('Trailhead', parent_id=stray, kw_type='location')
    db.commit()
    kept = None
    for name in ('United States', 'California', 'Borrego Springs'):
        kept = db.keywords.add(name, parent_id=kept, kw_type='location')
        db.commit()
    trail = db.keywords.add('Nature Trail', parent_id=kept, kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], trailhead)
    keyword_tagging.tag_photo(db, photos[1], trail)
    db.commit()
    stray_root = db.conn.execute(
        "SELECT id FROM keywords WHERE name = 'United States' AND parent_id = ?",
        (junk,)).fetchone()[0]
    kept_root = db.conn.execute(
        "SELECT id FROM keywords WHERE name = 'United States' AND parent_id IS NULL"
    ).fetchone()[0]

    preview = preview_keyword_merge(db, [stray_root, kept_root], kept_root)
    assert preview['removed_count'] == 3
    assert all(child['to_path'] for child in preview['children'])
    assert [(c['name'], c['outcome']) for c in preview['children']] == [
        ('California', 'merge'), ('Borrego Springs', 'merge'), ('Trailhead', 'move')]
    merge_keywords(db, [stray_root, kept_root], kept_root, preview['preview_token'])

    rows = [dict(r) for r in db.conn.execute('SELECT * FROM keywords')]
    actual = keyword_paths(rows)
    assert actual[trailhead] == ['United States', 'California', 'Borrego Springs', 'Trailhead']
    assert actual[trail] == ['United States', 'California', 'Borrego Springs', 'Nature Trail']
    # Only the emptied junk root is left behind; nothing else duplicated.
    assert sorted(' > '.join(actual[r['id']]) for r in rows
                  if r['type'] == 'location') == [
        '92004',
        'United States',
        'United States > California',
        'United States > California > Borrego Springs',
        'United States > California > Borrego Springs > Nature Trail',
        'United States > California > Borrego Springs > Trailhead',
    ]


def test_merging_parents_keeps_same_named_children_of_different_species(catalog):
    """Two branches can each hold a "Hummingbird" that means a different bird.
    Same name and same type is not the same keyword: collapsing them keeps the
    destination's taxon and drops the source's, so the migrating row's photos
    would come out tagged as the other species. Keep both instead, the way the
    distinct-Google-place collision already does."""
    db, photos = catalog
    anna = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte anna', 'Anna\u2019s Hummingbird', 'species', 5112)").lastrowid
    costa = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte costae', 'Costa\u2019s Hummingbird', 'species', 5113)").lastrowid
    old = db.keywords.add('Trip A')
    new = db.keywords.add('Trip B')
    old_bird = db.keywords.add('Hummingbird', parent_id=old, is_species=True)
    new_bird = db.keywords.add('Hummingbird', parent_id=new, is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (anna, old_bird))
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (costa, new_bird))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], old_bird)
    keyword_tagging.tag_photo(db, photos[1], new_bird)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [
        ('Hummingbird', 'rename')]
    merge_keywords(db, [old, new], new, preview['preview_token'])

    survivor = db.conn.execute(
        'SELECT name, parent_id, taxon_id FROM keywords WHERE id = ?', (old_bird,)).fetchone()
    assert (survivor['name'], survivor['parent_id'], survivor['taxon_id']) == (
        f'Hummingbird (id-{old_bird})', new, anna)
    assert db.conn.execute(
        'SELECT keyword_id FROM photo_keywords WHERE photo_id = ?',
        (photos[0],)).fetchone()['keyword_id'] == old_bird


def test_merging_parents_still_collapses_children_of_the_same_species(catalog):
    """The split above must not block the ordinary case: a local taxon_id and
    the matching iNat source_taxon_id name one species, so those children are
    duplicates and still collapse into one."""
    db, photos = catalog
    anna = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte anna', 'Anna\u2019s Hummingbird', 'species', 5112)").lastrowid
    old = db.keywords.add('Trip A')
    new = db.keywords.add('Trip B')
    old_bird = db.keywords.add('Hummingbird', parent_id=old, is_species=True)
    new_bird = db.keywords.add('Hummingbird', parent_id=new, is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', source_taxon_id = 5112 WHERE id = ?",
                    (old_bird,))
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (anna, new_bird))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], old_bird)
    keyword_tagging.tag_photo(db, photos[1], new_bird)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [
        ('Hummingbird', 'merge')]
    merge_keywords(db, [old, new], new, preview['preview_token'])
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (old_bird,)).fetchone()
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?', (new_bird,))} == {
        photos[0], photos[1]}


def test_child_collapse_folds_source_taxon_id_onto_unlinked_survivor(catalog):
    """`keywords_claim_different_taxa` treats a bare `source_taxon_id` as
    identity, so it lets the collapse proceed when the destination has no
    claim of its own. The recursive merge then has to fold that iNat id
    onto the survivor -- otherwise the migrating row's only external
    taxon identity is deleted and its photos land on an unlinked species
    row."""
    db, photos = catalog
    old = db.keywords.add('Trip A')
    new = db.keywords.add('Trip B')
    old_bird = db.keywords.add('Hummingbird', parent_id=old, is_species=True)
    new_bird = db.keywords.add('Hummingbird', parent_id=new, is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', source_taxon_id = 5112 WHERE id = ?",
                    (old_bird,))
    db.conn.execute("UPDATE keywords SET type = 'taxonomy' WHERE id = ?",
                    (new_bird,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], old_bird)
    keyword_tagging.tag_photo(db, photos[1], new_bird)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [
        ('Hummingbird', 'merge')]
    merge_keywords(db, [old, new], new, preview['preview_token'])

    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (old_bird,)).fetchone()
    survivor = db.conn.execute(
        'SELECT source_taxon_id, taxon_id FROM keywords WHERE id = ?',
        (new_bird,)).fetchone()
    assert (survivor['source_taxon_id'], survivor['taxon_id']) == (5112, None)
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?', (new_bird,))} == {
        photos[0], photos[1]}


def test_merge_conflict_guard_covers_photos_tagged_only_on_a_moved_descendant(catalog):
    """The selected rows are not the whole blast radius -- a photo can be
    tagged only on a descendant the merge is about to move. If that photo also
    carries an unrelated linked place, the merge would queue it a location
    resync that exports the wrong coordinates, so it has to trip the guard."""
    db, photos = catalog
    stray = db.keywords.add('Stray', kw_type='location')
    leaf = db.keywords.add('Leaf', parent_id=stray, kw_type='location')
    kept = db.keywords.add('Kept', kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'keep-place' WHERE id = ?", (kept,))
    elsewhere = db.upsert_place_chain({
        'place_id': 'other-place', 'name': 'Elsewhere', 'lat': 50, 'lng': 10,
        'address_components': []})
    db.commit()
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], leaf)
    keyword_tagging.tag_photo(db, photos[0], elsewhere)
    keyword_tagging.tag_photo(db, photos[1], kept)
    db.commit()

    with pytest.raises(ValueError, match='different linked place'):
        preview_keyword_merge(db, [stray, kept], kept)
    assert db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (stray,)).fetchone()


def test_merge_rewrites_sidecars_for_children_collapsed_by_recursion(catalog):
    """A child that collapses into a same-named sibling stops existing, so a
    rewrite keyed to surviving rows skips its photos entirely: their sidecars
    keep the retired hierarchy and a later rescan recreates the branch that
    was just merged away. Point those photos at the sibling instead."""
    db, photos = catalog
    old = db.keywords.add('Trip A', kw_type='location')
    new = db.keywords.add('Trip B', kw_type='location')
    old_lake = db.keywords.add('Lake', parent_id=old, kw_type='location')
    new_lake = db.keywords.add('Lake', parent_id=new, kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], old_lake)
    keyword_tagging.tag_photo(db, photos[1], new_lake)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [('Lake', 'merge')]
    merge_keywords(db, [old, new], new, preview['preview_token'])

    merges = [json.loads(r['value']) for r in db.conn.execute(
        "SELECT value FROM pending_changes WHERE photo_id = ? AND change_type = 'keyword_merge'",
        (photos[0],))]
    assert {'source_path': ['Trip A', 'Lake'], 'target_id': new_lake,
            'target_path': ['Trip B', 'Lake']} in merges
    assert db.conn.execute(
        "SELECT 1 FROM pending_changes WHERE photo_id = ? AND change_type = 'location'",
        (photos[0],)).fetchone()
    # The retired path must resolve to the surviving sibling on re-import, or
    # the next scan rebuilds "Trip A > Lake" from the untouched sidecar.
    alias = db.conn.execute(
        'SELECT keyword_id FROM keyword_import_aliases WHERE path_key = ?',
        (path_key(['Trip A', 'Lake']),)).fetchone()
    assert alias['keyword_id'] == new_lake


def test_merge_rewrites_the_survivors_own_hierarchy_when_the_chooser_renames_it(catalog):
    """A photo tagged only with the retained row still has that row's OLD path
    in its sidecar after a chooser rename. The flat remove/add pair does not
    touch lr:hierarchicalSubject, so without a rewrite the retired hierarchy
    survives and a later scan can rebuild it."""
    db, photos = catalog
    county = db.keywords.add('San Diego County', kw_type='location')
    junk = db.keywords.add('92004', kw_type='location')
    stray = db.keywords.add('Borrego', parent_id=junk, kw_type='location')
    kept = db.keywords.add('Borrego', parent_id=county, kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], kept)
    keyword_tagging.tag_photo(db, photos[1], stray)
    db.commit()

    overrides = {'name': 'Borrego Springs'}
    preview = preview_keyword_merge(db, [stray, kept], kept, overrides)
    merge_keywords(db, [stray, kept], kept, preview['preview_token'], overrides)

    merges = [json.loads(r['value']) for r in db.conn.execute(
        "SELECT value FROM pending_changes WHERE photo_id = ? AND change_type = 'keyword_merge'",
        (photos[0],))]
    assert {'source_path': ['San Diego County', 'Borrego'], 'target_id': kept,
            'target_path': ['San Diego County', 'Borrego Springs']} in merges
    alias = db.conn.execute(
        'SELECT keyword_id FROM keyword_import_aliases WHERE path_key = ?',
        (path_key(['San Diego County', 'Borrego']),)).fetchone()
    assert alias['keyword_id'] == kept


def test_merging_a_location_away_resyncs_even_when_the_result_is_general(catalog):
    """The type chooser allows a location source to merge into a general
    target. The photos keep the survivor's general tag, but their sidecars
    still hold the vireo location marker, hierarchy and coordinates that the
    deleted location row exported -- only a `location` change clears those."""
    db, photos = catalog
    location = db.keywords.add('Wing Canyon', kw_type='location')
    general = db.keywords.add('Wing Cyn', kw_type='general')
    keyword_tagging.tag_photo(db, photos[0], location)
    keyword_tagging.tag_photo(db, photos[1], general)
    db.commit()

    preview = preview_keyword_merge(db, [location, general], general)
    assert preview['resolved']['type'] == 'general'
    merge_keywords(db, [location, general], general, preview['preview_token'])

    resynced = {r['photo_id'] for r in db.conn.execute(
        "SELECT photo_id FROM pending_changes WHERE change_type = 'location'")}
    assert photos[0] in resynced


def test_merge_allows_a_linked_descendant_to_collapse_into_an_unlinked_twin(catalog):
    """A source descendant carrying a place, colliding with a same-named
    destination descendant that has none, collapses safely -- the merge hands
    its place to the survivor. The conflict guard reads pre-merge ids, so it
    has to count rows the plan absorbs as compatible or it rejects a perfectly
    valid subtree merge."""
    db, photos = catalog
    kept = db.keywords.add('Park', kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'kept-place' WHERE id = ?", (kept,))
    kept_lake = db.keywords.add('Lake', parent_id=kept, kw_type='location')
    stray = db.keywords.add('Parc', kw_type='location')
    stray_lake = db.keywords.add('Lake', parent_id=stray, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'lake-place' WHERE id = ?", (stray_lake,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], stray_lake)
    keyword_tagging.tag_photo(db, photos[1], kept_lake)
    db.commit()

    preview = preview_keyword_merge(db, [stray, kept], kept)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [('Lake', 'merge')]
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])
    # The absorbed row's place moved onto the surviving twin rather than vanishing.
    assert db.conn.execute(
        'SELECT place_id FROM keywords WHERE id = ?', (kept_lake,)).fetchone()[0] == 'lake-place'
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?', (kept_lake,))} == {
        photos[0], photos[1]}


def _two_hummingbird_branches(db):
    """Two trips each holding a "Hummingbird" that means a different bird."""
    anna = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte anna', 'Anna bird', 'species', 5112)").lastrowid
    costa = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte costae', 'Costa bird', 'species', 5113)").lastrowid
    old = db.keywords.add('Trip A')
    new = db.keywords.add('Trip B')
    old_bird = db.keywords.add('Hummingbird', parent_id=old, is_species=True)
    new_bird = db.keywords.add('Hummingbird', parent_id=new, is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (anna, old_bird))
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (costa, new_bird))
    db.conn.commit()
    return old, new, old_bird, new_bird


def test_disambiguated_child_carries_its_dependent_names(catalog):
    """Keeping a colliding child under a suffixed name is still a rename. An
    unsynced keyword_add left on the old spelling would write a word the
    database no longer has, and the photos need the flat remove/add so their
    sidecars follow the row."""
    db, photos = catalog
    old, new, old_bird, new_bird = _two_hummingbird_branches(db)
    keyword_tagging.tag_photo(db, photos[0], old_bird)
    keyword_tagging.tag_photo(db, photos[1], new_bird)
    db.commit()
    db.pending_changes.queue(photos[0], 'keyword_add', 'Hummingbird')
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    merge_keywords(db, [old, new], new, preview['preview_token'])

    renamed = f'Hummingbird (id-{old_bird})'
    assert db.conn.execute(
        'SELECT name FROM keywords WHERE id = ?', (old_bird,)).fetchone()[0] == renamed
    pending = {(r['change_type'], r['value']) for r in db.conn.execute(
        'SELECT change_type, value FROM pending_changes WHERE photo_id = ?', (photos[0],))}
    assert ('keyword_add', renamed) in pending
    assert ('keyword_add', 'Hummingbird') not in pending
    assert ('keyword_remove_flat', 'Hummingbird') in pending


def test_disambiguation_skips_a_name_that_is_already_taken(catalog):
    """The suffix is not unique by construction -- a user can already own the
    exact name it produces. Colliding a second time raised a bare SQLite
    IntegrityError out of /api/keywords/merge."""
    db, photos = catalog
    old, new, old_bird, new_bird = _two_hummingbird_branches(db)
    squatter = db.keywords.add(f'Hummingbird (id-{old_bird})', parent_id=new)
    keyword_tagging.tag_photo(db, photos[0], old_bird)
    keyword_tagging.tag_photo(db, photos[1], new_bird)
    keyword_tagging.tag_photo(db, photos[2], squatter)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    planned = next(c['new_name'] for c in preview['children'] if c['id'] == old_bird)
    assert planned == f'Hummingbird (id-{old_bird}) 2'
    merge_keywords(db, [old, new], new, preview['preview_token'])

    assert sorted(r['name'] for r in db.conn.execute(
        'SELECT name FROM keywords WHERE parent_id = ?', (new,))) == [
        'Hummingbird', f'Hummingbird (id-{old_bird})', f'Hummingbird (id-{old_bird}) 2']
    # The squatter keeps its own row and photo; only the migrating child moved.
    assert db.conn.execute(
        'SELECT keyword_id FROM photo_keywords WHERE photo_id = ?',
        (photos[2],)).fetchone()['keyword_id'] == squatter


def test_merge_keeps_a_legacy_species_flag_a_retype_cleared(catalog):
    """A legacy ``general, is_species=1`` row absorbing a taxonomy row: the
    merge clears is_species on the way through so a retyped row cannot leak
    into species queries, and the chooser then restores a species link. The
    finalization has to set the flag from the resolved state, not leave the
    intermediate one -- a linked row that ``is_species = 1 OR type =
    'taxonomy'`` misses is invisible to every species surface."""
    db, photos = catalog
    anna = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte anna', 'Anna bird', 'species', 5112)").lastrowid
    legacy = db.keywords.add('Hummer', kw_type='general')
    db.commit()
    db.conn.execute('UPDATE keywords SET is_species = 1 WHERE id = ?', (legacy,))
    taxonomy = db.keywords.add('Hummingbird', is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (anna, taxonomy))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], taxonomy)
    keyword_tagging.tag_photo(db, photos[1], legacy)
    db.commit()

    preview = preview_keyword_merge(db, [taxonomy, legacy], legacy)
    assert preview['resolved']['taxon_id'] == anna
    merge_keywords(db, [taxonomy, legacy], legacy, preview['preview_token'])

    row = db.conn.execute(
        'SELECT type, is_species, taxon_id FROM keywords WHERE id = ?', (legacy,)).fetchone()
    assert (row['type'], row['taxon_id']) == ('general', anna)
    assert row['is_species'] == 1


def test_merge_does_not_give_a_chosen_place_another_places_coordinates(catalog):
    """A retained Google place owns its own point. Filling a coordinate-less
    chosen place from an unrelated row would put it somewhere it isn't -- and
    the merge exports the result as GPS to every tagged photo."""
    db, photos = catalog
    unlocated = db.keywords.add('Overlook', kw_type='location')
    located = db.keywords.add('Overlook Point', kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'place-a' WHERE id = ?", (unlocated,))
    db.conn.execute("UPDATE keywords SET place_id = 'place-b', latitude = 48.0, "
                    "longitude = 11.0 WHERE id = ?", (located,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], unlocated)
    keyword_tagging.tag_photo(db, photos[1], located)
    db.commit()

    preview = preview_keyword_merge(db, [unlocated, located], located, {'place_id': 'place-a'})
    assert preview['resolved']['place_id'] == 'place-a'
    assert (preview['latitude'], preview['longitude']) == (None, None)
    # Dropping the link entirely is the case where a fallback is still right.
    unlinked = preview_keyword_merge(db, [unlocated, located], located, {'place_id': None})
    assert (unlinked['latitude'], unlinked['longitude']) == (48.0, 11.0)


def test_planner_folds_absorbed_identity_for_a_third_branch(catalog):
    """With three branches, the second same-named child is compared against a
    destination the first one already folded its place into. A simulation that
    skips that fold predicts a collapse the write path turns into a rename,
    and the aliases queued from the prediction would point the child's photos
    at the wrong sibling."""
    db, photos = catalog
    first = db.keywords.add('Trip A', kw_type='location')
    second = db.keywords.add('Trip B', kw_type='location')
    kept = db.keywords.add('Trip C', kw_type='location')
    first_lake = db.keywords.add('Lake', parent_id=first, kw_type='location')
    second_lake = db.keywords.add('Lake', parent_id=second, kw_type='location')
    kept_lake = db.keywords.add('Lake', parent_id=kept, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'lake-a' WHERE id = ?", (first_lake,))
    db.conn.execute("UPDATE keywords SET place_id = 'lake-b' WHERE id = ?", (second_lake,))
    db.conn.commit()
    for photo, keyword in zip(photos, (first_lake, second_lake, kept_lake), strict=True):
        keyword_tagging.tag_photo(db, photo, keyword)
        db.commit()

    preview = preview_keyword_merge(db, [first, second, kept], kept)
    predicted = {c['id']: c['outcome'] for c in preview['children']}
    assert predicted[first_lake] == 'merge'
    # lake-a folded onto the unlinked survivor, so lake-b is now a conflict.
    assert predicted[second_lake] == 'rename'
    merge_keywords(db, [first, second, kept], kept, preview['preview_token'])

    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (first_lake,)).fetchone()
    survivor = db.conn.execute(
        'SELECT name, parent_id FROM keywords WHERE id = ?', (second_lake,)).fetchone()
    assert (survivor['name'], survivor['parent_id']) == ('Lake (lake-b)', kept)
    assert db.conn.execute(
        'SELECT place_id FROM keywords WHERE id = ?', (kept_lake,)).fetchone()[0] == 'lake-a'


def test_species_options_group_by_resolved_identity(catalog):
    """One row linked by local taxon_id and another by the matching iNat
    source_taxon_id name the same species. Offering two indistinguishable
    choices would demand a decision that has no answer."""
    db, photos = catalog
    anna = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte anna', 'Anna bird', 'species', 5112)").lastrowid
    by_local = db.keywords.add('Hummer A', is_species=True)
    by_inat = db.keywords.add('Hummer B', is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (anna, by_local))
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', source_taxon_id = 5112 WHERE id = ?",
                    (by_inat,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], by_local)
    keyword_tagging.tag_photo(db, photos[1], by_inat)
    db.commit()

    preview = preview_keyword_merge(db, [by_local, by_inat], by_local)
    assert len(preview['options']['species']) == 1
    assert preview['requires_choice'] == []
    assert 'preview_token' in preview


def test_merge_refuses_to_steal_an_alias_owned_by_an_unrelated_keyword(catalog):
    """Every retired path gets aliased to wherever its photos land, so a
    moved descendant's old path can hijack a durable alias some other keyword
    already owns and silently redirect future imports."""
    db, photos = catalog
    stray = db.keywords.add('Stray', kw_type='location')
    leaf = db.keywords.add('Leaf', parent_id=stray, kw_type='location')
    kept = db.keywords.add('Kept', kw_type='location')
    unrelated = db.keywords.add('Somewhere else', kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], leaf)
    keyword_tagging.tag_photo(db, photos[1], kept)
    keyword_tagging.tag_photo(db, photos[2], unrelated)
    db.commit()
    db.conn.execute(
        'INSERT INTO keyword_import_aliases VALUES (?, ?, ?)',
        (path_key(['Stray', 'Leaf']), json.dumps(['Stray', 'Leaf']), unrelated))
    db.conn.commit()

    with pytest.raises(ValueError, match='already resolves to a different keyword'):
        preview_keyword_merge(db, [stray, kept], kept)
    assert db.conn.execute(
        'SELECT keyword_id FROM keyword_import_aliases WHERE path_key = ?',
        (path_key(['Stray', 'Leaf']),)).fetchone()['keyword_id'] == unrelated


def _collapsing_into_a_linked_child(db, photos, unrelated_place):
    """Unlinked root; a source child collapses onto a LINKED destination child."""
    stray = db.keywords.add('Trip A', kw_type='location')
    kept = db.keywords.add('Trip B', kw_type='location')
    source_child = db.keywords.add('Lake', parent_id=stray, kw_type='location')
    kept_child = db.keywords.add('Lake', parent_id=kept, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'lake-x', latitude = 10.0, "
                    "longitude = 20.0 WHERE id = ?", (kept_child,))
    if unrelated_place:
        elsewhere = db.upsert_place_chain({
            'place_id': 'other-place', 'name': 'Elsewhere', 'lat': 50, 'lng': 10,
            'address_components': []})
        db.commit()
        keyword_tagging.tag_photo(db, photos[0], elsewhere)
        db.commit()
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], source_child)
    keyword_tagging.tag_photo(db, photos[1], kept_child)
    db.commit()
    return stray, kept, kept_child


def test_conflict_guard_covers_a_collapse_onto_a_linked_child(catalog):
    """The retained row carrying a place is not the only way a merge puts a
    linked location on a photo. A source child collapsing into a linked
    sibling lands its photos on that child's place while the root stays
    unlinked, and the merge then queues those photos a location resync -- so
    one that also carries an unrelated place would export one of two
    independent locations."""
    db, photos = catalog
    stray, kept, _ = _collapsing_into_a_linked_child(db, photos, unrelated_place=True)
    assert db.conn.execute(
        'SELECT place_id FROM keywords WHERE id = ?', (kept,)).fetchone()[0] is None

    with pytest.raises(ValueError, match='different linked place'):
        preview_keyword_merge(db, [stray, kept], kept)
    assert db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (stray,)).fetchone()


def test_conflict_guard_still_allows_a_clean_collapse_onto_a_linked_child(catalog):
    """The widened trigger must not refuse the same shape when there is no
    second place in play -- that is the ordinary duplicate-branch merge."""
    db, photos = catalog
    stray, kept, kept_child = _collapsing_into_a_linked_child(
        db, photos, unrelated_place=False)

    preview = preview_keyword_merge(db, [stray, kept], kept)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [('Lake', 'merge')]
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])
    assert db.conn.execute(
        'SELECT place_id FROM keywords WHERE id = ?', (kept_child,)).fetchone()[0] == 'lake-x'
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?', (kept_child,))} == {
        photos[0], photos[1]}


def test_conflict_guard_leaves_non_location_merges_alone(catalog):
    """No linked location anywhere in the retained subtree means no scan."""
    db, photos = catalog
    first = db.keywords.add('Genre A', kw_type='general')
    second = db.keywords.add('Genre B', kw_type='general')
    db.keywords.add('Sub', parent_id=first)
    db.keywords.add('Sub', parent_id=second)
    keyword_tagging.tag_photo(db, photos[0], first)
    keyword_tagging.tag_photo(db, photos[1], second)
    db.commit()

    preview = preview_keyword_merge(db, [first, second], second)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [('Sub', 'merge')]


def test_conflict_guard_treats_sibling_branches_as_rival_places(catalog):
    """Two places under one root are not one chain. A membership set keyed on
    "somewhere under the retained root" called them compatible, so a photo
    landing on Balboa Park while already tagged with its sibling Torrey Pines
    got a location resync that would export whichever the picker chose."""
    db, photos = catalog
    stray = db.keywords.add('Trip A', kw_type='location')
    kept = db.keywords.add('County', kw_type='location')
    source_child = db.keywords.add('Balboa Park', parent_id=stray, kw_type='location')
    balboa = db.keywords.add('Balboa Park', parent_id=kept, kw_type='location')
    torrey = db.keywords.add('Torrey Pines', parent_id=kept, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'place-A', latitude = 32.73, "
                    "longitude = -117.14 WHERE id = ?", (balboa,))
    db.conn.execute("UPDATE keywords SET place_id = 'place-B', latitude = 32.92, "
                    "longitude = -117.25 WHERE id = ?", (torrey,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], source_child)
    keyword_tagging.tag_photo(db, photos[0], torrey)
    keyword_tagging.tag_photo(db, photos[1], balboa)
    db.commit()

    with pytest.raises(ValueError, match='different linked place'):
        preview_keyword_merge(db, [stray, kept], kept)


def test_conflict_guard_allows_a_photo_on_one_place_chain(catalog):
    """The counterpart: a photo tagged with a place and its own ancestor is a
    hierarchy, not a conflict, and must still merge."""
    db, photos = catalog
    stray = db.keywords.add('Trip A', kw_type='location')
    kept = db.keywords.add('County', kw_type='location')
    source_child = db.keywords.add('Balboa Park', parent_id=stray, kw_type='location')
    balboa = db.keywords.add('Balboa Park', parent_id=kept, kw_type='location')
    trail = db.keywords.add('Palm Trail', parent_id=balboa, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'place-A' WHERE id = ?", (balboa,))
    db.conn.execute("UPDATE keywords SET place_id = 'place-T' WHERE id = ?", (trail,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], source_child)
    keyword_tagging.tag_photo(db, photos[0], trail)      # trail sits under balboa: one chain
    keyword_tagging.tag_photo(db, photos[1], balboa)
    db.commit()

    preview = preview_keyword_merge(db, [stray, kept], kept)
    assert [(c['name'], c['outcome']) for c in preview['children']] == [
        ('Balboa Park', 'merge')]
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (source_child,)).fetchone()


def test_merge_does_not_alias_a_retired_path_a_survivor_still_lives_at(catalog):
    """Rename the survivor into the slot a source just vacated and the moved
    child's retired path is exactly where its twin now lives.
    ``resolve_import_path`` consults aliases before the live tree, so writing
    one would send every future import of that twin's real hierarchy to the
    wrong taxon."""
    db, photos = catalog
    first = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Aa aa', 'A bird', 'species', 11)").lastrowid
    second = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Bb bb', 'B bird', 'species', 22)").lastrowid
    alpha = db.keywords.add('Alpha')
    beta = db.keywords.add('Beta')
    alpha_bird = db.keywords.add('Bird', parent_id=alpha, is_species=True)
    beta_bird = db.keywords.add('Bird', parent_id=beta, is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (first, alpha_bird))
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (second, beta_bird))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], alpha_bird)
    keyword_tagging.tag_photo(db, photos[1], beta_bird)
    db.commit()

    overrides = {'name': 'Alpha'}
    preview = preview_keyword_merge(db, [alpha, beta], beta, overrides)
    merge_keywords(db, [alpha, beta], beta, preview['preview_token'], overrides)

    rows = [dict(r) for r in db.conn.execute('SELECT * FROM keywords')]
    live = keyword_paths(rows)[beta_bird]
    assert live == ['Alpha', 'Bird']
    # The twin's own hierarchy must not resolve to the disambiguated row.
    assert resolve_import_path(db.keyword_merges, live) != alpha_bird


def test_conflict_guard_ignores_pre_existing_locations_on_a_general_merge(catalog):
    """A merge of general keywords changes no location row and queues no
    resync, so a photo that already carried two unrelated location tags is in
    a state this operation neither created nor disturbs. Refusing it would
    block unrelated work over pre-existing data."""
    db, photos = catalog
    first = db.keywords.add('Genre A', kw_type='general')
    second = db.keywords.add('Genre B', kw_type='general')
    db.commit()
    for index, place in enumerate(('p1', 'p2')):
        keyword = db.upsert_place_chain({
            'place_id': place, 'name': f'Park {index}', 'lat': index + 1,
            'lng': index + 1, 'address_components': []})
        db.commit()
        keyword_tagging.tag_photo(db, photos[0], keyword)
        db.commit()
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], first)
    keyword_tagging.tag_photo(db, photos[1], second)
    db.commit()

    preview = preview_keyword_merge(db, [first, second], second)
    assert preview['resolved']['type'] == 'general'
    merge_keywords(db, [first, second], second, preview['preview_token'])
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (first,)).fetchone()


def test_merge_writes_no_alias_when_two_retired_paths_share_one_key(catalog):
    """``path_key`` folds case, so two retired paths differing only in case
    share one key while landing on different rows. INSERT OR REPLACE would
    let one silently win and send imports of the other hierarchy to the wrong
    taxon, so neither alias is written and resolution falls through to the
    live tree.
    """
    db, photos = catalog
    taxa = [db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) VALUES (?, ?, 'species', ?)",
        (f'Genus sp{i}', f'Bird {i}', 100 + i)).lastrowid for i in range(3)]
    # Raw SQL: add_keyword dedupes case-insensitively, but the table's own
    # UNIQUE(name, parent_id) is BINARY, so these two roots can coexist.
    first = db.conn.execute("INSERT INTO keywords(name) VALUES ('Trip A')").lastrowid
    second = db.conn.execute("INSERT INTO keywords(name) VALUES ('trip a')").lastrowid
    kept = db.keywords.add('Keep')
    db.commit()
    children = [db.conn.execute(
        "INSERT INTO keywords(name, parent_id, is_species, type, taxon_id) "
        "VALUES ('Bird', ?, 1, 'taxonomy', ?)", (parent, taxon)).lastrowid
        for parent, taxon in zip((first, second, kept), taxa, strict=True)]
    db.conn.commit()
    for photo, child in zip(photos, children, strict=True):
        keyword_tagging.tag_photo(db, photo, child)
        db.commit()

    rows = [dict(r) for r in db.conn.execute('SELECT * FROM keywords')]
    retired = keyword_paths(rows)[children[0]]
    assert path_key(retired) == path_key(keyword_paths(rows)[children[1]])

    preview = preview_keyword_merge(db, [first, second, kept], kept)
    assert path_key(retired) in preview['ambiguous_alias_keys']
    merge_keywords(db, [first, second, kept], kept, preview['preview_token'])

    # Both children survive under disambiguated names, and neither claims the
    # shared key -- an import of that hierarchy stays unresolved rather than
    # landing on whichever row happened to be written last.
    assert db.conn.execute(
        'SELECT keyword_id FROM keyword_import_aliases WHERE path_key = ?',
        (path_key(retired),)).fetchone() is None
    for child in children[:2]:
        assert db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (child,)).fetchone()


def test_conflict_guard_stops_a_place_chain_at_a_non_location_ancestor(catalog):
    """``get_photo_location_paths`` walks up from the tagged leaf and stops at
    the first non-location ancestor, so a location sitting above a general
    keyword is a SEPARATE exported location. A chain walk that crossed that
    gap called two independently exported places one hierarchy and let the
    merge queue a resync that picks between them."""
    db, photos = catalog
    country = db.keywords.add('Country', kw_type='location')
    collection = db.keywords.add('Collection', parent_id=country, kw_type='general')
    park = db.keywords.add('Park', parent_id=collection, kw_type='location')
    stray = db.keywords.add('Stray', parent_id=park, kw_type='location')
    kept = db.keywords.add('Keep', parent_id=park, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'place-c' WHERE id = ?", (country,))
    db.conn.execute("UPDATE keywords SET place_id = 'place-p' WHERE id = ?", (park,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], stray)
    keyword_tagging.tag_photo(db, photos[0], country)
    keyword_tagging.tag_photo(db, photos[0], park)
    keyword_tagging.tag_photo(db, photos[1], kept)
    db.commit()
    # The app's own walk cuts off at Collection, so Country is not part of
    # this photo's exported chain even though it is an ancestor in the tree.
    exported = photo_locations.get_photo_location_paths(db, [photos[0]])[photos[0]]
    assert exported[0] == 'Park' and 'Country' not in exported

    with pytest.raises(ValueError, match='different linked place'):
        preview_keyword_merge(db, [stray, kept], kept)


def test_source_alias_yields_to_an_unrelated_live_path(catalog):
    """The live-owner rule applies to directly selected sources too: case
    folding means a source `Trip A` and an unselected `trip a` share one
    alias key, and writing it would send imports of the unrelated keyword's
    own hierarchy to the merge target."""
    db, photos = catalog
    source = db.conn.execute(
        "INSERT INTO keywords(name, type) VALUES ('Trip A', 'general')").lastrowid
    unrelated = db.conn.execute(
        "INSERT INTO keywords(name, type) VALUES ('trip a', 'general')").lastrowid
    kept = db.keywords.add('Keep')
    db.commit()
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], kept)
    keyword_tagging.tag_photo(db, photos[2], unrelated)
    db.commit()

    preview = preview_keyword_merge(db, [source, kept], kept)
    merge_keywords(db, [source, kept], kept, preview['preview_token'])

    assert db.conn.execute(
        'SELECT keyword_id FROM keyword_import_aliases WHERE path_key = ?',
        (path_key(['trip a']),)).fetchone() is None
    assert resolve_import_path(db.keyword_merges, ['trip a']) != kept


def test_case_variant_sources_still_alias_to_their_shared_target(catalog):
    """Counterpart to the ambiguity veto: two case-variant sources fold to one
    key but land on the SAME target, so the alias is not ambiguous and must
    still be written -- otherwise a later scan recreates the retired keyword
    instead of resolving it to the survivor."""
    db, photos = catalog
    first = db.conn.execute(
        "INSERT INTO keywords(name, type) VALUES ('Trip A', 'general')").lastrowid
    second = db.conn.execute(
        "INSERT INTO keywords(name, type) VALUES ('trip a', 'general')").lastrowid
    kept = db.keywords.add('Keep')
    db.commit()
    db.conn.commit()
    for photo, keyword in zip(photos, (first, second, kept), strict=True):
        keyword_tagging.tag_photo(db, photo, keyword)
        db.commit()

    preview = preview_keyword_merge(db, [first, second, kept], kept)
    assert preview['ambiguous_alias_keys'] == []
    merge_keywords(db, [first, second, kept], kept, preview['preview_token'])
    assert db.conn.execute(
        'SELECT keyword_id FROM keyword_import_aliases WHERE path_key = ?',
        (path_key(['Trip A']),)).fetchone()['keyword_id'] == kept


def test_demoting_the_survivor_out_of_location_keeps_its_flat_keyword(catalog):
    """Retyping the retained row out of `location` without renaming it:
    `_queue_survivor_rename` returns early on an unchanged name, so nothing
    queues the term, while the resync lets `remove_vireo_location_keywords`
    strip the marker-owned flat keyword. The sidecar would lose a word the
    database still assigns -- the case `api_update_keyword` handles for a
    plain location->non-location retype."""
    db, photos = catalog
    source = db.keywords.add('Wing Canyon Alt', kw_type='general')
    kept = db.keywords.add('Wing Canyon', kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], kept)      # carries ONLY the survivor
    db.commit()

    overrides = {'type': 'general'}
    preview = preview_keyword_merge(db, [source, kept], kept, overrides)
    assert preview['resolved']['type'] == 'general'
    assert preview['resolved']['name'] == preview['target']['name']
    merge_keywords(db, [source, kept], kept, preview['preview_token'], overrides)

    pending = {(r['change_type'], r['value']) for r in db.conn.execute(
        'SELECT change_type, value FROM pending_changes WHERE photo_id = ?', (photos[1],))}
    assert ('location', 'effective') in pending
    assert ('keyword_add', 'Wing Canyon') in pending


def test_conflict_guard_ignores_photos_that_get_no_location_change(catalog):
    """A merge can contain locations and still leave a given photo's
    locations alone. One tagged only with a moved GENERAL descendant gets a
    hierarchy rewrite and nothing else, so its pre-existing places are not
    this merge's business -- checking every photo under the selected roots
    refused merges over exactly that."""
    db, photos = catalog
    stray = db.keywords.add('Trip A', kw_type='location')
    kept = db.keywords.add('Trip B', kw_type='location')
    notes = db.keywords.add('Notes', parent_id=stray, kw_type='general')
    db.commit()
    for index, place in enumerate(('p1', 'p2')):
        keyword_tagging.tag_photo(db, photos[0], db.upsert_place_chain({
            'place_id': place, 'name': f'Park {index}', 'lat': index + 1,
            'lng': index + 1, 'address_components': []}))
        db.commit()
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], notes)
    keyword_tagging.tag_photo(db, photos[1], kept)
    db.commit()

    preview = preview_keyword_merge(db, [stray, kept], kept)
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])
    assert db.conn.execute(
        'SELECT parent_id FROM keywords WHERE id = ?', (notes,)).fetchone()[0] == kept
    # ...but a photo that DOES receive the location change is still checked.
    assert db.conn.execute(
        "SELECT 1 FROM pending_changes WHERE photo_id = ? AND change_type = 'location'",
        (photos[1],)).fetchone()


def test_moving_a_location_under_a_general_ancestor_is_not_a_location_change(catalog):
    """`get_photo_location_paths` stops at the first non-location ancestor,
    so a location under a general keyword exports only itself. Reparenting
    it rewrites its textual path without changing one byte of what the
    sidecar records -- it needs the hierarchy rewrite but no resync, and no
    rival-place check."""
    db, photos = catalog
    stray = db.keywords.add('Trip A', kw_type='general')
    kept = db.keywords.add('Trip B', kw_type='general')
    notes = db.keywords.add('Notes', parent_id=stray, kw_type='general')
    park = db.keywords.add('Park', parent_id=notes, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'place-p' WHERE id = ?", (park,))
    elsewhere = db.upsert_place_chain({
        'place_id': 'other', 'name': 'Elsewhere', 'lat': 9, 'lng': 9,
        'address_components': []})
    db.commit()
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], park)
    keyword_tagging.tag_photo(db, photos[0], elsewhere)     # independent location tag
    keyword_tagging.tag_photo(db, photos[1], kept)
    db.commit()

    preview = preview_keyword_merge(db, [stray, kept], kept)
    assert park not in preview['location_change_ids']
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])

    # The move still gets its hierarchy rewrite...
    merges = [json.loads(r['value']) for r in db.conn.execute(
        "SELECT value FROM pending_changes WHERE photo_id = ? AND change_type = 'keyword_merge'",
        (photos[0],))]
    assert any(m['target_id'] == park for m in merges)
    # ...but no location resync, because nothing it exports moved.
    assert not db.conn.execute(
        "SELECT 1 FROM pending_changes WHERE photo_id = ? AND change_type = 'location'",
        (photos[0],)).fetchone()


def test_moving_a_location_under_a_location_ancestor_still_resyncs(catalog):
    """Counterpart: when the ancestor IS a location, the exported chain does
    change and the resync is required."""
    db, photos = catalog
    stray = db.keywords.add('Region A', kw_type='location')
    kept = db.keywords.add('Region B', kw_type='location')
    park = db.keywords.add('Park', parent_id=stray, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'place-p' WHERE id = ?", (park,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], park)
    keyword_tagging.tag_photo(db, photos[1], kept)
    db.commit()

    preview = preview_keyword_merge(db, [stray, kept], kept)
    assert park in preview['location_change_ids']
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])
    assert db.conn.execute(
        "SELECT 1 FROM pending_changes WHERE photo_id = ? AND change_type = 'location'",
        (photos[0],)).fetchone()


def test_collapsing_into_a_later_source_follows_the_landing_chain(catalog):
    """A source may sit under the target -- the overlap guard only refuses a
    source that CONTAINS another selected row. So a child of an earlier
    source can collapse into a later source, which is itself removed when
    its turn comes. Recording that doomed row as the destination wrote an
    alias against a deleted keyword (FOREIGN KEY constraint failed, a 500
    out of /api/keywords/merge) and queued a rewrite with a null path."""
    db, photos = catalog
    kept = db.keywords.add('Target')
    first = db.keywords.add('S1')
    under_target = db.keywords.add('S2', parent_id=kept)
    colliding = db.keywords.add('S2', parent_id=first)
    db.commit()
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], colliding)
    keyword_tagging.tag_photo(db, photos[1], under_target)
    keyword_tagging.tag_photo(db, photos[2], kept)
    db.commit()

    preview = preview_keyword_merge(db, [first, under_target, kept], kept)
    entry = next(c for c in preview['children'] if c['id'] == colliding)
    assert entry['outcome'] == 'merge'
    assert entry['into_id'] == kept        # resolved past the doomed source
    assert entry['to_path'] == ['Target']
    merge_keywords(db, [first, under_target, kept], kept, preview['preview_token'])

    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?', (kept,))} == {
        photos[0], photos[1], photos[2]}
    assert not db.conn.execute(
        'SELECT 1 FROM keyword_import_aliases a LEFT JOIN keywords k '
        'ON k.id = a.keyword_id WHERE k.id IS NULL').fetchone()
    for row in db.conn.execute(
            "SELECT value FROM pending_changes WHERE change_type = 'keyword_merge'"):
        assert json.loads(row['value'])['target_path'] is not None

def test_manual_merge_asks_which_link_to_keep_instead_of_refusing(catalog):
    """Two rows carrying different real-world identities have no honest
    default, so the preview names the field and withholds its token rather
    than silently retagging photos onto one of them."""
    db, photos = catalog
    first, second, _ = place_pair(db)
    other = db.upsert_place_chain({
        'place_id': 'other-place', 'name': 'Other lake', 'lat': 34, 'lng': -116,
        'address_components': []})
    db.commit()
    keyword_tagging.tag_photo(db, photos[0], other)
    keyword_tagging.tag_photo(db, photos[1], second)
    db.commit()

    preview = preview_keyword_merge(db, [other, second], second)
    assert preview['requires_choice'] == ['place']
    assert 'preview_token' not in preview
    assert {o['place_id'] for o in preview['options']['place']} == {'other-place', 'test-place'}
    with pytest.raises(ValueError, match='Choose which'):
        merge_keywords(db, [other, second], second, 'no-token')

    chosen = {'place_id': 'other-place'}
    preview = preview_keyword_merge(db, [other, second], second, chosen)
    assert preview['resolved']['place_id'] == 'other-place'
    # Coordinates follow the chosen place rather than the retained row's.
    assert (preview['latitude'], preview['longitude']) == (34, -116)
    merge_keywords(db, [other, second], second, preview['preview_token'], chosen)
    row = db.conn.execute(
        'SELECT place_id, latitude, longitude FROM keywords WHERE id = ?', (second,)).fetchone()
    assert (row['place_id'], row['latitude'], row['longitude']) == ('other-place', 34, -116)
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (other,)).fetchone()


def test_manual_merge_asks_which_species_link_to_keep(catalog):
    db, photos = catalog
    source, target = species_pair(db)[:2]
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    db.conn.execute('UPDATE keywords SET source_taxon_id = 999 WHERE id = ?', (source,))
    db.conn.commit()

    preview = preview_keyword_merge(db, [source, target], target)
    assert preview['requires_choice'] == ['species']
    # The chooser has to say which species, not which row number -- and an
    # iNat id the local taxonomy lacks must not borrow the other option's name.
    assert {(o['source_taxon_id'], o['taxon_name'], o['taxon_common_name'])
            for o in preview['options']['species']} == {
        (None, 'Testus bird', 'Test bird'), (999, None, None)}
    pick = {'species': {'taxon_id': preview['options']['species'][0]['taxon_id'],
                        'source_taxon_id': 999}}
    preview = preview_keyword_merge(db, [source, target], target, pick)
    merge_keywords(db, [source, target], target, preview['preview_token'], pick)
    assert db.conn.execute(
        'SELECT source_taxon_id FROM keywords WHERE id = ?', (target,)).fetchone()[0] == 999


def test_manual_merge_mixes_spelling_and_place_across_rows(catalog):
    """The retained row supplies the record that survives, not every value on
    it: keeping one row's spelling alongside another's place link is the
    whole point of the chooser."""
    db, photos = catalog
    plain = db.keywords.add('Borrego Palm Cyn.', kw_type='location')
    db.commit()
    linked = db.upsert_place_chain({
        'place_id': 'trailhead', 'name': 'Borrego Palm Canyon Trailhead',
        'lat': 33.27, 'lng': -116.42, 'address_components': []})
    db.commit()
    keyword_tagging.tag_photo(db, photos[0], plain)
    keyword_tagging.tag_photo(db, photos[1], linked)
    db.commit()

    overrides = {'name': 'Borrego Palm Cyn.', 'parent_id': None}
    preview = preview_keyword_merge(db, [plain, linked], linked, overrides)
    assert preview['resolved']['name'] == 'Borrego Palm Cyn.'
    assert preview['resolved']['place_id'] == 'trailhead'
    assert not preview['requires_choice']
    merge_keywords(db, [plain, linked], linked, preview['preview_token'], overrides)

    row = db.conn.execute(
        'SELECT name, place_id, latitude FROM keywords WHERE id = ?', (linked,)).fetchone()
    assert (row['name'], row['place_id'], row['latitude']) == (
        'Borrego Palm Cyn.', 'trailhead', 33.27)
    # The renamed survivor's photos must export the chosen spelling, and the
    # spelling the merge retired must come back out of the sidecars.
    pending = {(r['photo_id'], r['change_type'], r['value']) for r in db.conn.execute(
        'SELECT photo_id, change_type, value FROM pending_changes')}
    assert (photos[1], 'keyword_add', 'Borrego Palm Cyn.') in pending
    assert (photos[0], 'keyword_add', 'Borrego Palm Cyn.') in pending
    assert all(value != 'Borrego Palm Canyon Trailhead'
               for _, change_type, value in pending if change_type == 'keyword_add')


def test_manual_merge_rename_carries_pending_edits_and_curation(catalog):
    """A chooser rename is a rename: strings that mirror the keyword's name
    have to move with it or an unsynced add writes the retired spelling."""
    db, photos = catalog
    source = db.keywords.add('Wing St. Canyon', kw_type='location')
    target = db.keywords.add('Wing Street Canyon', kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    db.pending_changes.queue(photos[1], 'keyword_add', 'Wing Street Canyon')
    db.commit()

    overrides = {'name': 'Wing Canyon'}
    preview = preview_keyword_merge(db, [source, target], target, overrides)
    merge_keywords(db, [source, target], target, preview['preview_token'], overrides)

    values = {r['value'] for r in db.conn.execute(
        "SELECT value FROM pending_changes WHERE change_type = 'keyword_add'")}
    assert values == {'Wing Canyon'}
    assert db.conn.execute(
        'SELECT name FROM keywords WHERE id = ?', (target,)).fetchone()[0] == 'Wing Canyon'


@pytest.mark.parametrize('overrides,message', [
    ({'name': '   '}, 'Enter a name'),
    ({'name': 'A|B'}, 'may not contain'),
    ({'parent_id': 424242}, 'offered parent'),
    ({'type': 'genre'}, 'types'),
    ({'place_id': 'not-selected'}, 'linked places'),
    ({'coordinates': {'latitude': 91, 'longitude': 0}}, 'between'),
    ({'coordinates': {'latitude': 'north', 'longitude': 0}}, 'numeric'),
    ({'coordinates': 33.2}, 'both a latitude'),
    ({'nonsense': 1}, 'Unrecognized'),
])
def test_manual_merge_rejects_unusable_overrides(catalog, overrides, message):
    db, photos = catalog
    source = db.keywords.add('Wing St. Canyon', kw_type='location')
    target = db.keywords.add('Wing Street Canyon', kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    with pytest.raises(ValueError, match=message):
        preview_keyword_merge(db, [source, target], target, overrides)


def test_manual_merge_coordinates_are_editable_and_clearable(catalog):
    db, photos = catalog
    source = db.keywords.add('Wing St. Canyon', kw_type='location')
    target = db.keywords.add('Wing Street Canyon', kw_type='location')
    db.update_keyword(target, latitude=32.7447, longitude=-117.2186)
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()

    overrides = {'coordinates': {'latitude': 33.0, 'longitude': -116.0}}
    preview = preview_keyword_merge(db, [source, target], target, overrides)
    assert (preview['latitude'], preview['longitude']) == (33.0, -116.0)
    merge_keywords(db, [source, target], target, preview['preview_token'], overrides)
    row = db.conn.execute(
        'SELECT latitude, longitude FROM keywords WHERE id = ?', (target,)).fetchone()
    assert (row['latitude'], row['longitude']) == (33.0, -116.0)


def test_manual_merge_preview_token_covers_the_chooser(catalog):
    """A token minted for one set of picks must not authorize another."""
    db, photos = catalog
    source = db.keywords.add('Wing St. Canyon', kw_type='location')
    target = db.keywords.add('Wing Street Canyon', kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    preview = preview_keyword_merge(db, [source, target], target)
    with pytest.raises(ValueError, match='changed'):
        merge_keywords(db, [source, target], target, preview['preview_token'],
                       {'name': 'Something else'})
    assert db.conn.execute('SELECT 1 FROM keywords WHERE id = ?', (source,)).fetchone()

def test_manual_merge_api_validation_and_revalidation(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    photos = [r['id'] for r in db.conn.execute('SELECT id FROM photos ORDER BY id LIMIT 2')]
    ids = [db.keywords.add(name, kw_type='general') for name in ('Merge first', 'Merge second')]
    for photo, kid in zip(photos, ids, strict=True):
        keyword_tagging.tag_photo(db, photo, kid)
        db.commit()
    for invalid in (None, [], {}, {'keyword_ids': [True, ids[1]], 'target_id': ids[1]},
                    {'keyword_ids': ids, 'target_id': True},
                    {'keyword_ids': [ids[0], ids[0]], 'target_id': ids[0]},
                    {'keyword_ids': ids, 'target_id': 999999},
                    {'keyword_ids': [ids[0], 999999], 'target_id': ids[0]}):
        assert client.post('/api/keywords/merge-preview', json=invalid).status_code == 400
    body = {'keyword_ids': ids, 'target_id': ids[1]}
    assert client.post('/api/keywords/merge', json=body).status_code == 400
    preview = client.post('/api/keywords/merge-preview', json=body)
    assert preview.status_code == 200
    body['preview_token'] = preview.get_json()['preview_token']
    assert client.post('/api/keywords/merge', json=body).status_code == 200
    assert client.post('/api/keywords/merge', json=body).status_code == 400


def test_manual_merge_count_includes_retained_children_and_hidden_photos(catalog):
    db, photos = catalog
    source = db.keywords.add('Alias', kw_type='general')
    target = db.keywords.add('Keep', kw_type='general')
    child = db.keywords.add('Child', parent_id=target)
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], child)
    db.commit()
    ws = db._ws_id()
    other = db.catalog_key
    db.commit()
    db.verify_catalog_key(other)
    folder = workspace_folders.add_folder(db, '/other-merge-photos', name='Other photos')
    workspace_folders.add_workspace_folder(db, other, folder)
    photo = photo_ingest.add_photo(db, folder_id=folder, filename='elsewhere.jpg', extension='.jpg', file_size=1, file_mtime=1)
    keyword_tagging.tag_photo(db, photo, source)
    db.commit()
    db.verify_catalog_key(ws)
    preview = preview_keyword_merge(db, [source, target], target)
    assert preview['combined_count'] == 3
    merge_keywords(db, [source, target], target, preview['preview_token'])
    assert db.conn.execute('SELECT parent_id FROM keywords WHERE id = ?', (child,)).fetchone()[0] == target
    assert db.conn.execute('SELECT keyword_id FROM photo_keywords WHERE photo_id = ?', (photo,)).fetchone()[0] == target
    assert db.conn.execute("SELECT 1 FROM pending_changes WHERE photo_id = ? AND workspace_id = ? AND change_type = 'keyword_add'", (photo, other)).fetchone()


def test_manual_merge_sidecar_sync_keeps_unrelated_tags(catalog, tmp_path):
    from PIL import Image
    from sync import sync_to_xmp
    from xmp import read_keywords, write_sidecar

    db, photos = catalog
    directory = tmp_path / 'photos'
    directory.mkdir()
    Image.new('RGB', (2, 2)).save(directory / '0.jpg')
    sidecar = directory / '0.xmp'
    write_sidecar(str(sidecar), {'Wing St. Canyon', 'Unrelated'}, set())
    source = db.keywords.add('Wing St. Canyon', kw_type='location')
    target = db.keywords.add('Wing Street Canyon', kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    changes = [r['id'] for r in db.pending_changes.list_all() if r['photo_id'] == photos[0]]
    result = sync_to_xmp(db, change_ids=changes)
    assert result['failed'] == 0
    assert result['synced'] == 1
    assert read_keywords(str(sidecar)) == {'Wing Street Canyon', 'Unrelated'}


@pytest.mark.parametrize('keyword_type', ['general', 'taxonomy', 'location', 'individual', 'genre'])
def test_manual_merge_same_name_hierarchy_survives_sync_and_rescan(catalog, tmp_path, keyword_type):
    from PIL import Image
    from scanner.keywords import _import_keywords_for_photo
    from sync import sync_from_xmp, sync_to_xmp
    from xmp import write_sidecar

    db, photos = catalog
    old_parent = db.keywords.add('Wrong parent')
    new_parent = db.keywords.add('Retained parent')
    source = db.keywords.add('Shared leaf', parent_id=old_parent, kw_type=keyword_type)
    target = db.keywords.add('Shared leaf', parent_id=new_parent, kw_type=keyword_type)
    unrelated = db.keywords.add('Unrelated')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[0], unrelated)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    directory = tmp_path / 'photos'
    directory.mkdir()
    Image.new('RGB', (2, 2)).save(directory / '0.jpg')
    sidecar = str(directory / '0.xmp')
    write_sidecar(sidecar, {'Shared leaf', 'Unrelated'}, {'Wrong parent|Shared leaf'})
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    for after_sync in (False, True):
        if after_sync:
            changes = [r['id'] for r in db.pending_changes.list_all() if r['photo_id'] == photos[0]]
            assert sync_to_xmp(db, change_ids=changes)['failed'] == 0
        _import_keywords_for_photo(db, photos[0], sidecar)
        sync_from_xmp(db, [photos[0]])
        assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {target, unrelated}
        assert not db.conn.execute('SELECT 1 FROM keywords WHERE name = ? AND parent_id = ?',
                                   ('Shared leaf', old_parent)).fetchone()


def test_manual_merge_import_aliases_keep_types_and_manual_additions_distinct(catalog):
    db, photos = catalog
    source = db.keywords.add('Imported label')
    target = db.keywords.add('Retained label')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    assert db.keywords.add('Imported label', _resolve_alias=True) == target
    assert db.keywords.add('Imported label') != target
    typed = db.keywords.add('Imported label', kw_type='location', _resolve_alias=True)
    db.commit()
    assert typed != target
    assert db.conn.execute('SELECT type FROM keywords WHERE id = ?', (typed,)).fetchone()[0] == 'location'
    path = db.conn.execute('PRAGMA database_list').fetchone()['file']
    with Database(path) as reopened:
        assert reopened.keywords.add('Imported label', _resolve_alias=True) == target


def test_catalog_import_resolves_multiple_non_location_merge_aliases(catalog, monkeypatch):
    from importer import execute_import

    db, photos = catalog
    expected = set()
    for name in ('First label', 'Second label'):
        old_parent = db.keywords.add('Old ' + name)
        new_parent = db.keywords.add('New ' + name)
        source = db.keywords.add(name, parent_id=old_parent)
        target = db.keywords.add(name, parent_id=new_parent)
        keyword_tagging.tag_photo(db, photos[0], source)
        keyword_tagging.tag_photo(db, photos[1], target)
        db.commit()
        preview = preview_keyword_merge(db, [source, target], target)
        merge_keywords(db, [source, target], target, preview['preview_token'])
        expected.add(target)
    # Non-location aliases must not participate in the one-linked-place rule.
    place = db.upsert_place_chain({'place_id': 'real-place', 'name': 'A place', 'lat': 33, 'lng': -117,
                                   'address_components': []})
    db.commit()
    keyword_tagging.tag_photo(db, photos[0], place)
    db.commit()
    expected.add(place)
    row = db.conn.execute('SELECT f.path, p.filename FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?',
                          (photos[0],)).fetchone()
    monkeypatch.setattr('importer.read_catalog', lambda *args, **kwargs: {
        row['path'] + '/' + row['filename']: {
            'flat_keywords': {'First label', 'Second label'},
            'hierarchical_keywords': {'Old First label|First label', 'Old Second label|Second label'},
        },
    })
    execute_import(['dummy.lrcat'], db, write_xmp=False)
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == expected


def test_catalog_import_matches_windows_paths_across_separator_and_case(catalog, monkeypatch):
    """A Windows catalog path must find the photo the scanner stored.

    `read_catalog` returns Lightroom's own spelling — forward slashes, and
    whatever case the catalog recorded — while the scanner stores what
    `os.walk` produced. When those disagree the import silently skips the
    photo. Both normalizers are identities on POSIX, so `ntpath`'s are patched
    in to make the mismatch reachable from this runner at all.
    """
    import ntpath

    import importer
    from importer import execute_import

    db, _ = catalog
    folder = workspace_folders.add_folder(db, 'D:\\Pictures\\Trip', name='Trip')
    workspace_folders.add_workspace_folder(db, db._ws_id(), folder)
    photo = photo_ingest.add_photo(db, folder_id=folder, filename='DSC_1.jpg', extension='.jpg',
                         file_size=10, file_mtime=1, timestamp='2024-06-15T10:00:00')
    monkeypatch.setattr('importer.read_catalog', lambda *args, **kwargs: {
        'd:/Pictures/Trip/DSC_1.jpg': {
            'flat_keywords': {'Osprey'},
            'hierarchical_keywords': set(),
        },
    })
    # ``importer.os.path`` is the process-wide ``posixpath``; ending the patch
    # with the call keeps coverage's per-test flush and pytest's reporting on
    # real POSIX paths.
    with monkeypatch.context() as patch:
        patch.setattr(importer.os.path, 'normpath', ntpath.normpath)
        patch.setattr(importer.os.path, 'normcase', ntpath.normcase)
        result = execute_import(['dummy.lrcat'], db, write_xmp=False)
    assert result['skipped'] == 0
    assert [k['name'] for k in db.photo_keywords.get_for_photo(photo)] == ['Osprey']


def test_manual_merge_preserves_source_removal_on_target_only_photo(catalog, tmp_path):
    from PIL import Image
    from sync import sync_from_xmp, sync_to_xmp
    from xmp import read_keywords, write_sidecar

    db, photos = catalog
    source = db.keywords.add('Old spelling')
    target = db.keywords.add('Retained spelling')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    keyword_tagging.untag_photo(db, photos[1], source)
    db.commit()
    ws = db._ws_id()
    other = db.catalog_key
    db.commit()
    folder = db.conn.execute('SELECT folder_id FROM photos WHERE id = ?', (photos[1],)).fetchone()[0]
    workspace_folders.add_workspace_folder(db, other, folder)
    for workspace in (ws, other):
        db.pending_changes.queue(photos[1], 'keyword_remove', 'Old spelling', workspace_id=workspace)
        db.commit()
    before = [dict(r) for r in db.conn.execute('SELECT * FROM pending_changes ORDER BY id')]
    directory = tmp_path / 'photos'
    directory.mkdir()
    Image.new('RGB', (2, 2)).save(directory / '1.jpg')
    sidecar = str(directory / '1.xmp')
    write_sidecar(sidecar, {'Old spelling', 'Retained spelling'}, set())
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    assert [dict(r) for r in db.conn.execute('SELECT * FROM pending_changes WHERE photo_id = ? ORDER BY id',
                                           (photos[1],))] == before
    result = sync_to_xmp(db, change_ids=[r['id'] for r in before if r['workspace_id'] == ws])
    assert result['failed'] == 0
    assert read_keywords(sidecar) == {'Retained spelling'}
    sync_from_xmp(db, [photos[1]])
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[1])} == {target}


@pytest.mark.parametrize('remove_before_sync', [False, True])
def test_manual_merge_rewrites_exact_hierarchy_and_allows_later_removal(catalog, tmp_path, remove_before_sync):
    from PIL import Image
    from scanner.keywords import _import_keywords_for_photo
    from sync import sync_from_xmp, sync_to_xmp
    from xmp import read_hierarchical_keywords, read_keywords, write_sidecar

    db, photos = catalog
    old_parent = db.keywords.add('Old parent')
    new_parent = db.keywords.add('New parent')
    source = db.keywords.add('Old leaf', parent_id=old_parent)
    target = db.keywords.add('New leaf', parent_id=new_parent)
    other_parent = db.keywords.add('Things')
    homonym_parent = db.keywords.add('Old leaf', parent_id=other_parent)
    unrelated = db.keywords.add('Detail', parent_id=homonym_parent)
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[0], unrelated)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    directory = tmp_path / 'photos'
    directory.mkdir()
    Image.new('RGB', (2, 2)).save(directory / '0.jpg')
    sidecar = str(directory / '0.xmp')
    write_sidecar(sidecar, {'Old leaf', 'Detail'}, {'Old parent|Old leaf', 'Things|Old leaf|Detail'})
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    def sync_photo():
        changes = [r['id'] for r in db.pending_changes.list_all() if r['photo_id'] == photos[0]]
        assert sync_to_xmp(db, change_ids=changes)['failed'] == 0
    if not remove_before_sync:
        sync_photo()
        assert read_keywords(sidecar) == {'New leaf', 'Detail'}
        assert set(read_hierarchical_keywords(sidecar)) == {'New parent|New leaf', 'Things|Old leaf|Detail'}
        _import_keywords_for_photo(db, photos[0], sidecar)
        sync_from_xmp(db, [photos[0]])
        assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {target, unrelated}
    keyword_tagging.untag_photo(db, photos[0], target)
    db.commit()
    db.pending_changes.cancel(photos[0], 'keyword_add', 'New leaf')
    db.commit()
    db.pending_changes.queue(photos[0], 'keyword_remove', 'New leaf')
    db.commit()
    sync_photo()
    assert read_keywords(sidecar) == {'Detail'}
    assert set(read_hierarchical_keywords(sidecar)) == {'Things|Old leaf|Detail'}
    _import_keywords_for_photo(db, photos[0], sidecar)
    sync_from_xmp(db, [photos[0]])
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[0])} == {unrelated}


@pytest.mark.parametrize('cancel_add', [False, True])
@pytest.mark.parametrize('same_name', [False, True])
@pytest.mark.parametrize('target_present', [False, True])
def test_merge_flat_cleanup_survives_api_cancellation_and_partial_sync(app_and_db, tmp_path, cancel_add, same_name, target_present):
    from PIL import Image
    from scanner.keywords import _import_keywords_for_photo
    from sync import sync_from_xmp, sync_to_xmp
    from xmp import read_hierarchical_keywords, read_keywords, write_sidecar

    app, db = app_and_db
    client = app.test_client()
    directory = tmp_path / 'merge-photo'
    directory.mkdir()
    Image.new('RGB', (2, 2)).save(directory / 'photo.jpg')
    folder = workspace_folders.add_folder(db, str(directory), name='Merge photo')
    workspace_folders.add_workspace_folder(db, db._ws_id(), folder)
    photo = photo_ingest.add_photo(db, folder_id=folder, filename='photo.jpg', extension='.jpg', file_size=1, file_mtime=1)
    old_parent = db.keywords.add('Old parent')
    new_parent = db.keywords.add('New parent')
    source = db.keywords.add('Old leaf', parent_id=old_parent)
    db.commit()
    target_name = 'Old leaf' if same_name else 'New leaf'
    target = db.keywords.add(target_name, parent_id=new_parent)
    keyword_tagging.tag_photo(db, photo, source)
    keyword_tagging.tag_photo(db, 1, target)
    db.commit()
    sidecar = str(directory / 'photo.xmp')
    write_sidecar(sidecar, {'Old leaf'}, {'Old parent|Old leaf'})
    if target_present:
        keyword_tagging.tag_photo(db, photo, target)
        db.commit()
        write_sidecar(sidecar, {target_name}, {'New parent|' + target_name})
    body = {'keyword_ids': [source, target], 'target_id': target}
    response = client.post('/api/keywords/merge-preview', json=body)
    assert response.status_code == 200
    body['preview_token'] = response.get_json()['preview_token']
    assert client.post('/api/keywords/merge', json=body).status_code == 200
    if cancel_add:
        assert client.delete(f'/api/photos/{photo}/keywords/{target}').status_code == 200
        # A background scan or an explicit sidecar read can happen before
        # pending edits are written; aliases must respect that removal too.
        _import_keywords_for_photo(db, photo, sidecar)
        sync_from_xmp(db, [photo])
        assert not db.photo_keywords.get_for_photo(photo)
    pending = [dict(r) for r in db.pending_changes.list_all() if r['photo_id'] == photo]
    preview = client.get('/api/sync/preview').get_json()
    preview_photo = next(p for p in preview['photos'] if p['photo_id'] == photo)
    merge_change = next(c for c in preview_photo['changes'] if c['type'] == 'keyword_merge')
    assert merge_change['presentation']['before'] == 'Old parent → Old leaf'
    assert merge_change['presentation']['after'] == ('Removed' if cancel_add else 'New parent → ' + target_name)
    if cancel_add:
        assert not any(r['change_type'] == 'keyword_add' for r in pending)
        assert not any(r['change_type'] == 'keyword_remove' for r in pending)
        assert any(r['change_type'] == 'keyword_merge' for r in pending)
    cleanup = [r['id'] for r in pending if r['change_type'] == 'keyword_remove_flat'] or [r['id'] for r in pending]
    assert sync_to_xmp(db, change_ids=cleanup)['failed'] == 0
    assert read_keywords(sidecar) == (set() if cancel_add else {target_name})
    assert set(read_hierarchical_keywords(sidecar)) == (set() if cancel_add else {'New parent|' + target_name})
    _import_keywords_for_photo(db, photo, sidecar)
    sync_from_xmp(db, [photo])
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photo)} == (set() if cancel_add else {target})


def test_cancel_unrelated_homonym_add_preserves_existing_hierarchy(app_and_db, tmp_path):
    from sync import sync_from_xmp, sync_to_xmp
    from xmp import read_hierarchical_keywords, read_keywords, write_sidecar

    app, db = app_and_db
    client = app.test_client()
    directory = tmp_path / 'homonym-photo'
    directory.mkdir()
    folder = workspace_folders.add_folder(db, str(directory), name='Homonym photo')
    workspace_folders.add_workspace_folder(db, db._ws_id(), folder)
    photo = photo_ingest.add_photo(db, folder_id=folder, filename='photo.jpg', extension='.jpg', file_size=1, file_mtime=1)
    people = db.keywords.add('People', kw_type='individual')
    individual = db.keywords.add('Robin', parent_id=people, kw_type='individual')
    source = db.keywords.add('Old Robin', kw_type='taxonomy')
    target = db.keywords.add('Robin', kw_type='taxonomy')
    keyword_tagging.tag_photo(db, 1, source)
    keyword_tagging.tag_photo(db, 1, target)
    db.commit()
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    keyword_tagging.tag_photo(db, photo, individual)
    db.commit()
    sidecar = str(directory / 'photo.xmp')
    write_sidecar(sidecar, {'Robin'}, {'People|Robin'})
    assert client.post(f'/api/photos/{photo}/keywords', json={'keyword_id': target}).status_code == 200
    assert client.delete(f'/api/photos/{photo}/keywords/{target}').status_code == 200
    assert not [r for r in db.pending_changes.list_all() if r['photo_id'] == photo]
    sync_to_xmp(db)
    assert read_keywords(sidecar) == {'Robin'}
    assert set(read_hierarchical_keywords(sidecar)) == {'People|Robin'}
    sync_from_xmp(db, [photo])
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photo)} == {individual}


def test_chained_merges_sync_together_when_only_latest_add_is_selected(catalog, tmp_path):
    from sync import sync_to_xmp
    from xmp import read_hierarchical_keywords, read_keywords, write_sidecar

    db, photos = catalog
    directory = tmp_path / 'photos'
    directory.mkdir()
    ids = []
    for name in ('First', 'Second', 'Third'):
        parent = db.keywords.add(name + ' parent')
        keyword = db.keywords.add(name, parent_id=parent)
        keyword_tagging.tag_photo(db, photos[0], keyword)
        db.commit()
        ids.append(keyword)
    sidecar = str(directory / '0.xmp')
    write_sidecar(sidecar, {'First'}, {'First parent|First'})
    for source, target in zip(ids, ids[1:], strict=False):
        preview = preview_keyword_merge(db, [source, target], target)
        merge_keywords(db, [source, target], target, preview['preview_token'])
    additions = [r['id'] for r in db.pending_changes.list_all() if r['change_type'] == 'keyword_add']
    assert sync_to_xmp(db, change_ids=additions)['failed'] == 0
    assert read_keywords(sidecar) == {'Third'}
    assert set(read_hierarchical_keywords(sidecar)) == {'Third parent|Third'}
    assert not db.pending_changes.list_all()


@pytest.mark.parametrize('reader', ['scan', 'sync', 'catalog'])
def test_flat_only_import_resolves_unambiguous_merged_nested_leaf(catalog, tmp_path, monkeypatch, reader):
    from importer import execute_import
    from scanner.keywords import _import_keywords_for_photo
    from sync import sync_from_xmp
    from xmp import write_sidecar

    db, photos = catalog
    parent = db.keywords.add('Old parent')
    source = db.keywords.add('Old leaf', parent_id=parent)
    target = db.keywords.add('Retained leaf')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    directory = tmp_path / 'photos'
    directory.mkdir()
    sidecar = str(directory / '2.xmp')
    write_sidecar(sidecar, {'Old leaf'}, set())
    if reader == 'scan':
        _import_keywords_for_photo(db, photos[2], sidecar)
    elif reader == 'sync':
        sync_from_xmp(db, [photos[2]])
    else:
        monkeypatch.setattr('importer.read_catalog', lambda *args, **kwargs: {
            str(directory / '2.jpg'): {
                'flat_keywords': {'Old leaf'}, 'hierarchical_keywords': set(),
            },
        })
        execute_import(['dummy.lrcat'], db, write_xmp=False)
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photos[2])} == {target}
    assert not db.conn.execute('SELECT 1 FROM keywords WHERE name = ?', ('Old leaf',)).fetchone()


def test_flat_merge_alias_does_not_override_ambiguous_live_identity(catalog):
    from keyword_identity import resolve_import_path

    db, photos = catalog
    parent = db.keywords.add('Old parent')
    source = db.keywords.add('Robin', parent_id=parent, kw_type='taxonomy')
    target = db.keywords.add('Bird', kw_type='taxonomy')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    preview = preview_keyword_merge(db, [source, target], target)
    merge_keywords(db, [source, target], target, preview['preview_token'])
    assert resolve_import_path(db.keyword_merges, ['Robin']) == target
    people = db.keywords.add('People', kw_type='individual')
    db.keywords.add('Robin', parent_id=people, kw_type='individual')
    db.commit()
    assert resolve_import_path(db.keyword_merges, ['Robin']) is None
    assert resolve_import_path(db.keyword_merges, ['Robin'], kw_type='taxonomy') == target
    assert resolve_import_path(db.keyword_merges, ['Old parent', 'Robin']) == target


def test_manual_merge_rejects_case_insensitive_sibling_collision(catalog):
    """Every keyword lookup uses ``keyword_match_key`` and ``add_keyword``
    dedupes case-insensitively, but SQLite's own UNIQUE(name, parent_id) is
    BINARY so ``foo`` and ``Foo`` can already coexist under one parent from a
    legacy path. An override renaming the survivor to a name whose match key
    a sibling already owns has to be rejected at preview time -- the write
    path would otherwise leave two semantic peers no import could tell apart.
    """
    db, photos = catalog
    parent = db.keywords.add('Parent')
    source = db.keywords.add('foo', parent_id=parent)
    target = db.keywords.add('bar', parent_id=parent)
    db.commit()
    # Bypass ``add_keyword``'s ``COLLATE NOCASE`` dedupe to plant a same-key
    # sibling; the underlying table constraint permits it.
    squatter = db.conn.execute(
        'INSERT INTO keywords(name, parent_id) VALUES (?, ?)', ('Foo', parent),
    ).lastrowid
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    keyword_tagging.tag_photo(db, photos[2], squatter)
    db.commit()

    for override in ('foo', 'FOO'):
        with pytest.raises(ValueError, match='Another keyword already sits'):
            preview_keyword_merge(db, [source, target], target, {'name': override})
    # Sanity: an override with a genuinely free key still succeeds, so the
    # guard has not swallowed the normal case.
    ok = preview_keyword_merge(db, [source, target], target, {'name': 'baz'})
    assert ok['resolved']['name'] == 'baz'


def test_manual_merge_rejects_non_scalar_choice_payloads(catalog):
    """``overrides`` reaches this code from ``request.get_json``, so a
    malformed payload like ``{"type": {}}`` or ``{"place_id": []}`` can arrive
    with an unhashable value. A membership test against a set would raise
    ``TypeError`` and escape ``ValueError``-only handling as an HTTP 500;
    the caller expected a 400 with a clear message.
    """
    db, photos = catalog
    source = db.keywords.add('Wing St. Canyon', kw_type='location')
    target = db.keywords.add('Wing Street Canyon', kw_type='location')
    keyword_tagging.tag_photo(db, photos[0], source)
    keyword_tagging.tag_photo(db, photos[1], target)
    db.commit()
    for bad_type in ({}, [], 5):
        with pytest.raises(ValueError, match='types'):
            preview_keyword_merge(db, [source, target], target, {'type': bad_type})
    for bad_place in ({}, [], 5):
        with pytest.raises(ValueError, match='linked places'):
            preview_keyword_merge(db, [source, target], target, {'place_id': bad_place})


def test_species_option_preserves_complementary_taxon_links(catalog):
    """A row linked by local ``taxon_id`` and one linked by the matching iNat
    ``source_taxon_id`` name the same species and collapse into one option.
    That option has to carry BOTH raw links -- ``_apply_merge_overrides``
    otherwise writes the missing field back as ``None`` and drops either the
    local link or the source provenance."""
    db, photos = catalog
    anna = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte anna', 'Anna bird', 'species', 5112)").lastrowid
    by_local = db.keywords.add('Hummer A', is_species=True)
    by_inat = db.keywords.add('Hummer B', is_species=True)
    db.commit()
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', taxon_id = ? WHERE id = ?",
                    (anna, by_local))
    db.conn.execute("UPDATE keywords SET type = 'taxonomy', source_taxon_id = 5112 WHERE id = ?",
                    (by_inat,))
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], by_local)
    keyword_tagging.tag_photo(db, photos[1], by_inat)
    db.commit()

    preview = preview_keyword_merge(db, [by_local, by_inat], by_local)
    (option,) = preview['options']['species']
    assert option['taxon_id'] == anna
    assert option['source_taxon_id'] == 5112
    merge_keywords(db, [by_local, by_inat], by_local, preview['preview_token'])
    row = db.conn.execute(
        'SELECT taxon_id, source_taxon_id FROM keywords WHERE id = ?', (by_local,)
    ).fetchone()
    assert row['taxon_id'] == anna
    assert row['source_taxon_id'] == 5112


def test_merge_resyncs_photos_on_a_metadata_folded_child(catalog):
    """When two parent branches have colliding location children and the
    incoming child supplies a ``place_id`` or coordinates the retained child
    lacks, ``_merge_keyword_into`` folds that metadata onto the retained
    child. Photos tagged solely with the retained child now sit at a new
    catalog location; without a ``location`` resync their sidecars still
    hold the old (empty) location metadata."""
    db, photos = catalog
    kept = db.keywords.add('Park A', kw_type='location')
    stray = db.keywords.add('Park B', kw_type='location')
    kept_lake = db.keywords.add('Lake', parent_id=kept, kw_type='location')
    stray_lake = db.keywords.add('Lake', parent_id=stray, kw_type='location')
    db.commit()
    db.conn.execute("UPDATE keywords SET place_id = 'lake-place', "
                    "latitude = 33.06, longitude = -117.11 WHERE id = ?", (stray_lake,))
    db.conn.commit()
    # Photo 0 is tagged solely with the retained (place-less) child.
    keyword_tagging.tag_photo(db, photos[0], kept_lake)
    # Photo 1 is tagged with the collapsing sibling that supplies the place.
    keyword_tagging.tag_photo(db, photos[1], stray_lake)
    db.commit()

    preview = preview_keyword_merge(db, [stray, kept], kept)
    assert kept_lake in preview['metadata_folded_ids']
    merge_keywords(db, [stray, kept], kept, preview['preview_token'])

    # The retained child now carries the collapsing sibling's place.
    row = db.conn.execute(
        'SELECT place_id, latitude, longitude FROM keywords WHERE id = ?',
        (kept_lake,)).fetchone()
    assert row['place_id'] == 'lake-place'

    # Both photos need a ``location`` resync -- the one tagged solely with
    # the retained child too, or its sidecar keeps the pre-fold location.
    resynced = {r['photo_id'] for r in db.conn.execute(
        "SELECT photo_id FROM pending_changes WHERE change_type = 'location'")}
    assert photos[0] in resynced
    assert photos[1] in resynced


def test_manual_merge_case_variant_child_collapses_into_destination_sibling(catalog):
    """SQLite's UNIQUE(name, parent_id) is BINARY, so a source child named
    ``heron`` can reparent under a destination that already holds ``Heron``
    without hitting an IntegrityError. Every keyword lookup uses
    ``keyword_match_key`` though, so leaving both rows in place would create
    two semantic peers no import could tell apart. The planner has to catch
    the folded collision the way the exact-name path does, and the write
    path has to mirror the same outcome."""
    db, photos = catalog
    old = db.keywords.add('Trip A', kw_type='general')
    new = db.keywords.add('Trip B', kw_type='general')
    old_bird = db.keywords.add('heron', parent_id=old, kw_type='general')
    db.commit()
    # Bypass ``add_keyword``'s ``COLLATE NOCASE`` dedupe to plant a
    # case-variant sibling; the underlying table constraint is BINARY so it
    # permits the raw INSERT.
    new_bird = db.conn.execute(
        'INSERT INTO keywords(name, parent_id, type) VALUES (?, ?, ?)',
        ('Heron', new, 'general'),
    ).lastrowid
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], old_bird)
    keyword_tagging.tag_photo(db, photos[1], new_bird)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    outcomes = {c['id']: (c['outcome'], c['new_name']) for c in preview['children']}
    assert outcomes[old_bird] == ('merge', 'heron')

    merge_keywords(db, [old, new], new, preview['preview_token'])
    # Only one Heron survives under the retained parent, carrying both photos.
    survivors = [dict(r) for r in db.conn.execute(
        "SELECT id, name FROM keywords WHERE parent_id = ?", (new,))]
    assert len(survivors) == 1
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?',
        (survivors[0]['id'],))} == {photos[0], photos[1]}


def test_manual_merge_case_variant_child_disambiguates_when_taxa_differ(catalog):
    """When the case-folded collision names two rows that carry different
    taxa, the planner has to preserve them the same way an exact-name
    same-taxon collision does -- suffix the migrating child rather than
    collapsing it and silently retagging its photos as the other species."""
    db, photos = catalog
    anna = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte anna', 'Anna bird', 'species', 5112)").lastrowid
    costa = db.conn.execute(
        "INSERT INTO taxa(name, common_name, rank, inat_id) "
        "VALUES ('Calypte costae', 'Costa bird', 'species', 5113)").lastrowid
    old = db.keywords.add('Trip A')
    new = db.keywords.add('Trip B')
    db.commit()
    # Raw INSERTs to bypass ``add_keyword``'s casing normalization: this
    # test needs the two branches to hold the case-variant spellings the
    # BINARY UNIQUE(name, parent_id) index still permits.
    old_bird = db.conn.execute(
        'INSERT INTO keywords(name, parent_id, type, is_species, taxon_id) '
        'VALUES (?, ?, ?, 1, ?)',
        ('hummingbird', old, 'taxonomy', anna),
    ).lastrowid
    new_bird = db.conn.execute(
        'INSERT INTO keywords(name, parent_id, type, is_species, taxon_id) '
        'VALUES (?, ?, ?, 1, ?)',
        ('Hummingbird', new, 'taxonomy', costa),
    ).lastrowid
    db.conn.commit()
    keyword_tagging.tag_photo(db, photos[0], old_bird)
    keyword_tagging.tag_photo(db, photos[1], new_bird)
    db.commit()

    preview = preview_keyword_merge(db, [old, new], new)
    outcomes = {c['id']: (c['outcome'], c['new_name']) for c in preview['children']}
    assert outcomes[old_bird] == ('rename', f'hummingbird (id-{old_bird})')

    merge_keywords(db, [old, new], new, preview['preview_token'])
    # Both taxa survive under the retained parent, each keeping its photo.
    rows = {dict(r)['id']: dict(r) for r in db.conn.execute(
        "SELECT id, name, taxon_id FROM keywords WHERE parent_id = ?", (new,))}
    assert rows[new_bird]['taxon_id'] == costa
    assert rows[old_bird]['taxon_id'] == anna
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?',
        (old_bird,))} == {photos[0]}
    assert {r['photo_id'] for r in db.conn.execute(
        'SELECT photo_id FROM photo_keywords WHERE keyword_id = ?',
        (new_bird,))} == {photos[1]}


def test_manual_merge_resyncs_descendants_when_survivor_crosses_location_boundary(catalog):
    """``get_photo_location_paths`` stops walking at the first non-location
    ancestor. Retyping the retained parent between 'location' and something
    else changes what that walk includes for every location descendant under
    it, even when their own textual paths are unchanged -- and
    ``_queue_moved_subtree_changes`` covers only descendants whose path
    changed. The merge has to queue a ``location`` resync for photos tagged
    directly with any location descendant in the retained subtree when the
    survivor crosses the boundary."""
    db, photos = catalog
    # Retained parent is currently 'location', but the chooser retypes it
    # to 'general'; its descendant Trail (also location) has photos.
    kept = db.keywords.add('Park', kw_type='location')
    trail = db.keywords.add('Trail', parent_id=kept, kw_type='location')
    stray = db.keywords.add('Yard', kw_type='general')
    keyword_tagging.tag_photo(db, photos[0], trail)
    keyword_tagging.tag_photo(db, photos[1], stray)
    db.commit()

    preview = preview_keyword_merge(db, [kept, stray], kept, {'type': 'general'})
    assert preview['resolved']['type'] == 'general'
    merge_keywords(db, [kept, stray], kept, preview['preview_token'],
                   {'type': 'general'})

    resynced = {r['photo_id'] for r in db.conn.execute(
        "SELECT photo_id FROM pending_changes WHERE change_type = 'location'")}
    # The photo tagged only on the location descendant of the retyped
    # survivor is included: the walk now stops at the retyped parent, so
    # its exported location chain shifted even though Trail itself did not
    # move.
    assert photos[0] in resynced


@pytest.mark.parametrize('global_enabled, workspace_override', [
    (True, None), (False, True), (True, False),
])
@pytest.mark.parametrize('existing_manual_term', [False, True])
def test_location_merge_rename_preserves_sidecar_ownership(
    catalog, tmp_path, monkeypatch, global_enabled, workspace_override, existing_manual_term,
):
    import config as cfg
    from sync import sync_to_xmp
    from xmp import read_hierarchical_keywords, read_keywords, write_sidecar

    db, photos = catalog
    settings = {'write_location_keywords_to_xmp': global_enabled}
    monkeypatch.setattr(cfg, 'load', lambda: settings)
    monkeypatch.setattr(cfg, 'load_strict', lambda: settings)
    enabled = global_enabled if workspace_override is None else workspace_override
    if workspace_override is not None:
        db.catalog_settings.update(db._ws_id(), config_overrides={
            'write_location_keywords_to_xmp': workspace_override,
        })
        db.commit()
    folder = tmp_path / 'photos'
    folder.mkdir(exist_ok=True)
    parent = db.keywords.add('County', kw_type='location')
    kept = db.keywords.add('Old Lake', parent_id=parent, kw_type='location')
    source = db.keywords.add('Alternate Lake', kw_type='location')
    db.commit()
    for pid, kid, old_name in ((photos[0], kept, 'Old Lake'), (photos[1], source, 'Alternate Lake')):
        keyword_tagging.tag_photo(db, pid, kid)
        db.commit()
        path = folder / f'{photos.index(pid)}.xmp'
        flat = {'New Lake'} if existing_manual_term else set()
        if not enabled:
            flat.add(old_name)
        write_sidecar(str(path), flat_keywords=flat, hierarchical_keywords=set())
        db.pending_changes.queue(pid, 'location', 'effective')
        db.commit()
    sync_to_xmp(db)
    overrides = {'name': 'New Lake'}
    preview = preview_keyword_merge(db, [kept, source], kept, overrides)
    merge_keywords(db, [kept, source], kept, preview['preview_token'], overrides)
    assert sync_to_xmp(db)['failed'] == 0
    for index, pid in enumerate(photos[:2]):
        path = folder / f'{index}.xmp'
        assert read_keywords(str(path)) == {'New Lake'}
        keyword_tagging.untag_photo(db, pid, kept)
        db.commit()
        db.pending_changes.queue(pid, 'location', 'effective')
        db.commit()
    assert sync_to_xmp(db)['failed'] == 0
    for index in range(2):
        path = folder / f'{index}.xmp'
        assert read_keywords(str(path)) == ({'New Lake'} if existing_manual_term or not enabled else set())
        if enabled:
            assert not read_hierarchical_keywords(str(path))
    assert not db.pending_changes.list_all()


@pytest.mark.parametrize('tag_source', [False, True])
def test_location_merge_preserves_directly_tagged_ancestor(catalog, tmp_path, monkeypatch, tag_source):
    import config as cfg
    from sync import sync_to_xmp
    from xmp import read_hierarchical_keywords, read_keywords, write_sidecar

    db, photos = catalog
    settings = {'write_location_keywords_to_xmp': True}
    monkeypatch.setattr(cfg, 'load', lambda: settings)
    monkeypatch.setattr(cfg, 'load_strict', lambda: settings)
    target = db.keywords.add('Old County', kw_type='location')
    source = db.keywords.add('Alternate County', kw_type='location')
    db.commit()
    ancestor = source if tag_source else target
    keyword_tagging.tag_photo(db, photos[1], target if tag_source else source)
    leaf = db.keywords.add('Lake', parent_id=ancestor, kw_type='location')
    db.commit()
    photo = photos[0]
    keyword_tagging.tag_photo(db, photo, ancestor, source='manual')
    keyword_tagging.tag_photo(db, photo, leaf, source='manual')
    db.commit()
    folder = tmp_path / 'photos'
    folder.mkdir()
    sidecar = str(folder / '0.xmp')
    old_name = 'Alternate County' if tag_source else 'Old County'
    write_sidecar(sidecar, flat_keywords={old_name}, hierarchical_keywords=set())
    db.pending_changes.queue(photo, 'location', 'effective')
    db.commit()
    assert sync_to_xmp(db)['failed'] == 0
    overrides = {'name': 'New County'}
    preview = preview_keyword_merge(db, [source, target], target, overrides)
    merge_keywords(db, [source, target], target, preview['preview_token'], overrides)
    assert sync_to_xmp(db)['failed'] == 0
    assert read_keywords(sidecar) == {'New County', 'Lake'}
    assert 'New County|Lake' in read_hierarchical_keywords(sidecar)
    assert {k['id'] for k in db.photo_keywords.get_for_photo(photo)} == {target, leaf}
    # Clearing the exported leaf must leave the separately assigned ancestor.
    keyword_tagging.untag_photo(db, photo, leaf)
    db.commit()
    db.pending_changes.queue(photo, 'location', 'effective')
    db.commit()
    assert sync_to_xmp(db)['failed'] == 0
    assert read_keywords(sidecar) == {'New County'}


@pytest.mark.parametrize("move", [True, False])
def test_saved_radius_follows_the_point_chosen_during_merge(catalog, move):
    db, photos = catalog
    source = db.get_or_create_text_location("Garden terrace")
    target = db.get_or_create_text_location("Terrace")
    db.keyword_tree.apply_update(source, {"latitude": 0, "longitude": -5, "accuracy_m": 50})
    db.set_photo_location(photos[0], source)
    db.set_photo_location(photos[1], target)
    db.commit()
    overrides = {"coordinates": {"latitude": 10, "longitude": 10}} if move else {}
    preview = preview_keyword_merge(db, [source, target], target, overrides)
    merge_keywords(db, [source, target], target, preview['preview_token'], overrides)
    assert db.keyword_merges.identity_fields(target)["accuracy_m"] == (None if move else 50)
