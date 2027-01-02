import json
import sqlite3
from copy import deepcopy

import pytest
from PIL import Image

from keeper_eval import animal_check, animal_coverage, curate
from keeper_eval.animal_report import POLICIES, choose, compare, report
from keeper_eval.cli import main
from keeper_eval.manifest import digest, file_digest, read_bundle, write_json
from keeper_eval.review import create_review_app


def proposal(name, category, confidence, center, padded, reference='animal', photo=1, group='day'):
    return dict(sample_id=name, category=category, confidence=confidence, center=center, padded=padded,
                reference=reference, photo_id=photo, group=group)


@pytest.mark.parametrize(('rows', 'baseline', 'center', 'padded', 'either', 'both'), [
    ([proposal('leaf', 'animal', .28, False, False, 'not_animal'),
      proposal('bird', 'person', .11, True, False)], 'leaf', 'bird', None, 'bird', None),
    ([proposal('foliage', 'animal', .20, False, False, 'not_animal'),
      proposal('bird', 'animal', .11, True, True)], 'foliage', 'bird', 'bird', 'bird', 'bird'),
    ([proposal('water', 'animal', .24, False, False, 'not_animal'),
      proposal('caiman', 'animal', .19, False, False)], 'water', None, None, None, None),
    ([proposal('rocks', 'animal', .51, False, False, 'not_animal'),
      proposal('wide', 'animal', .80, False, True),
      proposal('tight', 'animal', .78, True, True)], 'wide', 'tight', None, 'tight', 'tight'),
    ([proposal('weak', 'vehicle', .01, False, True)], None, None, 'weak', 'weak', None),
    ([proposal('one', 'animal', .7, True, True),
      proposal('two', 'animal', .7, True, True)], None, None, None, None, None),
])
def test_subject_choice_does_not_depend_on_box_order(rows, baseline, center, padded, either, both):
    expected = [baseline, center, padded, either, both]
    for ordered in (rows, rows[::-1]):
        assert [choose(ordered, p)['sample_id'] for p in ('detector', *POLICIES)] == expected


def test_cost_of_losing_real_subjects_is_visible_alongside_rescues():
    rows = [
        proposal('first', 'animal', .9, False, False, photo=1),
        proposal('second', 'person', .1, True, True, 'not_animal', photo=1),
        proposal('third', 'animal', .4, False, False, 'not_animal', photo=2),
        proposal('fourth', 'animal', .2, True, True, photo=2),
        proposal('fifth', 'animal', .8, True, False, photo=3),
        proposal('sixth', 'vehicle', .7, True, False, 'uncertain', photo=4),
        proposal('last', 'animal', .9, True, True, 'unreviewed', photo=5),
    ]
    result = compare(rows)
    assert (result['regions'], result['photos'], result['groups']) == (7, 5, 1)
    assert result['region_results']['both']['animal'] == {
        'regions': 3, 'supported_regions': 1, 'groups': 1, 'groups_with_support': 1,
    }
    assert result['region_results']['either']['not_animal']['supported_regions'] == 1
    assert result['photo_results']['either']['uncertain'] == 1
    assert result['from_detector_to_proposal']['both'] == {
        'animal': {'not_animal': 1, 'abstained': 1}, 'not_animal': {'animal': 1},
        'unreviewed': {'unreviewed': 1}, 'abstained': {'abstained': 1},
    }


@pytest.mark.parametrize('score', [None, float('nan'), float('inf'), False, -1, 1.001])
def test_missing_or_invalid_detector_baseline_is_not_a_rescue(score):
    rows = [proposal('a', 'animal', .8, False, False), proposal('b', 'animal', score, True, True)]
    assert choose(rows, 'detector')['outcome'] == 'unavailable'
    assert choose(rows, 'both')['sample_id'] == 'b'


def paired_bundle(evidence, tmp_path):
    # One source with a red left half and a blue right half. Review state
    # deliberately contradicts model evidence and must not leak into the queue.
    image = Image.new('RGB', (80, 60), 'red')
    image.paste('blue', (40, 0, 80, 60))
    image.save(evidence['sources'] / 'original-0.png')
    with sqlite3.connect(evidence['db']) as db:
        db.executescript("""
            ALTER TABLE detections ADD COLUMN category TEXT;
            ALTER TABLE detections ADD COLUMN detector_confidence REAL;
            ALTER TABLE detections ADD COLUMN subject_verdict TEXT;
            ALTER TABLE detections ADD COLUMN kept_subject INTEGER;
            UPDATE detections SET box_x=0,box_y=0,box_w=.5,box_h=1,category='animal',detector_confidence=.27,
                subject_verdict='not_animal' WHERE id=1;
            UPDATE detections SET photo_id=1,box_x=.5,box_y=0,box_w=.5,box_h=1,category='person',
                detector_confidence=.11,kept_subject=1 WHERE id=2;
        """)
    spec = deepcopy(evidence['spec'])
    spec['samples'] = spec['samples'][:2]
    spec['samples'][1].update(photo_id=1, group_id='encounter-0')
    spec['review_protocol'] = {'minimum_human_reviewers': 2, 'description': 'Two independent test reviewers'}
    bundle = tmp_path / 'paired'
    before = file_digest(evidence['db'])
    curate.curate(evidence['db'], spec, bundle)
    assert file_digest(evidence['db']) == before
    return bundle


def test_adjacent_boxes_share_only_the_original_and_reviewers_see_no_scores(evidence, tmp_path, monkeypatch):
    original = curate.decode_source
    calls = []

    def count(path):
        calls.append(path)
        return original(path)

    monkeypatch.setattr(curate, 'decode_source', count)
    bundle = paired_bundle(evidence, tmp_path)
    a, b = read_bundle(bundle)['samples']
    assert len(calls) == 1
    assert [a['detector_category'], b['detector_category']] == ['animal', 'person']
    assert [a['detector_confidence'], b['detector_confidence']] == [.27, .11]
    assert all('subject_verdict' not in row and 'kept_subject' not in row for row in (a, b))
    assert a['assets']['source'] == b['assets']['source']
    assert a['assets']['context']['sha256'] != b['assets']['context']['sha256']
    client = create_review_app(bundle, 'reviewer').test_client()
    session = client.get('/api/session').get_json()
    for row, color in zip((a, b), ((255, 0, 0), (0, 0, 255)), strict=True):
        with Image.open(bundle / row['assets']['region']['path']) as crop:
            assert crop.size == (40, 60)
            assert crop.getpixel((20, 30)) == color
        assert client.get(f'/asset/{row["sample_id"]}/source').status_code == 200
    for private in ('person', 'detector', 'photo_id', '0.27', '0.11', 'subject_verdict', 'kept_subject'):
        assert private not in str(session)


@pytest.fixture
def paired_predictions(evidence, tmp_path, monkeypatch):
    bundle = paired_bundle(evidence, tmp_path)
    model = tmp_path / 'model'
    model.mkdir()
    (model / 'weights').write_bytes(b'synthetic')

    class RedBlue:
        def __init__(self, *_):
            pass

        def measure(self, image):
            bird = image.getpixel((112, 112))[2] == 255
            return {'class': 'Aves' if bird else 'Magnoliopsida', 'genus': None,
                    'supported': bird, 'match': .7, 'other_match': .3 if bird else .7}

    monkeypatch.setattr(animal_check, 'AnimalCheck', RedBlue)
    path = tmp_path / 'predictions.json'
    records = animal_check.predict(bundle, model, path)['samples']
    first, second = [r['sample_id'] for r in records]

    return bundle, path, first, second


def test_report_uses_only_independent_judgments_and_never_promotes_disagreement(paired_predictions):
    bundle, path, first, second = paired_predictions

    def totals():
        return report(bundle, path)['partitions']['development']

    def judge(name, kind, labels):
        client = create_review_app(bundle, name, reviewer_kind=kind).test_client()
        for sid, label in zip((first, second), labels, strict=True):
            response = client.post('/api/label/' + sid, json=dict(
                animal=label, focus='uncertain', notes='Synthetic test', native_crop_inspected=True,
                full_frame_inspected=True))
            assert response.status_code == 200

    initial = totals()
    assert initial['review_counts'] == {'unreviewed': 2}
    assert initial['choices'][0]['detector']['sample_id'] == first
    assert initial['choices'][0]['both']['sample_id'] == second
    judge('assistant', 'assistant', ['animal', 'not_animal'])
    judge('human one', 'human', ['not_animal', 'animal'])
    assert totals() == initial
    judge('human two', 'human', ['not_animal', 'animal'])
    assert totals()['from_detector_to_proposal']['both'] == {'not_animal': {'animal': 1}}
    judge('human two', 'human', ['not_animal', 'not_animal'])
    revised = totals()
    assert revised['from_detector_to_proposal']['both'] == {'not_animal': {'uncertain': 1}}
    assert revised['choices'][0]['both']['sample_id'] == second


def test_framing_is_separate_from_selection_and_human_review(paired_predictions, tmp_path, capsys):
    bundle, path, first, second = paired_predictions
    manifest = read_bundle(bundle)
    references = tmp_path / 'frames.json'
    frames = {'schema': 'vireo-animal-references-v1', 'reference_kind': 'assistant',
              'manifest_sha256': manifest['manifest_sha256'], 'photos': []}

    def run():
        write_json(references, frames)
        main(['animal-coverage', '--bundle', str(bundle), '--predictions', str(path), '--references', str(references)])
        result = json.loads(capsys.readouterr().out)
        assert result['reference_kind'] == 'assistant'
        assert result['runtime_approved'] is False
        assert result['references_sha256'] == digest(frames)
        assert result['selection_counts'] == {'switched': 1}
        photo, = result['photos']
        assert (photo['detector'], photo['conditional']) == (first, second)
        return result['switch_transitions'], photo['changed_subject']

    assert run() == ({'unreviewed': {'unreviewed': 1}}, None)
    left, right = [0, 0, 40, 60], [40, 0, 80, 60]
    frames['photos'] = [{'sample_id': second, 'boxes': [right]}]
    assert run() == ({'no_overlap': {'fits': 1}}, None)
    frames['photos'][0]['boxes'] = [left]
    assert run() == ({'fits': {'no_overlap': 1}}, None)
    frames['photos'][0]['boxes'] = [left, right]
    assert run() == ({'fits': {'fits': 1}}, True)
    frames['photos'][0]['boxes'] = [[0, 0, 80, 60]]
    assert run() == ({'partial': {'partial': 1}}, False)
    frames['photos'].append({'sample_id': first, 'boxes': []})
    with pytest.raises(ValueError, match='one reference'):
        run()
    frames['manifest_sha256'] = 'c' * 64
    with pytest.raises(ValueError, match='frozen bundle'):
        run()
    assert not (bundle / 'reviews').exists()


@pytest.mark.parametrize('boxes', [
    [[0, 0, 80, 61]], [[-1, 0, 40, 60]], [[0, 0, 30, 0]], [[True, 0, 40, 60]],
    [[0, 0, 1.5, 4]], [[0, 0, 40, 60]] * 2, [0, 0, 1, 1], {},
])
def test_invalid_reference_rectangles_fail_closed(paired_predictions, boxes, tmp_path):
    bundle, path, first, _ = paired_predictions
    refs = tmp_path / 'frames.json'
    write_json(refs, {'schema': 'vireo-animal-references-v1', 'reference_kind': 'human',
                      'manifest_sha256': read_bundle(bundle)['manifest_sha256'],
                      'photos': [{'sample_id': first, 'boxes': boxes}]})
    with pytest.raises(ValueError, match='rectangles'):
        animal_coverage.report(bundle, path, refs)


def test_holdout_answers_do_not_change_comparison(evidence, tmp_path, monkeypatch):
    bundle = evidence['bundle']
    directory = tmp_path / 'model'
    directory.mkdir()
    (directory / 'weights').write_bytes(b'synthetic')
    monkeypatch.setattr(animal_check, 'AnimalCheck', lambda *_: None)
    view = {'match': .2, 'other_match': .2, 'class': None, 'genus': None, 'supported': False}
    monkeypatch.setattr(animal_check, 'measure_region', lambda _, __, row: {
        'sample_id': row['sample_id'], 'region_sha256': row['assets']['region']['sha256'],
        'views': {'center': view, 'padded': view}})
    path = tmp_path / 'predictions.json'
    animal_check.predict(bundle, directory, path)
    refs = tmp_path / 'frames.json'
    data = {'schema': 'vireo-animal-references-v1', 'reference_kind': 'assistant',
            'manifest_sha256': evidence['manifest']['manifest_sha256'], 'photos': []}
    write_json(refs, data)
    coverage = animal_coverage.report(bundle, path, refs)
    assert len(coverage['photos']) == 2
    for row in evidence['manifest']['samples'][2:]:
        assert row['sample_id'] not in str(coverage)
        data['photos'] = [{'sample_id': row['sample_id'], 'boxes': []}]
        write_json(refs, data)
        with pytest.raises(ValueError, match='development photo'):
            animal_coverage.report(bundle, path, refs)
    before = report(bundle, path)
    manifest = read_bundle(bundle)
    sid = manifest['samples'][-1]['sample_id']
    (bundle / 'reviews').mkdir()
    write_json(bundle / 'reviews' / 'manual.json', {
        'reviewer': 'human', 'reviewer_kind': 'human', 'manifest_sha256': manifest['manifest_sha256'],
        'labels': {sid: {'animal': 'animal', 'focus': 'sufficient_detail', 'notes': 'secret',
                         'full_frame_inspected': True, 'native_crop_inspected': True}},
    })
    assert report(bundle, path) == before
    assert sid not in str(before)
    assert digest(before) == digest(report(bundle, path))


def test_replayed_selection_can_require_exact_original_bytes(evidence, tmp_path):
    spec = deepcopy(evidence['spec'])
    spec['samples'] = spec['samples'][:1]
    sample = spec['samples'][0]
    sample['source_sha256'] = evidence['manifest']['samples'][0]['source_sha256']
    curate.curate(evidence['db'], spec, tmp_path / 'ok')
    Image.new('RGB', (80, 60), 'green').save(evidence['sources'] / 'original-0.png')
    with pytest.raises(ValueError, match='Original bytes'):
        curate.curate(evidence['db'], spec, tmp_path / 'bad')
    assert not (tmp_path / 'bad/manifest.json').exists()


def test_shared_source_hash_checked_for_each_proposal(evidence, tmp_path):
    bundle = paired_bundle(evidence, tmp_path)
    manifest = read_bundle(bundle)
    manifest.pop('manifest_sha256')
    manifest['samples'][1]['assets']['source']['sha256'] = '0' * 64
    manifest['manifest_sha256'] = digest(manifest)
    write_json(bundle / 'manifest.json', manifest)
    with pytest.raises(ValueError, match='pixels changed'):
        read_bundle(bundle)


def test_duplicate_rectangle_under_two_detector_categories_stops_before_model_load(evidence, tmp_path):
    bundle = paired_bundle(evidence, tmp_path)
    manifest = read_bundle(bundle)
    manifest.pop('manifest_sha256')
    a, b = manifest['samples']
    for key in ('box', 'pixel_rect', 'assets'):
        b[key] = a[key]
    manifest['manifest_sha256'] = digest(manifest)
    write_json(bundle / 'manifest.json', manifest)
    path = tmp_path / 'predictions.json'
    with pytest.raises(ValueError, match='identical source'):
        main(['animal-predict', '--bundle', str(bundle), '--model-directory', 'does-not-exist',
              '--output', str(path)])
    assert not path.exists()


@pytest.mark.parametrize('fault', ['rectangle', 'source', 'dimensions'])
def test_coverage_rejects_inconsistent_geometry_even_with_new_digest(paired_predictions, tmp_path, fault):
    bundle, path, first, _ = paired_predictions
    manifest = read_bundle(bundle)
    row = manifest['samples'][1]
    if fault == 'rectangle':
        row['pixel_rect'][0] += 1
    elif fault == 'source':
        row['source_sha256'] = 'f' * 64
    else:
        row['decoded_dimensions'][0] += 1
    manifest.pop('manifest_sha256')
    manifest['manifest_sha256'] = digest(manifest)
    write_json(bundle / 'manifest.json', manifest)
    data = json.loads(path.read_text())
    data.pop('predictions_sha256')
    data['manifest_sha256'] = manifest['manifest_sha256']
    data['predictions_sha256'] = digest(data)
    write_json(path, data)
    refs = tmp_path / 'frames.json'
    write_json(refs, {'schema': 'vireo-animal-references-v1', 'reference_kind': 'assistant',
                      'manifest_sha256': manifest['manifest_sha256'],
                      'photos': [{'sample_id': first, 'boxes': [[0, 0, 40, 60]]}]})
    with pytest.raises(ValueError, match='native frame'):
        animal_coverage.report(bundle, path, refs)
