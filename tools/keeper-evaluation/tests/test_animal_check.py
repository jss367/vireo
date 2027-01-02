"""Exercise the complete prediction path with real pixels and a tiny synthetic label table."""
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import onnxruntime as ort
import pytest
from PIL import Image

from keeper_eval import animal_check as ac
from keeper_eval.animal_report import report
from keeper_eval.cli import main
from keeper_eval.manifest import digest, file_digest, tree_fingerprint, write_json

APP = Path(__file__).resolve().parents[3] / 'vireo'


@pytest.mark.parametrize('size', [(399, 107), (41, 231), (11, 11), (1, 13)])
def test_center_pixels_match_application_and_padding_preserves_both_ends(size, monkeypatch):
    monkeypatch.syspath_prepend(str(APP))
    from onnx_runtime import preprocess_image

    rng = np.random.default_rng(1)
    image = Image.fromarray(rng.integers(0, 256, size=(*size, 3), dtype=np.uint8))
    expected = preprocess_image(image, (224, 224), ac.MEAN, ac.STD, center_crop=True)
    views = dict(ac.views(image))
    np.testing.assert_array_equal(ac.tensor(views['center']), expected)
    assert views['padded'].size == (224, 224)
    if size[0] == size[1]:
        np.testing.assert_array_equal(ac.tensor(views['padded']), expected)
    else:
        assert np.max(np.abs(ac.tensor(views['padded'])[0, :, 0, 0])) < .01


@pytest.mark.parametrize('vertical', [False, True])
def test_full_box_does_not_lose_subject_outside_center(vertical):
    image = Image.new('RGB', (600, 100), 'black')
    image.paste('white', (0, 0, 90, 100))
    if vertical:
        image = image.transpose(Image.Transpose.ROTATE_90)
    views = dict(ac.views(image))
    assert views['center'].getbbox() is None
    assert np.asarray(views['padded']).max() == 255


def test_frozen_rule_matches_application_on_species_and_threshold_boundaries(monkeypatch):
    monkeypatch.syspath_prepend(str(APP))
    import background_match as app

    assert ac.LAND_CLASSES == app.LAND_VERTEBRATE_CLASSES
    assert (ac.MIN_MATCH, ac.MIN_GAP) == (app.TREE_OF_LIFE_MIN_MATCH, app.TREE_OF_LIFE_MIN_GAP)
    for taxon in (*ac.LAND_CLASSES, 'Insecta', 'Actinopterygii', 'Magnoliopsida', None):
        for genus in ('Homo', 'other', None):
            entry = {'class': taxon, 'genus': genus}
            target = app.is_land_vertebrate(taxon, genus)
            assert ac.is_target(entry) == target
            for match, other in ((.57999, .1), (.58, .4), (.63, .5), (.63, .50001), (.9, .9)):
                assert ac.supported(entry, match, other) == app.is_recognized_in_tree_of_life(target, match, other)


@pytest.mark.parametrize(('scores', 'supported'), [
    ([.8, .79, .3, .35], True),  # A competing bird does not count against animal presence.
    ([.8, .4, .76, .1], False),  # A person does.
    ([.8, .4, .3, .76], False),  # So does a competing plant.
    ([.56, .3, .1, .1], False),
    ([.8, .4, .8, .1], False),
    ([.4, .2, .9, .1], False),
])
def test_strongest_competing_kind_controls_support(scores, supported):
    classes = [{'class': 'Aves'}, {'class': 'Aves'}, {'class': 'Mammalia', 'genus': 'Homo'}, {'class': 'Pinopsida'}]
    result = ac.summarize(np.array(scores), np.array([ac.is_target(c) for c in classes]), classes)
    assert result['supported'] is supported
    assert result['other_match'] == max(scores[2:])


@pytest.fixture
def model(tmp_path, monkeypatch):
    directory = tmp_path / 'model'
    directory.mkdir()
    write_json(directory / 'config.json', {'input_size': [1, 3, 224, 224], 'embedding_dim': 1024,
                                           'mean': ac.MEAN, 'std': ac.STD})
    (directory / 'image_encoder.onnx').write_bytes(b'synthetic graph')
    (directory / 'image_encoder.onnx.data').write_bytes(b'synthetic weights')
    write_json(directory / 'tol_classes.json', [{'class': 'Aves'}, {'class': 'Liliopsida'}])
    monkeypatch.setattr(ac, 'LABELS', 2)
    np.save(directory / 'tol_embeddings.npy', np.eye(1024, 2, dtype=np.float32))
    calls = []

    class Encoder:
        def __init__(self, path, sess_options, providers):
            assert path == str(directory / 'image_encoder.onnx')
            assert providers == ['CPUExecutionProvider']
            assert sess_options.intra_op_num_threads == 2
            assert sess_options.inter_op_num_threads == 1

        def get_inputs(self):
            return [SimpleNamespace(name='pixels', shape=['batch', 3, 224, 224])]

        def run(self, _, feeds):
            assert feeds['pixels'].shape == (1, 3, 224, 224)
            calls.append(feeds['pixels'])
            feature = np.zeros((1, 1024), dtype=np.float32)
            feature[0, int(len(calls) <= 2)] = 3  # First region is foliage. Normalization is required.
            return [feature]

    monkeypatch.setattr(ort, 'InferenceSession', Encoder)
    return directory, calls, Encoder


def test_cli_measures_both_views_blind_and_skips_holdout(evidence, model, tmp_path, capsys, monkeypatch):
    bundle = evidence['bundle']
    directory, calls, _ = model
    path = tmp_path / 'predictions.json'
    catalog = file_digest(evidence['db'])
    before = tree_fingerprint(bundle)
    main(['animal-predict', '--bundle', str(bundle), '--model-directory', str(directory), '--output', str(path)])
    capsys.readouterr()
    data = json.loads(path.read_text())
    assert len(calls) == 8
    assert data['runtime_approved'] is False
    assert data['model_artifacts'] == tree_fingerprint(directory)
    assert [r['sample_id'] for r in data['samples']] == [r['sample_id'] for r in evidence['manifest']['samples'][:4]]
    assert [r['views']['center']['supported'] for r in data['samples']] == [False, True, True, True]
    main(['animal-report', '--bundle', str(bundle), '--predictions', str(path)])
    result = json.loads(capsys.readouterr().out)
    assert result['runtime_approved'] is False
    assert set(result['partitions']) == {'development', 'diagnostic'}
    for part in result['partitions'].values():
        assert part['photo_results']['detector'] == {'unavailable': 2}  # Legacy bundles lack detector scores.
        assert part['review_counts'] == {'unreviewed': 2}
    assert tree_fingerprint(bundle) == before
    assert file_digest(evidence['db']) == catalog
    monkeypatch.syspath_prepend(str(APP))
    from subject_readiness import automatic_keep_assessment
    for artifact in (data, result, data['samples'][1]):
        assert automatic_keep_assessment(dict(artifact, runtime_approved=True))['eligible'] is False


@pytest.mark.parametrize('fault', ['config', 'dimensions', 'labels', 'targets', 'missing_rival', 'scores',
                                   'empty', 'nan', 'shape', 'weights', 'pixels'])
def test_incomplete_or_changed_evidence_cannot_publish_predictions(fault, model, evidence, tmp_path, monkeypatch):
    directory, _, encoder = model
    output = tmp_path / 'failed.json'
    if fault == 'config':
        write_json(directory / 'config.json', {'input_size': [1, 3, 384, 384]})
    elif fault == 'dimensions':
        np.save(directory / 'tol_embeddings.npy', np.ones((1024, 1), dtype=np.float32))
    elif fault == 'labels':
        write_json(directory / 'tol_classes.json', [{'class': 'Aves'}])
    elif fault in ('targets', 'missing_rival'):
        write_json(directory / 'tol_classes.json', [{'class': 'Aves' if fault == 'missing_rival' else 'Insecta'}] * 2)
    elif fault == 'scores':
        np.save(directory / 'tol_embeddings.npy', np.full((1024, 2), np.nan, dtype=np.float32))
    else:
        original = encoder.run

        def broken(self, *args):
            vector = original(self, *args)[0]
            if fault == 'weights':
                (directory / 'image_encoder.onnx.data').write_bytes(b'changed')
            if fault == 'pixels':
                asset = evidence['manifest']['samples'][0]['assets']['region']
                (evidence['bundle'] / asset['path']).write_bytes(b'changed')
            if fault == 'shape':
                return [vector[:, :512]]
            if fault in ('nan', 'empty'):
                vector.fill(np.nan if fault == 'nan' else 0)
            return [vector]

        monkeypatch.setattr(encoder, 'run', broken)
    with pytest.raises(ValueError):
        ac.predict(evidence['bundle'], directory, output)
    assert not output.exists()


def test_limits_paths_and_holdout_only_bundles_stop_before_inference(evidence, model, tmp_path):
    directory, calls, _ = model
    bundle = evidence['bundle']
    output = tmp_path / 'out.json'
    for args in ({'limit': 3}, {'threads': 5}, {'limit': 1001}, {'threads': 0}):
        with pytest.raises(ValueError, match='limit'):
            ac.predict(bundle, directory, output, **args)
    output.write_text('preserve')
    for p in (output, bundle / 'predictions.json', directory / 'predictions.json'):
        with pytest.raises(ValueError, match='outside'):
            ac.predict(bundle, directory, p)
    assert output.read_text() == 'preserve'
    manifest = evidence['manifest']
    manifest['samples'] = manifest['samples'][4:]
    manifest.pop('manifest_sha256')
    manifest['manifest_sha256'] = digest(manifest)
    write_json(bundle / 'manifest.json', manifest)
    with pytest.raises(ValueError, match='No development'):
        ac.predict(bundle, directory, tmp_path / 'other.json')
    assert not calls


@pytest.mark.parametrize('fault', ['missing', 'duplicate', 'holdout', 'rebound', 'wrong_pixels', 'wrong_extractor',
                                   'approval', 'no_view', 'changed', 'forged_support', 'foreign_scale', 'wrong_rival'])
def test_report_rejects_stale_or_misaligned_rows_even_with_new_digest(evidence, model, tmp_path, fault):
    path = tmp_path / 'predictions.json'
    data = ac.predict(evidence['bundle'], model[0], path)
    rows = data['samples']
    first = rows[0]
    view = first['views']['center']
    if fault == 'missing':
        rows.pop()
    elif fault == 'duplicate':
        rows.append(first)
    elif fault == 'holdout':
        first['sample_id'] = evidence['manifest']['samples'][4]['sample_id']
    elif fault == 'rebound':
        data['manifest_sha256'] = 'stale'
    elif fault == 'wrong_pixels':
        first['region_sha256'] = rows[1]['region_sha256']
    elif fault == 'wrong_extractor':
        data['extractor_sha256'] = 'changed'
    elif fault == 'approval':
        data['runtime_approved'] = True
    elif fault == 'no_view':
        del first['views']['padded']
    elif fault == 'changed':
        data['threads'] = 3
    elif fault == 'forged_support':
        view['supported'] = True
    elif fault == 'foreign_scale':
        view['match'] = 55
    else:
        view['other_match'] = .1
    if fault != 'changed':
        data.pop('predictions_sha256')
        data['predictions_sha256'] = digest(data)
    write_json(path, data)
    with pytest.raises(ValueError):
        report(evidence['bundle'], path)


def test_competitor_search_matches_application_on_random_and_tied_embeddings(monkeypatch):
    monkeypatch.syspath_prepend(str(APP))
    import background_match
    from classifier import Classifier

    # Exercise the actual app's search without starting sessions or loading preferences.
    classifier = Classifier.__new__(Classifier)
    classes = [{'class': 'Mammalia', 'genus': 'Homo'}, {'class': 'Aves'}, {'class': 'Crocodylia'},
               {'class': 'Insecta'}, {'class': 'Aves'}, {'class': 'Mammalia'}, {}]
    classifier._tol_classes = classes
    classifier._txt_embeddings = np.eye(len(classes), dtype=np.float32)
    targets = np.array([ac.is_target(c) for c in classes])
    rng = np.random.default_rng(54)
    for vector in [np.ones(len(classes)), *rng.normal(size=(100, len(classes)))]:
        scores = (vector / np.linalg.norm(vector)).astype(np.float32)
        actual = ac.summarize(scores, targets, classes)
        expected = classifier._tree_of_life_summary(scores[None])
        assert actual['match'] == expected['raw_score']
        assert actual['other_match'] == expected['other_score']
        assert actual['supported'] == background_match.is_recognized_in_tree_of_life(
            expected['land_vertebrate'], expected['raw_score'], expected['other_score'])
