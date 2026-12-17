import json

import numpy as np
import pytest
from test_candidate import synthetic_features

from keeper_eval.cli import main
from keeper_eval.model_experiment import predict, reference
from keeper_eval.review import create_review_app


def test_experiment_accepts_only_model_development_labels(evidence, tmp_path, capsys):
    bundle = evidence['bundle']
    features = synthetic_features(evidence, tmp_path)
    args = ['model-experiment', '--input', str(bundle), str(features)]
    sid = evidence['manifest']['samples'][0]['sample_id']
    label = dict(animal='animal', focus='sufficient_detail', notes='Synthetic example.',
                 full_frame_inspected=True, native_crop_inspected=True)
    for kind in ('human', 'assistant'):
        client = create_review_app(bundle, kind, reviewer_kind=kind).test_client()
        assert client.post('/api/label/' + sid, json=label).status_code == 200
        if kind == 'human':
            with pytest.raises(ValueError, match='assistant review'):
                main(args)
    main(args)
    report = json.loads(capsys.readouterr().out)
    assert report['runtime_approved'] is False
    assert len(report['samples']) == 2
    assert report['samples'][0]['reviewers'] == ['assistant']
    assert report['totals']['animal'] == {'abstained': 1, 'no_reference': 1}


def test_model_disagreement_and_same_encounter_exclusion():
    assert reference([{'animal': 'animal'}, {'animal': 'uncertain'}], 'animal', {'animal', 'not_animal'}) is None
    rows = [dict(animal=label, group=group, vectors={'animal': np.array([value])}) for label, group, value in
            [('animal', 'a', 0), ('animal', 'a', .1), ('not_animal', 'b', 1), ('animal', 'c', 2)]]
    assert predict(rows, rows[0], 'animal') == 'not_animal'
    assert predict(rows[:-1], rows[0], 'animal') is None
