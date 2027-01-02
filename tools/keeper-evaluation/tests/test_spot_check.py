import json

import pytest

from keeper_eval.cli import main
from keeper_eval.manifest import read_reviews
from keeper_eval.review import create_review_app
from keeper_eval.spot_check import create_spot_check_app

ONE, TWO, DIAGNOSTIC, HOLDOUT = [f'{n:012x}' for n in (1, 2, 3, 5)]


def test_blind_subset_excludes_other_boxes_and_benchmark_labels(evidence):
    bundle = evidence['bundle']
    full = create_review_app(bundle, 'photographer').test_client()
    judgment = {'animal': 'animal', 'focus': 'uncertain', 'notes': 'Separate synthetic inspection',
                'full_frame_inspected': True, 'native_crop_inspected': True}
    assert full.post('/api/label/' + TWO, json=judgment).status_code == 200
    before = read_reviews(bundle, evidence['manifest'])
    client = create_spot_check_app(bundle, 'photographer', [TWO]).test_client()
    assert client.get('/api/session').get_json() == {
        'samples': [{'sample_id': TWO, 'answer': None, 'box': [.25, .25, .5, .5]}],
    }
    for kind in ('region', 'context'):
        assert client.get(f'/asset/{TWO}/{kind}').status_code == 200
    assert client.get(f'/asset/{TWO}/source').status_code == 404
    assert client.post('/api/label/' + TWO, json=judgment).status_code == 404
    answer = {'animal': 'not_animal', 'focus': None}
    for sid in (ONE, DIAGNOSTIC, HOLDOUT, 'unknown'):
        assert client.get(f'/asset/{sid}/region').status_code == 404
        assert client.post('/api/answer/' + sid, json=answer).status_code == 404
    assert client.post('/api/answer/' + TWO, json=answer).status_code == 200
    assert read_reviews(bundle, evidence['manifest']) == before
    assert full.post('/api/label/' + TWO, json=answer).status_code == 400


@pytest.mark.parametrize('queue', [None, [], ONE, [ONE, ONE], [ONE, 'missing'], [DIAGNOSTIC], [HOLDOUT], [{}]])
def test_reject_invalid_and_non_development_queues(evidence, queue):
    with pytest.raises(ValueError, match='distinct development'):
        create_spot_check_app(evidence['bundle'], 'photographer', queue)


@pytest.mark.parametrize('value', [
    {}, [], {'animal': 'animal'}, {'animal': 'animal', 'focus': None},
    {'animal': 'animal', 'focus': 'not_applicable'}, {'animal': 'uncertain', 'focus': 'severe_defocus'},
    {'animal': 'not_animal', 'focus': 'sufficient_detail'}, {'animal': 'other', 'focus': None},
    {'animal': 'animal', 'focus': 'uncertain', 'native_crop_inspected': True},
])
def test_invalid_or_incomplete_answers_do_not_advance(evidence, value):
    client = create_spot_check_app(evidence['bundle'], 'a', [ONE]).test_client()
    assert client.post('/api/answer/' + ONE, json=value).status_code == 400
    assert not (evidence['bundle'] / 'spot-checks').exists()


def test_answers_resume_and_revise_per_reviewer_without_creating_human_benchmark_evidence(evidence):
    bundle = evidence['bundle']

    def client(name='a'):
        return create_spot_check_app(bundle, name, [TWO, ONE]).test_client()

    def answers(name='a'):
        return [s['answer'] for s in client(name).get('/api/session').get_json()['samples']]

    for i, value in enumerate([
        {'animal': 'not_animal', 'focus': None}, {'animal': 'uncertain', 'focus': None},
        {'animal': 'animal', 'focus': 'sufficient_detail'}, {'animal': 'animal', 'focus': 'uncertain'},
        {'animal': 'animal', 'focus': 'severe_defocus'},
    ], start=1):
        for _ in range(2):  # Retrying a lost response must be idempotent.
            assert client().post('/api/answer/' + ONE, json=value).status_code == 200
        assert answers() == [None, value]
        assert answers('b') == [None, None]
        [path] = (bundle / 'spot-checks').glob('*.json')
        saved = json.loads(path.read_text())
        assert len(saved['history']) == i
        assert saved['history'][-1]['answer'] == value
    assert read_reviews(bundle, evidence['manifest']) == []
    saved['manifest_sha256'] = '0' * 64
    path.write_text(json.dumps(saved))
    with pytest.raises(ValueError, match='evidence bundle'):
        client()


def test_cli_binds_to_loopback_and_preserves_queue(evidence, tmp_path, monkeypatch):
    from flask import Flask

    calls = []

    def run(app, **kwargs):
        calls.append(kwargs)
        client = app.test_client()
        assert b'Animal spot check' in client.get('/').data
        assert [s['sample_id'] for s in client.get('/api/session').get_json()['samples']] == [TWO, ONE]

    monkeypatch.setattr(Flask, 'run', run)
    queue = tmp_path / 'queue.json'
    queue.write_text(json.dumps([TWO, ONE]))
    main(['spot-check', '--bundle', str(evidence['bundle']), '--reviewer', 'a', '--queue', str(queue)])
    assert calls == [{'host': '127.0.0.1', 'port': 8098, 'threaded': False, 'debug': False}]
