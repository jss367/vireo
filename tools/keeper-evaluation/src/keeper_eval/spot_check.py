"""Short human spot checks on development crops, kept outside formal reviews."""
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock

from flask import Flask, jsonify, request, send_file

from .manifest import read_bundle
from .review import _save_review

SCHEMA = 'vireo-spot-check-v1'


def _valid_answer(answer):
    if not isinstance(answer, dict) or answer.keys() != {'animal', 'focus'}:
        return False
    if answer['animal'] == 'animal':
        return answer['focus'] in ('sufficient_detail', 'severe_defocus', 'uncertain')
    return answer['animal'] in ('not_animal', 'uncertain') and answer['focus'] is None


def create_spot_check_app(bundle, reviewer, queue):
    """Serve only the supplied ordered subset. Never load predictions or benchmark answers."""
    bundle = Path(bundle).resolve()
    manifest = read_bundle(bundle)
    reviewer = reviewer.strip()
    if not reviewer:
        raise ValueError('Name the person doing the spot check')
    samples = {s['sample_id']: s for s in manifest['samples'] if s['partition'] == 'development'}
    if (not isinstance(queue, list) or not queue
            or any(not isinstance(sid, str) or sid not in samples for sid in queue)
            or len(set(queue)) != len(queue)):
        raise ValueError('Provide a nonempty list of distinct development sample IDs')
    selected = {sid: samples[sid] for sid in queue}
    path = bundle / 'spot-checks' / (hashlib.sha256(reviewer.encode()).hexdigest()[:16] + '.json')
    identity = {'schema': SCHEMA, 'manifest_sha256': manifest['manifest_sha256'], 'reviewer': reviewer}
    lock = Lock()

    def read_own():
        if not path.exists():
            return {**identity, 'answers': {}, 'history': []}
        data = json.loads(path.read_text())
        if (any(data.get(key) != value for key, value in identity.items())
                or not isinstance(data.get('answers'), dict) or not isinstance(data.get('history'), list)
                or any(sid not in samples or not _valid_answer(answer) for sid, answer in data['answers'].items())):
            raise ValueError('The saved spot check does not match this reviewer and evidence bundle')
        return data

    read_own()
    app = Flask(__name__, static_folder=None)
    app.config['MAX_CONTENT_LENGTH'] = 1024

    @app.get('/')
    def index():
        return send_file(Path(__file__).with_name('spot_check.html'))

    @app.get('/api/session')
    def session():
        answers = read_own()['answers']
        response = jsonify(samples=[{'sample_id': sid, 'box': sample['box'], 'answer': answers.get(sid)}
                                    for sid, sample in selected.items()])
        response.cache_control.no_store = True
        return response

    @app.get('/asset/<sid>/<kind>')
    def asset(sid, kind):
        if sid not in selected or kind not in ('context', 'region'):
            return jsonify(error='Unknown crop or photo'), 404
        return send_file(bundle / selected[sid]['assets'][kind]['path'])

    @app.post('/api/answer/<sid>')
    def answer(sid):
        if sid not in selected:
            return jsonify(error='This crop is outside the spot check'), 404
        value = request.get_json(silent=True)
        if not _valid_answer(value):
            return jsonify(error='Answer the detail question only for a visible animal.'), 400
        with lock:
            data = read_own()
            if data['answers'].get(sid) != value:
                data['answers'][sid] = value
                data['history'].append({'sample_id': sid, 'answer': value, 'recorded_at': datetime.now(UTC).isoformat()})
                _save_review(path, data)
        return jsonify(ok=True)

    return app
