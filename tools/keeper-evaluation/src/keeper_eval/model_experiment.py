"""Development-only nearest-neighbor experiment with model reviewers as the reference."""
from collections import Counter

import numpy as np

from .candidate import detail_vector, embedding, read_features
from .manifest import read_bundle, read_reviews, validate_samples


def reference(votes, field, choices):
    values = {vote[field] for vote in votes}
    return next(iter(values)) if len(values) == 1 and values <= choices else None


def predict(rows, target, gate):
    """Exclude the entire encounter and abstain when a class or measurement is absent."""
    vector = target['vectors'][gate]
    train = [r for r in rows if r['group'] != target['group'] and r[gate] and r['vectors'][gate] is not None]
    if vector is None or len({r[gate] for r in train}) < 2:
        return None
    distances = np.array([np.linalg.norm(r['vectors'][gate] - vector) for r in train])
    nearest = {r[gate] for r, distance in zip(train, distances, strict=True) if np.isclose(distance, distances.min())}
    return nearest.pop() if len(nearest) == 1 else None


def run_experiment(inputs):
    rows, samples, sources = [], [], []
    model_hashes = set()
    for bundle, feature_path in inputs:
        manifest = read_bundle(bundle)
        features, by_id = read_features(feature_path, manifest)
        model_hashes.add(features['model_artifacts']['sha256'])
        reviews = [r for r in read_reviews(bundle, manifest) if r['reviewer_kind'] == 'assistant']
        samples.extend(manifest['samples'])
        sources.append({'manifest_sha256': manifest['manifest_sha256'], 'features_sha256': features['features_sha256']})
        for sample in manifest['samples']:
            if sample['partition'] != 'development':
                continue
            sid = sample['sample_id']
            votes = {r['reviewer']: r['labels'][sid] for r in reviews if sid in r['labels']}
            animal = reference(votes.values(), 'animal', {'animal', 'not_animal'})
            focus = reference(votes.values(), 'focus', {'severe_defocus', 'sufficient_detail'}) if animal == 'animal' else None
            rows.append({'sample_id': sid, 'group': sample['group_id'], 'reviewers': sorted(votes),
                         'animal': animal, 'focus': focus,
                         'vectors': {'animal': embedding(by_id[sid]), 'focus': detail_vector(by_id[sid])}})
    validate_samples(samples)  # Check partition and encounter boundaries across bundles too.
    if len(model_hashes) != 1:
        raise ValueError('Use features extracted with identical embedding model artifacts')
    if not any(r['reviewers'] for r in rows):
        raise ValueError('Collect at least one assistant review on a development region')
    results = []
    totals = {gate: Counter() for gate in ('animal', 'focus')}
    for row in rows:
        result = {k: row[k] for k in ('sample_id', 'group', 'reviewers')}
        for gate, counts in totals.items():
            expected = row[gate]
            predicted = predict(rows, row, gate)
            if expected is None:
                counts['no_reference'] += 1
            elif predicted is None:
                counts['abstained'] += 1
            else:
                counts['matched' if predicted == expected else 'differed'] += 1
            result[gate] = {'model_reference': expected, 'prediction': predicted}
        results.append(result)
    return {'schema': 'vireo-model-review-experiment-v1', 'method': 'leave-one-encounter-out-nearest-neighbor',
            'reference_kind': 'assistant', 'runtime_approved': False, 'inputs': sources, 'totals': totals, 'samples': results}
