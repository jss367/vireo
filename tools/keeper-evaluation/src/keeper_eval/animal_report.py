"""Compare proposals without treating missing, assistant or inconclusive reviews as truth."""
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from . import animal_check
from .manifest import consensus, digest, file_digest, read_bundle, read_reviews

POLICIES = ('center', 'padded', 'either', 'both')


def _validate_measurement(view):
    match, other = view['match'], view['other_match']
    if (not all(type(v) in (float, int) and math.isfinite(v) and abs(v) <= 1.00001 for v in (match, other))
            or match < other or (not animal_check.is_target(view) and match != other)
            or view['supported'] is not animal_check.supported(view, match, other)):
        raise ValueError('Inconsistent animal measurement')


def distinct_proposals(manifest):
    candidates = animal_check.candidates(manifest)
    # A detector can give the same pixels both an animal and a person
    # label. Counting them separately creates spurious ties and extra trials.
    boxes = {(s['source_sha256'], tuple(s['pixel_rect'])) for s in candidates}
    if len(boxes) != len(candidates):
        raise ValueError('Select only one detection per identical source and pixel rectangle')
    return candidates


def read_predictions(path, manifest):
    data = json.loads(Path(path).read_text())
    recorded = data.pop('predictions_sha256')
    if (digest(data) != recorded or data['schema'] != animal_check.SCHEMA
            or data['manifest_sha256'] != manifest['manifest_sha256'] or data['runtime_approved'] is not False
            or data['extractor_sha256'] != file_digest(animal_check.__file__)):
        raise ValueError('Predictions changed or refer to different pixels or extractor')
    candidates = distinct_proposals(manifest)
    expected = {s['sample_id']: s['assets']['region']['sha256'] for s in candidates}
    rows = {s['sample_id']: s for s in data['samples']}
    if len(rows) != len(data['samples']) or rows.keys() != expected.keys():
        raise ValueError('Predictions must cover each development and diagnostic region exactly once')
    for sid, row in rows.items():
        if row['region_sha256'] != expected[sid] or set(row['views']) != set(animal_check.VIEWS):
            raise ValueError('Expected both views of the exact selected region')
        for measurement in row['views'].values():
            _validate_measurement(measurement)
    return recorded, rows


def _rank(row, policy):
    """The two views are correlated, never two independent trials."""
    if policy == 'detector':
        return row['confidence'] if row['category'] == 'animal' else None
    center, padded = row['center'], row['padded']
    if policy == 'either':
        return (center + padded) or None
    if policy == 'both':
        return 1 if center and padded else None
    return 1 if row[policy] else None


def choose(rows, policy):
    """Compare only submitted boxes for this photo. Don't break ties on input order."""
    if policy == 'detector' and any(
        row['category'] not in ('animal', 'person', 'vehicle')
        or type(row['confidence']) not in (float, int) or not 0 <= row['confidence'] <= 1 for row in rows
    ):
        return {'sample_id': None, 'outcome': 'unavailable'}
    scores = [(_rank(row, policy), row) for row in rows]
    best = max((score for score, _ in scores if score is not None), default=None)
    winners = [r for score, r in scores if score is not None and score == best]
    if len(winners) != 1:
        return {'sample_id': None, 'outcome': 'tie' if winners else 'abstained'}
    return {'sample_id': winners[0]['sample_id'], 'outcome': winners[0]['reference']}


def _region_counts(rows, policy):
    counts = {}
    for reference in ('animal', 'not_animal', 'uncertain', 'unreviewed'):
        matching = [r for r in rows if r['reference'] == reference]
        passed = [r for r in matching if _rank(r, policy) is not None]
        counts[reference] = {
            'regions': len(matching), 'supported_regions': len(passed),
            'groups': len({r['group'] for r in matching}), 'groups_with_support': len({r['group'] for r in passed}),
        }
    return counts


def compare(rows):
    by_photo = defaultdict(list)
    for row in rows:
        by_photo[row['photo_id']].append(row)
    choices = [{policy: choose(proposals, policy) for policy in ('detector', *POLICIES)}
               for proposals in by_photo.values()]
    # Preserve both directions, including cases lost to abstention. Missing
    # judgments must not turn an apparent change into a rescue or a regression.
    transitions = {}
    for policy in POLICIES:
        counts = defaultdict(Counter)
        for photo in choices:
            counts[photo['detector']['outcome']][photo[policy]['outcome']] += 1
        transitions[policy] = dict(counts)
    return {'photos': len(choices), 'regions': len(rows), 'groups': len({r['group'] for r in rows}),
            'review_counts': dict(Counter(r['reference'] for r in rows)),
            'region_results': {policy: _region_counts(rows, policy) for policy in POLICIES},
            'photo_results': {policy: dict(Counter(p[policy]['outcome'] for p in choices))
                              for policy in ('detector', *POLICIES)},
            'from_detector_to_proposal': transitions, 'choices': choices}


def report(bundle, predictions):
    manifest = read_bundle(bundle)
    recorded, scores = read_predictions(predictions, manifest)
    reviews = read_reviews(bundle, manifest)
    proposals = animal_check.candidates(manifest)
    labels = consensus(dict(manifest, samples=proposals), reviews)
    minimum = manifest['review_protocol']['minimum_human_reviewers']
    rows = defaultdict(list)
    for sample in proposals:
        sid = sample['sample_id']
        reference = labels[sid]
        views = scores[sid]['views']
        rows[sample['partition']].append({
            'sample_id': sid, 'group': sample['group_id'], 'photo_id': sample['photo_id'],
            'category': sample.get('detector_category'), 'confidence': sample.get('detector_confidence'),
            'reference': reference['animal'] if reference['human_judgments'] >= minimum else 'unreviewed',
            'center': views['center']['supported'], 'padded': views['padded']['supported'],
        })
    return {'schema': 'vireo-animal-comparison-v1', 'runtime_approved': False,
            'manifest_sha256': manifest['manifest_sha256'], 'predictions_sha256': recorded,
            'reference_kind': 'human', 'minimum_reviewers': minimum,
            'human_judgments_sha256': digest(labels), 'comparison_sha256': file_digest(__file__),
            'partitions': {key: compare(values) for key, values in rows.items()}}
