"""Audit visible-subject framing without using reference boxes for selection."""
import json
from collections import Counter, defaultdict
from pathlib import Path

from .animal_report import choose, read_predictions
from .curate import pixel_rect
from .manifest import digest, file_digest, read_bundle

MIN_COVERAGE = .90
MIN_TIGHTNESS = .50


def _valid_rect(rect, width, height):
    return (isinstance(rect, list) and len(rect) == 4 and all(type(v) is int for v in rect)
            and 0 <= rect[0] < rect[2] <= width and 0 <= rect[1] < rect[3] <= height)


def _area(rect):
    return (rect[2] - rect[0]) * (rect[3] - rect[1])


def framing(rect, animals):
    """Measure against one animal at a time. Never merge a flock into a single target."""
    if animals is None:
        return {'outcome': 'uncertain'}
    if not animals:
        return {'outcome': 'no_subject'}

    matches = []
    for index, box in enumerate(animals):
        width = min(rect[2], box[2]) - max(rect[0], box[0])
        height = min(rect[3], box[3]) - max(rect[1], box[1])
        if width > 0 and height > 0:
            intersection = width * height
            matches.append({
                'index': index, 'coverage': intersection / _area(box), 'tightness': intersection / _area(rect),
                'iou': intersection / (_area(rect) + _area(box) - intersection),
            })
    if not matches:
        return {'outcome': 'no_overlap'}

    # A sliver touching another animal shouldn't make a single-subject box ambiguous.
    significant = [m for m in matches if max(m['coverage'], m['tightness']) >= .5]
    best = max(significant or matches, key=lambda m: (m['iou'], m['coverage']))
    result = {k: best[k] for k in ('coverage', 'tightness', 'iou')}
    if len(significant) != 1:
        return dict(result, outcome='multiple' if significant else 'incidental')

    issues = []
    if best['coverage'] < MIN_COVERAGE:
        issues.append('partial')
    if best['tightness'] < MIN_TIGHTNESS:
        issues.append('loose')
    return dict(result, subject=best['index'], outcome='_and_'.join(issues) or 'fits')


def _references(manifest, data, development):
    if (data['schema'] != 'vireo-animal-references-v1' or data['manifest_sha256'] != manifest['manifest_sha256']
            or data['reference_kind'] not in ('human', 'assistant') or not isinstance(data['photos'], list)):
        raise ValueError('Expected framing references for this frozen bundle with a declared reviewer kind')
    references = {}
    for entry in data['photos']:
        anchor = development.get(entry['sample_id'])
        if anchor is None or anchor['photo_id'] in references:
            raise ValueError('Supply at most one reference per development photo, using any of its sample IDs')
        boxes = entry['boxes']
        if boxes is not None and (not isinstance(boxes, list)
                                  or not all(_valid_rect(b, *anchor['decoded_dimensions']) for b in boxes)
                                  or len({tuple(b) for b in boxes}) != len(boxes)):
            raise ValueError('Expected distinct in-frame reference rectangles in native pixels')
        references[anchor['photo_id']] = boxes
    return references


def selections(rows, max_detector_confidence=1.0):
    """Only replace an unsupported detector winner with a unique supported alternative."""
    detector = choose(rows, 'detector')
    either = choose(rows, 'either')
    sid = detector['sample_id']
    winner = next((r for r in rows if r['sample_id'] == sid), None)
    if winner is None:
        reason = 'detector_' + detector['outcome']
    elif winner['center'] or winner['padded']:
        reason = 'detector_supported'
    elif winner['confidence'] > max_detector_confidence:
        reason = 'detector_above_limit'
    elif either['sample_id'] is None:
        reason = 'alternative_' + either['outcome']
    else:
        reason = 'switched'
    return {'detector': sid, 'either': either['sample_id'], 'reason': reason,
            'conditional': either['sample_id'] if reason == 'switched' else sid}


def report(bundle, predictions, references, *, max_detector_confidence=1.0):
    if type(max_detector_confidence) not in (int, float) or not 0 <= max_detector_confidence <= 1:
        raise ValueError('Maximum detector confidence must be between zero and one')
    manifest = read_bundle(bundle)
    recorded, scores = read_predictions(predictions, manifest)
    development = {s['sample_id']: s for s in manifest['samples'] if s['partition'] == 'development'}
    if not development:
        raise ValueError('No development photos')
    data = json.loads(Path(references).read_text())
    by_photo = _references(manifest, data, development)

    groups = defaultdict(list)
    for sid, sample in development.items():
        views = scores[sid]['views']
        groups[sample['photo_id']].append({
            'sample_id': sid, 'category': sample.get('detector_category'), 'confidence': sample.get('detector_confidence'),
            'center': views['center']['supported'], 'padded': views['padded']['supported'], 'reference': 'unreviewed',
        })

    photos = []
    transitions = defaultdict(Counter)
    for photo, rows in groups.items():
        choices = selections(rows, max_detector_confidence)
        measurements = {}
        first = development[rows[0]['sample_id']]
        for row in rows:
            sid = row['sample_id']
            sample = development[sid]
            source = sample['assets']['source']
            if (sample['source_sha256'] != first['source_sha256']
                    or source['sha256'] != first['assets']['source']['sha256']
                    or [source['width'], source['height']] != first['decoded_dimensions']
                    or sample['decoded_dimensions'] != first['decoded_dimensions']
                    or sample['pixel_rect'] != pixel_rect(sample['box'], *first['decoded_dimensions'])):
                raise ValueError('All proposals for a photo must use the recorded geometry of one native frame')
            measurements[sid] = (framing(sample['pixel_rect'], by_photo[photo]) if photo in by_photo
                                 else {'outcome': 'unreviewed'})

        before = measurements.get(choices['detector'], {'outcome': 'no_selection'})
        after = measurements.get(choices['conditional'], {'outcome': 'no_selection'})
        changed_subject = None
        if choices['reason'] == 'switched':
            transitions[before['outcome']][after['outcome']] += 1
            if 'subject' in before and 'subject' in after:
                changed_subject = before['subject'] != after['subject']
        photos.append(dict(choices, changed_subject=changed_subject, regions=measurements))

    return {
        'schema': 'vireo-animal-coverage-v1', 'runtime_approved': False, 'partition': 'development',
        'manifest_sha256': manifest['manifest_sha256'], 'predictions_sha256': recorded,
        'references_sha256': digest(data), 'reference_kind': data['reference_kind'],
        'comparison_sha256': file_digest(__file__), 'min_coverage': MIN_COVERAGE, 'min_tightness': MIN_TIGHTNESS,
        'max_detector_confidence': max_detector_confidence, 'referenced_photos': len(by_photo),
        'selection_counts': dict(Counter(p['reason'] for p in photos)),
        'switch_transitions': dict(transitions), 'photos': photos,
    }
