"""Review evidence: relative scores never become a correctness probability."""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING
from urllib.parse import quote_plus

import match_confidence
import nearby_species
from location_cells import is_coordinate_pair
from services.service_types import JsonDict
from services.species_locations import NearbySpecies
from species_identity import SpeciesResolver

if TYPE_CHECKING:
    from db import Database

DECISIONS = frozenset({'unreviewed', 'not_enough_evidence', 'invalid_subject', 'subject_valid'})


#: Where a photo's position came from (``db.locations.get_effective``'s ``source``).
_POSITION_SOURCES = {
    'reviewed_gps': 'Reviewed GPS',
    'exif': 'Catalog GPS (camera metadata or manual assignment)',
    'keyword': 'Location keyword',
}


def geographic_context(
    position: JsonDict | None, prediction: JsonDict, nearby: JsonDict | None = None,
) -> JsonDict:
    """Where the photo was taken and whether its species is recorded near there.

    ``position`` is the photo's effective position and ``nearby`` the stored
    answer for this prediction (``services.species_locations.NearbySpecies``);
    without one the state is ``unknown`` because nothing was looked up. With
    the checks off the answer says so, whether or not the photo has a position. The
    result is context: ``not_recorded_nearby`` never excludes a species, and
    no caller may order, hide or accept a prediction by it.
    """
    lat, lon = (position or {}).get('latitude'), (position or {}).get('longitude')
    if position is None or not is_coordinate_pair(lat, lon):
        if nearby is not None and nearby.get('reason') == 'checks_off':
            return dict(nearby)
        return {
            'state': nearby_species.UNKNOWN, 'reason': 'no_location',
            'explanation': nearby_species.explain_unknown('no_location'),
        }
    name = prediction.get('scientific_name') or prediction.get('species')
    source = _POSITION_SOURCES.get(position.get('source') or 'exif', _POSITION_SOURCES['exif'])
    if position.get('source') == 'keyword' and position.get('keyword_location_name'):
        source = f"{source} “{position['keyword_location_name']}”"
    looked_up = nearby if nearby is not None else {
        'state': nearby_species.UNKNOWN, 'reason': 'not_checked',
        'explanation': nearby_species.explain_unknown('not_checked'),
    }
    return {
        **looked_up, 'latitude': lat, 'longitude': lon, 'source': source,
        'observations_url': _observations_url(lat, lon, name),
    }


def _observations_url(lat: object, lon: object, name: object) -> str:
    """Nearby iNaturalist observations of ``name``, within 50 km.

    Review builds one link per prediction row with catalog GPS. A number
    needs no quoting and a queue repeats a few thousand names, so only each
    distinct name is encoded.
    """
    url = f'https://www.inaturalist.org/observations?lat={lat}&lng={lon}&radius=50'
    return url + '&taxon_name=' + _quoted_name(str(name)) if name else url


@functools.lru_cache(maxsize=8192)
def _quoted_name(name: str) -> str:
    return quote_plus(name)


def _subject_context(prediction: JsonDict, context: JsonDict) -> JsonDict:
    full_image = prediction.get('detector_model') == 'full-image'
    return {
        'decision': context.get('decision', 'unreviewed'),
        'revision': context.get('revision', 0),
        'detector_model': prediction.get('detector_model'),
        'detector_score': prediction.get('detector_confidence'),
        'category': context.get('subject_category'),
        'explanation': (
            'Full-image classification: no localized animal evidence.' if full_image else
            'Detector score measures proposed region strength, not species correctness or proof of an animal.'
        ),
    }


def _review_reasons(prediction: JsonDict, evidence: JsonDict) -> list[str]:
    reasons = []
    decision = evidence['subject']['decision']
    if decision == 'not_enough_evidence':
        reasons.append('Not enough evidence — revisit identification')
    if decision == 'invalid_subject':
        reasons.append('Reviewer marked region as not an identifiable animal')
    if evidence['disagreement']:
        reasons.append('Models propose different species for this region')
    if prediction.get('effective_category') == 'disagreement':
        reasons.append('Prediction conflicts with current species keywords')
    if decision != 'subject_valid':
        score = prediction.get('detector_confidence')
        category = evidence['subject']['category']
        if prediction.get('detector_model') == 'full-image' or score is None or score < 0.5:
            reasons.append('Subject region needs inspection')
        elif category and str(category).lower() not in ('animal', 'bird', '1'):
            reasons.append('Detector did not label this region as an animal')
    if evidence['match']['state'] == match_confidence.UNLISTED:
        reasons.append('Best raw match is below this model’s configured match threshold')
    if evidence['background']['state'] == match_confidence.BACKGROUND:
        prompt = evidence['background'].get('background_prompt') or 'background'
        reasons.append(f'Region matches background (“{prompt}”) about as well as any listed species')
    if prediction.get('status') == 'pending' and (prediction.get('confidence') or 0) >= 0.95:
        reasons.append('High relative score — audit for a possible high-score error')
    return reasons


def attach_prediction_evidence(db: Database, predictions: list[JsonDict], config: JsonDict) -> None:
    """Batch subject evidence and cross-model names, independent of row filters."""
    if not predictions:
        return
    siblings = [dict(row) for row in db.predictions.get_rows(
        photo_ids=list({p['photo_id'] for p in predictions}),
    )]
    contexts = db.predictions.evidence_context([p['id'] for p in predictions])
    resolver = SpeciesResolver(db=db)
    # One read of the photos' positions and stored lists for the whole page.
    nearby = NearbySpecies(db, (p['photo_id'] for p in predictions), config)
    # Compare each model's top raw candidate on the SAME detection. Two
    # animals in one photo do not establish cross-model disagreement.
    tops: dict[int, dict[str, JsonDict]] = {}
    for sibling in siblings:
        model = sibling['model']
        models = tops.setdefault(sibling['detection_id'], {})
        if model not in models or (sibling.get('confidence') or 0) > (models[model].get('confidence') or 0):
            models[model] = sibling
    for prediction in predictions:
        context = contexts.get(prediction['id'], {})
        candidates = list(tops.get(prediction['detection_id'], {}).values())
        identities = {resolver.prediction(p).key for p in candidates}
        evidence = {
            'score': {
                'model': prediction['model'], 'kind': 'candidate_relative_softmax',
                'value': prediction.get('confidence'), 'label_count': context.get('label_count'),
                'raw_value': prediction.get('match_score'), 'raw_kind': context.get('score_kind'),
                'calibrated_correctness': False,
                'explanation': 'Softmax share within this model’s candidate list; not a probability of correct identification. Scores from different models or label lists are not directly comparable.',
            },
            'subject': _subject_context(prediction, context),
            'disagreement': len(identities) > 1,
            'model_candidates': [{
                'model': p['model'], 'species': p['species'],
                'relative_score': p['confidence'],
            } for p in candidates],
            'match': match_confidence.assess(
                prediction['model'], context.get('score_kind'),
                context.get('max_match_score'), context.get('match_margin'), config,
            ),
            'background': match_confidence.assess_background(
                context.get('score_kind'), context.get('max_match_score'),
                context.get('background_score'), context.get('background_prompt'),
                detector_confidence=prediction.get('detector_confidence'),
                whole_frame=prediction.get('detector_model') == 'full-image',
            ),
            'geography': geographic_context(
                nearby.position(prediction['photo_id']), prediction,
                nearby.result(prediction['photo_id'], prediction, resolver),
            ),
        }
        evidence['reasons'] = _review_reasons(prediction, evidence)
        prediction['evidence'] = evidence
