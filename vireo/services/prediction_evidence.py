"""Review evidence: relative scores never become a correctness probability."""

from __future__ import annotations

import functools
from collections import Counter
from collections.abc import Callable, Iterable
from functools import partial
from typing import TYPE_CHECKING
from urllib.parse import quote_plus

import match_confidence
import nearby_species
from location_cells import is_coordinate_pair
from repositories.location_picks import picks_in_force
from repositories.repeated_background import weak_match
from services import location_picks, species_consensus
from services.service_types import JsonDict
from services.species_locations import NearbySpecies
from species_identity import SpeciesResolver
from species_memberships import subject_is_whole_frame

if TYPE_CHECKING:
    from db import Database

DECISIONS = frozenset({'unreviewed', 'not_enough_evidence', 'invalid_subject', 'subject_valid'})


#: Where a photo's position came from (``db.locations.get_effective``'s ``source``).
_POSITION_SOURCES = {
    'reviewed_gps': 'Reviewed GPS',
    'exif': 'Catalog GPS (camera metadata or manual assignment)',
    'keyword': 'Location keyword',
}


#: Why a guess for the full picture waits for a look, however high its score.
WHOLE_FRAME_REASON = (
    'Whole-frame guess, with no located animal behind it. The name may come from the scenery'
)


def geographic_context(
    position: JsonDict | None, prediction: JsonDict, nearby: JsonDict | None = None,
) -> JsonDict:
    """Where the photo was taken and whether its species is recorded near there.

    ``position`` is the photo's effective position and ``nearby`` the stored
    answer for this prediction (``services.species_locations.NearbySpecies``);
    without one the state is ``unknown`` because nothing was looked up. With
    the checks off the answer says so, whether or not the photo has a position. The
    result is context: ``not_recorded_nearby`` never excludes a species, and
    no caller may order, hide, relabel or accept a prediction by it. It has
    two effects, both elsewhere: ``_review_reasons`` gives a pending
    prediction in that state a review reason, and a location pick
    (``services.location_picks``) may show another model's listed guess for
    the region on Highlights, which ``_LocationPicks`` reports here.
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
    full_image = subject_is_whole_frame(prediction)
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
    if labels := evidence.get('conflicting_labels'):
        reasons.append(f"Possible background. Nearby photos give conflicting guesses for this area "
                       f"({', '.join(labels)}). Check the region before identifying it.")
        if count := evidence.get('nearby_dismissals'):
            reasons.append(f'Overlapping boxes in {count} other photos were marked “Not an animal”.')
    if evidence.get('consensus', {}).get('state') == 'uncertain':
        reasons.append('Combined evidence is uncertain')
    if evidence['disagreement']:
        reasons.append('Models propose different species for this region')
    if prediction.get('effective_category') == 'disagreement':
        reasons.append('Prediction conflicts with current species keywords')
    if decision != 'subject_valid':
        score = prediction.get('detector_confidence')
        category = evidence['subject']['category']
        if subject_is_whole_frame(prediction):
            reasons.append(WHOLE_FRAME_REASON)
        elif score is None or score < 0.5:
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
    # Only a prediction still waiting for a decision: an accepted or rejected
    # one has had its look, and an alternative is not a card of its own.
    if prediction.get('status') == 'pending' and evidence['geography']['state'] == nearby_species.NOT_RECORDED:
        reasons.append(nearby_species.NOT_RECORDED_REASON)
    return reasons


def _candidate_geography(nearby: NearbySpecies, candidate: JsonDict) -> JsonDict:
    """One model's candidate read against the stored lists, in brief.

    The state, the observation count of a recorded species, the reason for
    an unknown one, and the few words Review shows beside the species.
    """
    result = nearby.result(candidate)
    if result is None:
        return {'state': nearby_species.UNKNOWN, 'reason': 'no_location'}
    state = result['state']
    if state == nearby_species.UNKNOWN:
        return {'state': state, 'reason': result.get('reason')}
    brief: JsonDict = {'state': state}
    if state == nearby_species.RECORDED:
        brief['observation_count'] = result['observation_count']
        brief['matched_by'] = result['matched_by']
    brief['summary'] = nearby_species.summarize(
        state, brief.get('observation_count'), for_species=brief.get('matched_by') == 'species',
    )
    return brief


def _location_comparison(
    candidates: list[JsonDict], keys: list[str], ending: Callable[[], str | None] = lambda: None,
) -> JsonDict | None:
    """What the stored lists say when the models of a region name different species.

    ``candidates`` are the region's ``model_candidates`` and ``keys`` their
    species identities. There is a comparison only when one species is
    recorded nearby and a different one is not. Models that name one species
    share an entry, in the order the candidates are listed. Only a comparison
    needs to look up the outcome of a location pick.
    """
    grouped: dict[tuple[str, str], JsonDict] = {}
    for candidate, key in zip(candidates, keys, strict=True):
        geography = candidate['geography']
        entry = grouped.setdefault((key, geography['state']), {
            'species': candidate['species'], 'models': [], 'state': geography['state'],
            'observation_count': geography.get('observation_count'),
            'for_species': geography.get('matched_by') == 'species',
        })
        entry['models'].append(candidate['model'])
    recorded = {key for key, state in grouped if state == nearby_species.RECORDED}
    absent = {key for key, state in grouped if state == nearby_species.NOT_RECORDED}
    if not recorded or not absent or len(recorded | absent) < 2:
        return None
    sentence = nearby_species.explain_comparison([nearby_species.Candidate(
        f"{entry['species']} ({', '.join(entry['models'])})", entry['state'],
        entry['observation_count'], entry['for_species'],
    ) for entry in grouped.values()], ending())

    def named(state: str) -> list[JsonDict]:
        return [
            {'species': entry['species'], 'models': entry['models'], **(
                {'observation_count': entry['observation_count']} if state == nearby_species.RECORDED else {}
            )} for entry in grouped.values() if entry['state'] == state
        ]

    return {
        'sentence': sentence, 'recorded': named(nearby_species.RECORDED),
        'not_recorded': named(nearby_species.NOT_RECORDED), 'unknown': named(nearby_species.UNKNOWN),
    }


def _region_candidates(
    candidates: Iterable[JsonDict], nearby: NearbySpecies, resolver: SpeciesResolver,
    ending: Callable[[], str | None],
) -> tuple[list[JsonDict], bool, JsonDict | None]:
    """A region's ``model_candidates``, whether they disagree, and their location comparison."""
    rows = list(candidates)
    keys = [resolver.prediction(row).key for row in rows]
    model_candidates = [{
        'model': row['model'], 'species': row['species'], 'relative_score': row['confidence'],
        'geography': _candidate_geography(nearby, row),
    } for row in rows]
    return model_candidates, len(set(keys)) > 1, _location_comparison(model_candidates, keys, ending)


class _LocationPicks:
    """What location picks did with a page's regions (``services.location_picks``).

    ``stored`` holds the picks in force for the regions shown; it is empty
    with either setting off. Nothing is decided here: a pick is stored by a
    Process run or a classify job. Whether the score floor withholds a pick
    is read only when a region with a comparison has no stored pick, once for
    the page, from the page's own positions and lists.
    """

    def __init__(
        self, db: Database, predictions: list[JsonDict], config: JsonDict,
        nearby: NearbySpecies, resolver: SpeciesResolver,
    ) -> None:
        self._db, self._config, self._nearby, self._resolver = db, config, nearby, resolver
        self.stored: dict[int, JsonDict] = {}
        self._withheld: dict[int, JsonDict] | None = None
        self._undecided: set[int] = set()
        if not picks_in_force(config):
            self._withheld = {}
            return
        shown = {prediction['detection_id'] for prediction in predictions}
        self.stored = db.location_picks.for_detections(db.catalog_key, shown)
        self._undecided = {p['photo_id'] for p in predictions if p['detection_id'] not in self.stored}

    def ending(self, detection_id: int) -> str | None:
        """Describe a stored or withheld pick, if any."""
        pick = self.stored.get(detection_id)
        if pick is not None:
            return nearby_species.comparison_pick_sentence(pick['species'], pick['displaced_species'])
        if self._withheld is None:
            self._withheld = location_picks.assess(
                self._db, self._undecided, self._config, self._nearby, self._resolver,
            )
        held = self._withheld.get(detection_id)
        if held is not None:
            return nearby_species.comparison_withheld_sentence(
                held['chosen'], held['displaced'].species, held['min_score'],
            )
        return None

    def evidence(self, prediction: JsonDict) -> JsonDict | None:
        """``evidence['location_pick']`` for the two predictions of a pick in force, else None.

        ``role`` is ``chosen`` for the guess Highlights shows and
        ``displaced`` for the higher-scored one it replaced; both carry the
        same sentence and the two guesses.
        """
        pick = self.stored.get(prediction['detection_id'])
        if pick is None or prediction['id'] not in (pick['prediction_id'], pick['displaced_prediction_id']):
            return None
        chosen = nearby_species.PickGuess(pick['species'], pick['model'], pick['confidence'] or 0.0)
        displaced = nearby_species.PickGuess(
            pick['displaced_species'], pick['displaced_model'], pick['displaced_confidence'] or 0.0,
        )
        return {
            'role': 'chosen' if prediction['id'] == pick['prediction_id'] else 'displaced',
            'label': nearby_species.PICK_LABEL,
            'explanation': nearby_species.explain_pick(chosen, displaced),
            'chosen': {'species': chosen.species, 'model': chosen.model, 'relative_score': chosen.score},
            'displaced': {
                'species': displaced.species, 'model': displaced.model, 'relative_score': displaced.score,
            },
        }


def _top_candidates(siblings: list[JsonDict]) -> dict[int, dict[str, JsonDict]]:
    """Each model's top raw candidate per detection.

    The comparison is made on the SAME detection: two animals in one photo
    do not establish cross-model disagreement.
    """
    tops: dict[int, dict[str, JsonDict]] = {}
    for sibling in siblings:
        model = sibling['model']
        models = tops.setdefault(sibling['detection_id'], {})
        if model not in models or (sibling.get('confidence') or 0) > (models[model].get('confidence') or 0):
            models[model] = sibling
    return tops


def _region_conflicts(db: Database, tops: dict[int, dict[str, JsonDict]],
                      contexts: dict[int, JsonDict]) -> dict[int, JsonDict]:
    """Use the Highlights page's decision, even on a filtered Review card."""
    counts = Counter(next(iter(models.values()))['photo_id'] for models in tops.values())
    ids = {r['photo_id'] for models in tops.values() for r in models.values()
           if counts[r['photo_id']] > 1 and weak_match(contexts.get(r['id'], {}))}
    if not ids:
        return {}
    rows = db.predictions.top_unrejected_by_detection(ids)
    subjects = db.species_curation.highlight_subjects(rows)
    return {s['detection_id']: s for group in subjects.values() for s in group if s.get('conflicting_labels')}


def attach_prediction_evidence(db: Database, predictions: list[JsonDict], config: JsonDict) -> None:
    """Batch subject evidence and cross-model names, independent of row filters."""
    if not predictions:
        return
    siblings = [dict(row) for row in db.predictions.get_rows(
        photo_ids=list({p['photo_id'] for p in predictions}),
    )]
    resolver = SpeciesResolver(db=db)
    tops = _top_candidates(siblings)
    ids = {p["id"] for p in predictions}
    ids.update(row["id"] for candidates in tops.values() for row in candidates.values())
    contexts = db.predictions.evidence_context(ids)
    shown = {prediction['detection_id'] for prediction in predictions}
    # One read of the photos' positions and stored lists for the whole page.
    # The other models' candidates for the page's regions are on the same
    # photos, so they add no read of positions or of the lists' states.
    nearby = NearbySpecies(db, [
        *predictions, *(row for detection in shown for row in tops.get(detection, {}).values()),
    ], config, resolver)
    picks = _LocationPicks(db, predictions, config, nearby, resolver)
    conflicts = _region_conflicts(db, tops, contexts)
    combined = species_consensus.suggestions(db, tops, contexts, resolver, nearby, config, _top_candidates)
    # A region's candidates are the same for every row of it, so they are read once.
    regions: dict[int, tuple[list[JsonDict], bool, JsonDict | None]] = {}
    for prediction in predictions:
        context = contexts.get(prediction['id'], {})
        detection = prediction['detection_id']
        if detection not in regions:
            regions[detection] = _region_candidates(
                tops.get(detection, {}).values(), nearby, resolver, partial(picks.ending, detection),
            )
        model_candidates, disagreement, comparison = regions[detection]
        evidence = {
            'score': {
                'model': prediction['model'], 'kind': 'candidate_relative_softmax',
                'value': prediction.get('confidence'), 'label_count': context.get('label_count'),
                'raw_value': prediction.get('match_score'), 'raw_kind': context.get('score_kind'),
                'calibrated_correctness': False,
                'explanation': 'Softmax share within this model’s candidate list; not a probability of correct identification. Scores from different models or label lists are not directly comparable.',
            },
            'subject': _subject_context(prediction, context),
            'disagreement': disagreement,
            'model_candidates': model_candidates,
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
                nearby.result(prediction),
            ),
        }
        if detection in conflicts:
            evidence['conflicting_labels'] = conflicts[detection]['conflicting_labels']
            evidence['nearby_dismissals'] = conflicts[detection]['nearby_dismissals']
        elif detection in combined:
            evidence['consensus'] = combined[detection]
        if comparison is not None:
            evidence['location_comparison'] = comparison
        if (pick := picks.evidence(prediction)) is not None:
            evidence['location_pick'] = pick
        evidence['reasons'] = _review_reasons(prediction, evidence)
        prediction['evidence'] = evidence
