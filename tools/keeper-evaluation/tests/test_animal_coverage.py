import itertools

import pytest

from keeper_eval.animal_coverage import framing, report, selections


@pytest.mark.parametrize(('crop', 'expected', 'coverage', 'tightness'), [
    ([0, 0, 100, 100], 'fits', 1, 1),
    ([0, 0, 90, 100], 'fits', .90, 1),
    ([0, 0, 89, 100], 'partial', .89, 1),
    ([0, 0, 200, 100], 'fits', 1, .50),
    ([0, 0, 250, 100], 'loose', 1, .40),
    # An insect can be recognizable despite missing the head and filling little of a crop.
    ([28, 0, 188, 100], 'partial_and_loose', .72, .45),
    ([95, 0, 195, 100], 'incidental', .05, .05),
])
def test_framing_measures_both_directions(crop, expected, coverage, tightness):
    result = framing(crop, [[0, 0, 100, 100]])
    assert result['outcome'] == expected
    assert result['coverage'] == pytest.approx(coverage)
    assert result['tightness'] == pytest.approx(tightness)
    assert result['iou'] == pytest.approx(1 / (1 / coverage + 1 / tightness - 1))


def test_wide_dock_with_two_ducks_is_not_a_single_well_framed_subject():
    ducks = [[0, 10, 20, 35], [40, 10, 60, 35]]
    for order in (ducks, ducks[::-1]):
        wide = framing([0, 0, 100, 100], order)
        assert wide == {'outcome': 'multiple', 'coverage': 1, 'tightness': .05, 'iou': .05}
        assert framing(ducks[0], order)['subject'] == order.index(ducks[0])
        assert framing([0, 10, 41, 35], order)['outcome'] == 'loose'
        assert framing([20, 10, 40, 35], order) == {'outcome': 'no_overlap'}


@pytest.mark.parametrize(('boxes', 'outcome'), [(None, 'uncertain'), ([], 'no_subject')])
def test_ambiguous_frames_are_distinct_from_empty_ones(boxes, outcome):
    assert framing([0, 0, 80, 60], boxes) == {'outcome': outcome}


def candidate(sid, views, confidence, category='animal'):
    return dict(sample_id=sid, center=views >= 1, padded=views == 2, confidence=confidence,
                category=category, reference='unreviewed')


@pytest.mark.parametrize(('first', 'second', 'third', 'expected', 'reason'), [
    (0, 2, 1, 'b', 'switched'),
    (0, 0, 1, 'c', 'switched'),
    (1, 2, 0, 'a', 'detector_supported'),
    (0, 1, 1, 'a', 'alternative_tie'),
    (0, 0, 0, 'a', 'alternative_abstained'),
])
def test_conditional_changes_only_unsupported_winners_with_a_unique_alternative(first, second, third, expected, reason):
    rows = [candidate('a', first, .9), candidate('b', second, .3, 'person'), candidate('c', third, .2)]
    for perm in itertools.permutations(rows):
        result = selections(perm)
        assert result['detector'] == 'a'
        assert result['conditional'] == expected
        assert result['reason'] == reason


@pytest.mark.parametrize(('category', 'confidence', 'reason'), [
    ('animal', .9, 'detector_tie'), ('animal', None, 'detector_unavailable'), ('vehicle', .1, 'detector_abstained'),
])
def test_no_automatic_selection_without_unique_detector_choice(category, confidence, reason):
    result = selections([candidate('a', 0, .9, category), candidate('b', 2, confidence, category)])
    assert result == {'conditional': None, 'detector': None, 'either': 'b', 'reason': reason}


def test_optional_detector_limit_is_inclusive_and_does_not_change_the_raw_candidate():
    rows = [candidate('a', 0, .4), candidate('b', 2, .3)]
    assert selections(rows, .4)['conditional'] == 'b'
    assert selections(rows, .39) == {
        'conditional': 'a', 'detector': 'a', 'either': 'b', 'reason': 'detector_above_limit',
    }


@pytest.mark.parametrize('limit', [-1, 1.1, True, float('nan'), float('inf')])
def test_bad_limit_rejected_before_reading_pixels(limit):
    with pytest.raises(ValueError, match='confidence'):
        report(None, None, None, max_detector_confidence=limit)
