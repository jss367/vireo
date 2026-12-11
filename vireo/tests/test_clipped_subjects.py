"""Whole-animal boxes from crop views that cut the animal (``clipped_subjects``)."""

import pytest
from clipped_subjects import (
    Extent,
    Seed,
    cut_sides,
    fits,
    refine_window,
    seeds_to_refine,
    usable_seed,
    whole_subjects,
)


def _box(x1, y1, x2, y2):
    return {"x": x1, "y": y1, "w": x2 - x1, "h": y2 - y1}


def _det(x1, y1, x2, y2, confidence, category="animal"):
    return {"box": _box(x1, y1, x2, y2), "confidence": confidence, "category": category}


# A kiskadee's head and shoulders seen by a focus crop narrower and shorter
# than the bird: the crop's left, right and bottom edges cut the box, and only
# the top edge (the crown) is a real edge of the bird.
HEAD_VIEW = Seed(_det(.42, .44, .58, .63, .79), frozenset({"left", "right", "bottom"}))
# The whole bird, drawn weakly by the detector in two different windows.
WHOLE_BIRD = _box(.28, .45, .54, .84)


def test_cut_sides_ignores_crop_edges_on_the_frame_border():
    box = _box(0.0, 0.2, 1.0, 0.6)
    assert cut_sides(box, (100, 0, 300, 200), 400, 200, .01) == {"left", "right"}
    assert cut_sides(box, (0, 0, 300, 200), 400, 200, .01) == {"right"}
    assert cut_sides(box, (0, 0, 400, 200), 400, 200, .01) == frozenset()


@pytest.mark.parametrize(("cut", "usable"), [
    ({"bottom"}, True),
    ({"right", "bottom"}, True),
    ({"left", "right", "bottom"}, True),
    ({"left", "right"}, False),
    ({"top", "bottom"}, False),
    ({"left", "top", "right", "bottom"}, False),
    (set(), False),
])
def test_a_seed_needs_a_real_edge_on_some_side(cut, usable):
    assert usable_seed(frozenset(cut)) is usable


def test_the_whole_bird_fits_a_head_view_that_overshot_the_bird_to_the_crop_edge():
    # The head view ran to the crop's right edge at .58 although the bird
    # ends at .54: a cut edge only says the box reached the crop.
    assert fits(HEAD_VIEW, WHOLE_BIRD)


def test_an_extent_that_moves_a_real_edge_does_not_fit():
    lower = _box(.28, .55, .54, .90)  # crown .11 below the seed's real top edge
    assert not fits(HEAD_VIEW, lower)


def test_a_head_box_inside_every_cut_edge_is_not_the_whole_animal():
    thrush_head_view = Seed(_det(.51, .12, .68, .36, .78), frozenset({"bottom"}))
    head_alone = _box(.52, .12, .66, .28)  # ends above the cut bottom edge
    head_to_the_edge = _box(.52, .12, .66, .37)  # stops at the cut bottom edge
    whole_thrush = _box(.50, .11, .68, .81)
    assert not fits(thrush_head_view, head_alone)
    assert not fits(thrush_head_view, head_to_the_edge)
    assert fits(thrush_head_view, whole_thrush)


def test_scenery_sized_extents_never_fit():
    assert not fits(HEAD_VIEW, _box(.0, .44, .95, 1.0))


def test_the_outline_several_windows_drew_beats_a_stronger_stray_box():
    stray = _box(.24, .44, .89, 1.0)  # bird plus branch, one window only
    extents = [
        Extent({"box": stray, "confidence": .08, "category": "person"}, 1),
        Extent({"box": WHOLE_BIRD, "confidence": .03, "category": "person"}, 2),
        Extent({"box": _box(.28, .44, .54, .85), "confidence": .02, "category": "animal"}, 3),
    ]
    [found] = whole_subjects([HEAD_VIEW], extents)
    assert found["box"] == pytest.approx(WHOLE_BIRD)
    # The seed said an animal is here and how sure the detector was.
    assert found["confidence"] == pytest.approx(.79)
    assert found["category"] == "animal"


def test_extents_alone_never_make_a_detection():
    extents = [Extent({"box": WHOLE_BIRD, "confidence": .03, "category": "animal"}, 1)]
    assert whole_subjects([], extents) == []


def test_a_seed_with_nothing_that_fits_adds_nothing():
    extents = [Extent({"box": _box(.7, .1, .9, .3), "confidence": .4, "category": "animal"}, 1)]
    assert whole_subjects([HEAD_VIEW], extents) == []


def test_refine_window_grows_past_cut_sides_only():
    left, top, right, bottom = refine_window(HEAD_VIEW, 1000, 1000)
    # Cut left/right/bottom grow by two seed sizes; the real top keeps a margin.
    assert (left, right) == (100, 900)
    assert top == round((.44 - .25 * .19) * 1000)
    assert bottom == 1000


def test_seeds_to_refine_keeps_one_seed_per_subject():
    weaker_same_bird = Seed(_det(.43, .44, .58, .60, .6), frozenset({"bottom"}))
    other_bird = Seed(_det(.05, .05, .15, .2, .7), frozenset({"right"}))
    chosen = seeds_to_refine([weaker_same_bird, HEAD_VIEW, other_bird])
    assert chosen == [HEAD_VIEW, other_bird]
