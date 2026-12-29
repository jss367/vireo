"""The subject-trust and crop rules behind suggested edits."""

import edit_suggestion_rules as rules
import pytest
from edit_suggestion_rules import Evidence, decide_subject, faint_and_off_focus, propose_crop
from focus_point import FocusArea

FRAME = (6000, 4000)


def _region(region_id, x, y, w, h):
    return {"id": region_id, "box_x": x, "box_y": y, "box_w": w, "box_h": h}


BIRD = _region(1, .4, .4, .2, .2)


def test_no_region_keeps_the_frame_and_says_so():
    plan = decide_subject(Evidence())
    assert plan.box is None and not plan.single and plan.note == rules.NOTE_NO_SUBJECT


def test_a_trusted_single_region_is_framed_and_metered():
    plan = decide_subject(Evidence(regions=(BIRD,)))
    assert plan.single and plan.note is None
    assert plan.box == pytest.approx({"x": .4, "y": .4, "w": .2, "h": .2})


@pytest.mark.parametrize("evidence, note", [
    (Evidence(regions=(BIRD,), background_like=frozenset({1})), rules.NOTE_UNCERTAIN),
    (Evidence(regions=(BIRD,), nested_focus=True), rules.NOTE_UNCERTAIN),
    (Evidence(regions=(BIRD,), far_from_focus=True), rules.NOTE_FAR_FROM_FOCUS),
    # A leaf the classifier called a butterfly on a photo tagged as a bird.
    (Evidence(regions=(BIRD,), species_count=1, confirmed_class="Aves", predicted_class="Insecta"),
     rules.NOTE_WRONG_ANIMAL),
    (Evidence(regions=(BIRD,), species_count=1, confirmed_class="Aves"), rules.NOTE_WRONG_ANIMAL),
    (Evidence(regions=(BIRD,), species_count=2), rules.NOTE_SEVERAL_SPECIES),
    (Evidence(regions=(_region(1, 0, 0, 1, .9),)), rules.NOTE_FILLS_FRAME),
])
def test_doubtful_subjects_keep_the_full_frame(evidence, note):
    plan = decide_subject(evidence)
    assert plan.box is None and not plan.single and plan.note == note


@pytest.mark.parametrize("confidence, focus, doubtful", [
    # A firecrest: the blurred patch above it was detected, the camera focused beside the bird.
    (.37, FocusArea(.531, .447, .035, .059), True),
    (None, FocusArea(.531, .447, .035, .059), True),
    (.5, FocusArea(.531, .447, .035, .059), False),   # a detection this sure stands on its own
    (.37, FocusArea(.531, .40, .035, .059), False),   # near enough for a hunting focus point
    (.37, None, False),                                # the camera recorded no focus point
])
def test_a_faint_region_is_doubted_when_the_camera_focused_elsewhere(confidence, focus, doubtful):
    region = {**_region(1, .493, .176, .055, .112), "detector_confidence": confidence}
    assert faint_and_off_focus(region, focus) is doubtful


def test_the_wrong_species_of_the_right_class_is_still_trusted():
    plan = decide_subject(Evidence(
        regions=(BIRD,), species_count=1, confirmed_class="Mammalia", predicted_class="mammalia",
    ))
    assert plan.single and plan.note is None


def test_a_region_the_reviewer_chose_is_trusted_over_the_classifier():
    plan = decide_subject(Evidence(
        regions=(BIRD,), primary_chosen=True, background_like=frozenset({1}), nested_focus=True,
        far_from_focus=True, species_count=1, confirmed_class="Aves", predicted_class="Insecta",
    ))
    assert plan.single and plan.note is None


def test_two_animals_of_similar_size_are_framed_together():
    second = _region(2, .62, .42, .18, .18)
    plan = decide_subject(Evidence(regions=(BIRD, second)))
    assert not plan.single
    assert plan.box == pytest.approx({"x": .4, "y": .4, "w": .4, "h": .2})


@pytest.mark.parametrize("second, background", [
    (_region(2, .7, .7, .05, .05), frozenset()),       # far smaller
    (_region(2, .85, .4, .15, .3), frozenset()),       # cut off by the frame
    (_region(2, .62, .42, .18, .18), frozenset({2})),  # scored as background
])
def test_other_regions_do_not_join_the_frame(second, background):
    plan = decide_subject(Evidence(regions=(BIRD, second), background_like=background))
    assert plan.single and plan.box == pytest.approx({"x": .4, "y": .4, "w": .2, "h": .2})


def test_crop_pads_a_trusted_subject():
    plan = decide_subject(Evidence(regions=(BIRD,)))
    framing, note = propose_crop(plan, (BIRD,), FRAME)
    assert note is None
    crop = framing["crop"]
    assert crop["x"] < .4 and crop["x"] + crop["w"] > .6 and max(framing["output_pixels"]) >= 2000


def test_a_mask_reaching_past_the_box_widens_the_crop():
    plan = decide_subject(Evidence(regions=(BIRD,)))
    plain, _ = propose_crop(plan, (BIRD,), FRAME, (.4, .4, .6, .6))
    wide, note = propose_crop(plan, (BIRD,), FRAME, (.3, .4, .6, .6))
    assert note is None
    assert wide["crop"]["x"] < plain["crop"]["x"]
    # The tail the box missed, and half its length again, stays in the crop.
    assert wide["crop"]["x"] <= .3 - .5 * .3 + 1e-6


def test_no_crop_without_a_plan_box():
    assert propose_crop(decide_subject(Evidence()), (), FRAME) == (None, None)


def test_crop_is_dropped_when_it_cuts_another_animal():
    bystander = _region(2, .66, .45, .04, .04)
    plan = decide_subject(Evidence(regions=(BIRD, bystander)))
    assert propose_crop(plan, (BIRD, bystander), FRAME) == (None, rules.NOTE_ROOM)


def test_crop_is_dropped_when_too_small_or_too_large():
    plan = decide_subject(Evidence(regions=(BIRD,)))
    assert propose_crop(plan, (BIRD,), (1500, 1000)) == (None, rules.NOTE_SMALL)
    big = _region(1, .05, .05, .8, .8)
    assert propose_crop(decide_subject(Evidence(regions=(big,))), (big,), FRAME) == (None, rules.NOTE_BARELY)


def test_crop_is_dropped_when_the_wide_margin_does_not_fit():
    edge = _region(1, .02, .4, .2, .2)
    plan = decide_subject(Evidence(regions=(edge,)))
    assert propose_crop(plan, (edge,), FRAME, (.01, .4, .22, .6)) == (None, rules.NOTE_ROOM)


@pytest.mark.parametrize("iso, amount", [(None, 0), (400, 0), (800, 0), (801, 30), (6400, 30), (6401, 40)])
def test_noise_reduction_follows_iso(iso, amount):
    assert rules.noise_reduction_for(iso) == amount


def test_adjustments_read_as_one_line():
    line = rules.describe_adjustments({"exposure": -0.7, "highlights": -70, "contrast": 8, "noise_reduction": 30})
    assert line == "Exposure \u22120.7 EV, highlights \u221270, contrast +8, noise reduction 30"
    assert rules.describe_adjustments({"blacks": -40}) == "Blacks \u221240"
    assert rules.describe_adjustments({}) == ""


def test_reviewed_crop_ignores_only_secondary_unconfirmed_scene_boxes():
    scene = dict(_region(2, .025, .025, .95, .95), detector_model="megadetector-v6")
    original = Evidence(regions=(BIRD, scene))
    review = rules.suggestion_evidence(original)
    assert review.regions == (BIRD,)
    assert propose_crop(decide_subject(review), review.regions, FRAME)[0]
    assert not propose_crop(decide_subject(original), original.regions, FRAME, publication=True)[0]

    for other in (dict(scene, kept_subject=1), dict(scene, detector_model="reviewer-selected"),
                  dict(scene, box_w=.94), dict(scene, box_h=.94), _region(3, .66, .45, .04, .04)):
        review = rules.suggestion_evidence(Evidence(regions=(BIRD, scene, dict(other, id=4))))
        assert len(review.regions) == 2
        assert not propose_crop(decide_subject(review), review.regions, FRAME)[0]

    for primary in (scene, dict(scene, box_h=.2)):
        evidence = Evidence(regions=(primary, dict(scene, id=4)))
        assert rules.suggestion_evidence(evidence) == evidence
    doubtful = Evidence(regions=(BIRD, scene), background_like=frozenset({1}))
    assert decide_subject(rules.suggestion_evidence(doubtful)).note == rules.NOTE_UNCERTAIN


def _sure(region, confidence=.9):
    return dict(region, detector_confidence=confidence)


@pytest.mark.parametrize("confidence, predicted, framed", [
    (.9, None, True),        # nothing has read the region, the detector is sure
    (.3, None, False),
    (.9, "Insecta", False),  # a classifier disagrees
])
def test_publication_trusts_a_sure_region_no_classifier_has_read(confidence, predicted, framed):
    evidence = Evidence(regions=(_sure(BIRD, confidence),), species_count=1,
                        confirmed_class="Aves", predicted_class=predicted)
    assert bool(decide_subject(evidence, publication=True).box) is framed
    assert decide_subject(evidence).note == rules.NOTE_WRONG_ANIMAL


def _published(*regions, frame=(5400, 3600)):
    return propose_crop(decide_subject(Evidence(regions=regions)), regions, frame, publication=True)


def test_published_crop_of_a_small_bird_may_end_at_the_edge_of_the_photo():
    # Keeping 2,000 pixels asks for more room above the bird than there is.
    framing, note = _published(_region(1, .6, .09, .08, .09))
    assert note is None
    assert framing["crop"]["y"] == 0 and framing["crop"]["w"] < .4
    # A bird the photo itself crowds has no room to give.
    assert _published(_region(1, .6, .005, .08, .09)) == (None, rules.NOTE_ROOM)


def test_published_crop_widens_to_hold_the_animal_it_would_cut():
    bird, neighbor = _region(1, .5, .45, .05, .08), _region(2, .3, .45, .05, .08)
    alone, _ = _published(bird)
    assert alone["crop"]["x"] > .3
    together, note = _published(bird, neighbor)
    assert note is None
    crop = together["crop"]
    assert crop["x"] < .3 and crop["x"] + crop["w"] > .55
    assert crop["w"] == pytest.approx(crop["h"], abs=.001) and crop["w"] < .6


def test_published_crop_is_dropped_when_a_flock_fills_the_photo():
    flock = [_region(i, .02 + .16 * i, .45, .17, .1) for i in range(6)]
    framing, note = propose_crop(
        rules.SubjectPlan(box=rules.box_of(flock[2]), single=True), tuple(flock), (5400, 3600), publication=True)
    assert (framing, note) == (None, rules.NOTE_BARELY)
