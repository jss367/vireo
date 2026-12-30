"""Which species a multi-species photo is a picture of (``species_presence``)."""

import pytest
from PIL import Image
from species_memberships import photo_species_memberships
from species_presence import (
    IN_FRAME,
    OUTSIDE_CROP,
    SUBJECT,
    crop_geometry,
    edited_point,
    species_presence,
)


def _subject(species, box, rank, detector_confidence=0.6):
    x, y, w, h = box
    return {
        "detection_id": rank, "prediction_id": rank, "species": species,
        "confidence": 0.9, "detector_confidence": detector_confidence,
        "detector_model": "megadetector-v6", "subject_rank": rank,
        "box_x": x, "box_y": y, "box_w": w, "box_h": h,
    }


def _presence(names, subjects, crop=None, **geometry):
    row = {
        "species_names": list(names), "subject_predictions": list(subjects),
        "width": 5408, "height": 3608,
        "crop_geometry": crop_geometry({"crop": crop, **geometry}) if crop else None,
    }
    return species_presence(row, photo_species_memberships(row))


def _kinds(presence):
    return {name: value.kind for name, value in presence.items()}


DUNLIN = _subject("Dunlin", (0.595, 0.562, 0.016, 0.036), rank=2)
PLOVER = _subject("Black-bellied Plover", (0.673, 0.407, 0.042, 0.056), rank=1)
SMALL_PLOVER = _subject("Black-bellied Plover", (0.539, 0.516, 0.018, 0.033), rank=3)


def test_one_species_is_always_the_subject():
    presence = _presence(["Dunlin"], [DUNLIN])
    assert _kinds(presence) == {"Dunlin": SUBJECT}


def test_an_unconfirmed_prediction_never_demotes_a_tagged_species():
    """The main bird reads as a plover the user has not confirmed. The
    dunlin tag is the user's, so the photo stays a dunlin photo, while the
    plover prediction keeps the bucket its own region opened."""
    presence = _presence(["Dunlin"], [PLOVER, DUNLIN])
    assert _kinds(presence) == {
        "Dunlin": SUBJECT, "Black-bellied Plover": SUBJECT,
    }


def test_an_unconfirmed_second_bird_is_only_in_frame():
    dunlin = _subject("Dunlin", (0.3, 0.3, 0.4, 0.4), rank=1)
    plover = _subject("Black-bellied Plover", (0.8, 0.1, 0.1, 0.1), rank=2)
    presence = _presence(["Dunlin"], [dunlin, plover])
    assert _kinds(presence) == {
        "Dunlin": SUBJECT, "Black-bellied Plover": IN_FRAME,
    }


def test_crop_on_one_bird_leaves_the_other_species_outside_it():
    """The flock frame cropped to a dunlin: every plover box is outside."""
    presence = _presence(
        ["Black-bellied plover", "Dunlin"], [PLOVER, DUNLIN, SMALL_PLOVER],
        crop={"x": 0.54, "y": 0.55, "w": 0.16, "h": 0.12},
    )
    assert _kinds(presence) == {
        "Black-bellied plover": OUTSIDE_CROP, "Dunlin": SUBJECT,
    }
    assert presence["Black-bellied plover"].frame_share is None
    assert presence["Dunlin"].frame_share == pytest.approx(0.016 * 0.036)


@pytest.mark.parametrize("adjustments", [
    {"distortion": 12.0}, {"lens_profile": True},
])
def test_a_crop_on_a_lens_corrected_frame_demotes_nothing(adjustments):
    """The renderer warps the frame before it crops, so the regions' source
    positions do not say what the crop shows."""
    presence = _presence(
        ["Black-bellied plover", "Dunlin"], [PLOVER, DUNLIN, SMALL_PLOVER],
        crop={"x": 0.54, "y": 0.55, "w": 0.16, "h": 0.12},
        adjustments=adjustments,
    )
    assert _kinds(presence) == {
        "Black-bellied plover": SUBJECT, "Dunlin": SUBJECT,
    }


def test_other_adjustments_leave_the_crop_readable():
    presence = _presence(
        ["Black-bellied plover", "Dunlin"], [PLOVER, DUNLIN, SMALL_PLOVER],
        crop={"x": 0.54, "y": 0.55, "w": 0.16, "h": 0.12},
        adjustments={"exposure": 0.25, "sharpen": 18.0, "distortion": 0.0},
    )
    assert _kinds(presence)["Black-bellied plover"] == OUTSIDE_CROP


def test_uncropped_similar_sized_birds_are_both_subjects():
    plover = _subject("Black-bellied Plover", (0.2, 0.3, 0.3, 0.3), rank=1)
    dunlin = _subject("Dunlin", (0.6, 0.3, 0.25, 0.25), rank=2)
    presence = _presence(["Black-bellied plover", "Dunlin"], [plover, dunlin])
    assert _kinds(presence) == {
        "Black-bellied plover": SUBJECT, "Dunlin": SUBJECT,
    }


def _measured(presence):
    return {name: value.measured for name, value in presence.items()}


_DRAKE = _subject("Mandarin Duck", (0.1, 0.3, 0.45, 0.5), rank=1)
_HEN = _subject("Wood Duck", (0.57, 0.6, 0.38, 0.36), rank=2)


def test_only_the_primary_subject_of_two_was_measured():
    """Process measures one region per photo. Both ducks are subjects, and
    the photo's score describes the drake."""
    for names in ([], ["Mandarin Duck", "Wood Duck"]):
        presence = _presence(names, [_DRAKE, _HEN])
        assert _kinds(presence) == {"Mandarin Duck": SUBJECT, "Wood Duck": SUBJECT}
        assert _measured(presence) == {"Mandarin Duck": True, "Wood Duck": False}


def test_two_regions_of_one_species_share_its_measurement():
    hens = [_DRAKE, _HEN, _subject("Wood Duck", (0.6, 0.1, 0.3, 0.4), rank=3)]
    drakes = [_DRAKE, _subject("Mandarin Duck", (0.57, 0.6, 0.38, 0.36), rank=2), _HEN]
    assert _measured(_presence([], hens))["Wood Duck"] is False
    assert _measured(_presence([], drakes)) == {
        "Mandarin Duck": True, "Wood Duck": False,
    }


def test_a_tag_keeps_the_score_against_the_models_name_for_the_measured_bird():
    """The measured region reads as a Mandarin Duck the user has not
    confirmed, and the photo is tagged Wood Duck: the model may have
    misnamed the bird the user tagged, so the tag keeps the score."""
    presence = _presence(["Wood Duck"], [_DRAKE, _HEN])
    assert _measured(presence) == {"Wood Duck": True, "Mandarin Duck": True}


def test_a_crop_on_the_second_bird_does_not_move_the_measurement():
    """The crop makes the hen the picture's bird; the score is still the
    drake's, which the crop leaves out."""
    presence = _presence(
        ["Mandarin Duck", "Wood Duck"], [_DRAKE, _HEN],
        crop={"x": 0.55, "y": 0.5, "w": 0.45, "h": 0.5},
    )
    assert _kinds(presence) == {"Mandarin Duck": OUTSIDE_CROP, "Wood Duck": SUBJECT}
    assert _measured(presence)["Wood Duck"] is False


def test_a_species_that_is_not_a_subject_leaves_measured_alone():
    """``kind`` already says the score is another bird's."""
    behind = _subject("Wood Duck", (0.8, 0.1, 0.1, 0.1), rank=2)
    presence = _presence([], [_DRAKE, behind])
    assert _kinds(presence)["Wood Duck"] == IN_FRAME
    assert _measured(presence)["Wood Duck"] is True


def test_a_much_smaller_second_bird_is_only_in_frame():
    dunlin = _subject("Dunlin", (0.3, 0.3, 0.4, 0.4), rank=1)
    plover = _subject("Black-bellied Plover", (0.8, 0.1, 0.1, 0.1), rank=2)
    presence = _presence(["Black-bellied plover", "Dunlin"], [dunlin, plover])
    assert _kinds(presence) == {
        "Black-bellied plover": IN_FRAME, "Dunlin": SUBJECT,
    }
    assert presence["Black-bellied plover"].frame_share == pytest.approx(0.01)


KINGBIRD = _subject(
    "Tropical Kingbird", (0.483, 0.431, 0.191, 0.125), rank=1,
    detector_confidence=0.854,
)
# Perched at the top of the frame, which cuts it off: the box starts at y=0
# and is 80% of the kingbird's area.
CUT_OFF_COWBIRD = _subject(
    "Shiny Cowbird", (0.747, 0.0, 0.136, 0.140), rank=2,
    detector_confidence=0.880,
)


def test_a_similar_sized_bird_the_frame_cuts_off_is_only_in_frame():
    """A kingbird whole in the middle of the frame and a cowbird running off
    its top border, both tagged: the photo is a kingbird photo, and the
    cowbird stays listed as in frame."""
    presence = _presence(
        ["Tropical Kingbird", "Shiny Cowbird"], [KINGBIRD, CUT_OFF_COWBIRD],
    )
    assert _kinds(presence) == {
        "Tropical Kingbird": SUBJECT, "Shiny Cowbird": IN_FRAME,
    }
    assert presence["Shiny Cowbird"].frame_share == pytest.approx(0.136 * 0.140)


@pytest.mark.parametrize("box", [
    (0.0, 0.4, 0.136, 0.140),      # left border
    (0.864, 0.4, 0.136, 0.140),    # right border
    (0.6, 0.86, 0.136, 0.140),     # bottom border
    (0.6, 0.003, 0.136, 0.140),    # within the detector's rounding of the top
])
def test_any_border_cuts_a_second_bird_off(box):
    cowbird = {**CUT_OFF_COWBIRD, **dict(zip(
        ("box_x", "box_y", "box_w", "box_h"), box, strict=True,
    ))}
    presence = _presence(
        ["Tropical Kingbird", "Shiny Cowbird"], [KINGBIRD, cowbird],
    )
    assert _kinds(presence)["Shiny Cowbird"] == IN_FRAME


def test_the_same_bird_clear_of_the_border_is_a_subject():
    cowbird = {**CUT_OFF_COWBIRD, "box_y": 0.05}
    presence = _presence(
        ["Tropical Kingbird", "Shiny Cowbird"], [KINGBIRD, cowbird],
    )
    assert _kinds(presence) == {
        "Tropical Kingbird": SUBJECT, "Shiny Cowbird": SUBJECT,
    }


def test_a_cut_off_main_bird_stays_the_subject():
    """The border demotes a second bird, never the photo's main one."""
    presence = _presence(
        ["Tropical Kingbird", "Shiny Cowbird"],
        [{**CUT_OFF_COWBIRD, "subject_rank": 1}, {**KINGBIRD, "subject_rank": 2}],
    )
    assert _kinds(presence) == {
        "Tropical Kingbird": SUBJECT, "Shiny Cowbird": SUBJECT,
    }


def test_a_frame_filling_pair_that_both_touch_the_border_are_both_subjects():
    heron = _subject("Great Blue Heron", (0.0, 0.1, 0.5, 0.8), rank=1)
    egret = _subject("Great Egret", (0.55, 0.15, 0.45, 0.7), rank=2)
    presence = _presence(["Great Blue Heron", "Great Egret"], [heron, egret])
    assert _kinds(presence) == {
        "Great Blue Heron": SUBJECT, "Great Egret": SUBJECT,
    }


def test_a_cut_off_bird_is_the_subject_of_a_crop_made_on_it():
    presence = _presence(
        ["Tropical Kingbird", "Shiny Cowbird"], [KINGBIRD, CUT_OFF_COWBIRD],
        crop={"x": 0.7, "y": 0.0, "w": 0.25, "h": 0.25},
    )
    assert _kinds(presence) == {
        "Tropical Kingbird": OUTSIDE_CROP, "Shiny Cowbird": SUBJECT,
    }


def test_both_species_inside_the_crop_at_similar_size_are_subjects():
    dunlin = _subject("Dunlin", (0.30, 0.30, 0.10, 0.10), rank=2)
    plover = _subject("Black-bellied Plover", (0.45, 0.30, 0.10, 0.10), rank=3)
    far = _subject("Willet", (0.90, 0.90, 0.05, 0.05), rank=1)
    presence = _presence(
        ["Black-bellied plover", "Dunlin", "Willet"], [far, dunlin, plover],
        crop={"x": 0.25, "y": 0.25, "w": 0.35, "h": 0.2},
    )
    assert _kinds(presence) == {
        "Black-bellied plover": SUBJECT, "Dunlin": SUBJECT, "Willet": OUTSIDE_CROP,
    }


def test_a_species_with_no_region_is_in_frame_when_the_main_bird_is_another():
    dunlin = _subject("Dunlin", (0.3, 0.3, 0.4, 0.4), rank=1)
    presence = _presence(["Black-bellied plover", "Dunlin"], [dunlin])
    assert _kinds(presence) == {
        "Black-bellied plover": IN_FRAME, "Dunlin": SUBJECT,
    }
    assert presence["Black-bellied plover"].frame_share is None


def test_a_co_subject_the_classifier_named_something_else_keeps_a_tag_the_subject():
    """A plover-sized bird beside the dunlin reads as a lookalike. It may be
    the plover the user tagged, so the plover tag is not demoted."""
    dunlin = _subject("Dunlin", (0.2, 0.3, 0.3, 0.3), rank=1)
    lookalike = _subject("American Golden-Plover", (0.6, 0.3, 0.3, 0.3), rank=2, detector_confidence=0.3)
    small = _subject("Black-bellied Plover", (0.9, 0.05, 0.05, 0.05), rank=3)
    presence = _presence(
        ["Black-bellied plover", "Dunlin"], [dunlin, lookalike, small],
    )
    assert _kinds(presence)["Black-bellied plover"] == SUBJECT
    assert _kinds(presence)["Dunlin"] == SUBJECT


def test_a_misnamed_co_subject_does_not_take_the_other_animals_score():
    """A sharp phoebe is the measured subject. The blurred horse behind it is
    larger and reads as a duck, so the horse tag keeps the photo and not the
    phoebe's score."""
    phoebe = _subject("Say's Phoebe", (0.46, 0.45, 0.045, 0.08), rank=1, detector_confidence=0.947)
    horse = _subject("Fulvous Whistling-Duck", (0.6, 0.1, 0.4, 0.23), rank=2, detector_confidence=0.847)
    horse["confidence"] = 0.198
    row = {"species_names": ["Horse", "Say's phoebe"], "subject_predictions": [phoebe, horse],
           "width": 5408, "height": 3608, "crop_geometry": None}
    presence = species_presence(row, photo_species_memberships(row, None, 0.70))
    assert _kinds(presence) == {"Horse": SUBJECT, "Say's phoebe": SUBJECT}
    assert _measured(presence) == {"Horse": False, "Say's phoebe": True}


@pytest.mark.parametrize("subjects, crop", [
    # The main bird's prediction matches neither tag: the user identified it
    # against the model, so which bird is which is unknown.
    ([_subject("Sanderling", (0.3, 0.3, 0.4, 0.4), rank=1)], None),
    # No region at all.
    ([], None),
    # A whole-frame guess is not a located bird.
    ([{**_subject("Dunlin", (0, 0, 1, 1), rank=1), "detector_model": "full-image"}], None),
    # Cropped where the detector found nothing.
    ([PLOVER, DUNLIN], {"x": 0.0, "y": 0.0, "w": 0.2, "h": 0.2}),
    # Cropped, with a region whose position is unknown.
    ([PLOVER, {**DUNLIN, "box_x": None}], {"x": 0.54, "y": 0.55, "w": 0.16, "h": 0.12}),
])
def test_without_evidence_every_species_stays_the_subject(subjects, crop):
    presence = _presence(["Black-bellied plover", "Dunlin"], subjects, crop=crop)
    assert _kinds(presence) == {
        "Black-bellied plover": SUBJECT, "Dunlin": SUBJECT,
    }


def test_rotation_is_applied_before_the_crop():
    """Rotated 90° clockwise, the source's top-right lands bottom-right."""
    dunlin = _subject("Dunlin", (0.85, 0.05, 0.1, 0.1), rank=2)
    plover = _subject("Black-bellied Plover", (0.05, 0.05, 0.1, 0.1), rank=1)
    presence = _presence(
        ["Black-bellied plover", "Dunlin"], [plover, dunlin],
        crop={"x": 0.7, "y": 0.7, "w": 0.3, "h": 0.3}, rotation=90,
    )
    assert _kinds(presence) == {
        "Black-bellied plover": OUTSIDE_CROP, "Dunlin": SUBJECT,
    }


@pytest.mark.parametrize("geometry", [
    {"rotation": 90},
    {"rotation": 180},
    {"rotation": 270},
    {"flip": {"horizontal": True}},
    {"flip": {"vertical": True}},
    {"straighten": 12.0},
    {"straighten": -20.0},
    {"rotation": 90, "flip": {"horizontal": True}, "straighten": 8.0},
])
def test_edited_point_follows_the_renderer(geometry):
    """A marked pixel lands where ``edited_point`` says it does."""
    from image_edits import _apply_geometry

    width, height = 300, 200
    px, py = 210, 60
    image = Image.new("L", (width, height), 0)
    for dx in range(-3, 4):
        for dy in range(-3, 4):
            image.putpixel((px + dx, py + dy), 255)
    rendered = _apply_geometry(image, geometry)
    out_w, out_h = rendered.size
    bright = [
        (x, y) for y in range(out_h) for x in range(out_w)
        if rendered.getpixel((x, y)) > 128
    ]
    cx = sum(x for x, _ in bright) / len(bright)
    cy = sum(y for _, y in bright) / len(bright)

    x, y = edited_point(
        (px + 0.5) / width, (py + 0.5) / height, geometry, (width, height),
    )

    assert x * out_w == pytest.approx(cx + 0.5, abs=1.5)
    assert y * out_h == pytest.approx(cy + 0.5, abs=1.5)
