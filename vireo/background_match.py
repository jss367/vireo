"""Whether a classified region matched background better than any listed species.

A CLIP classifier's softmax ranks only the labels that were loaded, so a
detector box on a tree trunk, or a whole frame of bare twigs, still comes
back with a confident species winner. The classifier therefore also scores
every region against a fixed set of background prompts (bark, twigs, water,
sky, ...; ``classifier.BACKGROUND_PROMPTS``), encoded through the same
templates as the species labels so the two cosines share one scale. This
module holds the one rule that turns those two numbers into a verdict.

Calibrated on the 2026-11-07 import (BioCLIP-2.5, 1,255-label California
list): crops of real animals score their best background prompt 0.25 to
0.45 below their best species label, while trunk strips, bare branches and
empty frames come within 0.00 to 0.18 of it. The margin sits in the gap.
It is a pure rule over stored scores, so a different margin can be tried
without re-running the model.

The gap cannot tell "a small bird in tamarisk" from "tamarisk": a bird
that fills a fraction of its box embeds as the foliage around it. Checked
on the same import after the first reclassify, every one of the strongest
boxes the gap flagged (detector 0.76 to 0.87) held a real bird, while the
trunk strips and empty frames the gate exists for were all weak boxes
(0.21 to 0.43) or whole frames. So the verdict defers to the detector:
a localized box at or above ``CONFIDENT_DETECTION`` is never called
background. The whole-frame row is excluded from that override whatever
its stored confidence — it does not localize an animal, so there is no
box for the detector to vouch for; the gap decides.

Tree of Life mode loads no background prompts: every plant and fungus is a
label in its own right. A person/vehicle region is judged there by where its
best label sits in the tree (:func:`is_recognized_in_tree_of_life`).
"""

COSINE = "cosine"

# A region is background-like when its best background prompt comes within
# this much cosine similarity of its best species label.
BACKGROUND_MARGIN = 0.15

# A person/vehicle detector region is recognized as an animal when its best
# species label scores at least ``RECOGNIZED_MIN_MATCH`` and beats its best
# background prompt by at least ``RECOGNIZED_MIN_GAP``
# (:func:`is_recognized_animal`).
RECOGNIZED_MIN_MATCH = 0.46
RECOGNIZED_MIN_GAP = 0.28

# Tree of Life classes of the animals the detector is trained to find: birds,
# mammals, amphibians and the reptile orders (the Tree of Life labels give a
# reptile's order where a class is expected).
LAND_VERTEBRATE_CLASSES = frozenset({
    "Aves", "Mammalia", "Amphibia", "Reptilia",
    "Squamata", "Testudines", "Crocodylia", "Sphenodontia",
})

# The genus of the one land vertebrate the detector's "person" label is right
# about.
HUMAN_GENUS = "Homo"

# In Tree of Life mode a person/vehicle region is recognized as an animal
# when its best label is a land vertebrate scoring at least
# ``TREE_OF_LIFE_MIN_MATCH`` and beating the best label of any other kind by
# at least ``TREE_OF_LIFE_MIN_GAP`` (:func:`is_recognized_in_tree_of_life`).
TREE_OF_LIFE_MIN_MATCH = 0.58
TREE_OF_LIFE_MIN_GAP = 0.13

# A detector box at or above this confidence is trusted to hold an animal
# and is never called background, whatever its prompt gap. Below it, and for
# the whole-frame row (no localized box), the gap decides.
CONFIDENT_DETECTION = 0.5


def background_gap(max_match_score, background_score):
    """``background_score - max_match_score``, or None when either is unrecorded.

    Positive means a background prompt beat every listed species outright.
    """
    if max_match_score is None or background_score is None:
        return None
    return float(background_score) - float(max_match_score)


def is_confident_detection(detector_confidence, *, whole_frame=False):
    """True when the detector's confidence is at or above ``CONFIDENT_DETECTION``.

    The whole-frame row is never confident whatever its stored confidence:
    it is a placeholder for "no detector box", so there is no box for the
    detector to vouch for and the gap must still decide. The schema does
    not constrain its ``detector_confidence`` (legacy rows and some test
    fixtures carry 1.0), so this is a rule about the row's identity, not
    its value. None (confidence unknown) is likewise not confident: the
    gap alone decides.
    """
    if whole_frame:
        return False
    return detector_confidence is not None and float(detector_confidence) >= CONFIDENT_DETECTION


def is_background_like(max_match_score, background_score, score_kind=COSINE,
                       detector_confidence=None, *, whole_frame=False):
    """True when the region's background match is within ``BACKGROUND_MARGIN``
    of its best species match and the detector was not confident about it.

    Only cosine scores are comparable to the background prompts (a supervised
    classifier's logits have no background prompt to compare with), so any
    other ``score_kind`` and any missing score answer False: an unmeasured
    region is never called background. A localized box at or above
    ``CONFIDENT_DETECTION`` answers False too (:func:`is_confident_detection`);
    ``detector_confidence`` None means unknown and leaves the gap to decide.
    ``whole_frame`` marks a no-box row so the gap decides however its stored
    detector confidence reads.
    """
    if score_kind != COSINE or is_confident_detection(
        detector_confidence, whole_frame=whole_frame,
    ):
        return False
    gap = background_gap(max_match_score, background_score)
    return gap is not None and gap >= -BACKGROUND_MARGIN


def is_recognized_animal(max_match_score, background_score, score_kind=COSINE):
    """True when a person/vehicle detector region clearly holds a listed animal.

    MegaDetector labels some animals "person" or "vehicle" at high
    confidence (a Wood Duck drake, a Mandarin Duck, a resting Canada Goose)
    and repeats the label on a tight crop of the same region, so the detector
    cannot settle it. The classifier can, under a stricter test than
    :func:`is_background_like`: a wrong answer here makes a subject out of a
    car or a tree, while a miss leaves the photo as it was.

    Calibrated 2026-11-15 on 280 such regions from 26 folders (BioCLIP-2.5,
    1,167-label California list), each viewed and labeled: 144 animals, 100
    non-animals, 36 too small or blurred to call. The rule keeps 100 of the
    144 animals and none of the 100 non-animals; every person and car fails
    on the match score alone (0.33 to 0.44). On a further 245 regions from
    the same folders it kept 128, and each of those holds an animal. The
    animals it misses matched a plant prompt closely (flamingos against
    "tamarisk", munias on a flowering branch) or are not on the list
    (frogs). The gap alone, down at ``BACKGROUND_MARGIN``, kept 27
    non-animals: trunks and nest platforms named as the birds that live on
    them.

    Only cosine scores compare with the background prompts, so any other
    ``score_kind`` and any missing score answer False.
    """
    if score_kind != COSINE:
        return False
    gap = background_gap(max_match_score, background_score)
    return (
        gap is not None
        and float(max_match_score) >= RECOGNIZED_MIN_MATCH
        and -gap >= RECOGNIZED_MIN_GAP
    )


def is_land_vertebrate(taxon_class, genus=None):
    """True for a Tree of Life label of a bird, mammal, amphibian or reptile.

    A human is not one here: "person" is the detector's correct label for a
    human, so a human label counts against the region like a plant does.
    A label with no class recorded (some fossil taxa) is not one either.
    """
    return taxon_class in LAND_VERTEBRATE_CLASSES and genus != HUMAN_GENUS


def is_recognized_in_tree_of_life(land_vertebrate, match_score, other_score,
                                  score_kind=COSINE):
    """True when a person/vehicle region clearly holds an animal, judged
    against every label of the Tree of Life.

    ``land_vertebrate`` says whether the region's best label is one
    (:func:`is_land_vertebrate`), ``match_score`` is that label's cosine and
    ``other_score`` the best cosine of any label that is not a land
    vertebrate: a plant, a fungus, an insect, a fish, a human. The other
    labels stand where the background prompts stand for a species list. The
    list rule's own numbers do not carry over, because the best of 870,000
    labels scores higher than the best of a regional list on the same crop
    (0.06 in the median) and a flower or a trunk has labels of its own here.

    Calibrated 2026-12-19 on 387 such regions from 29 folders (BioCLIP-2.5),
    100 of which :func:`is_recognized_animal` keeps under a 1,167-label
    California list. The rule keeps 169: 75 of those 100 and 94 more, each
    viewed and each holding an animal (mostly birds from outside California,
    and frogs). Of the regions it refuses, 160 were viewed: none of the 23
    non-animals among them (floodlights, cars, roofs, a nest platform) and
    none of the people passes, and no region's best label was a human. The
    non-animals nearest to passing are floodlights and the nest platform,
    named as birds at 0.54 with gaps of 0.18 to 0.27, and a wall at 0.62
    with a gap of 0.07. Twenty frames of a person holding a cat score 0.50
    to 0.54 as "Cat" and are refused on the match score. Of the 25
    list-rule animals it misses, 24 score below 0.58; a match score of 0.54
    would keep 20 of them and the first of the cat frames.

    Only cosine scores are comparable, so any other ``score_kind`` and any
    missing score answer False.
    """
    if score_kind != COSINE or match_score is None or other_score is None:
        return False
    return (
        bool(land_vertebrate)
        and float(match_score) >= TREE_OF_LIFE_MIN_MATCH
        and float(match_score) - float(other_score) >= TREE_OF_LIFE_MIN_GAP
    )
