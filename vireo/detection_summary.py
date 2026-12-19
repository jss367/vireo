"""Sentences for the detect step's summary: what the detector kept, per photo.

Pure: counts in, text out. Each count is a number of photos, and each
sentence says which photos it counts, so the summary never calls a count of
photos a count of animals.

The counts come from ``DetectionsRepository.subject_group_counts`` (the
Process detect stage, which reads the catalog) or from the standalone
classify job's own candidate lists. The keys are the ones the job result
carries.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

# Photos with at least one retained animal region. The lead sentence.
WITH_ANIMAL = "with_animal"

# The groups reported after the lead sentence, in this order: the count's key,
# the sentence for one photo and the sentence for several. ``{floor}`` is the
# workspace's detector confidence. A group whose count is zero or absent is
# left out. A new group is one more entry here.
FOLLOWING_GROUPS: tuple[tuple[str, str, str], ...] = (
    (
        "person_or_vehicle_only",
        "has only a person or vehicle",
        "have only a person or vehicle",
    ),
    (
        "nothing_detected",
        "has nothing at or above the detector confidence setting ({floor})",
        "have nothing at or above the detector confidence setting ({floor})",
    ),
    (
        # ``blank_frame.py``: the detector is never run on these, so they are
        # not among the photos with nothing above the setting.
        "blank_frames",
        "is a blank frame, so detection was not run on it",
        "are blank frames, so detection was not run on them",
    ),
)


def photos_phrase(count: int) -> str:
    """``1 photo``, ``4,923 photos``."""
    return f"{count:,} photo" if count == 1 else f"{count:,} photos"


def group_sentences(counts: Mapping[str, int], total: int, floor: float | None = None) -> list[str]:
    """One sentence per group of photos, without closing periods.

    ``total`` is the number of photos the lead sentence measures against.
    ``floor`` fills the ``{floor}`` of a group that names the setting; a
    caller that passes no such group may leave it out.
    """
    sentences = [f"Animal found in {counts.get(WITH_ANIMAL, 0):,} of {photos_phrase(total)}"]
    shown_floor = "" if floor is None else f"{floor:.2f}"
    for key, one, several in FOLLOWING_GROUPS:
        count = counts.get(key, 0)
        if count:
            sentences.append(f"{count:,} " + (one if count == 1 else several).format(floor=shown_floor))
    return sentences
