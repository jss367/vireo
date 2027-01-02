"""Whether a detector region clears a confidence floor.

The detector's confidence decides for most regions. A kept region
(``detections.kept_subject``: a classifier or the reviewer recognized an
animal in it) clears every floor, because that answer does not depend on how
sure the detector was. Its ``detector_confidence`` stays the detector's own
number, so the evidence readers rank and display is unchanged.

A detector may box the same animal twice, once around just a part of
it. On fresh runs the catalog supplies a part_of link before classification.
The raw box remains available for inspection and a primary override.

SQL readers use ``repositories.retained_regions.retained_region_sql``
and Python readers call ``clears_floor``; ``test_retained_region_floor.py``
fails on a floor comparison that does neither.

A reviewer's ``not_animal`` verdict is a separate condition
(``subject_verdict IS NULL``) that every reader of retained regions applies
as well. A rejected region is never kept
(``CandidateSubjectRepository.sync_kept`` clears the flag with the verdict and
sets it again when the verdict is withdrawn), so a reader that holds only
``kept_subject`` does not retain a rejected region by it.
"""

from __future__ import annotations

from typing import Any

# Where a region's detector confidence is found, by the shape that carries it:
# a ``detections`` row, the detection dicts of the classify and grouping
# paths, a pipeline subject, and a Misses photo row.
_CONFIDENCE_KEYS = ("detector_confidence", "confidence", "detection_confidence", "detection_conf")


def _read(region: Any, key: str) -> Any:
    """``region[key]`` for a dict or a ``sqlite3.Row``; None when absent."""
    try:
        return region[key]
    except (KeyError, IndexError):
        return None


def is_kept(region: Any) -> bool:
    """Whether ``region`` is kept as a subject on a classifier's or reviewer's word."""
    return bool(_read(region, "kept_subject"))


def detector_confidence(region: Any) -> float:
    """The detector's confidence in ``region``; 0.0 when it carries none."""
    for key in _CONFIDENCE_KEYS:
        value = _read(region, key)
        if value is None:
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0
    return 0.0


def clears_floor(region: Any, floor: float, *, include_parts: bool = False) -> bool:
    """Keep explicit subjects. A likely part only qualifies for inspection."""
    return is_kept(region) or (detector_confidence(region) >= floor
                               and (include_parts or _read(region, "part_of") is None))
