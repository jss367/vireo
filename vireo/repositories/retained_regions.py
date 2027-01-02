"""SQL shared by catalog readers that apply a detector confidence floor."""

from repositories.animal_parts import part_parent_sql
from species_memberships import FRAME_SPANNING_EXTENT


def covers_whole_frame_sql(alias: str) -> str:
    """SQL counterpart of species_memberships.detector_covers_frame."""
    return (f"({alias}.detector_model = 'megadetector-v6' "
            f"AND {alias}.box_w >= {FRAME_SPANNING_EXTENT} AND {alias}.box_h >= {FRAME_SPANNING_EXTENT})")


def retained_region_sql(
    alias: str = "", *, floor: str = "?", include_rejected: bool = False, include_parts: bool = False,
) -> str:
    """Return the retention predicate for a detections row.

    Alias and floor are trusted SQL expressions. Bind the library floor
    once unless a per-photo floor expression was supplied. Review surfaces
    can include rejected boxes so the user can see and undo their decision.
    """
    prefix = f"{alias}." if alias else ""
    eligible = f"({prefix}detector_confidence >= {floor} OR {prefix}kept_subject = 1)"
    if include_rejected:
        return eligible
    eligible += f" AND {prefix}subject_verdict IS NULL"
    if not include_parts:
        eligible += f" AND {part_parent_sql(alias or 'detections')} IS NULL"
    return eligible


def localized_focus_sql(alias: str, match: str) -> str:
    """Ignore a frame-sized match when asking where the subject is."""
    return f"CASE WHEN {covers_whole_frame_sql(alias)} THEN 0 ELSE {match} END"
