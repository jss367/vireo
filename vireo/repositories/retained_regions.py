"""SQL shared by catalog readers that apply a detector confidence floor."""


def retained_region_sql(
    alias: str = "", *, floor: str = "?", include_rejected: bool = False,
) -> str:
    """Return the retention predicate for a detections row.

    Alias and floor are trusted SQL expressions. Bind the workspace floor
    once unless a per-photo floor expression was supplied. Review surfaces
    can include rejected boxes so the user can see and undo their decision.
    """
    prefix = f"{alias}." if alias else ""
    eligible = f"({prefix}detector_confidence >= {floor} OR {prefix}kept_subject = 1)"
    if include_rejected:
        return eligible
    return f"{eligible} AND {prefix}subject_verdict IS NULL"
