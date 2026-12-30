"""Shared primary-subject ordering and its deciding evidence."""

from background_match import BACKGROUND_MARGIN, CONFIDENT_DETECTION
from focus_point import FocusMatch
from repositories.candidate_subjects import REVIEWER_CHECK
from repositories.retained_regions import covers_whole_frame_sql, localized_focus_sql, retained_region_sql
from species_memberships import FRAME_SPANNING_EXTENT

#: Added to a run's best label score so cosine runs sort above runs scored on
#: another scale (supervised logits), and both above an unscored region.
_COSINE_RANK = 2000
_OTHER_SCORE_RANK = 1000
#: Share of the frame from which a region is more likely to be scenery that
#: happens to hold the AF point than a compact animal under it.
_BROAD_REGION = 0.25
#: How many times larger than an animal a broad region is before it reads as
#: the scenery around it. In a real catalog, large birds passed over for a
#: smaller neighbor were 3 to 6 times its size and scenery 9 times or more.
_SCENERY_RATIO = 8


def _newest_match_run(alias: str, expr: str) -> str:
    """``expr`` over the detection's newest ``classifier_match_scores`` row."""
    return f"""(SELECT {expr} FROM classifier_match_scores cms
                WHERE cms.detection_id = {alias}.id
                ORDER BY cms.run_at DESC, cms.rowid DESC LIMIT 1)"""


def chosen_subject_sql(alias="detections"):
    """1 when the detection is the user's chosen subject for its photo, else 0."""
    return f"""COALESCE({alias}.id = (SELECT detection_id FROM photo_subject_choices
                              WHERE photo_id = {alias}.photo_id), 0)"""


def _tight_animal_sql(alias: str, classifier_confidence: str) -> str:
    """A broad person/vehicle crop can classify as the animal inside it.

    The AF point landing on the surrounding structure is weak evidence
    for masking the entire structure. Prefer a confident direct detection
    when at least half of it lies inside a much larger automatic promotion.
    Require proximity to focus or classifier support as well: a distant
    speck inside a container may just be a hole in its side.
    """
    area = f"({alias}.box_w * {alias}.box_h)"
    overlap = " * ".join(
        f"MAX(0, MIN(wide.box_{start} + wide.box_{extent}, "
        f"{alias}.box_{start} + {alias}.box_{extent}) - MAX(wide.box_{start}, {alias}.box_{start}))"
        for start, extent in (("x", "w"), ("y", "h"))
    )
    return f"""CASE WHEN {alias}.detector_model = 'megadetector-v6'
                  AND {alias}.category = 'animal' AND {alias}.kept_subject = 0
                  AND NOT {covers_whole_frame_sql(alias)}
                  AND {alias}.subject_verdict IS NULL
                  AND {alias}.detector_confidence >= {CONFIDENT_DETECTION}
        THEN EXISTS (
            SELECT 1 FROM detections wide
            JOIN subject_focus wf ON wf.detection_id = wide.id
            JOIN subject_candidates sc ON sc.detection_id = wide.id
            WHERE wide.photo_id = {alias}.photo_id AND wide.kept_subject = 1
              AND NOT {covers_whole_frame_sql("wide")}
              AND wf.af = {FocusMatch.CENTER} AND sc.promoted = 1
              AND sc.detector_category IN ('person', 'vehicle')
              AND sc.classifier_model != '{REVIEWER_CHECK}'
              AND wide.box_w * wide.box_h >= MAX(0.25, 3 * {area})
              AND {overlap} >= 0.5 * {area}
              AND (EXISTS (SELECT 1 FROM subject_focus sf
                           WHERE sf.detection_id = {alias}.id AND sf.af >= {FocusMatch.NEAR})
                   OR {classifier_confidence} >= 0.5)
        ) ELSE 0 END"""


def _model_votes_sql(alias: str, expr: str) -> str:
    """``expr`` over each species model's best name for the detection.

    One row per model, with ``name`` (scientific where stored, so spellings of
    one species agree) and its ``score``. Only the model's latest label set
    votes, as every other reader of the region's species takes it: a
    reclassify keeps older label sets' rows, which no longer name the region.
    """
    return f"""(SELECT {expr} FROM (
                SELECT LOWER(COALESCE(NULLIF(pv.scientific_name, ''), pv.species)) AS name,
                       MAX(pv.confidence) AS score
                FROM predictions pv WHERE pv.detection_id = {alias}.id
                  AND pv.labels_fingerprint = (
                      SELECT pv2.labels_fingerprint FROM predictions pv2
                      WHERE pv2.detection_id = pv.detection_id
                        AND pv2.classifier_model = pv.classifier_model
                      ORDER BY pv2.created_at DESC, pv2.id DESC LIMIT 1)
                GROUP BY pv.classifier_model))"""


def floor_sql(min_conf: float | str | None) -> str | None:
    """A detector floor as SQL text: a number becomes a literal, SQL passes through.

    The ordering repeats its expressions, so a bound parameter would have to
    be supplied once per use and in the right place in every caller.
    """
    return min_conf if min_conf is None or isinstance(min_conf, str) else repr(float(min_conf))


def measured_floor_sql(alias: str, min_conf: float, *, rescue: bool = True) -> str:
    """The floor ``measured_subject_sql`` applies to an animal region of the
    detection's photo, for the ``floor`` of ``primary_order_sql``."""
    library = repr(float(min_conf))
    if not rescue:
        return library
    return f"""MIN({library}, COALESCE((SELECT rescued.min_conf FROM photo_subject_state rescued
                WHERE rescued.photo_id = {alias}.photo_id
                  AND rescued.detector_model = 'megadetector-v6'), {library}))"""


def _outnamed_sql(alias: str, focused: str, floor: str | None) -> str:
    """1 for a region the species models cannot name beside one they agree on.

    A log, trunk or boulder boxed as an animal draws a different name from each
    model, and a small animal in the same frame draws the same one. A compact
    region must have only low-scoring names. A broad one can score high on
    scenery, so it counts whatever its score, but only against an animal a
    fraction of its size: a large duck two models name as different ducks
    stays ahead of the blackbird beside it. A region no model or only one
    has read has not failed to be named, so it never counts. A compact region
    at the AF point keeps its place too: the photographer may have focused on
    an animal the models do not know, with a familiar one beside it. The
    animal must clear ``floor`` itself and come from the same detector, so
    a reader that keeps the region keeps the animal too: a proposal it leaves
    out cannot decide which of the others leads.
    """
    retained = "named.subject_verdict IS NULL" if floor is None else retained_region_sql("named", floor=floor)
    area = f"({alias}.box_w * {alias}.box_h)"
    unnamed = _model_votes_sql(alias, f"""COUNT(*) >= 2 AND COUNT(DISTINCT name) > 1
                AND ({area} >= {_BROAD_REGION} OR MAX(score) < 0.5)""")
    agreed = _model_votes_sql("named", "COUNT(*) >= 2 AND COUNT(DISTINCT name) = 1 AND MAX(score) >= 0.9")
    return f"""CASE WHEN {alias}.detector_model = 'megadetector-v6'
                  AND {alias}.category = 'animal' AND {alias}.kept_subject = 0
                  AND NOT ({focused}) AND {unnamed}
        THEN EXISTS (
            SELECT 1 FROM detections named
            WHERE named.photo_id = {alias}.photo_id AND named.id != {alias}.id
              AND named.category = 'animal' AND named.detector_model = {alias}.detector_model
              AND {retained}
              AND NOT {covers_whole_frame_sql("named")}
              AND ({area} < {_BROAD_REGION}
                   OR named.box_w * named.box_h * {_SCENERY_RATIO} <= {area})
              AND {agreed}
        ) ELSE 0 END"""


def primary_terms(alias="detections", *, floor=None):
    """Shared ordering for readers that choose one detection per photo.

    ``floor`` is the detector floor the reader keeps regions at, as a number
    or as SQL for a floor that differs per photo. Only a reader without a
    floor leaves it out.
    """
    background_like = _newest_match_run(
        alias,
        "cms.score_kind = 'cosine' "
        f"AND cms.background_score - cms.max_match_score >= -{BACKGROUND_MARGIN}",
    )
    match_rank = _newest_match_run(
        alias,
        f"CASE WHEN cms.score_kind = 'cosine' THEN {_COSINE_RANK} "
        f"ELSE {_OTHER_SCORE_RANK} END + cms.max_match_score",
    )

    classifier_confidence = f"(SELECT MAX(confidence) FROM predictions WHERE detection_id={alias}.id)"

    def focus_term(column):
        return f"COALESCE((SELECT {column} FROM subject_focus WHERE detection_id={alias}.id), 0)"

    # A whole-frame match cannot locate the animal. Preserve the raw match
    # for the later proximity tie-break against an unfocused edge strip.
    localized_af = localized_focus_sql(alias, focus_term("af"))
    # A large region can contain the AF point by chance. A confident,
    # compact animal overlapping the AF area can then be a better target.
    # Score each row independently so rejected and below-floor proposals
    # cannot influence the order of retained subjects.
    area = f"({alias}.box_w * {alias}.box_h)"
    focused = f"""CASE
        WHEN {localized_af} = {FocusMatch.CENTER} AND
             ({alias}.detector_model != 'megadetector-v6' OR {alias}.kept_subject = 1
              OR {area} < {_BROAD_REGION}) THEN 1
        WHEN {localized_af} = {FocusMatch.AREA} AND {area} <= 0.10
             AND {alias}.detector_confidence >= {CONFIDENT_DETECTION} THEN 1
        ELSE 0 END"""
    return [
        ("Animal region", f"CASE WHEN {alias}.category = 'animal' AND {alias}.detector_model != 'full-image' "
         "THEN 1 ELSE 0 END", "DESC"),
        ("Your choice", chosen_subject_sql(alias), "DESC"),
        ("Species models agree on a different region", _outnamed_sql(alias, focused, floor_sql(floor)), "ASC"),
        ("Tighter animal detection inside a broad autofocus region", _tight_animal_sql(alias, classifier_confidence), "DESC"),
        ("Localized animal at the camera AF area", focused, "DESC"),
        ("Contains the camera AF point", f"({localized_af} = {FocusMatch.CENTER})", "DESC"),
        ("Overlaps the camera AF area", f"({localized_af} = {FocusMatch.AREA})", "DESC"),
        ("Region fits within the frame", f"MAX({alias}.box_w, {alias}.box_h) >= {FRAME_SPANNING_EXTENT}", "ASC"),
        ("Animal rather than background", f"COALESCE({alias}.detector_confidence < {CONFIDENT_DETECTION} "
         f"AND {background_like}, 0)", "ASC"),
        ("Near the camera AF area", focus_term("af"), "DESC"),
        ("Clearly sharper region", focus_term("sharp"), "DESC"),
        ("Overlaps the previous burst subject", focus_term("continuity"), "DESC"),
        ("Species-label match", match_rank, "DESC"),
        ("Detector confidence", f"{alias}.detector_confidence", "DESC"),
        ("Classifier confidence", classifier_confidence, "DESC"),
        ("Stable region order", f"{alias}.id", "ASC"),
    ]


def primary_order_sql(alias="detections", *, floor=None):
    """``primary_terms`` as an ORDER BY list; pass the ``floor`` the query keeps regions at."""
    return ", ".join(f"{expr} {direction}" for _, expr, direction in primary_terms(alias, floor=floor))


def subject_rank_sql(alias="detections", *, floor=None):
    """The detection's position among its photo's rows in ``primary_order_sql``
    (1 = primary), as a window expression over the rows the query keeps."""
    return f"ROW_NUMBER() OVER (PARTITION BY {alias}.photo_id ORDER BY {primary_order_sql(alias, floor=floor)})"


def measured_subject_sql(alias="detections", *, rescue=True):
    """The regions that may be the subject a photo's mask and eye were measured on.

    Binds one parameter, the library's detector floor. A region at the
    floor qualifies. With ``rescue`` (the library has weak-detection rescue
    on), so does a MegaDetector or reviewer animal region at the lower floor
    the photo's stored subject policy records: the mask stage writes that
    policy (``photo_subject_state`` with ``detector_model`` set) only for a
    frame it validated as a weak-detection rescue, and every other sync of
    the photo's subject writes the policy without a detector. A floor the
    workspace later raised is therefore not a rescue, and a subject that no
    longer reaches it does not qualify. A region kept as a subject
    (``kept_subject``) qualifies below the floor either way.
    """
    local = f"{alias}.detector_model != 'full-image'"
    retained = retained_region_sql(alias)
    if not rescue:
        return f"{local} AND {retained}"
    return f"""{local} AND (({retained})
        OR ({alias}.category = 'animal'
            AND {alias}.detector_model IN ('megadetector-v6', 'reviewer-selected')
            AND EXISTS (SELECT 1 FROM photo_subject_state rescued
                         WHERE rescued.photo_id = {alias}.photo_id
                           AND rescued.detector_model = 'megadetector-v6'
                           AND {retained_region_sql(alias, floor="rescued.min_conf")})))"""
