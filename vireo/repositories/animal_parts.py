"""Identify a weak second box around part of a confidently detected animal.

MegaDetector sometimes boxes a swimming bird and its head separately. IoU
is small even when the entire head lies inside the bird. Containment by
itself is also common for two birds in a flock. Require a shared corner,
a much smaller area, an isolated pair and a clear detector preference.
Species guesses and the current primary are deliberately not inputs.
"""

from background_match import CONFIDENT_DETECTION


def _corner_sql(part: str, start: str, size: str) -> str:
    """Allow a small localization error, measured in units of the small box.

    The smaller of the two signed insets bounds both protrusion and the
    distance to the nearest edge. Apply on both axes to require a corner.
    """
    offset = f"({part}.box_{start} - body.box_{start})"
    extent = f"{part}.box_{size}"
    return f"""({extent} <= 0.8 * body.box_{size}
        AND MIN({offset}, body.box_{size} - {extent} - {offset})
            BETWEEN -0.04 * {extent} AND 0.08 * {extent})"""


def _independent_sql(part: str) -> str:
    """Do not detach a reviewed subject, even when its detector ID changed."""
    return f"""EXISTS (SELECT 1 FROM photo_subject_choices choice_part
                       WHERE choice_part.photo_id = {part}.photo_id AND choice_part.detection_id = {part}.id)
        OR EXISTS (SELECT 1 FROM detection_evidence_reviews er_part
                   WHERE er_part.detection_id = {part}.id AND er_part.decision != 'unreviewed')
        OR EXISTS (SELECT 1 FROM predictions pp JOIN prediction_review rev_part
                   ON rev_part.prediction_id = pp.id WHERE pp.detection_id = {part}.id
                   AND rev_part.status IN ('accepted', 'reviewed', 'rejected'))
        OR EXISTS (SELECT 1 FROM photo_keywords pk_part WHERE pk_part.photo_id = {part}.photo_id
                   AND CASE WHEN json_valid(pk_part.species_provenance)
                       THEN json_extract(pk_part.species_provenance, '$.detection_id') = {part}.id END)
        OR EXISTS (SELECT 1 FROM subject_observations obs_part
                   JOIN subject_identifications ident_part ON ident_part.observation_id = obs_part.id
                   WHERE obs_part.photo_id = {part}.photo_id AND obs_part.frame_id = {part}.frame_id
                     AND json_extract(obs_part.box, '$.x') = {part}.box_x
                     AND json_extract(obs_part.box, '$.y') = {part}.box_y
                     AND json_extract(obs_part.box, '$.w') = {part}.box_w
                     AND json_extract(obs_part.box, '$.h') = {part}.box_h)"""


def part_parent_sql(part: str) -> str:
    """Parent detection ID or NULL. The stronger box clears every floor the part clears.

    Only weak, unpromoted animal boxes can be parts. Only strong, direct
    detections can be parents, so the relation cannot chain. Reject broad
    scenery and ambiguous clusters with another plausible box inside.
    Keep the common single-box case cheap with an indexed same-photo probe.
    """
    return f"""CASE WHEN {part}.detector_model = 'megadetector-v6'
        AND {part}.category = 'animal' AND {part}.kept_subject = 0 AND {part}.subject_verdict IS NULL
        AND {part}.detector_confidence < {CONFIDENT_DETECTION}
        AND {part}.box_w > 0 AND {part}.box_h > 0
        THEN (SELECT body.id FROM detections body
              WHERE body.photo_id = {part}.photo_id AND body.detector_model = {part}.detector_model
                AND body.frame_id IS {part}.frame_id AND body.runtime_fingerprint = {part}.runtime_fingerprint
                AND body.category = 'animal' AND body.kept_subject = 0 AND body.subject_verdict IS NULL
                AND body.detector_confidence BETWEEN MAX({CONFIDENT_DETECTION}, {part}.detector_confidence + 0.2) AND 1
                AND body.box_w * body.box_h < 0.25
                AND body.box_x > 0 AND body.box_y > 0
                AND body.box_x + body.box_w < 1 AND body.box_y + body.box_h < 1
                AND {part}.box_w * {part}.box_h BETWEEN 0.08 * body.box_w * body.box_h
                                                      AND 0.30 * body.box_w * body.box_h
                AND {_corner_sql(part, 'x', 'w')} AND {_corner_sql(part, 'y', 'h')}
                AND NOT EXISTS (SELECT 1 FROM detections neighbor
                    WHERE neighbor.photo_id = body.photo_id AND neighbor.id NOT IN (body.id, {part}.id)
                      AND neighbor.category = 'animal' AND neighbor.subject_verdict IS NULL
                      AND (neighbor.detector_confidence >= {part}.detector_confidence / 2 OR neighbor.kept_subject = 1)
                      AND neighbor.box_x + neighbor.box_w / 2 BETWEEN body.box_x AND body.box_x + body.box_w
                      AND neighbor.box_y + neighbor.box_h / 2 BETWEEN body.box_y AND body.box_y + body.box_h)
                AND NOT ({_independent_sql(part)})
              LIMIT 1)
        END"""
