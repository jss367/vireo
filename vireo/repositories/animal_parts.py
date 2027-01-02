"""Identify a weak second box around part of a confidently detected animal.

MegaDetector sometimes boxes a swimming bird and its head separately. IoU
is small even when the entire head lies inside the bird. Containment by
itself is also common for two birds in a flock. Require a shared corner,
a much smaller area, an isolated pair and a clear detector preference.
Species guesses and the current primary are deliberately not inputs.
"""

from background_match import CONFIDENT_DETECTION
from repositories.prediction_review import AUTO_MATCH_REVIEW_MARKER
from repositories.prediction_rules import DECIDED_PREDICTION_STATUSES
from species_memberships import FRAME_SPANNING_EXTENT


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
    decided = ", ".join(f"'{status}'" for status in DECIDED_PREDICTION_STATUSES)
    return f"""EXISTS (SELECT 1 FROM photo_subject_choices choice_part
                       WHERE choice_part.photo_id = {part}.photo_id AND choice_part.detection_id = {part}.id)
        OR EXISTS (SELECT 1 FROM detection_evidence_reviews er_part
                   WHERE er_part.detection_id = {part}.id AND er_part.decision != 'unreviewed')
        OR EXISTS (SELECT 1 FROM predictions pp JOIN prediction_review rev_part
                   ON rev_part.prediction_id = pp.id WHERE pp.detection_id = {part}.id
                   AND rev_part.status IN ({decided}) AND NOT (rev_part.status = 'accepted'
                       AND COALESCE(rev_part.individual, '') = '{AUTO_MATCH_REVIEW_MARKER}'))
        OR EXISTS (SELECT 1 FROM identified_regions linked WHERE linked.detection_id = {part}.id)"""


def part_parent_sql(part: str) -> str:
    """Parent detection ID or NULL. The stronger box clears every floor the part clears.

    Only weak, unpromoted animal boxes can be parts. Only strong, direct
    detections can be parents, so the relation cannot chain. Reject broad
    scenery and ambiguous clusters with another plausible box inside.
    The area band favors a substantial detail (roughly a third to half
    the linear size of the body). Larger fractions can be one bird inside
    a pair, and very small fractions could be distant animals. Ignore
    near-full-frame proposals when counting other animals.
    Keep the common single-box case cheap with an indexed same-photo probe.
    """
    return f"""CASE WHEN {part}.detector_model = 'megadetector-v6'
        AND {part}.category = 'animal' AND {part}.kept_subject = 0 AND {part}.subject_verdict IS NULL
        AND {part}.detector_confidence < {CONFIDENT_DETECTION}
        AND {part}.box_w > 0 AND {part}.box_h > 0
        THEN (SELECT CASE WHEN COUNT(*) = 1 THEN MIN(body.id) END FROM detections body
              WHERE body.photo_id = {part}.photo_id AND body.detector_model = {part}.detector_model
                AND body.frame_id IS {part}.frame_id AND body.runtime_fingerprint = {part}.runtime_fingerprint
                AND body.category = 'animal' AND body.kept_subject = 0 AND body.subject_verdict IS NULL
                AND body.detector_confidence BETWEEN MAX({CONFIDENT_DETECTION}, {part}.detector_confidence + 0.2) AND 1
                AND body.box_w * body.box_h < 0.25 AND MAX(body.box_w, body.box_h) < {FRAME_SPANNING_EXTENT}
                AND NOT EXISTS (SELECT 1 FROM detection_evidence_reviews er_body
                                WHERE er_body.detection_id = body.id AND er_body.decision = 'invalid_subject')
                AND body.box_x > 0 AND body.box_y > 0
                AND body.box_x + body.box_w < 1 AND body.box_y + body.box_h < 1
                AND {part}.box_w * {part}.box_h BETWEEN 0.08 * body.box_w * body.box_h
                                                      AND 0.30 * body.box_w * body.box_h
                AND {_corner_sql(part, 'x', 'w')} AND {_corner_sql(part, 'y', 'h')}
                AND NOT EXISTS (SELECT 1 FROM detections neighbor
                    WHERE neighbor.photo_id = body.photo_id AND neighbor.id NOT IN (body.id, {part}.id)
                      AND neighbor.category = 'animal' AND neighbor.subject_verdict IS NULL
                      AND neighbor.detector_model != 'full-image'
                      AND MIN(neighbor.box_w, neighbor.box_h) < {FRAME_SPANNING_EXTENT}
                      AND (neighbor.detector_confidence >= {part}.detector_confidence / 2 OR neighbor.kept_subject = 1)
                      AND neighbor.box_x + neighbor.box_w / 2 BETWEEN body.box_x AND body.box_x + body.box_w
                      AND neighbor.box_y + neighbor.box_h / 2 BETWEEN body.box_y AND body.box_y + body.box_h)
                AND NOT ({_independent_sql(part)}))
        END"""
