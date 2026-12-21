"""Read-only classifier samples shared by the catalog and the offline benchmark."""

from __future__ import annotations

import sqlite3

from repositories.prediction_review import CLASSIFIER_MATCH_SCORE_JOIN
from repositories.retained_regions import retained_region_sql
from species_identity import stored_taxonomy_evidence_sql


def reviewed_examples(conn: sqlite3.Connection, detector_floor: float) -> sqlite3.Cursor:
    """Current top guess per model, for one named species and one real detection.

    The targets are explicitly assigned tags, never inferred from review status
    (which includes automatic matches). Keep mistakes and out-of-list cases.
    Exclude ambiguous photos even when their second box is below the floor.
    """
    return conn.execute(
        f"""WITH tagged AS (
                SELECT pk.photo_id, t.name AS truth
                FROM photo_keywords pk JOIN keywords k ON k.id=pk.keyword_id
                LEFT JOIN taxa t ON t.id=k.taxon_id
                WHERE k.is_species=1 OR k.type='taxonomy'
                GROUP BY pk.photo_id HAVING COUNT(*)=1 AND t.rank='species' AND pk.source='manual'
            )
            SELECT p.id AS photo_id, p.folder_id, p.camera_model, p.timestamp, tagged.truth,
                   d.id AS detection_id, d.box_x, d.box_y, d.box_w, d.box_h,
                   pr.id, pr.species, pr.scientific_name, pr.classifier_model AS model,
                   pr.taxonomy_class, pr.taxonomy_kingdom, pr.source_taxon_id,
                   pr.labels_fingerprint, pr.confidence, pr.match_score,
                   cms.top_species, cms.score_kind, cms.max_match_score, cms.background_score, d.detector_confidence
            FROM tagged JOIN photos p ON p.id=tagged.photo_id
            JOIN detections d ON d.photo_id=p.id
            JOIN predictions pr ON pr.detection_id=d.id
            {CLASSIFIER_MATCH_SCORE_JOIN}
            WHERE d.category='animal' AND d.detector_model!='full-image'
              AND {retained_region_sql('d')}
              AND NOT EXISTS (SELECT 1 FROM detections other WHERE other.photo_id=d.photo_id
                              AND other.id!=d.id AND other.detector_model!='full-image')
              AND NOT EXISTS (SELECT 1 FROM detection_evidence_reviews e
                              WHERE e.detection_id=d.id AND e.decision IN ('invalid_subject','not_enough_evidence'))
              AND pr.labels_fingerprint!='legacy' AND pr.scientific_name IS NOT NULL
              AND pr.species IS NOT NULL AND pr.confidence BETWEEN 0 AND 1
              AND {stored_taxonomy_evidence_sql('pr')}
              AND pr.labels_fingerprint=(
                 SELECT r.labels_fingerprint FROM predictions r WHERE r.detection_id=d.id
                 AND r.classifier_model=pr.classifier_model ORDER BY r.created_at DESC, r.id DESC LIMIT 1)
              AND pr.id=(
                 SELECT r.id FROM predictions r WHERE r.detection_id=d.id
                 AND r.classifier_model=pr.classifier_model AND r.labels_fingerprint=pr.labels_fingerprint
                 ORDER BY r.confidence DESC, r.id DESC LIMIT 1)
            ORDER BY p.folder_id, p.camera_model, p.timestamp, p.id""",
        (detector_floor,),
    )
