"""SQL fragments the photo queries share across repositories.

The column lists a photo row is read with (``PHOTO_COLS``, and
``PHOTO_DETAIL_COLS`` for the detail view), the date orderings, the
Life List ancestor suppression clause, the displayed-prediction confidence
expression, the location-keyword test, the inclusive date bound and the
empty-subject-mask test (``EMPTY_ACTIVE_MASK_SQL``).
``CollectionRepository``, ``PhotoRepository``, ``LocationRepository``,
``PredictionRepository``, ``SpeciesCurationRepository`` and
``PipelineFeaturesRepository`` import them from here.
"""

from repositories.prediction_review import prediction_review_join, prediction_review_status
from repositories.retained_regions import retained_region_sql

# Capture days use the camera's local calendar, even with a UTC offset.
# Validate the date portion separately so SQLite cannot shift it across midnight.
CAPTURE_DAY_SQL = """CASE WHEN date(substr(p.timestamp, 1, 10), '+0 days') = substr(p.timestamp, 1, 10)
                AND substr(p.timestamp, 1, 4) != '0000' THEN substr(p.timestamp, 1, 10) END"""

# Prefer a classifier's subject vector. A separate whole-frame search vector
# must never become a cached classification or score the same photo twice.
VISUAL_VECTOR = """e.variant IN ('', 'visual') AND (e.variant = '' OR NOT EXISTS (
    SELECT 1 FROM photo_embeddings subject
    WHERE subject.photo_id=e.photo_id AND subject.model=e.model AND subject.variant=''
))"""

# Separate indexed membership for whole folders and individual photos.
LIBRARY_VISIBLE = """(p.folder_id IN (SELECT folder_id FROM library_folders)
              OR p.id IN (SELECT photo_id FROM library_photos))"""


def keyword_photo_scope(workspace_id: int, *, library: bool) -> tuple[str, tuple[int, ...]]:
    """Count each photo once, including independent grants in the Library manager."""
    if library:
        return f"WHERE {LIBRARY_VISIBLE}", ()
    return ("JOIN photo_workspace_visibility wf ON wf.photo_id = p.id WHERE wf.workspace_id = ?",
            (workspace_id,))


# Keep the input snapshot identical on write and read. A primary switch,
# a new detector frame, or replacement of the original invalidates the
# answer even if the new detection happens to reuse the same SQLite id.
SEGMENTATION_INPUTS_SQL = """json_array(
    md.detector_model, md.runtime_fingerprint, md.frame_id,
    md.box_x, md.box_y, md.box_w, md.box_h,
    p.file_hash, p.file_size, p.file_mtime, p.companion_path)"""
CURRENT_SEGMENTATION_MISS_SQL = f"""(CASE WHEN p.segmentation_miss IS NULL THEN 0
    ELSE EXISTS (
        SELECT 1 FROM photo_subject_state ms
        JOIN detections md ON md.id = ms.detection_id AND md.photo_id = ms.photo_id
        WHERE ms.photo_id = p.id AND md.subject_verdict IS NULL
          AND md.id = json_extract(p.segmentation_miss, '$.detection_id')
          AND {SEGMENTATION_INPUTS_SQL} = json_extract(p.segmentation_miss, '$.inputs')
    ) END)"""

# A saved miss or a legacy active mask that covers no pixels.
# Segmentation found no subject there, so the measurements on that mask row
# and their copies on ``photos`` describe nothing: readiness, ranking and
# coverage read the photo as not analyzed. The test reads the mask row, not
# ``photos.subject_size``, which the detection stage also writes from the box.
EMPTY_ACTIVE_MASK_SQL = f"""({CURRENT_SEGMENTATION_MISS_SQL} OR EXISTS (
    SELECT 1 FROM photo_masks empty_mask
     WHERE empty_mask.photo_id = p.id
       AND empty_mask.variant = p.active_mask_variant
       AND empty_mask.path = p.mask_path
       AND empty_mask.subject_size = 0))"""

# Audit and track matching group camera clocks by the same body identifiers.
CAMERA_SERIAL_SQL = """COALESCE(
    json_extract(p.exif_data, '$.MakerNotes.SerialNumber'),
    json_extract(p.exif_data, '$.EXIF.SerialNumber'),
    json_extract(p.exif_data, '$.MakerNotes.BodySerialNumber'),
    json_extract(p.exif_data, '$.EXIF.BodySerialNumber'),
    json_extract(p.exif_data, '$.MakerNotes.CameraSerialNumber'),
    json_extract(p.exif_data, '$.EXIF.CameraSerialNumber'))"""

# Capture-time preview and the Audit must fingerprint the same source tags.
CAPTURE_TIME_STATE_SQL = """json_extract(p.exif_data,
    '$.EXIF.DateTimeOriginal', '$.EXIF.CreateDate', '$.EXIF.SubSecTimeOriginal',
    '$.EXIF.SubSecTime', '$.EXIF.OffsetTimeOriginal', '$.EXIF.OffsetTime',
    '$.EXIF.OffsetTimeDigitized', '$.Composite.GPSDateTime', '$.Composite.GPSLatitude',
    '$.Composite.GPSLongitude', '$.EXIF.ExposureTime', '$.EXIF.FNumber', '$.EXIF.ISO', '$.EXIF.Flash')"""

# Keep the evidence and the correction guard in sync. Multiple location tags
# can name unrelated places. Do not choose one by name, coordinates or recency.
CLOCK_PLACE_SQL = """(SELECT CASE WHEN COUNT(*) = 1
    THEN json_array(k.id, k.name, k.latitude, k.longitude, pk.source) END
    FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id
    WHERE pk.photo_id = p.id AND k.type = 'location')"""

# Columns to return in photo list queries (excludes large fields)
PHOTO_COLS = """id, folder_id, filename, extension, file_size, file_mtime, xmp_mtime,
                timestamp, width, height, rating, flag, thumb_path, sharpness,
                subject_sharpness, subject_size, quality_score,
                latitude, longitude, companion_path, working_copy_path,
                wildlife_excluded, miss_no_subject, miss_clipped, miss_oof,
                camera_make, camera_model, iso, lens, focal_length, aperture"""


# Columns for single-photo detail queries (includes exif_data JSON +
# eye-focus fields consumed by the review lightbox's crosshair overlay)
PHOTO_DETAIL_COLS = (
    PHOTO_COLS
    + ", exif_data, eye_x, eye_y, eye_conf, eye_tenengrad,"
    + " working_copy_failed_at, working_copy_failed_mtime,"
    + " working_copy_failed_source"
)


REVIEWED_GPS_EXISTS = "EXISTS (SELECT 1 FROM reviewed_gps g WHERE g.photo_id = p.id)"


def location_keyword_exists_sql(*, with_coordinates: bool = False) -> str:
    """``EXISTS`` test: the photo aliased ``p`` carries a location keyword.

    ``with_coordinates`` keeps only a structured location, one that supplies a
    latitude and longitude the map can place.

    ``CROSS JOIN`` fixes the join order: read the photo's own keywords, then
    look each one up by id. Both sides offer an index, and with no table
    statistics SQLite starts from the keyword side, walking every location
    keyword in the catalog and probing the photo for each one. A count over a
    workspace then costs photos times places instead of photos times the few
    keywords a photo carries.
    """
    coordinates = (
        " AND k_location.latitude IS NOT NULL AND k_location.longitude IS NOT NULL"
        if with_coordinates else ""
    )
    return (
        "EXISTS (SELECT 1 FROM photo_keywords pk_location"
        " CROSS JOIN keywords k_location ON k_location.id = pk_location.keyword_id"
        " WHERE pk_location.photo_id = p.id AND k_location.type = 'location'"
        f"{coordinates})"
    )


# Life-list ancestor suppression. Broadening the identification-keyword
# rank guard admits linked genus/family/class rows, but Lightroom catalog
# imports copy every ``includeParents`` ancestor onto the photo as a flat
# keyword (see ``vireo/catalog.py``) and the classifier already treats
# ancestor tags as "broader labels for the same taxon" rather than
# separate identifications (see ``_can_auto_accept_detection_prediction``
# in ``vireo/classify_job/store_predictions.py``). Without a hierarchy filter, a normal
# species-tagged robin would also inflate ``Turdus`` / ``Turdidae`` /
# ``Aves`` Life List buckets on those catalogs.
#
# Suppress a linked higher-rank taxonomy keyword on a photo whenever the
# same photo carries another linked taxonomy keyword whose taxon is a
# strict descendant of it. Species-rank keywords are never suppressed;
# unlinked keywords (``taxon_id IS NULL``) can't be checked for ancestry
# and pass through unchanged. The clause references outer aliases
# ``pk`` (photo_keywords) and ``k`` (keywords); callers don't need to
# join ``taxa`` themselves because the rank/ancestry checks resolve
# ``k.taxon_id`` via inner subqueries.
LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE = """
    AND NOT (
        k.taxon_id IS NOT NULL
        AND EXISTS (
            SELECT 1 FROM taxa t_sup_rank
            WHERE t_sup_rank.id = k.taxon_id
              AND t_sup_rank.rank IS NOT NULL
              AND t_sup_rank.rank != 'species'
        )
        AND EXISTS (
            SELECT 1 FROM photo_keywords pk_sup
            JOIN keywords k_sup ON k_sup.id = pk_sup.keyword_id
             AND (k_sup.is_species = 1 OR k_sup.type = 'taxonomy')
             AND k_sup.taxon_id IS NOT NULL
            WHERE pk_sup.photo_id = pk.photo_id
              AND k_sup.id != k.id
              AND k.taxon_id IN (
                  WITH RECURSIVE anc(id) AS (
                      SELECT parent_id FROM taxa
                       WHERE id = k_sup.taxon_id
                         AND parent_id IS NOT NULL
                      UNION ALL
                      SELECT t_anc.parent_id
                      FROM taxa t_anc JOIN anc a ON t_anc.id = a.id
                       WHERE t_anc.parent_id IS NOT NULL
                  )
                  SELECT id FROM anc
              )
        )
    )
"""


# A stored species choice can be keyed by the root spelling while the
# photo carries a differently named leaf of that same taxon.
REPRESENTATIVE_KEYWORD_MATCH = """(
    k.name = sr.species OR (k.taxon_id IS NOT NULL AND EXISTS (
        SELECT 1 FROM keywords root
        WHERE root.parent_id IS NULL AND (root.is_species = 1 OR root.type = 'taxonomy')
          AND root.taxon_id = k.taxon_id AND root.name = sr.species
    ))
)"""


def inclusive_date_to(date_to):
    """Pad a date_to bound so it includes sub-second timestamps.

    The frontend sends either 'YYYY-MM-DD' (date picker) or
    'YYYY-MM-DDTHH:MM:SS' (timeline click).  With sub-second precision
    timestamps like '23:59:59.500000', a naive '<= 23:59:59' comparison
    excludes them.  Append '.999999' so the bound covers the full second.
    Fractional seconds shorter than 6 digits are padded with '9's so that
    lexical comparison remains inclusive (e.g. '.5' → '.599999').
    """
    if date_to is None:
        return None
    if not isinstance(date_to, str):
        return None
    if len(date_to) == 10:  # bare date
        return date_to + "T23:59:59.999999"
    if len(date_to) == 19:  # date + time, no fractional seconds
        return date_to + ".999999"
    # Has fractional seconds — pad to 6 digits with '9' for inclusive upper bound
    dot_idx = date_to.rfind(".")
    if dot_idx >= 0:
        frac = date_to[dot_idx + 1:]
        if len(frac) < 6:
            return date_to + "9" * (6 - len(frac))
    return date_to


# SQLite can seek past undated photos on the timestamp index. Sorting by
# "timestamp IS NULL" first would force a sort of the entire result.
PHOTO_DATE_ASC_ORDER = "p.timestamp ASC NULLS LAST, p.filename ASC, p.id ASC"


PHOTO_DATE_DESC_ORDER = "p.timestamp DESC NULLS LAST, p.filename ASC, p.id ASC"


# A photo's "prediction confidence" is the score of the one prediction the UI
# presents as its strongest guess — not "some prediction row exists with this
# score". The eligibility gates are exactly the ones every other surface that
# speaks for the *displayed* prediction applies, so the sort key and the badge
# cannot rank a photo on a guess Browse hides:
#
# * ``species IS NOT NULL`` — a detection-only row ("animal", no species) is
#   not a species guess and has no confidence to rank by.
# * retained at the library's detector floor (confident enough, or a kept
#   region) — other detections are hidden everywhere (``detection_store.get_detections_for_photos``, the
#   dashboard counters, ``_prediction_exists``), so their predictions must
#   not position a card either.
# * status not ``rejected`` — a guess the user threw away must not keep the
#   photo at the top of a confidence sort.
# * status not ``alternative`` — runner-up rows are dropped from top-level
#   results by ``/api/predictions``, matching ``_prediction_exists``.
# * newest ``labels_fingerprint`` per (detection, classifier) — the same pin
#   ``get_top_prediction_for_photo`` and ``_prediction_exists`` use, so a
#   reclassified photo ranks on its current label set rather than on a
#   stale row left behind by the previous one.
#
# Correlates on the outer ``p.id``, so every caller must expose ``photos``
# (or a projection carrying ``id``) as ``p``. Takes the two parameters
# ``Database.top_prediction_confidence_params()`` returns, in that order.
# It is deliberately a correlated subquery rather than a grouped CTE: at 88k
# photos / 192k predictions the CTE form materializes every photo in the
# catalog (~0.35s even for a 60-photo folder), while the correlated form is
# index-driven per scoped row — 0.03s on a small workspace and no slower
# than the CTE on the largest one.
TOP_PREDICTION_CONFIDENCE_EXPR = f"""(
            SELECT MAX(conf_pr.confidence)
            FROM detections conf_d
            JOIN predictions conf_pr ON conf_pr.detection_id = conf_d.id
            {prediction_review_join('conf_pr', review_alias='conf_prv')}
            WHERE conf_d.photo_id = p.id
              AND {retained_region_sql('conf_d')}
              AND conf_pr.species IS NOT NULL
              AND {prediction_review_status('conf_prv')}
                  NOT IN ('rejected', 'alternative')
              AND conf_pr.labels_fingerprint = (
                  SELECT conf_pr2.labels_fingerprint FROM predictions conf_pr2
                  WHERE conf_pr2.detection_id = conf_pr.detection_id
                    AND conf_pr2.classifier_model = conf_pr.classifier_model
                  ORDER BY conf_pr2.created_at DESC, conf_pr2.id DESC
                  LIMIT 1
              )
        )"""
