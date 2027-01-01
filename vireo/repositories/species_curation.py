"""Persistence for species curation: a species' highlights and the Life List.

This module owns the SQL behind the curated-species features:

- ``species_representatives``: a species' highlights, catalog-wide (the
  photos chosen to show for it), with the eligibility-filtered reads
  (``get_highlights`` for the Highlights buckets, ``get_representative_lists``
  for confirmed species), the single-photo removal, the undo restore and the
  rename. Their order is decided by the comparisons in
  ``repositories.species_choices`` through ``species_preference.Preferences``;
  the newest selection leads among photos nobody has compared;
- ``photo_preferences``: the per-workspace preference rows kept for older
  callers, their clear and rename;
- the Life List and taxonomy-explorer reads (candidates, found taxa,
  uncounted identifications, class ancestors, best photo per taxon, locations,
  the per-photo eligible identifications);
- the two one-shot legacy backfills from ``photo_preferences``;
- the reads ``web/highlights.py`` runs: the Highlights relabel's curation
  snapshot (``preference_rows_for_photos`` and
  ``representative_rows_for_photos``) and the life-list preference
  eligibility check (``photo_is_life_list_preference_eligible``). Their SQL
  came from that module unchanged, except that chunking goes through
  ``self._chunks``.

The other method bodies were moved verbatim from ``Database``. The only edits are
``self._ws_id()`` -> ``self.workspace_id`` and ``NAME`` -> ``self.NAME`` for
the ``db`` module helpers and constants listed in ``__init__``; the SQL text,
parameter order, chunk sizes and commit placement are unchanged.

What deliberately stays on ``Database``:

- The catalog key, passed through ``Database._ws_id`` for library queries.
- Composition with other domains, on the same connection: species names
  canonicalize through a ``KeywordTaxonRepository``
  (``resolve_species_display``), folder subtrees come from
  ``repositories.folder_subtrees.folder_subtree_ids`` and the detector floor from
  ``repositories.effective_config``. This domain's own entry points that other
  methods compose with (``get_class_ancestors``,
  ``next_representative_order``, ``set_global_representative``,
  ``rename_representatives``) are called on the repository itself, so a
  patch of the ``SpeciesCurationRepository`` method reaches them.
- The methods with no SQL of their own: ``get_life_list_unmatched_species``,
  ``get_species_representatives`` and ``set_species_representative``.

No method here commits: the route or service that calls it owns the
transaction (``with db.transaction():``).
"""

import json

from edit_recipe import RecipeError, normalize_recipe
from keyword_normalization import keyword_match_key
from repositories import chunks
from repositories.collections import CollectionRepository
from repositories.effective_config import active_effective_config
from repositories.folder_subtrees import folder_subtree_ids
from repositories.keyword_taxa import KeywordTaxonRepository
from repositories.location_picks import (
    displaced_columns,
    location_pick_join,
    location_pick_order,
    picks_in_force,
)
from repositories.photo_sql import (
    CURRENT_SEGMENTATION_MISS_SQL,
    LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE,
    REPRESENTATIVE_KEYWORD_MATCH,
)
from repositories.photo_visibility import photo_visible_in_workspace_sql
from repositories.prediction_review import (
    CLASSIFIER_MATCH_SCORE_JOIN,
    prediction_review_join,
    prediction_review_status,
)
from repositories.repeated_background import mark_conflicts
from repositories.retained_regions import retained_region_sql
from repositories.species_choices import SpeciesChoiceRepository
from repositories.species_navigation import ancestor_identities
from repositories.subject_order import chosen_subject_sql, subject_rank_sql
from settings_source import config_value
from species_memberships import FRAME_SPANNING_EXTENT, photo_species_memberships, subject_from_row
from species_preference import Preferences
from species_presence import crop_geometry

#: The share of its box a mask fills when it outlines scenery, the share of the
#: frame for a box that spans the frame, and the smallest mask judged by its box.
SCENERY_BOX_FILL = 0.9
SCENERY_FRAME_FILL = 0.5
SCENERY_MASK_MIN_SIZE = 0.05

# ``get_highlights(eligible_only=True)``: the joins and filter that keep only
# highlights whose photo is not rejected and still in the bucket, and whose
# folder is reachable unless the caller also counts offline folders.
# The mask a photo's quality and eye measurements were taken on. Its prompt
# box is the subject those measurements describe, so its size says whether
# the eye window could resolve an eye (``scoring.eye_measurement_reliable``).
ACTIVE_MASK_JOIN = """LEFT JOIN photo_masks pm ON pm.photo_id = p.id
                AND pm.variant = p.active_mask_variant AND pm.path = p.mask_path"""
# 1 when that mask covers no pixels: segmentation found no subject, so the
# row's quality measurements describe nothing and the ranking reads the photo
# as not analyzed (``highlights_payload``).
EMPTY_MASK_COLUMN = f"({CURRENT_SEGMENTATION_MISS_SQL} OR COALESCE(pm.subject_size = 0, 0)) AS empty_subject_mask"
# 1 when that mask outlines scenery. An animal leaves the corners of its box
# empty. Segmentation that finds none returns the water, sky or brush, which
# fills the box, or most of a frame-sized one. Tiny masks are left out because
# a few pixels can fill a box by rounding, and so is a box a person drew.
SCENERY_MASK_COLUMN = f"""COALESCE(pm.detector_model != 'reviewer-selected' AND (
                          pm.subject_size >= MAX({SCENERY_MASK_MIN_SIZE}, {SCENERY_BOX_FILL} * pm.prompt_w * pm.prompt_h)
                          OR (MIN(pm.prompt_w, pm.prompt_h) >= {FRAME_SPANNING_EXTENT}
                              AND pm.subject_size >= {SCENERY_FRAME_FILL})), 0) AS scenery_mask"""


def _resolved_taxon_sql(alias):
    """The ``taxa.id`` a Life List identification keyword stands for.

    A keyword's ``source_taxon_id`` (an iNat id) wins over its ``taxon_id``,
    so every Life List read — the entries, species paging and locations —
    groups a source-linked alias under the same taxon.
    """
    return (
        f"CASE WHEN {alias}.source_taxon_id IS NULL THEN {alias}.taxon_id"
        f" ELSE (SELECT id FROM taxa WHERE inat_id = {alias}.source_taxon_id) END"
    )


def _life_list_species_filter():
    """Match a requested Life List name directly or through a shared taxon."""
    return f"""
                 AND (
                     k.name = ?
                     OR (
                         {_resolved_taxon_sql('k')} IS NOT NULL
                         AND EXISTS (
                             SELECT 1 FROM keywords rk
                             WHERE {_resolved_taxon_sql('rk')} = {_resolved_taxon_sql('k')}
                               AND (rk.is_species = 1 OR rk.type = 'taxonomy')
                               AND rk.name = ?
                         )
                     )
                 )"""

_REACHABLE_FOLDER = "f.status IN ('ok', 'partial')"


def _folder_reachability(include_offline_folders):
    """The folder test of an eligibility read: reachable folders only, or
    every folder for a caller that also lists the photos in offline ones."""
    return "1 = 1" if include_offline_folders else _REACHABLE_FOLDER


def _highlight_eligibility_joins(include_offline_folders):
    return f"""
                   JOIN photos p ON p.id = sh.photo_id
                   JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                    AND wf.workspace_id = sh.workspace_id
                   JOIN folders f ON f.id = p.folder_id
                    AND {_folder_reachability(include_offline_folders)}"""


# Two-branch species eligibility. Accepted keyword compares
# exact: same-NOCASE homonyms preserved by the migration
# (legacy general ``Robin`` alongside taxonomy ``robin``) are
# genuinely different species — a stored highlight for
# ``Robin`` must not become eligible for a photo whose
# accepted keyword resolves to ``robin``. The taxon-linked
# fallback below (mirroring
# :meth:`get_representative_lists`) preserves that
# boundary: it only matches when a photo keyword's
# ``taxon_id`` links back to a root species keyword whose
# name equals ``sh.species``, so a photo carrying only
# ``robin`` still cannot satisfy a ``Robin`` highlight
# unless the two keywords share a taxon. It rescues the
# case where the retired duplicate-species repair detached
# the redundant root and the surviving hierarchical leaf
# has a different stored spelling from the canonical root
# (``verdin`` vs ``Verdin``), so a preserved highlight
# under ``Verdin`` still applies to that photo. Prediction
# fallback compares NOCASE: the classifier emits an
# external vocabulary spelling (e.g. ``Common Waxbill``)
# while sh.species stores the canonical keyword spelling
# (``Common waxbill``), so an exact compare would drop
# every highlight starred from an unconfirmed bucket.
# Applying NOCASE only to the fallback keeps the
# ambiguous-homonym boundary intact.
# The prediction subquery also routes ``pr.species`` through
# the same hierarchy-alias → root canonicalization
# ``resolve_species_display`` applies, so a highlight
# saved from a canonicalized prediction bucket (leaf
# ``Desert Verdin`` bucketed under root ``Verdin`` when the
# linked taxon has a top-level row) still matches on
# reload. ``COALESCE`` falls back to the raw prediction
# spelling whenever the alias has no linked species-rank
# root, mirroring ``add_highlight`` /
# ``collect_highlight_buckets``.
# The accepted-keyword branch mirrors
# :meth:`get_representative_lists`: restrict to
# species-rank taxonomy rows so a genus/family keyword named
# identically to a species curation key (e.g. a genus `Puma`
# row named `Puma`) does not satisfy a species highlight —
# sibling species queries already exclude that photo from the
# species bucket via `(t.rank = 'species' OR t.rank IS NULL)`.
# The prediction branch iterates each detection's top
# non-rejected prediction and checks whether its
# canonicalized species equals ``sh.species``. This mirrors
# :meth:`_highlight_subject_predictions` and the
# per-subject bucket memberships :func:`photo_species_memberships`
# opens, so a highlight saved from a second subject's bucket
# (an untagged photo's lower-confidence detection, or an
# already-tagged photo's secondary subject) survives on
# reload. Branch 2 therefore does not require the photo to
# be keyword-free: a Teal-tagged photo whose Wigeon subject
# predicts Wigeon can hold a Wigeon highlight that
# ``collect_highlight_buckets`` places in the Wigeon bucket.
# Whether it does is decided in ``get_highlights`` by the
# bucket rule itself (see ``_HIGHLIGHT_PREDICTION_MATCH``).
_HIGHLIGHT_KEYWORD_MATCH = """
                     EXISTS (
                         SELECT 1
                         FROM photo_keywords pk
                         JOIN keywords k ON k.id = pk.keyword_id
                          AND (k.is_species = 1 OR k.type = 'taxonomy')
                         LEFT JOIN taxa t ON t.id = k.taxon_id
                         WHERE pk.photo_id = sh.photo_id
                           AND (t.rank = 'species' OR t.rank IS NULL)
                           AND (
                               k.name = sh.species
                               OR (
                                   k.taxon_id IS NOT NULL
                                   AND EXISTS (
                                       SELECT 1 FROM keywords root
                                       WHERE root.parent_id IS NULL
                                         AND (root.is_species = 1
                                              OR root.type = 'taxonomy')
                                         AND root.taxon_id = k.taxon_id
                                         AND root.name = sh.species
                                   )
                               )
                           )
                     )"""
# A prefilter only: ``get_highlights`` keeps a row matched here alone (not
# by an accepted keyword) only when ``photo_species_memberships`` still puts
# its photo in that species' bucket. The bucket rule also requires another
# subject to account for the photo's keyword, which this SQL does not check.
_HIGHLIGHT_PREDICTION_MATCH = f"""
                     EXISTS (
                         SELECT 1
                         FROM detections d
                         JOIN predictions pr ON pr.detection_id = d.id
                         {prediction_review_join('pr', workspace='sh.workspace_id')}
                         WHERE d.photo_id = sh.photo_id
                           AND (d.detector_model = 'full-image' OR {retained_region_sql('d')})
                           AND pr.species IS NOT NULL
                           AND {prediction_review_status()} != 'rejected'
                           AND pr.labels_fingerprint = (
                               SELECT pr2.labels_fingerprint
                               FROM predictions pr2
                               WHERE pr2.detection_id = pr.detection_id
                                 AND pr2.classifier_model = pr.classifier_model
                               ORDER BY pr2.created_at DESC, pr2.id DESC
                               LIMIT 1
                           )
                           -- Top non-rejected prediction for THIS detection
                           -- (newest fingerprint per classifier model), or
                           -- the guess a location pick in force chose.
                           -- Mirrors _highlight_subject_predictions' per-
                           -- detection ROW_NUMBER() pick, so a photo
                           -- joins each subject's bucket.
                           AND pr.id = (
                               SELECT pr3.id
                               FROM predictions pr3
                               {prediction_review_join('pr3', review_alias='pr3_rev', workspace='sh.workspace_id')}
                               {location_pick_join('pr3.detection_id', 'lp3', workspace='sh.workspace_id', displaced=False)}
                               WHERE pr3.detection_id = pr.detection_id
                                 AND pr3.species IS NOT NULL
                                 AND {prediction_review_status('pr3_rev')} != 'rejected'
                                 AND pr3.labels_fingerprint = (
                                     SELECT pr4.labels_fingerprint
                                     FROM predictions pr4
                                     WHERE pr4.detection_id = pr3.detection_id
                                       AND pr4.classifier_model = pr3.classifier_model
                                     ORDER BY pr4.created_at DESC, pr4.id DESC
                                     LIMIT 1
                                 )
                               ORDER BY {location_pick_order('pr3', 'lp3')}
                               LIMIT 1
                           )
                           AND (EXISTS (
                               -- Another listed name of the species the
                               -- highlight is saved under
                               -- (``species_name_in_use``).
                               SELECT 1 FROM keywords named
                               JOIN taxa_common_names listed ON listed.taxon_id = named.taxon_id
                               WHERE named.name = sh.species
                                 AND (named.is_species = 1 OR named.type = 'taxonomy')
                                 AND listed.name = pr.species COLLATE NOCASE
                           ) OR sh.species = COALESCE(
                               (
                                   -- Root-first, exact spelling:
                                   -- mirror ``resolve_species_display``'s
                                   -- case 2 preference for an
                                   -- exact-spelling same-name top-level
                                   -- species row. Keeps intentional
                                   -- ASCII/typography homonyms (e.g.
                                   -- general ``Robin`` +
                                   -- taxonomy ``robin``) routed to
                                   -- their own stored spelling instead
                                   -- of collapsing them onto one.
                                   SELECT root_exact.name
                                   FROM keywords root_exact
                                   WHERE root_exact.name = pr.species
                                     AND root_exact.parent_id IS NULL
                                     AND (
                                         root_exact.is_species = 1
                                         OR root_exact.type = 'taxonomy'
                                     )
                                   ORDER BY (root_exact.type = 'taxonomy') DESC,
                                            root_exact.id ASC
                                   LIMIT 1
                               ),
                               (
                                   -- Root-first, NOCASE fallback:
                                   -- mirror
                                   -- ``resolve_species_display``'s
                                   -- case 1 — when a single same-name
                                   -- top-level species row exists,
                                   -- ``add_highlight`` stored
                                   -- the highlight under its stored
                                   -- spelling regardless of the
                                   -- caller's casing.
                                   SELECT root_direct.name
                                   FROM keywords root_direct
                                   WHERE root_direct.name = pr.species COLLATE NOCASE
                                     AND root_direct.parent_id IS NULL
                                     AND (
                                         root_direct.is_species = 1
                                         OR root_direct.type = 'taxonomy'
                                     )
                                   ORDER BY (root_direct.type = 'taxonomy') DESC,
                                            root_direct.id ASC
                                   LIMIT 1
                               ),
                               (
                                   -- Hierarchy-alias fallback:
                                   -- canonicalize only when the raw
                                   -- prediction label resolves to a
                                   -- unique linked taxon. See
                                   -- ``resolve_species_display``.
                                   SELECT root.name
                                   FROM keywords k_pred
                                   JOIN keywords root
                                     ON root.parent_id IS NULL
                                    AND root.taxon_id = k_pred.taxon_id
                                    AND (
                                        root.is_species = 1
                                        OR root.type = 'taxonomy'
                                    )
                                   WHERE k_pred.name = pr.species COLLATE NOCASE
                                     AND k_pred.parent_id IS NOT NULL
                                     AND k_pred.taxon_id IS NOT NULL
                                     AND (
                                         k_pred.is_species = 1
                                         OR k_pred.type = 'taxonomy'
                                     )
                                     AND (
                                         SELECT COUNT(DISTINCT k2.taxon_id)
                                         FROM keywords k2
                                         WHERE k2.name = pr.species COLLATE NOCASE
                                           AND k2.parent_id IS NOT NULL
                                           AND k2.taxon_id IS NOT NULL
                                           AND (
                                               k2.is_species = 1
                                               OR k2.type = 'taxonomy'
                                           )
                                     ) = 1
                                   ORDER BY root.id
                                   LIMIT 1
                               ),
                               pr.species
                           ) COLLATE NOCASE)
                     )"""
_HIGHLIGHT_ELIGIBILITY_FILTER = f"""
                 AND COALESCE(p.flag, 'none') != 'rejected'
                 AND (
{_HIGHLIGHT_KEYWORD_MATCH}
                     OR
{_HIGHLIGHT_PREDICTION_MATCH}
                 )"""


# ``get_representative_lists(eligible_only=True)``: the filter that keeps only
# representatives whose photo still shows the species.
# Accept a hierarchy leaf whose taxon links back to a root
# identification with the curation-keyed name. After
# the retired duplicate-species repair detached a redundant root but
# leaves the hierarchical leaf attached, the leaf's stored
# spelling may differ from the root ("verdin" vs "Verdin"), yet
# the photo still represents the same identification via a
# shared taxon_id. An exact k.name = sr.species compare would
# then silently drop that photo from Life List / Representative
# eligibility even though curation was intentionally preserved
# on the root key.
# Eligibility mirrors :meth:`get_life_list_candidates`,
# :meth:`get_photo_life_list_species`, and
# ``_photo_can_be_life_list_preference`` — all admit linked
# higher-rank taxonomy identifications (genus, family, class,
# …). Without this, a just-saved representative for a
# higher-rank Life List entry would be dropped by the
# eligible-only reader that ``GET /api/photos/<id>`` uses to
# decide ``is_current_photo``, so the shared Set Representative
# affordance would keep offering the write even after it had
# already succeeded. The shared ancestor-suppression clause is
# appended so an ancestor keyword (``Aves``) does not survive
# eligibility when the same photo also carries a descendant
# identification (``American Robin``) — otherwise the class
# bucket the Life List query already hides would still show a
# current representative here.
def _representative_eligibility_filter(include_offline_folders=False):
    return f"""
                 AND COALESCE(p.flag, 'none') != 'rejected'
                 AND {_folder_reachability(include_offline_folders)}
                 AND EXISTS (
                     SELECT 1
                     FROM photo_keywords pk
                     JOIN keywords k ON k.id = pk.keyword_id
                      AND (k.is_species = 1 OR k.type = 'taxonomy')
                     WHERE pk.photo_id = sr.photo_id
                       AND {REPRESENTATIVE_KEYWORD_MATCH}
                       {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
                 )"""


def _placeholders(values):
    """``?, ?, ...`` for an IN list, which SQLite plans as equality lookups."""
    return ", ".join("?" for _ in values) or "NULL"


def _life_list_trip_filter(trip):
    """Narrow candidates before ranking, pagination, and observation preparation."""
    sql = ""
    params = ()
    relation = trip.get("relation")
    if relation is not None and not relation.entire_library:
        sql += f" AND p.id IN ({relation.sql})"
        params += tuple(relation.params)
    if trip.get("folder_ids") is not None:
        sql += " AND p.folder_id IN (SELECT value FROM json_each(?))"
        params += (json.dumps(trip["folder_ids"]),)
    if trip.get("taxon_ids") is not None:
        sql += " AND k.taxon_id IN (SELECT value FROM json_each(?))"
        params += (json.dumps(trip["taxon_ids"]),)
    for key, operator in (("date_from", ">="), ("date_to", "<=")):
        if trip.get(key):
            sql += f" AND substr(p.timestamp, 1, 10) {operator} ?"
            params += (trip[key],)
    if trip.get("location_id"):
        sql += " AND EXISTS (SELECT 1 FROM photo_keywords loc WHERE loc.photo_id=p.id AND loc.keyword_id=?)"
        params += (trip["location_id"],)
    return sql, params


class SpeciesCurationRepository:
    def __init__(self, conn, resolve_workspace_id):
        self.conn = conn
        self._resolve_workspace_id = resolve_workspace_id
        # Species names canonicalize through the keyword-taxa repository on
        # the same connection.
        self._keyword_taxa = KeywordTaxonRepository(conn)

    @property
    def workspace_id(self):
        """The fixed catalog key for library queries."""
        return self._resolve_workspace_id()

    def effective_config(self):
        """The global settings with the library's overrides applied."""
        return active_effective_config(self.conn, self._resolve_workspace_id)

    def _detector_floor(self):
        return config_value(self.effective_config(), "detector_confidence")

    def next_representative_order(self):
        row = self.conn.execute(
            "SELECT COALESCE(MAX(selected_order), 0) + 1 AS next_order "
            "FROM species_representatives"
        ).fetchone()
        return int(row["next_order"] or 1)

    def capture_years(self):
        """Capture years available to the library, independent of the selected filters."""
        return [row[0] for row in self.conn.execute(
            """SELECT DISTINCT substr(p.timestamp, 1, 4) AS year
               FROM photo_workspace_visibility wf JOIN photos p ON p.id = wf.photo_id
               WHERE wf.workspace_id = ?
                 AND p.timestamp GLOB '[1-9][0-9][0-9][0-9]-*'
               ORDER BY year DESC""",
            (self.workspace_id,),
        )]

    def get_highlights_candidates(
        self, folder_id, min_quality=0.0, photo_id=None, rules=None,
        collection_id=None, *, photo_ids=None, include_offline_folders=False,
    ):
        """Return photos eligible for highlights selection.

        Photos sit in reachable folders unless ``include_offline_folders`` is
        set. Each row's ``folder_status`` says which kind its folder is.

        When ``folder_id`` is an int, returns photos in that folder and its
        descendant folders. When ``folder_id`` is ``None``, returns photos
        across every folder visible in the library. When
        ``photo_id`` is set, the result is additionally restricted to that
        single photo so the photo-detail endpoint can compute its highlight
        eligibility without rebuilding every workspace bucket; ``photo_ids``
        restricts it to a set of photos the same way. ``rules`` (a
        universal-filter rule tree) and ``collection_id`` restrict the result
        further, exactly as they restrict Browse's grid; both raise
        ``ValueError`` on a malformed tree or an unknown collection.

        Each row is a dict that carries every species the photo holds:

          * ``species_names`` — the photo's accepted species keywords, most
            recently tagged first (empty if none accepted)
          * ``subject_predictions`` — one entry per detection: that
            detection's top-confidence non-rejected prediction from its
            latest label set (``detection_id``, ``prediction_id``,
            ``species``, ``confidence``), highest confidence first. Real
            detections use the library's detector floor; full-image anchors
            remain eligible. Accepted keywords are unaffected.
          * ``subject_box_w`` / ``subject_box_h`` — the box the active mask
            was prompted with, as fractions of the frame (NULL without one);
            with ``eye_x``, ``eye_y`` and ``eye_conf`` they say whether the
            eye measurement can be trusted; ``exif_data`` carries the
            orientation that puts ``width`` / ``height`` in the upright
            frame the box is measured in
          * ``crop_geometry`` — the crop of the photo's edit recipe with the
            rotation, flips and straighten applied before it
            (``species_presence.crop_geometry``), None for an uncropped
            photo. With each subject's box it says which regions the crop
            still shows.

        and, for callers that only want one species per photo, the primary
        of each: ``species`` (the most recent accepted keyword, NULL if
        none) and ``prediction_id`` / ``predicted_species`` /
        ``predicted_confidence`` (the top subject prediction, NULL if none).

        Photos with ``quality_score >= min_quality`` that are not
        user-rejected are returned. When ``min_quality <= 0`` (the default),
        photos with no ``quality_score`` yet (not analyzed) are also included
        so picks and other unscored photos still surface on the Highlights
        page; raising the quality floor above 0 excludes them, since they have
        no measured quality to compare. The API layer applies the final
        highlights ranking because it combines these persisted quality fields
        with prediction confidence and user ratings.
        """
        scope_sql, scope_params = self._highlight_scope(
            folder_id, photo_id, min_quality, rules, collection_id,
            photo_ids=photo_ids, include_offline_folders=include_offline_folders,
        )
        cursor = self._highlight_candidate_rows(scope_sql, scope_params)
        columns = [column[0] for column in cursor.description]
        rows = [dict(zip(columns, row, strict=True)) for row in cursor]
        if not rows:
            return []
        # Resolve visibility, folder descendants and collection rules once.
        # One JSON parameter also covers scopes beyond SQLite's bind limit.
        scope_sql = "SELECT value AS id FROM json_each(?)"
        scope_params = (json.dumps([row["id"] for row in rows]),)
        species_names = self._highlight_species_names(scope_sql, scope_params)
        subjects = self._highlight_subject_predictions(
            self.workspace_id, scope_sql, scope_params,
        )
        crops = self._highlight_crop_geometry(scope_sql, scope_params)
        located = self._photos_with_animal_box(scope_sql, scope_params)
        for row in rows:
            names = species_names.get(row["id"], [])
            preds = subjects.get(row["id"], [])
            row["species_names"] = names
            row["subject_predictions"] = preds
            row["crop_geometry"] = crops.get(row["id"])
            row["animal_located"] = row["id"] in located
            row["species"] = names[0] if names else None
            top = preds[0] if preds else None
            row["prediction_id"] = top["prediction_id"] if top else None
            row["predicted_species"] = top["species"] if top else None
            row["predicted_confidence"] = top["confidence"] if top else None
        return rows

    def get_missing_folder_highlight_folders(
        self, folder_id, min_quality=0.0, rules=None, collection_id=None,
    ):
        """The folders marked missing that hold photos of a Highlights scope.

        ``get_highlights_candidates`` leaves out every photo whose folder is
        not reachable (any status other than ``ok`` or ``partial``). This
        counts, for the same scope and filters, the photos that rule alone
        left out: one dict per folder (``id``, ``name``, ``path``, ``status``,
        ``photo_count``), by path. Rejected photos are not counted, as they
        would not be candidates in a reachable folder either.
        """
        scope_sql, scope_params = self._highlight_scope(
            folder_id, None, min_quality, rules, collection_id,
            missing_folders=True,
        )
        rows = self.conn.execute(
            f"""WITH scope AS ({scope_sql})
               SELECT f.id, f.name, f.path, f.status, COUNT(*) AS photo_count
               FROM scope
               JOIN photos p ON p.id = scope.id
               JOIN folders f ON f.id = p.folder_id
               GROUP BY f.id
               ORDER BY f.path, f.id""",
            scope_params,
        ).fetchall()
        return [dict(row) for row in rows]

    def get_missing_folder_species_names(
        self, folder_id, min_quality=0.0, rules=None, collection_id=None,
    ):
        """The confirmed species on the photos
        ``get_missing_folder_highlight_folders`` counts.

        ``{photo_id: {"folder_id": id, "species_names": [name, ...]}}`` for
        each such photo that carries a species-rank keyword, the names most
        recently tagged first.
        """
        scope_sql, scope_params = self._highlight_scope(
            folder_id, None, min_quality, rules, collection_id,
            missing_folders=True,
        )
        names = self._highlight_species_names(scope_sql, scope_params)
        if not names:
            return {}
        folders = self.conn.execute(
            "SELECT p.id, p.folder_id FROM photos p "
            "WHERE p.id IN (SELECT value FROM json_each(?))",
            (json.dumps(list(names)),),
        ).fetchall()
        return {
            row["id"]: {"folder_id": row["folder_id"], "species_names": names[row["id"]]}
            for row in folders
        }

    def _highlight_scope(
        self, folder_id, photo_id, min_quality, rules, collection_id,
        *, missing_folders=False, photo_ids=None, include_offline_folders=False,
    ):
        """``(sql, params)`` selecting the ids of the photos in a Highlights scope.

        The photos sit in reachable folders; ``missing_folders=True`` selects
        the complement instead, the scope's photos whose folder is marked
        missing, and ``include_offline_folders=True`` selects both.
        """
        ws = self.workspace_id
        if folder_id is None:
            folder_filter = ""
            folder_params = ()
        else:
            subtree = folder_subtree_ids(self.conn, self.workspace_id, folder_id)
            placeholders = ",".join("?" for _ in subtree)
            folder_filter = f"AND p.folder_id IN ({placeholders})"
            folder_params = tuple(subtree)
        if photo_id is None:
            photo_filter = ""
            photo_params = ()
        else:
            photo_filter = "AND p.id = ?"
            photo_params = (photo_id,)
        if photo_ids is not None:
            photo_filter += " AND p.id IN (SELECT value FROM json_each(?))"
            photo_params += (json.dumps([int(pid) for pid in photo_ids]),)
        rules_filter, rules_params = self._rules_scope_filter(
            rules, collection_id,
            include_offline_folders=missing_folders or include_offline_folders,
        )
        if missing_folders:
            folder_status = "(f.status IS NULL OR f.status NOT IN ('ok', 'partial'))"
        else:
            folder_status = _folder_reachability(include_offline_folders)
        visibility_join = "JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
        membership = "wf.workspace_id = ?"
        workspace_params = (ws,)
        if photo_id is not None or photo_ids is not None:
            visibility_join = ""
            membership = photo_visible_in_workspace_sql("p.id")
            workspace_params = (ws, ws)
        scope_sql = f"""SELECT p.id
               FROM photos p
               {visibility_join}
               JOIN folders f ON f.id = p.folder_id AND {folder_status}
               WHERE {membership}
                 {folder_filter}
                 {photo_filter}
                 AND (p.quality_score >= ?
                      OR (? <= 0 AND p.quality_score IS NULL))
                 AND (p.flag IS NULL OR p.flag != 'rejected')
                 {rules_filter}"""
        scope_params = (
            *workspace_params, *folder_params, *photo_params, min_quality, min_quality,
            *rules_params,
        )
        return scope_sql, scope_params

    def _rules_scope_filter(self, rules, collection_id, *, include_offline_folders=False):
        """``(sql, params)`` restricting ``p.id`` to a rule tree and a collection.

        Empty when neither is given. The membership test is a subquery with
        its own ``photos`` alias, so it composes with any outer query on
        ``p``. It matches photos in reachable folders only, unless
        ``include_offline_folders`` is set.
        """
        if rules is None and collection_id is None:
            return "", ()
        collections = CollectionRepository(self.conn, self._resolve_workspace_id)
        folder_join, join_clause, where, params = collections.build_query_from_rules(
            rules if rules is not None else [],
            include_offline_folders=include_offline_folders,
        )
        where, params = collections._append_collection_restriction(
            collection_id, where, params,
            include_offline_folders=include_offline_folders,
        )
        return (
            "AND p.id IN (SELECT DISTINCT p.id FROM photos p "
            f"{folder_join} {join_clause} {where})",
            tuple(params),
        )

    def _highlight_candidate_rows(self, scope_sql, scope_params):
        """The photo columns of ``get_highlights_candidates`` over its scope."""
        return self.conn.execute(
            f"""WITH scope AS ({scope_sql})
               SELECT p.id, p.folder_id, p.filename, p.extension,
                      p.timestamp, p.width, p.height, p.exif_data,
                      p.rating, p.flag,
                      f.name AS folder_name, f.path AS folder_path,
                      f.status AS folder_status,
                      p.thumb_path, p.quality_score, p.subject_sharpness,
                      p.subject_size, p.sharpness, p.phash_crop,
                      p.mask_path, p.subject_tenengrad, p.bg_tenengrad,
                      p.crop_complete, p.bg_separation,
                      p.subject_clip_high, p.subject_clip_low,
                      p.subject_y_median, p.noise_estimate,
                      p.eye_tenengrad, p.eye_x, p.eye_y, p.eye_conf,
                      p.subject_detail, p.subject_detail_px,
                      CASE WHEN pm.prompt_x IS NOT NULL
                                AND COALESCE(p.quality_score, p.subject_tenengrad) IS NOT NULL
                           THEN (SELECT CASE WHEN COUNT(*) = 1 THEN MIN(md.id) END
                                 FROM detections md
                                 WHERE md.photo_id = p.id AND md.category = 'animal'
                                   AND md.detector_model = pm.detector_model
                                   AND md.detector_model != 'full-image'
                                   AND md.box_x = pm.prompt_x AND md.box_y = pm.prompt_y
                                   AND md.box_w = pm.prompt_w AND md.box_h = pm.prompt_h)
                      END AS measured_detection_id,
                      choice.detection_id AS chosen_detection_id,
                      pm.prompt_w AS subject_box_w,
                      pm.prompt_h AS subject_box_h,
                      {EMPTY_MASK_COLUMN},
                      {SCENERY_MASK_COLUMN},
                      kw.keyword_names
               FROM scope
               JOIN photos p ON p.id = scope.id
               JOIN folders f ON f.id = p.folder_id
               {ACTIVE_MASK_JOIN}
               LEFT JOIN photo_subject_choices choice ON choice.photo_id = p.id
               LEFT JOIN (
                   SELECT pk.photo_id,
                          group_concat(DISTINCT k.name) AS keyword_names
                   FROM photo_keywords pk
                   JOIN keywords k ON k.id = pk.keyword_id
                   WHERE pk.photo_id IN (SELECT id FROM scope)
                   GROUP BY pk.photo_id
               ) kw ON kw.photo_id = p.id
               ORDER BY p.quality_score DESC""",
            scope_params,
        )

    def _highlight_species_names(self, scope_sql, scope_params):
        """``{photo_id: [name, ...]}``: each scoped photo's species-rank
        keywords, most recently tagged first."""
        names = {}
        for row in self.conn.execute(
            f"""WITH scope AS ({scope_sql})
               SELECT pk.photo_id, k.name
               FROM photo_keywords pk
               JOIN keywords k ON k.id = pk.keyword_id
               LEFT JOIN taxa t ON t.id = k.taxon_id
               WHERE pk.photo_id IN (SELECT id FROM scope)
                 AND (k.is_species = 1 OR k.type = 'taxonomy')
                 AND (t.rank = 'species' OR t.rank IS NULL)
               ORDER BY pk.photo_id, pk.rowid DESC""",
            scope_params,
        ):
            names.setdefault(row["photo_id"], []).append(row["name"])
        return names

    def _highlight_crop_geometry(self, scope_sql, scope_params):
        """``{photo_id: crop geometry}`` for the scoped photos whose edit
        recipe crops them. A stored recipe that no longer validates renders
        unedited, so it is read as uncropped here too."""
        crops = {}
        for row in self.conn.execute(
            f"""WITH scope AS ({scope_sql})
               SELECT r.photo_id, r.recipe_json
               FROM photo_edit_recipes r
               WHERE instr(r.recipe_json, '"crop"') > 0
                 AND r.photo_id IN (SELECT id FROM scope)""",
            scope_params,
        ):
            try:
                recipe = normalize_recipe(row["recipe_json"])
            except RecipeError:
                continue
            geometry = crop_geometry(recipe)
            if geometry:
                crops[row["photo_id"]] = geometry
        return crops

    def _photos_with_animal_box(self, scope_sql, scope_params):
        """The scoped photos in which the detector boxed an animal, whether
        or not a classifier has read the box yet."""
        return {row[0] for row in self.conn.execute(
            f"""WITH scope AS ({scope_sql})
               SELECT DISTINCT d.photo_id FROM detections d
               WHERE d.photo_id IN (SELECT id FROM scope) AND d.category = 'animal'
                 AND d.detector_model != 'full-image' AND {retained_region_sql('d')}""",
            (*scope_params, self._detector_floor()),
        )}

    def _highlight_subject_predictions(self, ws, scope_sql, scope_params):
        """``{photo_id: [subject, ...]}``: each scoped photo's detections'
        top non-rejected prediction with the region evidence
        ``species_memberships`` ranks by, in ``subject_evidence_order``
        (the photo's primary subject first, whole-frame rows last).

        ``runner_up_species`` / ``runner_up_confidence`` are the second guess
        of the classifier that made the top one (NULL when it stored only
        one). A second model's guess is never the runner-up: two models
        naming the same species would read as a choice between it and
        itself.

        A region with a location pick in force (``repositories.location_picks``)
        gives the pick, and the subject's ``location_pick`` names the model
        and the higher-scored guess it replaced."""
        # Rank retained regions before prediction filtering: an unclassified
        # or rejected primary must not promote a secondary into its place.
        subjects = {}
        rows = self.conn.execute(
            f"""WITH scope AS ({scope_sql}), ranked_detections AS (
                   SELECT d.*, {chosen_subject_sql("d")} AS subject_chosen,
                          {subject_rank_sql("d", floor=self._detector_floor())} AS subject_rank
                   FROM detections d
                   WHERE d.photo_id IN (SELECT id FROM scope)
                     AND (d.detector_model = 'full-image' OR {retained_region_sql('d')})
               )
               SELECT sub.photo_id, sub.detection_id, sub.id, sub.species,
                      sub.confidence, sub.detector_confidence, sub.detector_model,
                      sub.max_match_score, sub.background_score, sub.score_kind,
                      sub.box_x, sub.box_y, sub.box_w, sub.box_h,
                      sub.subject_chosen,
                      sub.subject_rank,
                      sub.runner_up_species, sub.runner_up_confidence,
                      sub.classifier_model, sub.displaced_species,
                      sub.displaced_confidence, sub.displaced_model
               FROM (
                   SELECT d.photo_id, d.id AS detection_id, pr.id, pr.species,
                          pr.classifier_model, {displaced_columns('pr')},
                          pr.confidence, d.detector_confidence, d.detector_model,
                          d.box_x, d.box_y, d.box_w, d.box_h,
                          d.subject_chosen, d.subject_rank,
                          cms.max_match_score, cms.background_score, cms.score_kind,
                          ROW_NUMBER() OVER (
                              PARTITION BY d.id
                              ORDER BY {location_pick_order('pr')}
                          ) AS rn,
                          LEAD(pr.species) OVER model_guesses AS runner_up_species,
                          LEAD(pr.confidence) OVER model_guesses AS runner_up_confidence
                   FROM ranked_detections d
                   JOIN predictions pr ON pr.detection_id = d.id
                   {prediction_review_join('pr')}
                   {location_pick_join('pr.detection_id')}
                   {CLASSIFIER_MATCH_SCORE_JOIN}
                   WHERE pr.species IS NOT NULL
                     AND {prediction_review_status()} != 'rejected'
                     AND pr.labels_fingerprint = (
                         SELECT pr2.labels_fingerprint FROM predictions pr2
                         WHERE pr2.detection_id = pr.detection_id
                           AND pr2.classifier_model = pr.classifier_model
                         ORDER BY pr2.created_at DESC, pr2.id DESC
                         LIMIT 1
                     )
                   WINDOW model_guesses AS (
                       PARTITION BY d.id, pr.classifier_model
                       ORDER BY pr.confidence DESC, pr.id DESC
                   )
               ) sub
               WHERE sub.rn = 1
               ORDER BY sub.photo_id, subject_rank""",
            (*scope_params, self._detector_floor(), ws, picks_in_force(self.effective_config()), ws),
        )
        # subject_rank is unique within each photo and leads the evidence key.
        for row in rows:
            subjects.setdefault(row["photo_id"], []).append(subject_from_row(row))
        mark_conflicts(self.conn, ws, self._detector_floor(), subjects)
        return subjects

    def highlight_subjects(self, rows_by_photo):
        """Apply the same neighborhood check to single-photo and Confirm reads."""
        subjects = {pid: [subject_from_row(r) for r in rows] for pid, rows in rows_by_photo.items()}
        mark_conflicts(self.conn, self.workspace_id, self._detector_floor(), subjects)
        return subjects

    def get_life_list_candidates(
        self, species=None, *, trip=None, photo_ids=None, include_offline_folders=False,
        include_rejected=False,
    ):
        """Return (photo x accepted-identification-keyword) life-list rows.

        Every non-rejected photo in a workspace-visible folder carrying an
        accepted identification keyword (``is_species = 1`` or
        ``type = 'taxonomy'``) produces one row per keyword. Taxonomy names
        and ranks ride along from ``taxa`` when the keyword is linked. Linked
        higher-rank identifications are included so the Life List can show and
        filter genus-, family-, and other non-species-level observations; the
        Explorer continues to count only species-rank taxa through
        :meth:`get_life_list_taxon_ids`.

        A linked higher-rank taxonomy keyword is suppressed when the same
        photo carries another linked taxonomy keyword whose taxon is a
        strict descendant of it, so a species-tagged robin also carrying
        Lightroom-imported ``includeParents`` ancestors (``Turdus`` /
        ``Turdidae`` / ``Aves``) or classifier-added broader labels does
        not inflate every ancestor rank's Life List bucket. See
        :data:`_LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE` for the shared
        SQL fragment.

        Pass photo_ids to intersect a Library view or page with eligible
        sightings before scoring. Unscored photos are eligible. Photos in
        folders that are not reachable are left out unless
        ``include_offline_folders`` is set, and rejected photos unless
        ``include_rejected`` is, for a caller about to change their flag.

        When ``species`` is provided, return the bucket for that species.
        A photo's surviving hierarchy leaf can have a different stored
        spelling from the canonical root keyword (``verdin`` vs
        ``Verdin``) after the retired duplicate-species repair detached the
        redundant root row, but curation stays keyed on the root spelling
        — so the filter also accepts any keyword whose ``taxon_id`` links
        back to an accepted keyword named ``species``. Otherwise
        ``/api/life-list/species?species=Verdin`` would 404 for photos
        whose only remaining tag is the hierarchy leaf.
        """
        ws = self.workspace_id
        if species is not None:
            species_filter = _life_list_species_filter()
            params = (ws, species, species)
        else:
            species_filter = ""
            params = (ws,)
        if photo_ids is not None:
            species_filter += " AND p.id IN (SELECT value FROM json_each(?))"
            params += (json.dumps(list(photo_ids)),)
        if trip:
            trip_filter, trip_params = _life_list_trip_filter(trip)
            species_filter += trip_filter
            params += trip_params
        return self.conn.execute(
            f"""SELECT p.id, p.folder_id, p.filename, p.timestamp,
                      p.rating, p.flag, p.quality_score,
                      p.subject_sharpness, p.subject_size, p.sharpness,
                      p.mask_path, p.subject_tenengrad, p.bg_tenengrad,
                      p.crop_complete, p.bg_separation,
                      p.subject_clip_high, p.subject_clip_low,
                      p.subject_y_median, p.noise_estimate,
                      p.eye_tenengrad, p.eye_x, p.eye_y, p.eye_conf,
                      p.subject_detail, p.subject_detail_px,
                      p.width, p.height, p.exif_data,
                      pm.prompt_w AS subject_box_w, pm.prompt_h AS subject_box_h,
                      {EMPTY_MASK_COLUMN},
                      {SCENERY_MASK_COLUMN},
                      k.name AS species, t.id AS taxon_id, t.inat_id,
                      t.rank AS taxon_rank, t.name AS scientific_name,
                      t.common_name
               FROM photo_keywords pk
               JOIN keywords k ON k.id = pk.keyword_id
                AND (k.is_species = 1 OR k.type = 'taxonomy')
               JOIN photos p ON p.id = pk.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                AND {_folder_reachability(include_offline_folders)}
               {ACTIVE_MASK_JOIN}
               LEFT JOIN taxa t ON t.id = {_resolved_taxon_sql('k')}
               WHERE {"1 = 1" if include_rejected else "COALESCE(p.flag, 'none') != 'rejected'"}
                 {species_filter}
                 {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
               ORDER BY k.name, p.timestamp""",
            params,
        ).fetchall()

    def get_life_list_keywords(self):
        """Accepted names and identities, the name to show for each taxon first.

        A keyword spelled like the taxon's common name comes first. Names of
        subspecies link to their species, so without that rule a species with
        a "Sitka black-tailed deer" keyword could be titled that instead of
        "Mule deer". Stable root spellings follow.

        Read catalog-wide so a paging request or a different workspace picks
        the same name even when only one alias has visible photos.
        """
        return self.conn.execute(
            f"""SELECT k.name AS species, t.id AS taxon_id
               FROM keywords k LEFT JOIN taxa t ON t.id = {_resolved_taxon_sql('k')}
               WHERE k.is_species = 1 OR k.type = 'taxonomy'
               ORDER BY (k.name = t.common_name COLLATE NOCASE) IS NOT 1,
                        (k.parent_id IS NOT NULL), k.id""",
        ).fetchall()

    def get_life_list_selections(self, species_names=None):
        """The highlight rows the library can see, newest selection first,
        read across aliases without changing stored keys.

        ``species_names`` restricts paging to the requested taxon's aliases,
        using one JSON parameter rather than a caller-sized list of SQL
        variables.
        """
        ws = self.workspace_id
        params = [ws]
        species_filter = ""
        if species_names is not None:
            species_filter = "AND s.species IN (SELECT value FROM json_each(?))"
            params.append(json.dumps(sorted(species_names)))
        return self.conn.execute(
            f"""SELECT s.species, s.photo_id
                FROM species_representatives s
                JOIN photo_workspace_visibility wf ON wf.photo_id = s.photo_id
                 AND wf.workspace_id = ?
                WHERE 1=1 {species_filter}
                ORDER BY s.selected_order DESC, s.id DESC""",
            params,
        ).fetchall()

    def get_explorer_root(self, name="Aves", rank="class"):
        """Return {id,name,common_name,rank} for the default explorer root class,
        or None when the reference taxonomy has not been downloaded."""
        row = self.conn.execute(
            "SELECT id, name, common_name, rank FROM taxa"
            " WHERE name = ? AND rank = ? LIMIT 1",
            (name, rank),
        ).fetchone()
        return dict(row) if row else None

    def get_life_list_taxon_ids(self):
        """Distinct species-rank taxa ids of library-scoped tagged species (same
        eligibility as get_life_list_candidates). Excludes species keywords with no
        taxon_id AND taxonomy tags that resolve to a taxon above species rank
        (genus, family, etc.). Higher-rank matches are surfaced via
        get_life_list_unmatched_species so the explorer's found/total math stays
        at species rank and non-species tags aren't silently undercounted."""
        ws = self.workspace_id
        rows = self.conn.execute(
            """SELECT DISTINCT k.taxon_id AS tid
               FROM photo_keywords pk
               JOIN keywords k ON k.id = pk.keyword_id
                AND (k.is_species = 1 OR k.type = 'taxonomy')
               JOIN taxa t ON t.id = k.taxon_id AND t.rank = 'species'
               JOIN photos p ON p.id = pk.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                AND f.status IN ('ok', 'partial')
               WHERE COALESCE(p.flag, 'none') != 'rejected'""",
            (ws,),
        ).fetchall()
        return {r["tid"] for r in rows}

    def get_life_list_uncounted_identifications(self):
        """Workspace identifications that cannot contribute a species count.

        Return dictionaries with the stored label, linked rank/taxon (when
        available), class ancestor, reason, and affected-photo count. The same
        per-photo ancestor suppression used by the Life List itself is applied
        here: an imported family/order keyword is not reported when that photo
        also carries a descendant identification. If at least one photo carries
        only the broader label, that label remains in the result with a count of
        the photos for which it is genuinely the most specific identification.
        """
        ws = self.workspace_id
        rows = self.conn.execute(
            f"""SELECT k.name AS name,
                      k.taxon_id AS taxon_id,
                      t.rank AS taxon_rank,
                      COUNT(DISTINCT p.id) AS photo_count
               FROM photo_keywords pk
               JOIN keywords k ON k.id = pk.keyword_id
                AND (k.is_species = 1 OR k.type = 'taxonomy')
               LEFT JOIN taxa t ON t.id = k.taxon_id
               JOIN photos p ON p.id = pk.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                AND f.status IN ('ok', 'partial')
               WHERE COALESCE(p.flag, 'none') != 'rejected'
                 AND (k.taxon_id IS NULL OR t.rank IS NULL OR t.rank != 'species')
                 {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
               GROUP BY k.name, k.taxon_id, t.rank
               ORDER BY k.name""",
            (ws,),
        ).fetchall()
        class_by_taxon = self.get_class_ancestors(
            [row["taxon_id"] for row in rows]
        )

        return [
            {
                "name": row["name"],
                "taxon_id": row["taxon_id"],
                "taxon_rank": row["taxon_rank"],
                "class": class_by_taxon.get(row["taxon_id"]),
                "reason": (
                    "higher_rank" if row["taxon_id"] is not None
                    and row["taxon_rank"] is not None else "unmatched"
                ),
                "photo_count": row["photo_count"],
                # Keep Browse handoffs compact even when this label affects
                # thousands of photos. The universal-filter engine expands
                # this token into the same server-side ancestor-suppression
                # predicate used by the count above.
                "filter_token": json.dumps(
                    {"name": row["name"], "taxon_id": row["taxon_id"]},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            }
            for row in rows
        ]

    def get_taxon_subtree(self, root_id, max_depth=12):
        """All taxa in the subtree rooted at root_id (inclusive), as dict rows
        with id, name, common_name, rank, parent_id. Uses the parent_id index."""
        # The depth cap is safe because the taxonomy loader keeps only major
        # ranks (see vireo/taxonomy.py MAJOR_RANK_LEVELS), giving a real
        # class->species depth of ~4. Raise the cap if intermediate ranks are
        # ever kept.
        return [dict(r) for r in self.conn.execute(
            """WITH RECURSIVE subtree(id, name, common_name, rank, parent_id, depth) AS (
                   SELECT id, name, common_name, rank, parent_id, 0
                   FROM taxa WHERE id = ?
                   UNION ALL
                   SELECT t.id, t.name, t.common_name, t.rank, t.parent_id, s.depth + 1
                   FROM taxa t JOIN subtree s ON t.parent_id = s.id
                   WHERE s.depth < ?
               )
               SELECT id, name, common_name, rank, parent_id FROM subtree""",
            (root_id, max_depth),
        ).fetchall()]

    def get_classes_for_taxa(self, taxon_ids):
        """Distinct class-rank ancestors of the given taxa, for the explorer's
        class selector. Returns [{id,name,common_name}] ordered by name.

        Callers pass the full life-list `found` set, which can exceed SQLite's
        bound-parameter limit on large life lists — chunk the seed IDs and
        merge the distinct classes across chunks so the endpoint doesn't 500.
        """
        ids = [t for t in taxon_ids if t is not None]
        if not ids:
            return []
        seen = {}
        for chunk in chunks(ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""WITH RECURSIVE up(id) AS (
                        SELECT id FROM taxa WHERE id IN ({placeholders})
                        UNION
                        SELECT t.parent_id FROM taxa t JOIN up u ON t.id = u.id
                        WHERE t.parent_id IS NOT NULL
                    )
                    SELECT DISTINCT t.id, t.name, t.common_name
                    FROM up u JOIN taxa t ON t.id = u.id
                    WHERE t.rank = 'class'""",
                chunk,
            ).fetchall()
            for r in rows:
                if r["id"] not in seen:
                    seen[r["id"]] = dict(r)
        return sorted(seen.values(),
                      key=lambda r: r["common_name"] or r["name"])

    def get_class_ancestors(self, taxon_ids):
        """Map each taxon id to its class-rank ancestor.

        Life List entries can be linked at any major rank, so preserve the
        starting taxon id while walking toward the root.  The depth cap mirrors
        :meth:`get_taxon_subtree` and also prevents malformed cyclic taxonomy
        data from making the recursive query run forever.
        """
        lineages = self.get_taxon_lineages(taxon_ids, ranks=("class",))
        return {tid: lineage["class"] for tid, lineage in lineages.items()}

    def get_ancestor_identities(self, identities):
        """``{identity: identities it is or sits below}`` (``inat:<id>`` / ``taxon:<id>``)."""
        return ancestor_identities(self.conn, identities)

    def get_taxon_lineages(self, taxon_ids, *, ranks=("class", "order", "family", "genus")):
        """Fetch the browsing hierarchy in batches, keyed by the original taxon ID."""
        ids = [taxon_id for taxon_id in taxon_ids if taxon_id is not None]
        if not ids:
            return {}
        lineages = {}
        rank_slots = ",".join("?" for _ in ranks)
        for chunk in chunks(ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""WITH RECURSIVE up(
                           origin_id, id, parent_id, rank, name, common_name, depth
                       ) AS (
                           SELECT id, id, parent_id, rank, name, common_name, 0
                           FROM taxa WHERE id IN ({placeholders})
                           UNION ALL
                           SELECT u.origin_id, t.id, t.parent_id, t.rank,
                                  t.name, t.common_name, u.depth + 1
                           FROM up u JOIN taxa t ON t.id = u.parent_id
                           WHERE u.depth < 12
                       )
                       SELECT origin_id, rank, id, name, common_name
                       FROM up WHERE rank IN ({rank_slots})""",
                [*chunk, *ranks],
            ).fetchall()
            for row in rows:
                lineages.setdefault(row["origin_id"], {}).setdefault(row["rank"], {
                    "id": row["id"],
                    "name": row["name"],
                    "common_name": row["common_name"],
                })
        return lineages

    def get_life_list_best_photo_by_taxon(self, taxon_ids):
        """Map taxon_id -> {id, filename} of a representative (highest quality_score,
        newest) library-scoped photo for that species. Missing taxa are absent."""
        ids = [t for t in taxon_ids if t is not None]
        if not ids:
            return {}
        ws = self.workspace_id
        best = {}
        # Chunk the IN list so we stay under SQLite's per-statement variable
        # limit (as low as 999 on some builds). Each taxon falls in exactly one
        # chunk, so first-row-per-taxon within a chunk is that taxon's global
        # best and chunk results merge without collision. The species-rank
        # explorer view can pass every found species in a class (1k+).
        for start in range(0, len(ids), 900):
            chunk = ids[start:start + 900]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT k.taxon_id AS tid, p.id, p.filename, p.quality_score, p.timestamp
                    FROM photo_keywords pk
                    JOIN keywords k ON k.id = pk.keyword_id AND k.taxon_id IN ({placeholders})
                    JOIN photos p ON p.id = pk.photo_id
                    JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                     AND wf.workspace_id = ?
                    JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok','partial')
                    WHERE COALESCE(p.flag, 'none') != 'rejected'
                    ORDER BY k.taxon_id,
                             COALESCE(p.quality_score, -1) DESC,
                             COALESCE(p.timestamp, '') DESC""",
                chunk + [ws],
            ).fetchall()
            for r in rows:
                if r["tid"] not in best:  # first row per taxon is the best by ORDER BY
                    best[r["tid"]] = {"id": r["id"], "filename": r["filename"]}
        return best

    def get_taxon_by_id(self, taxon_id):
        """Thin getter for a single taxon row (for non-default explorer roots)."""
        row = self.conn.execute(
            "SELECT id, inat_id, name, common_name, rank, parent_id FROM taxa WHERE id = ?",
            (taxon_id,),
        ).fetchone()
        return dict(row) if row else None

    def get_photo_life_list_species(self, photo_id):
        """Return this photo's lifelist-eligible identification names in the
        library, ordered by name.

        Same eligibility rule as :meth:`get_life_list_candidates`: an accepted
        identification keyword (``is_species = 1`` or ``type = 'taxonomy'``)
        on a non-rejected photo in a workspace-visible folder. Returns ``[]``
        when the photo carries no such identification (or is rejected /
        outside the library), which is exactly when no "Set Representative"
        affordance should appear. Linked higher-rank taxonomy identifications
        (genus, family, class, …) are included for the same reason they are
        in :meth:`get_life_list_candidates` — so a photo tagged only with a
        higher-rank identification exposes the shared representative row and
        can complete ``POST /api/photo-preferences`` for the entry it
        actually appears under on the Life List.

        Ancestor suppression mirrors :meth:`get_life_list_candidates`: a
        linked higher-rank taxonomy keyword on the photo is hidden when
        the photo also carries another linked taxonomy keyword whose
        taxon is a strict descendant of it, so the shared Set
        Representative row surfaces only under the specific
        identification the photo actually resolves to.

        Linked-taxon hierarchy leaves are canonicalized to the same-taxon
        root keyword's stored spelling — mirroring
        :meth:`get_species_keywords_for_photos` — so ``api_photo_detail`` can
        still match returned names against
        ``species_representative_lists``/``species_highlights``, which key on
        the canonical root. Without this, a photo whose only surviving species
        tag is a differently-spelled hierarchy leaf (``verdin`` after repair
        detached the ``Verdin`` root) would fail those lookups and the
        lightbox/context menu would offer to set it as representative again.

        Attached top-level rows keep their own stored spelling. When a photo
        carries a root alias such as ``Auriparus flaviceps`` and another root
        ``Verdin`` exists for the same taxon, curation writes preserve exact
        root-name matches, so rewriting the attached alias to an arbitrarily
        first same-taxon root would make representative/highlight state keyed
        to the actually attached name appear missing.

        Dedup identity mirrors :meth:`get_species_keywords_for_photos`:
        linked rows collapse by ``taxon_id`` and NULL-taxon rows key on
        the exact stored name. Two distinct linked homonyms (``Robin`` /
        ``robin`` pointing at different taxa) or preserved NULL-taxon case
        variants (root ``Foo`` alongside hierarchy leaf ``foo``) would
        otherwise collapse under an ASCII case-fold match key and hide
        one from ``api_photo_detail`` even though its keyword remains
        attached and its curation is keyed by the exact stored name.
        """
        ws = self.workspace_id
        rows = self.conn.execute(
            f"""SELECT k.name, k.parent_id, k.taxon_id
               FROM photo_keywords pk
               JOIN keywords k ON k.id = pk.keyword_id
                AND (k.is_species = 1 OR k.type = 'taxonomy')
               JOIN photos p ON p.id = pk.photo_id
                AND COALESCE(p.flag, 'none') != 'rejected'
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                AND f.status IN ('ok', 'partial')
               WHERE pk.photo_id = ?
                 {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
               ORDER BY CASE WHEN k.parent_id IS NULL THEN 1 ELSE 0 END,
                        k.id""",
            (ws, photo_id),
        ).fetchall()
        if not rows:
            return []
        taxon_ids = {r["taxon_id"] for r in rows if r["taxon_id"] is not None}
        canonical_roots = {}
        if taxon_ids:
            for chunk in chunks(list(taxon_ids)):
                placeholders = ",".join("?" for _ in chunk)
                root_rows = self.conn.execute(
                    f"""SELECT taxon_id, name FROM keywords
                        WHERE taxon_id IN ({placeholders})
                          AND parent_id IS NULL
                          AND (is_species = 1 OR type = 'taxonomy')
                        ORDER BY id""",
                    list(chunk),
                ).fetchall()
                for row in root_rows:
                    canonical_roots.setdefault(row["taxon_id"], row["name"])
        chosen = {}
        for r in rows:
            if r["taxon_id"] is not None:
                identity = ("taxon", r["taxon_id"])
                is_root = r["parent_id"] is None
                if is_root:
                    name = r["name"]
                else:
                    name = canonical_roots.get(r["taxon_id"], r["name"])
            else:
                identity = ("name", r["name"])
                name = r["name"]
            chosen.setdefault(identity, name)
        return sorted(chosen.values(), key=lambda n: keyword_match_key(n))

    def get_life_list_locations(self, species=None):
        """Return {identification name: [location names]} for legacy callers."""
        result = {}
        for row in self.get_life_list_location_rows(species):
            locations = result.setdefault(row["species"], [])
            if row["location"] not in locations:
                locations.append(row["location"])
        return result

    def get_life_list_location_rows(self, species=None):
        """Return identification name, taxon id, and location rows for the life list.

        A location is attributed to an identification when at least one
        workspace-visible, non-rejected photo carries both the
        identification keyword and a ``type = 'location'`` keyword.
        Higher-rank taxonomy identifications (genus, family, class, …) are
        eligible here for the same reason they are in
        :meth:`get_life_list_candidates` — so a genus-level entry rendered
        on the Life List keeps its location chips and CSV values instead of
        appearing with an empty ``locations`` list.

        When ``species`` is given, only that identification is scanned —
        used by the single-identification paging endpoint so incremental
        loads don't do catalog-wide work. Matching mirrors
        :meth:`get_life_list_candidates`: raw ``k.name`` first, then a
        taxon-linked alias fallback so a hierarchy leaf surviving repair
        (``verdin`` vs canonical root ``Verdin``) still contributes its
        location keywords to the requested bucket.

        Ancestor suppression also mirrors :meth:`get_life_list_candidates`:
        a linked higher-rank taxonomy keyword's locations are dropped
        when the same photo carries another linked taxonomy keyword whose
        taxon is a strict descendant of it, so ``Aves`` doesn't inherit
        every location where a robin was tagged.
        """
        ws = self.workspace_id
        species_filter = ""
        params = []
        if species:
            species_filter = _life_list_species_filter()
            params.extend([species, species])
        params.append(ws)
        return self.conn.execute(
            f"""SELECT DISTINCT k.name AS species, t.id AS taxon_id, lk.name AS location
               FROM photo_keywords pk
               JOIN keywords k ON k.id = pk.keyword_id
                AND (k.is_species = 1 OR k.type = 'taxonomy')
                {species_filter}
               LEFT JOIN taxa t ON t.id = {_resolved_taxon_sql('k')}
               JOIN photos p ON p.id = pk.photo_id
                AND COALESCE(p.flag, 'none') != 'rejected'
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                AND f.status IN ('ok', 'partial')
               JOIN photo_keywords plk ON plk.photo_id = p.id
               JOIN keywords lk ON lk.id = plk.keyword_id
                AND lk.type = 'location'
               WHERE 1=1
                 {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
               ORDER BY k.name, lk.name""",
            tuple(params),
        ).fetchall()

    def get_photo_preferences(self, purpose):
        """Return {species: photo_id} preferences for the library."""
        ws = self.workspace_id
        rows = self.conn.execute(
            """SELECT species, photo_id
               FROM photo_preferences
               WHERE workspace_id = ? AND purpose = ?""",
            (ws, purpose),
        ).fetchall()
        return {r["species"]: r["photo_id"] for r in rows}

    def get_globally_eligible_representatives(
        self, species=None, *, names=None, include_offline_folders=False,
    ):
        """``{species: [photo_id, ...]}`` of catalog-wide eligible representatives.

        Confirmed highlights use :meth:`get_representative_lists` eligibility
        without the library's visibility restriction. Prediction-held
        highlights count when eligible under :meth:`get_highlights` in any
        workspace that can see them, using that workspace's reviews and floor.
        Callers use the union as the traversal set when
        ranking, so comparisons chained through an intermediate representative
        visible only in another workspace still settle a scoped pair — the
        chain's photo is still chosen for the species, just not in sight.

        ``names`` keeps the rows stored under exactly those species names.
        ``include_offline_folders`` also counts the highlights whose folder
        is not reachable.
        """
        params: list = []
        species_filter = ""
        if species is not None:
            canonical = self._keyword_taxa.resolve_species_display(species)
            if canonical:
                species_filter = " AND sr.species = ?"
                params.append(canonical)
        if names is not None:
            names = list(names)
            species_filter += f" AND sr.species IN ({_placeholders(names)})"
            params.extend(names)
        rows = self.conn.execute(
            f"""SELECT sr.species, sr.photo_id
               FROM species_representatives sr
               JOIN photos p ON p.id = sr.photo_id
               JOIN folders f ON f.id = p.folder_id
                 {_representative_eligibility_filter(include_offline_folders)}
                 {species_filter}
               ORDER BY sr.species, sr.selected_order DESC, sr.id DESC""",
            tuple(params),
        ).fetchall()
        result: dict = {}
        for row in rows:
            ids = result.setdefault(row["species"], [])
            if row["photo_id"] not in ids:
                ids.append(row["photo_id"])
        # Every workspace that can see one of these highlights, by folder or
        # by a photo shared into it (what ``photo_workspace_visibility``
        # unions), read from the highlight rows outward.
        workspace_ids = [row[0] for row in self.conn.execute(
            f"""SELECT wf.workspace_id
                FROM species_representatives sr
                JOIN photos p ON p.id = sr.photo_id
                JOIN workspace_folders wf ON wf.folder_id = p.folder_id
                WHERE 1 = 1 {species_filter}
                UNION
                SELECT wp.workspace_id
                FROM species_representatives sr
                JOIN workspace_photos wp ON wp.photo_id = sr.photo_id
                WHERE 1 = 1 {species_filter}
                ORDER BY 1""",
            (*params, *params),
        )]
        for workspace_id in workspace_ids:
            # Resolve the detector floor from the catalog settings for this row.
            repository = SpeciesCurationRepository(self.conn, lambda ws=workspace_id: ws)
            for name, photo_ids in repository.get_highlights(
                species, eligible_only=True, names=names,
                include_offline_folders=include_offline_folders,
            ).items():
                ids = result.setdefault(name, [])
                ids.extend(pid for pid in photo_ids if pid not in ids)
        return result

    def get_representative_lists(
        self, eligible_only=False, species=None, ranked=True, *, include_offline_folders=False,
    ):
        """Return {species: [photo_id, ...]} representative photos.

        Representative markings are global, but this read is still scoped to
        the library's folders. Life List callers still apply these
        rows only to actual species buckets, so a representative row alone
        does not make an untagged species appear on the list. Item 0 is the
        main representative: lists follow the recorded comparisons
        (``species_preference.Preferences.rank`` over the photos returned),
        with the newest selection first among photos nobody has compared.
        ``ranked=False`` returns plain newest-selection order, for a caller
        that ranks a narrower set of photos itself.

        When ``eligible_only`` is true, omit preferences whose photo is
        rejected, unavailable, or no longer carries the stored species keyword.
        The preference row remains intact for undo. ``include_offline_folders``
        keeps the ones whose only fault is a folder that is not reachable.

        When ``species`` is given, only return rows for that species — used
        by the single-species Life List paging endpoint so incremental
        loads don't scan every species' representatives.
        """
        return self._representative_lists(eligible_only, species, ranked, include_offline_folders)

    def best_photo_ids_on_page(self, photo_ids: list[int]) -> set[int]:
        """Keep all competitors for each species on the page so a runner-up
        never becomes best by paging away from the actual winner.
        """
        rankings = self._representative_lists(
            eligible_only=True, species=None, ranked=True, include_offline_folders=False, for_photos=photo_ids,
        )
        return {ids[0] for ids in rankings.values() if ids}.intersection(photo_ids)

    def _representative_lists(self, eligible_only, species, ranked, include_offline_folders, *, for_photos=None):
        if species is not None:
            species = self._keyword_taxa.resolve_species_display(species)
        ws = self.workspace_id
        eligibility_filter = (
            _representative_eligibility_filter(include_offline_folders) if eligible_only else ""
        )
        species_filter = ""
        params = [ws, ws]
        if species:
            species_filter = " AND sr.species = ?"
            params.append(species)
        if for_photos is not None:
            species_filter += """ AND sr.species IN (
                SELECT species FROM species_representatives
                WHERE photo_id IN (SELECT value FROM json_each(?)))"""
            params.append(json.dumps(for_photos))
        rows = self.conn.execute(
            f"""SELECT sr.species, sr.photo_id
               FROM species_representatives sr
               JOIN photos p ON p.id = sr.photo_id
               JOIN folders f ON f.id = p.folder_id
               WHERE {photo_visible_in_workspace_sql("sr.photo_id")}
                 {eligibility_filter}
                 {species_filter}
               ORDER BY sr.species, sr.selected_order DESC, sr.id DESC""",
            tuple(params),
        ).fetchall()
        result = {}
        for row in rows:
            ids = result.setdefault(row["species"], [])
            if row["photo_id"] not in ids:
                ids.append(row["photo_id"])
        if ranked:
            self._rank_representative_lists(result)
        return result

    def _rank_representative_lists(self, lists):
        """Reorder each species' newest-first list by the comparisons."""
        if not any(len(ids) > 1 for ids in lists.values()):
            return
        comparisons = SpeciesChoiceRepository(self.conn).comparisons_by_species(set(lists))
        for name, ids in lists.items():
            lists[name] = list(Preferences(comparisons.get(name, ())).rank(ids, ids).order)

    def set_global_representative(self, species, photo_id):
        order = self.next_representative_order()
        self.conn.execute(
            """INSERT INTO species_representatives
                   (species, photo_id, selected_order, created_at, updated_at)
               VALUES (?, ?, ?, datetime('now'), datetime('now'))
               ON CONFLICT(species, photo_id) DO UPDATE SET
                   selected_order = excluded.selected_order,
                   updated_at = excluded.updated_at""",
            (species, photo_id, order),
        )

    def restore_representative(
        self, species, photo_id, selected_order=None,
    ):
        """Restore a global species_representatives row on undo.

        When ``selected_order`` is None (legacy edit-history payloads
        recorded before this field was captured), assign a fresh order via
        :meth:`set_global_representative` — preserving the older
        promote-to-newest behavior for those undos. Otherwise write the
        captured order so undoing a relabel of a secondary representative
        does not push it above the pre-existing primary.
        """
        if selected_order is None:
            self.set_global_representative(species, photo_id)
            return
        try:
            order = int(selected_order)
        except (TypeError, ValueError):
            self.set_global_representative(species, photo_id)
            return
        self.conn.execute(
            """INSERT INTO species_representatives
                   (species, photo_id, selected_order, created_at, updated_at)
               VALUES (?, ?, ?, datetime('now'), datetime('now'))
               ON CONFLICT(species, photo_id) DO UPDATE SET
                   selected_order = excluded.selected_order,
                   updated_at = excluded.updated_at""",
            (species, photo_id, order),
        )

    def set_photo_preference(self, purpose, species, photo_id):
        """Set the preferred photo for a species/purpose in the library.

        ``species`` is canonicalized to the spelling ``add_keyword`` would
        store (existing keyword row first, casing convention otherwise), so
        curation keys written from prediction-cased bucket labels — e.g.
        starring a photo in an unconfirmed ``Common Waxbill`` bucket — land
        on the same key the keyword row will use once the species is
        accepted. The eligible highlight/life-list queries compare these
        strings exact against ``keywords.name``.
        """
        species = self._keyword_taxa.resolve_species_display(species)
        ws = self.workspace_id
        self.conn.execute(
            """INSERT INTO photo_preferences
                   (workspace_id, purpose, species, photo_id, created_at, updated_at)
               VALUES (?, ?, ?, ?, datetime('now'), datetime('now'))
               ON CONFLICT(workspace_id, purpose, species) DO UPDATE SET
                   photo_id = excluded.photo_id,
                   updated_at = excluded.updated_at""",
            (ws, purpose, species, photo_id),
        )
        if purpose in {"species_representative", "life_list", "highlights"}:
            self.set_global_representative(species, photo_id)

    def clear_photo_preference(self, purpose, species):
        """Clear the preferred photo for a species/purpose in the library."""
        species = self._keyword_taxa.resolve_species_display(species)
        ws = self.workspace_id
        self.conn.execute(
            """DELETE FROM photo_preferences
               WHERE workspace_id = ? AND purpose = ? AND species = ?""",
            (ws, purpose, species),
        )

    def clear_representative(self, species):
        """Clear all representative photos for a species globally, and the
        choices that ranked them."""
        species = self._keyword_taxa.resolve_species_display(species)
        ws = self.workspace_id
        SpeciesChoiceRepository(self.conn).clear_for_representatives_of(species)
        self.conn.execute(
            "DELETE FROM species_representatives WHERE species = ?",
            (species,),
        )
        self.conn.execute(
            """DELETE FROM photo_preferences
               WHERE workspace_id = ?
                 AND species = ?
                 AND purpose IN ('species_representative', 'life_list', 'highlights')""",
            (ws, species),
        )

    def get_highlights(
        self, species=None, eligible_only=False, *, names=None, include_offline_folders=False,
    ):
        """``{species: [photo_id, ...]}``: each species' highlights that the
        library can see, newest selection first.

        A highlight is catalog-wide (a ``species_representatives`` row); this
        read keeps the ones on photos the library shows. Their order
        within a set of photos comes from the recorded comparisons
        (``species_preference.Preferences.rank``), which the caller applies
        to the photos it is showing; the order here is only the tie-break.

        When ``eligible_only`` is true, omit rejected photos and photos that
        are no longer in the species' Highlights bucket. Stored rows are kept
        intact so un-rejecting a photo restores its selection. A highlight
        held through an accepted keyword is matched in SQL; one held through
        a prediction is kept only while ``photo_species_memberships`` (the
        rule that builds the buckets) still puts the photo in that bucket.

        Eligibility mirrors :meth:`get_highlights_candidates` at the default
        quality floor: not-yet-analyzed (``quality_score IS NULL``) photos
        stay eligible, because they appear on the Highlights page and can be
        saved as highlights. Filtering them out here would silently drop a
        highlight the user just chose until analysis ran.

        ``names`` keeps the rows stored under exactly those species names.
        An eligible highlight sits in a reachable folder unless
        ``include_offline_folders`` is set.
        """
        if species is not None:
            species = self._keyword_taxa.resolve_species_display(species)
        ws = self.workspace_id
        joins = """
                   JOIN photo_workspace_visibility wf ON wf.photo_id = sh.photo_id
                    AND wf.workspace_id = sh.workspace_id"""
        eligibility_filter = ""
        keyword_match = "1"
        if eligible_only:
            joins = _highlight_eligibility_joins(include_offline_folders)
            eligibility_filter = _HIGHLIGHT_ELIGIBILITY_FILTER
            keyword_match = _HIGHLIGHT_KEYWORD_MATCH
        # The detector floor, then whether location picks are in force.
        eligibility_params = (
            (self._detector_floor(), picks_in_force(self.effective_config())) if eligible_only else ()
        )
        species_filter = "AND sh.species = ?" if species else ""
        species_params = (species,) if species else ()
        if names is not None:
            names = list(names)
            species_filter += f" AND sh.species IN ({_placeholders(names)})"
            species_params += tuple(names)
        # The eligibility SQL reads the library from the row it is checking.
        rows = self.conn.execute(
            f"""SELECT sh.species, sh.photo_id,
                      ({keyword_match}) AS keyword_match
               FROM (SELECT ? AS workspace_id, id, species, photo_id, selected_order
                     FROM species_representatives) sh
               {joins}
               WHERE 1 = 1 {species_filter}
               {eligibility_filter}
               ORDER BY sh.species, sh.selected_order DESC, sh.id DESC""",
            (ws, *species_params, *eligibility_params),
        ).fetchall()
        if eligible_only:
            rows = self._in_prediction_bucket(ws, rows)
        result = {}
        for r in rows:
            ids = result.setdefault(r["species"], [])
            if r["photo_id"] not in ids:
                ids.append(r["photo_id"])
        return result

    def _in_prediction_bucket(self, ws, rows):
        """Drop the prediction-held highlights whose photo is no longer in
        that species' bucket under ``photo_species_memberships``."""
        if all(r["keyword_match"] for r in rows):
            return rows
        scope_sql = "SELECT value AS id FROM json_each(?)"
        scope_params = (json.dumps(sorted({r["photo_id"] for r in rows if not r["keyword_match"]})),)
        names = self._highlight_species_names(scope_sql, scope_params)
        subjects = self._highlight_subject_predictions(ws, scope_sql, scope_params)
        cache = {}

        def canonicalize(name):
            if name not in cache:
                cache[name] = self._keyword_taxa.resolve_species_display(name)
            return cache[name]

        buckets_by_photo = {}
        kept = []
        for r in rows:
            if r["keyword_match"]:
                kept.append(r)
                continue
            pid = r["photo_id"]
            if pid not in buckets_by_photo:
                buckets_by_photo[pid] = {
                    keyword_match_key(m.species)
                    for m in photo_species_memberships({
                        "species_names": names.get(pid, []),
                        "subject_predictions": subjects.get(pid, []),
                    }, canonicalize)
                }
            if keyword_match_key(r["species"]) in buckets_by_photo[pid]:
                kept.append(r)
        return kept

    def remove_highlight(self, species, photo_id):
        """Take one photo off a species' highlights, catalog-wide.

        The comparisons around it are bridged first
        (``SpeciesChoiceRepository.forget_photo``), so the highlights it sat
        between keep their order. Returns the number of rows removed.
        """
        species = self._keyword_taxa.resolve_species_display(species)
        if self.conn.execute(
            "SELECT 1 FROM species_representatives WHERE species = ? AND photo_id = ?",
            (species, photo_id),
        ).fetchone() is None:
            return 0
        SpeciesChoiceRepository(self.conn).forget_photo(species, photo_id)
        cur = self.conn.execute(
            "DELETE FROM species_representatives WHERE species = ? AND photo_id = ?",
            (species, photo_id),
        )
        self.conn.execute(
            """DELETE FROM photo_preferences
               WHERE species = ? AND photo_id = ?
                 AND purpose IN ('species_representative', 'life_list', 'highlights')""",
            (species, photo_id),
        )
        return cur.rowcount

    def rename_photo_preferences(
        self, old_species, new_species, photo_workspace_pairs=None,
    ):
        """Rename stored representative-photo preferences across workspaces."""
        if not old_species or not new_species or old_species == new_species:
            return 0
        global_photo_ids = None
        if photo_workspace_pairs is not None:
            global_photo_ids = sorted({
                photo_id for photo_id, _workspace_id in photo_workspace_pairs
            })
        self.rename_representatives(
            old_species, new_species, photo_ids=global_photo_ids
        )
        if photo_workspace_pairs is not None:
            return self.rename_workspace_preferences(old_species, new_species, photo_workspace_pairs)

        cur = self.conn.execute(
            """INSERT OR IGNORE INTO photo_preferences
                  (workspace_id, purpose, species, photo_id,
                   created_at, updated_at)
               SELECT workspace_id, purpose, ?, photo_id,
                      created_at, datetime('now')
               FROM photo_preferences
               WHERE species = ?""",
            (new_species, old_species),
        )
        self.conn.execute(
            "DELETE FROM photo_preferences WHERE species = ?",
            (old_species,),
        )
        return cur.rowcount

    def rename_workspace_preferences(self, old_species, new_species, photo_workspace_pairs):
        """Move legacy preference rows separately from the global highlights."""
        if not old_species or not new_species or old_species == new_species:
            return 0
        moved = 0
        seen = set()
        for photo_id, workspace_id in photo_workspace_pairs:
            key = (photo_id, workspace_id)
            if key in seen:
                continue
            seen.add(key)
            cur = self.conn.execute(
                """INSERT OR IGNORE INTO photo_preferences
                      (workspace_id, purpose, species, photo_id,
                       created_at, updated_at)
                   SELECT workspace_id, purpose, ?, photo_id,
                          created_at, datetime('now')
                   FROM photo_preferences
                   WHERE workspace_id = ?
                     AND species = ?
                     AND photo_id = ?""",
                (new_species, workspace_id, old_species, photo_id),
            )
            moved += cur.rowcount
            self.conn.execute(
                """DELETE FROM photo_preferences
                   WHERE workspace_id = ?
                     AND species = ?
                     AND photo_id = ?""",
                (workspace_id, old_species, photo_id),
            )
        return moved

    def rename_representatives(
        self, old_species, new_species, photo_ids=None,
    ):
        """Rename global representative rows for a species.

        ``photo_ids`` limits the rename to selected photos, used by relabel
        operations that only retag a subset of a species bucket.
        """
        if not old_species or not new_species or old_species == new_species:
            return 0
        if photo_ids is None:
            SpeciesChoiceRepository(self.conn).rename(old_species, new_species)
            cur = self.conn.execute(
                """INSERT OR IGNORE INTO species_representatives
                       (species, photo_id, selected_order, created_at, updated_at)
                    SELECT ?, photo_id, selected_order, created_at, datetime('now')
                    FROM species_representatives
                    WHERE species = ?""",
                (new_species, old_species),
            )
            moved = cur.rowcount
            self.conn.execute(
                "DELETE FROM species_representatives WHERE species = ?",
                (old_species,),
            )
            return moved
        moved, _choices = self.relabel_representatives(old_species, new_species, photo_ids)
        return moved

    def relabel_representatives(self, old_species, new_species, photo_ids):
        """Move highlights as one group and return their choice history for undo.

        A highlight already in the destination keeps its own position and
        notes. Plan before chunking so comparisons across chunks survive.
        """
        ids = [int(pid) for pid in photo_ids]
        if not ids or not old_species or not new_species or old_species == new_species:
            return 0, {}
        choices = SpeciesChoiceRepository(self.conn)
        moving = set(ids) - self.representative_photo_ids_for_species(new_species, ids)
        plan = choices.relabel_plan(old_species, moving)
        for pid, moves in plan.items():
            choices.apply_relabel(pid, new_species, moves)
        # Chunk to stay under SQLite's SQLITE_MAX_VARIABLE_NUMBER (default
        # 999 on legacy builds). A species can be tagged on tens of
        # thousands of photos, so a bulk relabel or keyword-rename that
        # funnels every affected photo through here would otherwise raise
        # "too many SQL variables" before any rows move.
        moved = 0
        for chunk in chunks(ids):
            placeholders = ",".join("?" for _ in chunk)
            cur = self.conn.execute(
                f"""INSERT OR IGNORE INTO species_representatives
                       (species, photo_id, selected_order, created_at, updated_at)
                    SELECT ?, photo_id, selected_order, created_at, datetime('now')
                    FROM species_representatives
                    WHERE species = ?
                      AND photo_id IN ({placeholders})""",
                [new_species, old_species, *chunk],
            )
            moved += cur.rowcount
            self.conn.execute(
                f"""DELETE FROM species_representatives
                    WHERE species = ?
                      AND photo_id IN ({placeholders})""",
                [old_species, *chunk],
            )
        return moved, plan

    def preference_purposes_for_species(self, species):
        """The representative-style purposes the library has a
        ``photo_preferences`` row for under ``species``, for any photo."""
        return {
            r["purpose"] for r in self.conn.execute(
                """SELECT purpose FROM photo_preferences
                   WHERE workspace_id = ? AND species = ?
                     AND purpose IN (
                         'species_representative', 'life_list', 'highlights'
                     )""",
                (self.workspace_id, species),
            ).fetchall()
        }

    def preference_rows_for_photos(self, photo_ids):
        """The library's representative-style ``photo_preferences``
        rows on ``photo_ids``.

        Rows carry ``species``, ``photo_id`` and ``purpose``, in no
        particular order.
        """
        ws = self.workspace_id
        rows = []
        for chunk in chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT species, photo_id, purpose FROM photo_preferences
                    WHERE workspace_id = ?
                      AND photo_id IN ({placeholders})
                      AND purpose IN (
                          'species_representative', 'life_list', 'highlights'
                      )""",
                (ws, *chunk),
            ).fetchall())
        return rows

    def representative_photo_ids_for_species(self, species, photo_ids):
        """Which of ``photo_ids`` have a ``species_representatives`` row for
        ``species`` (representatives are global, so any workspace)."""
        found = set()
        for chunk in chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            for row in self.conn.execute(
                f"""SELECT photo_id FROM species_representatives
                    WHERE species = ? AND photo_id IN ({placeholders})""",
                (species, *chunk),
            ).fetchall():
                found.add(row["photo_id"])
        return found

    def representative_rows_for_photos(self, photo_ids):
        """Every ``species_representatives`` row on ``photo_ids``.

        Rows carry ``species``, ``photo_id`` and ``selected_order``, in no
        particular order. Representatives are global, so this is not
        library-scoped.
        """
        rows = []
        for chunk in chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT species, photo_id, selected_order
                    FROM species_representatives
                    WHERE photo_id IN ({placeholders})""",
                chunk,
            ).fetchall())
        return rows

    def photo_is_life_list_preference_eligible(self, species, photo_id):
        """Whether ``photo_id`` may hold the life-list representative for
        ``species`` in the library.

        The photo must be non-rejected, visible in the library and
        in an ``ok``/``partial`` folder, and carry an identification keyword
        (``is_species`` or ``taxonomy``, linked higher ranks included) named
        ``species``, or a linked keyword whose taxon has a root
        identification named ``species``. Ancestor suppression applies, as
        in :meth:`get_life_list_candidates` and
        :meth:`get_photo_life_list_species`.
        """
        ws = self.workspace_id
        row = self.conn.execute(
            f"""SELECT 1
               FROM photo_keywords pk
               JOIN keywords k ON k.id = pk.keyword_id
                AND (k.is_species = 1 OR k.type = 'taxonomy')
               JOIN photos p ON p.id = pk.photo_id
                AND COALESCE(p.flag, 'none') != 'rejected'
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                AND wf.workspace_id = ?
               JOIN folders f ON f.id = p.folder_id
                AND f.status IN ('ok', 'partial')
               WHERE pk.photo_id = ?
                 AND (
                     k.name = ?
                     OR (
                         k.taxon_id IS NOT NULL
                         AND EXISTS (
                             SELECT 1 FROM keywords root
                             WHERE root.parent_id IS NULL
                               AND (root.is_species = 1
                                    OR root.type = 'taxonomy')
                               AND root.taxon_id = k.taxon_id
                               AND root.name = ?
                         )
                     )
                 )
                 {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
               LIMIT 1""",
            (ws, photo_id, species, species),
        ).fetchone()
        return row is not None
