"""Persistence for smart collections and the rule-driven photo queries.

This module holds the collection rows (CRUD, the default collections and
their legacy-rule migrations) and the SQL built from collection rules: the
rules engine (``build_query_from_rules``) that turns a rule tree into
``(folder_join, join_clause, where, params)``, the photo-list, count,
position and select-all queries built on it, the stacked Browse projection
(exact duplicates and bursts), and the filter-bar value suggestions. The
constants those queries are built from live here too (the Browse stack
settings and SQL, the sort orders, the suggestion expressions, the built-in
rule sets), beside the shared photo fragments in ``repositories/photo_sql.py``.

Browse and the ``/api/v1/collections`` API depend on the query text. Writes
do not commit: ``add``, ``add_import``, ``update``, ``delete``, ``rename``,
``duplicate``, ``create_defaults`` and
``prune_collection_ids_of_missing_photos`` only stage their changes, and
each caller owns a ``db.transaction()`` around the call.

The repository receives a connection and the catalog key resolver
(``Database._ws_id``). It reads the effective config, the subject types and
folder subtrees on its own connection (``effective_config``,
``get_subject_types``, ``get_folder_subtree_ids``). Other repositories that
filter by rules (``PhotoRepository``, ``LocationRepository``,
``PredictionRepository``) build one on their connection. Callers reach it
through the ``db.collections`` accessor, which builds a fresh one per access.
The compositions with no SQL of their own (``rules_resolvable``,
``query_photo_position``, ``query_browse_stack_position``,
``count_browse_stacks``, the ``*_stacked`` id lists) live in
``services/browse_queries.py`` and
``create_default_collections_for_catalog`` in
``services/workspace_config.py``.
"""

import json
import math
import re
import sqlite3
from collections.abc import Iterable
from typing import TypedDict

import settings_source
from metadata_search import (
    WORD_SEARCH_OPS,
    SearchTerm,
    has_metadata_rule,
    photo_metadata_predicates,
    prediction_search_values,
    term_binds,
    values_contain,
)
from repositories import UNSET, chunks
from repositories.bird_names import names_for_taxa, relationships
from repositories.candidate_subjects import (
    PERSON_VEHICLE_CHECKED_SQL,
    PERSON_VEHICLE_ONLY_SQL,
)
from repositories.effective_config import active_effective_config, subject_types
from repositories.folder_subtrees import escape_like, folder_subtree_ids, path_for_subtree_match
from repositories.keyword_identity_sql import identity_sql
from repositories.navigation import (
    date_condition,
    date_counts,
    folder_condition,
    folder_counts,
    group_label,
    grouped_order,
    place_condition,
    place_counts,
)
from repositories.photo_review import REJECTION_STATUS_SQL
from repositories.photo_sql import (
    LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE,
    PHOTO_COLS,
    PHOTO_DATE_ASC_ORDER,
    PHOTO_DATE_DESC_ORDER,
    REVIEWED_GPS_EXISTS,
    TOP_PREDICTION_CONFIDENCE_EXPR,
    inclusive_date_to,
    location_keyword_exists_sql,
)
from repositories.photo_visibility import photo_visible_in_workspace_sql
from repositories.prediction_review import prediction_review_join, prediction_review_status
from repositories.retained_regions import retained_region_sql
from repositories.species_navigation import species_condition, species_counts, taxon_choices, taxon_condition
from repositories.taxa import TaxaRepository
from repositories.top_species import TOP_SPECIES_RANKING_SQL
from settings_source import config_value
from sql_chunks import chunked


class BrowseStackConfig(TypedDict):
    """Normalized Browse stack settings, independent of the full app config."""

    time_gap: float
    split_mode: str


# --- Browse stacks -----------------------------------------------------
# Defaults for the Stacks toggle's burst grouping, mirroring
# ``config.DEFAULTS``. Duplicated rather than imported so a Database built
# without any config (tests, background jobs) still groups the same way the
# app does instead of silently picking a different gap.
BROWSE_STACK_TIME_GAP_DEFAULT = 3.0


BROWSE_STACK_SPLIT_MODE_DEFAULT = "break"


BROWSE_STACK_SPLIT_MODES = ("break", "partition")


# ``julianday`` returns days as a double, so differencing two modern dates
# leaves roughly 0.05 ms of resolution once the result is scaled back to
# seconds. Without a tolerance, frames spaced exactly at the configured gap
# fall on either side of the comparison depending on that noise — one pair of
# 3.000s-apart frames stacks while the next does not. A millisecond is far
# below any capture-time resolution EXIF records and puts the boundary where
# the setting says it is: a gap *equal* to the setting is inside the burst.
BURST_GAP_TOLERANCE_SECONDS = 0.001


def normalize_browse_stack_config(config: object = None) -> BrowseStackConfig:
    """Return ``{"time_gap", "split_mode"}`` for Browse's stack projection.

    Accepts either an already-normalized stack dict or a full (effective)
    config dict, so callers can pass ``db.get_effective_config(cfg.load())``
    straight through. Anything unreadable falls back to the default rather
    than raising: a malformed setting must not take Browse down, and the
    default is the behaviour the settings UI describes.
    """
    gap = BROWSE_STACK_TIME_GAP_DEFAULT
    mode = BROWSE_STACK_SPLIT_MODE_DEFAULT
    if isinstance(config, dict):
        raw_gap = config.get("time_gap", config.get("browse_stack_time_gap", gap))
        try:
            gap = float(raw_gap)
        except (TypeError, ValueError):
            gap = BROWSE_STACK_TIME_GAP_DEFAULT
        if not (gap >= 0.0):  # also catches NaN
            gap = BROWSE_STACK_TIME_GAP_DEFAULT
        raw_mode = config.get(
            "split_mode", config.get("browse_stack_split_mode", mode)
        )
        mode = raw_mode if raw_mode in BROWSE_STACK_SPLIT_MODES else (
            BROWSE_STACK_SPLIT_MODE_DEFAULT
        )
    return {"time_gap": gap, "split_mode": mode}


NEEDS_IDENTIFICATION_RULES = [
    {"field": "has_subject", "op": "equals", "value": 0},
    {"field": "wildlife_excluded", "op": "equals", "value": 0},
]


GPS_WITHOUT_LOCATION_KEYWORD_RULES = [
    {"field": "location_keyword_missing", "op": "equals", "value": 1},
]


# Smart collections every catalog gets, by name. The catalog upgrade also
# uses this to recognise unmodified defaults that must stay live.
DEFAULT_COLLECTIONS = (
    ("All Photos", [{"field": "all"}]),
    ("Needs Identification", NEEDS_IDENTIFICATION_RULES),
    ("Untagged", [{"field": "keyword_count", "op": "equals", "value": 0}]),
    ("Flagged", [{"field": "flag", "op": "equals", "value": "flagged"}]),
    ("Recent Import", [{"field": "timestamp", "op": "recent_days", "value": 30}]),
    ("GPS Without Location Keyword", GPS_WITHOUT_LOCATION_KEYWORD_RULES),
)


def rule_upper_bound(value):
    """Pad only bare ``YYYY-MM-DD`` values for universal-filter upper bounds.

    A precise instant like ``2024-01-01T12:00:00`` is what the caller meant;
    padding it to ``.999999`` would spuriously include sub-second photos in
    that same clock second (e.g. ``12:00:00.5``) on a strict ``>`` or match
    them on a ``<=``. Only bare dates need to be advanced to end-of-day so
    ``<= 2024-01-01`` covers the whole named day.
    """
    if isinstance(value, str) and len(value) == 10:
        return inclusive_date_to(value)
    return value


# Sorts whose ORDER BY reads only ``photos`` columns, so they need no params.
PHOTO_SORT_ORDERS = {
    "date": PHOTO_DATE_ASC_ORDER,
    "date_desc": PHOTO_DATE_DESC_ORDER,
    "name": "p.filename ASC, p.id ASC",
    "name_desc": "p.filename DESC, p.id ASC",
    "rating": "p.rating DESC, p.filename ASC, p.id ASC",
    "sharpness": "p.sharpness DESC, p.filename ASC, p.id ASC",
    "sharpness_asc": "p.sharpness ASC, p.filename ASC, p.id ASC",
    "quality": "p.quality_score DESC, p.filename ASC, p.id ASC",
}


# Photos the classifier has never scored are unscored, not unconfident, so
# they sort last in *both* directions — "Prediction confidence (lowest)" is
# read as "the guesses Vireo is least sure of", and answering it with
# thousands of frames that carry no guess at all would bury exactly the
# photos the sort exists to surface. ``NULLS LAST`` rather than the
# ``expr IS NULL, expr`` idiom used for plain columns above: repeating the
# key here would mean evaluating the correlated subquery twice per row.
PREDICTION_CONFIDENCE_SORTS = {
    "prediction_confidence": "DESC",
    "prediction_confidence_asc": "ASC",
}


# Species / location keyword sets, folded to one stable string per photo
# so two frames compare equal exactly when they carry the same keywords
# of that kind. A missing kind reads as NULL (compared as '' below), so
# two untagged frames match each other.
#
# One grouped pass over ``photo_keywords`` rather than a correlated
# subquery per photo: at catalog scale the correlated form cost ~20s on
# an unfiltered workspace, because it re-ran for all 63k scoped rows.
#
# ``GROUP_CONCAT`` has no guaranteed order, but it does not need one
# here: every photo's fold is produced by the same scan of the same
# subquery within a single execution, so two photos carrying the same
# keywords always concatenate them the same way — which is the only
# property the equality comparison below relies on. The inner ORDER BY
# additionally makes that order ascending-by-id in practice, which keeps
# the folds readable when debugging a stack boundary.
#
# ``taxonomy OR is_species`` mirrors the predicate used everywhere else a
# species keyword is identified (see ``remove_auto_keywords``): the
# background ``mark_species_keywords`` pass sets ``is_species`` on
# taxonomy keywords, and a keyword added between scans can be typed
# before it is flagged.
STACK_KEYWORD_SET_CTES = """
    photo_stack_keywords AS (
        SELECT photo_id,
               GROUP_CONCAT(keyword_id) FILTER (WHERE is_species) AS species,
               GROUP_CONCAT(keyword_id) FILTER (WHERE is_location) AS location
        FROM (
            SELECT pk.photo_id, pk.keyword_id,
                   k.type = 'taxonomy' OR k.is_species = 1 AS is_species,
                   k.type = 'location' AS is_location
            FROM photo_keywords pk
            JOIN keywords k ON k.id = pk.keyword_id
            WHERE k.type IN ('taxonomy', 'location') OR k.is_species = 1
            ORDER BY pk.photo_id, pk.keyword_id
        )
        GROUP BY photo_id
    )
"""


# Ordering that defines "consecutive frames" for burst detection. Bursts
# never span folders, so the sequence restarts per folder.
STACK_RUN_WINDOW = "PARTITION BY folder_id ORDER BY timestamp, id"


STACK_COVER_ORDER = """
    CASE COALESCE(flag, 'none')
      WHEN 'flagged' THEN 2 WHEN 'none' THEN 1 ELSE 0 END DESC,
    quality_score IS NULL, quality_score DESC,
    subject_sharpness IS NULL, subject_sharpness DESC,
    sharpness IS NULL, sharpness DESC,
    rating IS NULL, rating DESC,
    (COALESCE(width, 0) * COALESCE(height, 0)) DESC,
    COALESCE(file_size, 0) DESC,
    id ASC
"""


# Every stacked sort places a stack exactly where its *leading member* —
# the member that would come first in the unstacked list — sits, so
# toggling Stacks never reorders anything.
#
# ``member`` is the unstacked ORDER BY (see the identical ``sort_map`` in
# query_photos / query_photos_for_rules / query_photo_ids) applied inside
# the stack, so FIRST_VALUE over it yields that leading member; ``key`` is
# the column the primary term reads; ``order`` re-applies the same
# comparator to the leading member's values.
#
# Aggregating each term independently is what breaks: MAX(rating) with
# MIN(filename) reads two different members, so a burst of a.jpg rated 1
# and z.jpg rated 5 sorts as (5, "a.jpg") and jumps ahead of a single
# m.jpg rated 5 that outranks z.jpg with Stacks off. An order that
# silently depends on the Stacks toggle is exactly the hidden behavior
# CORE_PHILOSOPHY's "no black boxes" rule forbids in a culling workflow.
STACK_SORT_SPECS = {
    "date": {
        "member": "timestamp IS NULL, timestamp ASC, filename ASC, id ASC",
        "key": "timestamp",
        "order": (
            "_stack_lead_key IS NULL, _stack_lead_key ASC, "
            "_stack_lead_filename ASC, _stack_lead_id ASC"
        ),
    },
    "date_desc": {
        "member": "timestamp IS NULL, timestamp DESC, filename ASC, id ASC",
        "key": "timestamp",
        "order": (
            "_stack_lead_key IS NULL, _stack_lead_key DESC, "
            "_stack_lead_filename ASC, _stack_lead_id ASC"
        ),
    },
    "name": {
        "member": "filename ASC, id ASC",
        "key": "filename",
        "order": "_stack_lead_filename ASC, _stack_lead_id ASC",
    },
    "name_desc": {
        "member": "filename DESC, id ASC",
        "key": "filename",
        "order": "_stack_lead_filename DESC, _stack_lead_id ASC",
    },
    "rating": {
        "member": "rating DESC, filename ASC, id ASC",
        "key": "rating",
        "order": (
            "_stack_lead_key DESC, _stack_lead_filename ASC, "
            "_stack_lead_id ASC"
        ),
    },
    "sharpness": {
        "member": "sharpness DESC, filename ASC, id ASC",
        "key": "sharpness",
        "order": (
            "_stack_lead_key DESC, _stack_lead_filename ASC, "
            "_stack_lead_id ASC"
        ),
    },
    # Softest-first treats a stack as only as sharp as its softest
    # member, and a stack holding any unscored member is itself unscored
    # — both fall out of the leading-member rule for free, because
    # SQLite's ASC sorts NULL first and the smallest score next.
    "sharpness_asc": {
        "member": "sharpness ASC, filename ASC, id ASC",
        "key": "sharpness",
        "order": (
            "_stack_lead_key ASC, _stack_lead_filename ASC, "
            "_stack_lead_id ASC"
        ),
    },
    "quality": {
        "member": "quality_score DESC, filename ASC, id ASC",
        "key": "quality_score",
        "order": (
            "_stack_lead_key DESC, _stack_lead_filename ASC, "
            "_stack_lead_id ASC"
        ),
    },
    # ``_prediction_confidence`` is not a photos column — it is projected
    # into the member rows only for these two sorts, so the correlated
    # subquery behind it never runs for a grid
    # ordered by anything else. ``NULLS LAST`` mirrors the unstacked
    # clause in ``_photo_sort_clause``: a stack whose leading member
    # carries no prediction sinks to the end in both directions rather
    # than heading up the "lowest" list.
    "prediction_confidence": {
        "member": (
            "_prediction_confidence DESC NULLS LAST, filename ASC, id ASC"
        ),
        "key": "_prediction_confidence",
        "order": (
            "_stack_lead_key DESC NULLS LAST, _stack_lead_filename ASC, "
            "_stack_lead_id ASC"
        ),
    },
    "prediction_confidence_asc": {
        "member": (
            "_prediction_confidence ASC NULLS LAST, filename ASC, id ASC"
        ),
        "key": "_prediction_confidence",
        "order": (
            "_stack_lead_key ASC NULLS LAST, _stack_lead_filename ASC, "
            "_stack_lead_id ASC"
        ),
    },
}


# (display_expr, group_expr) for suggest-capable columns.
# ``group_expr`` folds the value the same way the corresponding filter
# matches it — camera/lens rules use ``LOWER(col) = LOWER(?)`` so their
# facets must group case-insensitively, or ``Sony A1`` and ``sony a1``
# would split into two 1-count suggestions while selecting either would
# match both photos. ``display_expr`` is what the picker shows; using
# ``MIN(col)`` picks a stable representative spelling within each
# case-insensitive bucket instead of always lower-casing the label.

SUGGEST_VALUE_EXPRS = {
    "camera_make": ("MIN(p.camera_make)", "LOWER(p.camera_make)"),
    "camera_model": ("MIN(p.camera_model)", "LOWER(p.camera_model)"),
    "lens": ("MIN(p.lens)", "LOWER(p.lens)"),
}


# Fixed reviews can span workspaces. A regular picker must not offer a
# truncated subset. The review window projects its members onto these views.
_COMPLETE_REVIEW = """NOT EXISTS (
    SELECT 1 FROM library_review_members m JOIN photos p ON p.id=m.photo_id
    WHERE m.collection_id=collections.id
      AND NOT EXISTS (SELECT 1 FROM workspace_photos wp WHERE wp.workspace_id=collections.workspace_id
                      AND wp.photo_id=m.photo_id)
      AND NOT EXISTS (SELECT 1 FROM workspace_folders wf WHERE wf.workspace_id=collections.workspace_id
                      AND wf.folder_id=p.folder_id)
)"""


_WORKSPACE_MEMBERSHIP = """(
    p.folder_id IN (SELECT folder_id FROM workspace_folders WHERE workspace_id=?)
    OR p.id IN (SELECT photo_id FROM workspace_photos WHERE workspace_id=?)
)"""


class CollectionRepository:
    def __init__(self, conn, resolve_workspace_id):
        self.conn = conn
        self._resolve_workspace_id = resolve_workspace_id

    @property
    def workspace_id(self):
        """The fixed catalog key for library queries."""
        return self._resolve_workspace_id()

    def _owns_navigation_rule(self, owner):
        """Whether a navigation rule recorded for ``owner`` belongs to this scope."""
        ws = self.workspace_id
        return type(owner) is type(ws) and owner == ws

    def effective_config(self):
        """The global settings with the library's overrides applied."""
        return active_effective_config(self.conn, self._resolve_workspace_id)

    def get_subject_types(self):
        """The keyword types that count as 'identified' in the library."""
        return subject_types(self.effective_config())

    def get_folder_subtree_ids(self, folder_id):
        """``folder_id`` plus its descendants visible in the library."""
        return folder_subtree_ids(self.conn, self.workspace_id, folder_id)

    def add(self, name, rules_json, visual_json=None):
        """Insert a smart collection. Returns the collection id.

        ``visual_json`` stores the universal filter's visual clause
        (``{prompt, strength}`` JSON) when the saved expression has one, so
        save → reopen reproduces the same result set instead of silently
        dropping to metadata-only.

        Ordinary collections and historical imports have unknown import size.
        """
        return self._insert(name, rules_json, visual_json, None)

    def add_import(self, name, photo_ids):
        """Record original admission independently of later rule edits/pruning."""
        ids = list(dict.fromkeys(photo_ids))
        return self._insert(
            name, json.dumps([{"field": "photo_ids", "value": ids}]), None, len(ids),
        )

    def _insert(self, name, rules_json, visual_json, original_import_count):
        """Insert a collection and its import snapshot together (no commit)."""
        cur = self.conn.execute(
            "INSERT INTO collections (name, rules, workspace_id, visual_json, "
            "original_import_count, import_recorded_at) "
            "VALUES (?, ?, ?, ?, ?, CASE WHEN ? IS NOT NULL THEN datetime('now') END)",
            (name, rules_json, self.workspace_id, visual_json,
             original_import_count, original_import_count),
        )
        return cur.lastrowid

    def list_all(self, *, include_import_time=False):
        """Return all collections for the library."""
        import_time = ", import_recorded_at" if include_import_time else ""
        return self.conn.execute(
            f"SELECT id, name, rules, visual_json{import_time} FROM collections "
            f"WHERE workspace_id = ? AND {_COMPLETE_REVIEW} ORDER BY name",
            (self.workspace_id,),
        ).fetchall()

    def list_for_picker(self):
        """The workspace's collections ordered by name case-insensitively, then id.

        Rows carry ``id``, ``name``, ``rules`` and ``visual_json``; the
        Dashboard scope picker lists them in this order.
        """
        return self.conn.execute(
            "SELECT id, name, rules, visual_json FROM collections "
            f"WHERE workspace_id = ? AND {_COMPLETE_REVIEW} ORDER BY name COLLATE NOCASE, id",
            (self.workspace_id,),
        ).fetchall()

    def get(self, collection_id: int) -> sqlite3.Row | None:
        """One collection row (``id``, ``name``, ``rules``, ``visual_json``), or None.

        None when the id is unknown or belongs to another workspace.
        """
        return self.conn.execute(
            "SELECT id, name, rules, visual_json FROM collections "
            "WHERE id = ? AND workspace_id = ?",
            (collection_id, self.workspace_id),
        ).fetchone()

    def needs_review_window(self, collection_id):
        return self.conn.execute(
            f"SELECT 1 FROM collections WHERE id=? AND workspace_id=? AND NOT ({_COMPLETE_REVIEW})",
            (collection_id, self.workspace_id),
        ).fetchone() is not None

    def import_provenance(self, collection_id):
        """Original import snapshot, never inferred from current membership."""
        return self.conn.execute(
            "SELECT name, original_import_count, import_recorded_at FROM collections "
            "WHERE id = ? AND workspace_id = ?",
            (collection_id, self.workspace_id),
        ).fetchone()

    def update(self, collection_id, *, name=UNSET, rules_json=UNSET,
               visual_json=UNSET):
        """Set the given columns of a library collection (no commit).

        Only the arguments passed are written, in the order ``name``,
        ``rules``, ``visual_json``; with none passed nothing runs. An id
        outside the library matches no row. Returns whether a row
        was updated, so callers can detect a concurrent deletion.
        """
        updates = []
        params = []
        if name is not UNSET:
            updates.append("name = ?")
            params.append(name)
        if rules_json is not UNSET:
            updates.append("rules = ?")
            params.append(rules_json)
        if visual_json is not UNSET:
            updates.append("visual_json = ?")
            params.append(visual_json)
        if not updates:
            return
        params.extend([collection_id, self.workspace_id])
        cur = self.conn.execute(
            f"UPDATE collections SET {', '.join(updates)} "
            "WHERE id = ? AND workspace_id = ?",
            params,
        )
        return cur.rowcount > 0

    def delete(self, collection_id):
        """Delete a collection."""
        self.conn.execute(
            "DELETE FROM collections WHERE id = ? AND workspace_id = ?",
            (collection_id, self.workspace_id),
        )

    def rename(self, collection_id, new_name):
        """Rename a collection within the library.

        Raises ``ValueError`` if the collection isn't in the library.
        """
        ws = self.workspace_id
        cur = self.conn.execute(
            "UPDATE collections SET name = ? WHERE id = ? AND workspace_id = ?",
            (new_name, collection_id, ws),
        )
        if cur.rowcount == 0:
            raise ValueError("collection not found")

    def duplicate(self, collection_id):
        """Copy a collection (name + rules + visual clause) within the library.

        The new collection's name is ``"{original} (copy)"``; if that name is
        already taken, append an incrementing counter like ``"(copy 2)"``.
        Rules and ``visual_json`` are copied verbatim, which means static
        collections (photo_ids rules) keep their memberships and visual
        collections keep their visual clause.

        Returns the new collection id. Raises ``ValueError`` if the source
        collection isn't in the library.
        """
        ws = self.workspace_id
        row = self.conn.execute(
            "SELECT name, rules, visual_json FROM collections WHERE id = ? AND workspace_id = ?",
            (collection_id, ws),
        ).fetchone()
        if not row:
            raise ValueError("collection not found")

        existing = {
            c["name"]
            for c in self.conn.execute(
                "SELECT name FROM collections WHERE workspace_id = ?", (ws,)
            ).fetchall()
        }
        base = f"{row['name']} (copy)"
        new_name = base
        n = 2
        while new_name in existing:
            new_name = f"{row['name']} (copy {n})"
            n += 1

        cur = self.conn.execute(
            "INSERT INTO collections (name, rules, workspace_id, visual_json) VALUES (?, ?, ?, ?)",
            (new_name, row["rules"], ws, row["visual_json"]),
        )
        return cur.lastrowid

    def _build_collection_query(self, collection_id, include_offline_folders=False):
        """Build SQL clauses from collection rules.

        Returns (folder_join, join_clause, where, params) or None if collection
        not found. Pass ``include_offline_folders=True`` for metadata-only
        callers (Dashboard scope) that keep offline photos in their totals.
        """
        row = self.conn.execute(
            f"SELECT rules FROM collections WHERE id = ? AND workspace_id = ? AND {_COMPLETE_REVIEW}",
            (collection_id, self.workspace_id),
        ).fetchone()
        if not row:
            return None

        rules = json.loads(row["rules"])
        return self.build_query_from_rules(
            rules, include_offline_folders=include_offline_folders,
        )

    def build_query_from_rules(self, rules, include_offline_folders=False,
                                row_scoped=False):
        """Build SQL clauses from a smart-collection rule tree.

        Returns (folder_join, join_clause, where, params). Raises ValueError on
        malformed input — callers that accept rules from untrusted sources
        (e.g. the live-preview API) should catch and surface a 400.

        By default the folder join filters to accessible folders
        (``status IN ('ok', 'partial')``), matching what Browse and pipeline
        callers need. Pass ``include_offline_folders=True`` for metadata-only
        callers (e.g. Dashboard totals) that count photos even when their
        storage is currently missing.

        ``row_scoped=True`` selects broader candidate SQL for the negative
        prediction-field operators (``prediction_status is not/not_in``,
        ``classifier_model is not``): ``EXISTS(status != X)`` rather than
        ``NOT EXISTS(status = X)``. That widening is only safe when the
        caller re-evaluates the rule per row afterwards, which
        ``get_predictions`` does via ``filter_prediction_rows_by_rules``.
        Photo-scoped callers (``/api/photos/query``, saved-collection
        evaluation, calendar/geo totals) MUST leave this False — the
        broad ``NOT EXISTS(status = X)`` form is what includes photos
        with no current predictions in "is not Rejected" results (see
        review r3619275290).

        Backward compatibility: the original collection format was a flat list
        of rule objects, implicitly combined with AND. Newer collections may use
        a grouped tree:

            {"mode": "all"|"any"|"none", "rules": [rule_or_group, ...]}
        """
        root, folder_join, condition, params = self._compile_rules(rules, include_offline_folders, row_scoped)
        # Scope through photo-level visibility, not just workspace_folders, so
        # a photo preserved for the library via ``workspace_photos`` after a
        # move still participates in /api/photos/query, saved collections,
        # select-all, and site export even though its new folder is not linked
        # to the library.
        return self._scope_rules(root, folder_join, condition, params)

    def clip_ids_for_rules(self, rules, clips):
        """The ids of the video clips matching a rule tree about file columns.

        A clip has no photo row. Each one is listed here under the photo and
        folder column names that rules compile to, so a date, rating, flag,
        folder or file property selects clips as it selects photos. The
        caller rewrites rules on any other field first: ``photo_ids`` then
        holds clip ids. The casts give numbers the affinity of the photo
        columns, so a rule can hold "4" or 4.
        """
        _, _, condition, params = self._compile_rules(rules, True)
        return {row[0] for row in self.conn.execute(f"""
            WITH clips AS MATERIALIZED (
                SELECT json_extract(value,'$.id') AS id, json_extract(value,'$.name') AS filename,
                       json_extract(value,'$.folder') AS path, json_extract(value,'$.timestamp') AS timestamp,
                       CAST(json_extract(value,'$.rating') AS INTEGER) AS rating, json_extract(value,'$.flag') AS flag,
                       CAST(json_extract(value,'$.width') AS INTEGER) AS width,
                       CAST(json_extract(value,'$.height') AS INTEGER) AS height,
                       CAST(json_extract(value,'$.file_size') AS INTEGER) AS file_size,
                       json_extract(value,'$.extension') AS extension, NULL AS companion_path
                FROM json_each(?)
            )
            SELECT p.id FROM clips p JOIN clips f ON f.id = p.id WHERE {condition or "1"}
        """, [json.dumps(clips), *params])}

    def _compile_rules(self, rules, include_offline_folders, row_scoped=False):
        if isinstance(rules, list):
            root = {"mode": "all", "rules": rules}
        elif isinstance(rules, dict) and "rules" in rules:
            root = rules
        else:
            raise ValueError("rules must be a list or group object")

        _validate_node(root)
        condition, params = _RuleQueryBuilder(self, row_scoped).build_node(root)

        # Always join folders for folder-under rules, scoped to workspace.
        # For metadata-only callers (Dashboard scope) drop the accessible-
        # folder filter so photos in an offline folder still count toward
        # the collection's membership; every other caller keeps the Browse-
        # oriented ``status IN ('ok', 'partial')`` filter that excludes them.
        if include_offline_folders:
            folder_join = " JOIN folders f ON f.id = p.folder_id"
        else:
            folder_join = " JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')"
        return root, folder_join, condition, params

    def _scope_rules(self, root, folder_join, condition, params):
        if _names_photos_by_id(root):
            # A static collection is a list of photo ids. Joining the
            # visibility view would build every photo the library can see
            # to check the few the list names, on each query against the
            # collection; test the named photos one by one instead. The
            # condition leads the WHERE clause, which every caller places
            # straight after the joins, so its workspace ids still bind first.
            condition = f"{photo_visible_in_workspace_sql('p.id')} AND ({condition})"
            params[0:0] = [self.workspace_id, self.workspace_id]
        elif has_metadata_rule(root):
            # Test visibility on the scan's covering index. Joining the union
            # would fetch the full photo row before testing a search term.
            condition = f"{_WORKSPACE_MEMBERSHIP} IS TRUE AND ({condition})"
            params[0:0] = [self.workspace_id, self.workspace_id]
        else:
            folder_join += (
                " JOIN photo_workspace_visibility wf"
                " ON wf.photo_id = p.id AND wf.workspace_id = ?"
            )
            # folder_join comes before join_clause in the query, so its param goes first
            params.insert(0, self.workspace_id)

        where = f"WHERE {condition}" if condition else ""

        return folder_join, "", where, params

    def top_prediction_confidence_params(self):
        """Bind values for ``_TOP_PREDICTION_CONFIDENCE_EXPR``, in SQL order.

        The detector floor is the effective library ``detector_confidence``
        — the same read ``build_query_from_rules`` makes for its prediction
        predicates. Reading it here rather than baking a constant in keeps
        the sort, the badge, and the universal filter agreeing about which
        detections exist after the user moves the slider.
        """
        floor = float(
            config_value(self.effective_config(), "detector_confidence")
        )
        return [self.workspace_id, floor]

    def _photo_sort_clause(self, sort):
        """Return ``(order_by_sql, params)`` for a photo-list sort key.

        One definition for every unstacked photo list — the legacy
        ``/api/photos`` reads, the universal-filter reads, the collection
        reads, and the position probes that must rank the same order those
        page through. They used to carry six copies of the same dict; a sort
        added to one of them and missed in another silently degrades to
        capture-date in whichever query the caller happened to hit.

        Unknown keys fall back to capture-date ascending, matching the
        previous ``.get(sort, _PHOTO_DATE_ASC_ORDER)`` behaviour.

        Callers must splice ``params`` in at the ORDER BY's *textual*
        position: after the WHERE parameters for an ordinary
        ``... WHERE ... ORDER BY ...`` query, but before them when the
        clause sits inside a ``ROW_NUMBER() OVER (ORDER BY ...)`` in the
        select list.
        """
        label, sort = grouped_order(sort)
        prefix = f"{label}, " if label else ""
        direction = PREDICTION_CONFIDENCE_SORTS.get(sort)
        if direction is not None:
            order = (
                f"{TOP_PREDICTION_CONFIDENCE_EXPR} {direction} NULLS LAST, "
                "p.filename ASC, p.id ASC"
            )
            return prefix + order, self.top_prediction_confidence_params()
        return prefix + PHOTO_SORT_ORDERS.get(sort, PHOTO_DATE_ASC_ORDER), []

    def get_photos(
        self,
        collection_id,
        page=1,
        per_page=50,
        photo_ids=None,
        sort="date",
        include_offline_folders=False,
    ):
        """Build SQL from collection rules and return matching photos.

        ``photo_ids`` optionally narrows the collection query to a small set.
        ID Conflicts uses this after a decision so it can refresh only the
        photos the write touched instead of rebuilding the whole collection.
        The collection rules still apply, which also lets the client detect a
        photo that left the collection because its species keywords changed.
        """
        parts = self._build_collection_query(
            collection_id,
            include_offline_folders=include_offline_folders,
        )
        if parts is None:
            return []

        folder_join, join_clause, where, params = parts
        if photo_ids is not None:
            narrowed_ids = list(dict.fromkeys(int(pid) for pid in photo_ids))
            if not narrowed_ids:
                return []
            placeholders = ",".join("?" for _ in narrowed_ids)
            id_condition = f"p.id IN ({placeholders})"
            if where:
                body = where[len("WHERE "):]
                where = f"WHERE ({body}) AND {id_condition}"
            else:
                where = f"WHERE {id_condition}"
            params.extend(narrowed_ids)
        page = max(1, page)
        offset = (page - 1) * per_page
        order, order_params = self._photo_sort_clause(sort)
        params.extend(order_params)
        params.extend([per_page, offset])

        pcols = ", ".join(f"p.{c.strip()}" for c in PHOTO_COLS.split(","))
        if include_offline_folders:
            pcols += ", f.status AS folder_status"
        query = f"""
            SELECT DISTINCT {pcols} FROM photos p
            {folder_join}
            {join_clause}
            {where}
            ORDER BY {order}
            LIMIT ? OFFSET ?
        """
        return self.conn.execute(query, params).fetchall()

    def get_photo_ids(self, collection_id, sort="date"):
        """Return all photo IDs matching a collection in display order.

        ``sort`` mirrors ``get_collection_photos`` so the ``/photo-ids``
        endpoint that drives ``selectedPhotos`` insertion order for
        Select-all-matching stays aligned with the grid the user sees —
        without this, Best Batch seed, burst-review order, and export
        preview would start from the date-ordered first photo even when
        the grid is sorted by name, rating, sharpness, or quality.
        """
        parts = self._build_collection_query(collection_id)
        if parts is None:
            return []

        folder_join, join_clause, where, params = parts
        order, order_params = self._photo_sort_clause(sort)
        query = f"""
            SELECT DISTINCT p.id FROM photos p
            {folder_join}
            {join_clause}
            {where}
            ORDER BY {order}
        """
        params = [*params, *order_params]
        return [row["id"] for row in self.conn.execute(query, params).fetchall()]

    def folder_paths(self, collection_id):
        """The distinct folder paths of a collection's photos, offline ones included.

        The trees a run over the collection can touch; see
        ``JobRunner.enqueue_pipeline``'s ``workspace_paths``.
        """
        parts = self._build_collection_query(collection_id, include_offline_folders=True)
        if parts is None:
            return []
        folder_join, join_clause, where, params = parts
        query = f"""
            SELECT DISTINCT f.path FROM photos p
            {folder_join}
            {join_clause}
            {where}
        """
        return [row["path"] for row in self.conn.execute(query, params).fetchall()]

    def count_photos(
        self, collection_id, include_offline_folders=False,
    ):
        """Return the count of photos matching collection rules.

        The default is the actionable count from accessible folders. Pass
        ``include_offline_folders=True`` for stable collection membership:
        photos remain members while their storage is temporarily missing.
        """
        parts = self._build_collection_query(
            collection_id,
            include_offline_folders=include_offline_folders,
        )
        if parts is None:
            return 0

        folder_join, join_clause, where, params = parts
        query = f"""
            SELECT COUNT(DISTINCT p.id) FROM photos p
            {folder_join}
            {join_clause}
            {where}
        """
        return self.conn.execute(query, params).fetchone()[0]

    def count_photo_availability(self, collection_id, *, capture_dates=False):
        """Return stable membership and actionable counts for a collection."""
        parts = self._build_collection_query(
            collection_id, include_offline_folders=True,
        )
        if parts is None:
            return {"total": 0, "available": 0, "offline": 0}

        folder_join, join_clause, where, params = parts
        # Extract the recorded calendar day before SQLite can apply a UTC offset.
        date_columns = """
            , MIN(date(substr(p.timestamp, 1, 10))) AS first_day
            , MAX(date(substr(p.timestamp, 1, 10))) AS last_day
            , COUNT(DISTINCT CASE WHEN date(substr(p.timestamp, 1, 10)) IS NULL
                                  THEN p.id END) AS undated
        """ if capture_dates else ""
        row = self.conn.execute(
            f"""SELECT
                    COUNT(DISTINCT p.id) AS total,
                    COUNT(DISTINCT CASE
                        WHEN f.status IN ('ok', 'partial') THEN p.id
                    END) AS available {date_columns}
                FROM photos p
                {folder_join}
                {join_clause}
                {where}""",
            params,
        ).fetchone()
        total = row["total"] or 0
        available = row["available"] or 0
        counts = {
            "total": total,
            "available": available,
            "offline": max(0, total - available),
        }

        if capture_dates:
            counts["capture_dates"] = {key: row[key] for key in ("first_day", "last_day", "undated")}
        return counts

    def count_prediction_decision_photos(self, collection_id, auto_match_marker, statuses):
        """Photos with an explicit decided prediction in the library.

        This measures recorded decisions, not inspection or completed identity
        review. Other predictions on the same photo may still be pending.
        """
        parts = self._build_collection_query(collection_id, include_offline_folders=True)
        if parts is None:
            return 0
        folder_join, join_clause, where, params = parts
        placeholders = ",".join("?" for _ in statuses)
        # The decision predicate must apply to every branch of an any-rule tree.
        if where:
            where = f"WHERE ({where.removeprefix('WHERE ')})"
        return self.conn.execute(
            f"""SELECT COUNT(DISTINCT p.id) FROM photos p
                {folder_join} {join_clause} {where}
                {'AND' if where else 'WHERE'} EXISTS (
                    SELECT 1 FROM detections d
                    JOIN predictions pr ON pr.detection_id = d.id
                    {prediction_review_join('pr', review_alias='r', required=True)}
                    WHERE d.photo_id = p.id
                      AND r.status IN ({placeholders})
                      AND COALESCE(r.individual, '') != ?
                )""",
            [*params, self.workspace_id, *statuses, auto_match_marker],
        ).fetchone()[0]

    def _scoped_rules(self, rules, collection_id, folder_id, include_offline_folders):
        folder_join, join_clause, where, params = self.build_query_from_rules(
            rules, include_offline_folders=include_offline_folders,
        )
        where, params = self._append_collection_restriction(
            collection_id,
            where,
            params,
            include_offline_folders=include_offline_folders,
        )
        where, params = self._append_folder_restriction(folder_id, where, params)
        return folder_join, join_clause, where, params

    def search_page_rules(self, rules, *, collection_id=None, folder_id=None, include_offline_folders=False):
        """Resolve search once for the counts, position and rows of a single page.

        The caller holds one read snapshot. Keep even a library-wide result in
        one parameter instead of expanding thousands of IDs into the SQL.
        """
        folders, joins, where, params = self._scoped_rules(
            rules, collection_id, folder_id, include_offline_folders,
        )
        ids = self.conn.execute(
            f"SELECT json_group_array(p.id) FROM photos p {folders} {joins} {where}", params,
        ).fetchone()[0]
        return [_SearchMatches(ids)]

    def count_photos_for_rules(
        self,
        rules,
        collection_id=None,
        folder_id=None,
        include_offline_folders=False,
    ):
        """Return the number of photos in the library that match
        an unsaved rules list. Used by the smart-collection modal preview
        and /api/photos/query totals.

        Raises ValueError on malformed input (propagated from
        ``build_query_from_rules``).
        """
        folder_join, join_clause, where, params = self._scoped_rules(
            rules, collection_id, folder_id, include_offline_folders,
        )
        query = f"""
            SELECT COUNT(DISTINCT p.id) FROM photos p
            {folder_join}
            {join_clause}
            {where}
        """
        return self.conn.execute(query, params).fetchone()[0]

    def _append_folder_restriction(self, folder_id, where, params):
        """AND a folder-subtree restriction onto built rule clauses, matching
        get_photos' folder_id semantics (the folder and its descendants).

        Wraps the existing WHERE body in parentheses before ANDing so a
        top-level ``any`` rule tree (``WHERE (A) OR (B)``) doesn't have the
        folder restriction bind only to the last OR branch — AND binds
        tighter than OR in SQL, and without wrapping photos outside the
        selected folder would leak through the earlier branches.
        """
        if folder_id is None:
            return where, params
        subtree = self.get_folder_subtree_ids(folder_id)
        placeholders = ",".join("?" for _ in subtree)
        clause = f"p.folder_id IN ({placeholders})"
        if where:
            body = where[len("WHERE "):]
            where = f"WHERE ({body}) AND {clause}"
        else:
            where = f"WHERE {clause}"
        return where, list(params) + list(subtree)

    def _append_collection_restriction(
        self,
        collection_id,
        where,
        params,
        include_offline_folders=False,
    ):
        """AND a collection-membership subquery onto built rule clauses.

        Lets /api/photos/query serve Browse's dashboard-scoped collection
        view (collection as a restriction on the filtered grid) without the
        rule tree needing to reference collections. Raises ValueError for a
        collection missing from the library. Wraps the existing
        WHERE body in parentheses before ANDing for the same OR-precedence
        reason as ``_append_folder_restriction``.
        """
        if collection_id is None:
            return where, params
        parts = self._build_collection_query(
            collection_id,
            include_offline_folders=include_offline_folders,
        )
        if parts is None:
            raise ValueError("collection not found in the library")
        c_folder_join, c_join, c_where, c_params = parts
        sub = (
            f"SELECT DISTINCT p.id FROM photos p {c_folder_join} "
            f"{c_join} {c_where}"
        )
        clause = f"p.id IN ({sub})"
        if where:
            body = where[len("WHERE "):]
            where = f"WHERE ({body}) AND {clause}"
        else:
            where = f"WHERE {clause}"
        return where, list(params) + list(c_params)

    def query_photos(
        self,
        rules,
        sort="date",
        page=1,
        per_page=50,
        collection_id=None,
        folder_id=None,
        include_offline_folders=False,
    ):
        """Return paginated photos matching a universal-filter rule tree.

        The rules format is the smart-collection tree (see
        ``build_query_from_rules``); ``count_photos_for_rules`` gives the
        matching total. Raises ValueError on malformed rules.
        """
        folder_join, join_clause, where, params = self._scoped_rules(
            rules, collection_id, folder_id, include_offline_folders,
        )
        order, order_params = self._photo_sort_clause(sort)
        page = max(1, page)
        offset = (page - 1) * per_page
        pcols = ", ".join(f"p.{c.strip()}" for c in PHOTO_COLS.split(","))
        label, _ = grouped_order(sort)
        if label:
            pcols += f", {label} AS browse_group"
        if include_offline_folders:
            pcols += ", f.status AS folder_status"
        query = f"""
            SELECT DISTINCT {pcols} FROM photos p
            {folder_join}
            {join_clause}
            {where}
            ORDER BY {order}
            LIMIT ? OFFSET ?
        """
        return self.conn.execute(
            query, [*params, *order_params, per_page, offset]
        ).fetchall()

    def _burst_run_ctes(self, settings):
        """Return the CTE chain that turns a ``burst_candidates`` CTE into one
        ``_burst_key`` per photo plus a ``burst_sizes`` tally, and the params
        it consumes.

        Shared verbatim by the stacked Browse SQL and by the visual-search
        collapse path, so the metadata grid and a relevance-ordered result
        can never disagree about where a burst starts and ends. The caller
        supplies a ``burst_candidates`` CTE exposing ``id``, ``folder_id``,
        ``timestamp``, ``_stack_species`` and ``_stack_location``, left open
        (this fragment closes it).
        """
        window = STACK_RUN_WINDOW
        # In ``break`` mode a keyword change ends the run, so the run number
        # alone identifies the stack and an A/B/A run stays in shooting order
        # as three stacks. In ``partition`` mode the run is purely temporal
        # and the keyword sets join the key instead, which regroups the same
        # run into two stacks rather than fragmenting it.
        if settings["split_mode"] == "partition":
            keyword_break = ""
            burst_key = (
                "'burst:' || folder_id || ':' || _run"
                " || ':s' || COALESCE(_stack_species, '')"
                " || ':l' || COALESCE(_stack_location, '')"
            )
        else:
            keyword_break = f"""
                                 OR COALESCE(_stack_species, '') <> COALESCE(
                                        LAG(_stack_species) OVER ({window}), '')
                                 OR COALESCE(_stack_location, '') <> COALESCE(
                                        LAG(_stack_location) OVER ({window}), '')"""
            burst_key = "'burst:' || folder_id || ':' || _run"
        # An unparseable capture time yields a NULL julianday, and a NULL
        # comparison is not "within the gap" — it starts a new run, so a bad
        # timestamp can only ever under-stack, never glue unrelated frames.
        fragment = f"""
            ), burst_starts AS (
                SELECT id, folder_id, timestamp, _stack_species, _stack_location,
                       CASE WHEN LAG(timestamp) OVER ({window}) IS NULL
                                 OR julianday(timestamp) IS NULL
                                 OR julianday(LAG(timestamp) OVER ({window})) IS NULL
                                 OR (julianday(timestamp)
                                     - julianday(LAG(timestamp) OVER ({window})))
                                    * 86400.0 > ?{keyword_break}
                            THEN 1 ELSE 0 END AS _run_start
                FROM burst_candidates
            ), burst_runs AS (
                SELECT id, folder_id, _stack_species, _stack_location,
                       SUM(_run_start) OVER (
                           {window}
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                       ) AS _run
                FROM burst_starts
            ), burst_keys AS (
                SELECT id, {burst_key} AS _burst_key FROM burst_runs
            ), burst_sizes AS (
                SELECT _burst_key, COUNT(*) AS _burst_count
                FROM burst_keys GROUP BY _burst_key
            )"""
        return fragment, [settings["time_gap"] + BURST_GAP_TOLERANCE_SECONDS]

    def _browse_stack_query_parts(self, rules, collection_id=None, folder_id=None,
                                  include_offline_folders=False,
                                  stack_config=None):
        """Build the scoped CTE shared by stacked Browse list/count queries.

        Stacks are a presentation of the current result set, not durable
        catalog state: filters apply to members first, then exact duplicates
        and camera bursts collapse only when at least two matching photos
        remain. Exact duplicates claim their members before bursts so one
        photo can never appear in two Browse items. Because the burst run is
        computed over the *matching* photos, a filter that removes the middle
        of a run can split it — that is the same "stacks describe what you
        are looking at" rule, applied to time instead of membership.

        A burst is a run of frames from one folder whose consecutive capture
        times are no more than ``browse_stack_time_gap`` seconds apart and
        which carry the same species and location keywords. Frames without a
        capture time never join a burst — there is nothing to measure them
        against — and offline frames are excluded as described below.

        Keyword agreement is part of the burst identity on purpose. An
        untagged frame sitting inside an otherwise-tagged run breaks out as
        its own item rather than hiding behind a tagged cover, which is what
        makes the remaining tagging work visible while culling; as those
        frames are tagged they rejoin the run. ``browse_stack_split_mode``
        chooses how a mid-run change is resolved: ``break`` (the default)
        starts a new stack at every change, so a run tagged A, B, A yields
        three stacks in shooting order, while ``partition`` groups the run by
        keyword set and yields two.

        Earlier versions keyed bursts on ``photos.burst_id`` (EXIF
        ImageUniqueID, the only value the scanner writes there). That is not
        a burst identifier: the cameras that write it at all reuse the value
        across the life of the body, so it produced a handful of enormous
        false stacks spanning years while every real burst — from cameras
        that omit the tag entirely, which is most of them — stayed unstacked.
        The column is still filterable; it is no longer a stacking signal.

        ``include_offline_folders`` is the opt-in offline collection view
        (PR #1563). Photos whose folder is offline are *shown* — they render
        as read-only placeholders — but they never join a stack: each one
        keeps its own ``photo:<id>`` key and is left out of every duplicate /
        burst tally. They are also left out of the run sequence entirely, so
        an offline frame in the middle of a burst neither splits it nor
        contributes its keywords to it. Three reasons, all about not lying to
        the user:

        * A stack's cover is its only interactive card, and
          ``_STACK_COVER_ORDER`` ranks on quality alone. An offline member
          could win the cover and turn a stack holding perfectly reachable
          frames into a dead placeholder.
        * The stack badge reads as "N photos here to cull". Counting frames
          the user cannot rate, flag, or delete would make that count a
          proxy rather than an answer (CORE_PHILOSOPHY, "no black boxes").
        * A frame that is not shown as part of the stack must not silently
          decide where the stack ends.
        """
        settings = normalize_browse_stack_config(stack_config)
        folder_join, join_clause, where, params = self._scoped_rules(
            rules, collection_id, folder_id, include_offline_folders,
        )
        online = "f.status IN ('ok', 'partial')" if include_offline_folders else "1"
        run_ctes, run_params = self._burst_run_ctes(settings)
        ctes = self._browse_stack_ctes(online, folder_join, join_clause, where, run_ctes)
        return ctes, [*params, *run_params]

    def _browse_stack_ctes(self, online, folder_join, join_clause, where, run_ctes):
        # Keep the projection narrow until callers actually need photo metadata.
        # Fixed keys never participate in a burst, even as a gap between frames.
        return f"""
            WITH {STACK_KEYWORD_SET_CTES}
            , scoped AS (
                SELECT DISTINCT p.id, p.folder_id, p.timestamp, p.file_hash, {online} AS online
                FROM photos p {folder_join} {join_clause} {where}
            ), copies AS (
                SELECT file_hash FROM scoped
                WHERE online AND file_hash <> ''
                GROUP BY file_hash HAVING COUNT(*) > 1
            ), marked AS (
                SELECT id, folder_id, timestamp,
                       CASE WHEN online IS NOT TRUE THEN 'photo:' || id
                            WHEN file_hash IN copies THEN 'duplicate:' || file_hash
                            WHEN timestamp IS NULL THEN 'photo:' || id
                       END AS fixed_key
                FROM scoped
            ), burst_candidates AS (
                SELECT m.id, m.folder_id, m.timestamp,
                       k.species AS _stack_species, k.location AS _stack_location
                FROM marked m LEFT JOIN photo_stack_keywords k ON k.photo_id = m.id
                WHERE m.fixed_key IS NULL
            {run_ctes}
            , keyed AS (
                -- A one-frame run already has a unique key. Its size determines
                -- whether it gets a burst badge, so no join to burst_sizes here.
                SELECT id, _burst_key AS _stack_key, 'burst' AS _kind_if_stacked FROM burst_keys
                UNION ALL
                SELECT id, fixed_key, 'duplicate' FROM marked WHERE fixed_key IS NOT NULL
            )
        """

    def _stack_sort_spec(self, sort):
        return STACK_SORT_SPECS.get(grouped_order(sort)[1], STACK_SORT_SPECS["date"])

    def _stack_sort_clause(self, sort):
        label, _ = grouped_order(sort, "ranked")
        return (f"{label}, " if label else "") + self._stack_sort_spec(sort)["order"]

    def _ranked_stack_query(self, rules, sort="date", collection_id=None,
                            folder_id=None, include_offline_folders=False,
                            stack_config=None):
        """Return the CTE + ``ranked`` window-function block shared by every
        stack-projected query. Callers append their own outer SELECT (with
        ORDER BY and optional LIMIT/OFFSET).

        ``sort`` selects which member each stack's ``_stack_lead_*`` columns
        are read from, so it must match the ``_stack_sort_clause(sort)`` the
        caller orders by.
        """
        ctes, params = self._browse_stack_query_parts(
            rules, collection_id=collection_id, folder_id=folder_id,
            include_offline_folders=include_offline_folders,
            stack_config=stack_config,
        )
        pcols = ", ".join(f"p.{c.strip()}" for c in PHOTO_COLS.split(","))
        if include_offline_folders:
            pcols += ", f.status AS folder_status"
        if grouped_order(sort)[1] in PREDICTION_CONFIDENCE_SORTS:
            pcols += f", {TOP_PREDICTION_CONFIDENCE_EXPR} AS _prediction_confidence"
            params.extend(self.top_prediction_confidence_params())
        cover_order = STACK_COVER_ORDER
        spec = self._stack_sort_spec(sort)
        member_order = spec["member"]
        lead_key = spec["key"]
        ranked = ctes + f"""
            , members AS (
                SELECT {pcols}, keyed._stack_key, keyed._kind_if_stacked
                FROM keyed JOIN photos p ON p.id = keyed.id
                {"JOIN folders f ON f.id = p.folder_id" if include_offline_folders else ""}
            ), ranked AS (
                SELECT members.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY _stack_key ORDER BY {cover_order}
                       ) AS _stack_cover_rank,
                       COUNT(*) OVER (PARTITION BY _stack_key)
                           AS _browse_stack_count,
                       GROUP_CONCAT(id) OVER (
                           PARTITION BY _stack_key
                           ORDER BY timestamp IS NULL, timestamp, filename, id
                           ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                       )
                           AS _browse_stack_member_ids,
                       -- The whole sort key is read off one member: the one
                       -- the unstacked list would show first. Per-term
                       -- aggregates (MAX(rating) beside MIN(filename)) mix
                       -- members and move stacks that the unstacked list
                       -- ranks lower. See _STACK_SORT_SPECS.
                       FIRST_VALUE({lead_key}) OVER (
                           PARTITION BY _stack_key ORDER BY {member_order}
                       ) AS _stack_lead_key,
                       FIRST_VALUE(filename) OVER (
                           PARTITION BY _stack_key ORDER BY {member_order}
                       ) AS _stack_lead_filename,
                       FIRST_VALUE(id) OVER (
                           PARTITION BY _stack_key ORDER BY {member_order}
                       ) AS _stack_lead_id
                FROM members
            )
        """
        return ranked, params

    def query_browse_stacks(self, rules, sort="date", page=1, per_page=50,
                            collection_id=None, folder_id=None,
                            include_offline_folders=False, stack_config=None):
        """Return one representative row per exact-duplicate or burst stack.

        The returned rows have three private columns consumed by the HTTP
        layer: ``_browse_stack_kind``, ``_browse_stack_count``, and
        ``_browse_stack_member_ids``. Singles carry a null kind and otherwise
        retain the ordinary photo-list shape.

        Under a prediction-confidence sort they carry a fourth,
        ``_stack_lead_prediction_confidence``: the score that actually
        positioned the item. A stack is placed by its *leading member* (see
        ``_STACK_SORT_SPECS``) while its cover is chosen on quality, so those
        are often different frames — and a badge showing the cover's own
        score would then name a number that did not decide where the card
        sits. The HTTP layer prefers this value for the card's
        ``prediction_confidence`` (Codex P2 on PR #1670).
        """
        ranked, params = self._ranked_stack_query(
            rules, sort=sort, collection_id=collection_id, folder_id=folder_id,
            include_offline_folders=include_offline_folders,
            stack_config=stack_config,
        )
        lead_confidence = (
            ",\n                   _stack_lead_key"
            " AS _stack_lead_prediction_confidence"
            if grouped_order(sort)[1] in PREDICTION_CONFIDENCE_SORTS else ""
        )
        label, _ = grouped_order(sort, "ranked")
        group_column = f", {label} AS browse_group" if label else ""
        order = self._stack_sort_clause(sort)
        page = max(1, page)
        offset = (page - 1) * per_page
        query = ranked + f"""
            SELECT ranked.*,
                   CASE WHEN _browse_stack_count > 1 THEN _kind_if_stacked END
                       AS _browse_stack_kind{lead_confidence}{group_column}
            FROM ranked
            WHERE _stack_cover_rank = 1
            ORDER BY {order}
            LIMIT ? OFFSET ?
        """
        return self.conn.execute(query, [*params, per_page, offset]).fetchall()

    def browse_stack_totals(self, rules, collection_id=None, folder_id=None,
                           include_offline_folders=False, stack_config=None):
        """Count all items and multi-photo stacks in one scoped projection."""
        ctes, params = self._browse_stack_query_parts(
            rules, collection_id=collection_id, folder_id=folder_id,
            include_offline_folders=include_offline_folders,
            stack_config=stack_config,
        )
        row = self.conn.execute(
            ctes + """
                SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE n > 1) AS stack_count
                FROM (SELECT COUNT(*) AS n FROM keyed GROUP BY _stack_key)
            """,
            params,
        ).fetchone()
        return {"total": int(row["total"]), "stack_count": int(row["stack_count"])}

    @staticmethod
    def _candidate_preference_case(column, ids):
        """ORDER BY fragment ranking ``ids`` in the order they were asked for.

        Position alone does not decide between frames of one stack: they all
        report their cover's position, so a plain ``ORDER BY position, id``
        would answer with whichever frame happens to hold the lowest ID. The
        caller asked about a card, and it named the frame that *is* that card
        first — answering with a hidden member instead would send the client
        off to expand a tray around a frame the user never opened. Binds one
        parameter per ID (the ``IN`` list binds them once more).
        """
        whens = " ".join(f"WHEN ? THEN {rank}" for rank in range(len(ids)))
        return f"CASE {column} {whens} ELSE {len(ids)} END"

    def query_browse_stack_position_first(self, rules, photo_ids, sort="date",
                                          collection_id=None, folder_id=None,
                                          include_offline_folders=False,
                                          stack_config=None):
        """The earliest-placed of ``photo_ids`` once stacks are projected.

        Returns ``(photo_id, position)`` for whichever candidate the grid
        shows first, or ``None`` when the result set contains none of them.

        Browse asks with a list when the card it wants to keep is a stack:
        the reload it is about to paint can drop any individual frame — a
        saved expression that matches only part of a burst, an undo that
        moves frames out of the filter — and any surviving frame the user
        picked identifies the same card. One ranking answers for all of
        them, so the fallback costs one query rather than one page request
        per frame. Ties (frames of one stack share their cover's position)
        resolve by ID so the answer is stable.

        Raises ValueError on malformed rules.
        """
        ids = [int(pid) for pid in dict.fromkeys(photo_ids)]
        if not ids:
            return None
        ranked, params = self._ranked_stack_query(
            rules, sort=sort, collection_id=collection_id, folder_id=folder_id,
            include_offline_folders=include_offline_folders,
            stack_config=stack_config,
        )
        order = self._stack_sort_clause(sort)
        placeholders = ",".join("?" for _ in ids)
        preference = self._candidate_preference_case("ranked.id", ids)
        query = ranked + f"""
            , cover_positions AS (
                SELECT _stack_key AS _position_key,
                       ROW_NUMBER() OVER (ORDER BY {order}) - 1 AS position
                FROM ranked
                WHERE _stack_cover_rank = 1
            )
            SELECT ranked.id AS id, cover_positions.position AS position
            FROM cover_positions
            JOIN ranked ON ranked._stack_key = cover_positions._position_key
            WHERE ranked.id IN ({placeholders})
            ORDER BY position, {preference}
            LIMIT 1
        """
        row = self.conn.execute(query, [*params, *ids, *ids]).fetchone()
        if row is None:
            return None
        return int(row["id"]), int(row["position"])

    def _stacked_photo_ids(self, rules, sort="date",
                           collection_id=None, folder_id=None,
                           stack_config=None, include_offline_folders=False, *, covers_only=False):
        """Shared cover-first stacked ID projection used by every select-all
        endpoint that honors Stacks. For each stack (in the same order
        ``query_browse_stacks`` places covers) emits the cover ID first, then
        the remaining member IDs in the intra-stack order the projection
        exposes as ``browse_stack.photo_ids``. Singles carry themselves.
        """
        ranked, params = self._ranked_stack_query(
            rules, sort=sort, collection_id=collection_id, folder_id=folder_id,
            stack_config=stack_config, include_offline_folders=include_offline_folders,
        )
        order = self._stack_sort_clause(sort)
        query = ranked + f"""
            SELECT id, _browse_stack_member_ids
            FROM ranked
            WHERE _stack_cover_rank = 1
            ORDER BY {order}
        """
        if covers_only:
            return [row["id"] for row in self.conn.execute(query, params)]
        photo_ids = []
        for row in self.conn.execute(query, params).fetchall():
            cover_id = row["id"]
            raw = row["_browse_stack_member_ids"]
            member_ids = (
                [int(value) for value in str(raw).split(",") if value]
                if raw
                else [cover_id]
            )
            # Cover first, then the intra-stack order minus the cover — the
            # same shape ``browse_stack.photo_ids`` carries in the paginated
            # /photos response, so the client's first selected id is always
            # the visible top-level card.
            seen = {cover_id}
            photo_ids.append(cover_id)
            for member_id in member_ids:
                if member_id in seen:
                    continue
                photo_ids.append(member_id)
                seen.add(member_id)
        return photo_ids

    def _burst_keys_for_ids(self, photo_ids, stack_config=None):
        """Return ``{photo_id: burst_key}`` for the ids that land in a burst
        of two or more, using the same CTE chain as the stacked Browse SQL.

        The candidate ids go through a TEMP table rather than an ``IN (...)``
        list: the burst key depends on each frame's neighbours in capture
        order, so chunking the ids would invent a run boundary wherever a
        real burst happened to straddle a chunk.
        """
        ids = list(dict.fromkeys(photo_ids or ()))
        if len(ids) < 2:
            return {}
        settings = normalize_browse_stack_config(stack_config)
        run_ctes, run_params = self._burst_run_ctes(settings)
        self.conn.execute("DROP TABLE IF EXISTS temp._burst_scope")
        self.conn.execute(
            "CREATE TEMP TABLE _burst_scope (id INTEGER PRIMARY KEY)"
        )
        try:
            self.conn.executemany(
                "INSERT OR IGNORE INTO _burst_scope (id) VALUES (?)",
                [(pid,) for pid in ids],
            )
            query = f"""
                WITH {STACK_KEYWORD_SET_CTES}
                , burst_candidates AS (
                    SELECT p.id, p.folder_id, p.timestamp,
                           photo_stack_keywords.species AS _stack_species,
                           photo_stack_keywords.location AS _stack_location
                    FROM photos p
                    JOIN _burst_scope scope ON scope.id = p.id
                    LEFT JOIN photo_stack_keywords ON photo_stack_keywords.photo_id = p.id
                    WHERE p.timestamp IS NOT NULL
                {run_ctes}
                SELECT burst_keys.id AS id, burst_keys._burst_key AS burst_key
                FROM burst_keys
                JOIN burst_sizes
                  ON burst_sizes._burst_key = burst_keys._burst_key
                WHERE burst_sizes._burst_count >= 2
            """
            return {
                row["id"]: row["burst_key"]
                for row in self.conn.execute(query, run_params).fetchall()
            }
        finally:
            self.conn.execute("DROP TABLE IF EXISTS temp._burst_scope")

    @staticmethod
    def _group_ordered_ids(
        ordered_ids, rows_by_id, standalone, duplicate_counts, burst_key_by_id,
    ):
        """``(groups, group_order)``: each id's stack key, first appearance first."""
        groups = {}
        group_order = []
        for pid in ordered_ids:
            row = rows_by_id.get(pid)
            if not row:
                continue
            file_hash = row["file_hash"]
            if pid in standalone:
                key = (None, pid)
            elif file_hash and duplicate_counts.get(file_hash, 0) >= 2:
                key = ("duplicate", file_hash)
            elif pid in burst_key_by_id:
                key = ("burst", burst_key_by_id[pid])
            else:
                key = (None, pid)
            if key not in groups:
                groups[key] = []
                group_order.append(key)
            groups[key].append(pid)
        return groups, group_order

    def collapse_browse_stack_photo_ids(self, photo_ids, standalone_ids=None,
                                        stack_config=None):
        """Collapse an already ordered ID result, preserving group order.

        Visual search has already materialized its relevance-ordered IDs, so
        re-running the metadata SQL would lose that order. This bounded helper
        applies the same duplicate-first overlap rule, then selects a
        quality-ranked cover for each logical item. Group *identity* comes
        from the shared projection (exact-duplicate hash, then
        ``_burst_keys_for_ids``) so a relevance-ordered result and the
        metadata grid always draw the same stack boundaries; only group
        *order* follows the relevance ranking, by first appearance.

        ``standalone_ids`` are photos that must never join a stack — the
        offline members of the opt-in offline collection view. They keep
        their place in the relevance order as their own single-photo item,
        and are left out of every duplicate / burst tally, matching the SQL
        projection in ``_browse_stack_query_parts``.
        """
        standalone = set(standalone_ids or ())
        ordered_ids = list(dict.fromkeys(photo_ids or []))
        if not ordered_ids:
            return []
        rows_by_id = {}
        columns = (
            "id, file_hash, flag, quality_score, subject_sharpness, "
            "sharpness, rating, width, height, file_size"
        )
        for chunk in chunks(ordered_ids):
            placeholders = ",".join("?" * len(chunk))
            for row in self.conn.execute(
                f"SELECT {columns} FROM photos WHERE id IN ({placeholders})",
                list(chunk),
            ).fetchall():
                rows_by_id[row["id"]] = row

        duplicate_counts = {}
        for pid in ordered_ids:
            if pid in standalone:
                continue
            row = rows_by_id.get(pid)
            file_hash = row["file_hash"] if row else None
            if file_hash:
                duplicate_counts[file_hash] = duplicate_counts.get(file_hash, 0) + 1
        # Bursts are resolved in SQL over exactly the frames a burst could
        # still claim, so a member already lost to a duplicate stack (or held
        # out as offline) neither splits a run nor pads its count — the same
        # ordering the metadata projection applies.
        burst_candidates = [
            pid for pid in ordered_ids
            if pid not in standalone
            and rows_by_id.get(pid) is not None
            and not (
                rows_by_id[pid]["file_hash"]
                and duplicate_counts.get(rows_by_id[pid]["file_hash"], 0) >= 2
            )
        ]
        burst_key_by_id = self._burst_keys_for_ids(
            burst_candidates, stack_config=stack_config,
        )

        groups, group_order = self._group_ordered_ids(
            ordered_ids, rows_by_id, standalone, duplicate_counts, burst_key_by_id,
        )

        def cover_score(pid):
            row = rows_by_id[pid]
            flag_rank = {"flagged": 2, "none": 1, None: 1}.get(row["flag"], 0)
            return (
                flag_rank,
                row["quality_score"] if row["quality_score"] is not None else float("-inf"),
                row["subject_sharpness"] if row["subject_sharpness"] is not None else float("-inf"),
                row["sharpness"] if row["sharpness"] is not None else float("-inf"),
                row["rating"] is not None,
                row["rating"] if row["rating"] is not None else 0,
                (row["width"] or 0) * (row["height"] or 0),
                row["file_size"] or 0,
                -pid,
            )

        items = []
        for key in group_order:
            member_ids = groups[key]
            cover_id = max(member_ids, key=cover_score)
            items.append({
                "cover_id": cover_id,
                "kind": key[0],
                "member_ids": member_ids,
            })
        return items

    def query_photo_ids(
        self,
        rules,
        sort="date",
        collection_id=None,
        folder_id=None,
        include_offline_folders=False,
    ):
        """Return every photo id matching a universal-filter rule tree, in
        display order — the rules analog of ``get_photo_ids`` (select-all,
        visual-search candidate scope). Raises ValueError on malformed rules.
        """
        folder_join, join_clause, where, params = self._scoped_rules(
            rules, collection_id, folder_id, include_offline_folders,
        )
        order, order_params = self._photo_sort_clause(sort)
        query = f"""
            SELECT DISTINCT p.id FROM photos p
            {folder_join}
            {join_clause}
            {where}
            ORDER BY {order}
        """
        return [
            row["id"]
            for row in self.conn.execute(query, [*params, *order_params]).fetchall()
        ]

    def query_photo_position_first(
        self,
        rules,
        photo_ids,
        sort="date",
        collection_id=None,
        folder_id=None,
        include_offline_folders=False,
    ):
        """The earliest-placed of ``photo_ids`` in a universal-filter result
        set, as ``(photo_id, position)``, or ``None`` when the result set
        contains none of them.

        Browse asks with a list when the card it is holding onto stands for
        several photos: any frame of a selected stack identifies the same
        card, so a reload that dropped some of them can still be placed by
        the ones it kept. Ranking once answers for every candidate; ties
        resolve by ID so the answer is stable.

        Browse calls this (through ``focus_photo_id`` /
        ``focus_photo_ids`` on ``/api/photos/query`` and the collection
        photos endpoint) when a re-sort has to hold onto the card the user
        has selected. Materializing the ordered ID list and indexing it
        client-side would move O(result set) IDs over the wire on every sort
        change; probing serial pages until the photo appears would issue
        O(position / per_page) filtered queries. A ROW_NUMBER window over the
        same scoped rows the grid pages through answers it in one read.

        Raises ValueError on malformed rules.
        """
        ids = [int(pid) for pid in dict.fromkeys(photo_ids)]
        if not ids:
            return None
        folder_join, join_clause, where, params = self._scoped_rules(
            rules, collection_id, folder_id, include_offline_folders,
        )
        order, order_params = self._photo_sort_clause(sort)
        # Rank exactly the row set ``query_photos`` pages through, DISTINCT
        # included. Today every rule predicate compiles to an EXISTS subquery
        # so nothing fans out, but a window function is evaluated *before*
        # DISTINCT: were a rule ever to introduce a joining clause, ranking
        # the joined rows here would silently report a position the grid
        # never uses. De-duplicating in an inner subquery keeps the two in
        # step by construction. The subquery is aliased ``p`` so the shared
        # ORDER BY expressions keep resolving.
        #
        # Only the id and the sort keys are carried: ``photos.id`` is unique,
        # so de-duplicating on those is identical to de-duplicating on the
        # whole row, and the narrower projection is measurably cheaper to
        # materialize (~30% on a 74k-photo workspace) than ``PHOTO_COLS``.
        # A new entry in ``_PHOTO_SORT_ORDERS`` whose ORDER BY reads another
        # column has to be listed here too, or this query cannot resolve it.
        # The prediction-confidence sorts need nothing extra: they correlate
        # on ``p.id``, which the projection already carries.
        position_cols = (
            "p.id, p.timestamp, p.filename, p.rating, "
            "p.sharpness, p.quality_score, p.folder_id"
        )
        placeholders = ",".join("?" for _ in ids)
        preference = self._candidate_preference_case("id", ids)
        query = f"""
            SELECT id, position FROM (
                SELECT id, ROW_NUMBER() OVER (ORDER BY {order}) - 1 AS position
                FROM (
                    SELECT DISTINCT {position_cols} FROM photos p
                    {folder_join}
                    {join_clause}
                    {where}
                ) p
            ) ordered_photos
            WHERE id IN ({placeholders})
            ORDER BY position, {preference}
            LIMIT 1
        """
        # ORDER BY sits in the outer select list, ahead of the inner
        # subquery's WHERE, so its parameters bind first.
        row = self.conn.execute(
            query, [*order_params, *params, *ids, *ids]
        ).fetchone()
        if row is None:
            return None
        return int(row["id"]), int(row["position"])

    def group_labels(self, group, photo_ids):
        """Group the already scoped relevance order used by visual queries."""
        sql = f"""SELECT p.id, {group_label(group)} AS label FROM photos p
                  WHERE p.id IN (SELECT value FROM json_each(?))"""
        return dict(self.conn.execute(sql, (json.dumps(photo_ids),)))

    def species_navigation(self, scope):
        return self.navigation_counts("species", scope)

    def _navigation_visibility(self, scope, root):
        # Both arms of photo_workspace_visibility as membership tests. Neither
        # arm multiplies rows, so facets can aggregate without DISTINCT or
        # materializing the library's full union first.
        ws = self.workspace_id
        membership = _WORKSPACE_MEMBERSHIP
        # For small workspaces the OR can seek directly to the granted rows.
        # For broad ones, constructing both ID lists costs more than walking
        # the tag or capture index. Estimate with covering indexes only. The
        # estimate affects the query plan, never the membership test.
        restricted = scope.folder_id is not None or scope.collection_id is not None or _names_photos_by_id(root)
        if restricted or self.conn.execute("""
            SELECT 2 * COUNT(*) >= (SELECT COUNT(*) FROM photos)
            FROM photos WHERE folder_id IN (SELECT folder_id FROM workspace_folders WHERE workspace_id=?)
        """, (ws,)).fetchone()[0]:
            membership += " IS TRUE"
        return membership, [ws, ws]

    def navigation_counts(self, section, scope):
        # Physical storage remains navigable when a drive is disconnected.
        offline = section == "folders" or getattr(scope, "include_offline", False)
        root, folders, condition, params = self._compile_rules(
            [] if scope.rules is None else scope.rules, include_offline_folders=offline,
        )
        membership, grants = self._navigation_visibility(scope, root)
        where = "WHERE " + membership + (f" AND ({condition})" if condition else "")
        params = [*grants, *params]
        where, params = self._append_collection_restriction(
            scope.collection_id, where, params, include_offline_folders=offline,
        )
        where, params = self._append_folder_restriction(scope.folder_id, where, params)
        query = f"SELECT p.id, p.folder_id, p.timestamp FROM photos p {folders} {where}"
        if section == "dates":
            return date_counts(self.conn, query, params, self.effective_config())
        aggregate = {"species": species_counts,
                     "places": place_counts, "folders": folder_counts}[section]
        return aggregate(self.conn, query, params)

    def get_filter_field_values(self, field, rules=None, q=None, limit=20,
                                 folder_id=None, collection_id=None, *, include_offline_folders=False):
        """Distinct values (with photo counts) for a suggest-capable field.

        Counts respect the supplied rule tree, so the caller can pass the
        active expression minus the rule being edited and get live facet
        counts (design requirement: counts answer "how many results would I
        get", never a global COUNT(*)). ``folder_id``/``collection_id`` AND
        the same page-scope restrictions Browse applies to
        ``/api/photos/query``; without them the typeahead advertises counts
        computed over the whole workspace while the visible grid is
        folder/collection-scoped, so picking a suggestion can yield fewer
        (or zero) grid results than the badge promised. Raises ValueError
        for fields without value suggestions or malformed rules.
        """
        return self._filter_field_values(
            field, rules, q, limit, folder_id, collection_id, include_offline_folders=include_offline_folders,
        )

    def _filter_field_values(self, field, rules, q, limit, folder_id, collection_id, *,
                             include_offline_folders, include_species: Iterable[str] = ()):
        folder_join, join_clause, where, params = self.build_query_from_rules(
            rules if rules is not None else [], include_offline_folders=include_offline_folders,
        )
        where, params = self._append_collection_restriction(collection_id, where, params)
        where, params = self._append_folder_restriction(folder_id, where, params)
        # The folder picker renders a navigable tree and wants EVERY scoped
        # folder (not just the top 50 by count) so a scoped Browse view's
        # tree isn't silently truncated. Folder counts are naturally bounded
        # by the library's folder table, so a looser cap is safe here;
        # free-text facets (keyword/species/camera-*) keep the tight 50-cap
        # that backs typeahead's "Showing up to 50 choices…" message.
        if field == "folder":
            limit = max(1, min(int(limit or 20), 10000))
            return self._folder_filter_values(
                folder_join, join_clause, where, params, q=q, limit=limit
            )
        limit = max(1, min(int(limit or 20), 50))
        if field == "taxon":
            query = f"SELECT DISTINCT p.id FROM photos p {folder_join} {join_clause} {where}"
            return taxon_choices(self.conn, query, params, q, limit)
        conditions, extra_joins, extra_params, display_expr, group_expr = (
            self._suggest_field_sql(field)
        )
        conditions.append(f"{group_expr} IS NOT NULL")
        # A suggestion selects the saved keyword. Only offer an alternate
        # label for groups with one unambiguous source, counting every member.
        alt = ""
        having = ""
        prefer_ebird = field == "species" and settings_source.get("bird_names") == "ebird"
        bird_names = {}
        if field == "species" and (q or prefer_ebird):
            bird_names = names_for_taxa(TaxaRepository(self.conn), relationships())
        if bird_names:
            source = "coalesce(kv.source_taxon_id, tv.inat_id, -1)"
            alt = f", CASE WHEN min({source}) = max({source}) THEN min({source}) END AS bird_id"
            if q:
                having = ("HAVING vireo_keyword_text_match(value, ?, 0, 0)"
                          " OR vireo_keyword_text_match(json_extract(?, '$.' || bird_id), ?, 0, 0)")
                extra_params.extend([q, json.dumps(bird_names), q])
        elif q:
            # Match the canonical choice before limiting the ranked results.
            conditions.append(f"vireo_keyword_text_match({group_expr}, ?, 0, 0)")
            extra_params.append(q)
        joined = " AND ".join(conditions)
        # ``where`` from ``build_query_from_rules`` is ``WHERE (A) OR (B)``
        # for a top-level ``any`` group. Appending ``AND {joined}`` without
        # wrapping would bind to the last OR branch (AND binds tighter than
        # OR in SQL) and let first-branch rows leak through even when the
        # facet field is NULL or the typeahead doesn't match — so the count
        # no longer answers "how many results would selecting this suggestion
        # return".
        if where:
            where_full = f"WHERE ({where[len('WHERE '):]}) AND {joined}"
        else:
            where_full = f"WHERE {joined}"
        query = f"""
            SELECT {display_expr} AS value, COUNT(DISTINCT p.id) AS count{alt}
            FROM photos p
            {folder_join}
            {join_clause}
            {extra_joins}
            {where_full}
            GROUP BY {group_expr} {having}
            ORDER BY count DESC, value ASC
            LIMIT ?
        """
        # A species outside the top photo results can still enter the picker
        # once its clips count. Stream the ranked groups in that case, keeping
        # only the normal page and the extra names needed for the merge.
        clip_names = {name.lower() for name in include_species} if field == "species" else set()
        rows = self.conn.execute(query, [*params, *extra_params, -1 if clip_names else limit])
        choices = []
        for index, row in enumerate(rows):
            if index < limit or row["value"].lower() in clip_names:
                choice = {"value": row["value"], "count": row["count"]}
                if alt and (bird := bird_names.get(row["bird_id"])) and bird != row["value"]:
                    choice.update(label=bird if prefer_ebird else row["value"],
                                  detail=row["value"] if prefer_ebird else bird)
                choices.append(choice)
        return choices

    def _suggest_field_sql(self, field):
        """``(conditions, extra_joins, extra_params, display_expr, group_expr)``
        for one suggest-capable field; raises ValueError for any other."""
        conditions = []
        extra_joins = ""
        extra_params = []
        if field == "extension":
            # Count each photo under both of its files' formats, so the
            # ``.jpg`` facet counts RAW+JPEG pairs as the extension rule
            # matches them. ``COUNT(DISTINCT p.id)`` folds a pair whose two
            # files share a format.
            extra_joins = " JOIN (SELECT 0 AS side UNION ALL SELECT 1) ext_side"
            display_expr = group_expr = (
                "(CASE ext_side.side WHEN 0 THEN LOWER(p.extension)"
                f" ELSE {COMPANION_EXTENSION_SQL} END)"
            )
        elif field in SUGGEST_VALUE_EXPRS:
            display_expr, group_expr = SUGGEST_VALUE_EXPRS[field]
        elif field == "classifier_model":
            extra_joins = (
                " JOIN detections pick_det ON pick_det.photo_id = p.id"
                " JOIN predictions pick_pred ON pick_pred.detection_id = pick_det.id"
            )
            display_expr = group_expr = "pick_pred.classifier_model"
            # Use the exact same current-prediction, confidence and review
            # visibility rules as an exact model filter. Old/alternative-only
            # models must not become choices that cannot match any photos.
            predicate, predicate_params = _RuleQueryBuilder(self, False)._prediction_exists(
                "pred.classifier_model = pick_pred.classifier_model", []
            )
            conditions.append(predicate)
            extra_params.extend(predicate_params)
        elif field in ("keyword", "species"):
            extra_joins = (
                " JOIN photo_keywords pkv ON pkv.photo_id = p.id"
                " JOIN keywords kv ON kv.id = pkv.keyword_id"
            )
            if field == "species":
                # Canonicalize hierarchy leaves (e.g. ``Desert Verdin``) to
                # the same-taxon top-level root (``Verdin``) that
                # ``get_species_keywords_for_photos`` — and therefore Browse,
                # life-list, and species_representative lookups — report.
                # Otherwise the typeahead would suggest the raw leaf spelling
                # for a photo whose species is displayed as ``Verdin`` in
                # every other view. Deterministic root pick (MIN(id)) mirrors
                # the ``setdefault`` in ``get_species_keywords_for_photos``.
                #
                # BUT: only rewrite hierarchy leaves. When ``kv`` is itself
                # a top-level root (``parent_id IS NULL``),
                # ``get_species_keywords_for_photos`` deliberately keeps the
                # attached root's stored spelling (see its ``is_root`` guard)
                # so curation lookups keyed on that name still resolve. If a
                # taxon has multiple species roots and a photo is tagged
                # with the non-MIN(id) root, rewriting to MIN(id) here would
                # drop the species name Browse shows and make the typeahead
                # return nothing for that root.
                extra_joins += (
                    " LEFT JOIN taxa tv ON tv.id = kv.taxon_id"
                    " LEFT JOIN keywords root_kv"
                    " ON kv.taxon_id IS NOT NULL"
                    " AND kv.parent_id IS NOT NULL"
                    " AND root_kv.taxon_id = kv.taxon_id"
                    " AND root_kv.parent_id IS NULL"
                    " AND (root_kv.is_species = 1 OR root_kv.type = 'taxonomy')"
                    " AND root_kv.id = ("
                    "SELECT MIN(id) FROM keywords"
                    " WHERE taxon_id = kv.taxon_id"
                    " AND parent_id IS NULL"
                    " AND (is_species = 1 OR type = 'taxonomy'))"
                )
                conditions.append("(kv.is_species = 1 OR kv.type = 'taxonomy')")
                conditions.append("(tv.rank = 'species' OR tv.rank IS NULL)")
                display_expr = (
                    "CASE WHEN kv.parent_id IS NULL THEN kv.name"
                    " ELSE COALESCE(root_kv.name, kv.name) END"
                )
                group_expr = display_expr
            else:
                display_expr = "kv.name"
                group_expr = display_expr
        else:
            raise ValueError(f"field {field!r} does not support value suggestions")
        return conditions, extra_joins, extra_params, display_expr, group_expr

    def _folder_filter_values(self, folder_join, join_clause, where, params, q, limit):
        """Folder suggestions with subtree-aware counts.

        The ``folder`` field's engine operators are ``under``/``not_under``,
        which match a folder and every descendant. A count grouped by each
        photo's immediate ``f.path`` therefore misreports what selecting a
        suggested folder would return — a parent with no direct photos but
        matching descendants would be omitted entirely, and any folder with
        both direct and nested photos would undercount. Aggregate over each
        library folder's subtree so the facet answers "how many photos
        would ``folder under=<path>`` return" (design requirement: counts
        never lie about the rule they preview).
        """
        q_condition = ""
        q_params = []
        if q:
            q_condition = " AND vireo_keyword_text_match(ff.path, ?, 0, 0)"
            q_params.append(q)
        # Inner select: photos matching sibling rules with their folder
        # path. Reused verbatim so every rule-engine feature (workspace
        # scope, status filter, sibling predicates) applies unchanged.
        inner = f"""
            SELECT DISTINCT p.id AS pid, f.path AS ppath
            FROM photos p
            {folder_join}
            {join_clause}
            {where}
        """
        # Path normalization matches ``build_query_from_rules`` for the
        # ``folder``/``under`` op so a Windows library's backslash paths
        # aggregate the same way here as they filter there. Both sides
        # collapse ``\`` to ``/`` and strip trailing separators — the
        # engine feeds its value through ``_path_for_subtree_match`` which
        # ``rstrip("/")``s, so folder roots stored with a trailing separator
        # (Windows drive root ``D:\`` normalizes to ``D:/``, POSIX root
        # ``/`` normalizes to ``/``) would otherwise concat to a LIKE
        # pattern with a doubled slash (``D://%`` / ``//%``) that never
        # matches real descendant paths — the suggested root would count 0
        # while ``folder under D:\`` actually returns every photo on the
        # drive. ``norm_folder_like`` additionally escapes SQL LIKE
        # metacharacters (``%`` / ``_``) so a folder like ``/pics/my_dir``
        # only aggregates its own subtree and does not double-count photos
        # under a sibling ``/pics/myXdir``; the engine's ``folder under``
        # op escapes the same characters via ``_escape_like``. The ``\\``
        # escape char is safe to introduce here because path normalization
        # above has already collapsed every literal ``\`` to ``/``.
        norm_photo = "RTRIM(REPLACE(matched.ppath, '\\', '/'), '/')"
        norm_folder = "RTRIM(REPLACE(ff.path, '\\', '/'), '/')"
        norm_folder_like = (
            f"REPLACE(REPLACE({norm_folder}, '%', '\\%'), '_', '\\_')"
        )
        query = f"""
            SELECT ff.path AS value, COUNT(DISTINCT matched.pid) AS count
            FROM folders ff
            JOIN workspace_visible_folders ff_wf
              ON ff_wf.folder_id = ff.id AND ff_wf.workspace_id = ?
            JOIN ({inner}) matched ON (
                {norm_photo} = {norm_folder}
                OR {norm_photo} LIKE {norm_folder_like} || '/%' ESCAPE '\\'
            )
            WHERE ff.path IS NOT NULL{q_condition}
            GROUP BY ff.path
            ORDER BY count DESC, value ASC
            LIMIT ?
        """
        rows = self.conn.execute(
            query, [self.workspace_id, *params, *q_params, limit]
        ).fetchall()
        return [{"value": row["value"], "count": row["count"]} for row in rows]

    def photo_ids(self, collection_id):
        """Return the set of photo IDs in the collection, library-scoped.

        Returns an empty set for a missing collection. Used by stages
        that need to restrict writes to the current pipeline-run scope
        without paging through full photo rows.
        """
        parts = self._build_collection_query(collection_id)
        if parts is None:
            return set()

        folder_join, join_clause, where, params = parts
        query = f"""
            SELECT DISTINCT p.id FROM photos p
            {folder_join}
            {join_clause}
            {where}
        """
        return {row["id"] for row in self.conn.execute(query, params)}

    def create_defaults(self, workspace_id=None):
        """Create default smart collections, skipping any that already exist by name.

        Default to the repository's catalog key unless the caller supplies it.
        """
        ws_id = workspace_id if workspace_id is not None else self.workspace_id
        existing_names = {
            row["name"] for row in self.conn.execute(
                "SELECT name FROM collections WHERE workspace_id = ?", (ws_id,),
            ).fetchall()
        }

        for name, rules in DEFAULT_COLLECTIONS:
            if name not in existing_names:
                self.conn.execute(
                    "INSERT INTO collections (name, rules, workspace_id) VALUES (?, ?, ?)",
                    (name, json.dumps(rules), ws_id),
                )

    def visual_source_row(self, collection_id: int) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT id, visual_json FROM collections "
            "WHERE id = ? AND workspace_id = ?",
            (collection_id, self.workspace_id),
        ).fetchone()



_SQLITE_NUMERIC_TEXT_RE = re.compile(
    r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$",
    re.ASCII,
)
_SQLITE_INTEGER_TEXT_RE = re.compile(r"^[+-]?\d+$", re.ASCII)
# The exact byte set sqlite3Isspace() skips before numeric conversion.
_SQLITE_NUMERIC_WHITESPACE = " \t\n\v\f\r"


def _photo_id_key(value):
    """The integer photo id a ``photo_ids`` rule value names, or None.

    The rules engine matches ints inline and binds anything else, where
    SQLite's integer affinity on ``p.id`` still matches a numeric string, an
    integral float, a string spelling of one (e.g. ``"1.0"`` or ``"1e3"``),
    or a Python bool (SQLite treats ``True``/``False`` as 1/0), so every such
    spelling names the same photo. The rule validator permits those spellings
    (``_is_scalar`` accepts bool alongside int/float/str), so a remap that
    missed them would leave a stale entry for the deleted id and silently
    rejoin the next photo that reuses it.

    Python's numeric grammar is broader than SQLite's — ``str.isdigit`` and
    ``int`` accept Unicode digits (``int("٢") == 2``), and ``float`` accepts
    PEP 515 underscores (``float("1_0") == 10.0``). Neither reaches SQLite's
    numeric affinity, so binding ``"٢"`` or ``"1_0"`` stays TEXT and never
    matches an integer id. Only accept strings SQLite would convert with
    numeric affinity so we do not rewrite an unrelated id.

    Digit-only spellings must parse through ``int``: Python's ``float`` rounds
    integers above 2^53 to the nearest representable double, so a rule value
    of ``"9007199254740993"`` would become ``9007199254740992`` and rewrite
    the wrong photo. SQLite parses that same TEXT as a 64-bit INTEGER exactly,
    so we mirror that by parsing pure-integer spellings with ``int`` and only
    falling back to ``float`` for decimal or exponent forms (where SQLite's
    own REAL conversion loses the same precision).

    Trim only the whitespace SQLite's numeric affinity itself skips (space,
    tab, newline, vertical tab, form feed, carriage return). ``str.strip()``
    without arguments also removes Unicode whitespace like ``\\xa0`` (NBSP)
    and ``\\u2000``-``\\u3000``, but SQLite leaves those bytes in place and
    the TEXT then stays TEXT, never matching an integer id.
    """
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value)
        return None
    if isinstance(value, str):
        text = value.strip(_SQLITE_NUMERIC_WHITESPACE)
        if not text or not _SQLITE_NUMERIC_TEXT_RE.match(text):
            return None
        if _SQLITE_INTEGER_TEXT_RE.match(text):
            try:
                return int(text)
            except ValueError:
                return None
        try:
            as_float = float(text)
        except ValueError:
            return None
        if math.isfinite(as_float) and as_float.is_integer():
            return int(as_float)
    return None


def remap_collection_photo_ids(conn, mapping):
    """Rewrite ``photo_ids`` rules in every workspace's collections.

    ``mapping`` maps a photo id that is leaving the catalog to the id that
    absorbed it, or to None when the photo is simply gone. Photos are global,
    so a static collection in any workspace can name the id, and SQLite reuses
    a freed ``photos.id``: a stale entry would make the next imported photo
    join that collection. A remapped id that the rule already lists is not
    repeated. Runs inside the caller's transaction and never commits. Returns
    the number of collections rewritten.
    """
    targets = {}
    for old, new in mapping.items():
        key = _photo_id_key(old)
        if key is not None:
            targets[key] = new
    if not targets:
        return 0
    # Follow chains (A absorbed into B, then B into C) to the final survivor,
    # so a caller can collect one mapping across a multi-step merge.
    for key in list(targets):
        seen_chain = {key}
        new = targets[key]
        while _photo_id_key(new) in targets and _photo_id_key(new) not in seen_chain:
            seen_chain.add(_photo_id_key(new))
            new = targets[_photo_id_key(new)]
        targets[key] = new
    # Only an id a remap introduces can create a duplicate this pass should
    # fold; duplicates a rule already held are left as the user saved them.
    survivors = {
        k for k in (_photo_id_key(v) for v in targets.values()) if k is not None
    }

    def rewrite(node):
        if isinstance(node, list):
            changed_any = False
            for child in node:
                changed_any = rewrite(child) or changed_any
            return changed_any
        if not isinstance(node, dict):
            return False
        changed_any = rewrite(node.get("rules"))
        if node.get("field") != "photo_ids":
            return changed_any
        values = node.get("value")
        if not isinstance(values, list):
            return changed_any
        out = []
        seen = set()
        changed = False
        for v in values:
            key = _photo_id_key(v)
            if key in targets:
                changed = True
                v = targets[key]
                if v is None:
                    continue
                key = _photo_id_key(v)
            if key in survivors:
                if key in seen:
                    changed = True
                    continue
                seen.add(key)
            out.append(v)
        if changed:
            node["value"] = out
        return changed_any or changed

    rewritten = 0
    # Scan every collection: ``add_collection`` stores callers' JSON verbatim,
    # so a valid rule can spell the field with unicode escapes like
    # ``"photo\\u005fids"`` (which the rules engine parses as ``photo_ids``).
    # A raw-text ``LIKE '%photo_ids%'`` filter would miss it and leave the
    # stale id behind for the next photo that reuses it.
    rows = conn.execute("SELECT id, rules FROM collections").fetchall()
    for row in rows:
        try:
            rules = json.loads(row["rules"])
        except (TypeError, ValueError):
            continue
        if rewrite(rules):
            conn.execute(
                "UPDATE collections SET rules = ? WHERE id = ?",
                (json.dumps(rules), row["id"]),
            )
            rewritten += 1
    # Workspace collections copied into a live view may include manual lists.
    # Reuse the same rewrite before SQLite can reuse a deleted photo id.
    for row in conn.execute("SELECT id, definition FROM library_views").fetchall():
        data = json.loads(row["definition"])
        included = data.get("choices", {}).get("folders", {}).get("include")
        if rewrite(data) | rewrite(included):
            conn.execute(
                "UPDATE library_views SET definition=?, revision=revision+1 WHERE id=?",
                (json.dumps(data, sort_keys=True, separators=(",", ":")), row["id"]),
            )
    _retire_affected_sites(conn, targets, rewrite)
    return rewritten


def _retire_affected_sites(conn, targets, rewrite):
    # Published links still exist after removal. Keep the destination and
    # its prior membership protected, but retire the stale source and cover
    # before SQLite can assign the same row number to a different original.
    for row in conn.execute("SELECT destination, source, settings FROM library_sites").fetchall():
        source = json.loads(row["source"])
        settings = json.loads(row["settings"])
        if source.get("invalidated"):
            continue
        view = source.get("view") or {}
        included = view.get("choices", {}).get("folders", {}).get("include")
        if (settings.get("cover_id") in targets
                or any(pid in targets for pid in settings.get("published_photos", []))
                or rewrite(view) or rewrite(included)):
            settings["cover_id"] = None
            conn.execute(
                "UPDATE library_sites SET source=?, settings=? WHERE destination=?",
                (json.dumps({"catalog": source["catalog"], "invalidated": True}),
                 json.dumps(settings), row["destination"]),
            )


def photo_ids_named_by_collections(conn):
    """Every photo id any workspace's ``photo_ids`` rule names.

    Read with the same traversal and id coercion as
    ``remap_collection_photo_ids``, so an id found here is one that call
    can remove.
    """
    named = set()
    for row in conn.execute("SELECT rules FROM collections"):
        try:
            named.update(_photo_id_entries(json.loads(row[0])))
        except (TypeError, ValueError):
            continue
    return named


def _photo_id_entries(node):
    """Yield the id key of every ``photo_ids`` entry in a rule tree, repeats included."""
    if isinstance(node, list):
        for child in node:
            yield from _photo_id_entries(child)
        return
    if not isinstance(node, dict):
        return
    yield from _photo_id_entries(node.get("rules"))
    if node.get("field") != "photo_ids":
        return
    values = node.get("value")
    if isinstance(values, list):
        for value in values:
            key = _photo_id_key(value)
            if key is not None:
                yield key


# SQLite rowids are signed 64-bit integers; a key outside that range names
# no photo and cannot be bound as a parameter.
_ROWID_MIN = -(2 ** 63)
_ROWID_MAX = 2 ** 63 - 1


def _photo_ids_without_rows(conn, ids):
    """The ids in ``ids`` that no ``photos`` row has.

    Reads whichever is cheaper: every photo id (``SELECT id FROM photos``
    scans the smallest covering index, never the wide table rows; 15 ms for
    100k photos), or a primary-key lookup per id, which reads a table page
    each (about 1 ms per thousand) and only wins when the ids are few next
    to the catalog. The highest photo id stands in for the catalog's size.
    """
    wanted = {i for i in ids if _ROWID_MIN <= i <= _ROWID_MAX}
    missing = set(ids) - wanted
    if not wanted:
        return missing
    top = conn.execute("SELECT MAX(id) FROM photos").fetchone()[0]
    if top is None:
        return set(ids)
    present = set()
    if 8 * len(wanted) < top:
        for chunk in chunked(sorted(wanted)):
            marks = ",".join("?" for _ in chunk)
            present.update(
                row[0] for row in conn.execute(
                    f"SELECT id FROM photos WHERE id IN ({marks})", chunk,
                )
            )
    else:
        # No WHERE on purpose: an ``id BETWEEN`` bound turns this into a
        # rowid range search over the table itself, several times slower
        # warm and far worse on a cold cache.
        for row in conn.execute("SELECT id FROM photos"):
            if row[0] in wanted:
                present.add(row[0])
    return missing | (wanted - present)


def prune_collection_ids_of_missing_photos(conn):
    """Remove every ``photo_ids`` entry that names a photo no longer cataloged.

    Such an entry shows nothing today (the rules engine compiles the list to
    ``p.id IN (...)``), but the filter bar's "N hand-picked photos" chip
    counts it, a collection saved from that filter copies it, and a new
    photo that is handed the freed id would silently join the collection.
    Only the dangling entries are removed, through
    ``remap_collection_photo_ids``; every other rule, and every id that
    still has a photo, is left alone. No photo, file or other table is
    touched, and nothing is committed: the caller's unit of work owns that.

    Returns one ``{"collection_id", "workspace_id", "name", "removed"}``
    dict per collection rewritten, ``removed`` counting entries (a rule that
    listed a missing id twice loses both).
    """
    named = photo_ids_named_by_collections(conn)
    if not named:
        return []
    missing = _photo_ids_without_rows(conn, named)
    if not missing:
        return []
    pruned = []
    for row in conn.execute(
        "SELECT id, workspace_id, name, rules FROM collections ORDER BY id"
    ).fetchall():
        try:
            entries = _photo_id_entries(json.loads(row[3]))
            removed = sum(1 for key in entries if key in missing)
        except (TypeError, ValueError):
            continue
        if removed:
            pruned.append({
                "collection_id": row[0],
                "workspace_id": row[1],
                "name": row[2],
                "removed": removed,
            })
    remap_collection_photo_ids(conn, dict.fromkeys(missing))
    return pruned


def _is_scalar(value):
    return value is None or isinstance(value, str | int | float | bool)


class _SearchMatches(dict):
    """Internal ID set. A client cannot submit a precomputed search."""

    def __init__(self, ids):
        super().__init__(field="photo_ids", value=ids)


class SnapshotMembers(dict):
    """Internal rule for a resolved snapshot. JSON filters cannot construct one."""

    def __init__(self, view_id):
        super().__init__(field="library_snapshot", value=view_id)


def _names_photos_by_id(root):
    """A required ID list or snapshot bounds the result to the named photos."""
    return root.get("mode", "all") == "all" and any(
        child.get("field") == "photo_ids" or isinstance(child, SnapshotMembers) for child in root["rules"]
    )


def _validate_node(node):
    if not isinstance(node, dict):
        raise ValueError("each rule must be an object")
    if "rules" in node and "field" not in node:
        mode = node.get("mode", "all")
        if mode not in ("all", "any", "none"):
            raise ValueError("rule group mode must be all, any, or none")
        children = node.get("rules")
        if not isinstance(children, list):
            raise ValueError("rule group rules must be a list")
        for child in children:
            _validate_node(child)
        return
    if "field" not in node:
        raise ValueError("each rule must have a 'field'")
    field = node.get("field")
    op = node.get("op")
    value = node.get("value")
    if op == "recent":
        if not isinstance(value, dict):
            raise ValueError("recent rules take a {n, unit} object value")
        n = value.get("n")
        if not isinstance(n, int) or isinstance(n, bool) or n < 1:
            raise ValueError("recent n must be a positive integer")
        if value.get("unit", "days") not in ("days", "weeks", "months", "years"):
            raise ValueError("recent unit must be days, weeks, months, or years")
        return
    list_allowed = (
        field in ("photo_ids", "direct_folder")
        or op in ("in", "not_in", "between")
    )
    if isinstance(value, list):
        if not list_allowed:
            raise ValueError(f"rule field {field!r} does not accept a list value")
        if op == "between" and len(value) != 2:
            raise ValueError("between rules take a [low, high] value")
        for item in value:
            if not _is_scalar(item):
                raise ValueError("rule list values must be scalars")
        return
    if op in ("in", "not_in", "between"):
        raise ValueError(f"rule op {op!r} requires a list value")
    if not _is_scalar(value):
        raise ValueError("rule value must be a scalar")


def _truthy(value):
    return value is True or value == 1 or value == "1" or value == "true"


def _falsey(value):
    return value is False or value == 0 or value == "0" or value == "false"


def _boolean_predicate(has_sql, op, value, params=None):
    """Boolean-typed leaf builder used by every ``BOOLEAN_OPS`` field.

    Guards ``op`` so a malformed rule such as
    ``{"field":"has_edits","op":"contains","value":1}`` surfaces as a
    ``ValueError`` (→ 400 at the API layer) instead of the silent
    match the numeric branch already rejects — otherwise a client
    can slip past the registry by inventing an op. Also guards
    ``value``: without this, ``{"field":"has_gps","op":"is",
    "value":"yes"}`` would fall to the negative branch (``_truthy``
    only accepts True/1/"1"/"true") and quietly return the ``is
    false`` predicate, flipping the client's intent.
    """
    if op not in ("equals", "is", "is not"):
        raise ValueError(f"unsupported boolean rule op: {op!r}")
    if _truthy(value):
        want_true = True
    elif _falsey(value):
        want_true = False
    else:
        raise ValueError(
            f"boolean rule value must be true/false, got {value!r}"
        )
    if op == "is not":
        want_true = not want_true
    return (has_sql if want_true else f"NOT ({has_sql})"), list(params or [])


def _numeric_condition(column, op, value, allow_null=False):
    if op == ">=":
        return f"{column} >= ?", [value]
    if op == "<=":
        return f"{column} <= ?", [value]
    if op == ">":
        return f"{column} > ?", [value]
    if op == "<":
        return f"{column} < ?", [value]
    if op == "between":
        return f"({column} >= ? AND {column} <= ?)", [value[0], value[1]]
    if op in ("equals", "is"):
        return f"{column} = ?", [value]
    if op == "is not":
        prefix = f"{column} IS NULL OR " if allow_null else ""
        return f"({prefix}{column} != ?)", [value]
    # Reject the op instead of silently emitting a constant-false
    # predicate — /api/photos/query catches ValueError and returns
    # 400, so a malformed rule like ``{"field":"file_size","op":
    # "contains","value":1}`` surfaces as a validation error instead
    # of a 200 with an empty result set.
    raise ValueError(f"unsupported numeric rule op: {op!r}")


def species_keyword_from(sfx=""):
    """FROM/WHERE fragment selecting a photo's species-rank keywords.

    Shared by the Dashboard, ``has_species`` and ``species_count`` so they can
    never disagree about what counts as a species: a keyword
    qualifies when either the legacy ``is_species`` flag is set OR
    it is a taxonomy row, AND its linked taxon (if any) has rank
    ``species``. This mirrors
    ``get_species_keywords_for_photos`` — the resolver behind the
    species shown in Browse, the life list, and species
    representatives — so the filters agree with what the UI shows.

    ``sfx`` suffixes the table aliases so callers that need more
    than one species subquery in the same statement don't collide.
    """
    return (
        f"FROM photo_keywords pk{sfx} "
        f"JOIN keywords k{sfx} ON k{sfx}.id = pk{sfx}.keyword_id "
        f"LEFT JOIN taxa t{sfx} ON t{sfx}.id = k{sfx}.taxon_id "
        f"WHERE pk{sfx}.photo_id = p.id "
        f"AND (k{sfx}.is_species = 1 OR k{sfx}.type = 'taxonomy') "
        f"AND (t{sfx}.rank = 'species' OR t{sfx}.rank IS NULL)"
    )


# Look a whole list up in one subquery. A subquery per name makes the query
# time grow with the square of the list, which takes hours for a few hundred
# names. ``IN`` keeps the case folding of the name column on its left.
_IN_NAMES = "IN (SELECT value FROM json_each(?))"


def _names_json(names):
    return json.dumps([name if name is None else str(name) for name in names])


def _keyword_exists(predicate, predicate_params):
    return (
        "EXISTS (SELECT 1 FROM photo_keywords pk "
        "JOIN keywords k ON k.id = pk.keyword_id "
        f"WHERE pk.photo_id = p.id AND {predicate})",
        list(predicate_params),
    )


def _keyword_not_exists(predicate, predicate_params):
    return (
        "NOT EXISTS (SELECT 1 FROM photo_keywords pk "
        "JOIN keywords k ON k.id = pk.keyword_id "
        f"WHERE pk.photo_id = p.id AND {predicate})",
        list(predicate_params),
    )


def _species_exists(name_op):
    return (
        "EXISTS (SELECT 1 FROM photo_keywords pk "
        "JOIN keywords k ON k.id = pk.keyword_id "
        "LEFT JOIN taxa t ON t.id = k.taxon_id "
        "WHERE pk.photo_id = p.id AND "
        + _species_name_matches(name_op)
        + ")"
    )


def _species_name_matches(name_op):
    """``name_op`` is a SQL fragment with ``{name_col}`` for
    the column reference — e.g. ``{name_col} = ?`` or
    ``{name_col} LIKE ?``. Formatted four times, once per
    branch below; parameter order below must match this
    ordering.
    """
    legacy_pred = name_op.format(name_col="k.name")
    # An attached root (``k.parent_id IS NULL``) surfaces
    # under its own stored spelling everywhere else:
    # ``get_species_keywords_for_photos`` keeps it (its
    # ``is_root`` guard) and ``/api/filters/values``
    # groups by ``kv.name``. Match only that spelling —
    # never a same-taxon sibling root — so a taxon with
    # multiple roots (say ``American Crow`` MIN(id) and
    # ``crow (american)``) doesn't cross-match: selecting
    # the ``American Crow`` suggestion must not return
    # photos the typeahead counts under ``crow (american)``.
    self_pred = name_op.format(name_col="k.name")
    # A hierarchy leaf (``k.parent_id IS NOT NULL``) is
    # displayed as the canonical MIN(id) root spelling of
    # its taxon — that's what
    # ``get_species_keywords_for_photos``'s
    # ``canonical_roots`` and ``/api/filters/values``'s
    # ``root_kv.id = MIN(id)`` both surface. Match only
    # that MIN(id) root's name so the filter agrees with
    # what typeahead offers and Browse shows; any-root
    # matching would let a leaf photo satisfy a rule for
    # a sibling-root spelling that never appears in the
    # UI.
    root_pred = name_op.format(name_col="root.name")
    # A hierarchy leaf whose taxon has no top-level root row
    # in ``keywords`` (repair detached the ``Verdin`` root
    # and left only the ``Desert Verdin`` leaf) is shown as
    # its own leaf spelling by
    # ``get_species_keywords_for_photos`` and by
    # ``/api/filters/values`` (``COALESCE(root.name, k.name)``).
    # Fall back to matching the leaf's own ``k.name`` so a
    # ``species is "Desert Verdin"`` rule matches those
    # photos — otherwise the filter would silently exclude
    # them (and ``is not`` would silently include them).
    leaf_no_root_pred = name_op.format(name_col="k.name")
    return (
        "(k.is_species = 1 OR k.type = 'taxonomy') "
        "AND (t.rank = 'species' OR t.rank IS NULL) "
        "AND ("
        f"(k.taxon_id IS NULL AND {legacy_pred})"
        " OR (k.taxon_id IS NOT NULL AND ("
        f"(k.parent_id IS NULL AND {self_pred})"
        " OR (k.parent_id IS NOT NULL AND ("
        "EXISTS ("
        "SELECT 1 FROM keywords root "
        "WHERE root.taxon_id = k.taxon_id "
        "AND root.parent_id IS NULL "
        "AND (root.is_species = 1 OR root.type = 'taxonomy') "
        "AND root.id = ("
        "SELECT MIN(id) FROM keywords "
        "WHERE taxon_id = k.taxon_id "
        "AND parent_id IS NULL "
        "AND (is_species = 1 OR type = 'taxonomy')) "
        f"AND {root_pred})"
        " OR (NOT EXISTS ("
        "SELECT 1 FROM keywords rootless "
        "WHERE rootless.taxon_id = k.taxon_id "
        "AND rootless.parent_id IS NULL "
        "AND (rootless.is_species = 1 OR rootless.type = 'taxonomy')"
        f") AND {leaf_no_root_pred})"
        ")))))"
    )


# Plain numeric photo columns, keyed by rule field.
_NUMERIC_RULE_COLUMNS = {
    "rating": "p.rating",
    "quality_score": "p.quality_score",
    "sharpness": "p.sharpness",
    "subject_sharpness": "p.subject_tenengrad",
    "noise_estimate": "p.noise_estimate",
    "crop_complete": "p.crop_complete",
    "file_size": "p.file_size",
    "width": "p.width",
    "height": "p.height",
    "focal_length": "p.focal_length",
    "aperture": "p.aperture",
    "shutter_speed": "p.shutter_speed",
    "iso": "p.iso",
    "gps_lat": "p.latitude",
    "gps_lng": "p.longitude",
}

_TAXONOMY_RULE_FIELDS = (
    "taxonomy_kingdom",
    "taxonomy_phylum",
    "taxonomy_class",
    "taxonomy_order",
    "taxonomy_family",
    "taxonomy_genus",
)

_TEXT_RULE_FIELDS = ("filename", "camera_make", "camera_model", "lens")

# A companion can be a bare name or a POSIX/Windows path. Extract the basename
# first, so dots in directories cannot become formats. SQLite has no last-index
# operation: trimming every non-separator character finds the final separator.
_COMPANION_PATH_SQL = "replace(p.companion_path, char(92), '/')"
_COMPANION_BASENAME_SQL = (
    f"substr({_COMPANION_PATH_SQL}, length(rtrim({_COMPANION_PATH_SQL},"
    f" replace({_COMPANION_PATH_SQL}, '/', ''))) + 1)"
)
_COMPANION_LAST_DOT_SQL = (
    f"length(rtrim({_COMPANION_BASENAME_SQL},"
    f" replace({_COMPANION_BASENAME_SQL}, '.', '')))"
)
# Match splitext semantics: a final dot must follow a non-dot basename
# character. Leading-dot names such as .hidden and ..hidden have no extension.
COMPANION_EXTENSION_SQL = (
    f"(CASE WHEN {_COMPANION_LAST_DOT_SQL} >"
    f" length({_COMPANION_BASENAME_SQL}) -"
    f" length(ltrim({_COMPANION_BASENAME_SQL}, '.'))"
    f" THEN LOWER(substr({_COMPANION_BASENAME_SQL},"
    f" {_COMPANION_LAST_DOT_SQL})) END)"
)


class _RuleQueryBuilder:
    """Compiles one validated rule tree for ``build_query_from_rules``.

    Each leaf builder takes ``(field, op, value, rule)`` and returns
    ``(sql, params)``, or None when it does not handle the op, which
    ``build_leaf`` reports as an unsupported field/op.
    """

    def __init__(self, repo, row_scoped):
        self._repo = repo
        self._row_scoped = row_scoped
        self._conf_cache = {}
        self._bird_names = None

    def build_node(self, node):
        if "rules" in node and "field" not in node:
            mode = node.get("mode", "all")
            child_sql = []
            params = []
            for child in node.get("rules", []):
                sql, child_params = self.build_node(child)
                if sql:
                    child_sql.append(f"({sql})")
                    params.extend(child_params)
            if not child_sql:
                return ("0", []) if mode == "any" else (None, [])
            if mode == "all":
                return " AND ".join(child_sql), params
            if mode == "any":
                return " OR ".join(child_sql), params
            return "NOT (" + " OR ".join(child_sql) + ")", params
        return self.build_leaf(node)

    def build_leaf(self, rule):
        if isinstance(rule, _SearchMatches):
            return "p.id IN (SELECT value FROM json_each(?))", [rule["value"]]
        if isinstance(rule, SnapshotMembers):
            # Intersect with current visibility and the other filters as usual.
            return "p.id IN (SELECT photo_id FROM library_snapshot_members WHERE view_id=?)", [rule["value"]]
        field = rule["field"]
        op = rule.get("op", "")
        value = rule.get("value")
        if field in ("camera_make", "camera_model", "lens") and op in ("in", "not_in"):
            # Reuse exact-match semantics (case folding and missing-value
            # handling). Excluding several values means
            # none may match, not merely that one selected value is absent.
            return self.build_node({
                "mode": "any" if op == "in" else "all",
                "rules": [{**rule, "op": "is" if op == "in" else "is not", "value": item}
                          for item in value],
            }) if value else (("0" if op == "in" else "1"), [])
        build = _LEAF_RULE_BUILDERS.get(field) if isinstance(field, str) else None
        result = None if build is None else build(self, field, op, value, rule)
        if result is None:
            raise ValueError(f"unsupported collection rule field/op: {field}/{op}")
        return result

    def _min_detector_conf(self):
        """Lazily read the effective library detector_confidence floor —
        the effective config reads the settings file, so only pay for it when a prediction
        rule actually references it. Cached across every _prediction_exists
        call in the same query so a rule tree with multiple prediction
        predicates doesn't reread the config per predicate.
        """
        if "value" not in self._conf_cache:
            self._conf_cache["value"] = float(
                config_value(self._repo.effective_config(), "detector_confidence")
            )
        return self._conf_cache["value"]

    def _text_condition(self, column, op, value, case_sensitive=False):
        """Text-field predicate. Returns (cond, params) or None for an
        unrecognized op (caller falls through to the unsupported-rule
        error). Case-insensitive by default, matching SQLite LIKE; the
        case-sensitive variants avoid PRAGMA case_sensitive_like, which
        cannot be scoped to one query.
        """
        text = str(value if value is not None else "")
        if op in ("contains", "not_contains"):
            if case_sensitive:
                cond, params = f"instr({column}, ?) > 0", [text]
            else:
                cond = f"{column} LIKE ? ESCAPE '\\'"
                params = [f"%{escape_like(text)}%"]
            if op == "not_contains":
                return f"({column} IS NULL OR NOT ({cond}))", params
            return cond, params
        if op in ("starts_with", "ends_with"):
            if not text:
                return "1", []
            if case_sensitive:
                if op == "starts_with":
                    return f"substr({column}, 1, {len(text)}) = ?", [text]
                return f"substr({column}, -{len(text)}) = ?", [text]
            pattern = (
                escape_like(text) + "%" if op == "starts_with"
                else "%" + escape_like(text)
            )
            return f"{column} LIKE ? ESCAPE '\\'", [pattern]
        if op in ("equals", "is"):
            if case_sensitive:
                return f"{column} = ?", [text]
            return f"LOWER({column}) = LOWER(?)", [text]
        if op == "is not":
            if case_sensitive:
                return f"({column} IS NULL OR {column} != ?)", [text]
            return f"({column} IS NULL OR LOWER({column}) != LOWER(?))", [text]
        return None

    def _prediction_exists(self, predicate, predicate_params, review_join=False):
        # Pin to the most recent labels_fingerprint per
        # (detection_id, classifier_model), matching how the dashboard
        # (get_top_prediction_for_photo, prediction_status queries)
        # decides which prediction row is "current". Without this pin,
        # a rerun classifier with a new fingerprint leaves an older
        # accepted row around and universal-filter rules
        # (prediction_status is accepted, prediction_confidence >= X,
        # classifier_model is Y, taxonomy_* is Z) still match the
        # stale prediction — disagreeing with the review UI that only
        # shows the current fingerprint.
        fingerprint_pin = (
            " AND pred.labels_fingerprint = ("
            "SELECT pr2.labels_fingerprint FROM predictions pr2 "
            "WHERE pr2.detection_id = pred.detection_id "
            "AND pr2.classifier_model = pred.classifier_model "
            "ORDER BY pr2.created_at DESC, pr2.id DESC LIMIT 1)"
        )
        # Always join prediction_review so alternatives can be filtered
        # out below — the review_join parameter is retained for callers
        # that also read prv.status in their predicate.
        review = f" {prediction_review_join('pred', 'prv')}"
        # Filters that represent the *displayed* prediction (confidence,
        # classifier_model, taxonomy_*, plus the status predicates that
        # already read prv.status) must ignore runner-up rows stored
        # with prv.status = 'alternative'. Otherwise a top prediction
        # at 0.95 with an alternative at 0.10 would satisfy
        # prediction_confidence <= 0.2 even though /api/predictions
        # (app.py:12386-12388) drops alternatives from top-level results.
        not_alternative = (
            f" AND {prediction_review_status('prv')} != 'alternative'"
        )
        # Gate by the effective library detector_confidence floor.
        # /api/photos/query's response goes through
        # get_detections_for_photos() (which applies this threshold),
        # and the dashboard prediction counters + query_move_rule_matches
        # apply it too. Without gating here, a below-threshold hidden
        # detection whose accepted/high-confidence prediction is stale
        # from a previous run would still satisfy prediction_status,
        # prediction_confidence, classifier_model, and taxonomy_* rules,
        # so the universal filter would include a photo the Browse view
        # shows with no visible detection context.
        conf_filter = f" AND {retained_region_sql('det')}"
        params = (
            [self._repo.workspace_id]
            + [self._min_detector_conf()]
            + list(predicate_params)
        )
        return (
            "EXISTS (SELECT 1 FROM detections det "
            "JOIN predictions pred ON pred.detection_id = det.id"
            f"{review} WHERE det.photo_id = p.id{conf_filter}"
            f"{not_alternative} "
            f"AND {predicate}{fingerprint_pin})",
            params,
        )

    def _color_exists(self, colors):
        placeholders = ",".join("?" * len(colors))
        return (
            "EXISTS (SELECT 1 FROM photo_color_labels pcl "
            "WHERE pcl.photo_id = p.id AND pcl.workspace_id = ? "
            f"AND pcl.color IN ({placeholders}))",
            [self._repo.workspace_id, *colors],
        )

    def _metadata_rule(self, field, op, value, rule):
        if op not in ("contains", "not_contains", *WORD_SEARCH_OPS):
            raise ValueError("metadata search requires contains/not_contains, word, word_prefix or phrase")
        if not isinstance(value, str) or not value.strip():
            raise ValueError("metadata search requires a nonempty string")
        if len(value) > 4096:
            raise ValueError("metadata search is limited to 4,096 characters")
        term = SearchTerm(value, op)
        # Include the displayed species spelling even on a hierarchy leaf.
        species = _species_name_matches(term.text_sql("{name_col}"))
        binds = term.text_params * 4
        # Match the small reviewed list once per term. Preserve the existing
        # keyword-only and exact species predicates used by saved filters.
        if self._bird_names is None:
            self._bird_names = names_for_taxa(TaxaRepository(self._repo.conn), relationships())
        if self._bird_names:
            species += (" OR ((k.is_species = 1 OR k.type = 'taxonomy')"
                        " AND coalesce(k.source_taxon_id, t.inat_id) IN ("
                        "SELECT cast(key AS INTEGER) FROM json_each(?) WHERE " + term.text_sql("value") + "))")
            binds.extend([json.dumps(self._bird_names), *term.text_params])
        parts, params = photo_metadata_predicates(term, species, binds)
        parts.append(
            "EXISTS (SELECT 1 FROM photo_color_labels search_color "
            "WHERE search_color.photo_id = p.id AND search_color.workspace_id = ? "
            f"AND {term.text_sql('search_color.color')})"
        )
        params.extend([self._repo.workspace_id, *term.text_params])
        if self._repo.workspace_id is None:
            condition = "(" + " OR ".join(parts) + ")"
            return (f"NOT {condition}" if op == "not_contains" else condition), params
        prediction_sql, prediction_params = self._prediction_exists(
            values_contain(term, prediction_search_values("pred")
                           + [prediction_review_status('prv')]),
            term_binds(term),
        )
        # Once a photo has a species, search matches what the user said it
        # is, not what a classifier guessed: a Wood duck photo must not
        # answer "least" through a stray detection's "Least Grebe" guess.
        # Predictions still find photos nobody has identified yet.
        parts.append(
            f"(NOT EXISTS (SELECT 1 {species_keyword_from('_search')}) "
            f"AND {prediction_sql})"
        )
        params.extend(prediction_params)
        condition = "(" + " OR ".join(parts) + ")"
        return (f"NOT {condition}" if op == "not_contains" else condition), params

    def _navigation_rule(self, field, op, value, rule):
        if "workspace_id" not in rule or not self._repo._owns_navigation_rule(rule["workspace_id"]):
            raise ValueError("Selection belongs to a different catalog")
        condition = {"species_branch": species_condition, "place_branch": place_condition,
                     "capture_period": date_condition, "direct_folder": folder_condition}[field]
        return condition(op, value)

    def _keyword_identity_rule(self, field, op, value, rule):
        if op != 'equals' or not isinstance(value, str) or not value:
            raise ValueError('keyword_identity requires an equals rule with a nonempty identity')
        return (
            'EXISTS (SELECT 1 FROM photo_keywords pki '
            'JOIN keywords ki ON ki.id = pki.keyword_id '
            f'WHERE pki.photo_id = p.id AND ({identity_sql("ki")}) = ?)',
            [value],
        )

    def _all_rule(self, field, op, value, rule):
        """Sentinel for defaults like "All Photos" — adds no condition,
        so the library-folder join alone determines matches.
        """
        return None, []

    def _imported_set_rule(self, field, op, value, rule):
        if type(value) is not int or not 0 < value < 2**63:
            raise ValueError("Invalid imported set identifier")
        return "p.id IN (SELECT photo_id FROM library_origin_members WHERE origin=?)", [value]

    def _library_media_rule(self, field, op, value, rule):
        # Photo operations must resolve to zero targets in a videos-only view.
        if value not in ("photos", "videos"):
            raise ValueError("Unknown media type")
        return ("1" if value == "photos" else "0"), []

    def _available_rule(self, field, op, value, rule):
        if value is not True:
            raise ValueError("Invalid availability filter")
        return "p.folder_id IN (SELECT id FROM folders WHERE status IN ('ok','partial'))", []

    def _photo_ids_rule(self, field, op, value, rule):
        ids = value if isinstance(value, list) else []
        if not ids:
            return "0", []
        # Inline integer ids as SQL literals instead of binding one
        # parameter per id — a static collection created from a large
        # selection would otherwise exceed SQLite's bound-parameter
        # cap on every query against the collection, permanently. A
        # temp table (as StatsRepository.scope_clause uses) isn't composable here:
        # the returned clause may be embedded in queries that run
        # later and repeatedly. Only ints are inlined (injection-safe);
        # any non-int leftovers (malformed rules, rare) keep the
        # parameter-binding path so comparison semantics are unchanged.
        int_ids = [
            v for v in ids
            if isinstance(v, int) and not isinstance(v, bool)
        ]
        other = [
            v for v in ids
            if not (isinstance(v, int) and not isinstance(v, bool))
        ]
        parts = []
        params = []
        if int_ids:
            parts.append(
                "p.id IN (%s)" % ",".join(str(v) for v in int_ids)
            )
        if other:
            placeholders = ",".join("?" for _ in other)
            parts.append(f"p.id IN ({placeholders})")
            params = list(other)
        if len(parts) == 1:
            return parts[0], params
        return "(" + " OR ".join(parts) + ")", params

    def _life_list_uncounted_rule(self, field, op, value, rule):
        if op not in ("equals", "is") or not isinstance(value, str):
            raise ValueError("invalid Life List identification filter")
        try:
            token = json.loads(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "invalid Life List identification filter"
            ) from exc
        # The Library counts exactly the selected photos, including any
        # rejected ones. Match the label and its canonical taxon identity
        # across imports, suppressing the same redundant ancestor tags.
        if isinstance(token, dict) and set(token) == {"identity", "name"}:
            if not all(isinstance(v, str) and v for v in token.values()):
                raise ValueError("invalid Life List identification filter")
            return _keyword_exists(
                f"k.name = ? AND ({identity_sql()}) = ? {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}",
                [token["name"], token["identity"]],
            )
        if not isinstance(token, dict) or set(token) != {"name", "taxon_id"}:
            raise ValueError("invalid Life List identification filter")
        name = token["name"]
        taxon_id = token["taxon_id"]
        if not isinstance(name, str) or not name:
            raise ValueError("invalid Life List identification filter")
        if taxon_id is not None and (
            not isinstance(taxon_id, int) or isinstance(taxon_id, bool)
        ):
            raise ValueError("invalid Life List identification filter")

        predicate = (
            "(k.is_species = 1 OR k.type = 'taxonomy') "
            "AND k.name = ? "
        )
        predicate_params = [name]
        if taxon_id is None:
            predicate += "AND k.taxon_id IS NULL "
        else:
            predicate += (
                "AND k.taxon_id = ? "
                "AND NOT EXISTS (SELECT 1 FROM taxa t_unc "
                "WHERE t_unc.id = k.taxon_id "
                "AND t_unc.rank = 'species') "
            )
            predicate_params.append(taxon_id)
        predicate += LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE
        condition, predicate_params = _keyword_exists(
            predicate, predicate_params
        )
        # The Life List excludes rejected photos from both its count
        # and disclosure. Preserve that exact scope in Browse.
        return (
            f"(COALESCE(p.flag, 'none') != 'rejected' AND {condition})",
            predicate_params,
        )

    def _numeric_column_rule(self, field, op, value, rule):
        return _numeric_condition(
            _NUMERIC_RULE_COLUMNS[field], op, value, allow_null=True,
        )

    def _keyword_rule(self, field, op, value, rule):
        if op in WORD_SEARCH_OPS:
            if not isinstance(value, str) or not value.strip() or len(value) > 4096:
                raise ValueError("keyword search requires 1 to 4,096 characters")
            term = SearchTerm(value, op)
            return _keyword_exists(term.text_sql("k.name"), term.text_params)
        if op == "contains":
            # Escape LIKE metacharacters so ``%``/``_`` in the value
            # stay literal — otherwise ``keyword contains "%"`` would
            # match every keyworded photo, breaking parity with the
            # escaped filename/camera/species text rules and the
            # escaped folder/keyword typeahead paths.
            like = f"%{escape_like(str(value or ''))}%"
            return _keyword_exists("k.name LIKE ? ESCAPE '\\'", [like])
        if op == "not_contains":
            like = f"%{escape_like(str(value or ''))}%"
            return _keyword_not_exists("k.name LIKE ? ESCAPE '\\'", [like])
        if op in ("equals", "is"):
            return _keyword_exists("k.name = ?", [value])
        if op == "is not":
            return _keyword_not_exists("k.name = ?", [value])
        if op == "in":
            return _keyword_exists(f"k.name {_IN_NAMES}", [_names_json(value)])
        if op == "not_in":
            return _keyword_not_exists(f"k.name {_IN_NAMES}", [_names_json(value)])
        return None

    def _folder_rule(self, field, op, value, rule):
        # Match the folder itself plus separator-delimited descendants.
        # A bare prefix LIKE would also match siblings ("/photos/2023"
        # matching "/photos/2023-trip") and treat _/% in the value as
        # wildcards. Stored folder paths use the platform separator
        # (``str(Path(...))`` in scanner.scan — backslashes on Windows),
        # so normalize both sides to forward slashes the same way
        # ``folders.subtree_ids_by_path`` does; otherwise a Windows
        # library's ``C:\Photos\Birds`` row never matches a rule whose
        # LIKE pattern hard-codes ``C:/Photos/%``.
        base = path_for_subtree_match(str(value or ""))
        subtree_params = [base, escape_like(base) + "/%"]
        norm = "REPLACE(f.path, '\\', '/')"
        # Legacy folder collections were saved with op "is"/"is not"
        # before the rule vocabulary switched to "under"/"not_under".
        # Treat the old ops as aliases so those rows keep resolving
        # (a single unrecognized rule used to raise ValueError and 500
        # the whole /api/collections list). "is" always meant the
        # folder and its descendants, which is exactly "under".
        if op in ("under", "is", "equals"):
            return f"({norm} = ? OR {norm} LIKE ? ESCAPE '\\')", subtree_params
        if op in ("not_under", "is not"):
            return (
                f"(f.path IS NULL OR ({norm} != ? AND {norm} NOT LIKE ? ESCAPE '\\'))",
                subtree_params,
            )
        return None

    def _flag_rule(self, field, op, value, rule):
        """Raw flags keep saved views intact, including NULL as unflagged.
        The separate rejection status narrows the set before counting and paging.
        """
        col = REJECTION_STATUS_SQL if field == "rejection_status" else "COALESCE(p.flag, 'none')"
        if op in ("equals", "is"):
            return f"{col} = ?", [value]
        if op == "is not":
            return f"{col} != ?", [value]
        if op in ("in", "not_in"):
            values = list(value or [])
            if not values:
                # in [] matches nothing; not_in [] excludes nothing.
                # Emit constants (not None) so any/none group
                # semantics stay exact.
                return ("0" if op == "in" else "1"), []
            placeholders = ",".join("?" * len(values))
            negate = "NOT " if op == "not_in" else ""
            return f"{col} {negate}IN ({placeholders})", values
        return None

    def _color_label_rule(self, field, op, value, rule):
        if op in ("equals", "is"):
            return self._color_exists([value])
        if op == "is not":
            cond, params = self._color_exists([value])
            return f"NOT {cond}", params
        if op in ("in", "not_in"):
            values = list(value or [])
            if not values:
                return ("0" if op == "in" else "1"), []
            cond, params = self._color_exists(values)
            if op == "not_in":
                # "is not one of" = carries no label from the set;
                # unlabeled photos match, mirroring "is not".
                return f"NOT {cond}", params
            return cond, params
        return None

    def _has_species_rule(self, field, op, value, rule):
        """Falling back to ``k.is_species = 1`` would exclude photos
        whose species is a ``type='taxonomy', is_species=0`` row —
        exactly the shape upgraded libraries store — so the "Has
        species" chip would disagree with everywhere the species
        is actually shown. ``species_keyword_from`` holds that
        eligibility rule.
        """
        return _boolean_predicate(f"EXISTS (SELECT 1 {species_keyword_from()})", op, value)

    def _species_count_rule(self, field, op, value, rule):
        """Count distinct species the way the app presents them:
        ``get_species_keywords_for_photos`` keys each species by
        its ``taxon_id`` when linked and falls back to the exact
        stored name otherwise, so a photo carrying both the
        ``Verdin`` root and the ``Birds|Verdin`` hierarchy leaf
        shows one species and must count as one — counting
        keyword rows would make it multi-species. The literal
        prefixes keep a taxon id from colliding with a keyword
        named like a number, and concatenation drops any column
        collation so the name branch compares exactly, matching
        the resolver's dict-key semantics.
        """
        expr = (
            "(SELECT COUNT(DISTINCT CASE WHEN ksc.taxon_id IS NOT NULL "
            "THEN 'taxon:' || ksc.taxon_id ELSE 'name:' || ksc.name END) "
            + species_keyword_from("sc") + ")"
        )
        return _numeric_condition(expr, op, value)

    def _has_subject_rule(self, field, op, value, rule):
        subject_types = sorted(self._repo.get_subject_types())
        if not subject_types:
            # No subject types configured → no photo can have a
            # subject. Route through ``_boolean_predicate`` so a
            # malformed rule like
            # ``{"field":"has_subject","op":"contains","value":1}``
            # raises ValueError (→ 400) in this configuration too,
            # instead of silently dropping the rule via
            # ``return None, []``.
            return _boolean_predicate("0", op, value)
        placeholders = ",".join("?" * len(subject_types))
        type_clause = f"k.type IN ({placeholders})"
        if "taxonomy" in subject_types:
            type_clause = f"({type_clause} OR k.is_species = 1)"
        exists, params = _keyword_exists(type_clause, subject_types)
        return _boolean_predicate(exists, op, value, params)

    def _person_vehicle_region_rule(self, field, op, value, rule):
        """Photos with no subject because their retained regions are all people or vehicles.

        The value says whether a classifier examined such a region
        (``not_recognized``) or none did (``not_checked``); a photo with a
        subject, or with no person/vehicle region, has neither value.
        """
        floor = self._min_detector_conf()
        col = (
            f"CASE WHEN NOT {PERSON_VEHICLE_ONLY_SQL.format(photo='p.id')} THEN 'none' "
            f"WHEN {PERSON_VEHICLE_CHECKED_SQL.format(photo='p.id')} THEN 'not_recognized' "
            "ELSE 'not_checked' END"
        )
        col_params = [floor, floor, floor]
        if op in ("equals", "is"):
            return f"{col} = ?", [*col_params, value]
        if op == "is not":
            return f"{col} != ?", [*col_params, value]
        if op in ("in", "not_in"):
            values = list(value or [])
            if not values:
                return ("0" if op == "in" else "1"), []
            placeholders = ",".join("?" * len(values))
            negate = "NOT " if op == "not_in" else ""
            return f"{col} {negate}IN ({placeholders})", [*col_params, *values]
        return None

    def _wildlife_excluded_rule(self, field, op, value, rule):
        excluded = "p.wildlife_excluded = 1"
        if op in ("equals", "is"):
            return (excluded if _truthy(value) else f"NOT ({excluded})"), []
        if op == "is not":
            return (f"NOT ({excluded})" if _truthy(value) else excluded), []
        return None

    def _keyword_count_rule(self, field, op, value, rule):
        expr = "(SELECT COUNT(*) FROM photo_keywords pk2 WHERE pk2.photo_id = p.id)"
        return _numeric_condition(expr, op, value)

    def _timestamp_rule(self, field, op, value, rule):
        if op == "between" and isinstance(value, list) and len(value) == 2:
            return "p.timestamp >= ? AND p.timestamp <= ?", [
                value[0],
                rule_upper_bound(value[1]),
            ]
        if op == "recent_days":
            # ``strftime`` with an explicit ``T`` separator so the
            # cutoff format matches the scanner's ``dt.isoformat()``
            # storage. SQLite's plain ``datetime('now', ?)`` returns
            # ``YYYY-MM-DD HH:MM:SS`` (space separator); comparing a
            # T-separated timestamp against a space-separated cutoff
            # is a lexical mismatch where ``T`` (0x54) sorts after
            # ``' '`` (0x20), so any photo on the cutoff day would
            # spuriously satisfy ``>=`` even when its clock time is
            # earlier than the cutoff's clock time.
            return (
                "p.timestamp >= strftime('%Y-%m-%dT%H:%M:%S', 'now', ?)",
                [f"-{value} days"],
            )
        if op == "recent":
            n = value["n"]
            unit = value.get("unit", "days")
            modifier = {
                "days": f"-{n} days",
                "weeks": f"-{n * 7} days",
                "months": f"-{n} months",
                "years": f"-{n} years",
            }[unit]
            return (
                "p.timestamp >= strftime('%Y-%m-%dT%H:%M:%S', 'now', ?)",
                [modifier],
            )
        # Comparison ops for "on or after / before" style rules.
        # Timestamps are ISO strings, so lexical compare is correct;
        # date-only bounds are inclusive of the named day on the
        # upper side, matching the Browse date_to behavior.
        if op == ">=":
            return "p.timestamp >= ?", [value]
        if op == ">":
            # Only advance a bare ``YYYY-MM-DD`` to end-of-day —
            # ``> 2024-01-01`` means "strictly after that day".
            # Padding an already-precise timestamp
            # (``2024-01-01T12:00:00``) would spuriously exclude
            # sub-second photos in the same clock second
            # (``12:00:00.5``) that ARE strictly greater than the
            # requested instant.
            return "p.timestamp > ?", [rule_upper_bound(value)]
        if op == "<=":
            # Symmetric to ``>`` above: only pad bare dates. A
            # precise ``<= 2024-01-01T12:00:00`` request means the
            # exact instant, not the whole clock second — padding
            # would spuriously *include* ``12:00:00.5`` photos
            # that are after the requested instant.
            return "p.timestamp <= ?", [rule_upper_bound(value)]
        if op == "<":
            return "p.timestamp < ?", [value]
        return None

    def _extension_rule(self, field, op, value, rule):
        # A photo has a format when either of its files does: "is .jpg"
        # finds a RAW+JPEG pair through its companion, and "is not .jpg"
        # leaves the pair out.
        if op in ("equals", "is", "is not"):
            values = [value]
        elif op in ("in", "not_in"):
            values = list(value or [])
            if not values:
                return ("0" if op == "in" else "1"), []
        else:
            return None
        placeholders = ",".join("LOWER(?)" for _ in values)
        has = (
            f"(LOWER(p.extension) IN ({placeholders})"
            f" OR (p.companion_path IS NOT NULL"
            f" AND COALESCE({COMPANION_EXTENSION_SQL} IN ({placeholders}), 0)))"
        )
        negate = "NOT " if op in ("is not", "not_in") else ""
        return f"{negate}{has}", values + values

    def _taxonomy_rule(self, field, op, value, rule):
        col = f"pred.{field}"
        if op in ("equals", "is"):
            return self._prediction_exists(f"{col} = ?", [value])
        if op == "is not":
            exists, params = self._prediction_exists(f"{col} = ?", [value])
            return "NOT " + exists, params
        if op == "contains":
            # ``value or ''`` would turn a falsey scalar like ``0`` or
            # ``False`` into an empty string, producing ``LIKE '%%'``
            # and matching every non-NULL taxonomy value — the exact
            # ``value="%"`` unbounded match this escape is meant to
            # block. Preserve the scalar's string form instead.
            like = f"%{escape_like(str(value if value is not None else ''))}%"
            return self._prediction_exists(f"{col} LIKE ? ESCAPE '\\'", [like])
        return None

    def _prediction_confidence_rule(self, field, op, value, rule):
        cond, cond_params = _numeric_condition("pred.confidence", op, value)
        return self._prediction_exists(cond, cond_params)

    def _classifier_model_rule(self, field, op, value, rule):
        if op in ("equals", "is"):
            return self._prediction_exists("pred.classifier_model = ?", [value])
        if op == "is not":
            # Splits by caller, mirroring prediction_status above:
            #   row_scoped=True (get_predictions) → positive EXISTS
            #     ("photo has at least one prediction whose model is
            #     NOT X"). NOT EXISTS would drop the whole photo the
            #     moment any sibling used model X, hiding the
            #     other-model rows the visible filter should keep
            #     (see r3618514362). Row-level clean-up in
            #     ``filter_prediction_rows_by_rules`` removes the
            #     matching sibling rows.
            #   row_scoped=False (default; photo queries, saved
            #     collections) → broad NOT EXISTS so photos with no
            #     current predictions still satisfy ``is not X``
            #     (see r3619275290).
            if self._row_scoped:
                return self._prediction_exists(
                    "pred.classifier_model != ?", [value],
                )
            exists, params = self._prediction_exists(
                "pred.classifier_model = ?", [value],
            )
            return "NOT " + exists, params
        if op == "contains":
            # Escape LIKE metacharacters so a value like ``%`` or ``_``
            # stays literal — matches the other advertised text
            # contains predicates (filename, camera fields, keyword,
            # species) and blocks ``value="%"`` from matching every
            # classified photo.
            like = f"%{escape_like(str(value or ''))}%"
            return self._prediction_exists(
                "pred.classifier_model LIKE ? ESCAPE '\\'", [like]
            )
        return None

    def _top_predicted_species_rule(self, field, op, value, rule):
        if op not in ("is", "equals"):
            return None
        return (
            f"p.id IN (SELECT photo_id FROM ({TOP_SPECIES_RANKING_SQL}) "
            "WHERE rn = 1 AND species = ?)",
            [self._repo.workspace_id, self._min_detector_conf(), value],
        )

    def _prediction_status_rule(self, field, op, value, rule):
        """Negative predicates split by caller:
          row_scoped=True (get_predictions) → positive EXISTS
            ("photo has at least one prediction whose status is
            NOT X"). NOT EXISTS would drop the whole photo the
            moment any sibling matched X, hiding pending rows the
            visible filter should keep (see r3618393423). The
            row-level pass in ``filter_prediction_rows_by_rules``
            then removes the matching sibling rows.
          row_scoped=False (default; photo queries, saved
            collections) → broad NOT EXISTS ("photo has no
            prediction whose status is X"). This preserves the
            historical behavior where a photo with zero current
            predictions still satisfies ``is not Rejected`` and
            is included by /api/photos/query and collections
            built on the same rule (see r3619275290).
        """
        if op in ("equals", "is"):
            return self._prediction_exists(
                f"{prediction_review_status('prv')} = ?",
                [value],
                review_join=True,
            )
        if op == "is not":
            if self._row_scoped:
                return self._prediction_exists(
                    f"{prediction_review_status('prv')} != ?",
                    [value],
                    review_join=True,
                )
            exists, params = self._prediction_exists(
                f"{prediction_review_status('prv')} = ?",
                [value],
                review_join=True,
            )
            return "NOT " + exists, params
        if op in ("in", "not_in"):
            values = list(value or [])
            if not values:
                return ("0" if op == "in" else "1"), []
            placeholders = ",".join("?" * len(values))
            if op == "in":
                return self._prediction_exists(
                    f"{prediction_review_status('prv')} IN ({placeholders})",
                    values,
                    review_join=True,
                )
            # not_in: row_scoped keeps a positive EXISTS on the
            # inverse set; photo-scoped stays broad via NOT EXISTS.
            if self._row_scoped:
                return self._prediction_exists(
                    f"{prediction_review_status('prv')} NOT IN ({placeholders})",
                    values,
                    review_join=True,
                )
            exists, params = self._prediction_exists(
                f"{prediction_review_status('prv')} IN ({placeholders})",
                values,
                review_join=True,
            )
            return "NOT " + exists, params
        return None

    def _needs_review_rule(self, field, op, value, rule):
        """Splits by caller, mirroring prediction_status "is not":
          row_scoped=True (get_predictions) → for the False case,
            positive EXISTS on a non-pending row so a photo with
            mixed pending + accepted/rejected siblings still
            surfaces the non-pending row that satisfies "Needs
            review is No". NOT EXISTS(pending) would drop the
            whole photo the moment any sibling is pending, hiding
            rows the visible filter should keep (r3619118948).
            The row-level pass in
            ``filter_prediction_rows_by_rules`` then removes the
            pending sibling rows.
          row_scoped=False (default; photo queries, saved
            collections) → broad NOT EXISTS so photos with no
            pending prediction (including none at all) satisfy
            "Needs review is No".
        """
        if _truthy(value):
            return self._prediction_exists(
                f"{prediction_review_status('prv')} = 'pending'",
                [],
                review_join=True,
            )
        if self._row_scoped:
            return self._prediction_exists(
                f"{prediction_review_status('prv')} != 'pending'",
                [],
                review_join=True,
            )
        exists, params = self._prediction_exists(
            f"{prediction_review_status('prv')} = 'pending'",
            [],
            review_join=True,
        )
        return "NOT " + exists, params

    def _has_mask_rule(self, field, op, value, rule):
        has = "p.mask_path IS NOT NULL"
        return (has if _truthy(value) else f"NOT ({has})"), []

    def _has_jpeg_companion_rule(self, field, op, value, rule):
        # SQLite LIKE is case-insensitive for ASCII by default, so
        # LOWER() would be redundant here.
        has = (
            "p.companion_path IS NOT NULL AND "
            "(p.companion_path LIKE '%.jpg' OR "
            "p.companion_path LIKE '%.jpeg')"
        )
        return (f"({has})" if _truthy(value) else f"NOT ({has})"), []

    def _active_mask_variant_rule(self, field, op, value, rule):
        if op in ("equals", "is"):
            return "p.active_mask_variant = ?", [value]
        if op == "is not":
            return "(p.active_mask_variant IS NULL OR p.active_mask_variant != ?)", [value]
        if op == "contains":
            # ``value or ''`` would turn a falsey scalar like ``0`` or
            # ``False`` into an empty string, producing ``LIKE '%%'``
            # and matching every photo with a variant set — the exact
            # ``value="%"`` unbounded match this escape is meant to
            # block. Preserve the scalar's string form instead.
            like = f"%{escape_like(str(value if value is not None else ''))}%"
            return "p.active_mask_variant LIKE ? ESCAPE '\\'", [like]
        return None

    def _has_gps_rule(self, field, op, value, rule):
        has = "p.latitude IS NOT NULL AND p.longitude IS NOT NULL"
        return _boolean_predicate(has, op, value)

    def _has_reviewed_gps_rule(self, field, op, value, rule):
        return _boolean_predicate(REVIEWED_GPS_EXISTS, op, value)

    def _has_location_keyword_rule(self, field, op, value, rule):
        return _boolean_predicate(location_keyword_exists_sql(), op, value)

    def _has_coord_location_keyword_rule(self, field, op, value, rule):
        """A structured location supplies coordinates the map can
        place. Matches the ``assigned`` branch of
        ``_append_location_status_filter`` — the deep-link path
        depends on this being distinct from ``has_location_keyword``
        (which also matches free-text locations without lat/lng).
        """
        has = location_keyword_exists_sql(with_coordinates=True)
        return _boolean_predicate(has, op, value)

    def _location_keyword_missing_rule(self, field, op, value, rule):
        gps = "p.latitude IS NOT NULL AND p.longitude IS NOT NULL"
        cond = f"({gps}) AND (NOT {location_keyword_exists_sql()})"
        return (cond if _truthy(value) else f"NOT ({cond})"), []

    def _inat_submitted_rule(self, field, op, value, rule):
        has = "EXISTS (SELECT 1 FROM inat_submissions ins WHERE ins.photo_id = p.id)"
        return (has if _truthy(value) else f"NOT {has}"), []

    def _is_duplicate_rule(self, field, op, value, rule):
        """Catalog-wide by file_hash to match ``db.duplicates.find_groups()``
        and apply_duplicate_resolution — a photo whose only duplicate
        lives in another workspace is still a duplicate here (the
        Duplicates workflow will act on it), so Browse must not hide
        that membership behind a workspace_folders join.
        """
        has = (
            "p.file_hash IS NOT NULL AND EXISTS ("
            "SELECT 1 FROM photos p2 "
            "WHERE p2.id != p.id AND p2.file_hash = p.file_hash "
            "AND (p2.flag IS NULL OR p2.flag != 'rejected'))"
        )
        return _boolean_predicate(has, op, value)

    def _text_column_rule(self, field, op, value, rule):
        if field == "camera_make" and op == "missing":
            return "coalesce(p.camera_make, '') = ''", []
        return self._text_condition(
            f"p.{field}", op, value,
            case_sensitive=bool(rule.get("case")),
        )

    def _burst_id_rule(self, field, op, value, rule):
        if op in ("equals", "is"):
            return "p.burst_id = ?", [value]
        if op == "is not":
            return "(p.burst_id IS NULL OR p.burst_id != ?)", [value]
        return None

    def _in_burst_rule(self, field, op, value, rule):
        has = "p.burst_id IS NOT NULL"
        return _boolean_predicate(has, op, value)

    def _duplicate_group_rule(self, field, op, value, rule):
        """Duplicate groups have no id table; membership is identity
        on file_hash (see ``DuplicatesRepository.find_groups``).
        """
        if op in ("equals", "is"):
            return "p.file_hash = ?", [value]
        if op == "is not":
            return "(p.file_hash IS NULL OR p.file_hash != ?)", [value]
        return None

    def _export_id_rule(self, field, op, value, rule):
        if op != "is" or not isinstance(value, str):
            return None
        export_id = value.strip().lower().removeprefix("xmp.iid:")
        return "p.id IN (SELECT photo_id FROM photo_exports WHERE id = ?)", [export_id]

    def _has_exports_rule(self, field, op, value, rule):
        return _boolean_predicate("EXISTS (SELECT 1 FROM photo_exports WHERE photo_id = p.id)", op, value)

    def _has_edits_rule(self, field, op, value, rule):
        has = ("EXISTS (SELECT 1 FROM photo_edit_recipes per "
               "WHERE per.photo_id = p.id)")
        return _boolean_predicate(has, op, value)

    def _has_visual_index_rule(self, field, op, value, rule):
        """Optional rule key "model" narrows to one embedding model.
        The universal-filter API layer injects the active visual
        model onto UI-emitted rules missing this key so the
        filter agrees with visual search (which only loads
        embeddings for the active model). Saved smart
        collections without a ``model`` keep matching any row —
        a portable "some embedding exists" check.
        """
        model = rule.get("model")
        if model:
            has = ("EXISTS (SELECT 1 FROM photo_embeddings pe "
                   "WHERE pe.photo_id = p.id AND pe.model = ? AND pe.variant IN ('','visual'))")
            params = [model]
        else:
            has = ("EXISTS (SELECT 1 FROM photo_embeddings pe "
                   "WHERE pe.photo_id = p.id)")
            params = []
        return _boolean_predicate(has, op, value, params)

    def _taxon_rule(self, field, op, value, rule):
        return taxon_condition(op, value)

    def _species_rule(self, field, op, value, rule):
        """Confirmed species ride photo_keywords→keywords(→taxa);
        a photo with several species matches when ANY matches
        (multi-species model). Match by taxon identity for
        linked rows so any keyword whose canonical name matches
        the value pulls in every photo tagged with that same
        taxon — a photo tagged only with a hierarchy leaf
        (``Desert Verdin``) still matches the canonical species
        (``Verdin``) that ``get_species_keywords_for_photos`` —
        and therefore Browse, life list, and species_representative
        lookups — report for it. Falls back to raw ``k.name`` for
        taxonomy-less legacy rows so user-created/offline species
        tags continue to filter.
        """
        if op == "contains":
            # Escape user LIKE metacharacters so ``%``/``_`` in the
            # value stay literal — matches the other text/folder
            # rules and blocks a ``value="%"`` request from matching
            # every species-tagged photo. One param each for the
            # legacy no-taxon branch, the attached-root branch, the
            # same-taxon root lookup, and the rootless-leaf fallback.
            like = f"%{escape_like(str(value or ''))}%"
            return (
                _species_exists("{name_col} LIKE ? ESCAPE '\\'"),
                [like, like, like, like],
            )
        if op == "not_contains":
            like = f"%{escape_like(str(value or ''))}%"
            return (
                "NOT " + _species_exists("{name_col} LIKE ? ESCAPE '\\'"),
                [like, like, like, like],
            )
        if op in ("equals", "is"):
            return _species_exists("{name_col} = ?"), [value, value, value, value]
        if op == "is not":
            return "NOT " + _species_exists("{name_col} = ?"), [value, value, value, value]
        if op in ("in", "not_in"):
            negate = "NOT " if op == "not_in" else ""
            return negate + _species_exists("{name_col} " + _IN_NAMES), [_names_json(value)] * 4
        return None


# Every leaf field the rules engine compiles, mapped to its builder.
_LEAF_RULE_BUILDERS = {
    "metadata": _RuleQueryBuilder._metadata_rule,
    "species_branch": _RuleQueryBuilder._navigation_rule,
    "place_branch": _RuleQueryBuilder._navigation_rule,
    "capture_period": _RuleQueryBuilder._navigation_rule,
    "direct_folder": _RuleQueryBuilder._navigation_rule,
    "keyword_identity": _RuleQueryBuilder._keyword_identity_rule,
    "all": _RuleQueryBuilder._all_rule,
    "imported_set": _RuleQueryBuilder._imported_set_rule,
    "library_media": _RuleQueryBuilder._library_media_rule,
    "available_photos": _RuleQueryBuilder._available_rule,
    "photo_ids": _RuleQueryBuilder._photo_ids_rule,
    "life_list_uncounted": _RuleQueryBuilder._life_list_uncounted_rule,
    **dict.fromkeys(_NUMERIC_RULE_COLUMNS, _RuleQueryBuilder._numeric_column_rule),
    "keyword": _RuleQueryBuilder._keyword_rule,
    "folder": _RuleQueryBuilder._folder_rule,
    "flag": _RuleQueryBuilder._flag_rule,
    "rejection_status": _RuleQueryBuilder._flag_rule,
    "color_label": _RuleQueryBuilder._color_label_rule,
    "has_species": _RuleQueryBuilder._has_species_rule,
    "species_count": _RuleQueryBuilder._species_count_rule,
    "has_subject": _RuleQueryBuilder._has_subject_rule,
    "person_vehicle_region": _RuleQueryBuilder._person_vehicle_region_rule,
    "wildlife_excluded": _RuleQueryBuilder._wildlife_excluded_rule,
    "keyword_count": _RuleQueryBuilder._keyword_count_rule,
    "timestamp": _RuleQueryBuilder._timestamp_rule,
    "extension": _RuleQueryBuilder._extension_rule,
    **dict.fromkeys(_TAXONOMY_RULE_FIELDS, _RuleQueryBuilder._taxonomy_rule),
    "prediction_confidence": _RuleQueryBuilder._prediction_confidence_rule,
    "classifier_model": _RuleQueryBuilder._classifier_model_rule,
    "prediction_status": _RuleQueryBuilder._prediction_status_rule,
    "top_predicted_species": _RuleQueryBuilder._top_predicted_species_rule,
    "needs_review": _RuleQueryBuilder._needs_review_rule,
    "has_mask": _RuleQueryBuilder._has_mask_rule,
    "has_jpeg_companion": _RuleQueryBuilder._has_jpeg_companion_rule,
    "active_mask_variant": _RuleQueryBuilder._active_mask_variant_rule,
    "has_gps": _RuleQueryBuilder._has_gps_rule,
    "has_reviewed_gps": _RuleQueryBuilder._has_reviewed_gps_rule,
    "has_location_keyword": _RuleQueryBuilder._has_location_keyword_rule,
    "has_coord_location_keyword": _RuleQueryBuilder._has_coord_location_keyword_rule,
    "location_keyword_missing": _RuleQueryBuilder._location_keyword_missing_rule,
    "inat_submitted": _RuleQueryBuilder._inat_submitted_rule,
    "is_duplicate": _RuleQueryBuilder._is_duplicate_rule,
    **dict.fromkeys(_TEXT_RULE_FIELDS, _RuleQueryBuilder._text_column_rule),
    "burst_id": _RuleQueryBuilder._burst_id_rule,
    "in_burst": _RuleQueryBuilder._in_burst_rule,
    "duplicate_group": _RuleQueryBuilder._duplicate_group_rule,
    "export_id": _RuleQueryBuilder._export_id_rule,
    "has_exports": _RuleQueryBuilder._has_exports_rule,
    "has_edits": _RuleQueryBuilder._has_edits_rule,
    "has_visual_index": _RuleQueryBuilder._has_visual_index_rule,
    "species": _RuleQueryBuilder._species_rule,
    "taxon": _RuleQueryBuilder._taxon_rule,
}

# Saved views reuse collection expressions. Keep internal SnapshotMembers
# outside the JSON rule registry so clients cannot forge snapshot membership.
COLLECTION_RULE_FIELDS = frozenset(_LEAF_RULE_BUILDERS)
