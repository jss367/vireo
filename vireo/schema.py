"""One-time database schema initialization and ordered migrations.

``canonical_schema.py`` (run by ``Database._create_tables``) builds the
schema; ``MIGRATIONS`` holds the numbered changes made after
``BASELINE_VERSION``. This module is the startup boundary: web requests open
an initialized database and never perform schema work.
"""

from __future__ import annotations

import contextlib
import logging
import os
import sqlite3
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from functools import partial

import catalog_backups
from canonical_schema import (
    CURRENT_FLAG_ATTRIBUTION_OBJECTS,
    FORMERLY_LAZY_OBJECTS,
    JOB_HISTORY_LATER_COLUMNS,
    JOB_HISTORY_LINEAGE_COLUMNS,
    JOB_HISTORY_PARENT_INDEX,
    JOB_HISTORY_WORKSPACE_OBJECTS,
    SET_ASIDE_MASK_COLUMNS,
    SET_ASIDE_TABLES,
    create_analysis_moves,
    create_archive_plans,
    create_assignment_reviews,
    create_audit_reports,
    create_capture_time_history,
    create_cull_coverage_index,
    create_current_flag_attribution,
    create_detection_evidence_reviews,
    create_edit_suggestions,
    create_formerly_lazy_objects,
    create_highlight_ranking_triggers,
    create_highlight_rankings,
    create_identified_regions,
    create_identity_alternatives,
    create_import_review_checks,
    create_import_review_journal,
    create_import_reviews,
    create_library_review_sources,
    create_library_sources,
    create_library_transition,
    create_library_views,
    create_location_checklists,
    create_location_picks,
    create_origin_tables,
    create_photo_audit_coverage,
    create_photo_exports,
    create_photo_metadata_index,
    create_photo_versions,
    create_publications,
    create_reviewed_gps,
    create_same_shot_reviews,
    create_set_aside_analysis,
    create_species_choices,
    create_subject_candidates,
    create_subject_focus,
    create_subject_mask_reviews,
    create_subject_observations,
    create_subject_ranking_analysis,
    create_versioned_audits,
    create_video_sightings,
    create_videos,
    job_history_columns,
)
from db import Database, IncompatibleDatabaseError
from repositories.catalog_upgrade import ARCHIVED, local_copy_blocker, merge_library_records, remember_previous_sites
from repositories.species_choices import SpeciesChoiceRepository
from species_preference import Comparison, Preferences, split_contradictions

log = logging.getLogger(__name__)

_SCHEMA_LOCK = threading.Lock()


@dataclass(frozen=True)
class Migration:
    """One numbered schema change.

    ``deletes`` names every table the migration may ``DELETE`` from or
    ``DROP``, each with the reason its rows are not needed afterwards. The
    runner refuses any other delete (``_DeleteGuard``).
    """

    version: int
    name: str
    apply: Callable[[sqlite3.Connection], None]
    validate: Callable[[sqlite3.Connection], None] | None = None
    deletes: Mapping[str, str] = field(default_factory=dict, hash=False)


# What a detector, a classifier, SAM or a measurement produced. Only a Process
# run recomputes these, so a migration never deletes from them: it sets the
# rows aside (``set_aside_rows``, ``set_aside_masks``), which keeps them in the
# catalog and leaves Process to prove or replace them.
# ``test_migration_data_safety.py`` fails on a ``Migration.deletes`` entry that
# names one of these, or a table whose deleted rows cascade into one.
DERIVED_DATA_TABLES = frozenset({
    "detections", "detector_runs", "predictions", "classifier_runs",
    "classifier_match_scores", "photo_embeddings", "photo_masks",
    "detection_subjects", "subject_raw_analysis", "subject_ranking_analysis",
    "subject_candidates", "subject_focus",
})


class DestructiveMigrationError(RuntimeError):
    """A migration tried to delete rows it had not declared."""


class _DeleteGuard:
    """SQLite authorizer for a migration run.

    SQLite asks it when a statement is prepared, so a ``DELETE`` or ``DROP
    TABLE`` is refused whether or not any row would match, and a table name
    built at run time is seen as SQLite resolved it. Deletes a trigger makes,
    deletes in the temp schema and SQLite's own bookkeeping tables pass.
    Rows removed through a foreign key cascade or ``INSERT OR REPLACE`` are
    never reported here; the cascade half is held by the test that reads
    ``Migration.deletes``.
    """

    def __init__(self) -> None:
        self.migration: Migration | None = None
        # The table ``set_aside_rows`` is emptying into its set-aside table.
        self.moving: str | None = None
        self.refused: str | None = None

    def __call__(
        self, action: int, table: str | None, _detail: str | None,
        database: str | None, source: str | None,
    ) -> int:
        if action not in (sqlite3.SQLITE_DELETE, sqlite3.SQLITE_DROP_TABLE):
            return sqlite3.SQLITE_OK
        if source is not None or database == "temp" or table is None or table.startswith("sqlite_"):
            return sqlite3.SQLITE_OK
        declared = self.migration.deletes if self.migration is not None else {}
        if table == self.moving or table in declared:
            return sqlite3.SQLITE_OK
        self.refused = table
        return sqlite3.SQLITE_DENY

    def error(self, migration: Migration) -> DestructiveMigrationError:
        advice = (
            "Set the rows aside with set_aside_rows or set_aside_masks instead."
            if self.refused in DERIVED_DATA_TABLES else
            "Name the table and the reason in the migration's deletes."
        )
        return DestructiveMigrationError(
            f"Migration {migration.version} ({migration.name}) tried to delete from "
            f"{self.refused}, which it does not declare. {advice}"
        )


# The guard of each connection ``_apply_pending`` is migrating, by ``id``.
_GUARDS: dict[int, _DeleteGuard] = {}


@contextlib.contextmanager
def _moving(conn: sqlite3.Connection, table: str) -> Iterator[None]:
    guard = _GUARDS.get(id(conn))
    if guard is None:
        yield
        return
    guard.moving = table
    try:
        yield
    finally:
        guard.moving = None


def _ensure_set_aside_schema(conn: sqlite3.Connection) -> None:
    """The columns and tables a set-aside writes to; a no-op once they exist."""
    present = {row[1] for row in conn.execute("PRAGMA table_info(photo_masks)")}
    for column, definition in SET_ASIDE_MASK_COLUMNS:
        if column not in present:
            conn.execute(f"ALTER TABLE photo_masks ADD COLUMN {column} {definition}")
    create_set_aside_analysis(conn)


def _validate_set_aside_schema(conn: sqlite3.Connection) -> None:
    present = {row[1] for row in conn.execute("PRAGMA table_info(photo_masks)")}
    missing = [column for column, _ in SET_ASIDE_MASK_COLUMNS if column not in present]
    if missing:
        raise RuntimeError(f"photo_masks is missing {', '.join(missing)}")
    for source, target in SET_ASIDE_TABLES.items():
        kept = {row[1] for row in conn.execute(f"PRAGMA table_info({target})")}
        lost = [row[1] for row in conn.execute(f"PRAGMA table_info({source})") if row[1] not in kept]
        if lost:
            raise RuntimeError(f"{target} cannot hold {source}.{', '.join(lost)}")


def set_aside_rows(
    conn: sqlite3.Connection, table: str, where: str, params: Sequence[object] = (),
    *, version: int, reason: str,
) -> int:
    """Move the ``table`` rows matching ``where`` into its set-aside table.

    For the per-detection analysis caches (``SET_ASIDE_TABLES``). The live
    table loses the rows, so every reader sees them as not measured and
    Process measures them again; the catalog keeps them, with the migration
    and the reason, until their detection is deleted. Returns how many moved.
    """
    _ensure_set_aside_schema(conn)
    target = SET_ASIDE_TABLES[table]
    columns = ", ".join(row[1] for row in conn.execute(f"PRAGMA table_info({table})"))
    conn.execute(
        f"INSERT OR REPLACE INTO {target} ({columns}, set_aside_by, set_aside_reason) "
        f"SELECT {columns}, ?, ? FROM {table} WHERE {where}",
        (version, reason, *params),
    )
    with _moving(conn, table):
        return conn.execute(f"DELETE FROM {table} WHERE {where}", tuple(params)).rowcount


def set_aside_masks(
    conn: sqlite3.Connection, where: str, params: Sequence[object] = (),
    *, version: int, reason: str,
) -> list[int]:
    """Stop trusting the subject masks matching ``where``, keeping every row.

    ``where`` is written over ``photo_masks AS m``. Each matching row is
    marked with the migration and the reason. Where the mask is the photo's
    active one, the row also records that and keeps the subject embedding
    made from it, and the photo's projected mask, measurements and embedding
    are cleared, so every reader sees the photo as not analyzed. The mask
    stage puts such a mask back in use, without running SAM, when its own
    cache check proves it. Returns the photos whose projection was cleared.
    """
    from repositories.subjects import SubjectsRepository

    _ensure_set_aside_schema(conn)
    active = [row[0] for row in conn.execute(
        "SELECT DISTINCT m.photo_id FROM photo_masks m JOIN photos p ON p.id=m.photo_id "
        f"AND p.mask_path=m.path WHERE m.set_aside_by IS NULL AND ({where})", tuple(params),
    )]
    conn.execute(
        "UPDATE photo_masks AS m SET set_aside_by=?, set_aside_reason=?, set_aside_active=1, "
        "set_aside_embedding=p.dino_subject_embedding, "
        "set_aside_embedding_variant=p.dino_embedding_variant "
        "FROM photos p WHERE p.id=m.photo_id AND p.mask_path=m.path "
        f"AND m.set_aside_by IS NULL AND ({where})",
        (version, reason, *params),
    )
    conn.execute(
        "UPDATE photo_masks AS m SET set_aside_by=?, set_aside_reason=? "
        f"WHERE m.set_aside_by IS NULL AND ({where})",
        (version, reason, *params),
    )
    subjects = SubjectsRepository(conn)
    for photo_id in active:
        subjects.clear_primary_features(photo_id)
    return active


# The version every catalog is stamped to before registry migrations run.
# Migrations 5-12 were retired once every catalog had applied them, and
# ``create_tables`` now creates their end state directly. Later changes are
# ``Migration``s numbered from ``BASELINE_VERSION + 1``; ``create_tables``
# builds their end state too and stamps a fresh database with the newest one
# (``canonical_schema.SCHEMA_VERSION``), so each migration must be a no-op on
# a catalog that already has its change.
BASELINE_VERSION = 12

# The oldest stamped catalog ``create_tables`` alone can bring to the
# baseline: migration 12 only created objects ``create_tables`` already
# creates, so a version-11 catalog needs nothing else. Anything older relied
# on a retired migration (column adds, the MegaDetector alias merge, the
# grouping-history split) and is refused rather than stamped as upgraded.
OLDEST_UPGRADABLE_VERSION = 11

def _add_companion_file_mtime(conn):
    """Record each paired JPEG's mtime beside its import identity.

    A rescan compares a companion JPEG's size and mtime with this row to
    see that the RAW's companion is unchanged, the way an incremental scan
    checks a photo's own row. Existing rows start NULL: the next scan
    hashes those companions once and fills it in.
    """
    columns = {row[1] for row in conn.execute("PRAGMA table_info(companion_identities)")}
    if "file_mtime" not in columns:
        conn.execute("ALTER TABLE companion_identities ADD COLUMN file_mtime REAL")


def _validate_companion_file_mtime(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(companion_identities)")}
    if "file_mtime" not in columns:
        raise RuntimeError("companion_identities.file_mtime is missing")


def _add_companion_sync_state(conn):
    """Distinguish recovered hashes from identities synchronized by pairing."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(companion_identities)")}
    if "needs_sync" not in columns:
        conn.execute(
            "ALTER TABLE companion_identities"
            " ADD COLUMN needs_sync INTEGER NOT NULL DEFAULT 0"
        )


def _validate_companion_sync_state(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(companion_identities)")}
    if "needs_sync" not in columns:
        raise RuntimeError("companion_identities.needs_sync is missing")


def _add_paired_preview_cache(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS paired_preview_cache (
        filename TEXT PRIMARY KEY,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        bytes INTEGER NOT NULL,
        last_access_at REAL NOT NULL
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_paired_preview_photo "
                 "ON paired_preview_cache(photo_id)")


def _add_prediction_history_instances(conn):
    """Identify each prediction instance without changing classifier inserts."""
    conn.execute("""CREATE TABLE IF NOT EXISTS prediction_history_instances (
        prediction_id INTEGER PRIMARY KEY REFERENCES predictions(id) ON DELETE CASCADE,
        instance_id TEXT NOT NULL UNIQUE DEFAULT (lower(hex(randomblob(16))))
    )""")


def _add_grouping_payload_bytes(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(edit_history_payloads)")}
    if "bytes" not in columns:
        conn.execute("ALTER TABLE edit_history_payloads ADD COLUMN bytes INTEGER NOT NULL DEFAULT 0")
        # Read historical blobs once during upgrade. Subsequent usage and
        # budget checks read only compact integer metadata.
        conn.execute("UPDATE edit_history_payloads SET bytes=LENGTH(CAST(payload AS BLOB))")


def _add_formerly_lazy_tables(conn):
    """Create the tables older catalogs created on first write.

    ``job_history`` (the job runner), ``preview_cache_invalidations`` (the
    preview cache), ``species_identity_repairs`` and the common-name lookup
    index (the identity repair) were each created by the code that first
    wrote them, with ``job_history`` gaining columns one ``ALTER`` at a time. They are part of the canonical
    schema now; a catalog that already has them keeps its rows, and a
    ``job_history`` that predates one of its columns gains it here, before
    the index and trigger on ``workspace_id`` are created.
    """
    create_formerly_lazy_objects(conn)
    present = job_history_columns(conn)
    for column, definition in JOB_HISTORY_LATER_COLUMNS:
        if column not in present:
            conn.execute(f"ALTER TABLE job_history ADD COLUMN {column} {definition}")
    create_formerly_lazy_objects(conn)


def _validate_formerly_lazy_tables(conn):
    tables = {
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table', 'index', 'trigger')"
        )
    }
    for statement in FORMERLY_LAZY_OBJECTS + JOB_HISTORY_WORKSPACE_OBJECTS:
        name = statement.split("IF NOT EXISTS", 1)[1].split()[0].split("(")[0]
        if name not in tables:
            raise RuntimeError(f"{name} is missing")
    columns = job_history_columns(conn)
    missing = [column for column, _ in JOB_HISTORY_LATER_COLUMNS if column not in columns]
    if missing:
        raise RuntimeError(f"job_history is missing {', '.join(missing)}")


EDIT_HISTORY_PROVENANCE_COLUMNS = ("source", "reason")


def _edit_history_columns(conn):
    return {row[1] for row in conn.execute("PRAGMA table_info(edit_history)")}


def _add_edit_history_provenance(conn):
    """Give ``edit_history`` the ``source`` and ``reason`` an edit may carry.

    A flag written by a headless reviewer (an agent adjudicating a burst)
    records who decided and why, so the Undo panel and the photo detail can
    show it. Existing rows stay NULL: the user's own clicks have no source.
    """
    present = _edit_history_columns(conn)
    for column in EDIT_HISTORY_PROVENANCE_COLUMNS:
        if column not in present:
            conn.execute(f"ALTER TABLE edit_history ADD COLUMN {column} TEXT")


def _validate_edit_history_provenance(conn):
    missing = [c for c in EDIT_HISTORY_PROVENANCE_COLUMNS if c not in _edit_history_columns(conn)]
    if missing:
        raise RuntimeError(f"edit_history is missing {', '.join(missing)}")



def _validate_current_flag_attribution(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(current_flag_attribution)")}
    expected = {"photo_id", "workspace_id", "flag", "source", "reason", "description", "created_at"}
    if not expected <= columns:
        raise RuntimeError("current_flag_attribution is missing required columns")
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='invalidate_current_flag_attribution'"
    ).fetchone() is None:
        raise RuntimeError("current flag attribution invalidation trigger is missing")


def _add_xmp_import_pending(conn):
    """Keep failed sidecar imports pending across scans and catalog reopen."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(photos)")}
    if "xmp_import_pending" not in columns:
        conn.execute("ALTER TABLE photos ADD COLUMN xmp_import_pending INTEGER NOT NULL DEFAULT 0")


def _add_collection_import_provenance(conn):
    """Historical totals cannot be inferred from mutable collection rules."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(collections)")}
    for name, definition in (("original_import_count", "INTEGER"),
                             ("import_recorded_at", "TEXT")):
        if name not in columns:
            conn.execute(f"ALTER TABLE collections ADD COLUMN {name} {definition}")


def _add_species_provenance(conn):
    """Leave historical labels unspecified; evidence is never backfilled."""
    for table in ('photo_keywords', 'edit_history_items'):
        columns = {row[1] for row in conn.execute(f'PRAGMA table_info({table})')}
        if 'species_provenance' not in columns:
            conn.execute(f'ALTER TABLE {table} ADD COLUMN species_provenance TEXT')


def _retain_global_flag_attribution(conn):
    """Workspace deletion removes origin context, not the global flag decision."""
    columns = {row[1]: row for row in conn.execute("PRAGMA table_info(current_flag_attribution)")}
    if not columns["workspace_id"][3]:
        return
    conn.execute("DROP TRIGGER IF EXISTS invalidate_current_flag_attribution")
    conn.execute("ALTER TABLE current_flag_attribution RENAME TO old_current_flag_attribution")
    conn.execute(CURRENT_FLAG_ATTRIBUTION_OBJECTS[0])
    conn.execute(
        "INSERT INTO current_flag_attribution"
        " (photo_id, workspace_id, flag, source, reason, description, created_at)"
        " SELECT photo_id, workspace_id, flag, source, reason, description, created_at"
        " FROM old_current_flag_attribution"
    )
    conn.execute("DROP TABLE old_current_flag_attribution")
    conn.execute(CURRENT_FLAG_ATTRIBUTION_OBJECTS[1])


CLASSIFIER_BACKGROUND_COLUMNS = (
    ("background_score", "REAL"),
    ("background_prompt", "TEXT"),
)


def _classifier_match_score_columns(conn):
    return {row[1] for row in conn.execute("PRAGMA table_info(classifier_match_scores)")}


def _add_classifier_background_match(conn):
    """Record each classifier run's best background-prompt match.

    Rows written before this stay NULL: the prompts were not scored, so the
    verdict for those runs is "not measured", not "not background". A
    re-classification fills them in.

    A dev catalog stamped ``user_version=33`` by this branch before the
    restack has the background columns but lacks the keeper columns that
    migration 33 (`flag_attribution_keeper`) adds on main, and would skip
    that migration here because ``_apply_pending`` runs only migrations
    newer than ``user_version``. Idempotently repair both column sets so
    either alternate v33 layout converges on the canonical v34 schema.
    """
    present = _classifier_match_score_columns(conn)
    for column, definition in CLASSIFIER_BACKGROUND_COLUMNS:
        if column not in present:
            conn.execute(f"ALTER TABLE classifier_match_scores ADD COLUMN {column} {definition}")
    _add_flag_attribution_keeper(conn)


def _validate_classifier_background_match(conn):
    columns = _classifier_match_score_columns(conn)
    missing = [column for column, _ in CLASSIFIER_BACKGROUND_COLUMNS if column not in columns]
    if missing:
        raise RuntimeError(f"classifier_match_scores is missing {', '.join(missing)}")
    _validate_flag_attribution_keeper(conn)


SUBJECT_DETAIL_COLUMNS = (("subject_detail", "REAL"), ("subject_detail_px", "REAL"))


def _add_subject_detail(conn):
    """Add the fixed-scale subject detail measurement to masks and photos.

    Rows stay NULL until the mask stage measures them; a NULL means "not
    measured", never "no detail". The stage treats a cached mask without a
    measurement as pending work, so the next Process run fills them in.
    """
    for table in ("photo_masks", "photos"):
        present = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        for column, definition in SUBJECT_DETAIL_COLUMNS:
            if column not in present:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _validate_subject_detail(conn):
    for table in ("photo_masks", "photos"):
        present = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        missing = [column for column, _ in SUBJECT_DETAIL_COLUMNS if column not in present]
        if missing:
            raise RuntimeError(f"{table} is missing {', '.join(missing)}")


def _unmeasure_unverified_reviewer_detail(conn):
    """Stop trusting box measurements whose frame was not verified.

    Every ``detection_subjects`` row is set aside, so the catalog still holds
    it; human decisions and mask files are untouched.
    """
    affected = "SELECT d.photo_id FROM detection_subjects s JOIN detections d ON d.id=s.detection_id"
    conn.execute("UPDATE photos SET quality_score=NULL, subject_sharpness=NULL "
                 f"WHERE id IN ({affected})")
    conn.execute("UPDATE photos SET subject_size=NULL, subject_clip_high=NULL, "
                 "subject_clip_low=NULL, subject_y_median=NULL "
                 f"WHERE mask_path IS NULL AND id IN ({affected})")
    set_aside_rows(
        conn, "detection_subjects", "1", version=49,
        reason="Measured in a frame that was not verified",
    )
    conn.execute("UPDATE photo_masks SET subject_detail=NULL, subject_detail_px=NULL "
                 "WHERE detector_model='reviewer-selected' AND "
                 "(subject_detail_px IS NOT NULL OR subject_detail != 0)")
    conn.execute("UPDATE photos SET subject_detail=NULL, subject_detail_px=NULL "
                 "WHERE EXISTS (SELECT 1 FROM detections d WHERE d.photo_id=photos.id "
                 "AND d.detector_model='reviewer-selected')")


def _set_aside_detector_analysis(conn, detector_model, *, version, reason):
    """Stop trusting what was measured from one detector's boxes, keeping all of it.

    The analysis rows of those detections move to their set-aside tables.
    Masks prompted by them, and the masks of photos whose primary subject is
    one of them, are set aside in place, and those photos read as not
    analyzed until Process proves or replaces the mask.
    """
    from repositories.subjects import SubjectsRepository

    boxes = "SELECT id FROM detections WHERE detector_model=?"
    for table in SET_ASIDE_TABLES:
        set_aside_rows(
            conn, table, f"detection_id IN ({boxes})", (detector_model,),
            version=version, reason=reason,
        )
    primary = f"SELECT photo_id FROM photo_subject_state WHERE detection_id IN ({boxes})"
    photo_ids = [row[0] for row in conn.execute(primary, (detector_model,))]
    set_aside_masks(
        conn, f"m.detector_model=? OR m.photo_id IN ({primary})", (detector_model, detector_model),
        version=version, reason=reason,
    )
    subjects = SubjectsRepository(conn)
    for photo_id in photo_ids:
        subjects.clear_primary_features(photo_id)


def _retire_reviewer_frame_caches(conn):
    """A replayed history entry could keep a mask made in another reviewer frame."""
    _set_aside_detector_analysis(
        conn, "reviewer-selected", version=51,
        reason="The frame the reviewer drew this box on was not recorded",
    )


def _retire_unbound_detector_caches(conn):
    """Keep detector decisions, and set aside what was measured without frame proof."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(detections)")}
    if "frame_id" not in columns:
        conn.execute("ALTER TABLE detections ADD COLUMN frame_id TEXT")
    _set_aside_detector_analysis(
        conn, "megadetector-v6", version=54,
        reason="The frame the detector found this box in was not recorded",
    )


def _repair_alternate_branch_schemas(conn):
    """Repair main migrations skipped by branch catalogs stamped 39–47."""
    _add_classifier_input_source(conn)
    _add_job_history_errors(conn)
    create_subject_focus(conn)


def _clear_subject_detail_from_other_read_paths(conn):
    """Unmeasure detail whose source rendering was not recorded.

    Subject size cannot identify the rendering: even middle-band subjects
    could have used reduced or cropped embedded JPEGs that the current
    camera-rendered path demosaics. Preview dimensions were not persisted,
    so no nonempty historical measurement can be certified. Preserve mask
    files and other features; NULL makes Process remeasure cached masks
    without rerunning SAM. Empty masks (zero detail, no subject size) and
    measurements already pending remain unchanged.
    """
    for table in ("photo_masks", "photos"):
        conn.execute(
            f"UPDATE {table} SET subject_detail=NULL, subject_detail_px=NULL "
            "WHERE subject_detail_px IS NOT NULL OR subject_detail != 0"
        )


# Job types only Vireo itself started before ``origin`` was recorded: the
# hourly storage maintenance and the two recurring discovery checks.
_HISTORICAL_SYSTEM_JOB_TYPES = (
    "retained-cache-maintenance", "new_images_walk", "missing_originals_scan",
)


def _add_job_history_lineage(conn):
    """Record who caused each job and which job it followed.

    Rows written before this read as started by the user, except the job
    types that were always automatic (a missing-originals check the user
    clicked is indistinguishable from the 30-minute one, and the automatic
    runs vastly outnumber them). ``config.chained_from``, the old way a
    follow-up named its parent, becomes ``parent_job_id``.
    """
    present = job_history_columns(conn)
    for column, definition in JOB_HISTORY_LINEAGE_COLUMNS:
        if column not in present:
            conn.execute(f"ALTER TABLE job_history ADD COLUMN {column} {definition}")
    conn.execute(JOB_HISTORY_PARENT_INDEX)
    conn.execute(
        "UPDATE job_history SET parent_job_id = json_extract(config, '$.chained_from') "
        "WHERE parent_job_id IS NULL AND json_valid(config) "
        "AND json_type(config, '$.chained_from') = 'text'"
    )
    placeholders = ",".join("?" for _ in _HISTORICAL_SYSTEM_JOB_TYPES)
    conn.execute(
        f"UPDATE job_history SET origin = 'system' WHERE type IN ({placeholders})",
        _HISTORICAL_SYSTEM_JOB_TYPES,
    )


def _validate_job_history_lineage(conn):
    columns = job_history_columns(conn)
    missing = [column for column, _ in JOB_HISTORY_LINEAGE_COLUMNS if column not in columns]
    if missing:
        raise RuntimeError(f"job_history is missing {', '.join(missing)}")


def _add_detection_subject_verdict(conn):
    """Let a reviewer reject a detector box as background, catalog-wide."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(detections)")}
    if "subject_verdict" not in columns:
        conn.execute(
            "ALTER TABLE detections ADD COLUMN subject_verdict TEXT "
            "CHECK (subject_verdict IN ('not_animal'))"
        )


def _validate_detection_subject_verdict(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(detections)")}
    if "subject_verdict" not in columns:
        raise RuntimeError("detections is missing subject_verdict")


def _add_flag_attribution_keeper(conn):
    """Record the photo a cull reject was rejected in favor of, and the comparison."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(current_flag_attribution)")}
    for name, definition in (
        ("keeper_photo_id", "INTEGER"), ("comparison", "TEXT"), ("keeper_deleted_at", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE current_flag_attribution ADD COLUMN {name} {definition}")


def _validate_flag_attribution_keeper(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(current_flag_attribution)")}
    if not {"keeper_photo_id", "comparison", "keeper_deleted_at"} <= columns:
        raise RuntimeError("current_flag_attribution is missing its keeper columns")


def _merge_species_highlights(conn):
    """Fold the per-workspace ranked highlights into the catalog-wide list.

    ``species_representatives`` becomes the one list of a species' highlights
    and ``species_choices`` its order. Each ranked list turns into
    comparisons (every photo over the ones ranked after it), and a photo that
    was already a representative is recorded over the highlights that were
    not, because it led the page ahead of them. Where those two disagree the
    representative wins among the synthesized comparisons written last.
    Existing curated comparisons retain precedence over every synthesized
    edge, including when several legacy edges form a conflicting chain.
    """
    create_species_choices(conn)
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'species_highlights'"
    ).fetchone() is None:
        return
    curated_through = conn.execute("SELECT COALESCE(MAX(id), 0) FROM species_choices").fetchone()[0]
    ranked: dict[tuple[int, str], list[int]] = {}
    for row in conn.execute(
        """SELECT workspace_id, species, photo_id FROM species_highlights
           ORDER BY workspace_id, species, rank, created_at, photo_id"""
    ).fetchall():
        ranked.setdefault((row[0], row[1]), []).append(row[2])
    representatives: dict[str, list[int]] = {}
    for row in conn.execute(
        "SELECT species, photo_id FROM species_representatives ORDER BY id"
    ).fetchall():
        representatives.setdefault(row[0], []).append(row[1])
    order = conn.execute(
        "SELECT COALESCE(MAX(selected_order), 0) FROM species_representatives"
    ).fetchone()[0]
    # A pre-existing choice already settles the pair it covers; the legacy
    # ranked list must not reverse it because a workspace ranked those same
    # photos the other way.
    prior = {
        name: Preferences(edges)
        for name, edges in SpeciesChoiceRepository(conn).comparisons_by_species().items()
    }

    def record(species, better, worse):
        losers = [
            photo_id for photo_id in worse
            if photo_id != better and (species not in prior or not prior[species].beats(photo_id, better))
        ]
        if not losers:
            return
        choice_id = conn.execute(
            "INSERT INTO species_choices (species, photo_id) VALUES (?, ?)",
            (species, better),
        ).lastrowid
        conn.executemany(
            "INSERT OR IGNORE INTO species_choice_losers (choice_id, photo_id) VALUES (?, ?)",
            [(choice_id, photo_id) for photo_id in losers],
        )

    added: dict[str, list[int]] = {}
    for (_workspace_id, species), photo_ids in ranked.items():
        known = set(representatives.get(species, ())) | set(added.get(species, ()))
        # Ties fall to the newest selection, so the first-ranked photo joins last.
        for photo_id in reversed(photo_ids):
            if photo_id in known:
                continue
            order += 1
            conn.execute(
                """INSERT INTO species_representatives (species, photo_id, selected_order)
                   VALUES (?, ?, ?)""",
                (species, photo_id, order),
            )
            added.setdefault(species, []).append(photo_id)
        for place, better in enumerate(photo_ids[:-1]):
            record(species, better, photo_ids[place + 1:])
    for species, photo_ids in added.items():
        for representative in representatives.get(species, ()):
            record(species, representative, photo_ids)
    _discard_migrated_highlight_contradictions(conn, curated_through)
    conn.execute("DROP TABLE species_highlights")


def _invalidate_ambiguous_companion_boxes(conn, *, version):
    """Paired legacy boxes have no record of which photo supplied their coordinates.

    The boxes are marked so nothing prompts with them, and what was measured
    from them is set aside, never deleted.
    """
    from detection_id import COMPANION_FRAME_RUNTIME
    from repositories.subjects import SubjectsRepository

    reason = "The box may come from a differently cropped JPEG companion"

    conn.execute(
        "UPDATE detections SET runtime_fingerprint=? WHERE runtime_fingerprint='legacy' "
        "AND detector_model!='full-image' AND photo_id IN "
        "(SELECT id FROM photos WHERE companion_path IS NOT NULL UNION SELECT photo_id FROM companion_identities)",
        (COMPANION_FRAME_RUNTIME,),
    )
    ambiguous = "SELECT id FROM detections WHERE runtime_fingerprint=?"
    for table in SET_ASIDE_TABLES:
        set_aside_rows(
            conn, table, f"detection_id IN ({ambiguous})", (COMPANION_FRAME_RUNTIME,),
            version=version, reason=reason,
        )
    affected_mask = (
        "EXISTS (SELECT 1 FROM detections d WHERE d.photo_id=m.photo_id "
        "AND d.runtime_fingerprint=? AND d.detector_model=m.detector_model AND "
        "(d.box_x,d.box_y,d.box_w,d.box_h)=(m.prompt_x,m.prompt_y,m.prompt_w,m.prompt_h))"
    )
    primary = f"SELECT photo_id FROM photo_subject_state WHERE detection_id IN ({ambiguous})"
    photo_ids = [row[0] for row in conn.execute(primary, (COMPANION_FRAME_RUNTIME,))]
    set_aside_masks(
        conn, f"{affected_mask} OR m.photo_id IN ({primary})",
        (COMPANION_FRAME_RUNTIME, COMPANION_FRAME_RUNTIME), version=version, reason=reason,
    )
    subjects = SubjectsRepository(conn)
    for photo_id in photo_ids:
        subjects.clear_primary_features(photo_id)


def _clear_orphaned_companion_mask_projections(conn):
    """Repair active projections left behind when a companion mask row was retired."""
    from detection_id import COMPANION_FRAME_RUNTIME
    from repositories.subjects import SubjectsRepository

    subjects = SubjectsRepository(conn)
    for photo_id, in conn.execute(
        "SELECT p.id FROM photos p WHERE p.mask_path IS NOT NULL AND EXISTS "
        "(SELECT 1 FROM detections d WHERE d.photo_id=p.id AND d.runtime_fingerprint=?) "
        "AND NOT EXISTS (SELECT 1 FROM photo_masks m WHERE m.photo_id=p.id AND m.path=p.mask_path) "
        "AND NOT EXISTS (SELECT 1 FROM photo_subject_state s WHERE s.photo_id=p.id)",
        (COMPANION_FRAME_RUNTIME,),
    ).fetchall():
        subjects.clear_primary_features(photo_id)


def _reconcile_highlights_and_detail(conn):
    # Branch catalogs stamped 42 through 45 can still hold per-workspace highlights.
    _merge_species_highlights(conn)
    _clear_subject_detail_from_other_read_paths(conn)


def _discard_migrated_highlight_contradictions(conn, curated_through):
    """Resolve synthesized edges below existing choices without rewriting them."""
    for comparisons in SpeciesChoiceRepository(conn).comparisons_by_species().values():
        _discard_species_contradictions(conn, comparisons, curated_through)


def _discard_species_contradictions(conn, comparisons, curated_through):
    # Virtual choice ids express migration priority only during resolution.
    # Existing decisions retain newest-first precedence among themselves.
    choices = sorted({c.choice_id for c in comparisons},
                     key=lambda cid: (cid <= curated_through, cid))
    priority = {choice_id: index for index, choice_id in enumerate(choices)}
    virtual = [Comparison(priority[c.choice_id], c.better, c.worse) for c in comparisons]
    _kept, contradicted = split_contradictions(virtual)
    conn.executemany(
        "DELETE FROM species_choice_losers WHERE choice_id = ? AND photo_id = ?",
        [(choices[c.choice_id], c.worse) for c in contradicted
         if choices[c.choice_id] > curated_through],
    )

def _validate_merged_species_highlights(conn):
    conn.execute("SELECT choice_id, photo_id FROM species_choice_winners LIMIT 0")
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'species_highlights'"
    ).fetchone() is not None:
        raise RuntimeError("species_highlights was not merged into species_representatives")


def _add_mask_review_revision(conn):
    create_subject_mask_reviews(conn)
    if "revision" not in {row[1] for row in conn.execute("PRAGMA table_info(subject_mask_reviews)")}:
        conn.execute("ALTER TABLE subject_mask_reviews ADD COLUMN revision INTEGER NOT NULL DEFAULT 1")


def _add_job_history_errors(conn):
    if "errors" not in job_history_columns(conn):
        conn.execute("ALTER TABLE job_history ADD COLUMN errors TEXT")


def _add_primary_projection_policy(conn):
    # Catalogs that already have subject focus can carry version 39 or 40
    # without the job-history column. Ensure both schemas converge at 41.
    _add_job_history_errors(conn)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(photo_subject_state)")}
    for name, definition in (
        ("min_conf", "REAL"), ("detector_model", "TEXT"), ("refresh_pending", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE photo_subject_state ADD COLUMN {name} {definition}")


def _add_classifier_input_source(conn):
    """Converge alternate version-42 layouts while preserving both migrations."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(classifier_runs)")}
    if "input_source" not in columns:
        conn.execute("ALTER TABLE classifier_runs ADD COLUMN input_source TEXT")
    _merge_species_highlights(conn)


def _add_reviewed_gps(conn):
    # Catalogs stamped 43 on the GPS branch already have reviewed locations
    # but still need the classifier input source migration from main. Main's
    # catalogs stamped 44 already ran this; branch catalogs at 44–51 did not.
    _add_classifier_input_source(conn)
    create_reviewed_gps(conn)


def _add_primary_comparison_inputs(conn):
    if "comparison_inputs" not in {row[1] for row in conn.execute("PRAGMA table_info(photo_masks)")}:
        conn.execute("ALTER TABLE photo_masks ADD COLUMN comparison_inputs TEXT")


def _add_location_picks(conn):
    create_location_picks(conn)
    # The stored Highlights ranking reads the picks, so its triggers are
    # written again with the ones that watch them.
    create_highlight_ranking_triggers(conn, replace=True)


def _add_detector_run_blank_frame(conn):
    # A catalog with no detector_runs table gets the column when
    # create_tables builds the table.
    columns = {row[1] for row in conn.execute("PRAGMA table_info(detector_runs)")}
    if columns and "blank_frame" not in columns:
        conn.execute("ALTER TABLE detector_runs ADD COLUMN blank_frame INTEGER")


def _add_partial_scan(conn: sqlite3.Connection) -> None:
    """Leave existing partial folders without a cause until another interruption."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(folders)")}
    if columns and "partial_scan" not in columns:
        conn.execute("ALTER TABLE folders ADD COLUMN partial_scan TEXT")


def _add_segmentation_miss(conn: sqlite3.Connection) -> None:
    """Record completed segmentation without disturbing any stored masks."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(photos)")}
    if columns and "segmentation_miss" not in columns:
        conn.execute("ALTER TABLE photos ADD COLUMN segmentation_miss TEXT")
    create_highlight_ranking_triggers(conn, replace=True)


def _add_faint_region_evidence(conn):
    """Retain the top probability and taxonomic class separately from raw logits."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(subject_candidates)")}
    if columns and "faint_score" not in columns:
        conn.execute("ALTER TABLE subject_candidates ADD COLUMN faint_score REAL")
    if columns and "faint_class" not in columns:
        conn.execute("ALTER TABLE subject_candidates ADD COLUMN faint_class TEXT")


def _add_detection_kept_subject(conn):
    """Mark the regions a classifier or the reviewer keeps as animal subjects."""
    # A catalog with no detections table gets the column when create_tables
    # builds the table.
    columns = {row[1] for row in conn.execute("PRAGMA table_info(detections)")}
    if not columns:
        return
    if "kept_subject" not in columns:
        conn.execute("ALTER TABLE detections ADD COLUMN kept_subject INTEGER NOT NULL DEFAULT 0")
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if "subject_candidates" in tables:
        # A region the reviewer rejected is not kept, whatever a check said.
        not_rejected = "AND subject_verdict IS NULL" if "subject_verdict" in columns else ""
        conn.execute(
            f"""UPDATE detections SET kept_subject = 1
                WHERE kept_subject = 0 {not_rejected}
                  AND id IN (SELECT detection_id FROM subject_candidates WHERE promoted = 1)"""
        )


def _validate_detection_kept_subject(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(detections)")}
    if columns and "kept_subject" not in columns:
        raise RuntimeError("detections is missing kept_subject")


def _reconcile_mask_review_primary_schema(conn):
    # Version 55 represented either primary provenance on main or mask reviews
    # on the feature branch; branch version 56 already added review revisions.
    # Reconcile both histories without replacing any existing reviewed bytes.
    _add_primary_comparison_inputs(conn)
    _add_mask_review_revision(conn)


# ``_merge_species_highlights`` runs in every migration that can meet a catalog
# still holding per-workspace highlights.
_HIGHLIGHT_MERGE_DELETES = {
    "species_highlights": (
        "dropped after every ranked list is written into species_representatives "
        "and species_choices"
    ),
    "species_choice_losers": (
        "only comparisons the merge itself wrote, where they contradict an older choice"
    ),
}


def _queue_library_transition(conn):
    # Capture only the upgrade cohort. Walk no photo rows during startup.
    # A fresh installation has no previous organization to bring across.
    create_library_transition(conn)
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='catalog_settings'").fetchone():
        conn.execute("INSERT OR IGNORE INTO library_transition(workspace_id) SELECT id FROM catalog_settings")


def _upgrade_library_sources(conn):
    create_library_sources(conn)
    # Compare grants in both directions, before readers switch. Equality of
    # these inputs implies equality of the photo union, including offline
    # originals, without enumerating the contents of each folder.
    for kind, key in (("folders", "folder_id"), ("photos", "photo_id")):
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name=?", (f"workspace_{kind}",)).fetchone():
            continue
        mismatch = conn.execute(f"""
            WITH previous AS (SELECT {key} FROM workspace_{kind} WHERE {key} IS NOT NULL),
                 current AS (SELECT {key} FROM library_{kind} WHERE independent=0)
            SELECT EXISTS(SELECT * FROM previous EXCEPT SELECT * FROM current)
                OR EXISTS(SELECT * FROM current EXCEPT SELECT * FROM previous)
        """).fetchone()[0]
        if mismatch:
            raise sqlite3.IntegrityError(f"Could not verify imported library {kind}")
        # Once verified, earlier imports belong to the library in their own
        # right. Retiring an old settings record must not lose those photos.
        conn.execute(f"UPDATE library_{kind} SET independent=1")
    _queue_library_transition(conn)
    conn.execute("""UPDATE library_transition SET outcome='pending'
                    WHERE outcome='linked' AND view_id IN (SELECT id FROM library_views)""")


def _restore_library_scopes(conn):
    """Recover recorded imports and exact export children from completed jobs."""
    import json
    import secrets

    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "import_review_members" in tables and not any(
        r[1] == "library" for r in conn.execute("PRAGMA table_info(import_review_members)")
    ):
        conn.execute("ALTER TABLE import_review_members ADD COLUMN library INTEGER NOT NULL DEFAULT 0")
    if not {"job_history", "collections", "library_reviews", "library_outputs"} <= tables:
        return
    # Only trust the original job's exact IDs, never a mutable collection alone.
    for cid, rules, recorded, owner in conn.execute("""
        SELECT c.id, c.rules, json_extract(j.result,'$.photo_ids'), c.workspace_id
        FROM job_history j JOIN collections c ON c.workspace_id=j.workspace_id
          AND c.id=CASE WHEN json_valid(j.result) THEN json_extract(j.result,'$.collection_id') END
        WHERE j.type='import-in-place' AND j.status='completed' AND c.import_recorded_at IS NOT NULL
          AND json_valid(c.rules) AND c.visual_json IS NULL
          AND CASE WHEN json_valid(j.result) THEN json_type(j.result,'$.photo_ids') END='array'
          AND CASE WHEN json_valid(j.config) THEN json_extract(j.config,'$.library_source_id') END IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM library_reviews WHERE collection_id=c.id)
    """).fetchall():
        if not recorded:
            continue
        ids = json.loads(recorded)
        if (not ids or not all(type(pid) is int and 0 < pid < 2**63 for pid in ids)
                or json.loads(rules) != [{"field": "photo_ids", "value": ids}]
                or conn.execute("SELECT 1 FROM json_each(?) j LEFT JOIN photos p ON p.id=j.value "
                                "WHERE p.id IS NULL LIMIT 1", (recorded,)).fetchone()):
            continue
        conn.execute("INSERT OR IGNORE INTO library_reviews VALUES (?,?)", (cid, secrets.token_urlsafe(24)))
        conn.executemany("INSERT OR IGNORE INTO library_review_members VALUES (?,?)", ((cid, pid) for pid in ids))
        conn.execute("""INSERT OR IGNORE INTO workspace_sync_only_photos (workspace_id,photo_id)
                     SELECT ?,value FROM json_each(?) WHERE value NOT IN
                       (SELECT photo_id FROM photo_workspace_visibility WHERE workspace_id=?)""",
                     (owner, recorded, owner))
    # An export creates a unique child. Keep parent reservations for other
    # job types, publication destinations and ambiguous or missing results.
    for parent, child in conn.execute("""
        SELECT json_extract(config,'$.destination'), json_extract(result,'$.destination')
        FROM job_history WHERE type='export-site' AND status='completed' AND json_valid(config) AND json_valid(result)
    """).fetchall():
        if (not isinstance(parent, str) or not isinstance(child, str)
                or not os.path.isabs(parent) or os.path.dirname(child) != os.path.normpath(parent)
                or not os.path.basename(child).startswith("site-export-")):
            continue
        conn.execute("""
            UPDATE OR IGNORE library_outputs SET path=? WHERE path=?
              AND NOT EXISTS (SELECT 1 FROM job_history WHERE type IN ('publish-site','export')
                 AND CASE WHEN json_valid(config) THEN json_extract(config,'$.destination') END=?)
              AND NOT EXISTS (SELECT 1 FROM library_sites WHERE destination=?)
              AND NOT EXISTS (SELECT 1 FROM library_previous_sites WHERE destination=?)
        """, (child, parent, parent, parent, parent))
        conn.execute("INSERT OR IGNORE INTO library_outputs VALUES (?)", (child,))


def _save_process_models(conn):
    """NULL follows the active model, [] selects the installed pair, a list pins IDs."""
    photos = {row[1] for row in conn.execute("PRAGMA table_info(photos)")}
    if {"folder_id", "camera_model", "timestamp"} <= photos:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_photos_neighbors ON photos(folder_id, camera_model, timestamp)")
    columns = {row[1] for row in conn.execute("PRAGMA table_info(saved_processes)")}
    if columns and "model_ids" not in columns:
        conn.execute("ALTER TABLE saved_processes ADD COLUMN model_ids TEXT")
        conn.execute(
            "UPDATE saved_processes SET model_ids='[]' "
            "WHERE is_seed=1 AND sort_order=1 AND name='Full' AND skip_classify=0"
        )


def _remove_legacy_cascades(conn: sqlite3.Connection) -> None:
    """Detach retired references before deleting any former settings rows."""
    # Some catalogs still have the old foreign key even though detections
    # are global. SQLite prepares its cascade even if every owner is NULL.
    if "workspace_id" in {row[1] for row in conn.execute("PRAGMA table_info(detections)")}:
        conn.execute("""INSERT INTO library_history
            SELECT 'detections',id,workspace_id,json_object('id',id)
            FROM detections WHERE workspace_id IS NOT NULL""")
        conn.execute("DROP INDEX IF EXISTS idx_detections_workspace")
        conn.execute("ALTER TABLE detections DROP COLUMN workspace_id")

    if conn.execute("PRAGMA table_info(workspace_sync_only_folders)").fetchone():
        if conn.execute("SELECT 1 FROM workspace_sync_only_folders LIMIT 1").fetchone():
            raise sqlite3.IntegrityError("Unconverted folder grants in workspace_sync_only_folders")
        conn.execute("DROP TABLE workspace_sync_only_folders")


def unify(conn: sqlite3.Connection) -> None:
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspaces'").fetchone():
        conn.execute("ALTER TABLE workspaces RENAME TO catalog_settings")
    create_origin_tables(conn)
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='catalog_settings'").fetchone():
        return
    if conn.execute("SELECT 1 FROM sqlite_master WHERE name='one_catalog'").fetchone():
        return

    if "import_context" in {c[1] for c in conn.execute("PRAGMA table_info(library_sources)")}:
        # Deleting a workspace cleared its folders' context and stopped checks.
        # Preserve that pause and invalidate any earlier approval to import.
        conn.execute("""UPDATE library_sources SET mode='paused', revision=revision+1
                        WHERE import_context IS NULL AND mode<>'paused'""")
        conn.execute("ALTER TABLE library_sources DROP COLUMN import_context")

    if conn.execute("SELECT 1 FROM catalog_settings").fetchone():
        _remove_legacy_cascades(conn)
        remember_previous_sites(conn)
        merge_library_records(conn)
    conn.execute("CREATE UNIQUE INDEX one_catalog ON catalog_settings((1))")


def _add_location_accuracy(conn: sqlite3.Connection) -> None:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(keywords)")}
    if columns and "accuracy_m" not in columns:
        conn.execute("ALTER TABLE keywords ADD COLUMN accuracy_m INTEGER")


def _add_keyword_type_chosen(conn: sqlite3.Connection) -> None:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(keywords)")}
    if columns and "type_chosen" not in columns:
        conn.execute("ALTER TABLE keywords ADD COLUMN type_chosen INTEGER NOT NULL DEFAULT 0")


def _add_photo_audit_coverage(conn: sqlite3.Connection) -> None:
    """Recover completed fixed reviews whose recorded scope covers every member.

    Old whole-library jobs have no membership snapshot. A fixed review can
    include offline photos, so require the number the Orphans check actually
    considered. Drift counts offline folders too, but the Orphans step keeps
    its progress only when it reached every photo. Combined jobs can retain
    the small verification report after their job history expires.
    """
    import json
    import zlib

    create_photo_audit_coverage(conn)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not {"job_history", "audit_reports", "library_reviews", "library_review_members"} <= tables:
        return
    rows = conn.execute("""
        WITH completed AS (
            SELECT review, job_id, MAX(ran_at) FILTER (WHERE check_name='gps') AS ran_at
            FROM audit_reports
            WHERE review IS NOT NULL AND check_name IN ('drift','orphans','subjects','clocks','gps')
            GROUP BY review, job_id HAVING COUNT(*)=5
        )
        SELECT r.collection_id, c.ran_at,
               (SELECT COUNT(*) FROM library_review_members m WHERE m.collection_id=r.collection_id),
               (SELECT json_extract(s.value, '$.progress.total')
                FROM json_each(CASE WHEN json_valid(j.tree) THEN j.tree ELSE '[]' END) s
                WHERE json_extract(s.value, '$.id')='orphans'
                  AND json_extract(s.value, '$.progress.current')=json_extract(s.value, '$.progress.total')
                LIMIT 1),
               i.payload
        FROM completed c JOIN library_reviews r ON r.token=c.review
        LEFT JOIN job_history j ON j.id=c.job_id
        LEFT JOIN audit_reports i ON i.job_id=c.job_id AND i.check_name='integrity'
    """)
    for collection, ran_at, members, scanned, integrity in rows:
        if scanned is None and integrity:
            try:
                stats = json.loads(zlib.decompressobj().decompress(integrity, 4096))
            except (ValueError, TypeError, zlib.error):
                continue
            if isinstance(stats, dict) and not stats.get("cancelled") and not stats.get("unreadable"):
                scanned = stats.get("checked")
        if scanned == members:
            conn.execute("""
                INSERT INTO photo_audit_coverage(photo_id, ran_at)
                SELECT photo_id, ? FROM library_review_members WHERE collection_id=?
                ON CONFLICT(photo_id) DO UPDATE SET ran_at=MAX(ran_at, excluded.ran_at)
            """, (ran_at, collection))


def _version_audits(conn):
    # A date alone cannot establish which rules ran. Keep those dates as
    # legacy history, and leave old run and report versions unknown.
    for table in ("audit_reports", "audit_runs"):
        columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if columns and "version" not in columns:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN version INTEGER")
    create_versioned_audits(conn)


def _carry_corrected_detector_inputs(conn):
    from repositories.model_runs import ModelRunsRepository

    ModelRunsRepository(conn, auto_match_review_marker="").carry_all_corrected_inputs()


def _protect_identified_regions(conn):
    create_identified_regions(conn)
    create_highlight_ranking_triggers(conn, replace=True)


MIGRATIONS = (
    Migration(
        13, "companion_identities_file_mtime",
        _add_companion_file_mtime, _validate_companion_file_mtime,
    ),
    Migration(
        14, "companion_identities_sync_state",
        _add_companion_sync_state, _validate_companion_sync_state,
    ),
    Migration(15, "durable_paired_preview_cache", _add_paired_preview_cache),
    Migration(16, "prediction_history_instances", _add_prediction_history_instances),
    Migration(17, "grouping_payload_bytes", _add_grouping_payload_bytes),
    Migration(
        18, "formerly_lazy_tables",
        _add_formerly_lazy_tables, _validate_formerly_lazy_tables,
    ),
    Migration(
        19, "edit_history_provenance",
        _add_edit_history_provenance, _validate_edit_history_provenance,
    ),
    Migration(
        20, "current_flag_attribution",
        create_current_flag_attribution, _validate_current_flag_attribution,
    ),
    Migration(21, "pending_sidecar_import", _add_xmp_import_pending),
    Migration(22, "subject_ranking_analysis", create_subject_ranking_analysis),
    Migration(23, "collection_import_provenance", _add_collection_import_provenance),
    Migration(24, "identity_alternatives", create_identity_alternatives),
    Migration(25, "detection_evidence_reviews", create_detection_evidence_reviews),
    Migration(26, "species_assignment_provenance", _add_species_provenance),
    Migration(27, "same_shot_reviews", create_same_shot_reviews),
    Migration(28, "flag_attribution_history", create_current_flag_attribution),
    Migration(
        29, "global_flag_attribution_lifetime", _retain_global_flag_attribution,
        deletes={"old_current_flag_attribution": (
            "the renamed original, dropped after its rows are copied into the rebuilt table"
        )},
    ),
    Migration(30, "photo_versions", create_photo_versions),
    Migration(
        31, "job_history_lineage",
        _add_job_history_lineage, _validate_job_history_lineage,
    ),
    Migration(
        32, "detection_subject_verdict",
        _add_detection_subject_verdict, _validate_detection_subject_verdict,
    ),
    Migration(
        33, "flag_attribution_keeper",
        _add_flag_attribution_keeper, _validate_flag_attribution_keeper,
    ),
    Migration(
        34, "classifier_background_match",
        _add_classifier_background_match, _validate_classifier_background_match,
    ),
    Migration(35, "subject_detail", _add_subject_detail, _validate_subject_detail),
    Migration(36, "species_choices", create_species_choices),
    Migration(37, "subject_candidates", create_subject_candidates),
    Migration(38, "assignment_reviews", create_assignment_reviews),
    Migration(39, "job_history_errors", _add_job_history_errors),
    Migration(40, "subject_focus", create_subject_focus),
    Migration(41, "primary_projection_policy", _add_primary_projection_policy),
    Migration(
        42, "merge_species_highlights",
        _merge_species_highlights, _validate_merged_species_highlights,
        deletes=_HIGHLIGHT_MERGE_DELETES,
    ),
    Migration(
        43, "classifier_input_source", _add_classifier_input_source,
        deletes=_HIGHLIGHT_MERGE_DELETES,
    ),
    # Main's catalogs at 44 ran reviewed_gps instead; 45 repeats this one for them.
    Migration(44, "subject_detail_full_resolution", _clear_subject_detail_from_other_read_paths),
    Migration(45, "subject_detail_mask_alignment", _clear_subject_detail_from_other_read_paths),
    Migration(
        46, "reconcile_highlights_and_detail",
        _reconcile_highlights_and_detail, _validate_merged_species_highlights,
        deletes=_HIGHLIGHT_MERGE_DELETES,
    ),
    Migration(
        47, "companion_box_frames",
        partial(_invalidate_ambiguous_companion_boxes, version=47),
    ),
    Migration(
        48, "repair_alternate_branch_schemas", _repair_alternate_branch_schemas,
        deletes=_HIGHLIGHT_MERGE_DELETES,
    ),
    Migration(49, "verified_reviewer_frame", _unmeasure_unverified_reviewer_detail),
    # Alternate v47 catalogs used that slot for reviewer frames and can already be at v49.
    Migration(
        50, "reconcile_companion_box_frames",
        partial(_invalidate_ambiguous_companion_boxes, version=50),
    ),
    Migration(51, "reviewer_history_mask_frames", _retire_reviewer_frame_caches),
    Migration(52, "reviewed_gps", _add_reviewed_gps, deletes=_HIGHLIGHT_MERGE_DELETES),
    Migration(53, "orphaned_companion_masks", _clear_orphaned_companion_mask_projections),
    Migration(54, "detector_decoded_frames", _retire_unbound_detector_caches),
    Migration(55, "primary_comparison_inputs", _add_primary_comparison_inputs),
    Migration(56, "mask_review_revision", _add_mask_review_revision),
    Migration(57, "reconcile_mask_review_primary_schema", _reconcile_mask_review_primary_schema),
    Migration(58, "set_aside_analysis", _ensure_set_aside_schema, _validate_set_aside_schema),
    Migration(59, "verified_analysis_moves", create_analysis_moves),
    Migration(60, "workspace_videos", create_videos),
    Migration(61, "confirmed_video_sightings", create_video_sightings),
    Migration(62, "edit_suggestions", create_edit_suggestions),
    Migration(63, "highlight_rankings", create_highlight_rankings),
    Migration(64, "location_checklists", create_location_checklists),
    Migration(65, "detector_run_blank_frame", _add_detector_run_blank_frame),
    Migration(
        66, "detection_kept_subject",
        _add_detection_kept_subject, _validate_detection_kept_subject,
    ),
    Migration(67, "location_picks", _add_location_picks),
    Migration(68, "faint_region_evidence", _add_faint_region_evidence),
    Migration(69, "segmentation_miss", _add_segmentation_miss),
    Migration(70, "partial_scan", _add_partial_scan),
    Migration(71, "archive_plans", create_archive_plans),
    Migration(72, "subject_observations", create_subject_observations),
    Migration(73, "library_views", create_library_views),
    Migration(74, "saved_process_models", _save_process_models),
    Migration(75, "library_transition", _queue_library_transition),
    Migration(76, "import_reviews", create_import_reviews),
    Migration(77, "import_review_checks", create_import_review_checks),
    Migration(78, "import_review_journal", create_import_review_journal),
    Migration(79, "library_sources", _upgrade_library_sources),
    Migration(80, "one_library", unify, deletes=ARCHIVED),
    Migration(81, "library_review_scopes", _restore_library_scopes),
    Migration(82, "photo_exports", create_photo_exports),
    Migration(83, "photo_metadata_index", create_photo_metadata_index),
    Migration(84, "library_review_sources", create_library_review_sources),
    Migration(85, "location_accuracy", _add_location_accuracy),
    Migration(86, "audit_reports", create_audit_reports),
    Migration(87, "capture_time_history", create_capture_time_history),
    Migration(88, "publications", create_publications),
    Migration(89, "highlight_neighbors", partial(create_highlight_ranking_triggers, replace=True)),
    Migration(90, "photo_audit_coverage", _add_photo_audit_coverage),
    Migration(91, "versioned_audits", _version_audits),
    Migration(92, "keyword_type_chosen", _add_keyword_type_chosen),
    Migration(93, "highlight_common_names", partial(create_highlight_ranking_triggers, replace=True)),
    Migration(94, "corrected_detector_inputs", _carry_corrected_detector_inputs),
    Migration(95, "cull_coverage_index", create_cull_coverage_index),
    Migration(96, "identified_regions", _protect_identified_regions),
)


def _latest_version():
    return MIGRATIONS[-1].version if MIGRATIONS else BASELINE_VERSION


def _apply_guarded(conn, migration, guard):
    """Apply and validate ``migration``, failing if the guard refused a delete.

    SQLite reports the refused statement as "not authorized"; the error
    raised here names the table and the way out. A migration that caught
    that error itself still fails.
    """
    try:
        migration.apply(conn)
    except sqlite3.DatabaseError as error:
        if guard.refused is None:
            raise
        raise guard.error(migration) from error
    if guard.refused is not None:
        raise guard.error(migration)
    if migration.validate is not None:
        migration.validate(conn)


def _apply_pending(conn):
    current = conn.execute("PRAGMA user_version").fetchone()[0]
    latest = _latest_version()
    if current > latest:
        raise RuntimeError(f"database schema version {current} is newer than supported {latest}")
    if current < BASELINE_VERSION:
        conn.execute(f"PRAGMA user_version = {BASELINE_VERSION}")
        current = BASELINE_VERSION

    guard = _DeleteGuard()
    _GUARDS[id(conn)] = guard
    conn.set_authorizer(guard)
    try:
        for migration in MIGRATIONS:
            if migration.version <= current:
                continue
            guard.migration = migration
            conn.execute("BEGIN IMMEDIATE")
            try:
                _apply_guarded(conn, migration, guard)
                conn.execute(f"PRAGMA user_version = {migration.version}")
            except BaseException:
                conn.rollback()
                raise
            else:
                conn.commit()
            current = migration.version
    finally:
        conn.set_authorizer(None)
        del _GUARDS[id(conn)]


def _existing_user_version(db_path):
    """``PRAGMA user_version`` of an existing database file, or None for a
    fresh install (missing/empty file)."""
    if not os.path.exists(db_path) or os.path.getsize(db_path) == 0:
        return None
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        return conn.execute("PRAGMA user_version").fetchone()[0]


def _has_tables(db_path):
    """Whether ``db_path`` already holds any table (a populated catalog,
    not a file only just created)."""
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' LIMIT 1"
        ).fetchone() is not None


def _unconverted_legacy_sync_only_folder_grants(db_path):
    """Rows left in the legacy ``workspace_sync_only_folders`` table.

    The retired migration best-effort rekeyed each folder-grant to one or
    more ``workspace_sync_only_photos`` rows, matching the granted folder
    against each pending-change photo's current folder or its
    ``last_move_source_folder_path``. A row that no pending photo could be
    matched to -- for instance, after a photo was moved out of the granted
    folder and its ``last_move_source_folder_path`` was later cleared --
    stayed in the legacy table waiting for a future match. With the
    read-time fallback and the migration both removed, those grants are
    silently inert; refuse rather than lose them.
    """
    if not os.path.exists(db_path) or os.path.getsize(db_path) == 0:
        return 0
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        legacy = conn.execute(
            "SELECT 1 FROM sqlite_master "
            "WHERE type='table' AND name='workspace_sync_only_folders'"
        ).fetchone()
        if legacy is None:
            return 0
        return conn.execute(
            "SELECT COUNT(*) FROM workspace_sync_only_folders"
        ).fetchone()[0]


def ensure_schema(db_path):
    """Initialize and migrate ``db_path`` once before request handling."""
    with _SCHEMA_LOCK:
        latest = _latest_version()
        current = _existing_user_version(db_path)
        # Refuse a database stamped by a newer Vireo before Database.__init__
        # runs its legacy ALTERs against it. IncompatibleDatabaseError (rather
        # than the bare RuntimeError _apply_pending raises) reaches main()'s
        # guided-exit handler, so the user gets "update Vireo" instead of a
        # raw traceback.
        if current is not None and current > latest:
            raise IncompatibleDatabaseError(
                db_path,
                cause=f"schema version {current} is newer than supported {latest}",
                newer=True,
            )
        if (
            current is not None
            and current < OLDEST_UPGRADABLE_VERSION
            and _has_tables(db_path)
        ):
            raise IncompatibleDatabaseError(
                db_path,
                cause=(
                    f"schema version {current} predates the oldest version "
                    f"this build can upgrade ({OLDEST_UPGRADABLE_VERSION})"
                ),
            )
        orphan_folder_grants = _unconverted_legacy_sync_only_folder_grants(db_path)
        if orphan_folder_grants:
            raise IncompatibleDatabaseError(
                db_path,
                cause=(
                    f"catalog has {orphan_folder_grants} unconverted row(s) "
                    "in the legacy workspace_sync_only_folders table; open "
                    "it with an earlier Vireo build first so those grants "
                    "can be rekeyed into workspace_sync_only_photos"
                ),
            )
        if current is not None and current < 80:
            # Canonical table setup commits the rename of ``workspaces``
            # for catalogs older than 79, so refuse before changing anything.
            with contextlib.closing(sqlite3.connect(db_path, timeout=30)) as conn:
                blocker = local_copy_blocker(conn, "workspaces")
            if blocker:
                raise IncompatibleDatabaseError(db_path, cause=blocker)
        upgrading = current is not None and current < latest
        if upgrading:
            catalog_backups.snapshot(db_path, latest)
        # Upgrade the last multi-set schema before canonical table setup,
        # whose executescript commits DDL. The rename, data transfer and
        # version stamp must all roll back together on a failed conversion.
        if current == 79:
            with contextlib.closing(sqlite3.connect(db_path, timeout=30)) as conn:
                if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspaces'").fetchone():
                    conn.row_factory = sqlite3.Row
                    conn.execute("PRAGMA foreign_keys=ON")
                    _apply_pending(conn)
        with Database(db_path) as db:
            _apply_pending(db.conn)
        if upgrading and os.path.exists(catalog_backups.backup_path(db_path, latest)):
            # Only the catalog's own folder: a backup folder on a NAS is
            # pruned by the after-launch offload, so startup never waits on it.
            catalog_backups.prune(
                [os.path.dirname(os.path.abspath(db_path))],
                os.path.basename(db_path),
                latest,
            )
