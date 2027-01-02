"""The canonical schema every catalog is opened against.

``CanonicalSchema.create_tables`` creates every table, index, trigger and
view with ``IF NOT EXISTS`` and seeds the saved processes, ending in a single
commit. It builds the current shape directly; schema changes from here on are
numbered migrations in ``schema.py``. The SQL keeps its method indentation,
because the whitespace inside multi-line SQL strings is stored in
``sqlite_master`` (pinned by ``test_db_canonical_schema``).

What deliberately stays on ``Database``: ``_create_tables`` itself, as the
thin wrapper tests monkeypatch and whose ``OperationalError`` failures
``Database.__init__`` turns into ``IncompatibleDatabaseError``, and every
post-schema startup step ``__init__`` runs after it.

This module must not import ``db``: ``schema.py`` imports ``db``, and
``db`` builds this class on every schema setup.
"""

# ``PRAGMA user_version`` of the shape ``create_tables`` builds, stamped on a
# database it creates from nothing. It is the newest registry migration in
# ``schema.MIGRATIONS``: ``create_tables`` builds every migration's end state,
# so a fresh database has nothing to migrate.
SCHEMA_VERSION = 96

# Promoted EXIF summary columns in the ``photos`` table — the canonical
# list the scanner uses to clear absent fields on rescan (a metadata write
# that omits a column should reset it to NULL, not leave the stale value
# behind). ``metadata.exif_summary_columns`` produces exactly these keys.
EXIF_SUMMARY_COLUMNS = (
    "camera_make",
    "camera_model",
    "lens",
    "focal_length",
    "aperture",
    "shutter_speed",
    "iso",
)

# Schema objects that older catalogs created on demand, in the code that
# first wrote them (the job runner's history, the preview cache's "do not
# adopt" markers, the species-identity repair audit and the common-name
# lookup index). ``create_tables`` builds them with the rest of the schema;
# ``schema.MIGRATIONS`` entry 18 runs the same statements on an older
# catalog, so this tuple is the one definition.
# test_schema_ddl_boundary.py keeps new DDL out of the code that writes rows.
FORMERLY_LAZY_OBJECTS = (
    """CREATE TABLE IF NOT EXISTS job_history (
        id          TEXT PRIMARY KEY,
        type        TEXT,
        status      TEXT,
        started_at  TEXT,
        finished_at TEXT,
        duration    REAL,
        result      TEXT,
        error_count INTEGER DEFAULT 0,
        config      TEXT,
        workspace_id INTEGER,
        resource_wait_seconds REAL DEFAULT 0,
        resource_wait_count INTEGER DEFAULT 0,
        tree        TEXT,
        summary     TEXT DEFAULT '',
        progress    TEXT,
        origin      TEXT NOT NULL DEFAULT 'user',
        parent_job_id TEXT,
        reason      TEXT,
        repeat_count INTEGER NOT NULL DEFAULT 1,
        repeat_since TEXT,
        task_scope  TEXT,
        errors      TEXT
    )""",
    # The durable "do not adopt this preview" marker consulted by
    # web.media_previews._PreviewServer._serve_preview:
    # an on-disk preview that outlived its owner would otherwise be
    # adopted and re-registered verbatim.
    """CREATE TABLE IF NOT EXISTS preview_cache_invalidations (
        photo_id INTEGER NOT NULL,
        size INTEGER NOT NULL,
        PRIMARY KEY (photo_id, size),
        FOREIGN KEY (photo_id) REFERENCES photos(id) ON DELETE CASCADE
    )""",
    # In-database before/after audit of species_identity_repair.apply_repairs.
    """CREATE TABLE IF NOT EXISTS species_identity_repairs (
        id INTEGER PRIMARY KEY, prediction_id INTEGER NOT NULL,
        resolution_identity TEXT NOT NULL, before_json TEXT NOT NULL,
        after_json TEXT NOT NULL, reason TEXT NOT NULL,
        repaired_at TEXT NOT NULL DEFAULT (datetime('now'))
    )""",
    # The primary key starts with taxon_id; it cannot accelerate the species
    # resolver's case-insensitive lookup by name across this large table.
    """CREATE INDEX IF NOT EXISTS idx_taxa_common_names_name_nocase
        ON taxa_common_names(name COLLATE NOCASE)""",
)

# The objects on ``job_history.workspace_id``. A lazily created
# ``job_history`` may predate that column, so these are created only once it
# exists: on a fresh catalog by ``create_tables``, on an older one by
# migration 18 after its ``ALTER``s.
JOB_HISTORY_WORKSPACE_OBJECTS = (
    "CREATE INDEX IF NOT EXISTS idx_job_history_workspace ON job_history(workspace_id)",
    # A catalog-independent download may finish after its workspace was
    # deleted. Its final INSERT OR REPLACE must not resurrect history for an
    # owner that no longer exists. NULL is global maintenance.
    """CREATE TRIGGER IF NOT EXISTS job_history_require_workspace
        BEFORE INSERT ON job_history
        WHEN NEW.workspace_id IS NOT NULL AND NOT EXISTS
             (SELECT 1 FROM catalog_settings WHERE id=NEW.workspace_id)
        BEGIN SELECT RAISE(IGNORE); END""",
)

# Columns ``job_history`` gained one ``ALTER`` at a time while the job runner
# owned its DDL. ``create_tables`` creates the table with all of them; the
# ``ALTER`` for a catalog still missing one is migration 18's, in schema.py.
JOB_HISTORY_LATER_COLUMNS = (
    ("workspace_id", "INTEGER"),
    ("tree", "TEXT"),
    ("summary", "TEXT DEFAULT ''"),
    ("resource_wait_seconds", "REAL DEFAULT 0"),
    ("resource_wait_count", "INTEGER DEFAULT 0"),
    # Last checkpointed job["progress"] (plus checkpoint_at) for live rows;
    # the runner's startup sweep folds it into interrupted rows.
    ("progress", "TEXT"),
)


# Who caused a job and how it relates to other work (migration 31).
# ``origin`` is ``user`` (you asked for it) or ``system`` (Vireo started it on
# its own); a follow-up job names the job that started it in
# ``parent_job_id`` and inherits that job's origin; ``reason`` says why a
# system job started; ``task_scope`` is its stable scope within its type and
# workspace. ``repeat_count`` / ``repeat_since`` record consecutive
# failures of one system task with the same error, folded into a single row.
JOB_HISTORY_LINEAGE_COLUMNS = (
    ("origin", "TEXT NOT NULL DEFAULT 'user'"),
    ("parent_job_id", "TEXT"),
    ("reason", "TEXT"),
    ("repeat_count", "INTEGER NOT NULL DEFAULT 1"),
    ("repeat_since", "TEXT"),
    ("task_scope", "TEXT"),
)

JOB_HISTORY_PARENT_INDEX = (
    "CREATE INDEX IF NOT EXISTS idx_job_history_parent "
    "ON job_history(parent_job_id)"
)


def job_history_columns(conn):
    return {row[1] for row in conn.execute("PRAGMA table_info(job_history)")}


def create_formerly_lazy_objects(conn):
    """Create ``FORMERLY_LAZY_OBJECTS`` (``IF NOT EXISTS``: idempotent), and
    ``JOB_HISTORY_WORKSPACE_OBJECTS`` once ``job_history`` has the column they
    reference. Never ``ALTER``s: on a catalog whose lazily created
    ``job_history`` lacks ``workspace_id`` this leaves the index and trigger
    to migration 18, instead of failing startup on ``no such column``."""
    for statement in FORMERLY_LAZY_OBJECTS:
        conn.execute(statement)
    columns = job_history_columns(conn)
    if "workspace_id" in columns:
        for statement in JOB_HISTORY_WORKSPACE_OBJECTS:
            conn.execute(statement)
    if "parent_job_id" in columns:
        # Older catalogs gain the column in migration 31, which creates
        # the index after its ``ALTER``.
        conn.execute(JOB_HISTORY_PARENT_INDEX)



# ``keeper_photo_id`` and ``comparison`` make a reject relational: the photo
# kept instead of this one and the measurement that decided it (JSON: basis,
# measurement name, the two values). ``keeper_photo_id`` is deliberately not
# a foreign key: a keeper deleted later must stay recorded, so the orphan
# check (``PhotoReviewRepository.orphaned_rejections``) can resurface a
# reject whose justification is gone. ``photos`` ids are reused (no
# AUTOINCREMENT), so the deletion is stamped in ``keeper_deleted_at`` rather
# than inferred from a missing row, and every keeper join requires it NULL.
CURRENT_FLAG_ATTRIBUTION_OBJECTS = (
    """CREATE TABLE IF NOT EXISTS current_flag_attribution (
        photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
        workspace_id INTEGER REFERENCES catalog_settings(id) ON DELETE SET NULL,
        flag TEXT NOT NULL,
        source TEXT,
        reason TEXT,
        description TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now')),
        keeper_photo_id INTEGER,
        comparison TEXT,
        keeper_deleted_at TEXT
    )""",
    """CREATE TRIGGER IF NOT EXISTS invalidate_current_flag_attribution
    AFTER UPDATE OF flag ON photos
    BEGIN
        DELETE FROM current_flag_attribution WHERE photo_id = NEW.id;
    END""",
    """CREATE TABLE IF NOT EXISTS flag_attribution_history (
        edit_id INTEGER NOT NULL REFERENCES edit_history(id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        old_state TEXT,
        new_state TEXT,
        PRIMARY KEY (edit_id, photo_id)
    )""",
)


def create_current_flag_attribution(conn):
    """Legacy flags stay unattributed; every subsequent flag write invalidates its note."""
    for statement in CURRENT_FLAG_ATTRIBUTION_OBJECTS:
        conn.execute(statement)


def create_detection_evidence_reviews(conn):
    """Workspace-local subject assessments, independent of species and flags."""
    conn.execute("""CREATE TABLE IF NOT EXISTS detection_evidence_reviews (
        detection_id INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
        workspace_id INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
        decision TEXT NOT NULL CHECK(decision IN ('unreviewed', 'not_enough_evidence', 'invalid_subject', 'subject_valid')),
        revision INTEGER NOT NULL DEFAULT 1,
        updated_at TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (detection_id, workspace_id)
    )""")


def create_import_reviews(conn):
    """Review scope and work reports survive changes to the originating collection."""
    conn.execute("""CREATE TABLE IF NOT EXISTS import_reviews (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        workspace_id INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
        run_key TEXT NOT NULL, scope TEXT NOT NULL, photo_count INTEGER NOT NULL,
        app_version TEXT NOT NULL, build_commit TEXT, started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(workspace_id, run_key)
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS import_review_recent ON import_reviews(workspace_id, id)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS import_review_members (
        review_id INTEGER NOT NULL REFERENCES import_reviews(id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        library INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(review_id, photo_id)
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS import_review_photo ON import_review_members(photo_id)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS import_review_reports (
        review_id INTEGER NOT NULL REFERENCES import_reviews(id) ON DELETE CASCADE,
        revision INTEGER NOT NULL, request_id TEXT NOT NULL, digest TEXT NOT NULL,
        task TEXT NOT NULL, actor TEXT NOT NULL, activity TEXT NOT NULL,
        recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(review_id, revision), UNIQUE(review_id, request_id)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS import_review_events (
        review_id INTEGER NOT NULL, revision INTEGER NOT NULL, photo_id INTEGER NOT NULL,
        PRIMARY KEY(review_id, revision, photo_id),
        FOREIGN KEY(review_id, revision) REFERENCES import_review_reports(review_id, revision) ON DELETE CASCADE
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS import_review_by_photo
                    ON import_review_events(review_id, photo_id, revision)""")


def create_import_review_journal(conn):
    """Frozen proposals, policy choices and verification receipts are local to one review."""
    conn.execute("""CREATE TABLE IF NOT EXISTS import_review_journal (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        review_id INTEGER NOT NULL REFERENCES import_reviews(id) ON DELETE CASCADE,
        action TEXT NOT NULL, event TEXT NOT NULL, token TEXT NOT NULL, payload TEXT NOT NULL,
        recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(review_id, event, token)
    )""")


def create_import_review_checks(conn):
    """Fingerprints of the catalog when a decision was reported."""
    conn.execute("""CREATE TABLE IF NOT EXISTS import_review_checks (
        review_id INTEGER NOT NULL, revision INTEGER NOT NULL, photo_id INTEGER NOT NULL,
        decision TEXT NOT NULL, location TEXT NOT NULL,
        PRIMARY KEY(review_id, revision, photo_id),
        FOREIGN KEY(review_id, revision, photo_id)
            REFERENCES import_review_events(review_id, revision, photo_id) ON DELETE CASCADE
    )""")


def create_origin_tables(conn) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS library_origins (
        id INTEGER PRIMARY KEY, name TEXT NOT NULL, settings TEXT NOT NULL
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_origin_members (
        origin INTEGER REFERENCES library_origins(id), photo_id INTEGER REFERENCES photos(id) ON DELETE CASCADE,
        PRIMARY KEY(origin,photo_id)
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_history (
        kind TEXT NOT NULL, original_id INTEGER NOT NULL, origin INTEGER NOT NULL, record TEXT NOT NULL,
        PRIMARY KEY(kind,original_id,origin)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_conflicts (
        kind TEXT NOT NULL, item TEXT NOT NULL, alternatives TEXT NOT NULL, resolved INTEGER,
        PRIMARY KEY(kind,item)
    )""")


def create_library_sources(conn):
    """Keep discovery policy separate from visibility. No disk access on upgrade."""
    conn.execute("""CREATE TABLE IF NOT EXISTS library_sources (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        path TEXT NOT NULL UNIQUE, identity TEXT NOT NULL,
        mode TEXT NOT NULL CHECK (mode IN ('auto','review','paused')),
        recursive INTEGER NOT NULL, exclusions TEXT NOT NULL, process_id INTEGER,
        revision INTEGER NOT NULL DEFAULT 1,
        checked REAL, status TEXT, job TEXT
    )""")
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='library_previous_sites'").fetchone():
        conn.execute("""CREATE TABLE library_previous_sites (
            origin INTEGER PRIMARY KEY, destination TEXT NOT NULL, settings TEXT NOT NULL
        )""")
        from repositories.catalog_upgrade import remember_previous_sites
        remember_previous_sites(conn)
    conn.execute("""CREATE TABLE IF NOT EXISTS library_reviews (
        collection_id INTEGER PRIMARY KEY REFERENCES collections(id) ON DELETE CASCADE,
        token TEXT NOT NULL UNIQUE
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_review_members (
        collection_id INTEGER REFERENCES library_reviews(collection_id) ON DELETE CASCADE,
        photo_id INTEGER REFERENCES photos(id) ON DELETE CASCADE,
        PRIMARY KEY(collection_id, photo_id)
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS library_review_photo ON library_review_members(photo_id)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_outputs (path TEXT PRIMARY KEY)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_sites (
        destination TEXT PRIMARY KEY, source TEXT NOT NULL, settings TEXT NOT NULL,
        updated REAL NOT NULL
    )""")
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if {"folders", "library_views"} <= tables:
        conn.execute("""CREATE TRIGGER IF NOT EXISTS invalidate_library_branches BEFORE DELETE ON folders
            BEGIN
                UPDATE library_views SET definition=json_set(definition, '$.choices.folders.id', NULL),
                    revision=revision+1 WHERE
                    OLD.id IN (SELECT value FROM json_each(definition, '$.choices.folders.exclude')) OR
                    (json_type(definition, '$.choices.folders.id')='array' AND
                     OLD.id IN (SELECT value FROM json_each(definition, '$.choices.folders.id')));
            END""")
    # A folder grants its current contents. An individual import never grants siblings.
    # Until the classic tools retire, mirror their writes in the same transaction.
    for kind, column, target in (("folders", "folder_id", "folders"), ("photos", "photo_id", "photos")):
        legacy = f"workspace_{kind}"
        table = f"library_{kind}"
        conn.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
            {column} INTEGER PRIMARY KEY REFERENCES {target}(id) ON DELETE CASCADE,
            independent INTEGER NOT NULL DEFAULT 0
        )""")
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (legacy,)).fetchone():
            continue
        if conn.execute("SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=?",
                        (f"{table}_added",)).fetchone():
            continue
        conn.execute(f"INSERT OR IGNORE INTO {table}({column}) SELECT {column} FROM {legacy} WHERE {column} IS NOT NULL")
        add = f"""INSERT INTO {table}({column}) SELECT NEW.{column} WHERE NEW.{column} IS NOT NULL
                  ON CONFLICT({column}) DO NOTHING;"""
        remove = f"""DELETE FROM {table} WHERE {column}=OLD.{column} AND independent=0
                    AND NOT EXISTS (SELECT 1 FROM {legacy} WHERE {column}=OLD.{column});"""
        for event, name, sql in (("INSERT", "added", add), ("DELETE", "removed", remove),
                                 (f"UPDATE OF {column}", "changed", remove + add)):
            conn.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_{name} AFTER {event} ON {legacy} BEGIN {sql} END")
    conn.execute("""CREATE VIEW IF NOT EXISTS library_visible_folders AS
        WITH RECURSIVE tree(folder_id) AS (
            SELECT folder_id FROM library_folders UNION
            SELECT p.folder_id FROM library_photos l JOIN photos p ON p.id=l.photo_id UNION
            SELECT f.parent_id FROM folders f JOIN tree t ON t.folder_id=f.id WHERE f.parent_id IS NOT NULL
        ) SELECT folder_id FROM tree""")


def create_library_transition(conn):
    """One checkpoint per pre-upgrade workspace. The source remains intact."""
    conn.execute("""CREATE TABLE IF NOT EXISTS library_transition (
        workspace_id INTEGER PRIMARY KEY,
        outcome TEXT NOT NULL DEFAULT 'pending',
        definition TEXT,
        view_id INTEGER
    )""")


def create_library_views(conn):
    """Saved views are catalog objects, independent of workspace lifetimes."""
    conn.execute("""CREATE TABLE IF NOT EXISTS library_views (
        id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, definition TEXT NOT NULL,
        revision INTEGER NOT NULL DEFAULT 1, created REAL NOT NULL, updated REAL NOT NULL,
        deleted REAL, pin_order INTEGER, group_name TEXT, snapshot INTEGER NOT NULL DEFAULT 0
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_snapshot_members (
        view_id INTEGER NOT NULL REFERENCES library_views(id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        PRIMARY KEY(view_id, photo_id)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_manifests (
        token TEXT PRIMARY KEY, created REAL NOT NULL, owner INTEGER,
        definition TEXT NOT NULL, settings TEXT NOT NULL, digest TEXT NOT NULL,
        action TEXT NOT NULL, consumed REAL, preflight TEXT
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_targets (
        token TEXT NOT NULL REFERENCES library_manifests(token) ON DELETE CASCADE,
        position INTEGER NOT NULL, photo_id INTEGER NOT NULL, state TEXT NOT NULL,
        PRIMARY KEY(token, position), UNIQUE(token, photo_id)
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS library_snapshot_photo ON library_snapshot_members(photo_id)""")
    conn.execute("""CREATE INDEX IF NOT EXISTS library_target_photo ON library_targets(photo_id)""")
    # Some migrations also run on partial catalogs. Install dependent
    # triggers only once their target tables exist.
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "folders" in tables:
        conn.execute("""CREATE TRIGGER IF NOT EXISTS invalidate_library_folder BEFORE DELETE ON folders
        BEGIN
          UPDATE library_views SET definition=json_set(definition, '$.choices.folders.id', NULL),
              revision=revision+1 WHERE json_extract(definition, '$.choices.folders.id')=OLD.id;
        END""")
    if "photos" in tables:
        conn.execute("""CREATE TRIGGER IF NOT EXISTS invalidate_library_target BEFORE DELETE ON photos
        BEGIN
          UPDATE library_targets SET state='removed' WHERE photo_id=OLD.id;
        END""")
    if "db_meta" in tables:
        conn.execute("""INSERT OR IGNORE INTO db_meta(key, value)
                    VALUES ('library_id', lower(hex(randomblob(16))))""")


def create_identified_regions(conn):
    """Regions with their own saved decisions, independent of the species name.

    As in subject_identifications.subjects, a replacement detection inherits
    a reviewed observation only at the exact same box on the same frame.
    """
    conn.execute("""CREATE VIEW IF NOT EXISTS identified_regions AS
        SELECT d.id AS detection_id FROM detections d
        WHERE EXISTS (SELECT 1 FROM photo_keywords pk WHERE pk.photo_id = d.photo_id
                   AND CASE WHEN json_valid(pk.species_provenance)
                       THEN json_extract(pk.species_provenance, '$.detection_id') = d.id END)
        OR EXISTS (SELECT 1 FROM subject_observations obs
                   JOIN subject_identifications ident ON ident.observation_id = obs.id
                   WHERE obs.photo_id = d.photo_id AND obs.frame_id = d.frame_id
                     AND ident.status != 'unreviewed'
                     AND CASE WHEN json_valid(obs.box) THEN
                         json_extract(obs.box, '$.x') = d.box_x
                         AND json_extract(obs.box, '$.y') = d.box_y
                         AND json_extract(obs.box, '$.w') = d.box_w
                         AND json_extract(obs.box, '$.h') = d.box_h END)""")


def create_subject_observations(conn):
    """A reviewed region survives retirement of the detector output that suggested it."""
    conn.execute("""CREATE TABLE IF NOT EXISTS subject_observations (
        id TEXT PRIMARY KEY NOT NULL,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        original_detection_id INTEGER NOT NULL,
        frame_id TEXT NOT NULL,
        box TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now')),
        change_token TEXT NOT NULL,
        UNIQUE(photo_id, frame_id, box),
        UNIQUE(photo_id, id)
    )""")
    # Deferred so a photo deletion can drop its keywords before deleting the
    # photo. A surviving confirmation must still have its tag at commit.
    conn.execute("""CREATE TABLE IF NOT EXISTS subject_identifications (
        observation_id TEXT PRIMARY KEY NOT NULL,
        photo_id INTEGER NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('confirmed', 'tentative', 'unknown', 'unreviewed')),
        keyword_id INTEGER,
        revision TEXT NOT NULL,
        details TEXT NOT NULL,
        CHECK ((status = 'confirmed') = (keyword_id IS NOT NULL)),
        FOREIGN KEY (photo_id, observation_id) REFERENCES subject_observations(photo_id, id)
            ON DELETE CASCADE ON UPDATE CASCADE,
        FOREIGN KEY (photo_id, keyword_id) REFERENCES photo_keywords(photo_id, keyword_id)
            DEFERRABLE INITIALLY DEFERRED
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS idx_subject_identifications_keyword
        ON subject_identifications(keyword_id, photo_id)""")
    # Only rows created solely for subject confirmations have a marker.
    # A pre-existing or independently authored keyword has no marker.
    conn.execute("""CREATE TABLE IF NOT EXISTS subject_keyword_projections (
        photo_id INTEGER NOT NULL,
        keyword_id INTEGER NOT NULL,
        PRIMARY KEY (photo_id, keyword_id),
        FOREIGN KEY (photo_id, keyword_id) REFERENCES photo_keywords(photo_id, keyword_id)
            ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
    )""")


def create_assignment_reviews(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS assignment_reviews (
        id TEXT PRIMARY KEY,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        record TEXT NOT NULL
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assignment_reviews_photo ON assignment_reviews(photo_id)")


def create_identity_alternatives(conn):
    """Catalog-wide uncertainty follows the same identity scope as species tags."""
    conn.execute("""CREATE TABLE IF NOT EXISTS photo_identity_alternatives (
        photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
        group_id TEXT NOT NULL,
        candidates TEXT NOT NULL,
        reason TEXT NOT NULL,
        missing_evidence TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'unresolved' CHECK (status IN ('unresolved', 'resolved'))
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_identity_alternatives_group "
                 "ON photo_identity_alternatives(group_id)")


def create_subject_mask_reviews(conn):
    # Reviewer boxes can be replaced. Keep reviewed evidence with the photo.
    conn.execute("""CREATE TABLE IF NOT EXISTS subject_mask_reviews (
        id INTEGER PRIMARY KEY,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        detection_id INTEGER NOT NULL,
        source_key TEXT NOT NULL,
        mask_digest TEXT NOT NULL,
        verdict TEXT NOT NULL CHECK(verdict IN ('valid', 'invalid')),
        revision INTEGER NOT NULL DEFAULT 1,
        box TEXT NOT NULL,
        mask_png BLOB NOT NULL,
        UNIQUE(photo_id, detection_id, source_key, mask_digest)
    )""")


def create_subject_ranking_analysis(conn):
    """Independent comparison evidence never changes a photo's primary subject."""
    conn.execute("""CREATE TABLE IF NOT EXISTS subject_ranking_analysis (
        detection_id INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
        source_key TEXT NOT NULL,
        features TEXT NOT NULL,
        mask_png BLOB NOT NULL,
        PRIMARY KEY (detection_id, source_key)
    )""")


SET_ASIDE_MASK_COLUMNS = (
    ("set_aside_by", "INTEGER"),
    ("set_aside_reason", "TEXT"),
    ("set_aside_active", "INTEGER NOT NULL DEFAULT 0"),
    ("set_aside_embedding", "BLOB"),
    ("set_aside_embedding_variant", "TEXT"),
)

# The per-detection analysis caches a migration may stop trusting, each with
# the table that keeps its rows afterwards. A ``set_aside_*`` table has its
# source's columns plus who set the row aside and why; nothing reads it but a
# recovery, and its rows leave with their detection.
SET_ASIDE_TABLES = {
    "detection_subjects": "set_aside_detection_subjects",
    "subject_raw_analysis": "set_aside_subject_raw_analysis",
    "subject_ranking_analysis": "set_aside_subject_ranking_analysis",
}

_SET_ASIDE_COLUMNS = """set_aside_by INTEGER NOT NULL,
        set_aside_reason TEXT NOT NULL,
        set_aside_at TEXT NOT NULL DEFAULT (datetime('now'))"""


def create_set_aside_analysis(conn):
    """Where a migration puts analysis rows it stops trusting, instead of deleting them."""
    conn.execute(f"""CREATE TABLE IF NOT EXISTS set_aside_detection_subjects (
        detection_id INTEGER PRIMARY KEY REFERENCES detections(id) ON DELETE CASCADE,
        source_key TEXT NOT NULL,
        crop TEXT NOT NULL,
        quality_score REAL NOT NULL,
        exposure_ev REAL NOT NULL,
        features TEXT NOT NULL,
        {_SET_ASIDE_COLUMNS}
    )""")
    conn.execute(f"""CREATE TABLE IF NOT EXISTS set_aside_subject_raw_analysis (
        detection_id INTEGER PRIMARY KEY REFERENCES detections(id) ON DELETE CASCADE,
        recipe TEXT NOT NULL,
        report_json TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        {_SET_ASIDE_COLUMNS}
    )""")
    conn.execute(f"""CREATE TABLE IF NOT EXISTS set_aside_subject_ranking_analysis (
        detection_id INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
        source_key TEXT NOT NULL,
        features TEXT NOT NULL,
        mask_png BLOB NOT NULL,
        {_SET_ASIDE_COLUMNS},
        PRIMARY KEY (detection_id, source_key)
    )""")


def create_same_shot_reviews(conn):
    """Library-wide review notes, independent of photo flags and file cleanup."""
    conn.execute("""CREATE TABLE IF NOT EXISTS same_shot_reviews (
        group_key TEXT PRIMARY KEY,
        review_key TEXT NOT NULL,
        decision TEXT NOT NULL CHECK(decision IN ('reviewed', 'keep_all')),
        updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    )""")


def create_photo_metadata_index(conn):
    """Keep the search fields together, in photo order, away from EXIF and embeddings."""
    from metadata_search import PHOTO_COLUMNS

    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='photos'").fetchone():
        return
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS idx_photos_metadata ON photos(id, {', '.join(PHOTO_COLUMNS)})"
    )


def create_cull_coverage_index(conn):
    """Keep two presence bits for analyzed photos, without copying mask paths."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='photos'").fetchone():
        return
    conn.execute("""CREATE INDEX IF NOT EXISTS idx_photos_cull_coverage
        ON photos(folder_id, mask_path IS NOT NULL, quality_score IS NOT NULL)
        WHERE mask_path IS NOT NULL OR quality_score IS NOT NULL""")


def create_photo_exports(conn):
    """One finished file per record, independent of job retention and preset edits."""
    conn.execute("""CREATE TABLE IF NOT EXISTS photo_exports (
        id TEXT PRIMARY KEY NOT NULL,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        exported_at TEXT NOT NULL,
        path TEXT NOT NULL,
        details TEXT NOT NULL
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_photo_exports_photo ON photo_exports(photo_id, exported_at DESC)")


def create_publications(conn):
    """One outcome per image in a site build or an iNaturalist observation."""
    conn.execute("""CREATE TABLE IF NOT EXISTS publications (
        operation TEXT NOT NULL,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        created_at TEXT NOT NULL,
        destination TEXT NOT NULL,
        status TEXT NOT NULL,
        position INTEGER NOT NULL,
        details TEXT NOT NULL,
        PRIMARY KEY (operation, photo_id)
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_publications_photo ON publications(photo_id, created_at DESC)")


def create_capture_time_history(conn):
    """A verified correction records the specific file, including a paired JPEG."""
    conn.execute("""CREATE TABLE IF NOT EXISTS capture_time_history (
        id INTEGER PRIMARY KEY,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        changed_at TEXT NOT NULL,
        filename TEXT NOT NULL,
        before_time TEXT NOT NULL,
        before_offset TEXT,
        after_time TEXT NOT NULL,
        after_offset TEXT,
        before_hash TEXT NOT NULL,
        after_hash TEXT NOT NULL
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS capture_time_history_photo
        ON capture_time_history(photo_id, id DESC)""")


def create_audit_reports(conn):
    """Completed checks, kept separate from frequently polled job summaries."""
    conn.execute("""CREATE TABLE IF NOT EXISTS audit_reports (
        workspace_id INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
        review TEXT REFERENCES library_reviews(token) ON DELETE CASCADE,
        job_id TEXT NOT NULL,
        check_name TEXT NOT NULL,
        ran_at TEXT NOT NULL,
        problem_count INTEGER NOT NULL,
        payload BLOB NOT NULL,
        version INTEGER,
        PRIMARY KEY(job_id, check_name)
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS audit_report_scope
        ON audit_reports(workspace_id, review, ran_at DESC)""")


def create_photo_audit_coverage(conn):
    """Unversioned batch dates from older catalogs. Kept as history only."""
    conn.execute("""CREATE TABLE IF NOT EXISTS photo_audit_coverage (
        photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
        ran_at TEXT NOT NULL
    )""")


# An evidence revision belongs to a photo for file checks, a folder for GPS
# sequences, or the catalog for checks that compare across folders. Only
# increment existing counters. An unaudited catalog needs no change log.
def _audit_inputs():
    yield "photos", ("folder_id", "filename"), ("files", "gps", "clocks", "subjects"), True
    yield "photos", ("file_size", "file_mtime", "companion_path"), ("files",), False
    # Camera Clocks saves these in each correction's repair token.
    yield "photos", ("file_mtime", "file_hash"), ("clocks",), False
    yield "photos", ("xmp_mtime", "xmp_import_pending"), ("drift",), False
    yield "photos", ("exif_data", "timestamp", "latitude", "longitude", "camera_model", "camera_make"), (
        "gps", "clocks"), False
    yield "photos", ("quality_score", "active_mask_variant", "wildlife_excluded", "mask_path", "flag"), ("subjects",), False
    yield "folders", ("path", "status"), ("folder", "gps", "clocks", "subjects"), False
    yield "reviewed_gps", (), ("gps", "clocks"), True
    yield "photo_keywords", ("photo_id", "keyword_id", "source"), ("drift",), True
    yield "keywords", ("name",), ("keyword_names",), False
    yield "keywords", ("type", "latitude", "longitude", "name"), ("clocks",), False
    yield "keywords", ("name", "type", "is_species", "taxon_id", "parent_id"), ("subjects",), False
    for table in ("workspace_photos", "workspace_folders", "library_photos", "library_folders"):
        yield table, (), ("gps", "clocks", "subjects"), True
    for table in ("detections", "predictions", "prediction_review", "detection_subjects", "photo_subject_state",
                  "photo_masks", "photo_subject_choices", "classifier_match_scores", "subject_focus",
                  "subject_candidates", "detection_evidence_reviews", "location_picks", "taxa"):
        yield table, (), ("subjects",), True


def _audit_scopes(table, rows):
    """Changes outside a fixed review cannot change its comparisons."""
    if table in ("keywords", "taxa"):
        return ""
    if table in ("folders", "workspace_folders", "library_folders"):
        column = "id" if table == "folders" else "folder_id"
        folders = ",".join(f"{row}.{column}" for row in rows)
        photos = f"SELECT id FROM photos WHERE folder_id IN ({folders})"
    else:
        if table == "photos":
            key = "{row}.id"
        elif table == "prediction_review":
            key = """(SELECT d.photo_id FROM predictions pr JOIN detections d ON d.id=pr.detection_id
                      WHERE pr.id={row}.prediction_id)"""
        elif table in ("predictions", "detection_subjects", "classifier_match_scores",
                       "subject_focus", "subject_candidates", "detection_evidence_reviews"):
            key = _DETECTION_PHOTO
        else:
            key = "{row}.photo_id"
        photos = ",".join(key.format(row=r) for r in rows)
    return f""" AND (scope='' OR scope IN (
        SELECT r.token FROM library_review_members m JOIN library_reviews r ON r.collection_id=m.collection_id
        WHERE m.photo_id IN ({photos})))"""


def _audit_revision_sql(table, kind, rows):
    if kind == "keyword_names":
        return """UPDATE audit_evidence SET revision=revision+1 WHERE kind='drift'
            AND target IN (SELECT photo_id FROM photo_keywords WHERE keyword_id=OLD.id);"""
    if kind in ("subjects", "clocks"):
        key = "0"
    elif kind in ("gps", "folder"):
        if table == "folders":
            key = "{r}.id"
        elif table in ("reviewed_gps", "workspace_photos", "library_photos"):
            key = "(SELECT folder_id FROM photos WHERE id={r}.photo_id)"
        else:
            key = "{r}.folder_id"
    else:
        key = "{r}.id" if table == "photos" else "{r}.photo_id"
    targets = ",".join(dict.fromkeys(key.format(r=r) for r in rows))
    scope = _audit_scopes(table, rows) if kind in ("subjects", "gps", "clocks") else ""
    return f"UPDATE audit_evidence SET revision=revision+1 WHERE kind='{kind}' AND target IN ({targets}){scope};"


def _audit_changed(table, columns, kinds):
    changed = " OR ".join(f"OLD.{c} IS NOT NEW.{c}" for c in columns)
    if table == "keywords" and kinds == ("clocks",):
        return f"(OLD.type='location' OR NEW.type='location') AND ({changed})"
    if table == "keywords" and kinds == ("subjects",):
        return f"(OLD.is_species OR NEW.is_species OR OLD.type='taxonomy' OR NEW.type='taxonomy') AND ({changed})"
    return changed


def _create_audit_triggers(conn):
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not {"library_reviews", "library_review_members", "photos"} <= tables:
        return
    for table, columns, kinds, membership in _audit_inputs():
        if table not in tables:
            continue
        for event in (("INSERT", "UPDATE", "DELETE") if membership else ("UPDATE",)):
            rows = {"INSERT": ("NEW",), "DELETE": ("OLD",), "UPDATE": ("OLD", "NEW")}[event]
            timing, when = event, ""
            if event == "UPDATE" and columns:
                timing += " OF " + ",".join(columns)
                when = " WHEN " + _audit_changed(table, columns, kinds)
            body = [_audit_revision_sql(table, kind, rows) for kind in kinds]
            if table == "photo_keywords":
                for kind, condition in (("clocks", "type='location'"), ("subjects", "is_species OR type='taxonomy'")):
                    keys = ",".join(f"{r}.keyword_id" for r in rows)
                    body.append(f"""UPDATE audit_evidence SET revision=revision+1 WHERE kind='{kind}' AND target=0
                        AND EXISTS (SELECT 1 FROM keywords WHERE id IN ({keys}) AND ({condition}))
                        {_audit_scopes(table, rows)};""")
            name = f"trg_audit_{table}_{columns[0] if columns else 'row'}_{event.lower()}"
            # Follow the old membership before foreign-key cascades remove it.
            phase = "BEFORE" if event == "DELETE" else "AFTER"
            conn.execute(f"""CREATE TRIGGER IF NOT EXISTS {name} {phase} {timing} ON {table}{when}
                BEGIN {' '.join(body)} END""")
    if "collections" in tables:
        for event, rows in (("INSERT", ("NEW",)), ("UPDATE", ("NEW", "OLD")), ("DELETE", ("OLD",))):
            when = " OR ".join(f"{r}.name='Subject audit references'" for r in rows)
            conn.execute(f"""CREATE TRIGGER IF NOT EXISTS trg_audit_references_{event.lower()}
                AFTER {event} ON collections WHEN {when} BEGIN
                UPDATE audit_evidence SET revision=revision+1 WHERE kind='subjects' AND target=0;
                END""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS trg_audit_review_removed BEFORE DELETE ON library_reviews
        BEGIN UPDATE audit_evidence SET revision=revision+1 WHERE scope=OLD.token; END""")


def create_versioned_audits(conn):
    """Keep the latest completed check per photo and review independently of job history."""
    conn.execute("""CREATE TABLE IF NOT EXISTS audit_evidence (
        kind TEXT NOT NULL, target INTEGER NOT NULL, scope TEXT NOT NULL DEFAULT '',
        revision INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(kind, target, scope)
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TABLE IF NOT EXISTS photo_audit_checks (
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        scope TEXT NOT NULL, check_name TEXT NOT NULL, version INTEGER NOT NULL,
        ran_at TEXT NOT NULL, evidence BLOB NOT NULL, settings TEXT,
        PRIMARY KEY(photo_id, scope, check_name)
    ) WITHOUT ROWID""")
    _create_audit_triggers(conn)


def create_library_review_sources(conn):
    """The view each fixed review set was made from, and when.

    Rows are keyed by the review's random token and carry no foreign key: a
    collection id can be reused after a delete, while a token never is. A row
    whose review is gone matches nothing and is removed at the next save.
    """
    conn.execute("""CREATE TABLE IF NOT EXISTS library_review_sources (
        token TEXT PRIMARY KEY NOT NULL,
        source TEXT,
        created REAL NOT NULL
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS library_review_source ON library_review_sources(source)")


def create_photo_versions(conn):
    """Version identities belong to a source photo, never to a second file."""
    conn.execute("""CREATE TABLE IF NOT EXISTS photo_versions (
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        id TEXT NOT NULL,
        value_json TEXT NOT NULL,
        PRIMARY KEY (photo_id, id)
    )""")


def create_species_choices(conn):
    """A species' highlights compared: one choice about a photo, the photos
    it was placed ahead of (losers) and the ones it was placed behind
    (winners)."""
    conn.execute("""CREATE TABLE IF NOT EXISTS species_choices (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        species TEXT NOT NULL,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        source TEXT,
        reason TEXT,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS species_choice_losers (
        choice_id INTEGER NOT NULL REFERENCES species_choices(id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        PRIMARY KEY (choice_id, photo_id)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS species_choice_winners (
        choice_id INTEGER NOT NULL REFERENCES species_choices(id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        PRIMARY KEY (choice_id, photo_id)
    )""")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_species_choice_winners_photo "
        "ON species_choice_winners(photo_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_species_choices_species "
        "ON species_choices(species, photo_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_species_choices_photo "
        "ON species_choices(photo_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_species_choice_losers_photo "
        "ON species_choice_losers(photo_id)"
    )


def create_subject_focus(conn):
    conn.execute("CREATE INDEX IF NOT EXISTS idx_photos_burst_capture ON photos(folder_id, burst_id, timestamp)")
    conn.execute("""CREATE TABLE IF NOT EXISTS subject_focus (
        detection_id INTEGER PRIMARY KEY REFERENCES detections(id) ON DELETE CASCADE,
        af INTEGER NOT NULL,
        sharp INTEGER NOT NULL,
        continuity INTEGER NOT NULL
    )""")


def create_subject_candidates(conn):
    """Person, vehicle and faint animal regions examined by a classifier.

    One row per check (``candidate_subjects``): a region under one
    classifier model and label set, with the detector's own category, the
    classifier evidence, and whether that check kept the region as an animal
    subject. A region is kept when any of its checks kept it; its
    ``detections.category`` then reads ``animal``, and these rows are the
    record of the original category and any faint-region probability.
    ``background_score`` and ``background_prompt`` hold what the best species
    was compared with: the best background prompt under a species list, the
    best label that is not a land vertebrate in Tree of Life mode.
    """
    conn.execute("""CREATE TABLE IF NOT EXISTS subject_candidates (
        detection_id INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
        classifier_model TEXT NOT NULL,
        labels_fingerprint TEXT NOT NULL,
        detector_category TEXT NOT NULL,
        top_species TEXT,
        max_match_score REAL,
        background_score REAL,
        background_prompt TEXT,
        faint_score REAL,
        faint_class TEXT,
        promoted INTEGER NOT NULL DEFAULT 0,
        checked_at TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (detection_id, classifier_model, labels_fingerprint)
    )""")


def create_reviewed_gps(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS reviewed_gps (
        photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
        latitude REAL NOT NULL, longitude REAL NOT NULL, evidence TEXT NOT NULL
    )""")


def create_archive_plans(conn):
    """Keep receipts in the same transaction and backup as the photo paths."""
    conn.execute("""CREATE TABLE IF NOT EXISTS archive_plans (
        id TEXT PRIMARY KEY,
        workspace INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
        created REAL NOT NULL, options TEXT NOT NULL, summary TEXT NOT NULL,
        state TEXT NOT NULL, parent TEXT, job_id TEXT
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS archive_items (
        plan TEXT NOT NULL REFERENCES archive_plans(id) ON DELETE CASCADE,
        photo INTEGER NOT NULL, source TEXT NOT NULL, target TEXT NOT NULL,
        status TEXT NOT NULL, record TEXT NOT NULL, completed TEXT,
        PRIMARY KEY (plan, photo)
    )""")
    conn.execute("""CREATE INDEX IF NOT EXISTS archive_plan_status
                    ON archive_items(plan, status, photo)""")


def create_analysis_moves(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS analysis_moves (
        photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
        destination TEXT NOT NULL,
        attempt TEXT NOT NULL,
        confirmed INTEGER NOT NULL DEFAULT 0,
        ancestors TEXT NOT NULL,
        pin TEXT,
        sha256 TEXT,
        byte_count INTEGER NOT NULL,
        CHECK ((pin IS NULL) != (sha256 IS NULL))
    )""")


def create_videos(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS videos (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        workspace_id INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
        path TEXT NOT NULL,
        digest TEXT NOT NULL,
        size INTEGER NOT NULL,
        modified_ns INTEGER NOT NULL,
        metadata TEXT NOT NULL,
        review TEXT NOT NULL,
        analysis TEXT,
        UNIQUE(workspace_id, path)
    )""")


def create_video_sightings(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS video_sightings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        video_id INTEGER NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
        digest TEXT NOT NULL,
        offset_us INTEGER NOT NULL CHECK(offset_us >= 0),
        species TEXT NOT NULL,
        species_key TEXT NOT NULL,
        UNIQUE(video_id, digest, offset_us, species_key)
    )""")


def create_edit_suggestions(conn):
    # One suggested edit per photo and what the user decided about it. An
    # ``open`` or ``none`` row is recomputed when ``fingerprint`` no longer
    # matches the catalog; an ``accepted`` or ``dismissed`` row is the user's
    # decision and is never recomputed. ``adjustments`` is a normalized edit
    # recipe without a crop; ``crop`` is the optional framing beside it.
    conn.execute("""CREATE TABLE IF NOT EXISTS edit_suggestions (
        photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
        status TEXT NOT NULL CHECK(status IN ('open', 'none', 'accepted', 'dismissed')),
        revision TEXT NOT NULL,
        fingerprint TEXT NOT NULL,
        adjustments TEXT NOT NULL DEFAULT '{}',
        crop TEXT,
        crop_aspect TEXT,
        notes TEXT NOT NULL DEFAULT '[]',
        updated_at TEXT NOT NULL DEFAULT (datetime('now')),
        decided_at TEXT
    )""")


# What the stored Highlights ranking reads, as ``(table, columns, kind, key)``.
# A write to one of these tables marks the stored rankings: ``photo`` names
# the photo whose sections must be ranked again, ``species`` the species, and
# ``all`` marks every ranking stale. ``columns`` limits the UPDATE trigger to
# the columns the ranking reads (None: any column); ``key`` is the SQL for
# the photo id or species name, with ``{row}`` standing for NEW or OLD.
# A comparison marks its species, which is enough to refresh its whole
# order. The triggers also keep the compared photo IDs for compatibility.
# ``test_highlight_rankings.py`` fails when the ranking reads a table or
# column this list does not cover.
_DETECTION_PHOTO = "(SELECT d.photo_id FROM detections d WHERE d.id = {row}.detection_id)"
_CHOICE_SPECIES = "(SELECT c.species FROM species_choices c WHERE c.id = {row}.choice_id)"
_CHOICE_PHOTO = "(SELECT c.photo_id FROM species_choices c WHERE c.id = {row}.choice_id)"
_SEGMENTATION_SOURCE_COLUMNS = ("file_hash", "file_size", "file_mtime", "companion_path")
HIGHLIGHT_RANKING_INPUTS = (
    ("photos", (
        "folder_id", "filename", "extension", "timestamp", "camera_model", "width", "height",
        "rating", "flag", "thumb_path", "quality_score", "subject_sharpness",
        "subject_size", "sharpness", "phash_crop", "mask_path",
        "active_mask_variant", "subject_tenengrad", "bg_tenengrad",
        "crop_complete", "bg_separation", "subject_clip_high",
        "subject_clip_low", "subject_y_median", "noise_estimate",
        "eye_tenengrad", "eye_x", "eye_y", "eye_conf", "subject_detail",
        "subject_detail_px", "exif_data", "segmentation_miss", *_SEGMENTATION_SOURCE_COLUMNS,
    ), "photo", "{row}.id"),
    ("detections", None, "photo", "{row}.photo_id"),
    ("predictions", None, "photo", _DETECTION_PHOTO),
    ("prediction_review", None, "photo",
     "(SELECT d.photo_id FROM predictions pr JOIN detections d ON d.id = pr.detection_id"
     " WHERE pr.id = {row}.prediction_id)"),
    ("classifier_match_scores", None, "photo", _DETECTION_PHOTO),
    ("detection_evidence_reviews", ("detection_id", "decision", "workspace_id"), "photo", _DETECTION_PHOTO),
    ("subject_focus", None, "photo", _DETECTION_PHOTO),
    ("subject_candidates", ("detection_id", "classifier_model", "detector_category", "promoted"),
     "photo", _DETECTION_PHOTO),
    ("photo_subject_choices", None, "photo", "{row}.photo_id"),
    ("subject_observations", None, "photo", "{row}.photo_id"),
    ("subject_identifications", None, "photo", "{row}.photo_id"),
    ("photo_subject_state", ("photo_id", "detection_id"), "photo", "{row}.photo_id"),
    ("photo_masks", None, "photo", "{row}.photo_id"),
    ("photo_keywords", None, "photo", "{row}.photo_id"),
    ("photo_edit_recipes", None, "photo", "{row}.photo_id"),
    ("workspace_photos", None, "photo", "{row}.photo_id"),
    ("location_picks", None, "photo", "{row}.photo_id"),
    ("species_representatives", None, "species", "{row}.species"),
    ("species_choices", None, "comparison", ("{row}.species", ("{row}.photo_id",))),
    ("species_choice_winners", None, "comparison", (_CHOICE_SPECIES, ("{row}.photo_id", _CHOICE_PHOTO))),
    ("species_choice_losers", None, "comparison", (_CHOICE_SPECIES, ("{row}.photo_id", _CHOICE_PHOTO))),
    ("keywords", ("name", "is_species", "type", "taxon_id", "parent_id"), "all", None),
    ("taxa", ("rank", "parent_id"), "all", None),
    ("taxa_common_names", None, "all", None),
    ("folders", ("name", "path", "status", "parent_id"), "all", None),
    ("workspace_folders", None, "all", None),
    ("catalog_settings", ("config_overrides",), "all", None),
)
# For catalog_settings, only updates can invalidate an existing ranking.
_HIGHLIGHT_RANKING_EVENTS = {"catalog_settings": ("UPDATE",)}


_HIGHLIGHT_RANKING_LISTS = {
    "photo": ("highlight_ranking_dirty_photos", "photo_id"),
    "species": ("highlight_ranking_dirty_species", "species"),
    "compared": ("highlight_ranking_dirty_comparisons", "photo_id"),
}


def _highlight_ranking_mark(kind, key, row):
    if kind == "all":
        return "UPDATE highlight_rankings SET stale = 1 WHERE stale = 0;"
    if kind == "comparison":
        species, photos = key
        return "\n                    ".join([
            _highlight_ranking_mark("species", species, row),
            *(_highlight_ranking_mark("compared", photo, row) for photo in photos),
        ])
    table, column = _HIGHLIGHT_RANKING_LISTS[kind]
    value = key.format(row=row)
    # A ranking already marked stale is rebuilt whole, so it needs no list.
    # NOT EXISTS, not OR IGNORE: a conflict clause on the statement that
    # fires a trigger replaces the ones inside it, so under an
    # ``INSERT OR ABORT`` an ``OR IGNORE`` here would raise on a listed row.
    return (
        f"INSERT INTO {table} (workspace_id, {column}) "
        f"SELECT r.workspace_id, {value} FROM highlight_rankings r "
        f"WHERE r.stale = 0 AND {value} IS NOT NULL AND NOT EXISTS ("
        f"SELECT 1 FROM {table} listed "
        f"WHERE listed.workspace_id = r.workspace_id AND listed.{column} = {value});"
    )


def _mark_previous_neighbors():
    """Only a move, time/camera correction or deletion loses the old neighborhood.

    Other changes are expanded once, from the dirty photos at refresh time.
    """
    from repositories.repeated_background import neighbor_sql

    return f"""INSERT INTO highlight_ranking_dirty_photos (workspace_id, photo_id)
                    SELECT r.workspace_id, n.id FROM highlight_rankings r
                    CROSS JOIN photos n ON {neighbor_sql("OLD")}
                    WHERE r.stale = 0 AND NOT EXISTS (
                        SELECT 1 FROM highlight_ranking_dirty_photos listed
                        WHERE listed.workspace_id = r.workspace_id AND listed.photo_id = n.id);"""


def highlight_ranking_triggers():
    """``(name, sql)`` of every trigger that marks the stored rankings."""
    triggers = []
    for table, columns, kind, key in HIGHLIGHT_RANKING_INPUTS:
        for event in _HIGHLIGHT_RANKING_EVENTS.get(table, ("INSERT", "UPDATE", "DELETE")):
            rows = {"INSERT": ("NEW",), "UPDATE": ("OLD", "NEW"), "DELETE": ("OLD",)}[event]
            if kind == "all":
                rows = rows[:1]
            when = ""
            timing = event
            if event == "UPDATE" and columns:
                timing = "UPDATE OF " + ", ".join(columns)
                # Source metadata only affects ranking through a saved miss.
                changed = " OR ".join(
                    f"(NEW.segmentation_miss IS NOT NULL AND OLD.{c} IS NOT NEW.{c})"
                    if table == "photos" and c in _SEGMENTATION_SOURCE_COLUMNS
                    else f"OLD.{c} IS NOT NEW.{c}" for c in columns
                )
                when = f"\n                WHEN {changed}"
            body = "\n                    ".join(
                _highlight_ranking_mark(kind, key, row) for row in rows
            )
            name = f"trg_highlight_ranking_{table}_{event.lower()}"
            triggers.append((name, f"""CREATE TRIGGER IF NOT EXISTS {name}
                AFTER {timing} ON {table}{when}
                BEGIN
                    {body}
                END"""))
    for event in ("DELETE", "UPDATE OF timestamp, camera_model, folder_id"):
        name = "trg_highlight_ranking_previous_neighbors_" + event.split()[0].lower()
        changed = "" if event == "DELETE" else """
                  AND (OLD.timestamp IS NOT NEW.timestamp OR OLD.camera_model IS NOT NEW.camera_model
                       OR OLD.folder_id IS NOT NEW.folder_id)"""
        triggers.append((name, f"""CREATE TRIGGER IF NOT EXISTS {name}
                AFTER {event} ON photos
                WHEN OLD.camera_model != '' AND OLD.timestamp IS NOT NULL{changed}
                BEGIN
                    {_mark_previous_neighbors()}
                END"""))
    return triggers


def create_highlight_rankings(conn):
    # The workspace's Highlights ranking as last computed: one row per
    # workspace saying which filters it was ranked for and whether it still
    # matches the catalog, its sections and each section's photos in order.
    # A section is a species row, named by the species, or with ``other`` a
    # row under the species rows, named by its key (a pair of species a
    # classifier is between, the low-confidence guesses, the guesses set
    # aside, the photos with no guess). ``stale``
    # means it must be ranked again from nothing; otherwise the dirty tables
    # list what changed since: photos, species, and the photos named by a
    # comparison that was recorded or removed.
    # ``rebuild_token`` is set while a full ranking is being computed.
    conn.execute("""CREATE TABLE IF NOT EXISTS highlight_rankings (
        workspace_id INTEGER PRIMARY KEY REFERENCES catalog_settings(id) ON DELETE CASCADE,
        params TEXT NOT NULL,
        fingerprint TEXT NOT NULL,
        stale INTEGER NOT NULL DEFAULT 0,
        rebuild_token TEXT,
        summary TEXT NOT NULL DEFAULT '{}',
        ranked_at TEXT
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS highlight_ranking_sections (
        workspace_id INTEGER NOT NULL REFERENCES highlight_rankings(workspace_id) ON DELETE CASCADE,
        other INTEGER NOT NULL DEFAULT 0,
        section TEXT NOT NULL,
        summary TEXT NOT NULL,
        PRIMARY KEY (workspace_id, other, section)
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TABLE IF NOT EXISTS highlight_ranking_photos (
        workspace_id INTEGER NOT NULL REFERENCES highlight_rankings(workspace_id) ON DELETE CASCADE,
        other INTEGER NOT NULL DEFAULT 0,
        section TEXT NOT NULL,
        position INTEGER NOT NULL,
        photo_id INTEGER NOT NULL,
        card TEXT NOT NULL,
        PRIMARY KEY (workspace_id, other, section, position)
    ) WITHOUT ROWID""")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_highlight_ranking_photos_photo "
        "ON highlight_ranking_photos(workspace_id, photo_id)"
    )
    conn.execute("""CREATE TABLE IF NOT EXISTS highlight_ranking_dirty_photos (
        workspace_id INTEGER NOT NULL REFERENCES highlight_rankings(workspace_id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL,
        PRIMARY KEY (workspace_id, photo_id)
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TABLE IF NOT EXISTS highlight_ranking_dirty_species (
        workspace_id INTEGER NOT NULL REFERENCES highlight_rankings(workspace_id) ON DELETE CASCADE,
        species TEXT NOT NULL,
        PRIMARY KEY (workspace_id, species)
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TABLE IF NOT EXISTS highlight_ranking_dirty_comparisons (
        workspace_id INTEGER NOT NULL REFERENCES highlight_rankings(workspace_id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL,
        PRIMARY KEY (workspace_id, photo_id)
    ) WITHOUT ROWID""")
    create_highlight_ranking_triggers(conn)


def create_highlight_ranking_triggers(conn, *, replace=False):
    """Create the triggers of ``HIGHLIGHT_RANKING_INPUTS``.

    ``create_tables`` runs on an older catalog before its migrations do, when
    a watched column may not exist yet; nothing is created then, and the
    migration that adds the stored ranking creates the triggers once every
    earlier migration has run. A migration that changes the list passes
    ``replace`` so the catalog's triggers are dropped and written again.
    """
    for table, columns, _kind, _key in HIGHLIGHT_RANKING_INPUTS:
        present = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if not present or not set(columns or ()) <= present:
            return
    for name, sql in highlight_ranking_triggers():
        if replace:
            conn.execute(f"DROP TRIGGER IF EXISTS {name}")
        conn.execute(sql)


def create_location_checklists(conn):
    # What iNaturalist listed near one grid cell for one taxon group: a copy
    # of a network answer, catalog-wide, fetched again when it is old.
    # ``latitude``, ``longitude`` and ``radius_km`` are what the request
    # carried (the cell's center, never a photo's position). ``fetched_at``
    # is NULL until a complete answer arrives; ``error`` is the last
    # request's failure, so a failed request never reads as an empty list.
    conn.execute("""CREATE TABLE IF NOT EXISTS location_checklists (
        cell TEXT NOT NULL,
        taxon_group TEXT NOT NULL,
        latitude REAL NOT NULL,
        longitude REAL NOT NULL,
        radius_km INTEGER NOT NULL,
        species TEXT NOT NULL DEFAULT '[]',
        species_count INTEGER NOT NULL DEFAULT 0,
        fetched_at TEXT,
        attempted_at TEXT NOT NULL,
        error TEXT,
        PRIMARY KEY (cell, taxon_group)
    )""")


# What a location pick is decided from, beyond the stored lists: the
# predictions of its region, the review status of each (a rejected one is not
# a candidate and an accepted one settles the region), the photo's position
# (``LocationsRepository.effective_coordinates``: reviewed GPS, the photo's
# own pair, then a location keyword with coordinates) and the photo's species
# keywords (a photo the user tagged gets no pick). A write to any of them
# deletes the picks it could change, so a stored pick is never read against
# inputs newer than itself; the next Process run decides again.
# ``LOCATION_PICK_POSITION_COLUMNS`` names the columns the position is read
# from; ``test_location_picks.py`` fails when ``effective_coordinates`` reads
# one that is not listed.
LOCATION_PICK_POSITION_COLUMNS = {
    "photos": ("latitude", "longitude"),
    "reviewed_gps": ("photo_id", "latitude", "longitude"),
    "photo_keywords": ("photo_id", "keyword_id"),
    "keywords": ("latitude", "longitude", "type", "parent_id"),
}
_PICK_PREDICTION_COLUMNS = (
    "detection_id", "classifier_model", "labels_fingerprint", "species", "confidence",
    "scientific_name", "taxonomy_kingdom", "taxonomy_class", "created_at", "source_taxon_id",
)
_PICK_KEYWORD_COLUMNS = ("latitude", "longitude", "type", "parent_id", "is_species")
# A keyword that can change a pick: a location with coordinates (it can be
# the photo's position) or a species (the user's own identification).
_PICK_KEYWORD = (
    "(k.type = 'location' AND k.latitude IS NOT NULL AND k.longitude IS NOT NULL"
    " OR k.is_species = 1 OR k.type = 'taxonomy')"
)
_DECIDING_STATUSES = "('accepted', 'rejected')"


def _changed(columns):
    return " OR ".join(f"OLD.{column} IS NOT NEW.{column}" for column in columns)


def _pick_trigger(name, event, table, deletes, *, when=""):
    body = "\n                ".join(deletes)
    condition = f"\n            WHEN {when}" if when else ""
    return (f"trg_location_picks_{name}", f"""CREATE TRIGGER IF NOT EXISTS trg_location_picks_{name}
            AFTER {event} ON {table}{condition}
            BEGIN
                {body}
            END""")


def _pick_keyword_triggers():
    def photo(row):
        return f"DELETE FROM location_picks WHERE photo_id = {row}.photo_id;"

    def tagged(row):
        return f"EXISTS (SELECT 1 FROM keywords k WHERE k.id = {row}.keyword_id AND {_PICK_KEYWORD})"

    # A keyword is deleted only after the rows that tag photos with it
    # (``photo_keywords.keyword_id`` references it), and each of those rows
    # fires its own trigger while the keyword can still be read.
    of_keyword = (
        "DELETE FROM location_picks WHERE photo_id IN "
        "(SELECT pk.photo_id FROM photo_keywords pk WHERE pk.keyword_id = OLD.id);"
    )
    return [
        _pick_trigger("photo_keywords_insert", "INSERT", "photo_keywords", [photo("NEW")], when=tagged("NEW")),
        _pick_trigger("photo_keywords_delete", "DELETE", "photo_keywords", [photo("OLD")], when=tagged("OLD")),
        _pick_trigger(
            "photo_keywords_update", "UPDATE", "photo_keywords", [photo("OLD"), photo("NEW")],
            when=f"{tagged('OLD')} OR {tagged('NEW')}",
        ),
        _pick_trigger(
            "keywords_update", f"UPDATE OF {', '.join(_PICK_KEYWORD_COLUMNS)}", "keywords",
            [of_keyword], when=_changed(_PICK_KEYWORD_COLUMNS),
        ),
    ]


def location_pick_triggers():
    """``(name, sql)`` of every trigger that deletes the picks a write could change."""
    def region(row):
        return f"DELETE FROM location_picks WHERE detection_id = {row}.detection_id;"

    def reviewed(row):
        return (
            f"DELETE FROM location_picks WHERE workspace_id = {row}.workspace_id AND detection_id = "
            f"(SELECT pr.detection_id FROM predictions pr WHERE pr.id = {row}.prediction_id);"
        )

    def photo(row, column="photo_id"):
        return f"DELETE FROM location_picks WHERE photo_id = {row}.{column};"

    position = LOCATION_PICK_POSITION_COLUMNS["photos"]
    return [
        _pick_trigger("predictions_insert", "INSERT", "predictions", [region("NEW")]),
        _pick_trigger("predictions_delete", "DELETE", "predictions", [region("OLD")]),
        _pick_trigger(
            "predictions_update", f"UPDATE OF {', '.join(_PICK_PREDICTION_COLUMNS)}", "predictions",
            [region("OLD"), region("NEW")], when=_changed(_PICK_PREDICTION_COLUMNS),
        ),
        _pick_trigger(
            "prediction_review_insert", "INSERT", "prediction_review", [reviewed("NEW")],
            when=f"NEW.status IN {_DECIDING_STATUSES}",
        ),
        _pick_trigger(
            "prediction_review_delete", "DELETE", "prediction_review", [reviewed("OLD")],
            when=f"OLD.status IN {_DECIDING_STATUSES}",
        ),
        _pick_trigger(
            "prediction_review_update", "UPDATE OF status", "prediction_review", [reviewed("NEW")],
            when=(
                "OLD.status IS NOT NEW.status AND "
                f"(OLD.status IN {_DECIDING_STATUSES} OR NEW.status IN {_DECIDING_STATUSES})"
            ),
        ),
        _pick_trigger(
            "photos_update", f"UPDATE OF {', '.join(position)}", "photos",
            [photo("NEW", "id")], when=_changed(position),
        ),
        _pick_trigger("reviewed_gps_insert", "INSERT", "reviewed_gps", [photo("NEW")]),
        _pick_trigger("reviewed_gps_delete", "DELETE", "reviewed_gps", [photo("OLD")]),
        _pick_trigger("reviewed_gps_update", "UPDATE", "reviewed_gps", [photo("OLD"), photo("NEW")]),
        *_pick_keyword_triggers(),
    ]


def create_location_picks(conn):
    # Where the nearby-species lists decided between the classifier models of
    # one region: the library shows ``prediction_id`` (a species on the list
    # for the photo's grid cell) in place of ``displaced_prediction_id`` (the
    # higher-scored guess of another model, a species not on it). ``cell``
    # and ``taxon_group`` name the list it was decided from and ``min_score``
    # the score floor in force. Decided by a Process run from stored lists;
    # readers apply it only while the library's settings allow.
    conn.execute("""CREATE TABLE IF NOT EXISTS location_picks (
        workspace_id INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
        detection_id INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
        photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
        prediction_id INTEGER NOT NULL REFERENCES predictions(id) ON DELETE CASCADE,
        displaced_prediction_id INTEGER NOT NULL REFERENCES predictions(id) ON DELETE CASCADE,
        cell TEXT NOT NULL,
        taxon_group TEXT NOT NULL,
        min_score REAL NOT NULL,
        decided_at TEXT NOT NULL,
        PRIMARY KEY (workspace_id, detection_id)
    ) WITHOUT ROWID""")
    for name, columns in (
        ("detection", "detection_id"), ("photo", "photo_id"), ("prediction", "prediction_id"),
        ("displaced", "displaced_prediction_id"), ("cell", "cell, taxon_group"),
    ):
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_location_picks_{name} ON location_picks({columns})")
    create_location_pick_triggers(conn)


def create_location_pick_triggers(conn):
    """Create the triggers of ``location_pick_triggers``.

    ``create_tables`` runs on an older catalog before its migrations do, when
    a watched table or column may not exist yet; nothing is created then, and
    the migration that adds the picks creates them once every earlier
    migration has run.
    """
    watched = {
        "predictions": _PICK_PREDICTION_COLUMNS, "prediction_review": ("status", "workspace_id"),
        "photos": LOCATION_PICK_POSITION_COLUMNS["photos"], "reviewed_gps": ("photo_id",),
        "photo_keywords": ("photo_id", "keyword_id"), "keywords": _PICK_KEYWORD_COLUMNS,
        "location_picks": ("photo_id",),
    }
    for table, columns in watched.items():
        present = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if not set(columns) <= present:
            return
    for _name, sql in location_pick_triggers():
        conn.execute(sql)


def create_auxiliary_schema_objects(conn):
    """Shared auxiliary objects for fresh catalogs; migrations use the same DDL."""
    create_formerly_lazy_objects(conn)
    create_current_flag_attribution(conn)
    create_subject_ranking_analysis(conn)
    create_subject_mask_reviews(conn)
    create_identity_alternatives(conn)
    create_assignment_reviews(conn)
    create_subject_observations(conn)
    create_detection_evidence_reviews(conn)
    create_same_shot_reviews(conn)
    create_photo_versions(conn)
    create_photo_exports(conn)
    create_photo_metadata_index(conn)
    create_cull_coverage_index(conn)
    create_library_review_sources(conn)
    create_audit_reports(conn)
    create_photo_audit_coverage(conn)
    create_capture_time_history(conn)
    create_publications(conn)
    create_species_choices(conn)
    create_subject_candidates(conn)
    create_subject_focus(conn)
    create_reviewed_gps(conn)
    create_set_aside_analysis(conn)
    create_analysis_moves(conn)
    create_archive_plans(conn)
    create_videos(conn)
    create_video_sightings(conn)
    create_edit_suggestions(conn)
    create_location_checklists(conn)


class CanonicalSchema:
    def __init__(self, conn):
        self.conn = conn

    def create_tables(self):
        fresh = self.conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' LIMIT 1"
        ).fetchone() is None
        # Rename before creating dependent foreign keys. SQLite updates the
        # old references atomically. The startup snapshot precedes this step.
        if self.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspaces'").fetchone():
            self.conn.execute("ALTER TABLE workspaces RENAME TO catalog_settings")
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS folders (
                id          INTEGER PRIMARY KEY,
                path        TEXT UNIQUE,
                parent_id   INTEGER REFERENCES folders(id),
                name        TEXT,
                photo_count INTEGER DEFAULT 0,
                status      TEXT NOT NULL DEFAULT 'ok',
                partial_scan TEXT
            );

            CREATE TABLE IF NOT EXISTS photos (
                id                       INTEGER PRIMARY KEY,
                folder_id                INTEGER REFERENCES folders(id),
                filename                 TEXT,
                extension                TEXT,
                file_size                INTEGER,
                file_mtime               REAL,
                xmp_mtime                REAL,
                xmp_import_pending       INTEGER NOT NULL DEFAULT 0,
                timestamp                TEXT,
                width                    INTEGER,
                height                   INTEGER,
                rating                   INTEGER DEFAULT 0,
                flag                     TEXT DEFAULT 'none',
                thumb_path               TEXT,
                sharpness                REAL,
                detection_box            TEXT,
                detection_conf           REAL,
                subject_sharpness        REAL,
                subject_size             REAL,
                quality_score            REAL,
                latitude                 REAL,
                longitude                REAL,
                phash                    TEXT,
                mask_path                TEXT,
                dino_subject_embedding   BLOB,
                dino_global_embedding    BLOB,
                subject_tenengrad        REAL,
                bg_tenengrad             REAL,
                crop_complete            REAL,
                bg_separation            REAL,
                subject_clip_high        REAL,
                subject_clip_low         REAL,
                subject_y_median         REAL,
                phash_crop               TEXT,
                noise_estimate           REAL,
                dino_embedding_variant   TEXT,
                active_mask_variant      TEXT,
                focal_length             REAL,
                burst_id                 TEXT,
                file_hash                TEXT,
                companion_path           TEXT,
                exif_data                TEXT,
                working_copy_path        TEXT,
                working_copy_evicted_mtime REAL,
                working_copy_failed_at   TEXT,
                working_copy_failed_mtime REAL,
                working_copy_failed_source TEXT,
                last_move_source_folder_path TEXT,
                eye_x                    REAL,
                eye_y                    REAL,
                eye_conf                 REAL,
                eye_tenengrad            REAL,
                eye_kp_fingerprint       TEXT,
                miss_no_subject          INTEGER,
                miss_clipped             INTEGER,
                miss_oof                 INTEGER,
                miss_computed_at         TEXT,
                wildlife_excluded        INTEGER NOT NULL DEFAULT 0,
                hash_checked_at          TEXT,
                hash_status              TEXT,
                camera_make              TEXT,
                camera_model             TEXT,
                lens                     TEXT,
                aperture                 REAL,
                shutter_speed            REAL,
                iso                      INTEGER,
                quality_input_recipe     TEXT,
                subject_detail           REAL,
                subject_detail_px        REAL,
                segmentation_miss        TEXT,
                UNIQUE(folder_id, filename)
            );

            CREATE TABLE IF NOT EXISTS taxa (
                id          INTEGER PRIMARY KEY,
                inat_id     INTEGER UNIQUE,
                name        TEXT NOT NULL,
                common_name TEXT,
                rank        TEXT NOT NULL,
                parent_id   INTEGER REFERENCES taxa(id),
                kingdom     TEXT
            );

            CREATE TABLE IF NOT EXISTS companion_identities (
                photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
                filename TEXT NOT NULL,
                file_size INTEGER,
                timestamp TEXT,
                file_hash TEXT,
                file_mtime REAL,
                needs_sync INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS keywords (
                id          INTEGER PRIMARY KEY,
                name        TEXT,
                parent_id   INTEGER REFERENCES keywords(id),
                is_species  INTEGER DEFAULT 0,
                type        TEXT NOT NULL DEFAULT 'general',
                latitude    REAL,
                longitude   REAL,
                taxon_id    INTEGER REFERENCES taxa(id),
                source_taxon_id INTEGER,
                place_id    TEXT,
                accuracy_m  INTEGER,
                -- 1 once the user picked the type. No taxonomy pass changes it.
                type_chosen INTEGER NOT NULL DEFAULT 0,
                UNIQUE(name, parent_id)
            );

            -- ``source`` is durable provenance for the association itself.
            -- 'manual' means "a person explicitly added this; never treat it
            -- as generated". NULL means unknown (legacy rows, scanner/XMP
            -- imports, model output). Authorship used to be recoverable only
            -- from ``edit_history``, which ``_prune_edit_history`` trims to
            -- ``max_edit_history`` rows — so a hand-added tag could outlive
            -- every trace that a human added it. Provenance belongs on the
            -- row it describes, where nothing prunes it.
            CREATE TABLE IF NOT EXISTS photo_keywords (
                photo_id    INTEGER REFERENCES photos(id),
                keyword_id  INTEGER REFERENCES keywords(id),
                source      TEXT,
                species_provenance TEXT,
                PRIMARY KEY (photo_id, keyword_id)
            );

            -- Durable record of embedded keyword values the scanner has
            -- offered to a photo. Vireo never writes into image files, so a
            -- user removal that reaches the pending-changes queue (or the
            -- photo's catalog row directly) can't erase an embedded value;
            -- without this record, a later full scan or image rewrite would
            -- re-read the same embedded value and silently re-tag it.
            -- ``keyword_key`` is the normalized key (``keyword_match_key``),
            -- the same shape used elsewhere for alias comparisons.
            CREATE TABLE IF NOT EXISTS photo_embedded_keyword_offered (
                photo_id    INTEGER REFERENCES photos(id),
                keyword_key TEXT,
                PRIMARY KEY (photo_id, keyword_key)
            );

            -- Singleton key/value table for one-shot migration markers.
            CREATE TABLE IF NOT EXISTS db_meta (
                key   TEXT PRIMARY KEY,
                value TEXT
            );

            CREATE TABLE IF NOT EXISTS catalog_settings (
                id              INTEGER PRIMARY KEY,
                name            TEXT NOT NULL UNIQUE,
                config_overrides TEXT,
                ui_state        TEXT,
                tabs            TEXT,
                created_at      TEXT DEFAULT (datetime('now')),
                last_opened_at  TEXT,
                pinned_at       TEXT,
                last_grouped_at         INTEGER,
                last_group_fingerprint  TEXT
            );

            CREATE TABLE IF NOT EXISTS workspace_folders (
                workspace_id    INTEGER REFERENCES catalog_settings(id) ON DELETE CASCADE,
                folder_id       INTEGER REFERENCES folders(id),
                is_root         INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (workspace_id, folder_id)
            );

            -- Remember removed catalog entries that survive in other
            -- workspaces, so recursive discovery cannot link them back.
            -- These are catalog removals, not filesystem scan exclusions:
            -- explicitly importing a folder again restores its membership.
            CREATE TABLE IF NOT EXISTS workspace_folder_removals (
                workspace_id INTEGER REFERENCES catalog_settings(id) ON DELETE CASCADE,
                folder_id INTEGER REFERENCES folders(id) ON DELETE CASCADE,
                recursive INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (workspace_id, folder_id)
            );
            CREATE INDEX IF NOT EXISTS idx_workspace_folder_removals_folder
                ON workspace_folder_removals(folder_id);
            CREATE TRIGGER IF NOT EXISTS workspace_folder_restore_on_link
            AFTER INSERT ON workspace_folders
            BEGIN
                DELETE FROM workspace_folder_removals
                WHERE workspace_id = NEW.workspace_id AND folder_id = NEW.folder_id;
            END;

            -- A remapped edit can reach its photo's sidecar even if the
            -- destination folder is outside the library. The permission
            -- follows the photo ID through moves and grants no visibility
            -- to other photos in the same folder.
            CREATE TABLE IF NOT EXISTS workspace_sync_only_photos (
                workspace_id    INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
                photo_id        INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                PRIMARY KEY (workspace_id, photo_id)
            );

            CREATE TABLE IF NOT EXISTS local_workspaces (
                workspace_id INTEGER PRIMARY KEY REFERENCES catalog_settings(id) ON DELETE CASCADE,
                state        TEXT NOT NULL,
                created_at   REAL,
                activated_at REAL
            );

            CREATE TABLE IF NOT EXISTS local_workspace_folders (
                workspace_id    INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
                folder_id       INTEGER NOT NULL REFERENCES folders(id) ON DELETE CASCADE,
                source_path     TEXT NOT NULL,
                local_path      TEXT NOT NULL,
                original_status TEXT NOT NULL DEFAULT 'ok',
                is_root         INTEGER NOT NULL DEFAULT 0,
                root_index      INTEGER,
                PRIMARY KEY (workspace_id, folder_id)
            );

            -- Folder-scoped managed local copies.  A root folder is a
            -- library resource shared by every workspace that references it;
            -- workspace-local status is derived from these rows rather than
            -- owning a second copy of the lifecycle state.
            CREATE TABLE IF NOT EXISTS local_folders (
                root_folder_id INTEGER PRIMARY KEY REFERENCES folders(id) ON DELETE CASCADE,
                state          TEXT NOT NULL,
                created_at     REAL,
                activated_at   REAL
            );

            CREATE TABLE IF NOT EXISTS local_folder_mappings (
                root_folder_id INTEGER NOT NULL REFERENCES local_folders(root_folder_id) ON DELETE CASCADE,
                folder_id      INTEGER NOT NULL UNIQUE REFERENCES folders(id) ON DELETE CASCADE,
                source_path    TEXT NOT NULL,
                local_path     TEXT NOT NULL,
                original_status TEXT NOT NULL DEFAULT 'ok',
                is_root        INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (root_folder_id, folder_id)
            );

            CREATE TABLE IF NOT EXISTS collections (
                id           INTEGER PRIMARY KEY,
                name         TEXT,
                rules        TEXT,
                workspace_id INTEGER REFERENCES catalog_settings(id) ON DELETE CASCADE,
                visual_json  TEXT,
                original_import_count INTEGER,
                import_recorded_at TEXT
            );

            CREATE TABLE IF NOT EXISTS pending_archives (
                id TEXT PRIMARY KEY,
                workspace_id INTEGER NOT NULL,
                collection_id INTEGER,
                destination TEXT NOT NULL,
                staging_destination TEXT NOT NULL,
                target_json TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending',
                error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE TRIGGER IF NOT EXISTS pending_archives_require_workspace
            BEFORE INSERT ON pending_archives
            WHEN NOT EXISTS (SELECT 1 FROM catalog_settings WHERE id = NEW.workspace_id)
            BEGIN
                SELECT RAISE(ABORT, 'Pending NAS transfer workspace no longer exists');
            END;

            CREATE TRIGGER IF NOT EXISTS pending_archives_protect_workspace
            BEFORE DELETE ON catalog_settings
            WHEN EXISTS (
                SELECT 1 FROM pending_archives
                WHERE workspace_id = OLD.id AND state != 'complete'
            )
            BEGIN
                SELECT RAISE(ABORT, 'Send pending photos to NAS before deleting this workspace');
            END;

            CREATE TRIGGER IF NOT EXISTS pending_archives_cleanup_workspace
            AFTER DELETE ON catalog_settings
            BEGIN
                DELETE FROM pending_archives WHERE workspace_id = OLD.id;
            END;

            CREATE TRIGGER IF NOT EXISTS pending_archives_clear_collection
            AFTER DELETE ON collections
            BEGIN
                UPDATE pending_archives SET collection_id = NULL WHERE collection_id = OLD.id;
            END;

            CREATE TABLE IF NOT EXISTS pending_changes (
                id          INTEGER PRIMARY KEY,
                photo_id    INTEGER REFERENCES photos(id) ON DELETE CASCADE,
                change_type TEXT,
                value       TEXT,
                change_token TEXT,
                sync_started INTEGER NOT NULL DEFAULT 0,
                created_at  TEXT DEFAULT (datetime('now')),
                workspace_id INTEGER REFERENCES catalog_settings(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS location_gps_reviews (
                photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
                fingerprint TEXT NOT NULL,
                reviewed_at TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS detections (
                id                  INTEGER PRIMARY KEY,
                photo_id            INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                detector_model      TEXT NOT NULL DEFAULT 'megadetector-v6',
                runtime_fingerprint TEXT NOT NULL DEFAULT 'legacy',
                frame_id            TEXT,
                box_x               REAL,
                box_y               REAL,
                box_w               REAL,
                box_h               REAL,
                detector_confidence REAL,
                category            TEXT,
                created_at          TEXT DEFAULT (datetime('now')),
                -- The reviewer's verdict on the region itself, catalog-wide
                -- (a stump is a stump in every workspace): NULL, or
                -- 'not_animal' once the user rejected the box as background.
                -- A rejected region is not retained: every reader that
                -- applies the detector-confidence floor also requires
                -- subject_verdict IS NULL, so its predictions leave Review,
                -- species evidence, grouping and primary-subject selection
                -- together. The content-addressed upsert never touches it,
                -- so the verdict survives a rerun that finds the same box.
                subject_verdict     TEXT CHECK (subject_verdict IN ('not_animal')),
                -- 1 while a classifier or the reviewer keeps the region as
                -- an animal subject (a promoted subject_candidates row) and
                -- subject_verdict is NULL: a rejected region is never kept. A
                -- kept region is retained at every detector-confidence
                -- floor: each reader that applies the floor accepts
                -- kept_subject = 1 in place of the comparison. The
                -- detector's own confidence stays in detector_confidence.
                kept_subject        INTEGER NOT NULL DEFAULT 0
            );

            -- subject_size is declared REAL because compute_all_quality_features
            -- stores it as a fraction in [0, 1]. SQLite's flexible type affinity
            -- means existing databases that pre-date this fix (where the column
            -- was declared INTEGER) still tolerate REAL values without an
            -- ALTER, so we don't bother emitting a migration for the column
            -- type — only fresh DBs see the corrected declaration.
            -- prompt_* are declared REAL because detections.box_* are
            -- normalized values in [0, 1] and any int truncation would
            -- collapse every prompt to (0, 0, 0, 0). SQLite's column
            -- type affinity already accepts REAL into INTEGER-declared
            -- columns, so older DBs created with INTEGER continue to
            -- store the new REAL prompts verbatim — no migration is
            -- needed; legacy rows with prompt_x = 0 will simply be
            -- detected as stale on the next pipeline run.
            CREATE TABLE IF NOT EXISTS photo_masks (
                photo_id          INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                variant           TEXT    NOT NULL,
                path              TEXT    NOT NULL,
                created_at        INTEGER NOT NULL,
                detector_model    TEXT    NOT NULL,
                prompt_x          REAL    NOT NULL,
                prompt_y          REAL    NOT NULL,
                prompt_w          REAL    NOT NULL,
                prompt_h          REAL    NOT NULL,
                subject_size      REAL,
                subject_tenengrad REAL,
                bg_tenengrad      REAL,
                crop_complete     REAL,
                quality_input_recipe TEXT,
                subject_clip_high REAL,
                subject_clip_low REAL,
                subject_y_median REAL,
                bg_separation REAL,
                phash_crop TEXT,
                noise_estimate REAL,
                -- subject_detail is quality.compute_subject_detail: Tenengrad
                -- over the subject resampled to a fixed scale, the one
                -- sharpness value comparable across encounters.
                -- subject_detail_px is the subject box's longer side in
                -- source pixels. Both are NULL until measured; the mask
                -- stage measures them for cached masks too.
                subject_detail REAL,
                subject_detail_px REAL,
                comparison_inputs TEXT,
                -- Set when a schema migration stopped trusting this mask:
                -- the migration's version and why, whether the mask was the
                -- photo's active one, and the subject embedding the photo
                -- held beside it. The row stays as an inactive mask that
                -- nothing activates until the mask stage's own cache check
                -- proves it (``MasksFeaturesRepository.reactivate_set_aside``)
                -- or a new mask replaces it. NULL / 0 on every other row.
                set_aside_by INTEGER,
                set_aside_reason TEXT,
                set_aside_active INTEGER NOT NULL DEFAULT 0,
                set_aside_embedding BLOB,
                set_aside_embedding_variant TEXT,
                PRIMARY KEY (photo_id, variant)
            );

            CREATE TABLE IF NOT EXISTS subject_raw_analysis (
                detection_id INTEGER PRIMARY KEY REFERENCES detections(id) ON DELETE CASCADE,
                recipe TEXT NOT NULL,
                report_json TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS detection_subjects (
                detection_id INTEGER PRIMARY KEY REFERENCES detections(id) ON DELETE CASCADE,
                source_key TEXT NOT NULL,
                crop TEXT NOT NULL,
                quality_score REAL NOT NULL,
                exposure_ev REAL NOT NULL,
                features TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS photo_subject_choices (
                photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
                detection_id INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS photo_subject_state (
                photo_id INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
                detection_id INTEGER NOT NULL,
                min_conf REAL,
                detector_model TEXT,
                refresh_pending INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS predictions (
                id                   INTEGER PRIMARY KEY,
                detection_id         INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
                classifier_model     TEXT NOT NULL,
                labels_fingerprint   TEXT NOT NULL DEFAULT 'legacy',
                labels_fingerprint_full TEXT,
                species              TEXT,
                confidence           REAL,
                category             TEXT,
                scientific_name      TEXT,
                taxonomy_kingdom     TEXT,
                taxonomy_phylum     TEXT,
                taxonomy_class       TEXT,
                taxonomy_order       TEXT,
                taxonomy_family      TEXT,
                taxonomy_genus       TEXT,
                created_at           TEXT DEFAULT (datetime('now')),
                source_taxon_id      INTEGER,
                -- This row's own raw (pre-softmax) score. NULL means "not
                -- recorded", never "matched badly".
                match_score          REAL,
                UNIQUE(detection_id, classifier_model, labels_fingerprint, species)
            );

            -- Lazy instance tokens for predictions captured by decision history.
            -- Deleting a raw prediction removes its token, even if SQLite later
            -- reuses the ID with identical data and a second-level timestamp.
            CREATE TABLE IF NOT EXISTS prediction_history_instances (
                prediction_id INTEGER PRIMARY KEY REFERENCES predictions(id) ON DELETE CASCADE,
                instance_id TEXT NOT NULL UNIQUE DEFAULT (lower(hex(randomblob(16))))
            );

            CREATE TABLE IF NOT EXISTS detector_runs (
                photo_id        INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                detector_model  TEXT NOT NULL,
                runtime_fingerprint TEXT NOT NULL DEFAULT 'legacy',
                input_fingerprint TEXT,
                run_at          TEXT DEFAULT (datetime('now')),
                box_count       INTEGER NOT NULL DEFAULT 0,
                -- MegaDetector runs only. 1: the frame has no picture in it
                -- (blank_frame.py) and the model was not run; 0: the frame was
                -- checked and has content; NULL: not checked.
                blank_frame     INTEGER,
                PRIMARY KEY (photo_id, detector_model)
            );

            CREATE TABLE IF NOT EXISTS classifier_runs (
                detection_id         INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
                classifier_model     TEXT NOT NULL,
                labels_fingerprint   TEXT NOT NULL,
                labels_fingerprint_full TEXT,
                runtime_fingerprint TEXT NOT NULL DEFAULT 'legacy',
                input_recipe TEXT,
                input_fingerprint TEXT,
                run_at               TEXT DEFAULT (datetime('now')),
                prediction_count     INTEGER NOT NULL DEFAULT 0,
                input_source TEXT,
                PRIMARY KEY (detection_id, classifier_model, labels_fingerprint)
            );

            -- Absolute (pre-softmax) match strength for one classifier run.
            --
            -- Deliberately NOT folded into classifier_runs: that table is the
            -- skip-gate for re-classification and is written only when a run
            -- produced at least one prediction, because a zero-count row there
            -- would strand the detection as permanently "done". The run that
            -- matched nothing is exactly the run this table exists to record,
            -- so it keeps its own key and is written unconditionally. It has
            -- no effect on caching.
            --
            -- max_match_score is the best raw score over the WHOLE label list,
            -- including labels that never cleared the prediction threshold.
            -- score_kind names its scale ('cosine' for BioCLIP, 'logit' for a
            -- supervised model) because the two are not comparable and a
            -- threshold calibrated on one is meaningless on the other.
            --
            -- background_score is the same run's best score over the
            -- classifier's background prompts (bark, twigs, water, ...), on
            -- the same scale, and background_prompt names the winner. The
            -- verdict (``background_match.is_background_like``) is derived at
            -- read time, so the margin can change without re-running models.
            -- NULL means the model had no background prompts, never "no match".
            CREATE TABLE IF NOT EXISTS classifier_match_scores (
                detection_id         INTEGER NOT NULL REFERENCES detections(id) ON DELETE CASCADE,
                classifier_model     TEXT NOT NULL,
                labels_fingerprint   TEXT NOT NULL,
                max_match_score      REAL,
                match_margin         REAL,
                top_species          TEXT,
                label_count          INTEGER,
                score_kind           TEXT,
                run_at               TEXT DEFAULT (datetime('now')),
                background_score     REAL,
                background_prompt    TEXT,
                PRIMARY KEY (detection_id, classifier_model, labels_fingerprint)
            );

            CREATE TABLE IF NOT EXISTS photo_embeddings (
                photo_id    INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                model       TEXT NOT NULL,
                variant     TEXT NOT NULL DEFAULT '',
                embedding   BLOB NOT NULL,
                created_at  TEXT NOT NULL DEFAULT (datetime('now')),
                PRIMARY KEY (photo_id, model, variant)
            );

            CREATE TABLE IF NOT EXISTS labels_fingerprints (
                fingerprint    TEXT PRIMARY KEY,
                full_fingerprint TEXT,
                display_name   TEXT,
                sources_json   TEXT,
                label_count    INTEGER,
                created_at     TEXT DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS prediction_review (
                prediction_id  INTEGER NOT NULL REFERENCES predictions(id) ON DELETE CASCADE,
                workspace_id   INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
                status         TEXT NOT NULL DEFAULT 'pending',
                reviewed_at    TEXT,
                individual     TEXT,
                group_id       TEXT,
                vote_count     INTEGER,
                total_votes    INTEGER,
                PRIMARY KEY (prediction_id, workspace_id)
            );

            CREATE TABLE IF NOT EXISTS inat_submissions (
                id              INTEGER PRIMARY KEY,
                photo_id        INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                observation_id  INTEGER NOT NULL,
                observation_url TEXT NOT NULL,
                submitted_at    TEXT NOT NULL DEFAULT (datetime('now')),
                UNIQUE(photo_id, observation_id)
            );

            -- source/reason: who made the edit and why, when the caller said
            -- (a headless reviewer recording a cull decision). NULL for the
            -- user's own clicks. Migration 19 adds them to older catalogs.
            CREATE TABLE IF NOT EXISTS edit_history (
                id           INTEGER PRIMARY KEY,
                workspace_id INTEGER REFERENCES catalog_settings(id) ON DELETE CASCADE,
                action_type  TEXT NOT NULL,
                description  TEXT NOT NULL,
                new_value    TEXT,
                is_batch     INTEGER DEFAULT 0,
                undone       INTEGER DEFAULT 0,
                created_at   TEXT DEFAULT (datetime('now')),
                source       TEXT,
                reason       TEXT
            );

            CREATE TABLE IF NOT EXISTS edit_history_items (
                id        INTEGER PRIMARY KEY,
                edit_id   INTEGER NOT NULL REFERENCES edit_history(id) ON DELETE CASCADE,
                photo_id  INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                old_value TEXT,
                new_value TEXT,
                species_provenance TEXT
            );

            -- Large per-edit blobs (the before/after encounter snapshots a
            -- ``pipeline_grouping`` edit restores from) live here, not in
            -- ``edit_history.new_value``. Those snapshots run to tens of MB
            -- each; kept inline they made every scan of ``edit_history``
            -- (undo status after each flag, the prune inside every
            -- record_edit) walk gigabytes of overflow pages. Loaded only by
            -- an actual undo/redo; deleted with the parent row.
            CREATE TABLE IF NOT EXISTS edit_history_payloads (
                edit_id  INTEGER PRIMARY KEY REFERENCES edit_history(id) ON DELETE CASCADE,
                payload  TEXT NOT NULL,
                bytes    INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS taxa_common_names (
                taxon_id    INTEGER REFERENCES taxa(id) ON DELETE CASCADE,
                name        TEXT NOT NULL,
                locale      TEXT DEFAULT 'en',
                PRIMARY KEY (taxon_id, name)
            );

            CREATE TABLE IF NOT EXISTS informal_groups (
                id          INTEGER PRIMARY KEY,
                name        TEXT NOT NULL UNIQUE
            );

            CREATE TABLE IF NOT EXISTS informal_group_taxa (
                group_id    INTEGER REFERENCES informal_groups(id) ON DELETE CASCADE,
                taxon_id    INTEGER REFERENCES taxa(id) ON DELETE CASCADE,
                PRIMARY KEY (group_id, taxon_id)
            );

            CREATE TABLE IF NOT EXISTS move_rules (
                id          INTEGER PRIMARY KEY,
                name        TEXT NOT NULL,
                destination TEXT NOT NULL,
                criteria    TEXT DEFAULT '{}',
                created_at  TEXT DEFAULT (datetime('now')),
                last_run_at TEXT
            );

            CREATE TABLE IF NOT EXISTS photo_color_labels (
                photo_id      INTEGER REFERENCES photos(id) ON DELETE CASCADE,
                workspace_id  INTEGER REFERENCES catalog_settings(id) ON DELETE CASCADE,
                color         TEXT NOT NULL,
                PRIMARY KEY (photo_id, workspace_id)
            );

            -- Which rejections the duplicate resolver made. ``photos.flag``
            -- alone cannot tell them from a rejection the user made by hand,
            -- and the duplicate scan's auto-reopen may only undo its own.
            -- Any flag change away from 'rejected' drops the row, so a photo
            -- the user un-rejects and later rejects again counts as theirs.
            CREATE TABLE IF NOT EXISTS duplicate_rejections (
                photo_id  INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE
            );
            CREATE TRIGGER IF NOT EXISTS trg_duplicate_rejections_clear
            AFTER UPDATE OF flag ON photos
            WHEN NEW.flag IS NOT 'rejected'
            BEGIN
                DELETE FROM duplicate_rejections WHERE photo_id = NEW.id;
            END;

            CREATE TABLE IF NOT EXISTS photo_edit_recipes (
                photo_id    INTEGER PRIMARY KEY REFERENCES photos(id) ON DELETE CASCADE,
                recipe_json TEXT NOT NULL,
                updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS edit_presets (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                name        TEXT NOT NULL UNIQUE,
                recipe_json TEXT NOT NULL,
                created_at  TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS photo_preferences (
                workspace_id  INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
                purpose       TEXT NOT NULL,
                species       TEXT NOT NULL,
                photo_id      INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                created_at    TEXT DEFAULT (datetime('now')),
                updated_at    TEXT DEFAULT (datetime('now')),
                PRIMARY KEY (workspace_id, purpose, species)
            );

            CREATE TABLE IF NOT EXISTS species_representatives (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                species        TEXT NOT NULL,
                photo_id       INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                selected_order INTEGER NOT NULL,
                created_at     TEXT DEFAULT (datetime('now')),
                updated_at     TEXT DEFAULT (datetime('now')),
                UNIQUE(species, photo_id)
            );

            CREATE TABLE IF NOT EXISTS preview_cache (
                photo_id INTEGER NOT NULL,
                size INTEGER NOT NULL,
                bytes INTEGER NOT NULL,
                last_access_at REAL NOT NULL,
                PRIMARY KEY (photo_id, size),
                FOREIGN KEY (photo_id) REFERENCES photos(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS paired_preview_cache (
                filename TEXT PRIMARY KEY,
                photo_id INTEGER NOT NULL REFERENCES photos(id) ON DELETE CASCADE,
                bytes INTEGER NOT NULL,
                last_access_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_paired_preview_photo
                ON paired_preview_cache(photo_id);

            CREATE TABLE IF NOT EXISTS offline_originals (
                photo_id INTEGER NOT NULL PRIMARY KEY,
                original_path TEXT,
                xmp_path TEXT,
                companion_path TEXT,
                bytes INTEGER NOT NULL DEFAULT 0,
                source_size INTEGER,
                source_mtime REAL,
                cached_at REAL NOT NULL,
                status TEXT NOT NULL,
                error TEXT,
                FOREIGN KEY (photo_id) REFERENCES photos(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS new_image_snapshots (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              workspace_id INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
              created_at TEXT NOT NULL,
              file_count INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS new_image_snapshot_files (
              snapshot_id INTEGER NOT NULL REFERENCES new_image_snapshots(id) ON DELETE CASCADE,
              file_path TEXT NOT NULL,
              PRIMARY KEY (snapshot_id, file_path)
            );

            -- Last-run record per audit check (drift, orphans, untracked,
            -- sidecars, integrity). One row per (workspace, check); the
            -- audit page's summary banner reads these so its "archive
            -- intact" light reflects checks that actually ran, with
            -- timestamps, rather than assuming absence of evidence.
            CREATE TABLE IF NOT EXISTS audit_runs (
                workspace_id  INTEGER NOT NULL REFERENCES catalog_settings(id) ON DELETE CASCADE,
                check_name    TEXT NOT NULL,
                ran_at        TEXT NOT NULL,
                problem_count INTEGER NOT NULL DEFAULT 0,
                version       INTEGER,
                PRIMARY KEY (workspace_id, check_name)
            );

            CREATE TABLE IF NOT EXISTS place_reverse_geocode_cache (
                lat_grid    INTEGER NOT NULL,
                lng_grid    INTEGER NOT NULL,
                place_id    TEXT,
                response    TEXT NOT NULL,
                fetched_at  INTEGER NOT NULL,
                PRIMARY KEY (lat_grid, lng_grid)
            );

            -- User-editable "saved processes": named snapshots of the process
            -- page's stage toggles. Global (shared across workspaces); the
            -- per-workspace and app-wide *default* pointers live in config as
            -- ``pipeline.default_process_id`` (an id from this table). Seeded
            -- once from process_strategies.SEED_PROCESSES; see the db_meta
            -- guards in the migration section.
            CREATE TABLE IF NOT EXISTS saved_processes (
                id                INTEGER PRIMARY KEY AUTOINCREMENT,
                name              TEXT NOT NULL UNIQUE,
                skip_classify     INTEGER NOT NULL DEFAULT 0,
                skip_extract_masks INTEGER NOT NULL DEFAULT 0,
                skip_eye_keypoints INTEGER NOT NULL DEFAULT 0,
                skip_regroup      INTEGER NOT NULL DEFAULT 0,
                miss_enabled      INTEGER NOT NULL DEFAULT 1,
                review_mode       TEXT,
                is_seed           INTEGER NOT NULL DEFAULT 0,
                sort_order        INTEGER NOT NULL DEFAULT 0,
                model_ids         TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_taxa_parent ON taxa(parent_id);
            CREATE INDEX IF NOT EXISTS idx_taxa_rank ON taxa(rank);
            CREATE INDEX IF NOT EXISTS idx_taxa_name ON taxa(name);
            CREATE INDEX IF NOT EXISTS idx_taxa_common ON taxa(common_name);
            -- SpeciesResolver._preferred_common matches a model label or a
            -- keyword name against the preferred name case-insensitively;
            -- idx_taxa_common is BINARY, so without this one every unresolved
            -- name scans the whole 1.3M-row taxa table.
            CREATE INDEX IF NOT EXISTS idx_taxa_common_lower ON taxa(lower(common_name));

            CREATE INDEX IF NOT EXISTS idx_photos_timestamp ON photos(timestamp);
            CREATE INDEX IF NOT EXISTS idx_photos_neighbors ON photos(folder_id, camera_model, timestamp);
            CREATE INDEX IF NOT EXISTS idx_photos_folder ON photos(folder_id);

            -- Undo/redo status, undo_last_edit, and _prune_edit_history all
            -- filter on (workspace_id, undone) and order by (created_at, id);
            -- the prune's NOT EXISTS and every cascade/retarget look items
            -- up by edit_id.
            CREATE INDEX IF NOT EXISTS idx_edit_history_ws_undone_created
                ON edit_history(workspace_id, undone, created_at, id);
            CREATE INDEX IF NOT EXISTS idx_edit_history_items_edit
                ON edit_history_items(edit_id);
            CREATE INDEX IF NOT EXISTS idx_photos_rating ON photos(rating);
            CREATE INDEX IF NOT EXISTS idx_photos_file_hash ON photos(file_hash);

            CREATE INDEX IF NOT EXISTS idx_keywords_name ON keywords(name);
            CREATE INDEX IF NOT EXISTS idx_keywords_parent_id ON keywords(parent_id);
            CREATE INDEX IF NOT EXISTS idx_keywords_taxon_id ON keywords(taxon_id);
            -- type is low-cardinality (5-value enum) but heavily filtered by
            -- subject rules, classifier skip gates, and migration probes.
            -- Without an index those scan the full keywords table on every
            -- _get_db()-per-request Database instantiation.
            CREATE INDEX IF NOT EXISTS idx_keywords_type ON keywords(type);
            CREATE INDEX IF NOT EXISTS idx_photo_keywords_photo ON photo_keywords(photo_id);
            CREATE INDEX IF NOT EXISTS idx_photo_keywords_keyword ON photo_keywords(keyword_id);
            CREATE INDEX IF NOT EXISTS idx_photo_embedded_keyword_offered_photo
                ON photo_embedded_keyword_offered(photo_id);
            CREATE INDEX IF NOT EXISTS idx_photo_color_labels_ws
                ON photo_color_labels(workspace_id);
            CREATE INDEX IF NOT EXISTS idx_photo_preferences_photo
                ON photo_preferences(photo_id);
            CREATE INDEX IF NOT EXISTS idx_species_representatives_photo
                ON species_representatives(photo_id);
            CREATE INDEX IF NOT EXISTS idx_species_representatives_order
                ON species_representatives(species, selected_order DESC);
            CREATE INDEX IF NOT EXISTS preview_cache_last_access
                ON preview_cache(last_access_at);
            CREATE INDEX IF NOT EXISTS idx_offline_originals_status
                ON offline_originals(status);
            CREATE INDEX IF NOT EXISTS idx_new_image_snapshots_ws
                ON new_image_snapshots(workspace_id);

            CREATE INDEX IF NOT EXISTS idx_detections_photo
                ON detections(photo_id);
            CREATE INDEX IF NOT EXISTS idx_detections_photo_model
                ON detections(photo_id, detector_model);
            CREATE INDEX IF NOT EXISTS idx_detections_conf
                ON detections(photo_id, detector_confidence);
            CREATE INDEX IF NOT EXISTS idx_predictions_detection
                ON predictions(detection_id);
            -- Explicit unique index on the predictions identity tuple. The
            -- CREATE TABLE declares the same UNIQUE, but SQLite's auto-
            -- generated unique index (sqlite_autoindex_*) has NULL `sql` in
            -- sqlite_master, which makes it impossible to assert against in
            -- tests that inspect index SQL. This explicit index gives us a
            -- stable name and a visible CREATE statement.
            CREATE UNIQUE INDEX IF NOT EXISTS idx_predictions_identity
                ON predictions(detection_id, classifier_model,
                               labels_fingerprint, species);
            CREATE INDEX IF NOT EXISTS idx_classifier_runs_detection
                ON classifier_runs(detection_id);
            CREATE INDEX IF NOT EXISTS idx_classifier_match_scores_detection
                ON classifier_match_scores(detection_id);
            CREATE INDEX IF NOT EXISTS idx_photo_embeddings_model
                ON photo_embeddings(model, variant);
            CREATE INDEX IF NOT EXISTS idx_prediction_review_workspace
                ON prediction_review(workspace_id);
            CREATE INDEX IF NOT EXISTS idx_collections_workspace
                ON collections(workspace_id);
            CREATE INDEX IF NOT EXISTS idx_pending_workspace
                ON pending_changes(workspace_id);
            -- The tracked-merge collision loop probes and remaps
            -- ``pending_changes`` by ``photo_id`` alone, once per colliding
            -- staged photo. Without this index each probe scans the whole
            -- queue, so the cost grows with the pending backlog times the
            -- collision count.
            CREATE INDEX IF NOT EXISTS idx_pending_photo
                ON pending_changes(photo_id);

            -- Monotonic observation marker shared by folder-health endpoints.
            -- Clients use it to order responses by the SQLite snapshot they
            -- observed rather than by request start or network delivery.
            INSERT OR IGNORE INTO db_meta(key, value)
                VALUES ('folder_health_version', '0');
            CREATE TRIGGER IF NOT EXISTS trg_folder_health_version_insert
            AFTER INSERT ON folders
            BEGIN
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'folder_health_version';
            END;
            CREATE TRIGGER IF NOT EXISTS trg_folder_health_version_delete
            AFTER DELETE ON folders
            BEGIN
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'folder_health_version';
            END;
            CREATE TRIGGER IF NOT EXISTS trg_folder_health_version_status
            AFTER UPDATE OF status ON folders
            WHEN OLD.status IS NOT NEW.status
            BEGIN
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'folder_health_version';
            END;
            CREATE TRIGGER IF NOT EXISTS trg_folder_health_version_ws_insert
            AFTER INSERT ON workspace_folders
            BEGIN
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'folder_health_version';
            END;
            CREATE TRIGGER IF NOT EXISTS trg_folder_health_version_ws_delete
            AFTER DELETE ON workspace_folders
            BEGIN
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'folder_health_version';
            END;

            -- Per-workspace monotonic write counter for `pending_changes`.
            -- The sync-preview cache in app.py keys its snapshot on this
            -- version to detect row replacements — `pending_changes.id` is
            -- a plain INTEGER PRIMARY KEY (no AUTOINCREMENT), so SQLite
            -- will reuse the highest deleted id on the next INSERT. A
            -- cheap COUNT/MAX/SUM aggregate can stay identical across
            -- such a delete+insert even though `change_token`, `value`,
            -- `change_type`, or `photo_id` differ; this counter changes
            -- for every row write and closes that stale-hit window.
            CREATE TRIGGER IF NOT EXISTS trg_pending_changes_version_insert
            AFTER INSERT ON pending_changes
            BEGIN
                INSERT OR IGNORE INTO db_meta(key, value)
                    VALUES ('pending_changes_version:' || NEW.workspace_id, '0');
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'pending_changes_version:' || NEW.workspace_id;
            END;
            CREATE TRIGGER IF NOT EXISTS trg_pending_changes_version_delete
            AFTER DELETE ON pending_changes
            BEGIN
                INSERT OR IGNORE INTO db_meta(key, value)
                    VALUES ('pending_changes_version:' || OLD.workspace_id, '0');
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'pending_changes_version:' || OLD.workspace_id;
            END;
            CREATE TRIGGER IF NOT EXISTS trg_pending_changes_version_update
            AFTER UPDATE ON pending_changes
            BEGIN
                INSERT OR IGNORE INTO db_meta(key, value)
                    VALUES ('pending_changes_version:' || NEW.workspace_id, '0');
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'pending_changes_version:' || NEW.workspace_id;
            END;
            -- When move_folders_to_workspace() reassigns a pending_changes
            -- row from one workspace to another, the update trigger above
            -- only bumps the destination workspace's counter. Without this
            -- second trigger, a cached progressive preview for the source
            -- workspace keeps its fingerprint and continues serving the
            -- rows that have already moved away instead of returning 409.
            CREATE TRIGGER IF NOT EXISTS trg_pending_changes_version_update_source_ws
            AFTER UPDATE OF workspace_id ON pending_changes
            WHEN OLD.workspace_id IS NOT NEW.workspace_id
            BEGIN
                INSERT OR IGNORE INTO db_meta(key, value)
                    VALUES ('pending_changes_version:' || OLD.workspace_id, '0');
                UPDATE db_meta
                SET value = CAST(value AS INTEGER) + 1
                WHERE key = 'pending_changes_version:' || OLD.workspace_id;
            END;
        """
        )
        cur = self.conn.cursor()
        # Share the effective removal scope across passive discovery,
        # membership reads and local-copy preparation. Source paths keep
        # the scope stable while folders are rebased into local storage.
        cur.execute("""CREATE VIEW IF NOT EXISTS workspace_removed_folders AS
            WITH paths AS NOT MATERIALIZED (
                SELECT f.id,
                       RTRIM(REPLACE(f.path, '\\', '/'), '/') AS path,
                       RTRIM(REPLACE(COALESCE(m.source_path, f.path), '\\', '/'), '/') AS source_path
                FROM folders f
                LEFT JOIN local_folder_mappings m ON m.folder_id = f.id
            ), scopes AS NOT MATERIALIZED (
                -- Exact records use primary-key lookups; only recursive
                -- roots need to search the catalog for descendants.
                SELECT workspace_id, folder_id AS root_id, folder_id
                FROM workspace_folder_removals
                UNION ALL
                SELECT removed.workspace_id, root.id, candidate.id
                FROM workspace_folder_removals removed
                JOIN paths root ON root.id = removed.folder_id
                JOIN paths candidate
                  ON substr(candidate.path, 1, length(root.path) + 1) = root.path || '/'
                  OR substr(candidate.source_path, 1, length(root.source_path) + 1) = root.source_path || '/'
                WHERE removed.recursive = 1 AND candidate.id != root.id
            )
            SELECT removed.workspace_id, candidate.id AS folder_id
            FROM scopes removed
            JOIN paths root ON root.id = removed.root_id
            JOIN paths candidate ON candidate.id = removed.folder_id
            WHERE NOT EXISTS (
                SELECT 1 FROM workspace_folders direct
                WHERE direct.workspace_id = removed.workspace_id
                  AND direct.folder_id = candidate.id
            ) AND NOT EXISTS (
                -- An explicitly restored subfolder root may cover new
                -- descendants without restoring its removed ancestors.
                SELECT 1 FROM workspace_folders restored
                JOIN paths restored_path ON restored_path.id = restored.folder_id
                WHERE restored.workspace_id = removed.workspace_id
                  AND restored.is_root = 1
                  AND (substr(restored_path.path, 1, length(root.path) + 1) = root.path || '/'
                       OR substr(restored_path.source_path, 1, length(root.source_path) + 1) = root.source_path || '/')
                  AND (candidate.id = restored.folder_id
                       OR substr(candidate.path, 1, length(restored_path.path) + 1) = restored_path.path || '/'
                       OR substr(candidate.source_path, 1, length(restored_path.source_path) + 1) = restored_path.source_path || '/')
            )
        """)
        # Taxon identities recovered for label lists saved before lists
        # recorded them (see ``label_source_identities.py``), keyed by the
        # label set's fingerprint so they never change that fingerprint and
        # never force a reclassification. The triggers give every prediction
        # row written under such a fingerprint its label's identity, whichever
        # write path produced it (classify, cache materialization, refresh),
        # exactly as a list that carried the identity would have.
        cur.execute("""CREATE TABLE IF NOT EXISTS label_source_identities (
            labels_fingerprint TEXT NOT NULL,
            species            TEXT NOT NULL,
            source_taxon_id    INTEGER NOT NULL,
            scientific_name    TEXT NOT NULL,
            PRIMARY KEY (labels_fingerprint, species)
        )""")
        for trigger, event in (
            ("trg_predictions_label_source_identity_insert", "INSERT"),
            ("trg_predictions_label_source_identity_update", "UPDATE OF source_taxon_id"),
        ):
            cur.execute(f"""CREATE TRIGGER IF NOT EXISTS {trigger}
                AFTER {event} ON predictions
                WHEN NEW.source_taxon_id IS NULL AND EXISTS (
                    SELECT 1 FROM label_source_identities i
                    WHERE i.labels_fingerprint = NEW.labels_fingerprint
                      AND i.species = NEW.species)
                BEGIN
                    UPDATE predictions SET (source_taxon_id, scientific_name) =
                        (SELECT i.source_taxon_id, i.scientific_name
                         FROM label_source_identities i
                         WHERE i.labels_fingerprint = NEW.labels_fingerprint
                           AND i.species = NEW.species)
                    WHERE id = NEW.id;
                END""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_keywords_source_taxon_id ON keywords(source_taxon_id)")
        cur.execute("""CREATE TABLE IF NOT EXISTS keyword_import_aliases (
            path_key TEXT PRIMARY KEY,
            path_json TEXT NOT NULL,
            keyword_id INTEGER NOT NULL REFERENCES keywords(id) ON DELETE CASCADE
        )""")
        cur.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_keywords_place_id "
            "ON keywords(place_id) WHERE place_id IS NOT NULL"
        )
        create_auxiliary_schema_objects(self.conn)

        # Seed user-editable saved processes once. db_meta-guarded (NOT
        # user_version-guarded) because the live DB's user_version can run
        # ahead of main on parallel branches, which would silently skip a
        # version-gated seed. The marker also means a user who deletes all
        # their processes never has the seeds reappear on the next Database
        # handle. The table itself is created in _create_tables above.
        import process_strategies as ps

        seeded = self.conn.execute(
            "SELECT value FROM db_meta WHERE key='saved_processes_seeded'"
        ).fetchone()
        if seeded is None:
            for order, seed in enumerate(ps.SEED_PROCESSES):
                flags = ps.seed_flags(seed)
                self.conn.execute(
                    "INSERT OR IGNORE INTO saved_processes "
                    "(name, skip_classify, skip_extract_masks, "
                    " skip_eye_keypoints, skip_regroup, miss_enabled, "
                    " review_mode, is_seed, sort_order, model_ids) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)",
                    (
                        seed["name"],
                        int(flags["skip_classify"]),
                        int(flags["skip_extract_masks"]),
                        int(flags["skip_eye_keypoints"]),
                        int(flags["skip_regroup"]),
                        int(flags["miss_enabled"]),
                        flags["review_mode"],
                        order,
                        "[]" if seed.get("auto_models") else None,
                    ),
                )
            self.conn.execute(
                "INSERT INTO db_meta(key, value) "
                "VALUES ('saved_processes_seeded', '1')"
            )
        self._create_exif_search_text()
        from photo_visibility_schema import create_photo_visibility_schema

        create_photo_visibility_schema(self.conn)
        create_library_views(self.conn)
        create_import_reviews(self.conn)
        create_import_review_checks(self.conn)
        create_import_review_journal(self.conn)
        create_library_transition(self.conn)
        create_origin_tables(self.conn)
        create_library_sources(self.conn)
        # After the tables its triggers watch, and before the stored ranking,
        # which watches it.
        create_location_picks(self.conn)
        # After every table its triggers watch, the visibility tables included.
        create_highlight_rankings(self.conn)
        create_versioned_audits(self.conn)
        if fresh:
            create_identified_regions(self.conn)
            self.conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_catalog ON catalog_settings((1))")
            self.conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        self.conn.commit()

    def _create_exif_search_text(self):
        """Each photo's searchable EXIF tag values, for metadata search.

        Triggers keep a row current for every ``exif_data`` write; photos
        written before the table existed are filled in by the startup
        backfill (``StartupTasks.kickoff_exif_search_backfill``). The rows
        are SQLite's renderings of the values under the trigger definition,
        so a changed definition or SQLite version invalidates all of them:
        the stamp in ``db_meta`` notices, rebuilds the triggers and empties
        the table for the backfill to refill.
        """
        import hashlib

        from metadata_search import EXIF_SEARCH_TEXT_TABLE, exif_search_text_triggers

        self.conn.execute(f"""CREATE TABLE IF NOT EXISTS {EXIF_SEARCH_TEXT_TABLE} (
            photo_id   INTEGER PRIMARY KEY
                REFERENCES photos(id) ON DELETE CASCADE ON UPDATE CASCADE,
            value_text TEXT NOT NULL
        )""")
        triggers = exif_search_text_triggers()
        (sqlite_version,) = self.conn.execute("SELECT sqlite_version()").fetchone()
        stamp = hashlib.sha256(
            "\n".join([sqlite_version, *(sql for _name, sql in triggers)]).encode()
        ).hexdigest()
        current = self.conn.execute(
            "SELECT value FROM db_meta WHERE key = 'exif_search_text_definition'"
        ).fetchone()
        if current is not None and current[0] == stamp:
            return
        for name, sql in triggers:
            self.conn.execute(f"DROP TRIGGER IF EXISTS {name}")
            self.conn.execute(sql)
        self.conn.execute(f"DELETE FROM {EXIF_SEARCH_TEXT_TABLE}")
        self.conn.execute(
            "INSERT INTO db_meta (key, value) VALUES ('exif_search_text_definition', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (stamp,),
        )
