"""Flask web app for the Vireo photo browser.

Usage:
    python vireo/app.py --db ~/.vireo/vireo.db [--port 8080]
"""

import argparse
import functools
import json
import logging
import logging.handlers
import os
import re
import secrets
import sys
import time
import webbrowser
from contextlib import contextmanager
from dataclasses import dataclass

import id_conflicts
from app_paths import default_path, initialize_layout, media_root
from catalog_backups import MigrationBackupError
from config import config_value
from db import (
    Database,
    IncompatibleDatabaseError,
)
from flask import (
    Flask,
)
from jobs import JobRunner, LogBroadcaster
from repositories.catalog_read_cache import CatalogReadCache
from schema import ensure_schema
from services import scan_work, startup_tasks
from services.edit_suggestions import SuggestionJobs
from services.folder_moves import FolderMoves
from services.gps_locations import BulkGpsLocations
from services.missing_originals import MissingOriginals
from services.photo_deletion import PhotoDeletion
from services.pipeline_launch import PipelineChain
from services.preview_workers import PreviewWorkers
from services.render_cache import RenderCache
from services.trash import TrashService
from services.visual_scope import (
    VisualScope,
)
from web import app_hooks, update_resume
from web.archive import create_archive_blueprint
from web.audit import create_audit_blueprint
from web.batch import create_batch_blueprint
from web.browse import create_browse_blueprint
from web.caches import create_caches_blueprint
from web.capture_time import create_capture_time_blueprint
from web.card_cleanup import create_card_cleanup_blueprint
from web.catalog_backups import create_catalog_backups_blueprint
from web.catalog_settings import create_catalog_blueprint
from web.collections import create_collections_blueprint
from web.companion_separation import create_companion_separation_blueprint
from web.dashboard import create_dashboard_blueprint
from web.duplicates import create_duplicates_blueprint
from web.ebird import create_ebird_blueprint
from web.edit_suggestions import create_edit_suggestions_blueprint
from web.editing import create_editing_blueprint
from web.encounters import create_encounters_blueprint
from web.export import create_export_blueprint
from web.folders import create_folders_blueprint
from web.google_photos import create_google_blueprint
from web.highlights import create_highlights_blueprint
from web.history import create_history_blueprint
from web.identity_alternatives import create_identity_alternatives_blueprint
from web.import_reviews import create_import_reviews_blueprint
from web.imports import create_imports_blueprint
from web.inat import InatTokenGeneration, create_inat_blueprint
from web.job_launchers import create_job_launchers_blueprint
from web.jobs import create_jobs_blueprint
from web.keywords import create_keywords_blueprint
from web.library_views import create_library_blueprint
from web.life_list import create_life_list_blueprint
from web.local_folder import create_local_folder_blueprint
from web.local_workspace import create_local_workspace_blueprint
from web.location_edits import LocationErrors
from web.locations import create_locations_blueprint
from web.media import create_media_blueprint, render_edit_preview_job
from web.misses import create_misses_blueprint
from web.models import create_models_blueprint
from web.move_cleanup import create_move_cleanup_blueprint
from web.moves import create_moves_blueprint
from web.operations import create_operations_blueprint
from web.pages import create_pages_blueprint
from web.photo_edit_recipes import create_photo_edit_recipes_blueprint
from web.photo_labels import create_photo_labels_blueprint
from web.photo_location_keywords import create_photo_location_keywords_blueprint
from web.photo_review import create_photo_review_blueprint
from web.photo_versions import create_photo_versions_blueprint
from web.photos import create_photos_blueprint
from web.pipeline import create_pipeline_blueprint
from web.predictions import create_predictions_blueprint
from web.remote_setup import create_remote_setup_blueprint
from web.representatives import create_representatives_blueprint
from web.responses import json_error, photo_not_found_error
from web.review_snapshots import create_review_snapshots_blueprint
from web.settings import create_settings_blueprint
from web.species import create_species_blueprint
from web.species_best import create_species_best_blueprint
from web.storage import create_storage_blueprint
from web.sync import create_sync_blueprint
from web.system import _application_build_commit, _application_version, create_system_blueprint
from web.update_resume import create_update_resume_blueprint
from web.videos import create_videos_blueprint
from working_copy_cache import (
    evict_if_over_quota as evict_working_copy_cache_if_over_quota,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
log = logging.getLogger(__name__)


@contextmanager
def _startup_phase(name):
    """Leave a breadcrumb even if startup stalls inside this operation."""
    log.info("Startup: starting %s", name)
    started = time.monotonic()
    yield
    log.info("Startup: finished %s in %.2fs", name, time.monotonic() - started)


# Stable ordering and labels for the palette + nav rendering.
# The `id` is the nav-id used in `tabs`; `href` is the canonical
# route. Labels match what the navbar showed before the unification.
ALL_PAGES = [
    {"id": "import",          "label": "Import",          "href": "/import",
     "keywords": "import add photos card copy ingest new"},
    {"id": "pipeline",        "label": "Process",         "href": "/pipeline",
     "keywords": "process classify detect group stages"},
    {"id": "jobs",            "label": "Jobs",            "href": "/jobs"},
    {"id": "pipeline_review", "label": "Review by encounter", "href": "/pipeline/review",
     "keywords": "process review by encounter bursts"},
    {"id": "pipeline_rapid_review", "label": "Review queues", "href": "/pipeline/rapid-review",
     "keywords": "rapid review bursts unreviewed picks later"},
    {"id": "review", "label": "Identify", "href": "/review",
     "keywords": "review predictions species classify"},
    {"id": "cull", "label": "Cull", "href": "/cull",
     "keywords": "cull review by species compare favorites keepers"},
    {"id": "misses", "label": "Possible misses", "href": "/misses",
     "keywords": "misses detection review queue"},
    {"id": "highlights",      "label": "Highlights",   "href": "/highlights",
     "keywords": "life list species checklist explorer portfolio"},
    {"id": "website",         "label": "Website",         "href": "/website",
     "keywords": "publish export site photos"},
    {"id": "inaturalist",    "label": "iNaturalist",     "href": "/inaturalist"},
    {"id": "browse",          "label": "Browse",          "href": "/browse"},
    {"id": "edit",            "label": "Edit",            "href": "/edit"},
    {"id": "map",             "label": "Map",             "href": "/map"},
    {"id": "location_review", "label": "Review Photo Locations", "href": "/locations/review",
     "keywords": "location review map coordinates collections gps places"},
    {"id": "dashboard",       "label": "Dashboard",       "href": "/dashboard"},
    {"id": "storage",         "label": "Storage",         "href": "/storage"},
    {"id": "audit",           "label": "Audit",           "href": "/audit"},
    {"id": "card_cleanup",    "label": "Card cleanup",    "href": "/card-cleanup",
     "keywords": "card cleanup free space delete verified memory card format sd"},
    {"id": "move",            "label": "Organize",        "href": "/move",
     "keywords": "move photos folders archive organize originals date location rules"},
    {"id": "id_conflicts",    "label": "ID Conflicts",    "href": "/id-conflicts",
     "keywords": "compare conflict prediction model disagreement species keyword classify review"},
    {"id": "settings",        "label": "Settings",        "href": "/settings"},
    {"id": "library_tools",   "label": "Folders and history", "href": "/library-tools",
     "keywords": "library tools folders local copies imported history work locally"},
    {"id": "lightroom",       "label": "Lightroom",       "href": "/lightroom"},
    {"id": "shortcuts",       "label": "Shortcuts",       "href": "/shortcuts"},
    {"id": "keywords",        "label": "Keywords",        "href": "/keywords"},
    {"id": "duplicates",      "label": "Duplicates",      "href": "/duplicates"},
    {"id": "system_health",   "label": "System Health",   "href": "/system-health",
     "keywords": "troubleshooting diagnostics support checks help"},
    {"id": "logs",            "label": "Logs",            "href": "/logs"},
]

# File logging is attached only when the server actually starts (see
# main() / _setup_file_logging). Importing this module — e.g. from pytest
# fixtures — must NOT touch ~/.vireo/vireo.log, or test tracebacks end up
# in the user's real log file.
def _setup_file_logging(log_dir=None):
    root = logging.getLogger()
    if any(getattr(h, "_vireo_file_handler", False) for h in root.handlers):
        return
    if log_dir is None:
        log_dir = os.path.dirname(default_path("log"))
    os.makedirs(log_dir, exist_ok=True)
    handler = logging.handlers.RotatingFileHandler(
        os.path.join(log_dir, "vireo.log"),
        maxBytes=5 * 1024 * 1024,  # 5 MB
        backupCount=3,
    )
    handler._vireo_file_handler = True
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    root.addHandler(handler)


# Suppress noisy werkzeug request logs for polling endpoints
class _QuietRequestFilter(logging.Filter):
    """Filter out repetitive GET requests from werkzeug logs."""

    _quiet_paths = {"/api/jobs", "/api/logs/stream", "/api/logs/recent", "/thumbnails/"}

    def filter(self, record):
        msg = record.getMessage()
        if "state=google-photos-" in msg:
            return False  # The callback query includes a one-use authorization code.
        if "200" in msg or "304" in msg:
            for path in self._quiet_paths:
                if f"GET {path}" in msg:
                    return False
        return True


logging.getLogger("werkzeug").addFilter(_QuietRequestFilter())


def _migrate_legacy_preview_cache(app):
    """One-shot migration of pre-refactor preview cache files.

    Two classes of pre-existing files are made visible to the LRU here:

    1. Unsized {id}.jpg from the old /full endpoint. These are renamed to
       {id}_<preview_max_size>.jpg and tracked.
    2. Sized {id}_{size}.jpg files written by an earlier /preview before
       preview_cache existed. These already match the new naming scheme,
       so we just insert a tracking row pointing at the file in place.

    Both classes were previously invisible to accounting and eviction —
    they sat on disk indefinitely unless the user hit Clear Cache. Runs
    once per process start; a no-op when nothing needs adopting.

    If preview_max_size=0 (meaning "full") we can't assign a size tier
    to unsized {id}.jpg, so those are left in place for Clear Cache to
    remove later. Sized files are still adopted in that case.
    """

    import config as cfg

    vireo_dir = media_root(app.config["THUMB_CACHE_DIR"])
    preview_dir = os.path.join(vireo_dir, "previews")
    if not os.path.isdir(preview_dir):
        return

    unsized_pat = re.compile(r"^(\d+)\.jpg$")
    sized_pat = re.compile(r"^(\d+)_(\d+)\.jpg$")
    try:
        all_files = os.listdir(preview_dir)
    except OSError:
        return
    unsized_files = [f for f in all_files if unsized_pat.match(f)]
    sized_files = [f for f in all_files if sized_pat.match(f)]
    if not unsized_files and not sized_files:
        return

    # Read preview_max_size explicitly so a configured 0 ("full res")
    # stays 0 and the tier-assignment guard below is reachable.
    raw_size = cfg.load().get("preview_max_size")
    target_size = 0 if raw_size == 0 else int(raw_size or 1920)

    db = Database(app.config["DB_PATH"])
    try:
        migrated = 0
        orphaned = 0
        if unsized_files and target_size == 0:
            log.info(
                "Leaving %d legacy preview files (preview_max_size=0 — can't assign tier)",
                len(unsized_files),
            )

        # Pass 1: rename unsized {id}.jpg → {id}_<target>.jpg + insert.
        if target_size:
            migrated, orphaned = _adopt_unsized_legacy_previews(
                db, preview_dir, unsized_files, unsized_pat, target_size,
            )

        # Pass 2: adopt pre-existing sized {id}_{size}.jpg files that
        # aren't tracked yet. These are produced by older /preview calls
        # that ran before preview_cache existed; without this pass they
        # stay invisible to accounting/eviction even though they already
        # match the new naming scheme.
        adopted, sized_orphaned = _adopt_untracked_sized_previews(
            db, preview_dir, sized_files, sized_pat,
        )
        orphaned += sized_orphaned

        if migrated:
            log.info(
                "Migrated %d legacy preview cache files to size %d",
                migrated, target_size,
            )
        if adopted:
            log.info("Adopted %d untracked sized preview files into LRU", adopted)
        if orphaned:
            log.info("Removed %d orphaned legacy preview files", orphaned)
    finally:
        db.close()


def _adopt_unsized_legacy_previews(db, preview_dir, unsized_files, unsized_pat,
                                   target_size):
    """Rename each unsized ``{id}.jpg`` to ``{id}_<target>.jpg`` and track it.

    Returns ``(migrated, orphaned)``.
    """
    migrated = 0
    orphaned = 0
    for fname in unsized_files:
        m = unsized_pat.match(fname)
        photo_id = int(m.group(1))
        src = os.path.join(preview_dir, fname)
        dst = os.path.join(preview_dir, f"{photo_id}_{target_size}.jpg")
        # Skip orphans: if the photo was deleted, inserting into
        # preview_cache would raise a FK error and rolling back the
        # already-performed os.rename is ugly. Unlink the orphan so
        # disk doesn't keep pointing at vanished photos.
        if not db.caches.photo_exists(photo_id):
            try:
                os.remove(src)
                orphaned += 1
            except OSError:
                pass
            continue
        if os.path.exists(dst):
            try:
                os.remove(src)
            except OSError:
                pass
            continue
        try:
            os.rename(src, dst)
            st = os.stat(dst)
            with db.transaction():
                db.caches.preview_insert(photo_id, target_size, st.st_size)
            migrated += 1
        except OSError as e:
            log.warning("Failed to migrate legacy preview %s: %s", src, e)
    return migrated, orphaned


def _adopt_untracked_sized_previews(db, preview_dir, sized_files, sized_pat):
    """Track each sized ``{id}_{size}.jpg`` that has no preview_cache row.

    Returns ``(adopted, orphaned)``.
    """
    adopted = 0
    orphaned = 0
    for fname in sized_files:
        m = sized_pat.match(fname)
        photo_id = int(m.group(1))
        size = int(m.group(2))
        path = os.path.join(preview_dir, fname)
        if db.caches.preview_get(photo_id, size):
            continue
        if not db.caches.photo_exists(photo_id):
            try:
                os.remove(path)
                orphaned += 1
            except OSError:
                pass
            continue
        try:
            st = os.stat(path)
            with db.transaction():
                db.caches.preview_insert(photo_id, size, st.st_size)
            adopted += 1
        except OSError as e:
            log.warning("Failed to adopt sized preview %s: %s", path, e)
    return adopted, orphaned


def _migrate_edit_math_render_caches(app):
    """Invalidate rendered caches when the edit-math version has bumped.

    Cached previews/thumbnails are keyed by ``(photo_id, size)`` only — the
    edit recipe isn't part of the key. When the per-pixel rendering math in
    ``image_edits`` / ``tone`` changes, the old bytes on disk are no longer
    what we'd produce now, but a recipe-unchanged photo would otherwise keep
    serving them until the user manually cleared the cache.

    On each startup we compare ``db_meta["edit_math_version"]`` against
    ``image_edits.EDIT_MATH_VERSION``. If it lags, we drop:

      * every ``preview_cache`` row plus its on-disk JPEG
      * every per-photo thumbnail file plus its ``photos.thumb_path``

    for photos with an edit recipe. Recipe-free RAWs only lose their RAW
    pair thumbnail: their ordinary previews and thumbnails use a JPEG-first
    decode, and paired previews already key their filename by math version.
    Camera-rendered disk bytes and ``thumb_path`` remain intact. Then we
    write the new version so the migration is a no-op next boot.

    On a fresh DB with no recipes, the walk does nothing and we still bump
    the version so future deploys only act on real prior state.
    """
    from image_edits import EDIT_MATH_VERSION
    from image_loader import RAW_EXTENSIONS

    vireo_dir = media_root(app.config["THUMB_CACHE_DIR"])
    thumb_dir = app.config["THUMB_CACHE_DIR"]
    preview_dir = os.path.join(vireo_dir, "previews")
    db = Database(app.config["DB_PATH"])
    try:
        stored = db.meta.get("edit_math_version")
        try:
            stored_version = int(stored) if stored is not None else 1
        except (TypeError, ValueError):
            stored_version = 1
        if stored_version >= EDIT_MATH_VERSION:
            return

        photo_ids = db.edits.render_cache_photo_ids(RAW_EXTENSIONS)
        edited_ids = set(db.edits.edited_photo_ids())

        invalidated_previews = 0
        invalidated_thumbs = 0
        # If any unlink fails (locked file on Windows, transient permission
        # error), we must NOT stamp the new version: a stale file/preview_cache
        # row could still be served, and bumping the version would make the
        # next boot skip the migration and never retry. Leaving the version
        # behind makes the migration idempotent and self-retrying.
        untracked_previews_by_pid, purge_failed = _untracked_previews_by_photo(
            preview_dir, edited_ids, stored_version,
        )
        for pid in photo_ids:
            if pid in edited_ids:
                previews, thumbs, failed = _purge_edited_photo_renders(
                    db, pid, preview_dir, thumb_dir,
                    untracked_previews_by_pid.get(pid, ()),
                )
            else:
                previews, thumbs, failed = _purge_recipe_free_raw_thumbnail(pid, thumb_dir)
            invalidated_previews += previews
            invalidated_thumbs += thumbs
            purge_failed = purge_failed or failed

        if purge_failed:
            # Commit the row deletions that did succeed, but leave the stored
            # version unchanged so the next boot re-runs and retries the
            # paths that couldn't be purged this time.
            db.commit()
            log.warning(
                "edit_math_version %s -> %s: some cache purges failed; "
                "leaving version at %s so the migration retries next boot "
                "(invalidated %d preview-cache entries, %d thumbnails so far)",
                stored_version, EDIT_MATH_VERSION, stored_version,
                invalidated_previews, invalidated_thumbs,
            )
            return

        db.meta.set("edit_math_version", EDIT_MATH_VERSION)
        db.commit()

        if photo_ids:
            log.info(
                "edit_math_version %s -> %s: invalidated %d preview-cache "
                "entries and %d thumbnails across %d edited photos",
                stored_version, EDIT_MATH_VERSION,
                invalidated_previews, invalidated_thumbs, len(photo_ids),
            )
        else:
            log.info(
                "edit_math_version %s -> %s: no edited photos, nothing to "
                "invalidate", stored_version, EDIT_MATH_VERSION,
            )
    finally:
        db.close()


def _untracked_previews_by_photo(preview_dir, edited_set, stored_version):
    """Group the preview files of edited photos by photo id, in one listdir.

    Returns ``(names_by_pid, purge_failed)``; ``purge_failed`` is True when
    the directory could not be listed, so the migration retries next boot.
    """
    # Scan preview_dir once and group untracked preview files by photo id.
    # The per-photo listdir would otherwise be O(N*M) (N edited photos x M
    # preview files) and can spend minutes just rescanning the same
    # directory on a large library before the server even starts.
    purge_failed = False
    untracked_previews_by_pid = {}
    try:
        preview_names = os.listdir(preview_dir)
    except FileNotFoundError:
        # Cache dir doesn't exist yet — nothing untracked to clean up.
        preview_names = ()
    except OSError:
        # Permissions / locked network volume / other transient read
        # failure: we can't see what's in there, so we don't know whether
        # there are stale orphans to purge. Skip the scan but leave the
        # version old so the next boot retries — matches the unlink-error
        # contract instead of taking the app down for a disposable cache
        # problem.
        log.warning(
            "Failed to list preview cache dir %s during edit-math "
            "migration; leaving version at %s to retry next boot",
            preview_dir, stored_version, exc_info=True,
        )
        preview_names = ()
        purge_failed = True

    for name in preview_names:
        if not name.endswith(".jpg"):
            continue
        underscore = name.find("_")
        if underscore <= 0:
            continue
        try:
            file_pid = int(name[:underscore])
        except ValueError:
            continue
        if file_pid in edited_set:
            untracked_previews_by_pid.setdefault(file_pid, []).append(name)
    return untracked_previews_by_pid, purge_failed


def _purge_recipe_free_raw_thumbnail(pid, thumb_dir):
    """Only the scene-linear pair thumbnail changes without an edit recipe."""
    path = os.path.join(thumb_dir, f"{pid}_raw.jpg")
    try:
        if not os.path.exists(path):
            return 0, 0, False
        os.remove(path)
    except OSError:
        log.warning("Failed to remove RAW pair thumbnail %s during edit-math migration", path, exc_info=True)
        return 0, 0, True
    return 0, 1, False


def _purge_edited_photo_renders(db, pid, preview_dir, thumb_dir, untracked_names):
    """Drop one edited photo's cached previews and thumbnails.

    Returns ``(invalidated_previews, invalidated_thumbs, purge_failed)``.
    A thumbnail that cannot be removed leaves ``photos.thumb_path`` alone.
    """
    invalidated_previews = 0
    invalidated_thumbs = 0
    purge_failed = False
    for row in db.caches.preview_sizes(pid):
        size_value = row["size"]
        path = os.path.join(preview_dir, f"{pid}_{size_value}.jpg")
        try:
            if os.path.exists(path):
                os.remove(path)
        except OSError:
            log.warning(
                "Failed to remove stale preview cache %s during "
                "edit-math migration", path, exc_info=True,
            )
            purge_failed = True
            continue
        db.caches.delete_preview_rows([(pid, size_value)])
        invalidated_previews += 1
    for name in untracked_names:
        path = os.path.join(preview_dir, name)
        try:
            if os.path.exists(path):
                os.remove(path)
        except OSError:
            purge_failed = True
    thumb_cache = os.path.join(thumb_dir, f"{pid}.jpg")
    try:
        if os.path.exists(thumb_cache):
            os.remove(thumb_cache)
            invalidated_thumbs += 1
    except OSError:
        log.warning(
            "Failed to remove stale thumbnail %s during "
            "edit-math migration", thumb_cache, exc_info=True,
        )
        return invalidated_previews, invalidated_thumbs, True
    for source in ("raw", "jpeg"):
        variant = os.path.join(thumb_dir, f"{pid}_{source}.jpg")
        try:
            if os.path.exists(variant):
                os.remove(variant)
                invalidated_thumbs += 1
        except OSError:
            log.warning(
                "Failed to remove paired thumbnail %s during "
                "edit-math migration", variant, exc_info=True,
            )
            purge_failed = True
    db.caches.clear_thumbnail_path(pid)
    return invalidated_previews, invalidated_thumbs, purge_failed


def _enforce_working_copy_cache_quota_at_startup(app):
    """Apply the persistent working-copy ceiling when the app starts.

    Quota eviction records a source-mtime marker on each removed row so later
    scans do not immediately regenerate files that were deliberately removed.

    Sweeps ``.<id>.render.*.jpg.tmp`` orphans in ``working/`` first so a
    process kill during a prior on-demand extraction does not permanently
    consume disk outside the configured ceiling (quota accounting skips these
    files by design, so the sweep is their only cleanup path). Passes
    ``startup=True`` so a legacy ``working/<id>.jpg`` whose mtime happens to
    fall inside the concurrent-writer grace window is still reclaimed on the
    first pass — no cache writer can be active this early.
    """
    from raw_cache import sweep_abandoned
    from working_copy_cache import sweep_abandoned_render_tempfiles

    vireo_dir = media_root(app.config["THUMB_CACHE_DIR"])
    sweep_abandoned_render_tempfiles(vireo_dir)
    sweep_abandoned(vireo_dir)
    db = Database(app.config["DB_PATH"])
    try:
        evict_working_copy_cache_if_over_quota(db, vireo_dir, startup=True)
    finally:
        db.close()


def _sweep_abandoned_transient_originals(app):
    """Reclaim non-cacheable ``/original`` renditions the process orphaned.

    When ``_serve_generated_original`` streams a rendition too large for the
    quota (or when the quota is zero), it moves the file into
    ``<vireo_dir>/originals/.<id>.transient.*.jpg`` and unlinks it in the
    generator's ``finally`` block after streaming. A process kill or crash
    during that stream leaves the ``.transient.*.jpg`` behind: working-copy
    eviction only scans ``working/`` and cannot see it, so repeated
    interrupted requests can accumulate arbitrary bytes outside the quota
    with no other cleanup path.
    """
    vireo_dir = media_root(app.config["THUMB_CACHE_DIR"])
    originals_dir = os.path.join(vireo_dir, "originals")
    if not os.path.isdir(originals_dir):
        return
    try:
        with os.scandir(originals_dir) as entries:
            for entry in entries:
                try:
                    if not entry.is_file():
                        continue
                except OSError:
                    continue
                name = entry.name
                if not (
                    name.startswith(".")
                    and ".transient." in name
                    and name.endswith(".jpg")
                ):
                    continue
                try:
                    os.remove(entry.path)
                except OSError as exc:
                    log.warning(
                        "Could not remove abandoned transient rendition %s: %s",
                        entry.path, exc,
                    )
    except OSError as exc:
        log.warning(
            "Could not scan originals directory for transient renditions %s: %s",
            originals_dir, exc,
        )


def _run_startup_cache_maintenance(app):
    """Migrate and clean the on-disk caches, logging each phase's duration."""
    with _startup_phase("legacy preview cache scan"):
        _migrate_legacy_preview_cache(app)
    with _startup_phase("render cache version check"):
        _migrate_edit_math_render_caches(app)
    with _startup_phase("temporary original cleanup"):
        _sweep_abandoned_transient_originals(app)
    with _startup_phase("working copy cache cleanup and quota check"):
        _enforce_working_copy_cache_quota_at_startup(app)


@dataclass
class _AppWiring:
    """The per-app objects ``create_app`` builds and hands to the blueprints."""

    db_path: str
    get_db: object
    init_db: Database
    location_errors: LocationErrors
    render_cache: RenderCache
    photo_deletion: PhotoDeletion
    missing_originals: MissingOriginals
    visual_scope: VisualScope
    bulk_gps_locations: BulkGpsLocations
    inat_token_generation: InatTokenGeneration
    build_scan_work: object
    folder_moves: FolderMoves
    pipeline_chain: PipelineChain
    trash: TrashService
    suggestion_jobs: SuggestionJobs


def create_app(db_path, thumb_cache_dir=None, api_token=None, *, trash=None):
    """Create the Flask app for the Vireo photo browser.

    Args:
        db_path: path to the SQLite database
        thumb_cache_dir: path to thumbnail cache directory
        api_token: optional token required on /api/v1/* requests via the
            ``X-Vireo-Token`` header. When ``None`` (default), all /api/v1/*
            traffic is rejected with 401 — the token is expected to be
            supplied by ``main()`` after calling ``runtime.generate_token``.
        trash: the ``services.trash.TrashService`` every delete of
            originals goes through (``PhotoDeletion`` and the audit,
            duplicates and move-cleanup routes). ``None`` (default) builds
            the real one; tests pass a fake.
    """
    app = _new_configured_app(db_path, thumb_cache_dir, api_token)

    # Schema creation and migrations are startup work, never request work.
    # `:memory:` is the development exception because each SQLite connection
    # owns a distinct database and therefore must initialize itself.
    with _startup_phase("catalog schema check and migrations"):
        ensure_schema(db_path)

    _run_startup_cache_maintenance(app)

    # Request hooks live in web.app_hooks; ``_get_db`` is the per-request
    # catalog connection every blueprint factory receives.
    _get_db = functools.partial(app_hooks.get_request_db, db_path)
    # Endpoints that skip the library mutation reservation. Mutable: the
    # /api/v1 alias loop at the end of create_app adds ``v1_<view>`` for
    # every aliased endpoint listed here, so headless clients get the same
    # exemptions.
    _reservation_exempt_endpoints = set(app_hooks.RESERVATION_EXEMPT_ENDPOINTS)
    app_hooks.register_app_hooks(
        app,
        get_db=_get_db,
        get_runner=lambda: app._job_runner,
        reservation_exempt_endpoints=_reservation_exempt_endpoints,
    )

    # Location error responses shared by the location, place, and batch
    # routes (``web.location_edits``); built once around ``json_error``.
    location_errors = LocationErrors(
        json_error=json_error, photo_not_found_error=photo_not_found_error,
    )

    # Render/preview cache invalidation (services.render_cache).
    render_cache = RenderCache(app.config)
    app._preview_workers = PreviewWorkers(
        render_edit_preview_job, threads=app.config.get('EDIT_PREVIEW_THREADS', 2),
    )

    trash = trash or TrashService()
    # Batch delete and the post-delete cache sweep (services.photo_deletion).
    photo_deletion = PhotoDeletion(app.config, trash=trash)

    # Startup catalog, its repairs, the job runner and the background passes.
    # Missing Originals is built here, before the shared services below:
    # FolderMoves, build_scan_work and PipelineChain capture
    # ``missing_originals.invalidate`` at construction.
    with _startup_phase("catalog repairs and background job setup"):
        init_db, missing_originals = _start_app_runtime(app, db_path)
        app._job_runner.hold_requested = app_hooks.hold_requested

    wiring = _build_shared_services(
        app,
        db_path=db_path,
        get_db=_get_db,
        init_db=init_db,
        location_errors=location_errors,
        render_cache=render_cache,
        photo_deletion=photo_deletion,
        missing_originals=missing_originals,
        trash=trash,
    )

    # -- Blueprints --
    # Per-app service methods are passed as bound methods at registration;
    # pure helpers are imported by the blueprint modules themselves. The
    # registration order below is the order the blueprints are added to the
    # app, and it ends with the photos blueprint, which the /api/v1 alias
    # loop needs registered.
    serve_original_photo, serve_photo_preview = _register_core_blueprints(
        app, wiring,
    )
    _register_library_blueprints(app, wiring)
    _register_browse_blueprints(app, wiring)
    _register_file_blueprints(app, wiring)
    _register_job_blueprints(app, wiring)
    _register_photo_blueprints(
        app, wiring, serve_original_photo, serve_photo_preview,
    )

    _register_v1_aliases(app, _reservation_exempt_endpoints)
    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        app_hooks.start_after_first_request(app, app._kickoff_preview_cache_maintenance)
        app_hooks.start_after_first_request(app, app._kickoff_catalog_backup_offload)
        app_hooks.start_after_first_request(app, functools.partial(update_resume.start, app))

    return app


def _new_configured_app(db_path, thumb_cache_dir, api_token):
    """The bare Flask app with every ``app.config`` value create_app sets."""
    app = Flask(
        __name__, template_folder=os.path.join(os.path.dirname(__file__), "templates")
    )
    # Source checkouts can change while the server is running. Static scripts
    # already follow disk changes, so recheck the matching templates as well.
    if not getattr(sys, "frozen", False):
        app.config["TEMPLATES_AUTO_RELOAD"] = True
    app.config["DB_PATH"] = db_path
    app.config["COMPUTATION_CACHE_DIR"] = default_path("computation_cache")
    app.config["THUMB_CACHE_DIR"] = thumb_cache_dir or default_path("thumbnails")
    app.config["API_TOKEN"] = api_token
    app.config["TRUSTED_HOSTS"] = ["localhost", "127.0.0.1", "::1"]
    app.config["BROWSER_SESSION_COOKIE"] = "vireo_session"
    app.config["BROWSER_SESSION_TOKEN"] = secrets.token_urlsafe(32)
    app.config["BROWSER_AUTH_ENABLED"] = (
        os.environ.get("VIREO_DISABLE_BROWSER_AUTH") != "1"
    )
    app.config["REQUIRE_EXIFTOOL_FOR_IMPORT"] = (
        os.environ.get("VIREO_REQUIRE_EXIFTOOL_FOR_IMPORT", "1") != "0"
    )
    app.config["CARD_CLEANUP_DIR"] = os.path.join(
        os.path.dirname(os.path.abspath(db_path)), "card_cleanup"
    )
    # Built here rather than on first request: a check-then-set in the request
    # path lets two concurrent first requests each build their own store, and a
    # token handed out by whichever store loses the race is never found again.
    # The endpoint would then silently re-derive the whole comparison — the
    # multi-second cost this store exists to avoid.
    app.config["ID_CONFLICTS_SNAPSHOTS"] = id_conflicts.SnapshotStore()
    return app


def _start_app_runtime(app, db_path):
    """Open the startup catalog, run its repairs, and start the job runner.

    Returns ``(init_db, missing_originals)``. Also sets the ``app._*``
    runtime attributes (job runner, log broadcaster, sync lock, the Missing
    Originals state, the backfill kickoffs) and starts the startup
    background threads and timers unless
    ``VIREO_DISABLE_STARTUP_BACKFILL_TIMERS`` is set.
    """
    # Load user config (e.g. HF token) on startup
    import config as cfg

    startup_cfg = cfg.load()
    if startup_cfg.get("hf_token"):
        os.environ["HF_TOKEN"] = startup_cfg["hf_token"]

    # Initialize job runner, log broadcaster, and default collections
    _t0 = time.time()
    init_db = Database(
        db_path,
        initialize_schema=(db_path == ":memory:"),
    )
    log.info("Database init took %.2fs", time.time() - _t0)
    # Startup/maintenance passes; the per-app instance caches the startup
    # taxonomy parse so overlapping one-time migrations and the immediate
    # background species pass do not each parse taxonomy.json.
    startup = startup_tasks.StartupTasks(app, db_path, init_db)
    # Ordered one-shot catalog repairs and config migrations. They run before
    # the first request so no page renders a row they are about to change.
    startup.run_catalog_repairs()

    # Keep taxonomy typing and duplicate-species repair fresh in the
    # background. Wildlife classification eligibility is stored separately
    # on photos; species marking no longer materializes a Wildlife keyword.
    import threading

    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        threading.Thread(target=startup.mark_species, daemon=True).start()

    missing_originals = _start_missing_originals(app, db_path)

    app._job_runner = JobRunner(db=init_db)

    # XMP sidecars are read-modify-written files; serialize sync jobs so
    # repeated clicks cannot race while touching the same sidecar.
    app._sync_job_lock = threading.Lock()
    app._log_broadcaster = LogBroadcaster(buffer_size=500)
    app._log_broadcaster.install()

    app._highlight_rankings = CatalogReadCache(capacity=1)
    app._browse_summary_cache = CatalogReadCache()
    app._cleanup_app_resources = _start_catalog_backups(app, db_path, startup)
    app._start_thumbnail_recheck = startup.start_thumbnail_recheck
    app._kickoff_preview_cache_maintenance = startup.kickoff_preview_cache_maintenance
    app._kickoff_catalog_backup_offload = startup.kickoff_catalog_backup_offload
    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        startup.schedule_retained_cache_maintenance()

    # Live progress of the most recent new-images walk, keyed by
    # (db_path, workspace_id). Written by the walk's progress callback and
    # read by the GET/POST endpoints so a ``pending`` response can say
    # "38,000 files checked, 2,100 new so far" instead of a bare spinner —
    # the transparency the banner-click path needs on multi-minute walks
    # over large network volumes. Values are per-spawn dicts; a new walk
    # replaces the key wholesale, so readers never see torn state.
    app._new_images_walk_progress = {}

    # Working copies are generated by imports, scans, and on-demand reads.
    # Do not warm the library-wide cache at startup: it consumes disk and
    # CPU for photos the user has not requested.

    _schedule_startup_backfills(app, startup)

    return init_db, missing_originals


def _start_catalog_backups(app, db_path, startup):
    """Build the daily catalog backup schedule; return the app cleanup.

    The returned cleanup stops the schedule before the job runner shuts
    down, so no backup starts against a runner that is closing.
    """
    from services.catalog_backups import CatalogBackups

    app._catalog_backups = CatalogBackups(
        db_path, lambda: app._job_runner,
        media_dir=media_root(app.config["THUMB_CACHE_DIR"]),
    )
    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        app._catalog_backups.schedule()

    def cleanup_app_resources(job_timeout=10.0):
        app._highlight_rankings.close()
        app._browse_summary_cache.close()
        app._catalog_backups.stop()
        if "publishing_schedule" in app.extensions:
            app.extensions["publishing_schedule"].stop()
        if "library_sources" in app.extensions:
            app.extensions["library_sources"].stopped.set()
            app.extensions["library_sources"].wake.set()
        return startup.cleanup_app_resources(job_timeout=job_timeout)

    return cleanup_app_resources


def _apply_pending_catalog_restore(db_path, thumb_dir):
    """Finish a restore Settings prepared, before anything opens the catalog.

    Runs after the single-instance lock, so no other Vireo has the catalog
    open. A restore that could not put the previous catalog back raises:
    starting would create an empty catalog in its place. ``thumb_dir`` is
    the same value ``create_app`` receives, so the restore reaches the
    ``edit-masks/`` folder its snapshots belong in.
    """
    from services.catalog_backups import apply_pending_restore

    outcome = apply_pending_restore(db_path, media_dir=media_root(thumb_dir))
    if outcome is not None and not outcome["ok"]:
        log.error("Catalog restore did not happen: %s", outcome["error"])


def _start_missing_originals(app, db_path):
    """Build the Missing Originals service and start its folder-health loop."""
    import threading

    # Missing Originals scan cache and the folder-health loop. The app
    # attributes below are the service's own lock and dicts (not copies), so
    # code and tests that reach ``app._missing_originals_*`` see live state.
    # Built before FolderMoves, build_scan_work and PipelineChain, which
    # capture ``missing_originals.invalidate`` at construction.
    missing_originals = MissingOriginals(
        db_path=db_path,
        config=app.config,
        get_runner=lambda: app._job_runner,
    )
    app._missing_originals_lock = missing_originals.lock
    app._missing_originals_cache = missing_originals.cache
    app._missing_originals_inflight = missing_originals.inflight
    app._missing_originals_errors = missing_originals.errors
    app._missing_originals_generation = missing_originals.generation

    # Suppressed in tests via ``VIREO_DISABLE_STARTUP_BACKFILL_TIMERS``: the
    # ``app_and_db`` fixture seeds folders at fictional paths like
    # ``/photos/2024`` that don't exist on disk. After the 30s grace period
    # this loop calls ``folders.check_health`` on the tmp_path DB, sees the
    # paths missing, and flips folder status to ``'missing'`` — which causes
    # ``get_photos`` to filter the seeded photos out and any subsequent
    # assertion against them to fail with ``IndexError``. On the slow
    # Windows CI runner the full suite takes ~48 min, so by the time the
    # later predictions/photos tests reach the fixture the timer has long
    # since fired.
    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        threading.Thread(target=missing_originals.folder_health_loop, daemon=True).start()
    return missing_originals


def _schedule_startup_backfills(app, startup):
    """Expose the backfill kickoffs on ``app`` and arm their startup timers."""
    import threading

    # Taxon IDs for predictions made from label lists saved before lists
    # recorded them (see StartupTasks.kickoff_label_identity_backfill).
    # Ephemeral JobRunner job, skipped when no label set needs it.
    app._kickoff_label_identity_backfill = startup.kickoff_label_identity_backfill

    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        _label_identity_timer = threading.Timer(8.0, startup.kickoff_label_identity_backfill)
        _label_identity_timer.daemon = True
        _label_identity_timer.start()

    # The taxonomy file's taxa for a catalog that has none (see
    # StartupTasks.kickoff_taxa_load). A system JobRunner job, skipped when
    # the catalog has taxa or no current taxonomy file is on disk.
    app._kickoff_taxa_load = startup.kickoff_taxa_load

    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        _taxa_load_timer = threading.Timer(12.0, startup.kickoff_taxa_load)
        _taxa_load_timer.daemon = True
        _taxa_load_timer.start()

    # Thumbnails of unedited RAWs that show the darker working copy (see
    # StartupTasks.kickoff_stand_in_thumbnail_pass). A system JobRunner job,
    # skipped once a pass has found none left.
    app._kickoff_stand_in_thumbnail_pass = startup.kickoff_stand_in_thumbnail_pass

    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        _stand_in_timer = threading.Timer(20.0, startup.kickoff_stand_in_thumbnail_pass)
        _stand_in_timer.daemon = True
        _stand_in_timer.start()

    # Searchable EXIF values for photos written before the search-text
    # triggers existed (see StartupTasks.kickoff_exif_search_backfill).
    # Ephemeral JobRunner job, skipped when every photo is indexed.
    app._kickoff_exif_search_backfill = startup.kickoff_exif_search_backfill

    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        _exif_search_timer = threading.Timer(4.0, startup.kickoff_exif_search_backfill)
        _exif_search_timer.daemon = True
        _exif_search_timer.start()

    # The last-used workspace's stored Highlights ranking (see
    # StartupTasks.kickoff_highlight_ranking). A system JobRunner job,
    # skipped when the ranking already matches the catalog.
    app._kickoff_highlight_ranking = startup.kickoff_highlight_ranking

    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        _highlight_ranking_timer = threading.Timer(2.0, startup.kickoff_highlight_ranking)
        _highlight_ranking_timer.daemon = True
        _highlight_ranking_timer.start()


def _build_shared_services(
    app, *, db_path, get_db, init_db, location_errors, render_cache,
    photo_deletion, missing_originals, trash,
):
    """Per-app services shared by several blueprints, gathered with the rest."""
    # Resolves visual-search clauses; owns the per-app query-text
    # embedding cache, so every route shares one instance.
    visual_scope = VisualScope()

    # Bulk EXIF-GPS location flows (services.gps_locations), bound to
    # ``json_error`` and ``location_errors``.
    bulk_gps_locations = BulkGpsLocations(
        json_error=json_error, location_errors=location_errors,
    )

    # Shared by the iNaturalist and settings blueprints so a settings write
    # that changes ``inat_token`` supersedes an in-flight modal validation.
    # Only touched while holding ``config.settings_write_lock``.
    inat_token_generation = InatTokenGeneration()

    # Scan work and folder moves (services.scan_work, services.folder_moves).
    build_scan_work = functools.partial(
        scan_work.build_scan_work,
        get_runner=lambda: app._job_runner,
        db_path=db_path,
        config=app.config,
        invalidate_missing_originals=missing_originals.invalidate,
    )
    folder_moves = FolderMoves(
        get_runner=lambda: app._job_runner,
        get_db=get_db,
        db_path=db_path,
        config=app.config,
        invalidate_missing_originals=missing_originals.invalidate,
    )

    # The import→process→move chain; the after-process NAS move hands off
    # to ``folder_moves.enqueue_job``.
    pipeline_chain = PipelineChain(
        get_runner=lambda: app._job_runner,
        db_path=db_path,
        config=app.config,
        invalidate_missing_originals=missing_originals.invalidate,
        enqueue_move_folder_job=folder_moves.enqueue_job,
    )

    return _AppWiring(
        db_path=db_path,
        get_db=get_db,
        init_db=init_db,
        location_errors=location_errors,
        render_cache=render_cache,
        photo_deletion=photo_deletion,
        missing_originals=missing_originals,
        visual_scope=visual_scope,
        bulk_gps_locations=bulk_gps_locations,
        inat_token_generation=inat_token_generation,
        build_scan_work=build_scan_work,
        folder_moves=folder_moves,
        pipeline_chain=pipeline_chain,
        trash=trash,
        # The one edit-suggestions job per workspace and its queue.
        suggestion_jobs=SuggestionJobs(lambda: app._job_runner, db_path, app.config),
    )


def _register_core_blueprints(app, w):
    """Pages, highlights, Work Locally, jobs and media, in that order.

    Returns the registered ``/original`` and ``/preview`` views for the
    prepare-full-resolution job.
    """
    _get_db, db_path, missing_originals = w.get_db, w.db_path, w.missing_originals
    app.register_blueprint(create_pages_blueprint(_get_db))
    app.register_blueprint(create_operations_blueprint(_get_db, lambda: app._job_runner, db_path))
    app.register_blueprint(create_library_blueprint(
        _get_db, app.config, w.visual_scope, app._browse_summary_cache, w.render_cache,
        suggest_edits=w.suggestion_jobs.start_for_new_choice,
    ))
    app.register_blueprint(create_highlights_blueprint(
        _get_db, json_error, w.visual_scope, app._highlight_rankings,
        get_runner=lambda: app._job_runner, config=app.config,
        suggest_edits=w.suggestion_jobs.start_for_new_choice,
    ))
    app.register_blueprint(
        create_companion_separation_blueprint(_get_db, json_error, app.config))
    app.register_blueprint(create_representatives_blueprint(
        _get_db, lambda: app._job_runner, db_path, app.config["THUMB_CACHE_DIR"],
    ))
    app.register_blueprint(create_species_best_blueprint(
        _get_db, json_error, suggest_edits=w.suggestion_jobs.start_for_new_choice,
    ))
    app.register_blueprint(
        create_local_workspace_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            media_root(app.config["THUMB_CACHE_DIR"]),
            invalidate_missing_originals=lambda ws_id: missing_originals.invalidate(
                workspace_ids=[ws_id]
            ),
            trash=w.trash,
        )
    )
    app.register_blueprint(
        create_local_folder_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            media_root(app.config["THUMB_CACHE_DIR"]),
            invalidate_missing_originals=missing_originals.invalidate,
            trash=w.trash,
        )
    )
    app.register_blueprint(
        create_jobs_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            lambda: app.config["THUMB_CACHE_DIR"],
        )
    )
    app.register_blueprint(
        create_media_blueprint(
            _get_db,
            json_error,
            db_path,
            app.config,
            get_runner=lambda: app._job_runner,
            invalid_preview_cache_paths=w.render_cache.invalid_preview_cache_paths,
            clear_preview_cache_invalid=w.render_cache.clear_preview_cache_invalid,
            render_edit_preview=app._preview_workers.render,
            cancel_edit_preview=app._preview_workers.cancel,
        )
    )
    # The prepare-full-resolution job calls the /original and /preview views
    # directly so its RAW/companion/edit fallbacks cannot drift from the
    # lightbox's.
    serve_original_photo = app.view_functions["media.serve_original_photo"]
    serve_photo_preview = app.view_functions["media.serve_photo_preview"]
    return serve_original_photo, serve_photo_preview


def _register_library_blueprints(app, w):
    """Labels and review through settings, iNaturalist and folders, in order."""
    _get_db, db_path, missing_originals = w.get_db, w.db_path, w.missing_originals
    photo_deletion = w.photo_deletion
    app.register_blueprint(create_photo_labels_blueprint(_get_db, json_error))
    app.register_blueprint(create_photo_review_blueprint(
        _get_db, json_error, suggest_edits=w.suggestion_jobs.start_for_new_choice,
    ))
    app.register_blueprint(create_import_reviews_blueprint(_get_db, lambda: app._job_runner, json_error))
    app.register_blueprint(create_review_snapshots_blueprint(_get_db, lambda: app._job_runner, json_error))
    app.register_blueprint(create_life_list_blueprint(_get_db, json_error, w.visual_scope))
    app.register_blueprint(
        create_audit_blueprint(
            _get_db,
            json_error,
            app.config,
            cleanup_cached_files_for_deleted_photos=(
                photo_deletion.cleanup_cached_files_for_deleted_photos
            ),
            invalidate_missing_originals=missing_originals.invalidate,
            get_runner=lambda: app._job_runner,
            trash=w.trash,
        )
    )
    app.register_blueprint(
        create_settings_blueprint(
            _get_db,
            json_error,
            app.config,
            advance_inat_token_generation=w.inat_token_generation.advance,
            start_catalog_backup_offload=app._kickoff_catalog_backup_offload,
        )
    )
    app.register_blueprint(
        create_inat_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            app.config,
            token_generation=w.inat_token_generation,
            visual=w.visual_scope,
        )
    )
    app.register_blueprint(
        create_storage_blueprint(_get_db, json_error, db_path, app.config,
                                 get_runner=lambda: app._job_runner, trash=w.trash)
    )
    app.register_blueprint(create_catalog_backups_blueprint(
        _get_db, json_error, catalog_backups=app._catalog_backups,
    ))
    app.register_blueprint(
        create_catalog_blueprint(
            _get_db,
            json_error,
            ALL_PAGES,
            get_runner=lambda: app._job_runner,
            invalidate_missing_originals=missing_originals.invalidate,
            new_images_walk_progress=app._new_images_walk_progress,
        )
    )
    app.register_blueprint(
        create_folders_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            build_scan_work=w.build_scan_work,
            cleanup_cached_files_for_deleted_photos=(
                photo_deletion.cleanup_cached_files_for_deleted_photos
            ),
            invalidate_missing_originals=missing_originals.invalidate,
        )
    )


def _register_browse_blueprints(app, w):
    """Capture time and system through collections and dashboard, in order."""
    _get_db, db_path = w.get_db, w.db_path
    app.register_blueprint(create_capture_time_blueprint(_get_db, json_error))
    app.register_blueprint(
        create_remote_setup_blueprint(_get_db, json_error, app.config)
    )
    app.register_blueprint(create_editing_blueprint(_get_db, json_error))
    app.register_blueprint(create_photo_versions_blueprint(_get_db, json_error, app.config))
    app.register_blueprint(create_species_blueprint(_get_db, json_error, db_path))
    app.register_blueprint(
        create_system_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            app.config,
            get_log_broadcaster=lambda: app._log_broadcaster,
        )
    )
    app.register_blueprint(
        create_misses_blueprint(
            _get_db, json_error, resolve_visual=w.visual_scope.resolve,
        )
    )
    app.register_blueprint(
        create_browse_blueprint(
            _get_db, json_error, visual_scope=w.visual_scope, summary_cache=app._browse_summary_cache,
        )
    )
    app.register_blueprint(
        create_predictions_blueprint(
            _get_db, json_error, app.config, visual_scope=w.visual_scope,
        )
    )
    app.register_blueprint(create_encounters_blueprint(_get_db, json_error, db_path))
    app.register_blueprint(create_identity_alternatives_blueprint(_get_db, json_error, db_path))
    # Registered before the /api/v1 alias loop, which aliases two of
    # these endpoints by their ``collections.``-qualified names.
    app.register_blueprint(create_collections_blueprint(
        _get_db, json_error, missing_originals_payload=w.missing_originals.payload,
    ))
    app.register_blueprint(create_dashboard_blueprint(_get_db, json_error))


def _register_file_blueprints(app, w):
    """Sync, moves, duplicates and card cleanup, in that order."""
    _get_db, db_path, missing_originals = w.get_db, w.db_path, w.missing_originals
    folder_moves = w.folder_moves
    app.register_blueprint(
        create_sync_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
        )
    )
    app.register_blueprint(create_move_cleanup_blueprint(
        _get_db, lambda: app._job_runner, json_error,
        w.trash, folder_moves.guard_error,
    ))
    app.register_blueprint(create_moves_blueprint(_get_db, json_error))
    app.register_blueprint(create_archive_blueprint(
        _get_db, lambda: app._job_runner, json_error, db_path,
        folder_moves.guard_error, missing_originals.invalidate,
    ))
    app.register_blueprint(
        create_duplicates_blueprint(
            _get_db,
            json_error,
            trash=w.trash,
            cleanup_cached_files_for_deleted_photos=(
                w.photo_deletion.cleanup_cached_files_for_deleted_photos
            ),
            invalidate_missing_originals=missing_originals.invalidate,
        )
    )
    app.register_blueprint(
        create_card_cleanup_blueprint(
            _get_db, json_error, lambda: app._job_runner, db_path, app.config,
        )
    )


def _register_job_blueprints(app, w):
    """Models and caches through imports, keywords, locations and batch."""
    _get_db, db_path, missing_originals = w.get_db, w.db_path, w.missing_originals
    app.register_blueprint(create_update_resume_blueprint(_get_db, lambda: app._job_runner))
    app.register_blueprint(
        create_models_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            count_keywords=lambda: w.init_db.keywords.count(),
        )
    )
    app.register_blueprint(
        create_caches_blueprint(
            _get_db, json_error, db_path, app.config,
            start_thumbnail_recheck=app._start_thumbnail_recheck,
        )
    )
    import config
    from google_photos import GooglePhotos
    from services.publication_rules import PublishingSchedule

    google = GooglePhotos(config.CONFIG_PATH)
    media = media_root(app.config["THUMB_CACHE_DIR"])
    schedule = PublishingSchedule(google, db_path, media, w.visual_scope, lambda: app._job_runner)
    app.extensions["publishing_schedule"] = schedule
    app.register_blueprint(create_ebird_blueprint(_get_db, w.visual_scope))
    app.register_blueprint(create_google_blueprint(
        _get_db, lambda: app._job_runner, db_path, media, google, w.visual_scope,
    ))
    if not os.environ.get("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS"):
        schedule.schedule()
    app.register_blueprint(
        create_export_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            app.config,
            resolve_visual=w.visual_scope.resolve,
        )
    )
    app.register_blueprint(
        create_pipeline_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            app.config,
            catalog_revision=app._browse_summary_cache.revision,
            invalidate_missing_originals=missing_originals.invalidate,
        )
    )
    app.register_blueprint(
        create_imports_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            app.config,
            invalidate_missing_originals=missing_originals.invalidate,
            enqueue_process_job=w.pipeline_chain.enqueue_process_job,
            chain_after_move=w.pipeline_chain.chain_after_move,
            guard_move_folder=w.folder_moves.guard_error,
            sync_job_lock=app._sync_job_lock,
        )
    )
    app.register_blueprint(create_videos_blueprint(_get_db, lambda: app._job_runner, db_path))
    app.register_blueprint(create_keywords_blueprint(_get_db, json_error))
    app.register_blueprint(
        create_locations_blueprint(
            _get_db,
            json_error,
            location_errors=w.location_errors,
            visual=w.visual_scope,
            normalize_photo_id_list=w.bulk_gps_locations.normalize_photo_id_list,
            bulk_gps_location_source_ids=w.bulk_gps_locations.source_ids,
        )
    )
    app.register_blueprint(
        create_batch_blueprint(
            _get_db,
            json_error,
            location_errors=w.location_errors,
            bulk_gps_location_payload=w.bulk_gps_locations.payload,
            run_batch_delete=w.photo_deletion.run_batch_delete,
            invalidate_missing_originals=missing_originals.invalidate,
        )
    )


def _register_photo_blueprints(app, w, serve_original_photo, serve_photo_preview):
    """The photo data API, edit recipes, history and the job launchers."""
    _get_db, db_path, missing_originals = w.get_db, w.db_path, w.missing_originals
    render_cache, folder_moves = w.render_cache, w.folder_moves
    # Registered before the /api/v1 alias loop, which aliases
    # ``photos.api_photos`` and ``photos.api_photo_detail``.
    app.register_blueprint(
        create_photos_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            app.config,
            visual_scope=w.visual_scope,
            missing_originals_payload=missing_originals.payload,
            start_missing_originals_scan=missing_originals.start_scan,
            invalidate_missing_originals=missing_originals.invalidate,
            run_batch_delete=w.photo_deletion.run_batch_delete,
            trash=w.trash,
        )
    )
    app.register_blueprint(
        create_photo_edit_recipes_blueprint(
            _get_db,
            json_error,
            app.config,
            invalidate_photo_render_cache=render_cache.invalidate_photo_render_cache,
        )
    )
    app.register_blueprint(
        create_edit_suggestions_blueprint(
            _get_db,
            json_error,
            app.config,
            get_runner=lambda: app._job_runner,
            suggestion_jobs=w.suggestion_jobs,
            invalidate_photo_render_cache=render_cache.invalidate_photo_render_cache,
        )
    )
    app.register_blueprint(
        create_history_blueprint(
            _get_db,
            json_error,
            db_path,
            invalidate_photo_render_cache=render_cache.invalidate_photo_render_cache,
        )
    )
    app.register_blueprint(
        create_photo_location_keywords_blueprint(
            _get_db, json_error, location_errors=w.location_errors,
        )
    )
    app.register_blueprint(
        create_job_launchers_blueprint(
            _get_db,
            json_error,
            lambda: app._job_runner,
            db_path,
            app.config,
            invalidate_missing_originals=missing_originals.invalidate,
            run_batch_delete=w.photo_deletion.run_batch_delete,
            build_scan_work=w.build_scan_work,
            pending_local_workspace_transition=(
                folder_moves.pending_local_workspace_transition
            ),
            guard_move_folder=folder_moves.guard_error,
            start_move_folder_job=folder_moves.start_job,
            # Late-bound so they resolve whichever views create_app holds
            # when a job runs, not when the app is built.
            serve_original_photo=lambda *args, **kwargs: serve_original_photo(
                *args, **kwargs
            ),
            serve_photo_preview=lambda *args, **kwargs: serve_photo_preview(
                *args, **kwargs
            ),
            sync_job_lock=app._sync_job_lock,
        )
    )


# --- /api/v1/* aliases over the stable subset of /api/* ---
# These are the endpoints advertised to external callers in docs/headless-api.md.
# Keep this list tight — expanding it locks the surface.
_V1_ALIASES = [
    # (v1 path, existing endpoint name, methods)
    ("/api/v1/review/imports", "import_reviews.start_import_review", ["POST"]),
    ("/api/v1/review/imports", "import_reviews.import_scorecards", ["GET"]),
    ("/api/v1/review/imports/queue", "import_reviews.import_queue", ["GET"]),
    ("/api/v1/review/imports/proposals", "import_reviews.review_proposals", ["POST"]),
    ("/api/v1/review/imports/apply", "import_reviews.apply_proposal", ["POST"]),
    ("/api/v1/review/imports/activity", "import_reviews.report_import_review", ["POST"]),
    ("/api/v1/review/photos", "review_snapshots.review_photos", ["POST"]),
    ("/api/v1/review/groups", "review_snapshots.review_groups", ["GET"]),
    ("/api/v1/photos", "photos.api_photos", ["GET"]),
    ("/api/v1/photos/<int:photo_id>", "photos.api_photo_detail", ["GET"]),
    ("/api/v1/collections", "collections.api_collections", ["GET"]),
    ("/api/v1/collections/<int:collection_id>/photos",
     "collections.api_collection_photos", ["GET"]),
    ("/api/v1/keywords", "keywords.api_keywords", ["GET"]),
    ("/api/v1/photos/analysis-readiness", "photos.api_selected_analysis_readiness", ["POST"]),
    ("/api/v1/photos/analysis-retry", "photos.api_selected_analysis_retry", ["POST"]),
    # Flag writes for headless reviewers; both take optional ``source`` and
    # ``reason`` so a decision records who made it and why.
    ("/api/v1/photos/<int:photo_id>/flag", "photo_review.set_flag", ["POST"]),
    ("/api/v1/batch/flag", "photo_review.set_flags", ["POST"]),
    # Burst adjudication for headless reviewers: the evidence pack around a
    # photo or for an explicit selection, the 1:1 focus crop it links to,
    # and every burst in a folder with its coverage and ambiguity.
    ("/api/v1/photos/<int:photo_id>/burst-evidence",
     "photos.api_photo_burst_evidence", ["GET"]),
    ("/api/v1/photos/burst-evidence",
     "photos.api_selected_photos_burst_evidence", ["POST"]),
    ("/api/v1/photos/species-evidence",
     "photos.api_species_review_evidence", ["POST"]),
    ("/api/v1/photos/<int:photo_id>/mask-review", "photos.api_review_subject_mask", ["PUT"]),
    ("/api/v1/photos/<int:photo_id>/focus-crop", "media.serve_focus_crop", ["GET"]),
    ("/api/v1/photos/contact-sheet", "media.serve_contact_sheet", ["GET"]),
    ("/api/v1/folders/<int:folder_id>/bursts", "folders.api_folder_bursts", ["GET"]),
    # Preview or confirm species keyword changes on an encounter transition.
    ("/api/v1/encounters/species", "encounters.api_encounter_species", ["POST"]),
    ("/api/v1/encounters/species/bulk", "encounters.api_encounter_species_bulk", ["POST"]),
    # The best photo of each species within a scope, and the choice that
    # says one photo is the best of a species among others.
    ("/api/v1/species-best", "species_best.api_species_best", ["GET"]),
    ("/api/v1/species-best/choose", "species_best.api_species_best_choose", ["POST"]),
]


def _register_v1_aliases(app, reservation_exempt_endpoints):
    """Add the ``/api/v1`` aliases; runs after every blueprint is registered.

    Adds ``v1_<view>`` to ``reservation_exempt_endpoints`` (the set
    ``register_app_hooks`` holds) for each alias of an exempt endpoint.
    """
    for v1_path, endpoint_name, methods in _V1_ALIASES:
        view = app.view_functions.get(endpoint_name)
        if view is None:
            raise RuntimeError(
                f"Cannot alias {v1_path}: endpoint '{endpoint_name}' not registered"
            )
        # Blueprint endpoints are aliased under their bare view name so the
        # v1 endpoint names stay ``v1_<view>`` whichever module owns the route.
        v1_endpoint = f"v1_{endpoint_name.rpartition('.')[2]}"
        app.add_url_rule(
            v1_path,
            endpoint=v1_endpoint,
            view_func=view,
            methods=methods,
        )
        # An alias is exempt from the library mutation reservation exactly
        # when the view it aliases is, so the two surfaces can't drift.
        if endpoint_name in reservation_exempt_endpoints:
            reservation_exempt_endpoints.add(v1_endpoint)


def _emit_incompatible_database_exit(e):
    # Both --load-taxonomy and create_app open the catalog; either can trip
    # ensure_schema's newer-DB guard, and both need the same guided exit so
    # the desktop launcher gets a structured signal instead of a raw
    # traceback.
    import sys as _sys
    if getattr(e, "newer", False):
        log.error(
            "Cannot open database at %s: it was created by a newer "
            "version of Vireo than this build supports. Update Vireo to "
            "its latest version to open this catalog. Underlying error: %s",
            e.db_path, e.cause,
        )
    else:
        log.error(
            "Cannot open database at %s: it is from an incompatible older "
            "version of Vireo. Back it up and remove it to start fresh "
            "(e.g. `mv %s %s.bak`), then relaunch. Underlying error: %s",
            e.db_path, e.db_path, e.db_path, e.cause,
        )
    _sys.stderr.write(json.dumps({
        "error": "incompatible_database",
        "db_path": e.db_path,
        "reason": str(e),
        "newer": getattr(e, "newer", False),
    }) + "\n")
    raise SystemExit(3) from e


def _emit_migration_backup_exit(e):
    # ensure_schema refused to migrate because the pre-migration backup
    # could not be written. The catalog is unchanged. Mirror the
    # startup_failed signal create_app's broad-exception handler emits,
    # so the sidecar host surfaces a controlled dialog instead of a raw
    # traceback.
    import sys as _sys
    log.error(
        "Vireo could not back up %s before schema migration: %s",
        e.db_path, e.cause,
    )
    _sys.stderr.write(json.dumps({
        "error": "startup_failed",
        "reason": str(e),
    }) + "\n")
    raise SystemExit(2) from e


def _parse_main_args():
    parser = argparse.ArgumentParser(description="Vireo Photo Browser")
    parser.add_argument(
        "--db",
        default=default_path("database"),
        help="Path to SQLite database",
    )
    parser.add_argument(
        "--thumb-dir",
        default=default_path("thumbnails"),
        help="Path to thumbnail cache directory",
    )
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument(
        "--headless",
        action="store_true",
        help="Run without opening a browser; write runtime.json and enable "
             "the /api/v1 API. Use this when invoking the sidecar directly "
             "from scripts or agents.",
    )
    parser.add_argument(
        "--mcp",
        action="store_true",
        help="Serve the Model Context Protocol over stdio for Claude Code, "
             "Claude Desktop and other MCP clients, talking to the running "
             "Vireo through its API. Does not start a Vireo instance.",
    )
    parser.add_argument(
        "--load-taxonomy",
        action="store_true",
        help="Download and import the iNaturalist taxonomy, then exit",
    )
    parser.add_argument("--startup-recovery", help=argparse.SUPPRESS)
    parser.add_argument("--uninstall-cleanup", help=argparse.SUPPRESS)
    parser.add_argument(
        "--migrate-storage", choices=("preview", "apply", "rollback"),
        help="Preview or apply an offline storage migration, or roll back an interrupted one, then exit",
    )
    parser.add_argument(
        "--check-exiftool",
        action="store_true",
        help="Verify the bundled/system ExifTool, print its version, and exit",
    )
    return parser.parse_args()


def _check_exiftool_and_exit():
    """``--check-exiftool``: print the ExifTool version (or why not) and exit."""
    from metadata import exiftool_status

    status = exiftool_status()
    if status["available"]:
        print(status["version"] or "unknown")
        raise SystemExit(0)
    print(status.get("error") or status.get("hint") or "ExifTool unavailable", file=sys.stderr)
    raise SystemExit(1)


def _load_taxonomy_and_exit(db_path):
    """``--load-taxonomy``: import the iNaturalist taxonomy, then exit."""
    from db import Database
    from taxonomy import fetch_common_names, load_taxonomy, seed_informal_groups
    # Run the newer-schema guard before Database(args.db) executes any
    # legacy DDL/ALTERs against a catalog stamped by a future Vireo build.
    # create_app takes this same check through ensure_schema; keep the two
    # entry points in sync so `--load-taxonomy` can't corrupt a newer DB.
    try:
        ensure_schema(db_path)
    except IncompatibleDatabaseError as e:
        _emit_incompatible_database_exit(e)
    except MigrationBackupError as e:
        # The pre-migration backup failed (full disk, read-only volume,
        # permission denied). ensure_schema has not touched the catalog, so
        # emit the same structured startup_failed signal create_app's
        # broad-exception handler uses instead of letting a raw traceback
        # escape this CLI entry point.
        _emit_migration_backup_exit(e)
    db = Database(db_path)
    log.info("Loading taxonomy tree from iNaturalist...")
    stats = load_taxonomy(db)
    log.info("  Taxonomy: %d taxa loaded, %d skipped", stats['loaded'], stats['skipped'])
    log.info("Fetching common names from iNat API (this may take a few minutes)...")
    cn_stats = fetch_common_names(db)
    log.info("  Common names: %d taxa updated", cn_stats['updated'])
    log.info("Seeding informal groups...")
    ig_stats = seed_informal_groups(db)
    log.info("  Informal groups: %d groups created", ig_stats['groups_created'])
    log.info("Done.")
    raise SystemExit(0)


def _reserve_single_instance_or_exit():
    """Take the single-instance slot and register the cleanup that frees it."""
    from runtime import (
        acquire_single_instance,
        delete_runtime_json,
        release_single_instance,
    )

    # Atomically reserve the single-instance slot BEFORE any heavy
    # initialization. Reserving up-front (rather than writing runtime.json
    # at the end of startup) closes the race where two near-simultaneous
    # launches both see an empty slot and both start serving.
    try:
        status, info = acquire_single_instance(pid=os.getpid())
    except OSError as e:
        # Filesystem fault opening the lock file (unreadable ~/.vireo,
        # permission denied, etc). Surface the real cause rather than
        # misreporting as already_running — the two need different
        # remediation.
        import sys as _sys
        _sys.stderr.write(json.dumps({
            "error": "startup_failed",
            "reason": str(e),
        }) + "\n")
        raise SystemExit(2) from e
    if status == "conflict":
        import sys as _sys
        _sys.stderr.write(json.dumps({
            "error": "already_running",
            "port": info.get("port"),
            "pid": info.get("pid"),
        }) + "\n")
        raise SystemExit(1)

    # Register cleanup immediately after acquiring the slot so a crash
    # during initialization still releases the reservation lock and any
    # runtime.json we may have written.
    import atexit
    import signal as _signal

    def _cleanup_runtime_state():
        delete_runtime_json()
        release_single_instance()

    atexit.register(_cleanup_runtime_state)
    _signal.signal(_signal.SIGTERM, lambda *_: (_cleanup_runtime_state(), os._exit(0)))


def _create_app_or_exit(args, api_token):
    """``create_app`` with the structured startup-failure exits."""
    try:
        app = create_app(
            db_path=args.db, thumb_cache_dir=args.thumb_dir, api_token=api_token,
        )
    except IncompatibleDatabaseError as e:
        # The database file predates a schema change this build can't migrate.
        # Fail fast with actionable guidance instead of letting a raw
        # OperationalError traceback escape (which the sidecar host only sees
        # as "did not become healthy within 30s"). The atexit/SIGTERM cleanup
        # registered by _reserve_single_instance_or_exit releases the single-instance lock and runtime.json
        # on this exit, so a retry isn't blocked by a stale reservation.
        _emit_incompatible_database_exit(e)
    except Exception as e:  # broad: startup boundary; any failure becomes the structured startup_failed exit
        # Any other failure to build the app is still a fatal startup error
        # (corrupt-but-not-stale DB, missing/locked resource, an unexpected
        # bug, ...). Emit the same structured signal the lock-fault path uses
        # so the desktop launcher can surface an actionable dialog instead of
        # leaving the user with a blank window or a generic 30s health-check
        # timeout. The full traceback still goes to the log for diagnosis.
        import sys as _sys
        log.exception("Vireo failed to start while initializing the app")
        _sys.stderr.write(json.dumps({
            "error": "startup_failed",
            "reason": str(e) or e.__class__.__name__,
        }) + "\n")
        raise SystemExit(2) from e
    return app


def _log_startup_banner(args, port):
    import config as cfg
    startup_cfg = cfg.load()
    log.info("=" * 50)
    log.info("Vireo starting on http://localhost:%d", port)
    log.info("  Database: %s", args.db)
    log.info("  Thumbnails: %s", args.thumb_dir)
    log.info("  Threshold: %.0f%%  Grouping: %ds  Similarity: %.0f%%",
             config_value(startup_cfg, "classification_threshold") * 100,
             config_value(startup_cfg, "grouping_window_seconds"),
             config_value(startup_cfg, "similarity_threshold") * 100)
    if startup_cfg.get("hf_token"):
        log.info("  HuggingFace token: configured")
    log.info("=" * 50)


def _open_browser_when_ready(port):
    """Open the browser once the server answers, polling for up to 5 s."""
    import http.client
    import threading
    import urllib.request

    def _open_browser():
        url = f"http://localhost:{port}"
        for _ in range(50):  # try for up to 5 seconds
            try:
                urllib.request.urlopen(url, timeout=0.1)
                webbrowser.open(url)
                return
            except (OSError, http.client.HTTPException):
                # Server not accepting connections yet; poll again.
                time.sleep(0.1)
        log.warning("Server did not answer on %s within 5s; not opening a browser", url)

    threading.Thread(target=_open_browser, daemon=True).start()


def main():
    """Start the selected server mode and publish its runtime identity."""
    log.info("Startup: Python application imports complete")
    args = _parse_main_args()
    if args.startup_recovery is not None:
        from services.startup_recovery import run_recovery
        raise SystemExit(run_recovery(args.startup_recovery))
    if args.uninstall_cleanup is not None:
        from services.uninstall import run_cleanup
        raise SystemExit(run_cleanup(args.uninstall_cleanup))
    if args.migrate_storage:
        from services.storage_migration import run_cli
        raise SystemExit(run_cli(args.migrate_storage))
    initialize_layout()
    _setup_file_logging()

    if args.mcp:
        # Not an instance: no port, no runtime.json, no single-instance
        # guard. The MCP client owns this process's lifetime.
        from mcp_server import main as serve_mcp
        serve_mcp()
        return

    if args.check_exiftool:
        _check_exiftool_and_exit()

    if args.headless:
        args.no_browser = True

    if args.load_taxonomy:
        _load_taxonomy_and_exit(args.db)

    # Resolve port: --port 0 means pick a random free port
    port = args.port
    if port == 0:
        import socket
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]

    from runtime import (
        generate_token,
        write_runtime_json,
    )

    with _startup_phase("single-instance reservation"):
        _reserve_single_instance_or_exit()
    with _startup_phase("pending catalog restore check"):
        _apply_pending_catalog_restore(args.db, args.thumb_dir)

    api_token = generate_token()
    mode = "headless" if args.headless else "gui"

    # Snapshot the build before catalog initialization. Later Git or manifest
    # lookups can see a new checkout or bundle while this process still runs
    # the code it loaded at startup.
    version = _application_version()
    build_commit = _application_build_commit()
    app = _create_app_or_exit(args, api_token)

    # Startup banner
    _log_startup_banner(args, port)

    # Open browser after server is ready, not before
    if not args.no_browser:
        _open_browser_when_ready(port)

    write_runtime_json(
        port=port, pid=os.getpid(), version=version, build_commit=build_commit,
        db_path=args.db, token=api_token, mode=mode,
    )

    # Waitress uses a fixed thread pool (default 4). Each open SSE stream
    # (bottom-panel logs, job progress, import duplicate check) pins one
    # thread for its whole lifetime, so the pool must be sized well above
    # the plausible number of concurrent streams or page loads queue
    # behind them and the app appears frozen.
    from web.client_connection import serve
    from web.request_watch import REQUEST_WATCH

    REQUEST_WATCH.start()
    serve(app, host="127.0.0.1", port=port, threads=16)


if __name__ == "__main__":
    # In a PyInstaller bundle, multiprocessing workers re-execute this binary.
    # Without freeze_support, the child runs main() — argparse rejects the
    # `--multiprocessing-fork ...` argv (or the `-c` bootstrap), the child
    # exits, and the parent gets EOFError on the handshake socket. The
    # PyInstaller runtime hook installs a freeze_support that intercepts
    # those argv shapes and runs the worker bootstrap instead, but only
    # when we actually call it.
    import multiprocessing
    multiprocessing.freeze_support()
    # --pty-spawn-helper: pty setup shim dispatched by remote_setup's
    # install-key path. In the packaged (PyInstaller --onefile) build
    # sys.executable is this same binary, so remote_setup can't shell
    # out via `[python, "-c", helper]` and instead re-executes us with
    # this flag. Must run BEFORE argparse — the wrapped ssh argv follows
    # and would otherwise get rejected as unknown options.
    if len(sys.argv) >= 3 and sys.argv[1] == "--pty-spawn-helper":
        import fcntl
        import termios
        os.setsid()
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)
        a = termios.tcgetattr(0)
        a[3] &= ~(termios.ECHO | termios.ECHOE | termios.ECHOK
                  | termios.ECHONL)
        termios.tcsetattr(0, termios.TCSANOW, a)
        os.execvp(sys.argv[2], sys.argv[2:])
    main()
