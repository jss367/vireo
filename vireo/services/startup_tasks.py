"""App-construction and background maintenance passes.

``create_app`` runs a handful of self-healing passes around startup: the
ordered catalog repairs (``run_catalog_repairs``), the background thread that
imports keywords embedded in already-scanned files and then marks species,
the explicit thumbnail recheck, label-identity
and EXIF search backfill jobs, and the teardown that stops the job runner
and closes the startup database. ``StartupTasks`` owns them because they
share per-app state (the app, its database path and the startup connection).

This module decides *what* each pass does. Initial scheduling (the
``VIREO_DISABLE_STARTUP_BACKFILL_TIMERS`` guards, thread and timer start
points, delays and daemon flags) stays in ``create_app`` so startup ordering is
readable in one place. Retained-cache maintenance owns its recurring timer
so teardown can cancel it before stopping workers.

``metadata_repair_count`` (the Import page's repair readiness count) and
``utc_iso_now`` are plain functions with no per-app state.
"""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from db import Database
from job_runner.lineage import JobLineage
from services import highlight_rankings, workspace_config

if TYPE_CHECKING:
    from jobs import JobRunner, LogBroadcaster
    from services.preview_workers import PreviewWorkers
    from services.service_types import JobDict, JobResult, JsonDict

log = logging.getLogger(__name__)


class StartupApp(Protocol):
    """The members of the Flask app ``StartupTasks`` reads (set by ``create_app``)."""

    # Any: the Flask app config holds heterogeneous settings values.
    @property
    def config(self) -> Mapping[str, Any]: ...

    @property
    def _job_runner(self) -> JobRunner: ...

    @property
    def _log_broadcaster(self) -> LogBroadcaster: ...

    @property
    def _preview_workers(self) -> PreviewWorkers: ...


def _label_identity_backfill_is_noop(result: Mapping[str, Any]) -> bool:
    """Whether the label-identity backfill run should be dropped from history.

    A successfully processed label set stamps a repair marker in
    ``apply_label_set`` and records the labels iNaturalist did not match,
    so a run that reaches ``label_sets > 0`` has changed state even when
    no name matched. ``unidentified_labels_total`` is the user-visible
    "47 labels without a single matching iNaturalist species" count, so
    producing one is not a no-op either.
    """
    return not (
        result.get("label_sets")
        or result.get("labels_identified")
        or result.get("predictions_updated")
        or result.get("legacy_predictions_updated")
        or result.get("unidentified_labels_total")
        or result.get("errors")
    )


class StartupTasks:
    """Startup and maintenance passes bound to one app.

    ``app`` is read at call time (``app.config["THUMB_CACHE_DIR"]``,
    ``app._job_runner``, ``app._log_broadcaster``), so the instance can be
    built before those attributes are set. ``init_db`` is the startup
    connection ``create_app`` opened; ``db_path`` opens the
    short-lived connections background passes need.
    """

    def __init__(self, app: StartupApp, db_path: str, init_db: Database) -> None:
        self._app = app
        self._db_path = db_path
        self._init_db = init_db
        self._retained_cache_timer: threading.Timer | None = None
        self._retained_cache_stopped = threading.Event()

    def schedule_retained_cache_maintenance(self, delay: float = 10.0) -> None:
        """Visible, periodic maintenance, with work kept off request threads."""
        if self._retained_cache_stopped.is_set():
            return
        def launch() -> None:
            if self._retained_cache_stopped.is_set():
                return
            try:
                self._app._job_runner.start_singleton(
                    "retained-cache-maintenance", self._maintain_retained_caches,
                    workspace_id=None, singleton_key="retained-cache-maintenance",
                    lineage=JobLineage.system(
                        "Daily cleanup of generated files (previews, working "
                        "copies, analysis caches) Vireo can rebuild"
                    ),
                )
            except Exception:
                log.exception("Could not start retained generated-file maintenance")
            if not self._retained_cache_stopped.is_set():
                self.schedule_retained_cache_maintenance(24 * 60 * 60)

        self._retained_cache_timer = threading.Timer(delay, launch)
        self._retained_cache_timer.daemon = True
        if self._retained_cache_stopped.is_set():
            self._retained_cache_timer.cancel()
            return
        self._retained_cache_timer.start()

    def _maintain_retained_caches(self, job: JobDict) -> JsonDict:
        import config as cfg
        from catalog_result_files import result_files
        from services.result_files import delete_workspace_results
        from services.retained_cache import cleanup, source_verifier

        runner = self._app._job_runner
        def check_cancelled() -> None:
            # Source verification also polls inside the renderer guard.
            if runner.cancellation_requested(job["id"]):
                raise RuntimeError("Storage maintenance cancelled")
        def io_checkpoint() -> None:
            runner.wait_for_background_io(job["id"])
        def progress(current: int, total: int, path: str) -> None:
            runner.push_event(job["id"], "progress", {
                "current": current, "total": total,
                "current_file": os.path.basename(path), "phase": "Storage maintenance",
            })

        io_checkpoint()
        settings = {**cfg.load(), "THUMB_CACHE_DIR": self._app.config["THUMB_CACHE_DIR"],
                    "COMPUTATION_CACHE_DIR": self._app.config["COMPUTATION_CACHE_DIR"]}
        with Database(self._db_path) as db:
            result = cleanup(settings, db.storage.source_folder_paths(),
                             source_is_readable=source_verifier(
                                 db, settings, check_cancelled, read_checkpoint=io_checkpoint),
                             checkpoint=io_checkpoint, progress=progress)
            workspaces = db.workspaces.list_all()
            retired_total: dict[str, int] = {}
            for workspace in workspaces:
                io_checkpoint()
                db.set_active_workspace(workspace["id"])
                with db.transaction(immediate=True):
                    retired = db.prune_edit_history()
                for key, count in retired.items():
                    result[key] = result.get(key, 0) + count
                    retired_total[key] = retired_total.get(key, 0) + count
            result_workspace_ids = {ws_id for _path, _kind, ws_id in result_files(os.path.dirname(self._db_path))}
            orphans_removed: list[str] = []
            for ws_id in result_workspace_ids:
                io_checkpoint()
                # A workspace may have been created while the preceding
                # maintenance passes were running. Check current ownership
                # rather than deleting from the earlier workspace snapshot.
                if db.workspaces.get(ws_id) is None:
                    errors = delete_workspace_results(
                        os.path.dirname(self._db_path), ws_id, orphans_removed,
                    )
                    result["errors"].extend(errors)
                    result["errors_total"] += len(errors)
                    result["ok"] = result["ok"] and not errors
            result["orphan_results_removed"] = len(orphans_removed)
            result["noop"] = retained_maintenance_noop(result, retired_total)
            return result

    def run_catalog_repairs(self) -> None:
        """Run the ordered startup catalog repairs.

        Each pass is idempotent and cheap when there is nothing to repair.
        ``create_app`` calls this once, on the startup connection, before
        registering any route.
        """
        init_db = self._init_db
        # File-backed startup skips Database's schema initialization. Repair old
        # move parentage here too, before Browse can serve the stale hierarchy.
        with init_db.transaction(immediate=True):
            init_db.repair_stale_folder_parents()
        with init_db.transaction():
            repaired_location_ancestors = init_db.repair_misclassified_location_ancestors()
        if repaired_location_ancestors:
            log.info(
                "Restored %d location hierarchy nodes misclassified as taxonomy",
                repaired_location_ancestors,
            )
        # After the location repair, which retypes place nodes that legacy
        # marking had made taxonomy, so a restored place is no longer a twin.
        try:
            with init_db.transaction(immediate=True):
                init_db.merge_taxonomy_root_twins()
        except Exception:
            log.exception("Could not merge top-level species keyword twins")
        workspace_config.create_default_collections_for_all_workspaces(init_db)
        self.prune_collection_ids_of_missing_photos()

    def prune_collection_ids_of_missing_photos(self) -> list[JsonDict]:
        """Take photos that no longer exist out of every static collection.

        Every boot, not once behind a marker: deletes are covered at the
        source (``repositories.photo_row_deletion``), but a collection can
        still be saved with an id list captured before a delete (the filter
        bar or collection editor submitting rules it loaded earlier, a job
        saving the ids it gathered while photos were being deleted), and no
        delete-side hook sees that. The check reads every collection's rules
        and the catalog's photo ids, about 40 ms on a 100k-photo catalog
        with 90k collection entries, and writes nothing when there is
        nothing to remove. A hit is logged per collection, so a path that
        still leaks shows up in the log.
        """
        db = self._init_db
        started_at = time.time()
        try:
            with db.transaction():
                pruned = db.prune_collection_ids_of_missing_photos()
        except Exception:
            log.exception("Could not check collections for deleted photos")
            db.rollback()
            return []
        if not pruned:
            return []
        for entry in pruned:
            log.info(
                "Removed %d deleted photo(s) from collection %d %r (workspace %s)",
                entry["removed"], entry["collection_id"], entry["name"],
                entry["workspace_id"],
            )
        log.warning(
            "Removed %d entries for deleted photos from %d collection(s) in %.2fs",
            sum(entry["removed"] for entry in pruned), len(pruned),
            time.time() - started_at,
        )
        return pruned

    def mark_species_keywords(self, db: Database, log_label: str) -> None:
        """Load taxonomy and type keywords that name a species."""
        from taxonomy import load_local_taxonomy

        tax = load_local_taxonomy()
        if tax is None:
            log.debug("[%s] taxonomy not loaded; deferring species marking", log_label)
            return
        try:
            with db.transaction():
                updated = db.keyword_taxa.mark_species(tax)
            if updated:
                log.info("[%s] Marked %d keywords as species from taxonomy",
                         log_label, updated)
        except Exception:
            log.debug(
                "[%s] species marking failed", log_label, exc_info=True,
            )

    def mark_species(self) -> None:
        """Background keyword backfill and species marking on its own connection.

        The embedded-keyword backfill runs first so the species leaves it
        imports are typed by the marking pass right after it.
        """
        bg_db = None
        try:
            bg_db = Database(self._db_path)
        except Exception:
            log.debug("Could not open background db for species marking", exc_info=True)
            return
        try:
            self.backfill_embedded_keywords(bg_db)
            self.mark_species_keywords(bg_db, "background")
        finally:
            bg_db.close()

    def backfill_embedded_keywords(self, db: Database) -> int:
        """Import keywords Lightroom wrote inside already-scanned JPEG/DNG files.

        One-shot and ``db_meta``-gated (see ``scanner.backfill_embedded_keywords``):
        it reads the ExifTool output stored per photo, never the originals. Kept
        off the startup path because a large catalog has hundreds of candidate
        photos, each a few writes. A failure leaves the marker unset, so the
        next start retries.
        """
        from scanner import backfill_embedded_keywords

        started_at = time.time()
        try:
            imported = backfill_embedded_keywords(db)
        except Exception:
            log.exception("Embedded keyword backfill failed; will retry next start")
            db.rollback()
            return 0
        if imported:
            log.info(
                "Imported embedded keywords onto %d photos in %.2fs",
                imported, time.time() - started_at,
            )
        return imported

    def cleanup_app_resources(self, job_timeout: float = 10.0) -> bool:
        """Stop background jobs, uninstall the log broadcaster, close init_db.

        Returns whether the job runner shut down within ``job_timeout``.
        """
        app = self._app
        self._retained_cache_stopped.set()
        if self._retained_cache_timer:
            self._retained_cache_timer.cancel()
        app._preview_workers.close()
        try:
            jobs_stopped = app._job_runner.shutdown(timeout=job_timeout)
        except Exception:
            jobs_stopped = False
            log.exception("Failed to shut down background jobs cleanly")
        try:
            app._log_broadcaster.uninstall()
        except Exception:
            log.exception("Failed to uninstall log broadcaster during cleanup")
        try:
            self._init_db.close()
        except Exception:
            log.exception("Failed to close database during cleanup")
        return jobs_stopped

    def kickoff_preview_cache_maintenance(self) -> str:
        """Reconcile and enforce the preview quota outside app construction."""
        job_id, _joined, _snapshot = self._app._job_runner.start_singleton(
            "preview-cache-maintenance", self._maintain_preview_cache,
            singleton_key="preview-cache-maintenance", workspace_id=None,
            lineage=JobLineage.system(
                "Check preview cache records and enforce the disk quota after launch"
            ),
        )
        return job_id

    def _maintain_preview_cache(self, job: JobDict) -> JsonDict:
        from app_paths import media_root
        from preview_cache import evict_if_over_quota, reconcile_preview_cache

        runner = self._app._job_runner
        def checkpoint() -> None:
            if runner.is_cancelled(job["id"]):
                raise RuntimeError("Preview maintenance cancelled")
            runner.wait_for_background_io(job["id"])

        checkpoint()
        root = media_root(self._app.config["THUMB_CACHE_DIR"])
        with Database(self._db_path) as db:
            runner.push_event(job["id"], "progress", {"phase": "Checking preview cache records"})
            reconciled = reconcile_preview_cache(db, root, checkpoint=checkpoint)
            checkpoint()
            runner.push_event(job["id"], "progress", {"phase": "Enforcing preview cache quota"})
            evicted = evict_if_over_quota(db, root, checkpoint=checkpoint)
        return {
            "reconciled": reconciled, "evicted": evicted,
            "noop": not (reconciled or evicted),
            "summary": f"Corrected {reconciled:,} cache records or orphan files; evicted {evicted:,} previews",
        }

    def kickoff_catalog_backup_offload(self) -> str | None:
        """Move pre-upgrade catalog snapshots to the backup folder and prune.

        Returns the job id, or None when no backup folder is configured, in
        which case ``ensure_schema`` already pruned the snapshots beside the
        catalog. Runs after launch because the folder may be on a slow or
        stalled network volume that startup must not wait on.
        """
        import config as cfg

        backup_dir = (cfg.load().get("catalog_backup_dir") or "").strip()
        if not backup_dir:
            return None
        job_id, _joined, _snapshot = self._app._job_runner.start_singleton(
            "catalog-backups",
            lambda job: self._offload_catalog_backups(job, backup_dir),
            singleton_key="catalog-backups", workspace_id=None,
            config={"backup_dir": backup_dir},
            lineage=JobLineage.system(
                "Move catalog backups to the backup folder and keep the newest three"
            ),
        )
        return job_id

    def _offload_catalog_backups(self, job: JobDict, backup_dir: str) -> JsonDict:
        import catalog_backups
        from canonical_schema import SCHEMA_VERSION

        runner = self._app._job_runner
        def progress(name: str, done: int, total: int) -> None:
            if runner.is_cancelled(job["id"]):
                raise RuntimeError("Catalog backup move cancelled")
            job["progress"].update(current=done, total=total)
            runner.push_event(job["id"], "progress", {
                "current": done, "total": total, "unit": "bytes",
                "phase": f"Copying {name} to {backup_dir}",
            })

        moved = catalog_backups.offload(self._db_path, backup_dir, progress)
        removed: list[str] = []
        # Pruning when offload reported a collision could delete the very
        # snapshot pair the error told the user to compare: both copies carry
        # the same version, and the retention window counts versions across
        # both folders, so a collision on a version outside the newest three
        # removes both files. Leave the next successful run to prune.
        if not moved.errors and catalog_backups.backup_folder_problem(backup_dir) is None:
            removed = catalog_backups.prune(
                [os.path.dirname(os.path.abspath(self._db_path)), backup_dir],
                os.path.basename(self._db_path),
                SCHEMA_VERSION,
            )
        parts = []
        if moved.moved:
            parts.append(
                f"Moved {len(moved.moved)} catalog backup(s) "
                f"({moved.bytes_copied / 1e9:.1f} GB) to {backup_dir}"
            )
        if removed:
            parts.append(
                f"removed {len(removed)} older backup(s), keeping the newest "
                f"{catalog_backups.KEEP_BACKUPS}"
            )
        parts.extend(moved.errors)
        return {
            "ok": not moved.errors,
            "errors": moved.errors,
            "moved": moved.moved,
            "removed": removed,
            "noop": not (moved.moved or removed or moved.errors),
            "summary": "; ".join(parts) or "Catalog backups are already in place",
        }

    def start_thumbnail_recheck(self) -> JsonDict:
        """Start or join an explicit catalog-wide thumbnail record recheck."""
        job_id, joined, _snapshot = self._app._job_runner.start_singleton(
            "thumb_path_backfill", self._recheck_thumbnail_paths,
            singleton_key="thumbnail-recheck", workspace_id=None,
            config={"trigger": "user"},
        )
        result = {"job_id": job_id, "joined": joined}
        if joined and self._app._job_runner.cancellation_requested(job_id):
            result["cancelling"] = True
        return result

    def _recheck_thumbnail_paths(self, job: JobDict) -> JobResult:
        from thumbnails import backfill_thumb_paths

        runner = self._app._job_runner
        def progress(current: int, total: int) -> None:
            job["progress"].update(current=current, total=total)
            runner.push_event(job["id"], "progress", {
                "current": current, "total": total,
                "eta_key": "thumbnails", "phase": f"Checked {current:,} of {total:,} thumbnail records",
            })

        def cancel_check() -> bool:
            if runner.is_cancelled(job["id"]):
                return True
            runner.wait_for_background_io(job["id"])
            return runner.is_cancelled(job["id"])

        thumb_dir = self._app.config["THUMB_CACHE_DIR"]
        with Database(self._db_path) as db:
            result = backfill_thumb_paths(
                db, thumb_dir,
                progress_callback=progress, cancel_check=cancel_check,
            )
            if not result.get("unchecked"):
                self._replace_stand_ins_after_recheck(job, db, result, cancel_check)
            return result

    def _replace_stand_ins_after_recheck(
        self, job: JobDict, db: Database, result: JsonDict,
        cancel_check: Callable[[], bool],
    ) -> None:
        """Re-render stand-in thumbnails and fold the counts into ``result``."""
        import config as cfg
        from app_paths import media_root
        from config import config_value
        from thumbnail_repair import replace_stand_in_thumbnails

        runner = self._app._job_runner
        thumb_dir = self._app.config["THUMB_CACHE_DIR"]

        def progress(current: int, total: int, replaced: int) -> None:
            job["progress"].update(current=current, total=total)
            runner.push_event(job["id"], "progress", {
                "current": current, "total": total,
                "eta_key": "thumbnails", "phase": f"Checked {current:,} of {total:,} thumbnails for the "
                         f"camera image; re-rendered {replaced:,}",
            })

        user_cfg = cfg.load()
        stand_ins = replace_stand_in_thumbnails(
            db, thumb_dir, media_root(thumb_dir),
            size=config_value(user_cfg, "thumbnail_size"),
            quality=config_value(user_cfg, "thumbnail_quality"),
            progress_callback=progress, cancel_check=cancel_check,
        )
        result["stand_ins"] = {
            key: stand_ins[key]
            for key in (
                "checked", "replaced", "waiting", "missing", "undecodable",
                "unverified", "cancelled", "busy",
            )
        }
        result["summary"] = ". ".join(
            part for part in (result.get("summary"), stand_ins["summary"]) if part
        )

    def kickoff_stand_in_thumbnail_pass(self) -> None:
        """Replace thumbnails of unedited RAWs that show a working copy.

        A working copy is far darker than the camera rendering the rest of
        the app shows (see ``thumbnail_repair``). The pass reads originals,
        so it runs as a system JobRunner job (visible in the bottom panel
        and Jobs page). It runs at startup until a pass leaves no stand-in
        waiting for a drive, a few launches at most; after that Process and
        the explicit thumbnail recheck replace what is left.
        """
        import config as cfg
        from app_paths import media_root
        from config import config_value
        from thumbnail_repair import replace_stand_in_thumbnails, startup_pass_due

        db_path = self._db_path
        try:
            with Database(db_path) as check_db:
                due = startup_pass_due(check_db)
        except sqlite3.Error:
            log.exception("Stand-in thumbnails: pending check failed")
            return
        if not due:
            log.debug("Stand-in thumbnails: startup pass closed, skipping")
            return

        runner = self._app._job_runner
        thumb_dir = self._app.config["THUMB_CACHE_DIR"]

        def work(job: JobDict) -> JobResult:
            def progress(current: int, total: int, replaced: int) -> None:
                job["progress"].update(current=current, total=total)
                runner.push_event(job["id"], "progress", {
                    "current": current, "total": total,
                    "eta_key": "thumbnails", "phase": f"Checked {current:,} of {total:,} thumbnails; "
                             f"re-rendered {replaced:,} from the camera image",
                })

            def cancel_check() -> bool:
                if runner.is_cancelled(job["id"]):
                    return True
                runner.wait_for_background_io(job["id"])
                return runner.is_cancelled(job["id"])

            user_cfg = cfg.load()
            with Database(db_path) as thread_db:
                return replace_stand_in_thumbnails(
                    thread_db, thumb_dir, media_root(thumb_dir),
                    size=config_value(user_cfg, "thumbnail_size"),
                    quality=config_value(user_cfg, "thumbnail_quality"),
                    progress_callback=progress, cancel_check=cancel_check,
                )

        try:
            runner.start(
                "thumbnail-camera-rendering", work,
                config={"trigger": "startup"},
                lineage=JobLineage.system(
                    "At startup, RAW thumbnails had not all been checked for "
                    "ones that show the working copy instead of the camera image"
                ),
            )
        except (RuntimeError, ValueError, sqlite3.Error):
            log.exception("Failed to start the stand-in thumbnail job")

    def kickoff_label_identity_backfill(self) -> None:
        """Recover taxon IDs for predictions made from legacy label lists.

        Lists saved before they recorded identities leave BioCLIP predictions
        identified by name only, so a species whose name the taxonomy calls
        ambiguous shows up twice in review. See ``label_source_identities``.
        The pass re-queries iNaturalist, so it runs as a system JobRunner job
        (visible in the bottom panel and Jobs page) and only when a label set needs it;
        a list it could not reach stays pending for the next startup.
        """
        from label_source_identities import backfill, legacy_pass_needed, pending_label_sets

        app = self._app
        db_path = self._db_path
        check_db = None
        try:
            check_db = Database(db_path)
            pending = pending_label_sets(check_db) or legacy_pass_needed(check_db)
        except Exception:
            log.exception("Label list species IDs: pending check failed")
            return
        finally:
            if check_db is not None:
                check_db.close()
        if not pending:
            log.debug("Label list species IDs: nothing to recover, skipping")
            return

        runner = app._job_runner

        def work(job: JobDict) -> JobResult:
            thread_db = Database(db_path)
            try:
                def progress(current: int, total: int, phase: str) -> None:
                    job["progress"]["current"] = current
                    job["progress"]["total"] = total
                    runner.push_event(job["id"], "progress", {
                        "current": current, "total": total, "phase": phase,
                    })

                result = backfill(
                    thread_db, progress=progress,
                    cancel_check=lambda: runner.is_cancelled(job["id"]),
                )
                result["noop"] = _label_identity_backfill_is_noop(result)
                return result
            finally:
                thread_db.close()

        try:
            runner.start(
                "label-list-species-ids", work,
                config={"trigger": "startup"},
                lineage=JobLineage.system(
                    "At startup, predictions from a label list were missing "
                    "their iNaturalist species IDs"
                ),
            )
        except Exception:
            log.exception("Failed to start label list species ID job")


    def kickoff_taxa_load(self) -> None:
        """Load the taxonomy file into a catalog that has no taxa.

        The file can be on disk without its taxa in the catalog (see
        ``services.taxa_loading``), and then new species keywords get no
        taxon link. The load parses the whole file and holds one write
        transaction for about half a minute, so it runs as a system job
        and only when ``taxonomy_file_to_load`` names a file.
        """
        from services.taxa_loading import load_taxa_from_file, taxonomy_file_to_load

        db_path = self._db_path
        check_db = None
        try:
            check_db = Database(db_path)
            path = taxonomy_file_to_load(check_db)
        except (sqlite3.Error, OSError):
            log.exception("Taxa load: startup check failed")
            return
        finally:
            if check_db is not None:
                check_db.close()
        if path is None:
            log.debug("Taxa load: catalog has taxa or no current taxonomy file, skipping")
            return

        runner = self._app._job_runner

        def work(job: JobDict) -> JsonDict:
            thread_db = Database(db_path)
            try:
                def progress(message: str) -> None:
                    runner.push_event(job["id"], "progress", {
                        "current": 0, "total": 0, "current_file": message, "rate": 0, "phase": "Loading taxonomy",
                    })

                return load_taxa_from_file(thread_db, path, progress,
                                           report=lambda data: runner.push_event(job["id"], "progress", data))
            finally:
                thread_db.close()

        runner.start(
            "load-taxonomy", work,
            config={"trigger": "startup", "path": path},
            lineage=JobLineage.system(
                "At startup, the catalog had no taxa and a taxonomy file was on disk"
            ),
        )

    def kickoff_highlight_ranking(self) -> None:
        """Bring the last-used workspace's stored Highlights ranking up to date.

        Highlights reads a stored ranking (``services.highlight_rankings``).
        It is behind after an upgrade that changed the ranking rules, in a
        workspace never ranked, and when the catalog changed after it was
        last read. Ranking it here keeps that wait out of the first time the
        page is opened. A system JobRunner job, skipped when the ranking is
        current.
        """
        db_path = self._db_path
        try:
            with closing(Database(db_path)) as check_db:
                workspace_id = check_db.active_workspace_id
                behind = workspace_id is not None and highlight_rankings.pending(check_db)
        except (sqlite3.Error, OSError, RuntimeError):
            log.exception("Highlights ranking: startup check failed")
            return
        if not behind:
            log.debug("Highlights ranking: current, skipping")
            return

        def work(job: JobDict) -> JsonDict:
            with closing(Database(db_path)) as thread_db:
                thread_db.set_active_workspace(workspace_id)
                outcome = highlight_rankings.refresh(thread_db, retry_busy=True)
            return {
                "mode": outcome["mode"], "noop": outcome["mode"] == "current",
                "summary": highlight_rankings.OUTCOME_SUMMARIES[outcome["mode"]],
            }

        try:
            self._app._job_runner.start(
                "highlight-ranking", work, workspace_id=workspace_id,
                config={"trigger": "startup"},
                lineage=JobLineage.system(
                    "At startup, the stored Highlights ranking was behind the catalog"
                ),
            )
        except RuntimeError:
            log.exception("Failed to start the Highlights ranking job")

    def kickoff_exif_search_backfill(self) -> None:
        """Store searchable EXIF values for photos written before the triggers.

        Metadata search walks a photo's EXIF only when its stored tag values
        (``photo_exif_search_text``) contain the term; a photo without a row
        falls back to the slower raw-text check. Triggers cover every later
        EXIF write, so this pass only runs after an upgrade, or after a
        definition change empties the table. A system JobRunner job, so it
        shows in the bottom panel and Jobs page; skipped when nothing is unindexed.
        """
        db_path = self._db_path
        check_db = None
        try:
            check_db = Database(db_path)
            total = check_db.exif_search.count_unindexed()
        except Exception:
            log.exception("EXIF search backfill: pending check failed")
            return
        finally:
            if check_db is not None:
                check_db.close()
        if not total:
            log.debug("EXIF search backfill: nothing to index, skipping")
            return

        runner = self._app._job_runner

        def work(job: JobDict) -> JsonDict:
            thread_db = Database(db_path)
            try:
                indexed = 0
                after_id = 0
                job["progress"]["total"] = total
                while not runner.is_cancelled(job["id"]):
                    # Durable boundary: one batch, so scans writing EXIF
                    # are never held behind the whole pass.
                    with thread_db.transaction():
                        batch = thread_db.exif_search.index_batch(after_id, 500)
                    if batch is None:
                        break
                    after_id, count = batch
                    indexed += count
                    # Photos added meanwhile are indexed by the triggers, so
                    # the pass can index fewer than it counted, never more.
                    job["progress"]["current"] = min(indexed, total)
                    runner.push_event(job["id"], "progress", {
                        "current": job["progress"]["current"],
                        "total": total,
                        "eta_key": "metadata", "phase": f"Indexing photo metadata for search: "
                                 f"{job['progress']['current']:,} / {total:,} photos",
                    })
                log.info("EXIF search backfill: indexed %d photos", indexed)
                return {"indexed": indexed, "noop": not indexed}
            finally:
                thread_db.close()

        try:
            runner.start(
                "exif_search_backfill", work,
                config={"trigger": "startup"},
                lineage=JobLineage.system(
                    f"At startup, {total:,} photos had camera metadata not yet "
                    "indexed for search"
                ),
            )
        except Exception:
            log.exception("Failed to start EXIF search backfill job")


# Maintenance result fields that describe ordinary cache use rather than
# anything the pass did or could not do: what is left, and files kept
# because they were opened or rewritten since the walk.
_MAINTENANCE_CONTEXT_FIELDS = frozenset({
    "remaining_bytes", "kept_accessed_files", "kept_changed_files", "ok", "noop",
})


def retained_maintenance_noop(result: JsonDict, retired: Mapping[str, int]) -> bool:
    """Whether a storage-maintenance pass removed, retired and reported nothing.

    Fails safe: any nonzero count or nonempty list in the result counts as
    something to report unless it is ordinary-use context
    (``_MAINTENANCE_CONTEXT_FIELDS``). Removals, retired grouping snapshots,
    orphaned result files and errors count; so do files kept because their
    source could not be verified and paths rejected as outside their root,
    which the Jobs summary warns about. A counter added later is kept by
    default instead of silently dropping the run.
    """
    if result.get("ok") is False or any(retired.values()):
        return False
    for key, value in result.items():
        if key in _MAINTENANCE_CONTEXT_FIELDS or isinstance(value, bool):
            continue
        if isinstance(value, (int, float, str, list, dict)) and value:
            return False
    return True


def utc_iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def metadata_repair_count(db: Database, workspace_id: int, root_paths: Sequence[str] | None = None) -> int:
    # Don't filter by ``folders.status``: that column is only refreshed
    # by ``folders.check_health`` (10-minute loop or the manual
    # "check missing folders" flow), so a workspace whose drive was
    # unplugged and is now reconnected still reads as ``status='missing'``
    # until then. The readiness endpoint fires as soon as the Import
    # page opens; if we filtered by ``status``, users would see 0
    # repairable photos and the repair route would 409 with "no
    # photos need metadata repair" even though ``os.path.isdir`` would
    # let the repair job scan them.
    #
    # ``root_paths`` scopes the count to real-time reachable roots
    # (based on ``os.path.isdir``). When a workspace mixes an offline
    # drive with photos missing EXIF and a separate reachable drive
    # with no repairable rows, an unscoped count combined with a
    # non-empty ``reachable_roots`` list would enable the Repair
    # button and start a job that finishes without ever touching the
    # offline photos, so the button keeps offering a repair that never
    # happens. The scoped count reflects only what the repair pass would
    # actually process. ``None`` gives the unscoped, workspace-wide
    # figure.
    rows = db.photo_visibility.metadata_repair_rows(workspace_id, root_paths)

    # A database row is only repairable when its original still exists.
    # The incremental repair scan discovers files from disk, so counting
    # a deleted/moved original here would leave the Repair button enabled
    # forever for a job that can never visit that row. Enumerate each
    # candidate folder once instead of statting every photo individually;
    # this keeps readiness responsive for large degraded imports.
    from image_loader import is_excluded_scan_path

    folder_files: dict[int, set[str] | None] = {}
    repairable = 0
    for row in rows:
        folder_id = row["folder_id"]
        folder_path = row["folder_path"]
        if folder_id not in folder_files:
            if is_excluded_scan_path(folder_path):
                folder_files[folder_id] = None
            else:
                try:
                    with os.scandir(folder_path) as entries:
                        folder_files[folder_id] = {
                            entry.name for entry in entries if entry.is_file()
                        }
                except OSError:
                    # The folder disappeared or became unreadable after
                    # root reachability was checked. Treat its rows as
                    # unavailable rather than offering a no-op repair.
                    folder_files[folder_id] = None

        names = folder_files[folder_id]
        if names is None:
            continue
        filename = row["filename"]
        if filename in names:
            repairable += 1
            continue
        # Preserve the filesystem's own case and Unicode matching rules
        # for a catalog name that did not compare byte-for-byte with the
        # directory entry (notably default APFS and NTFS volumes).
        if os.path.isfile(os.path.join(folder_path, filename)):
            repairable += 1
    return repairable
