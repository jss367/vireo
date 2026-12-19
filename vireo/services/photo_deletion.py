"""Batch photo deletion shared by the sync, batch and job delete endpoints.

``PhotoDeletion.run_batch_delete`` is the one implementation behind
``/api/batch/delete``, the batch-delete job and the job launchers: it moves
files to the Trash (or deletes them permanently), removes catalog rows only
once a photo's files reached the requested end state, prunes the pipeline
cache and sweeps cached thumbnails, previews and working copies.
``PhotoDeletion.cleanup_cached_files_for_deleted_photos`` is that cache sweep
on its own, also used by the audit, duplicates and folders routes after they
drop rows.

Nothing here touches ``request`` or builds an HTTP response. ``create_app``
builds one ``PhotoDeletion`` around the app's ``services.trash.TrashService``,
which moves files to the Trash and supplies the mount-identity checks
(``snapshot_parent_device`` / ``path_confirmed_gone``) permanent delete
brackets each removal with.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, TypedDict, cast

from services import catalog_deletion
from services.offline_removal import OfflineRemoval
from sql_chunks import chunked

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict
    from services.trash import PathOutcome, TrashService

log = logging.getLogger(__name__)

# A photo row's ``(folder_id, filename, folder_path, companion_path)`` when
# its files were resolved; the catalog step deletes the row only if it still
# matches.
PhotoIdentity = tuple[int, str, str, str | None]

# A ``run_batch_delete`` progress event (``phase``, counts, ``detail``, ...).
DeleteProgress = Callable[["JsonDict"], None]


class BatchDeleteResult(TypedDict):
    """What ``run_batch_delete`` returns to the routes and the delete job."""

    ok: bool
    deleted: int
    trashed: int
    trash_failed: list[JsonDict]
    failed_photo_ids: list[int]


class CatalogRemoval(TypedDict):
    """What ``_BatchDeleteRun.remove_catalog_rows`` removed (or skipped)."""

    deleted: int
    ids: list[int]
    files: list[JsonDict]
    skipped_ids: list[int]


def reraise_fatal_cleanup_error(exc: BaseException) -> None:
    """Re-raise interrupts that best-effort cleanup must never swallow."""
    if isinstance(exc, (KeyboardInterrupt, GeneratorExit)):
        raise exc


class PhotoDeletion:
    """Photo deletion bound to one app's config and ``TrashService``.

    ``config`` is the app's config mapping; ``THUMB_CACHE_DIR`` is read on
    every call, as it was when this lived in ``create_app``.
    """

    # Any: the Flask app config holds heterogeneous settings values.
    def __init__(self, config: Mapping[str, Any], *, trash: TrashService) -> None:
        self._config = config
        self._trash = trash

    def cleanup_cached_files_for_deleted_photos(
        self, files: Sequence[JsonDict], progress_callback: Callable[[int, int, str], None] | None = None,
    ) -> None:
        try:
            # Imported lazily: a broken ``preview_cache`` import (e.g. a moved
            # packaged executable) must be logged, not fail the delete.
            from preview_cache import catalog_masks_directory, cleanup_cached_files_for_deleted_photos
            cleanup_cached_files_for_deleted_photos(
                self._config["THUMB_CACHE_DIR"], files,
                progress_callback=progress_callback,
                masks_dir=catalog_masks_directory(self._config["DB_PATH"]),
            )
        except BaseException as exc:
            reraise_fatal_cleanup_error(exc)
            log.exception("Failed to clean cached files after delete")

    def run_batch_delete(
        self, db: Database, photo_ids: object, mode: str = "vireo", include_companions: bool = False,
        progress_callback: DeleteProgress | None = None, *, confirm_permanent: bool = False,
        offline_confirmation: object = None,
    ) -> BatchDeleteResult:
        """Delete photos using the same phases for sync and job endpoints.

        ``disk_permanent`` unlinks originals with no Trash copy, so it runs
        only with ``confirm_permanent=True``: the caller's statement that the
        user was asked about this permanent delete and agreed. Without it the
        call raises before any file or row is touched.

        Only photos visible in ``db``'s active workspace are acted on: photos
        are global, so an id from another workspace would otherwise let one
        workspace delete (or trash) another's originals. Ids that are not
        visible are dropped before anything is resolved.

        Disk modes keep a photo's catalog row until its files reach the
        requested end state, so a failed Trash is retried by photo id. There
        is deliberately no retry by raw path: the catalog row is what vouches
        for a file, and a client-supplied path has nothing to vouch for it.
        """
        run = _BatchDeleteRun(self, db, mode, progress_callback)

        if not photo_ids:
            raise ValueError("photo_ids required")
        if not isinstance(photo_ids, (list, tuple)):
            raise ValueError("photo_ids must be a list")
        if mode not in ("vireo", "disk", "disk_permanent"):
            raise ValueError("mode must be 'vireo', 'disk', or 'disk_permanent'")
        unconfirmed = permanent_delete_error(mode, confirm_permanent)
        if unconfirmed:
            raise ValueError(unconfirmed)
        requested_ids = []
        for raw_id in photo_ids:
            # ``int(raw_id)`` would silently truncate a float like ``1.9``
            # to ``1``: the workspace filter would then accept photo 1 and
            # the mode could delete it and its original even though the
            # caller never asked for it. Require an actual int (matching
            # ``parse_selection_photo_ids``).
            if isinstance(raw_id, bool) or not isinstance(raw_id, int):
                raise ValueError("photo_ids must be integers")
            requested_ids.append(raw_id)
        photo_ids = db.photo_visibility.visible_photo_ids(requested_ids)
        if not photo_ids:
            run.emit("Finishing", 1, 1)
            return _catalog_only_result(0)

        # Catalog removal sweeps offline originals too. Explicit disk deletion
        # keeps its existing Trash and permanent-delete confirmation flow.
        if mode == "vireo":
            result = run.remove_catalog_rows(
                photo_ids, expand_companions=include_companions,
                offline=OfflineRemoval(self._config["THUMB_CACHE_DIR"], offline_confirmation),
            )
            run.emit("Finishing", 1, 1)
            return _catalog_only_result(result["deleted"])

        return run.delete_from_disk(photo_ids, include_companions)


PERMANENT_DELETE_UNCONFIRMED = (
    "Permanent delete was not confirmed. Files deleted this way cannot be "
    "recovered, so ask first and send confirm_permanent: true."
)


def permanent_delete_error(mode: object, confirm_permanent: object) -> str | None:
    """Why a delete request may not run, or ``None`` when it may.

    Only ``disk_permanent`` needs the confirmation, and only the JSON value
    ``true`` gives it: a truthy string or number is a malformed request, not
    an answer from the user.
    """
    if mode == "disk_permanent" and confirm_permanent is not True:
        return PERMANENT_DELETE_UNCONFIRMED
    return None


def _catalog_only_result(deleted: int) -> BatchDeleteResult:
    """The result of a run that touched no file on disk."""
    return {
        "ok": True,
        "deleted": deleted,
        "trashed": 0,
        "trash_failed": [],
        "failed_photo_ids": [],
    }


@dataclass
class _DiskTargets:
    """What a disk-mode delete resolved, before any file is touched."""

    ids: list[int]
    primary_paths: dict[int, str]
    identity: dict[int, PhotoIdentity]
    extra_companions: dict[int, set[str]]


@dataclass
class _DiskOutcome:
    """Which files and photos reached the requested end state on disk."""

    trashed: int
    companion_success: set[str]
    companion_failures: list[JsonDict]
    primary_success: set[str]
    primary_failures: list[JsonDict]
    successful_ids: list[int]
    failed_ids: list[int]


class _BatchDeleteRun:
    """One ``run_batch_delete`` call: its progress events and disk tally."""

    def __init__(
        self, deletion: PhotoDeletion, db: Database, mode: str, progress_callback: DeleteProgress | None,
    ) -> None:
        self._deletion = deletion
        self.db = db
        self.mode = mode
        self.progress_callback = progress_callback
        self.disk_phase: str | None = None
        self.disk_total = 0
        self.disk_paths_finished = 0

    def emit(
        self, phase: str | None, current: int = 0, total: int = 0, current_file: str = "", detail: str = "",
        failed: int = 0, stage_failures: Mapping[str, int] | None = None,
    ) -> None:
        if self.progress_callback:
            payload: JsonDict = {
                "phase": phase,
                "current": current,
                "total": total,
                "current_file": current_file,
                "detail": detail,
                "failed": failed,
            }
            # ``stage_failures`` lets a single emit attribute failure counts
            # to specific stages so the frontend does not have to rely on
            # a specific per-stage emit having arrived first. The disk and
            # catalog phases each report their own count while Finishing
            # sends the merged map, so a dropped intermediate event cannot
            # silently promote a partial stage to green complete.
            if stage_failures:
                payload["stage_failures"] = dict(stage_failures)
            self.progress_callback(payload)

    def remove_catalog_rows(
        self, ids: Sequence[int], *, expand_companions: bool,
        revalidate_identity: Mapping[int, PhotoIdentity] | None = None,
        offline: OfflineRemoval | None = None,
    ) -> CatalogRemoval:
        """Atomically remove resolved catalog rows, then clean caches.

        ``revalidate_identity`` is an optional ``{photo_id: (folder_id,
        filename, folder_path)}`` map captured at the start of the disk
        operation. When provided, each row is re-checked inside the delete
        transaction and skipped if any of those three fields has changed
        since — a concurrent ``/api/jobs/move-photos`` can commit a new
        ``folder_id`` while the disk-delete's stale-path
        ``os.path.isfile`` check is already reporting "gone", and a
        concurrent ``/api/jobs/move-folder`` can leave ``folder_id`` and
        ``filename`` unchanged while renaming the underlying
        ``folders.path``. Deleting by id alone in either case would
        discard the row for a photo that now lives at a completely
        different path. Skipped ids are returned as ``skipped_ids`` so
        the caller can surface them alongside filesystem failures.
        """
        db = self.db
        result: CatalogRemoval = {
            "deleted": 0, "ids": [], "files": [], "skipped_ids": [],
        }
        skipped_ids: list[int] = []
        total = len(ids)
        prepared = 0
        self.emit(
            "Removing from Vireo", 0, total,
            detail="Preparing database changes; nothing is committed yet.",
        )
        revalidating = bool(revalidate_identity)
        # One unit for every chunk. When revalidating it takes the write
        # lock up front (``immediate``) so no other writer (notably
        # move-photos or move-folder) can commit an identity change between
        # the revalidation SELECT and the DELETE that follows. Without it, a
        # move committed after the SELECT but before the DELETE would let us
        # delete a row that no longer matches the identity we verified.
        with db.transaction(immediate=revalidating):
            if revalidating:
                ids_to_delete = self._revalidated_ids(
                    ids, revalidate_identity, skipped_ids,
                )
            else:
                ids_to_delete = list(ids)

            if offline is not None:
                offline.check(db, ids_to_delete, companions=expand_companions)
            for chunk in chunked(ids_to_delete):
                chunk_result = catalog_deletion.delete_photos(
                    db, chunk,
                    include_companions=expand_companions,
                )
                result["deleted"] += chunk_result["deleted"]
                result["ids"].extend(chunk_result["ids"])
                result["files"].extend(chunk_result["files"])
                prepared += len(chunk)
                self.emit(
                    "Removing from Vireo", min(prepared, total), total,
                    detail=(
                        "Preparing database changes; nothing is committed yet."
                    ),
                )
        result["skipped_ids"] = skipped_ids

        self.emit(
            "Removed from Vireo", result["deleted"], result["deleted"],
            detail="Database changes committed.",
        )
        self._clean_up_after_catalog_removal(result)
        return result

    def _revalidated_ids(
        self, ids: Sequence[int], revalidate_identity: Mapping[int, PhotoIdentity], skipped_ids: list[int],
    ) -> list[int]:
        """The ids whose row still matches ``revalidate_identity``.

        Runs inside ``remove_catalog_rows``'s write transaction; ids whose
        identity changed are appended to ``skipped_ids``.
        """
        verified_ids: list[int] = []
        for chunk in chunked(ids):
            current = {
                row["id"]: (
                    row["folder_id"],
                    row["filename"],
                    row["folder_path"],
                    row["companion_path"],
                )
                for row in self.db.photo_visibility.deletion_identity_rows(chunk)
            }
            for photo_id in chunk:
                expected = revalidate_identity.get(photo_id)
                actual = current.get(photo_id)
                if actual is None:
                    # Row already gone — a concurrent delete beat
                    # us to it. The requested end state already
                    # holds, so treat it as successfully deleted
                    # rather than a stale identity we couldn't
                    # verify. Reporting it in ``failed_photo_ids``
                    # here would leave the client showing a photo
                    # that is absent from both catalog and disk
                    # until reload.
                    continue
                if expected is not None and actual == expected:
                    verified_ids.append(photo_id)
                else:
                    skipped_ids.append(photo_id)
        return verified_ids

    def _clean_up_after_catalog_removal(self, result: CatalogRemoval) -> None:
        """Prune the pipeline cache and sweep cached files for removed rows."""
        self.emit("Pruning pipeline cache", 0, 1)
        try:
            catalog_deletion.prune_pipeline_cache_for_ids(self.db, result["ids"])
        except BaseException as exc:
            reraise_fatal_cleanup_error(exc)
            log.exception("Failed to prune pipeline cache after delete")
        self.emit("Pruning pipeline cache", 1, 1)

        def cache_progress(current: int, total_files: int, filename: str) -> None:
            self.emit("Cleaning cached files", current, total_files, filename)

        self.emit("Cleaning cached files", 0, len(result["files"]))
        self._deletion.cleanup_cached_files_for_deleted_photos(
            result["files"], progress_callback=cache_progress,
        )

    def delete_from_disk(self, photo_ids: Sequence[int], include_companions: bool) -> BatchDeleteResult:
        """Disk modes: change the files, then remove the rows that made it."""
        targets = self._resolve_disk_targets(photo_ids, include_companions)

        self.disk_phase = (
            "Moving files to Trash"
            if self.mode == "disk" else "Deleting files permanently"
        )
        all_disk_paths = list(dict.fromkeys(
            [
                path for paths_for_id in targets.extra_companions.values()
                for path in paths_for_id
            ]
            + list(targets.primary_paths.values())
        ))
        self.disk_total = len(all_disk_paths)
        self.emit(self.disk_phase, 0, self.disk_total)

        self.disk_paths_finished = 0
        outcome = self._change_files(targets)
        trash_failed = self._filesystem_failures(targets, outcome)
        failed_ids = outcome.failed_ids

        disk_failed_photos = len(failed_ids)
        self.emit(
            self.disk_phase, self.disk_total, self.disk_total,
            detail=(
                f"{len(outcome.successful_ids)} photo(s) ready for catalog removal; "
                f"{disk_failed_photos} retained after filesystem errors."
            ),
            failed=disk_failed_photos,
            stage_failures={"files": disk_failed_photos},
        )
        result = self.remove_catalog_rows(
            outcome.successful_ids,
            expand_companions=False,
            revalidate_identity=targets.identity,
        )
        # Rows whose identity changed between resolve and catalog-removal
        # weren't deleted — surface them alongside filesystem failures so
        # the client keeps them visible and doesn't report them as trashed.
        skipped_ids = result.get("skipped_ids", []) or []
        catalog_failed_photos = len(skipped_ids)
        if skipped_ids:
            failed_ids = self._retain_moved_photos(
                skipped_ids, failed_ids, trash_failed, targets, result,
            )
        self.emit(
            "Finishing", 1, 1,
            failed=len(failed_ids),
            stage_failures={
                "files": disk_failed_photos,
                "catalog": catalog_failed_photos,
            },
        )
        return {
            "ok": True,
            "deleted": result["deleted"],
            "trashed": outcome.trashed,
            "trash_failed": trash_failed,
            "failed_photo_ids": failed_ids,
        }

    def _resolve_disk_targets(self, photo_ids: Sequence[int], include_companions: bool) -> _DiskTargets:
        """Resolve each photo's files and identity for a disk-mode delete.

        Disk modes resolve paths without changing SQLite. A photo's catalog
        row is removed only after its primary file reached the requested end
        state. A companion without its own photo row is processed first; if
        that fails, its primary is left untouched and its row remains
        retryable.
        """
        resolved = self.db.photos.resolve_for_delete(
            photo_ids, include_companions=include_companions,
        )
        files = resolved["files"]
        primary_paths = {
            f["photo_id"]: os.path.join(f["folder_path"], f["filename"])
            for f in files
        }
        # Snapshot each row's identity so the catalog-removal step can verify
        # the row still points at the same file it did when we resolved paths.
        # Without this, a concurrent /api/jobs/move-photos can commit a new
        # folder_id and remove the source file mid-run; our stale-path
        # os.path.isfile would then read "already gone" and we would delete
        # a row that now represents the moved file at a different location.
        # The folder_path is included so a concurrent /api/jobs/move-folder,
        # which keeps folder_id and filename unchanged while renaming
        # ``folders.path``, is also caught — otherwise the row would still be
        # deleted even though the copied file remains at the new path.
        # ``companion_path`` is included so a concurrent scan that pairs a
        # RAW with a JPEG mid-delete (scanner.py: ``UPDATE photos SET
        # companion_path`` on the primary, ``DELETE FROM photos`` on the
        # merged companion) is also caught — otherwise the primary's tuple
        # would still match, and we'd trash only the pre-pair paths and
        # remove the primary row, orphaning the newly-paired companion file
        # on disk with no catalog entry.
        resolved_identity = {
            f["photo_id"]: (
                f["folder_id"], f["filename"], f["folder_path"],
                f["companion_path"],
            )
            for f in files
        }
        catalog_primary_paths = set(primary_paths.values())
        extra_companions: dict[int, set[str]] = {}
        if include_companions:
            for f in files:
                companion_path = f.get("companion_path")
                if not companion_path:
                    continue
                # ``companion_path`` is stored as either a relative filename
                # inside the same folder or an absolute path (see the same
                # resolution in new_images.py:35-40). Joining an absolute
                # path with the folder path would silently target the wrong
                # file — the disk op would either fail or, worse, trash the
                # wrong photo without ever pruning the correct catalog row.
                companion = (
                    companion_path if os.path.isabs(companion_path)
                    else os.path.join(f["folder_path"], companion_path)
                )
                if companion not in catalog_primary_paths:
                    extra_companions.setdefault(f["photo_id"], set()).add(companion)
        return _DiskTargets(
            ids=resolved["ids"],
            primary_paths=primary_paths,
            identity=resolved_identity,
            extra_companions=extra_companions,
        )

    def _change_files(self, targets: _DiskTargets) -> _DiskOutcome:
        """Change the companions, then the primaries whose companions made it."""
        extra_companions = targets.extra_companions
        primary_paths = targets.primary_paths
        companion_paths = list(dict.fromkeys(
            path for paths_for_id in extra_companions.values()
            for path in paths_for_id
        ))
        trashed, companion_success, companion_failures = self._operate(
            companion_paths,
        )
        eligible_ids = {
            photo_id for photo_id in targets.ids
            if extra_companions.get(photo_id, set()) <= companion_success
        }
        eligible_primary_paths = [
            primary_paths[photo_id] for photo_id in targets.ids
            if photo_id in eligible_ids and photo_id in primary_paths
        ]
        primary_moved, primary_success, primary_failures = self._operate(
            eligible_primary_paths,
        )
        trashed += primary_moved
        successful_ids = [
            photo_id for photo_id in targets.ids
            if photo_id in eligible_ids
            and primary_paths.get(photo_id) in primary_success
        ]
        successful_id_set = set(successful_ids)
        failed_ids = [
            photo_id for photo_id in targets.ids
            if photo_id not in successful_id_set
        ]
        return _DiskOutcome(
            trashed=trashed,
            companion_success=companion_success,
            companion_failures=companion_failures,
            primary_success=primary_success,
            primary_failures=primary_failures,
            successful_ids=successful_ids,
            failed_ids=failed_ids,
        )

    def _operate(self, paths_to_change: Sequence[str]) -> PathOutcome:
        """Move ``paths_to_change`` to the Trash or delete them permanently."""
        if not paths_to_change:
            return 0, set(), []
        if self.mode == "disk":
            return self._trash(paths_to_change)
        return self._delete_permanently(paths_to_change)

    def _trash(self, paths_to_change: Sequence[str]) -> PathOutcome:
        progress_offset = self.disk_paths_finished

        def trash_progress(current: int, _total: int, filename: str) -> None:
            self.emit(
                self.disk_phase, progress_offset + current,
                self.disk_total, filename,
            )

        result = self._deletion._trash.trash_paths(
            paths_to_change, progress_callback=trash_progress,
        )
        self.disk_paths_finished += len(paths_to_change)
        return result

    def _delete_permanently(self, paths_to_change: Sequence[str]) -> PathOutcome:
        successful: set[str] = set()
        failures: list[JsonDict] = []
        removed = 0
        # Snapshot each parent's st_dev before deletion so a mount that
        # vanishes mid-batch can be detected even when the mount point
        # remains visible on the underlying local FS (see
        # ``volumes.snapshot_parent_device``).
        parent_devs = {
            path: self._deletion._trash.snapshot_parent_device(path)
            for path in paths_to_change
        }
        for filepath in paths_to_change:
            if not os.path.isfile(filepath):
                # Same live-parent gate as ``trash_paths`` — a
                # disconnected mount also makes ``os.path.isfile``
                # return False, and treating that as "already gone"
                # would prune the catalog row for a photo that
                # reappears when the volume comes back.
                if self._deletion._trash.path_confirmed_gone(
                    filepath, parent_devs.get(filepath),
                ):
                    log.warning("File already missing: %s", filepath)
                    successful.add(filepath)
                else:
                    log.warning(
                        "Permanent delete preflight: source "
                        "unreachable for %s", filepath,
                    )
                    failures.append({
                        "path": filepath,
                        "error": "Source path is unreachable",
                    })
                self._finish_disk_path(filepath)
                continue
            try:
                os.remove(filepath)
                successful.add(filepath)
                removed += 1
            except OSError as exc:
                log.warning(
                    "Permanent delete failed for %s", filepath,
                    exc_info=True,
                )
                failures.append({"path": filepath, "error": str(exc)})
            self._finish_disk_path(filepath)
        return removed, successful, failures

    def _finish_disk_path(self, filepath: str) -> None:
        self.disk_paths_finished += 1
        self.emit(
            self.disk_phase, self.disk_paths_finished,
            self.disk_total, os.path.basename(filepath),
        )

    def _filesystem_failures(self, targets: _DiskTargets, outcome: _DiskOutcome) -> list[JsonDict]:
        """One ``trash_failed`` entry per file a retained photo still has."""
        failure_by_path = {
            failure["path"]: failure
            for failure in outcome.companion_failures + outcome.primary_failures
        }
        trash_failed: list[JsonDict] = []
        for photo_id in outcome.failed_ids:
            failed_paths = [
                path for path in targets.extra_companions.get(photo_id, set())
                if path not in outcome.companion_success
            ]
            primary = targets.primary_paths.get(photo_id)
            if not failed_paths and primary not in outcome.primary_success:
                # Every resolved id has a primary path: ``ids`` and ``files``
                # come from the same rows in ``resolve_photos_for_delete``.
                failed_paths.append(cast(str, primary))
            for filepath in failed_paths:
                detail: JsonDict = dict(failure_by_path.get(filepath) or {
                    "path": filepath,
                    "error": "A companion file could not be removed",
                })
                detail["photo_id"] = photo_id
                trash_failed.append(detail)
        return trash_failed

    def _retain_moved_photos(
        self, skipped_ids: Sequence[int], failed_ids: list[int], trash_failed: list[JsonDict],
        targets: _DiskTargets, result: CatalogRemoval,
    ) -> list[int]:
        """Report the rows the catalog step skipped; return the failed ids.

        Appends one ``trash_failed`` entry per skipped id.
        """
        catalog_failed_photos = len(skipped_ids)
        already_failed = set(failed_ids)
        for photo_id in skipped_ids:
            trash_failed.append({
                "photo_id": photo_id,
                "path": targets.primary_paths.get(photo_id, ""),
                "error": (
                    "Photo was moved to a new folder during this delete; "
                    "the catalog row was preserved"
                ),
            })
        failed_ids = failed_ids + [
            photo_id for photo_id in skipped_ids
            if photo_id not in already_failed
        ]
        # Re-emit the catalog stage with the retained count so the frontend
        # transitions it from complete → partial. Without this, the initial
        # "Removed from Vireo" event marks the stage green and Finishing
        # later carries a higher failed count that the frontend can't
        # attribute to any stage.
        self.emit(
            "Removed from Vireo",
            result["deleted"], result["deleted"] + catalog_failed_photos,
            detail=(
                f"{catalog_failed_photos} photo(s) retained "
                "due to concurrent moves."
            ),
            failed=catalog_failed_photos,
            stage_failures={"catalog": catalog_failed_photos},
        )
        return failed_ids
