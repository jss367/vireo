"""Folder moves: the move-folder job, its enqueue guard, and the chained enqueue.

``FolderMoves`` is built once per app in ``create_app``. ``start_job`` runs
the move-folder job for both the manual ``/api/jobs/move-folder`` launcher
and the chained import→process→move hook; ``enqueue_job`` is that hook's
entry point (snapshot remote target, no request context); ``guard_error``
refuses a move that would race a local-workspace or local-folder copy; and
``pending_local_workspace_transition`` finds a queued or running
local-copy transition job, which the scan launchers also check.
A job's arguments travel as ``FolderMoveRequest`` (what moves, where it
lands and how), ``MoveChain`` (the chained hook's provenance and batch
lock) and ``StagedTransfer`` (a NAS transfer out of import staging).
Nothing here touches Flask's request or app context except the
``get_db`` fallback when ``pending_local_workspace_transition`` is called
without an explicit db.
"""

from __future__ import annotations

import logging
import os
import posixpath
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, TypedDict, cast

from db import Database
from job_runner.lineage import JobLineage
from job_runner.work_control import JobCancelled, JobNotStarted, SerializedWork, WorkControl
from services.local_folder import (
    LOCAL_FOLDER_JOB_TYPES,
    local_root_for_folder,
    local_root_under_folder,
    workspace_ids_for_folder_tree,
)
from services.local_workspace import (
    LOCAL_WORKSPACE_JOB_TYPES,
    folder_has_local_workspace,
    stage_boundary_lock,
)
from services.move_steps import MoveSteps, folder_move_steps

if TYPE_CHECKING:
    from jobs import JobRunner
    from services.service_types import JobDict, JsonDict

log = logging.getLogger(__name__)


# How many planned capture-date folders a date-organized move job snapshots
# into its config for the jobs panel. The panel lists these and reports the
# real total separately, so the route stays readable (and the job row small)
# even when a source folder spans hundreds of dates.
MOVE_DATE_DEST_PREVIEW_LIMIT = 8


class RemoteMoveSpec(TypedDict):
    """The ``remote`` dict ``move.build_remote_move_spec`` builds for an SSH move."""

    host: str
    user: str
    port: int
    ssh_key: str
    bwlimit_kbps: int
    rsync_bin: str
    ssh_bin: str
    ssh_dest_base: str
    mount_dest_base: str


class DateDestination(TypedDict):
    """One planned capture-date folder of a date-organized move."""

    path: str
    relative_path: str
    photo_count: int


@dataclass(frozen=True)
class FolderMoveRequest:
    """What one move-folder job moves, where it lands, and how.

    Plain values only, snapshotted when the job is enqueued; the job never
    re-resolves them from Settings or the catalog.
    """

    folder_id: int
    """The catalog folder being moved."""

    source_path: str
    """The folder's path when the job was enqueued (the catalog row is
    rewritten by a successful move)."""

    destination: str
    """The local parent directory the folder lands inside. For a remote
    move, the mount path that mirrors the SSH destination."""

    display_dest: str
    """``destination`` as the jobs panel shows it (the ``user@host:path``
    rsync spec for a remote move)."""

    resolved_destination: str
    """Where the photos actually land, including a rename or the source
    leaf, for the jobs panel."""

    merge: bool
    """Merge into an existing destination folder instead of refusing."""

    developed_dir: str
    """The configured darktable output directory ("" when unset); each
    moved photo's developed file follows it."""

    keep_visible: bool
    """Keep a date-organized move's photos visible in the other workspaces
    that showed the source folder. Callers default it from the
    ``move_keep_visible_in_other_workspaces`` setting."""

    destination_name: str = ""
    """Rename the landing folder; "" keeps the source folder's name."""

    remote: RemoteMoveSpec | None = None
    """The SSH transfer spec, or None for a local move."""

    folder_template: str = ""
    """A capture-date folder template; non-empty makes this a
    date-organized move (``move.move_folder_by_date``)."""

    date_destinations: list[DateDestination] | None = None
    """The planned capture-date folders of a date-organized move,
    snapshotted into the job config for the jobs panel."""

    allow_tracked_merge: bool = False
    """Passed to ``move_folder``. The chained import→process→move hook opts
    in (see ``FolderMoves.enqueue_job``); manual moves keep the default
    refusal of tracked destinations."""


@dataclass(frozen=True)
class MoveChain:
    """How a move started by the chained process-completion hook runs."""

    chained_from: str | None = None
    """The chained run that started this move, shown in the jobs panel."""

    serialize_lock: threading.Lock | None = None
    """A lock shared by a batch of chained moves. When given, the transfer
    itself runs under it so batch-mates execute one at a time (see
    ``_acquire_batch_lock``); the job still enqueues, and its id exists,
    immediately."""


@dataclass(frozen=True)
class StagedTransfer:
    """A NAS transfer of photos an import kept in local staging."""

    managed_staging_root: str | None = None
    """The import's managed staging root. When set, the job waits for the
    workspace's other jobs, becomes uncancellable during the final commit,
    verifies contents, and removes emptied staging parents afterwards."""

    mount_baseline: Mapping[str, bool] | None = None
    """The archive mounts observed when the import was enqueued; when set,
    the destination mount is re-checked before originals are deleted."""

    mount_identities: Mapping[str, Any] | None = None
    """Those mounts' identities, as ``import_staging`` records them.
    Any: JSON round-trips turn the identity tuples into lists."""

    archive_target: Mapping[str, Any] | None = None
    """The move target the import snapshotted (``plan_staged_import``).
    When the move does not finish, the photos left in staging are offered in
    Send to NAS with this target. Any: its keys vary by transport."""


class FolderMoves:
    """Move-folder jobs and the guards that gate them.

    ``get_runner`` is called lazily (tests swap ``app._job_runner``);
    ``get_db`` returns the request-scoped database and is only used when
    ``pending_local_workspace_transition`` gets no explicit db; ``config``
    is the Flask app's config mapping, read when a job runs;
    ``invalidate_missing_originals`` drops the app's Missing Originals
    cache (owned by ``create_app``).
    """

    def __init__(
        self, *, get_runner: Callable[[], JobRunner],
        get_db: Callable[[], Database], db_path: str,
        config: Mapping[str, Any],
        invalidate_missing_originals: Callable[[], object],
    ) -> None:
        self._get_runner = get_runner
        self._get_db = get_db
        self._db_path = db_path
        self._config = config
        self._invalidate_missing_originals = invalidate_missing_originals

    def pending_local_workspace_transition(
        self, workspace_id: int | None, db: Database | None = None,
    ) -> JobDict | None:
        """Return the queued/running local-workspace transition job, or None.

        ``db``: pass an explicit Database when calling off the request
        thread (job threads have no request context); defaults to the
        request-scoped db via ``get_db()``.
        """
        # ``has_local_workspace`` only observes the ``local_workspaces`` row
        # a stage worker inserts once it actually runs; a stage/sync/discard
        # that has been enqueued but not yet reached that insert would leave
        # the row absent. A scan or move-folder enqueued in that window
        # passes its own guard and then rebases the catalog after the
        # transition worker later claims the workspace, so the folder /
        # workspace_folders / folders rows those jobs write end up outside
        # the manifest and local_workspace_folders. Detecting the pending
        # transition job in the runner queue closes that race at enqueue.
        if workspace_id is None:
            return None
        for job in self._get_runner().list_jobs():
            if job.get("status") not in (
                "queued", "running", "pausing", "paused",
            ):
                continue
            job_type = job.get("type")
            if job_type in LOCAL_WORKSPACE_JOB_TYPES and job.get("workspace_id") == workspace_id:
                return job
            if job_type in LOCAL_FOLDER_JOB_TYPES:
                if job.get("workspace_id") == workspace_id:
                    return job
                config = job.get("config") or {}
                root_ids = (config.get("root_folder_ids") or []) if isinstance(config, dict) else []
                if db is None:
                    db = self._get_db()
                if any(
                    workspace_id in workspace_ids_for_folder_tree(db, int(root_id))
                    for root_id in root_ids
                ):
                    return job
        return None

    def guard_error(self, guard_db: Database, folder_id: int) -> str | None:
        """Return the error message blocking a folder move, or None.

        Context-free on purpose: takes the db explicitly and touches no
        Flask request/app context, so the chained completion hook can run
        it from a job thread with a thread db.
        """
        # A folder covered by any workspace's local_workspace_folders row has
        # its folders.path rebased into that workspace's managed copy; a
        # concurrent workspace-membership guard would refuse to touch the
        # folders row for exactly this reason. Moving it here (via
        # db.moves_merge.move_folder_path) would move or delete the managed copy and
        # rewrite the catalog while local_workspace_folders and the manifest
        # still expect the pre-move layout, so the owning workspace's next
        # status falls into missing-local recovery and sync/discard can no
        # longer restore. Reject the job before enqueue.
        with stage_boundary_lock():
            local_root_id = local_root_for_folder(guard_db, folder_id)
            if local_root_id is not None:
                return (
                    "Cannot move this folder while it has a shared local copy. "
                    "Sync or discard the local copy from any linked workspace first."
                )
            # A descendant local copy has already had its folders.path rebased
            # under local-folders/, so a folders.path subtree walk from this
            # ancestor no longer sees it — but local_folder_mappings.source_path
            # still records the original location. Without this check the move
            # job would move/delete the original source directory out from
            # under the manifest, leaving sync/discard unable to restore.
            descendant_root_id = local_root_under_folder(guard_db, folder_id)
            if descendant_root_id is not None:
                return (
                    "Cannot move this folder while a subfolder has a shared local copy. "
                    "Sync or discard the local copy from any linked workspace first."
                )
            staged_here, staged_owner_ws = folder_has_local_workspace(
                guard_db, folder_id,
            )
            if staged_here:
                return (
                    f"Cannot move this folder — workspace {staged_owner_ws} has it "
                    "staged locally. Switch to that workspace and sync or discard the "
                    "local copy first."
                )
            # ``folder_has_local_workspace`` only sees a completed stage
            # claim. A stage/sync/discard queued or running against a
            # workspace that contains this folder hasn't yet written
            # local_workspace_folders, so the read-only guard above passes
            # even though the transition worker is about to rebase this
            # folder's paths. Enqueueing the move now would rewrite the
            # ``folders`` row out from under the pending transition —
            # missing-local recovery on the next status. Refuse until the
            # transition finishes.
            row = guard_db.workspace_folders.direct_workspaces_for_folder(folder_id)
            for ws_row in row:
                pending = self.pending_local_workspace_transition(
                    int(ws_row["workspace_id"]), db=guard_db)
                if pending:
                    return (
                        f"Wait for the {pending['type']} job on workspace "
                        f"{int(ws_row['workspace_id'])} to finish before moving this "
                        "folder; otherwise the move would run on paths that workspace "
                        "is about to claim."
                    )
        return None

    def start_job(
        self, runner: JobRunner, workspace_id: int | None,
        request: FolderMoveRequest, *, chain: MoveChain | None = None,
        staging: StagedTransfer | None = None,
    ) -> str:
        """Enqueue a move-folder job and return its job id.

        Shared by the move-folder endpoint and the chained
        process-completion hook (which runs on a job thread, so this
        must not touch Flask request/app context). ``chain`` and
        ``staging`` are only given by the chained hook.
        """
        chain = chain or MoveChain()
        staging = staging or StagedTransfer()

        def work(job: JobDict) -> JsonDict:
            finished = False
            try:
                try:
                    result = self._run_move_job(
                        runner, job, workspace_id, request, chain, staging,
                    )
                except JobNotStarted:
                    result = {"ok": False, "moved": 0, "errors": [],
                              "summary": "Cancelled before transfer started"}
                finished = True
            finally:
                if not finished:
                    # The move raised; its photos are still in staging.
                    self._retain_unsent_staging(
                        workspace_id, staging, "The automatic move to NAS stopped with an error.")
            return self._offer_unsent_staging(workspace_id, staging, result)

        job_config = _move_job_config(request)
        managed_staging_root = staging.managed_staging_root

        def staged_work(job: JobDict) -> JsonDict:
            try:
                WorkControl(runner, job["id"]).checkpoint()
            except JobCancelled:
                # A cancel that lands before the first checkpoint ends the
                # job here, before ``work`` could offer the staged photos.
                self._retain_unsent_staging(
                    workspace_id, staging, "The automatic move to NAS was cancelled before it started.")
                raise
            runner.push_event(job["id"], "progress", {
                "current": 0, "total": 0, "current_file": "",
                "phase": "Waiting for workspace jobs to finish before sending to NAS",
            })

            def report_blockers(blockers: str) -> None:
                runner.push_event(job["id"], "progress", {
                    "current": 0, "total": 0, "current_file": "",
                    "phase": f"Waiting for {blockers} to finish before sending to NAS",
                })

            if not runner.wait_for_workspace_transfer(job["id"], on_blocked=report_blockers):
                return self._offer_unsent_staging(workspace_id, staging, {
                    "ok": False, "moved": 0, "errors": [], "summary": "Cancelled before transfer started"})
            return work(job)

        # The two trees a move touches. A staged transfer reserves them once
        # it holds the workspace, so an import that touches neither may run
        # beside it; any other move may start beside a transfer that misses
        # both. Canonical like the trees other jobs declare, and resolved
        # here because the runner lock must not do I/O.
        # A date-organized move renders its folders under the destination
        # itself, so the whole destination bounds its writes.
        landing = request.destination if request.folder_template else os.path.join(
            request.destination,
            request.destination_name or os.path.basename(os.path.normpath(request.source_path)),
        )
        move_paths = [os.path.realpath(request.source_path), os.path.realpath(landing)]
        # Provenance for the Jobs page: a chained move follows the
        # processing run whose completion hook started it.
        lineage = JobLineage.following(chain.chained_from)
        if managed_staging_root:
            return runner.start(
                "move-folder", staged_work, config=job_config,
                workspace_id=workspace_id,
                workspace_transfer_batch=managed_staging_root,
                workspace_paths=move_paths,
                lineage=lineage,
            )
        return runner.start(
            "move-folder", work, config=job_config, workspace_id=workspace_id,
            workspace_paths=move_paths,
            lineage=lineage,
        )

    def _run_move_job(
        self, runner: JobRunner, job: JobDict, workspace_id: int | None,
        request: FolderMoveRequest, chain: MoveChain,
        staging: StagedTransfer,
    ) -> JsonDict:
        """The move-folder job body ``start_job`` enqueues."""
        from move import move_folder, move_folder_by_date

        thread_db = Database(self._db_path)
        thread_db.set_active_workspace(workspace_id)

        job["_start_time"] = time.time()

        # Set once the transfer starts; a date-organized move reports
        # its own phases and keeps the single progress line.
        steps: MoveSteps | None = None
        progress_cb = _move_progress_callback(runner, job, lambda: steps)
        serialize_lock = chain.serialize_lock
        managed_staging_root = staging.managed_staging_root
        remote = request.remote

        if serialize_lock is not None and serialize_lock.locked():
            runner.push_event(job["id"], "progress", {
                "current": 0, "total": 0, "current_file": "",
                "phase": "Waiting for an earlier chained move to finish",
            })
        with SerializedWork(runner, job["id"], serialize_lock) as control:
            check_mount = None
            if staging.mount_baseline is not None:
                from import_staging import check_staged_mount

                def check_staged_destination_mount() -> None:
                    check_staged_mount(
                        request.resolved_destination, staging.mount_baseline,
                        staging.mount_identities,
                    )
                check_mount = check_staged_destination_mount
                check_mount()
            if request.folder_template:
                result = move_folder_by_date(
                    db=thread_db,
                    folder_id=request.folder_id,
                    destination=request.destination,
                    folder_template=request.folder_template,
                    keep_visible=request.keep_visible,
                    progress_cb=progress_cb,
                    developed_dir=request.developed_dir,
                    control=control,
                )
            else:
                steps = MoveSteps(runner, job, folder_move_steps(remote=bool(remote)))
                result = _run_stepped_move(
                    steps, request.source_path, move_folder,
                    db=thread_db,
                    folder_id=request.folder_id,
                    destination=request.destination,
                    progress_cb=progress_cb,
                    developed_dir=request.developed_dir,
                    merge=request.merge,
                    remote=remote,
                    destination_name=request.destination_name,
                    allow_tracked_merge=request.allow_tracked_merge,
                    thumb_cache_dir=self._config["THUMB_CACHE_DIR"],
                    control=control,
                    **({"verification_cb": steps.verification_notice} if managed_staging_root and not remote else {}),
                    **({"pre_commit_check": check_mount} if check_mount else {}),
                )

        _record_move_outcome(result)
        if result.get("ok") and managed_staging_root:
            _remove_empty_staging_parents(request.source_path, managed_staging_root)
            from pending_archives import complete_if_sent
            complete_if_sent(thread_db, managed_staging_root)
        # A partial move already rewrote the catalog for the photos that
        # moved, so cached missing-original entries are stale either way.
        if result.get("ok") or result.get("moved"):
            try:
                self._invalidate_missing_originals()
            except Exception:
                log.exception(
                    "Failed to invalidate missing-originals cache "
                    "after move-folder job",
                )
        return result

    def _offer_unsent_staging(
        self, workspace_id: int | None, staging: StagedTransfer, result: JsonDict,
    ) -> JsonDict:
        """Point a chained move that did not finish at Send to NAS.

        A move out of import staging that ends without ``ok`` leaves photos
        that exist only on this computer (and perhaps the card). They are
        recorded as a pending NAS transfer, and the result says so.
        """
        if result.get("ok") or result.get("needs_merge"):
            return result
        summary = str(result.get("summary") or "; ".join(result.get("errors") or [])
                      or "Move failed").rstrip(". ")
        archive_id = self._retain_unsent_staging(
            workspace_id, staging, f"The automatic move to NAS did not finish: {summary}.")
        if archive_id:
            result["pending_archive_id"] = archive_id
            result["summary"] = (
                f"{summary}. The photos are still on this computer; use Send to NAS to move them."
            )
        return result

    def _retain_unsent_staging(
        self, workspace_id: int | None, staging: StagedTransfer, reason: str,
    ) -> str | None:
        """Record a staged move's leftovers as a pending NAS transfer; return its id."""
        if not staging.managed_staging_root or staging.archive_target is None or workspace_id is None:
            return None
        from pending_archives import retain_unsent_staging

        target = dict(staging.archive_target)
        try:
            with Database(self._db_path) as db:
                db.set_active_workspace(workspace_id)
                return retain_unsent_staging(db, target, reason)
        except (OSError, sqlite3.Error, KeyError):
            # The move's own result still reports the failure; only the
            # banner entry is missing.
            log.exception("Could not offer %s in Send to NAS", staging.managed_staging_root)
            return None

    def enqueue_job(
        self, thread_db: Database, runner: JobRunner,
        workspace_id: int | None, *, folder_id: int, subpath: str,
        target: Mapping[str, Any], chained_from: str | None = None,
        serialize_lock: threading.Lock | None = None,
    ) -> str:
        """Enqueue a chained remote move for one imported folder.

        Job-thread path into move-folder (no request context). ``target`` is
        the snapshot captured when the import was enqueued — deliberately NOT
        re-resolved from Settings here, so a mid-chain edit cannot redirect
        the move. Raises on any precondition failure — the caller records the
        failure per folder rather than aborting the batch. ``target`` is the
        config remote-target dict (Any: its keys vary by transport).
        """
        import config as cfg

        mount_path = (target.get("mount_path") or "").strip()
        if not mount_path:
            raise RuntimeError(
                "remote target has no local mount path, so moved photos "
                "couldn't stay in your library — add one under Settings → "
                "Remote targets")
        if not os.path.isabs(mount_path):
            raise RuntimeError(
                f"remote target's local mount path isn't absolute "
                f"(\"{mount_path}\") — fix it under Settings → Remote targets")
        guard = self.guard_error(thread_db, folder_id)
        if guard:
            raise RuntimeError(guard)
        effective_cfg = thread_db.get_effective_config(cfg.load())
        developed_dir = effective_cfg.get("darktable_output_dir", "") or ""
        keep_visible = cfg.load().get("move_keep_visible_in_other_workspaces", True)
        chain = MoveChain(chained_from=chained_from, serialize_lock=serialize_lock)
        if target.get("transport") == "mounted":
            folder = thread_db.folders.get(folder_id)
            if not folder:
                raise RuntimeError("folder no longer exists")
            destination = os.path.join(mount_path, *posixpath.dirname(subpath).split("/"))
            return self.start_job(
                runner, workspace_id,
                FolderMoveRequest(
                    folder_id=folder_id,
                    source_path=folder["path"],
                    destination=destination, display_dest=destination,
                    resolved_destination=os.path.join(destination, os.path.basename(folder["path"])),
                    merge=True, developed_dir=developed_dir,
                    keep_visible=keep_visible, allow_tracked_merge=True,
                ),
                chain=chain,
                staging=StagedTransfer(
                    managed_staging_root=target.get("managed_staging_root"),
                    mount_baseline=target.get("mount_baseline"),
                    mount_identities=target.get("mount_identities"),
                    archive_target=target,
                ),
            )
        return self.start_job(
            runner, workspace_id,
            _ssh_move_request(
                thread_db, target, folder_id=folder_id, subpath=subpath,
                effective_cfg=effective_cfg, keep_visible=keep_visible,
            ),
            chain=chain,
            staging=StagedTransfer(
                managed_staging_root=target.get("managed_staging_root"),
                archive_target=target,
            ),
        )


def _ssh_move_request(
    thread_db: Database, target: Mapping[str, Any], *, folder_id: int,
    subpath: str, effective_cfg: Mapping[str, Any], keep_visible: bool,
) -> FolderMoveRequest:
    """The chained move of one imported folder to an SSH remote target."""
    import move as move_mod

    rsync_bin = move_mod.resolve_rsync_bin(
        effective_cfg.get("rsync_bin", "") or "")
    if not rsync_bin:
        raise RuntimeError("no usable GNU rsync for remote moves")
    ssh_bin = move_mod.resolve_ssh_bin(
        effective_cfg.get("ssh_bin", "") or "")
    if not ssh_bin:
        raise RuntimeError("OpenSSH client not found")
    # ``move_folder`` lands the source folder INSIDE the destination,
    # keeping the folder's own name — so to mirror the archive layout
    # (``<local_archive_root>/2026/trip`` → ``<remote_path>/2026/trip``)
    # the spec's subpath must be the folder's PARENT ("2026"), not the
    # full archive-relative subpath, or the leaf would double up
    # ("2026/trip/trip").
    # cast: ``move`` is not annotated yet; RemoteMoveSpec mirrors what
    # build_remote_move_spec returns.
    remote = cast("RemoteMoveSpec", move_mod.build_remote_move_spec(
        target, posixpath.dirname(subpath), rsync_bin, ssh_bin))
    folder = thread_db.folders.get(folder_id)
    if not folder:
        raise RuntimeError("folder no longer exists")
    landing_name = folder["name"] \
        or os.path.basename(folder["path"].rstrip("/\\"))
    resolved_destination = move_mod.rsync_dest_spec(
        target,
        posixpath.join(remote["ssh_dest_base"], landing_name),
    )
    return FolderMoveRequest(
        folder_id=folder_id,
        source_path=folder["path"],
        destination=remote["mount_dest_base"],
        display_dest=move_mod.rsync_dest_spec(
            target, remote["ssh_dest_base"]),
        resolved_destination=resolved_destination,
        merge=True,
        developed_dir=effective_cfg.get("darktable_output_dir", "") or "",
        keep_visible=keep_visible,
        remote=remote,
        # Re-importing more photos into an existing shoot folder is the
        # NORMAL flow, and its chained move lands exactly on the tracked
        # NAS copy created by the previous chain run. Without tracked-
        # merge the move would refuse ("Destination overlaps a folder
        # Vireo already manages") and strand the new photos locally.
        # Opting in uses move_folder's exact-overlap reconciliation
        # (fold the new rows into the existing archive rows); the
        # pre-copy content-conflict scan still refuses any same-name
        # file whose bytes differ, and manual moves keep the default
        # refusal.
        allow_tracked_merge=True,
    )


def _run_stepped_move(
    steps: MoveSteps, source_path: str, move_folder: Callable[..., JsonDict],
    **move_kwargs: Any,
) -> JsonDict:
    """Run ``move_folder`` and record its outcome on the job's step tree."""
    steps.start()
    try:
        result = move_folder(**move_kwargs)
    except JobCancelled as e:
        steps.fail(str(e), status="cancelled")
        raise
    except Exception as e:
        steps.fail(str(e))
        raise
    # A stepped job's panel shows only its steps, so the
    # outcome goes on the step it came from.
    errors = result.get("errors") or []
    if result.get("needs_merge"):
        steps.fail(errors[0] if errors else "Destination already exists",
                   status="cancelled")
    elif errors:
        steps.fail(errors[0])
    else:
        steps.finish()
        if result.get("cleanup_error"):
            steps.finish("cleanup", error=(
                f"Originals left at {source_path}: "
                f"{result['cleanup_error']}"))
    return result


def _record_move_outcome(result: JsonDict) -> None:
    """Set the move result's ``ok`` verdict and ``summary`` in place."""
    # Tell the JobRunner whether the move actually succeeded. Without
    # this the runner marks any normal return "completed" — so a move
    # that copied nothing because rsync timed out would read as
    # "completed, 0 errors" in the history. A partial move (some
    # photos moved, some errors) failed too; its summary keeps both
    # counts. A `needs_merge` return is
    # NOT a failure: it's a soft signal that the destination already
    # exists and the UI should re-prompt for a merge/resume, so leave
    # it for the caller without flagging the job failed.
    if not result.get("needs_merge"):
        errors = result.get("errors") or []
        moved = result.get("moved", 0)
        in_place = int(result.get("already_in_place") or 0)
        if errors and moved == 0 and in_place == 0:
            result["ok"] = False
            result["summary"] = f"Move failed — {errors[0]}"
        else:
            cleanup_error = result.get("cleanup_error")
            result["ok"] = not errors
            result["summary"] = (
                (f"{in_place} photo{'s' if in_place != 1 else ''} already in the destination"
                 if moved == 0 and in_place else
                 f"Moved {moved} photo{'s' if moved != 1 else ''}")
                + (
                    f", {in_place} already in the destination"
                    if in_place and moved else ""
                )
                + (f", {len(errors)} error(s)" if errors else "")
                + (
                    f"; the source folder was not fully removed: {cleanup_error}"
                    if cleanup_error else ""
                )
            )


def _remove_empty_staging_parents(source_path: str, managed_staging_root: str) -> None:
    """Remove the moved folder's now-empty ancestors inside the staging root."""
    from path_guard import contains_resolved
    # Remove only empty staging ancestors. Failed transfers and
    # concurrent sibling moves keep their originals intact.
    parent = os.path.dirname(source_path)
    root = os.path.realpath(managed_staging_root)
    while contains_resolved(root, parent):
        try:
            os.rmdir(parent)
        except OSError:
            break
        if os.path.realpath(parent) == root:
            break
        parent = os.path.dirname(parent)


def _move_job_config(request: FolderMoveRequest) -> JsonDict:
    """Build the move-folder job's config snapshot for the jobs panel."""
    folder_template = request.folder_template
    date_destinations = request.date_destinations
    remote = request.remote
    job_config: JsonDict = {
        "folder_id": request.folder_id, "destination": request.display_dest,
        "merge": request.merge,
        # Snapshot both ends of the move when it is enqueued. The source
        # catalog row is rewritten after a successful move, so resolving
        # it later would make completed jobs misleading. Likewise,
        # ``destination`` above is only the selected parent; the jobs UI
        # needs the actual landing path (including a rename/source leaf).
        "source_path": request.source_path,
        "resolved_destination": request.resolved_destination,
    }
    if folder_template:
        job_config["folder_template"] = folder_template
    if date_destinations:
        # Cap the stored list: a multi-year source folder can plan
        # thousands of date folders, and the whole config is serialized
        # into the job row and every status poll. The panel shows the
        # first few and reports the true totals from the counts below,
        # which are computed over the full plan.
        job_config["date_destinations"] = [
            {
                "path": item["path"],
                "relative_path": item["relative_path"],
                "photo_count": item["photo_count"],
            }
            for item in date_destinations[:MOVE_DATE_DEST_PREVIEW_LIMIT]
        ]
        job_config["date_destination_count"] = len(date_destinations)
        job_config["date_photo_count"] = sum(
            item["photo_count"] for item in date_destinations)
    if request.destination_name:
        job_config["destination_name"] = request.destination_name
    if remote:
        # Surface that this is an SSH transfer (and to where) so the job
        # panel can show it, per the UI-transparency rule.
        job_config["remote"] = {
            "host": remote["host"], "user": remote["user"],
            "ssh_dest_base": remote["ssh_dest_base"],
            "mount_dest_base": remote["mount_dest_base"],
            "bwlimit_kbps": remote["bwlimit_kbps"],
        }
    return job_config


def _move_progress_callback(
    runner: JobRunner, job: JobDict,
    current_steps: Callable[[], MoveSteps | None],
) -> Callable[..., None]:
    """Build the move-folder job's ``progress_cb``.

    ``current_steps()`` returns the job's ``MoveSteps`` once a stepped
    transfer has started, else ``None`` (the single throttled line).
    """
    last_phase: dict[str, str | None] = {"value": None}

    def progress_cb(
        current: int, total: int, filename: str, phase: str = "Moving folder",
    ) -> None:
        # Only update keys JobRunner pre-seeds in job["progress"]
        # (current/total/current_file). Do NOT insert "phase" here:
        # this runs on the worker thread outside the runner lock, and
        # adding a new key races _snapshot_job's locked dict() copy
        # ("dictionary changed size during iteration"). push_event
        # below mirrors phase onto job["progress"] under the lock.
        job["progress"]["current"] = current
        job["progress"]["total"] = total
        job["progress"]["current_file"] = filename
        steps = current_steps()
        if steps is not None:
            if not steps.report(current, total, filename, phase):
                return
        else:
            # The copy phase fires once per file; on a large folder
            # that would flood the SSE stream and tie up Flask
            # threads. Throttle to every 10th file, but always emit
            # on a phase change and on the first/last file so the
            # panel never looks stalled.
            phase_changed = phase != last_phase["value"]
            last_phase["value"] = phase
            if not phase_changed and current % 10 != 0 \
                    and current not in (1, total):
                return
        runner.push_event(job["id"], "progress", {
            "current": current,
            "total": total,
            "current_file": filename,
            "phase": phase,
            # The count belongs to this phase, not the whole move;
            # label it so nothing reads it as "Overall".
            "phase_current": current,
            "phase_total": total,
            "phase_label": phase,
        })

    return progress_cb
