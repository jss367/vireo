"""Folders: the folder tree, health, detail, relocate/delete, rescan and reveal.

Every ``/api/folders*`` endpoint lives here. Workspace membership of folders
(``/api/workspaces/<id>/folders``) belongs to ``web.workspaces``; the
``/api/jobs/scan`` launchers stay with the job routes.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from threading import Lock
from typing import TYPE_CHECKING

import volume_reachability
from burst_evidence import (
    DEFAULT_CLOSE_CALL_MARGIN,
    MAX_CLOSE_CALL_MARGIN,
    build_folder_bursts,
    numeric_query_arg,
)
from db import Database
from flask import Blueprint, current_app, jsonify, request
from proc import no_window_kwargs
from services import archive_changes, browse_queries, catalog_deletion, missing_originals, workspace_folders
from services.folder_relocation import relocate_folder
from services.local_folder import (
    local_copy_scan_conflict,
    local_root_for_folder,
    local_root_under_folder,
    stage_pending_source_paths,
)
from services.local_workspace import folder_has_local_workspace, stage_boundary_lock
from services.offline_removal import OfflineRemoval
from web.background_jobs import make_background_job

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from repositories.folders import FolderCheckProgress
    from services.service_types import ErrorResponse, JsonError
    from web.background_jobs import JobLaunch
    from web.web_types import BuildScanWork, CleanupCachedFiles, GetDb, GetRunner, InvalidateMissingOriginals


def _relocation_path(body: object, json_error: JsonError) -> tuple[str, ErrorResponse | None]:
    """The normalized folder path a relocate request names, or the error to answer with."""
    if not isinstance(body, dict):
        return "", json_error("request body must be a JSON object")
    new_path = body.get("path", "")
    if not new_path or not isinstance(new_path, str):
        return "", json_error("path is required")
    # A relative path would pass isdir against the server's working
    # directory and then be stored literally, breaking every photo in
    # the folder. Store the normalized absolute spelling.
    if not os.path.isabs(new_path):
        return "", json_error("path must be an absolute path")
    new_path = os.path.normpath(new_path)
    stalled = volume_reachability.stalled_volume_message(new_path)
    if stalled:
        return "", json_error(stalled, 503)
    if not os.path.isdir(new_path):
        return "", json_error("path does not exist or is not a directory")
    return new_path, None


def create_folders_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    get_runner: GetRunner,
    db_path: str,
    *,
    build_scan_work: BuildScanWork,
    cleanup_cached_files_for_deleted_photos: CleanupCachedFiles,
    invalidate_missing_originals: InvalidateMissingOriginals,
) -> Blueprint:
    """Build the folders blueprint.

    ``get_runner`` and ``db_path`` feed the rescan route's ``background_job``.
    Injected from ``create_app`` because they are shared with routes that stay
    there:

    - ``build_scan_work``: builds the scan job's work function; the
      ``/api/jobs/scan`` launchers use it too.
    - ``cleanup_cached_files_for_deleted_photos``: removes preview/thumbnail
      files for the photo rows a folder delete cascades away (shared with
      every other photo-removal path).
    - ``invalidate_missing_originals``: drops cached Missing Originals
      payloads when folder health, paths or rows change (the cache itself is
      owned by the ``/api/photos/missing`` routes).
    """
    blueprint = Blueprint("folders", __name__)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    @blueprint.route("/api/folders")
    def api_folders() -> ResponseReturnValue:
        db = get_db()
        # Browse pins its destructive Remove action to the workspace the
        # tree was rendered against. Fetching the tree and the active
        # workspace ID in two independent requests would let a cross-tab
        # workspace switch pair A's rows with B's id, so opt-in callers
        # get both from a single read snapshot instead of following up
        # with /api/workspaces/active. Every other caller gets the plain
        # array response.
        include_workspace = request.args.get("with_workspace") in ("1", "true")
        if include_workspace:
            db.begin()
            try:
                folders = browse_queries.folder_tree(db, current_app.config["THUMB_CACHE_DIR"])
                active_workspace_id = db.require_workspace_id()
                version = archive_changes.version(db)
                archive_changes.annotate_destinations(
                    db, folders, request.args.get("archive_since", type=int), version)
            finally:
                db.rollback()
            return jsonify(
                {"folders": folders, "active_workspace_id": active_workspace_id,
                 "archive_version": version}
            )
        folders = db.folders.tree()
        return jsonify([dict(f) for f in folders])

    @blueprint.route("/api/folders/missing")
    def api_folders_missing() -> ResponseReturnValue:
        db = get_db()
        # Keep the rows and their monotonic observation marker on one read
        # snapshot so clients can compare this response with /api/browse/init
        # independent of network delivery order.
        db.begin()
        missing = db.folders.missing()
        health_version = missing_originals.get_folder_health_version(db)
        response = jsonify([dict(f) for f in missing])
        response.headers["X-Vireo-Folder-Health-Version"] = str(health_version)
        db.rollback()
        return response

    # Entries exist only for the lifetime of an interactive POST. A second
    # tab can run its own check without overwriting the first tab's progress.
    checks: dict[tuple[int, str], tuple[int, int, int, str | None, float] | None] = {}
    checks_lock = Lock()

    @blueprint.get("/api/folders/check-health/<check_id>")
    def api_folder_check_progress(check_id: str) -> ResponseReturnValue:
        key = (get_db().require_workspace_id(), check_id)
        with checks_lock:
            snapshot = checks.get(key)
        if snapshot is None:
            return jsonify(None)
        checked, total, missing, path, started = snapshot
        return jsonify(checked=checked, total=total, missing=missing, path=path,
                       seconds=int(time.monotonic() - started))

    @blueprint.route("/api/folders/check-health", methods=["POST"])
    def api_folders_check_health() -> ResponseReturnValue:
        db = get_db()
        check_id = request.headers.get("X-Vireo-Check-Id")
        if not check_id:
            return run_folder_check(db)
        key = (db.require_workspace_id(), check_id)
        with checks_lock:
            if key in checks:
                return json_error("Folder check already running", 409)
            checks[key] = None

        def report(checked: int, total: int, missing: int, path: str | None) -> None:
            with checks_lock:
                checks[key] = checked, total, missing, path, time.monotonic()

        try:
            return run_folder_check(db, report)
        finally:
            with checks_lock:
                del checks[key]

    def run_folder_check(db: Database, progress: FolderCheckProgress | None = None) -> ResponseReturnValue:
        # ``folders.check_health()`` scans every folder in the DB and returns a
        # global change count, but the client needs to know whether the
        # ACTIVE workspace's missing set changed. Snapshot the workspace-
        # scoped missing IDs before and after so the client's null-baseline
        # fallback in loadMissingFolders() (fired when the modal opens before
        # any poll seeds the snapshot) can distinguish a cross-workspace
        # flip — which must NOT reset the active Browse — from a real
        # active-workspace transition that still needs to notify Browse.
        ws_missing_before = {f["id"] for f in db.folders.missing()}
        changed = workspace_folders.check_folder_health(db, progress=progress)
        # A folder flipping ok→missing turns every one of its photos into a
        # ghost, and missing→ok resurrects them. Either transition would
        # otherwise be masked by a ready /api/photos/missing cache until the
        # next full scan.
        if changed:
            invalidate_missing_originals()
        db.begin()
        missing = db.folders.missing()
        ws_missing_after = {f["id"] for f in missing}
        health_version = missing_originals.get_folder_health_version(db)
        response = jsonify({
            "changed": changed,
            "workspace_changed": ws_missing_before != ws_missing_after,
            "missing": [dict(f) for f in missing],
            "folder_health_version": health_version,
        })
        db.rollback()
        return response

    @blueprint.route("/api/folders/<int:folder_id>", methods=["GET"])
    def api_folder_get(folder_id: int) -> ResponseReturnValue:
        """Return a single folder's id, name, and path.

        Copy Path needs only these fields. The partial badge requests
        scan_details=1 to check the current status and read any recorded
        interruption or related job in the active workspace.
        """
        db = get_db()
        folder = db.folders.get(folder_id)
        if not folder:
            return json_error("folder not found", 404)
        if folder_id not in db.workspace_folders.visible_ids(db.active_workspace_id, [folder_id]):
            return json_error("folder not found", 404)
        data = {"id": folder["id"], "name": folder["name"], "path": folder["path"]}
        if request.args.get("scan_details") == "1":
            data["status"] = folder["status"]
            if folder["status"] == "partial":
                details = db.folders.partial_scan(folder_id)
                if details:
                    data["partial_scan"] = details
                else:
                    # A matching job is context, not proof it set this flag.
                    job = db.job_history.last_folder_scan(db.require_workspace_id(), folder["path"])
                    if job and job["status"] in ("failed", "cancelled"):
                        data["last_scan"] = dict(job)
        return jsonify(data)

    @blueprint.route("/api/folders/<int:folder_id>/bursts", methods=["GET"])
    def api_folder_bursts(folder_id: int) -> ResponseReturnValue:
        """Every burst in one folder, scored and assessed, with feature coverage.

        The folder listing behind burst adjudication (see
        ``docs/plans/2026-10-17-burst-evidence-adjudication-design.md``):
        frames chain into bursts with ``best_batch_scope``'s rules, each
        burst is ranked from its pipeline features, and ``ambiguity`` says
        which ones the scorer should not decide alone. ``coverage`` states
        how many photos have analysis features at all, for the folder and
        per burst, so a half-analyzed folder cannot pass for a clean one.
        ``margin`` (default 0.10) is the relative gap in raw sharpness below
        which the top two frames count as a close call. One folder, not its
        subtree; bursts never span folders.
        """
        db = get_db()
        folder = db.folders.get(folder_id)
        if not folder or folder_id not in db.workspace_folders.visible_ids(db.active_workspace_id, [folder_id]):
            return json_error("folder not found", 404)
        try:
            margin = numeric_query_arg(request.args, "margin", DEFAULT_CLOSE_CALL_MARGIN,
                                       float, 0, MAX_CLOSE_CALL_MARGIN)
            if "offset" in request.args and "limit" not in request.args:
                return json_error("offset requires limit")
            limit = numeric_query_arg(request.args, "limit", None, int, 1)
            offset = numeric_query_arg(request.args, "offset", 0, int, 0)
        except ValueError as exc:
            return json_error(str(exc))
        import config as cfg
        effective_cfg = db.get_effective_config(cfg.load())
        try:
            payload = build_folder_bursts(
                db, folder_id, effective_cfg=effective_cfg, margin=margin, offset=offset, limit=limit,
            )
        except ValueError as exc:
            return json_error(str(exc), 400)
        if limit is not None:
            payload["workspace_id"] = db.active_workspace_id
        payload["folder"] = {
            "id": folder["id"],
            "name": folder["name"],
            "path": folder["path"],
        }
        return jsonify(payload)

    @blueprint.route("/api/folders/<int:folder_id>/workspaces", methods=["GET"])
    def api_folder_workspaces(folder_id: int) -> ResponseReturnValue:
        """List workspaces in which a Browse-visible folder appears."""
        db = get_db()
        folder = db.folders.get(folder_id)
        if not folder:
            return json_error("folder not found", 404)

        # Match the folder-detail endpoint's active-workspace boundary while
        # also recognizing read-only inheritance from a recursive root. This
        # prevents callers from using hidden folder IDs to enumerate workspace
        # names without mutating the membership table during a GET.
        folder_workspaces = db.workspace_folders.list_workspaces_for_folder(folder_id)
        if not any(
            workspace["id"] == db.active_workspace_id
            for workspace in folder_workspaces
        ):
            return json_error("folder not found", 404)

        workspaces = []
        for workspace in folder_workspaces:
            workspaces.append({
                "id": workspace["id"],
                "name": workspace["name"],
                "is_active": workspace["id"] == db.active_workspace_id,
                "is_root": bool(workspace["is_root"]),
            })
        return jsonify({
            "folder": {
                "id": folder["id"],
                "name": folder["name"],
                "path": folder["path"],
            },
            "workspaces": workspaces,
        })

    @blueprint.route("/api/folders/<int:folder_id>/relocate", methods=["POST"])
    def api_folder_relocate(folder_id: int) -> ResponseReturnValue:
        db = get_db()
        # Folders are global; relocating rewrites the path for every
        # workspace, so only a workspace that owns the folder as a real or
        # inherited link may do it. ``workspace_photos`` grants let a
        # workspace see one photo in a folder owned by others; permitting
        # relocation on that basis would rewrite paths for every hidden
        # sibling the grant-only workspace has no claim to.
        if not workspace_folders.workspace_has_folder_link(db, folder_id):
            return json_error("folder not found", 404)
        new_path, path_error = _relocation_path(request.get_json(silent=True) or {}, json_error)
        if path_error is not None:
            return path_error

        # Relocating a folder that a local workspace has rebased would leave
        # local_workspace_folders and the manifest pointing at a path this
        # route just moved out from under them, so a later sync/discard could
        # not restore the catalog to the source layout. The guard and the
        # subsequent write must both run under stage_boundary_lock so a stage
        # claim cannot commit between them.
        with stage_boundary_lock():
            local_root_id = local_root_for_folder(db, folder_id)
            if local_root_id is not None:
                return json_error(
                    "Cannot relocate this folder while it has a shared local copy. "
                    "Sync or discard the local copy from any linked workspace first.",
                    409,
                )
            # Staging a descendant rebases its folders.path under local-folders/,
            # so a folders.path subtree scan (as folder_merges.relocate does) no
            # longer sees it — while local_folder_mappings.source_path still
            # points at the pre-relocation location. Without this check the
            # relocate would rewrite the ancestor while the manifest keeps
            # pointing at the old descendant path, so a later sync/discard
            # could not restore or publish to the new location.
            descendant_root_id = local_root_under_folder(db, folder_id)
            if descendant_root_id is not None:
                return json_error(
                    "Cannot relocate this folder while a subfolder has a shared local copy. "
                    "Sync or discard the local copy from any linked workspace first.",
                    409,
                )
            staged, owner_ws = folder_has_local_workspace(db, folder_id)
            if staged:
                return json_error(
                    f"Cannot relocate this folder — workspace {owner_ws} has it staged locally. "
                    "Switch to that workspace and sync or discard the local copy first.",
                    409,
                )

            # Capture the old path before the DB rewrite so we can rebase the
            # corresponding darktable output subdir on disk. Developed outputs
            # are nested under developed_folder_key(folder_path), so a path
            # change invalidates the old key and would silently regress export
            # to RAW until the user re-developed.
            old_row = db.folders.get(folder_id)
            old_path = old_row["path"] if old_row else ""

            cascaded, relocate_error = relocate_folder(db, folder_id, new_path)
            if relocate_error is not None:
                e = relocate_error
                if old_row and old_row["status"] == "missing":
                    current_row = db.folders.get(folder_id)
                    if current_row and current_row["status"] == "ok":
                        invalidate_missing_originals()
                return json_error(str(e), 409)

        # Relocation rewrites folders.path (and can merge/delete rows via the
        # missing→existing branch). A ready /api/photos/missing cache would
        # otherwise keep offering the pre-relocation ghost rows for removal
        # even though the originals just came back online at the new path.
        invalidate_missing_originals()

        import config as cfg
        from export import relocate_developed_dir
        effective_cfg = db.get_effective_config(cfg.load())
        developed_dir = effective_cfg.get("darktable_output_dir", "") or ""
        if developed_dir and old_path:
            relocate_developed_dir(developed_dir, old_path, new_path)
            for child in cascaded:
                relocate_developed_dir(
                    developed_dir, child["old_path"], child["new_path"]
                )
        return jsonify({
            "status": "ok",
            "cascaded": cascaded,
        })

    @blueprint.route("/api/folders/<int:folder_id>", methods=["DELETE"])
    def api_folder_delete(folder_id: int) -> ResponseReturnValue:
        db = get_db()
        # The missing-folder list may contain photo-only grants. Its scoped
        # count never authorizes cascading deletion of hidden sibling rows.
        if not workspace_folders.workspace_has_folder_link(db, folder_id):
            return json_error("folder not found", 404)
        # Deleting a folder that a local workspace has rebased removes the
        # folders row that local_workspace_folders and the manifest depend on,
        # so a later sync/discard would be unable to restore the catalog. The
        # guard and delete run under stage_boundary_lock so a stage claim
        # cannot commit between them; the local_workspace_folders FK to
        # folders(id) ON DELETE CASCADE is the final safety net.
        with stage_boundary_lock():
            local_root_id = local_root_for_folder(db, folder_id)
            if local_root_id is not None:
                return json_error(
                    "Cannot delete this folder while it has a shared local copy. "
                    "Sync or discard the local copy from any linked workspace first.",
                    409,
                )
            descendant_root_id = local_root_under_folder(db, folder_id)
            if descendant_root_id is not None:
                return json_error(
                    "Cannot delete this folder while a subfolder has a shared local copy. "
                    "Sync or discard the local copy from any linked workspace first.",
                    409,
                )
            staged, owner_ws = folder_has_local_workspace(db, folder_id)
            if staged:
                return json_error(
                    f"Cannot delete this folder — workspace {owner_ws} has it staged locally. "
                    "Switch to that workspace and sync or discard the local copy first.",
                    409,
                )
            body = request.get_json(silent=True) or {}
            guard = OfflineRemoval(current_app.config["THUMB_CACHE_DIR"], body.get("offline_confirmation"))
            result = catalog_deletion.delete_folder(db, folder_id, offline=guard)
        # Clean up cached files alongside the cascaded photo rows so preview
        # files don't get orphaned on disk (untracked by preview_cache).
        cleanup_cached_files_for_deleted_photos(result.get("files", []))
        # The cascaded row deletion here is the same shape as any other
        # photo-removal path: without invalidation, a ready
        # /api/photos/missing cache could keep listing ghosts from the
        # now-deleted folder (offered up for removal a second time in
        # the modal) until the next scan runs.
        invalidate_missing_originals()
        # Don't leak the internal file list to the API response — keep the
        # shape callers expect.
        return jsonify({"deleted_photos": result["deleted_photos"]})

    @blueprint.route("/api/folders/<int:folder_id>/rescan", methods=["POST"])
    @background_job
    def api_folder_rescan(ctx: JobLaunch, folder_id: int) -> ResponseReturnValue:
        """Queue a scan job scoped to the given folder's path.

        Body (optional): {"incremental": bool}
        Returns: {"job_id": "scan-..."} on success; 404 if the folder id
        is unknown or not linked to the active workspace.
        """
        body = request.get_json(silent=True) or {}
        incremental = bool(body.get("incremental", False))
        db = get_db()
        folder = db.folders.get(folder_id)
        if not folder:
            return json_error("folder not found", 404)
        # Folders are global but scans emit workspace-scoped data (predictions,
        # pending_changes). Reject rescans of folders the active workspace has
        # no claim on — otherwise a stale UI or crafted request could pollute
        # this workspace with scan output from an unrelated folder, and
        # add_folder's auto-link would silently attach it.
        if not db.workspace_folders.has_direct_link(ctx.workspace_id, folder_id):
            return json_error("folder not found", 404)
        root = folder["path"]
        from image_loader import is_excluded_scan_path
        # See api_job_scan for why this must run before os.path.isdir.
        if is_excluded_scan_path(root):
            return json_error(
                f"folder is inside a macOS app-managed library and cannot "
                f"be scanned: {root}"
            )
        stalled = volume_reachability.stalled_volume_message(root)
        if stalled:
            return json_error(stalled, 503)
        if not os.path.isdir(root):
            return json_error(f"folder path no longer exists: {root}")
        work = build_scan_work(root, incremental, ctx.workspace_id)
        # Hold ``stage_boundary_lock`` across the conflict check and
        # ``ctx.start`` so a stage registering after us cannot miss this
        # rescan in ``_busy_job`` -- see the ``/api/jobs/scan`` guard.
        with stage_boundary_lock():
            pending_sources = stage_pending_source_paths(
                ctx.runner.list_jobs if ctx.runner is not None else None, db,
            )
            conflict = local_copy_scan_conflict(
                db, [root],
                active_workspace_id=ctx.workspace_id,
                pending_stage_sources=pending_sources,
            )
            if conflict:
                return json_error(conflict, 409)
            return ctx.start(
                "scan", work,
                config={
                    "root": root,
                    "incremental": incremental,
                    "folder_id": folder_id,
                },
                pausable=True,
            )

    @blueprint.route("/api/folders/reveal", methods=["POST"])
    def api_folders_reveal() -> ResponseReturnValue:
        """Reveal a batch of folder paths in the OS file manager.

        Body: ``{"paths": [str, ...]}``. Backs the bulk-decide UI's
        "Reveal in Finder" button, which opens every folder in a bucket
        with a single click.

        Each path must exist as a row in the ``folders`` table — refusing
        arbitrary filesystem paths is the security boundary, otherwise
        a malicious caller could probe paths via the side-channel of
        whether the OS file manager opened. Unknown paths are returned
        in ``skipped`` rather than 404'd so a single bad path doesn't
        kill a bucket-wide batch.

        Returns ``{"ok": True, "revealed": [str], "skipped":
        [{"path", "reason"}], "failed": [{"path", "reason"}]}``.
        """
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("paths required")
        paths = body.get("paths")
        if not isinstance(paths, list) or not paths:
            return json_error("paths required")
        for p in paths:
            if not isinstance(p, str) or not p:
                return json_error("paths must be a list of non-empty strings")

        db = get_db()
        # Validate every path against the ``folders`` table — refusing
        # arbitrary filesystem paths is the security boundary, otherwise
        # a caller could probe disk via the OS-window-opens side channel.
        # Don't gate on workspace_folders: duplicate scans are
        # library-wide (file_hash is global), so a bucket can legitimately
        # surface folders linked only to another workspace. This endpoint
        # validates library membership rather than workspace membership.
        # Normalize both sides so legacy/relocated rows stored with a
        # trailing separator still match bucket-UI paths derived from
        # ``os.path.dirname(...)`` — same trap bulk_resolve_by_folder
        # patched.
        norm_paths = [os.path.normpath(p) for p in paths]
        all_rows = db.folders.all_rows()
        known_norm = {os.path.normpath(r["path"]) for r in all_rows}

        revealed = []
        skipped = []
        failed = []
        for path, norm in zip(paths, norm_paths, strict=True):
            if norm not in known_norm:
                skipped.append({"path": path, "reason": "not a known folder"})
                continue
            try:
                if sys.platform == "darwin":
                    proc = subprocess.run(["open", "-R", "--", path],
                                          timeout=5, check=False,
                                          **no_window_kwargs())
                elif sys.platform.startswith("win"):
                    # Folder reveal opens the folder itself (no /select,)
                    # so the user sees its contents.
                    proc = subprocess.run(["explorer", path],
                                          timeout=5, check=False,
                                          **no_window_kwargs())
                else:
                    # xdg-open doesn't honor `--`; abspath guarantees a
                    # leading slash so a crafted leading-dash path can't
                    # be parsed as a flag.
                    proc = subprocess.run(
                        ["xdg-open", os.path.abspath(path)],
                        timeout=5, check=False,
                        **no_window_kwargs(),
                    )
                # check=False returns a CompletedProcess for every exit
                # code; classify non-zero as failed so the UI doesn't
                # report success when nothing actually opened (e.g.
                # unmounted volume, stale path).
                if proc.returncode != 0:
                    failed.append({
                        "path": path,
                        "reason": f"reveal command exited {proc.returncode}",
                    })
                else:
                    revealed.append(path)
            except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
                failed.append({"path": path, "reason": str(exc)})

        return jsonify({
            "ok": True,
            "revealed": revealed,
            "skipped": skipped,
            "failed": failed,
        })

    return blueprint
