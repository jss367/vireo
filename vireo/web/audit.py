"""Audit: catalog-versus-disk consistency checks and their repairs.

The ``/api/audit/*`` routes back the Audit page: metadata drift between the
database and XMP sidecars, orphaned catalog rows, untracked files, stray
sidecars, hash integrity, camera clocks that were wrong when photos were
taken, and the actions that resolve each (a camera-clock fix runs through the
capture-time job). Background jobs persist detailed reports scoped to
a fixed review or the whole workspace. Only a workspace scan can certify
the archive or walk folders for files outside the catalog.
"""

from __future__ import annotations

import logging
import os
import zlib
from typing import TYPE_CHECKING

from app_paths import media_root
from flask import Blueprint, Response, jsonify, request
from metadata import scan_metadata_warning
from services import workspace_folders
from services.audit_jobs import drift_token
from services.local_folder import (
    local_copy_scan_conflict,
    stage_boundary_lock,
    stage_pending_source_paths,
)
from services.maintenance_history import DriftChangedError, remove_orphans_with_history, resolve_drift_with_history
from services.offline_removal import OfflineRemoval

if TYPE_CHECKING:
    from db import Database
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonError
    from services.trash import TrashService
    from web.web_types import AppConfig, CleanupCachedFiles, GetDb, GetRunner, InvalidateMissingOriginals

log = logging.getLogger(__name__)

# The Drift tab's bulk buttons, by the direction each one posts.
_RESOLVE_ALL_BUTTONS = {"use_xmp": "Sync All from XMP", "use_db": "Sync All to XMP"}


def _resolve_all_skipped_warning(direction: str, skipped: int) -> str:
    """Why ``resolve-all`` left ``skipped`` photos alone (unreadable sidecars)."""
    button = _RESOLVE_ALL_BUTTONS[direction]
    if skipped == 1:
        return (
            f"{button} left 1 photo alone: Vireo could not read its XMP "
            "sidecar. Its row on the Drift tab says why."
        )
    return (
        f"{button} left {skipped} photos alone: Vireo could not read their "
        "XMP sidecars. Their rows on the Drift tab say why."
    )


def create_audit_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    config: AppConfig,
    *,
    cleanup_cached_files_for_deleted_photos: CleanupCachedFiles,
    invalidate_missing_originals: InvalidateMissingOriginals,
    get_runner: GetRunner,
    trash: TrashService,
) -> Blueprint:
    """Build the audit blueprint.

    ``config`` is the Flask app's config mapping (``THUMB_CACHE_DIR``), read
    when a request runs rather than when the app is built.
    ``cleanup_cached_files_for_deleted_photos`` (the app's ``PhotoDeletion``)
    unlinks the thumbnails, previews and working copies of deleted photos, and
    ``invalidate_missing_originals`` (the app's ``MissingOriginals``) drops
    the missing-originals cache after the catalog changes. ``get_runner``
    returns the current :class:`jobs.JobRunner` so ``import-untracked`` can
    see queued folder-stage jobs whose mapping rows do not yet exist.
    ``trash`` (the app's ``TrashService``) moves deleted stray sidecars to
    the Trash.
    """
    blueprint = Blueprint("audit", __name__)

    def _path_within(path: str, root: str) -> bool:
        """True if ``path`` is strictly below ``root`` (separator-aware).

        Compares by the lexical ``normpath`` spelling AND the parent's
        ``realpath`` so a directory symlink inside the workspace root
        that points outside
        cannot smuggle an out-of-tree path past the containment check: the
        scanner later canonicalizes the parent through the link and would
        otherwise catalog files under a directory the workspace does not
        actually cover. Resolve only the parent, matching the scanner's
        folder identity: a file symlink stays cataloged under its local
        filename and is also reported by ``check_untracked``.
        """
        try:
            lexical = (
                path != root
                and os.path.commonpath([path, root]) == root
            )
        except ValueError:
            # Different drives on Windows, or mixed absolute/relative.
            lexical = False
        if not lexical:
            return False
        try:
            real_parent = os.path.realpath(os.path.dirname(path))
            real_root = os.path.realpath(root)
            return os.path.commonpath([real_parent, real_root]) == real_root
        except (ValueError, OSError):
            return False

    @blueprint.before_request
    def guard_review() -> ResponseReturnValue | None:
        # Legacy synchronous scans always publish a full workspace verdict.
        # Review callers can read their reports and use photo-level repairs.
        if not request.headers.get("X-Vireo-Review"):
            return None
        if request.method in ("GET", "HEAD") and request.endpoint not in {
            "audit.api_audit_summary", "audit.api_audit_integrity",
            "audit.api_audit_reports", "audit.api_audit_report", "audit.api_subject_counts",
        }:
            return json_error("Use a background audit for a Library review.", 409)
        if request.endpoint in {"audit.api_audit_import_untracked", "audit.api_audit_delete_sidecars"}:
            return json_error("Folder checks require the whole workspace.", 409)
        return None

    @blueprint.get("/api/audit/reports")
    def api_audit_reports() -> ResponseReturnValue:
        """Reattach to a running job and discover reports without loading their rows."""
        db = get_db()
        review = request.headers.get("X-Vireo-Review")
        job_id = request.args.get("job_id")
        name = "Whole workspace"
        if review:
            target = db.library.review_target(review)
            collection = db.collections.get(target[1]) if target else None
            if not collection:
                return json_error("Reopen this review in Library.", 409)
            name = collection["name"]
        active = next((j["id"] for j in get_runner().list_jobs()
                       if j["type"] == "audit" and j["workspace_id"] == db.catalog_key
                       and j["config"].get("review") == review
                       and j["status"] in ("running", "pausing", "paused", "queued")), None)
        reports = db.audit.reports(review, job_id)
        if job_id:
            latest = db.audit.reports(review)
            for key, item in reports.items():
                item["superseded"] = latest.get(key, {}).get("job_id") != job_id
        return jsonify(reports=reports, active=active, name=name, review=review)

    @blueprint.get("/api/audit/reports/<job_id>/<check>")
    def api_audit_report(job_id: str, check: str) -> ResponseReturnValue:
        payload = get_db().audit.report(request.headers.get("X-Vireo-Review"), job_id, check)
        if payload is None:
            return json_error("This report is unavailable. Run the check again.", 404)
        return Response(zlib.decompress(payload), mimetype="application/json")

    @blueprint.route("/api/audit/subjects")
    def api_subject_audit() -> ResponseReturnValue:
        from services.subject_audit import subject_audit

        db = get_db()
        report = subject_audit(db)
        with db.transaction():
            db.audit.record_run("subjects", len(report["findings"]))
        return jsonify(report)

    @blueprint.route("/api/audit/subjects/counts")
    def api_subject_counts() -> ResponseReturnValue:
        from services.subject_audit import subject_findings

        rows = subject_findings(get_db())
        return jsonify({key: sum(row[key] for row in rows)
                        for key in ("unnamed", "stale_mask", "stale_score", "unverified_box")})

    @blueprint.route("/api/audit/drift")
    def api_audit_drift() -> ResponseReturnValue:
        db = get_db()
        from audit import check_drift

        drifts = check_drift(db)
        with db.transaction():
            db.audit.record_run("drift", len(drifts))
        if request.args.get("review") == "1":
            return jsonify(rows=drifts, review_token=drift_token(db, drifts))
        return jsonify(drifts)

    @blueprint.route("/api/audit/orphans")
    def api_audit_orphans() -> ResponseReturnValue:
        db = get_db()
        from audit import check_orphans

        orphans = check_orphans(db)
        with db.transaction():
            db.audit.record_run("orphans", len(orphans))
        return jsonify(orphans)

    def _audit_workspace_roots(db: Database) -> list[str]:
        """Root folder paths of the active workspace, derived server-side.

        An audit run is recorded as a clean workspace-wide check, so ``root``
        query params are ignored: a subset request must not certify the
        whole workspace. Folders seen only through a ``workspace_photos``
        grant are excluded, so whole-folder audits cannot enumerate or
        import sibling files the workspace has no claim to.
        """
        return workspace_folders.get_audit_root_paths(db)

    @blueprint.route("/api/audit/untracked")
    def api_audit_untracked() -> ResponseReturnValue:
        db = get_db()
        from audit import check_untracked

        untracked = check_untracked(db, _audit_workspace_roots(db))
        with db.transaction():
            db.audit.record_run("untracked", len(untracked))
        return jsonify(untracked)

    @blueprint.route("/api/audit/sidecars")
    def api_audit_sidecars() -> ResponseReturnValue:
        db = get_db()
        from audit import check_stray_sidecars

        strays = check_stray_sidecars(_audit_workspace_roots(db))
        with db.transaction():
            db.audit.record_run("sidecars", len(strays))
        return jsonify(strays)

    @blueprint.route("/api/audit/delete-sidecars", methods=["POST"])
    def api_audit_delete_sidecars() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        paths = body.get("paths", [])
        from audit import delete_stray_sidecars

        # Client-supplied paths are untrusted; anything outside the
        # workspace roots (the same roots the sidecars check scans)
        # is refused.
        if not isinstance(paths, list):
            return json_error("paths must be a list")
        deleted = delete_stray_sidecars(
            paths, _audit_workspace_roots(db), trash_paths=trash.trash_paths,
        )
        return jsonify({"ok": True, "deleted": deleted})

    @blueprint.route("/api/audit/integrity")
    def api_audit_integrity() -> ResponseReturnValue:
        """Current hash-verification state from the last verify run.

        Read-only: reports stored verdicts and coverage without
        re-hashing, so the audit page can render instantly. Re-hashing
        happens in the verify-hashes background job.
        """
        db = get_db()
        from audit import check_integrity

        return jsonify(check_integrity(db))

    @blueprint.route("/api/audit/camera-clocks")
    def api_audit_camera_clocks() -> ResponseReturnValue:
        db = get_db()
        from services.camera_clocks import check_camera_clocks

        result = check_camera_clocks(db)
        with db.transaction():
            db.audit.record_run("clocks", len(result["findings"]))
        return jsonify(result)

    @blueprint.get("/api/audit/gps-jumps")
    def api_gps_jumps() -> ResponseReturnValue:
        from services.gps_jumps import check_gps_jumps

        db = get_db()
        findings = check_gps_jumps(db)
        with db.transaction():
            db.audit.record_run("gps", sum(not f["reviewed"] for f in findings))
        return jsonify(findings)

    @blueprint.post("/api/audit/gps-jumps")
    def api_review_gps_jump() -> ResponseReturnValue:
        from services.gps_jumps import check_gps_jumps

        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("action") not in ("apply", "restore"):
            return json_error("Choose a GPS correction to apply or restore.", 400)
        if type(body.get("folder_id")) is not int or not isinstance(body.get("key"), str):
            return json_error("Choose a finding from the GPS audit.", 400)
        db = get_db()
        with db.transaction(immediate=True):
            findings = check_gps_jumps(db, body["folder_id"])
            finding = next((f for f in findings if f.get("key") == body["key"]
                            and f["reviewed"] == (body["action"] == "restore")), None)
            if finding is None and body["action"] == "apply" and any(
                f.get("key") == body["key"] and f["reviewed"] for f in findings
            ):
                return jsonify({"ok": True})
            if finding is None or finding["conflict"]:
                return json_error("The GPS evidence changed. Check again.", 409)
            if body["action"] == "restore":
                db.audit.remove_gps_review(finding["ids"], finding["key"])
            elif not finding["reviewed"]:
                db.audit.apply_gps_review(finding["ids"], finding["key"], **finding["suggested"])
        return jsonify({"ok": True})

    @blueprint.route("/api/audit/accept-hash", methods=["POST"])
    def api_audit_accept_hash() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids = body.get("photo_ids") if isinstance(body, dict) else None
        from audit import accept_current_hash

        if not isinstance(photo_ids, list) or any(type(pid) is not int for pid in photo_ids):
            return json_error("photo_ids must be a list of integers")
        if set(photo_ids) - set(db.photo_visibility.visible_photo_ids(photo_ids)):
            return json_error("Photo unavailable in this audit.", 404)
        accepted = accept_current_hash(db, photo_ids)
        return jsonify({"ok": True, "accepted": accepted})

    @blueprint.route("/api/audit/summary")
    def api_audit_summary() -> ResponseReturnValue:
        db = get_db()
        from audit import build_summary

        return jsonify(build_summary(db, review=request.headers.get("X-Vireo-Review")))

    @blueprint.route("/api/audit/resolve", methods=["POST"])
    def api_audit_resolve() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_id = body.get("photo_id")
        direction = body.get("direction")
        # resolve_drift silently no-ops on any other direction value, so a
        # typo would otherwise return {"ok": true} without resolving anything.
        if direction not in ("use_db", "use_xmp"):
            return json_error("direction must be 'use_db' or 'use_xmp'")
        if isinstance(photo_id, bool) or not isinstance(photo_id, int):
            return json_error("photo_id must be an integer")
        # Photos are global; resolving queues sidecar writes (or rewrites
        # keywords from the XMP) under the active workspace, so it may only
        # touch a photo that workspace can see -- the same set drift lists.
        if photo_id not in db.photo_visibility.visible_photo_ids([photo_id]):
            return json_error("photo not found", 404)
        from audit import drift_for_photo

        # A sidecar Vireo cannot read takes only some directions (or none);
        # refuse the others rather than answer ok for a no-op, or for queued
        # writes the sync will fail on.
        drift = drift_for_photo(db, photo_id)
        if drift is not None and direction not in drift["resolutions"]:
            return json_error(
                f"Vireo could not read the XMP sidecar for {drift['filename']}: "
                f"{drift['xmp_error']}.",
                409,
                code="drift_resolution_unavailable",
                message=drift["advice"],
            )
        if not resolve_drift_with_history(db, photo_id, direction):
            return json_error(
                "The XMP sidecar is unavailable. Check for drift again.",
                409, code="drift_resolution_unavailable",
            )
        return jsonify({"ok": True})

    @blueprint.route("/api/audit/resolve-all", methods=["POST"])
    def api_audit_resolve_all() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        direction = body.get("direction")
        if direction not in ("use_db", "use_xmp"):
            return json_error("direction must be 'use_db' or 'use_xmp'")
        from audit import check_drift

        token = body.get("review_token")
        if not token:
            return json_error("Check for drift and review the differences before resolving them.", 409)
        drifts = check_drift(db)
        if token != drift_token(db, drifts):
            return json_error("The differences changed. Review the new scan before resolving them.", 409)
        resolved = skipped = 0
        try:
            for d in drifts:
                if direction in d["resolutions"] and resolve_drift_with_history(db, d["photo_id"], direction, reviewed=d):
                    resolved += 1
                else:
                    skipped += 1
        except DriftChangedError:
            effect = "queued for sync" if direction == "use_db" else "updated in the catalog"
            count = f"{resolved} photo was" if resolved == 1 else f"{resolved} photos were"
            return json_error(f"Repair stopped because a difference changed. {count} {effect}. Review the new scan.", 409)
        response = {"ok": True, "resolved": resolved}
        if skipped:
            response["skipped"] = skipped
            response["warning"] = _resolve_all_skipped_warning(direction, skipped)
        return jsonify(response)

    @blueprint.route("/api/audit/remove-orphans", methods=["POST"])
    def api_audit_remove_orphans() -> ResponseReturnValue:
        """Drop DB rows for photos whose source file is gone from disk,
        and unlink the cached thumbnails / previews / working copies that
        were derived from them.

        Routed through ``catalog_deletion.delete_photos`` rather than the older
        ``audit.remove_orphans`` so all the FK-cascading cleanup
        (detections, predictions, collection rules, iNat submissions)
        runs and ``cleanup_cached_files_for_deleted_photos`` unlinks
        the on-disk derivatives. Skipping the cache cleanup is what
        leaves stale ``<id>.jpg`` thumbnails behind that then attach to
        whatever new photo later inherits the freed rowid.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        photo_ids = body.get("photo_ids", [])
        if not isinstance(photo_ids, list) or any(type(pid) is not int for pid in photo_ids):
            return json_error("photo_ids must be a list of integers")
        if not photo_ids:
            return jsonify({"ok": True, "removed": 0})

        result = remove_orphans_with_history(
            db, photo_ids, offline=OfflineRemoval(config["THUMB_CACHE_DIR"], body.get("offline_confirmation")),
        )
        cleanup_cached_files_for_deleted_photos(result.get("files", []))
        if result.get("deleted"):
            invalidate_missing_originals()
        return jsonify({"ok": True, "removed": result.get("deleted", 0)})

    @blueprint.route("/api/audit/import-untracked", methods=["POST"])
    def api_audit_import_untracked() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        paths = body.get("paths", [])
        if not isinstance(paths, list) or any(
            not isinstance(p, str) or not p for p in paths
        ):
            return json_error("paths must be a list of file paths")
        # The scan behind this creates a folder row for each file's parent
        # and links it into the active workspace, so a path outside the
        # workspace's roots would graft an arbitrary directory onto it.
        # Accept only what /api/audit/untracked can report: files under a
        # workspace root, outside app-managed libraries.
        from image_loader import is_excluded_scan_path

        roots = [os.path.normpath(r) for r in _audit_workspace_roots(db)]
        rejected = []
        for path in paths:
            if not os.path.isabs(path) or is_excluded_scan_path(path):
                rejected.append(path)
                continue
            norm = os.path.normpath(path)
            if not any(_path_within(norm, root) for root in roots):
                rejected.append(path)
        if rejected:
            return json_error(
                f"paths outside the library's folders: {rejected}"
            )
        # A workspace root may contain a descendant that another workspace has
        # staged as a local copy. Staging rebased the descendant's catalog
        # rows to the local path, so its originals now read as "untracked"
        # under this workspace's root and pass the containment check above.
        # Refuse them, or the scan behind ``import_untracked`` recreates the
        # original-path rows the local copy was meant to replace. Include
        # queued folder-stage jobs so a stage waiting for its worker can
        # still block an admission that would race it.
        #
        # ``import_untracked`` runs synchronously in this request rather than
        # as a runner job, so ``_busy_job`` cannot observe it. Hold
        # ``stage_boundary_lock`` across the entire import so a folder-stage
        # request that arrives after the conflict check but before the scan
        # finishes still blocks on the same guard the stage admission takes;
        # otherwise a stage could rebase the same subtree while this handler
        # is still cataloging its originals.
        runner = get_runner()
        from audit import import_untracked

        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        with stage_boundary_lock():
            pending_sources = stage_pending_source_paths(
                runner.list_jobs if runner is not None else None, db,
            )
            conflict = local_copy_scan_conflict(
                db, paths,
                active_workspace_id=db.catalog_key,
                pending_stage_sources=pending_sources,
            )
            if conflict:
                return json_error(conflict, 409)
            try:
                imported = import_untracked(
                    db, paths,
                    vireo_dir=vireo_dir,
                    thumb_cache_dir=config["THUMB_CACHE_DIR"],
                )
            finally:
                try:
                    invalidate_missing_originals()
                except Exception:  # broad: cache invalidation is best-effort; the import already committed
                    log.exception(
                        "Failed to invalidate missing-originals cache after audit import"
                    )
        # Audit import calls scanner.scan just like the standalone scan and
        # import paths. Without ExifTool the newly imported photos still lose
        # capture date, GPS, and camera info; the frontend renders any warning
        # as a toast so the user isn't told the import "succeeded" silently.
        response = {"ok": True, "imported": imported}
        metadata_warning = scan_metadata_warning()
        if metadata_warning:
            response["warning"] = metadata_warning
        return jsonify(response)

    return blueprint
