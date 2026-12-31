"""Audit: catalog-versus-disk consistency checks and their repairs.

The ``/api/audit/*`` routes back the Audit page: metadata drift between the
database and XMP sidecars, orphaned catalog rows, untracked files, stray
sidecars, hash integrity, subject evidence, GPS jumps, and camera clocks.
Clock corrections use the capture-time job.
Background jobs save detailed reports for either one Library view's fixed
review or the whole library. Only a whole-library scan can mark the library
as checked or walk folders for files outside the catalog.
"""

from __future__ import annotations

import logging
import os
import zlib
from typing import TYPE_CHECKING

from app_paths import media_root
from flask import Blueprint, Response, g, jsonify, request
from metadata import scan_metadata_warning
from repositories.audit_coverage import RULES
from services import workspace_folders
from services.audit_jobs import action_summary, drift_token, unavailable_folders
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
        ``realpath`` so a directory symlink inside the library root
        that points outside
        cannot smuggle an out-of-tree path past the containment check: the
        scanner later canonicalizes the parent through the link and would
        otherwise catalog files under a directory the library does not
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

    def start_check(db: Database, key: str) -> None:
        with db.transaction(immediate=True):
            db.audit.coverage.start()
            db.audit.coverage.stage(key, None)

    def record_check(db: Database, key: str, count: int, unchecked: list[str] | None = None) -> None:
        if not getattr(g, "library_review", None):
            with db.transaction():
                ran_at = db.audit.record_run(key, count)
                if key in RULES:
                    db.audit.coverage.complete(key, None, ran_at, unchecked or [])

    @blueprint.before_request
    def guard_review() -> ResponseReturnValue | None:
        # Legacy synchronous scans always publish a full workspace verdict.
        # Review callers can read their reports and use photo-level repairs.
        if not request.headers.get("X-Vireo-Review"):
            return None
        if request.method in ("GET", "HEAD") and request.endpoint not in {
            "audit.api_audit_summary", "audit.api_audit_integrity", "audit.api_audit_outstanding",
            "audit.api_audit_reports", "audit.api_audit_report", "audit.api_subject_counts",
        }:
            return json_error("Use a background audit for a Library review.", 409)
        if request.endpoint in {"audit.api_audit_import_untracked", "audit.api_audit_delete_sidecars"}:
            return json_error("Folder checks require the whole library.", 409)
        return None

    @blueprint.get("/api/audit/reports")
    def api_audit_reports() -> ResponseReturnValue:
        """Reattach to a running job and discover reports without loading their rows."""
        db = get_db()
        review = request.headers.get("X-Vireo-Review")
        job_id = request.args.get("job_id")
        name = "Whole library"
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
        start_check(db, "subjects")
        report = subject_audit(db)
        record_check(db, "subjects", len(report["findings"]))
        return jsonify(report)

    @blueprint.route("/api/audit/subjects/counts")
    def api_subject_counts() -> ResponseReturnValue:
        from services.subject_audit import subject_findings

        db = get_db()
        with db.transaction(join=True):
            db.hold_read_snapshot()
            rows = subject_findings(db)
            counts = {key: sum(row[key] for row in rows)
                      for key in ("unnamed", "stale_mask", "stale_score", "unverified_box")}
            if request.args.get("include") != "selection":
                return jsonify(counts)
            # An orphaned mask has no replacement target. Unverified reviewer
            # boxes need confirmation on the original before processing.
            ids = [row["id"] for row in rows if row["detection_id"] is not None
                   and not row["unverified_box"] and (row["stale_mask"] or row["stale_score"])]
            return jsonify(**counts, catalog=db.library.catalog(),
                           selection=db.photos.filter_out_wildlife_excluded(ids))

    @blueprint.route("/api/audit/drift")
    def api_audit_drift() -> ResponseReturnValue:
        db = get_db()
        from audit import check_drift

        start_check(db, "drift")
        unchecked = unavailable_folders(db)
        drifts = check_drift(db)
        record_check(db, "drift", len(drifts), unchecked)
        if request.args.get("review") == "1":
            return jsonify(rows=drifts, review_token=drift_token(db, drifts))
        return jsonify(drifts)

    @blueprint.route("/api/audit/orphans")
    def api_audit_orphans() -> ResponseReturnValue:
        db = get_db()
        from audit import check_orphans

        start_check(db, "orphans")
        unchecked: list[str] = []
        orphans = check_orphans(db, unchecked_folders=unchecked)
        record_check(db, "orphans", len(orphans), unchecked)
        return jsonify(orphans)

    def _audit_library_roots(db: Database) -> list[str]:
        """Read the library's folder roots, ignoring client-supplied paths.

        Including an individual photo does not grant access to its siblings.
        """
        return workspace_folders.get_audit_root_paths(db)

    @blueprint.route("/api/audit/untracked")
    def api_audit_untracked() -> ResponseReturnValue:
        db = get_db()
        from audit import check_untracked

        untracked = check_untracked(db, _audit_library_roots(db))
        record_check(db, "untracked", len(untracked))
        return jsonify(untracked)

    @blueprint.route("/api/audit/sidecars")
    def api_audit_sidecars() -> ResponseReturnValue:
        db = get_db()
        from audit import check_stray_sidecars

        strays = check_stray_sidecars(_audit_library_roots(db))
        record_check(db, "sidecars", len(strays))
        return jsonify(strays)

    @blueprint.route("/api/audit/delete-sidecars", methods=["POST"])
    def api_audit_delete_sidecars() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        paths = body.get("paths", [])
        from audit import delete_stray_sidecars

        # Client-supplied paths are untrusted; anything outside the
        # library roots (the same roots the sidecars check scans)
        # is refused.
        if not isinstance(paths, list):
            return json_error("paths must be a list")
        deleted = delete_stray_sidecars(
            paths, _audit_library_roots(db), trash_paths=trash.trash_paths,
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

        start_check(db, "clocks")
        result = check_camera_clocks(db)
        record_check(db, "clocks", len(result["findings"]))
        return jsonify(result)

    @blueprint.get("/api/audit/gps-jumps")
    def api_gps_jumps() -> ResponseReturnValue:
        from services.gps_jumps import check_gps_jumps

        db = get_db()
        start_check(db, "gps")
        findings = check_gps_jumps(db)
        record_check(db, "gps", sum(not f["reviewed"] for f in findings))
        return jsonify(findings)

    @blueprint.get("/api/audit/gps-jumps/places")
    def api_gps_jump_places() -> ResponseReturnValue:
        """The places assigned to a finding's photos, as points to choose from."""
        from services.gps_jumps import assigned_places, check_gps_jumps

        folder_id = request.args.get("folder_id", type=int)
        if folder_id is None:
            return json_error("Choose a finding from the GPS audit.", 400)
        db = get_db()
        finding = next((f for f in check_gps_jumps(db, folder_id) if f.get("key") == request.args.get("key")), None)
        if finding is None:
            return json_error("The GPS evidence changed. Check again.", 409)
        return jsonify(assigned_places(db, finding["ids"]))

    @blueprint.post("/api/audit/gps-jumps")
    def api_review_gps_jump() -> ResponseReturnValue:
        from services.gps_jumps import check_gps_jumps, correction_point

        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("action") not in ("apply", "restore"):
            return json_error("Choose a GPS correction to apply or restore.", 400)
        if type(body.get("folder_id")) is not int or not isinstance(body.get("key"), str):
            return json_error("Choose a finding from the GPS audit.", 400)
        db = get_db()
        with db.transaction(immediate=True):
            findings = check_gps_jumps(db, body["folder_id"])
            current = next((f for f in findings if f.get("key") == body["key"]), None)
            if body["action"] == "restore":
                if current is None or not current["reviewed"] or current["conflict"]:
                    return json_error("The GPS evidence changed. Check again.", 409)
                db.audit.remove_gps_review(current["ids"], current["key"])
                return jsonify({"ok": True})
            if current is None or current["conflict"]:
                return json_error("The GPS evidence changed. Check again.", 409)
            point = correction_point(current, body)
            if point is None:
                return json_error("Choose where these photos were taken.", 400)
            if not current["reviewed"]:
                db.audit.apply_gps_review(current["ids"], current["key"], **point)
            elif point != current["suggested"]:
                return json_error("These photos already have a chosen location. Restore the camera GPS first.", 409)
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

    @blueprint.get("/api/audit/outstanding/<check>")
    def api_audit_outstanding(check: str) -> ResponseReturnValue:
        if check not in RULES:
            return json_error("Choose a photo check.")
        after = request.args.get("after", "0", type=str)
        if not after or len(after) > 19 or not after.isdecimal() or int(after) >= 2**63:
            return json_error("Invalid page of photos.")
        review = request.headers.get("X-Vireo-Review")
        return jsonify(get_db().audit.coverage.outstanding(review, check, int(after)))

    @blueprint.route("/api/audit/summary")
    def api_audit_summary() -> ResponseReturnValue:
        db = get_db()
        from audit import build_summary

        review = request.headers.get("X-Vireo-Review")
        summary = build_summary(db, review=review)
        summary["actions"] = action_summary(db, review, summary["integrity"])
        summary["coverage"] = db.audit.coverage.summary(review)
        if summary["status"] == "intact" and any(c["outstanding"] for c in summary["coverage"].values()):
            summary["status"] = "stale"
        return jsonify(summary)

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
        # keywords from the XMP) for a library photo. Check the same
        # membership that the drift scan uses.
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
        # and adds it to the library. Only accept files that
        # /api/audit/untracked can report under library roots, excluding
        # app-managed libraries.
        from image_loader import is_excluded_scan_path

        roots = [os.path.normpath(r) for r in _audit_library_roots(db)]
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
        # A library folder can contain a subfolder staged for local work.
        # Its catalog rows now point to the local copy, so the originals
        # appear untracked and pass the containment check above.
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
