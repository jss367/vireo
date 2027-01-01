"""Derived-data caches and results.

The preview cache (``/api/preview-cache``), the portable computation cache
(``/api/computation-cache`` status, export and import), the global detector
cache stats (``/api/detection-cache/stats``), a photo's stored detections
(``/api/detections/<id>``), and the cached culling analysis with its apply
step (``/api/culling/*``). Everything here reads or clears data Vireo derived
from photos; nothing here downloads or configures a model (that is
``web.models``).
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import math
import os
import tempfile
from collections.abc import Callable
from typing import IO, TYPE_CHECKING

from app_paths import media_root
from config import config_value
from flask import Blueprint, g, jsonify, make_response, request
from keep_safety import review_culling_suggestions
from photo_payload import attach_nested_edit_recipes
from services import detection_store
from web.operations import Operation, cache_action, operation_job
from web.operations import start as start_operation

if TYPE_CHECKING:
    from computation_cache import ArtifactStore
    from db import Database
    from flask.typing import ResponseReturnValue
    from job_runner.lineage import JobLineage
    from services.service_types import JsonDict, JsonError
    from web.background_jobs import JobLaunch
    from web.web_types import AppConfig, GetDb

log = logging.getLogger(__name__)


def create_caches_blueprint(
    get_db: GetDb, json_error: JsonError, db_path: str, config: AppConfig,
    *, start_thumbnail_recheck: Callable[[JobLineage | None], JsonDict],
) -> Blueprint:
    """Build the derived-caches blueprint.

    ``config`` is the Flask app's config mapping (``THUMB_CACHE_DIR`` for the
    previews directory, ``COMPUTATION_CACHE_DIR`` for the artifact store),
    read when a request runs rather than when the app is built. ``db_path``
    locates the per-workspace culling results file beside the catalog.
    """
    blueprint = Blueprint("caches", __name__)

    @blueprint.route("/api/thumbnail-cache/recheck", methods=["POST"])
    def api_thumbnail_cache_recheck() -> ResponseReturnValue:
        """Reconcile recorded thumbnail presence across the whole catalog."""
        return jsonify(start_thumbnail_recheck(g.get("recovery_lineage"))), 202

    @blueprint.route("/api/detections/<int:photo_id>")
    def api_detections(photo_id: int) -> ResponseReturnValue:
        """Get all detections for a photo."""
        db = get_db()
        # Check library membership before exposing detections, just as
        # the thumbnail route does.
        if db.photos.get(photo_id, verify_workspace=True) is None:
            return json_error("not found", 404)
        dets = detection_store.get_detections(db, photo_id)
        return jsonify([dict(d) for d in dets])

    def _computation_store() -> ArtifactStore:
        from computation_cache import ArtifactStore

        return ArtifactStore(config["COMPUTATION_CACHE_DIR"])

    @blueprint.route("/api/computation-cache")
    def api_computation_cache_status() -> ResponseReturnValue:
        """Return local portable-object and currently exportable-run counts."""
        from computation_cache import exportable_run_counts

        export_summary = exportable_run_counts(get_db())
        return jsonify({
            **_computation_store().stats(),
            "exportable": export_summary,
            "experimental": True,
            "artifact_schema": 1,
        })

    @blueprint.route("/api/computation-cache/export")
    def api_computation_cache_export() -> ResponseReturnValue:
        """Download portable detector/classifier results as a cache bundle."""
        return export_cache(get_db(), request.args.get("types", "detection,classification"),
                            request.args.get("device_label"))

    @blueprint.post("/api/jobs/cache-export")
    @operation_job
    def export_job(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        requested = body.get("types", "")
        if not isinstance(requested, str) or not requested:
            return json_error("Choose at least one result type.")

        def work(op: Operation) -> JsonDict:
            op.progress("Preparing analysis results")
            reply = export_cache(op.db, requested, None, op)
            return op.response(reply, "Analysis results ready to download")

        return start_operation(ctx, "cache-export", requested, work, config={"types": requested})

    def export_cache(db: Database, requested: str, device: str | None,
                     op: Operation | None = None) -> ResponseReturnValue:
        import datetime as _datetime

        from computation_cache import exportable_artifacts, write_bundle

        artifact_types = {part.strip() for part in requested.split(",") if part.strip()}
        # exportable_artifacts dependency-closes the copy set — a classifier
        # export always drags its detector dependencies along.  Mirror that
        # expansion here so detector artifacts forwarded from the local
        # object store (e.g. imports whose photos were not yet cataloged
        # when they landed) travel with the classifications that reference
        # them; otherwise the destination has to reproduce detection from
        # model weights it may not have.
        if "classification" in artifact_types:
            artifact_types = artifact_types | {"detection"}
        try:
            database_artifacts, summary = exportable_artifacts(
                db, artifact_types=artifact_types,
            )
            stored_artifacts = [
                artifact for _digest, artifact
                in (_computation_store().iter_artifacts() or ())
                if artifact["type"] in artifact_types
            ]
            if op:
                op.ctx.checkpoint(op.job)
                op.progress("Writing analysis bundle")
                op.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd, temp_path = tempfile.mkstemp(suffix=".vireo-cache", dir=op.directory if op else None)
            os.close(fd)
            try:
                manifest = write_bundle(
                    temp_path,
                    [*database_artifacts, *stored_artifacts],
                    device_label=device or None,
                    progress=op.bundle_progress if op else None,
                )
                if op:
                    from file_replace import replace_file
                    op.commit_phase()
                    replace_file(temp_path, op.directory / "results.vireo-cache")
                    return jsonify(objects=manifest["object_count"], job_id=op.id)
                with open(temp_path, "rb") as handle:
                    body = handle.read()
            finally:
                with contextlib.suppress(OSError):
                    os.unlink(temp_path)
        except ValueError as exc:
            return json_error(str(exc), status=400)

        today = _datetime.date.today().isoformat()
        response = make_response(body)
        response.headers["Content-Type"] = "application/vnd.vireo.cache+zip"
        response.headers["Content-Disposition"] = (
            f'attachment; filename="vireo-results-{today}.vireo-cache"'
        )
        response.headers["X-Vireo-Cache-Objects"] = str(manifest["object_count"])
        response.headers["X-Vireo-Cache-Skipped-Legacy"] = str(
            summary["skipped_legacy"]
        )
        return response

    @blueprint.route("/api/computation-cache/import", methods=["POST"])
    def api_computation_cache_import() -> ResponseReturnValue:
        """Validate, store, and immediately apply an uploaded cache bundle."""
        upload = request.files.get("file")
        if not upload or not upload.filename:
            return json_error("a .vireo-cache file is required")
        if request.headers.get("Prefer") != "respond-async":
            return import_cache(get_db(), upload.stream)
        # Flask closes its upload at request teardown. Keep the worker's
        # private copy off the job dict, including for very large bundles.
        staged = tempfile.TemporaryFile()  # noqa: SIM115 - ownership transfers to the job below
        digest = hashlib.sha256()
        while chunk := upload.stream.read(1024 * 1024):
            digest.update(chunk)
            staged.write(chunk)
        staged.seek(0)

        def work(op: Operation) -> JsonDict:
            with staged:
                op.progress("Validating analysis results")
                result = make_response(import_cache(op.db, staged, op))
                return op.response(result, f"Imported {result.get_json().get('added', 0):,} new analysis results")

        # The job owns the staged copy only when this request started it;
        # otherwise (including when starting it raised) close it here.
        owned_by_job = False
        try:
            reply = make_response(operation_job(
                lambda ctx: start_operation(ctx, "cache-import", digest.hexdigest(), work, exclusive=True)
            )())
            owned_by_job = reply.status_code == 202 and not reply.get_json()["joined"]
        finally:
            if not owned_by_job:
                staged.close()
        return reply

    def import_cache(db: Database, stream: IO[bytes], op: Operation | None = None) -> ResponseReturnValue:
        import zipfile

        from computation_cache import (
            CacheFormatError,
            import_bundle,
            materialize_local_store,
        )

        try:
            store = _computation_store()
            # Stream the upload through the store so a large bundle never
            # accumulates every parsed artifact in Python at once — the
            # returned "artifacts" field is intentionally empty and
            # materialization reads back from the store's on-disk objects.
            imported = import_bundle(stream, store, progress=op.bundle_progress if op else None,
                                     before_commit=op.commit_phase if op else None)
            if op:
                op.progress("Applying saved results to photos")
            # An explicit user-initiated import is a trust action for the
            # runtimes this bundle carries: quarantine gates for unknown
            # detector/classifier runtimes exist to keep drive-by
            # materialize calls from surfacing foreign inference, but
            # here the user chose the source. Whitelist the artifact-
            # supplied fingerprints so the objects they just uploaded
            # actually plant instead of getting stranded in the store.
            detector_rts = imported["detector_runtimes"]
            classifier_rts = imported["classifier_runtimes"]
            # Persist the trust so later materialize_local_store calls
            # from run_classify_job / the pipeline accept these runtimes
            # too. Without persistence, a bundle imported before its
            # matching photos are cataloged would leave those artifacts
            # quarantined forever — the one-shot whitelist below only
            # covers this HTTP call.
            store.record_trusted_runtimes(
                detector_runtimes=detector_rts,
                classifier_runtimes=classifier_rts,
            )
            applied = materialize_local_store(
                db, store=store,
                known_runtimes=detector_rts,
                known_classifier_runtimes=classifier_rts,
            )
        except (CacheFormatError, zipfile.BadZipFile) as exc:
            return json_error(str(exc), status=400)
        return jsonify({
            "ok": True,
            "objects": imported["manifest"]["object_count"],
            "added": imported["added"],
            "already_present": imported["already_present"],
            **applied,
        })

    def _recommended_preview_cache_mb(db: Database) -> int:
        """Recommend a quota that fits one preview per photo across the
        whole library.

        Uses the measured average bytes-per-preview from the existing
        ``preview_cache`` rows when available, otherwise falls back to
        500 KB (a typical 1920px JPEG at quality 90). Photos are global
        across workspaces so this is a library-wide count, not
        library-scoped.

        Returns 0 when the photos table is empty (avoids a "recommended
        0 MB" surprise on a fresh install).
        """
        photo_count = db.photos.count_all()
        if not photo_count:
            return 0
        avg = db.caches.preview_average_bytes()
        avg_bytes = avg if avg else 500 * 1024
        recommended_bytes = photo_count * avg_bytes
        return max(1, int(recommended_bytes / 1024 / 1024) + 1)

    @blueprint.route("/api/preview-cache")
    def api_preview_cache() -> ResponseReturnValue:
        """Return counts and totals for both preview cache families, plus quota."""
        import config as cfg
        db = get_db()
        count = db.caches.preview_entry_count()
        total = db.caches.preview_total_bytes()
        quota_mb = config_value(cfg.load(), "preview_cache_max_mb")
        return jsonify({
            "count": count,
            "total_size": total,
            "quota_bytes": int(quota_mb) * 1024 * 1024,
            "recommended_mb": _recommended_preview_cache_mb(db),
        })

    @blueprint.route("/api/preview-cache/clear", methods=["POST"])
    @cache_action(get_db, "Clear preview cache")
    def api_preview_cache_clear(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Delete every preview_cache file and row, including legacy and
        untracked files in the previews directory.

        Tracked rows whose on-disk files couldn't be unlinked (e.g. a
        locked or permission-restricted file) are kept so accounting
        and future eviction still reflect the leaked bytes — otherwise
        /api/preview-cache would under-report and eviction would stop
        targeting them.
        """
        import re

        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        preview_dir = os.path.join(vireo_dir, "previews")

        tracked = db.caches.preview_entry_count()
        paired_rows = db.caches.paired_preview_oldest_first()

        # Matches {id}.jpg (legacy /full cache) and {id}_{size}.jpg (current).
        pattern = re.compile(r"^(\d+)(?:_(\d+))?\.jpg$")
        sized_pat = re.compile(r"^(\d+)_(\d+)\.jpg$")
        files_removed = 0
        failed_tracked = []  # (photo_id, size) tuples for sized files we couldn't unlink
        if os.path.isdir(preview_dir):
            for fname in os.listdir(preview_dir):
                if not pattern.match(fname):
                    continue
                try:
                    os.remove(os.path.join(preview_dir, fname))
                    files_removed += 1
                except OSError:
                    m = sized_pat.match(fname)
                    if m:
                        failed_tracked.append((int(m.group(1)), int(m.group(2))))

        # Drop every ordinary row except the ones whose file couldn't be
        # unlinked. Uncommitted here: caches.preview_delete_entries below
        # commits it with the paired rows.
        db.caches.preview_delete_all_except(failed_tracked)

        # Paired previews live under their own source-state filenames, but
        # the Clear Preview Cache control covers the shared disk budget.
        # Keep failed unlinks tracked just as for ordinary previews, and
        # remove legacy/untracked shadow files as well.
        paired_dir = os.path.join(preview_dir, "paired")
        failed_paired = set()
        if os.path.isdir(paired_dir):
            for name in os.listdir(paired_dir):
                if not name.endswith(".jpg"):
                    continue
                try:
                    os.remove(os.path.join(paired_dir, name))
                    files_removed += 1
                except FileNotFoundError:
                    pass
                except OSError:
                    failed_paired.add(name)
        with db.transaction():
            db.caches.preview_delete_entries(
                [],
                [row["filename"] for row in paired_rows
                 if row["filename"] not in failed_paired],
            )

        remaining = db.caches.preview_entry_count()
        cleared = tracked - remaining

        return jsonify({
            "cleared": cleared,
            "files_removed": files_removed,
            "failed": len(failed_tracked) + len(failed_paired),
        })

    @blueprint.route("/api/detection-cache/stats")
    def api_detection_cache_stats() -> ResponseReturnValue:
        """Return global detector-cache stats for the settings page.

        `detector_runs` is shared across workspaces, so the numbers do
        not depend on the library.
        """
        db = get_db()
        return jsonify(db.model_runs.get_global_detection_stats())

    @blueprint.route("/api/culling/results")
    def api_culling_results() -> ResponseReturnValue:
        """Return the most recent culling analysis results for the library."""
        db = get_db()
        cache_path = os.path.join(os.path.dirname(db_path), f"culling_results_ws{db.catalog_key}.json")
        if not os.path.exists(cache_path):
            return json_error("No culling analysis found. Run one first.", 404)

        with open(cache_path) as f:
            results = json.load(f)

        # Enrich with photo metadata for the UI
        photo_ids = {p["photo_id"] for g in results["species_groups"]
                     for s in g.get("scene_groups", g.get("pose_groups", [])) for p in s["photos"]}
        photo_ids.update(p["photo_id"] for g in results["species_groups"] for p in g.get("photos_data", []))
        photo_flags = db.photo_review.culling_flag_states(photo_ids)
        for sg in results["species_groups"]:
            for pg in sg.get("scene_groups", sg.get("pose_groups", [])):
                for photo in pg["photos"]:
                    p = db.photos.get(photo["photo_id"])
                    if p:
                        photo["filename"] = p["filename"]
                        photo["sharpness"] = p["sharpness"]
                        photo["subject_sharpness"] = p["subject_sharpness"]
                        photo["quality_score"] = p["quality_score"]
        review_culling_suggestions(results, photo_flags)
        attach_nested_edit_recipes(db, results)

        return jsonify(results)

    @blueprint.route("/api/culling/orphans")
    def api_culling_orphans() -> ResponseReturnValue:
        """Rejects whose keeper was since deleted or rejected itself.

        A photo rejected in favor of another is only as rejected as that
        photo is kept; when the keeper goes, the reject must come back for
        review instead of staying silently rejected.
        """
        db = get_db()
        orphans = db.photo_review.orphaned_rejections()
        return jsonify({"orphans": orphans, "count": len(orphans)})

    @blueprint.route("/api/culling/apply", methods=["POST"])
    def api_culling_apply() -> ResponseReturnValue:
        """Apply culling decisions — flag keepers and reject others.

        ``unflag`` carries the photos the user explicitly moved back to
        Review on the cull page. Without it those photos would keep a stale
        "flagged"/"rejected" flag from an earlier apply, and the cull page
        would show that old flag back on the card the moment the decision
        stopped being a session override — a silently reverted decision.
        Only ids the client sends are touched, never every REVIEW photo.

        ``rejections`` (optional) says what each reject lost to:
        ``[{"photo_id", "keeper_photo_id", "comparison"}]``, every
        ``photo_id`` one of ``rejects`` and every keeper a photo that is not
        itself being rejected or cleared here (the service also refuses a
        keeper whose current flag is rejected). A null ``keeper_photo_id``
        is a reject decided now with nothing kept to compare against; a
        reject sent with no entry at all keeps whatever record it has.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        keepers = body.get("keepers", [])
        rejects = body.get("rejects", [])
        unflag = body.get("unflag", [])

        for name, value in (("keepers", keepers), ("rejects", rejects),
                            ("unflag", unflag)):
            if not isinstance(value, list):
                return json_error(f"{name} must be a list")
            if not all(_valid_photo_id(pid) for pid in value):
                return json_error(f"{name} must contain valid integer photo ids")

        keepers = list(dict.fromkeys(keepers))
        rejects = list(dict.fromkeys(rejects))
        unflag = list(dict.fromkeys(unflag))
        rejections = _parse_rejections(body.get("rejections", []), rejects, unflag)
        if isinstance(rejections, str):
            return json_error(rejections)

        # A photo listed in more than one action would otherwise land on
        # whichever mutation ran last (or whichever kept its old flag), so
        # the endpoint's answer would depend on prior state. Reject the
        # payload before touching anything.
        overlaps = (
            (set(keepers) & set(rejects), "keepers", "rejects"),
            (set(keepers) & set(unflag), "keepers", "unflag"),
            (set(rejects) & set(unflag), "rejects", "unflag"),
        )
        for shared, a, b in overlaps:
            if shared:
                pid = next(iter(sorted(shared)))
                return json_error(
                    f"Photo {pid} listed in both {a} and {b}", 400
                )

        from services.photo_review import PhotoReviewService

        try:
            counts = PhotoReviewService(db).apply_culling_flags(
                keepers, rejects, unflag, rejections=rejections,
            )
        except ValueError as e:
            return json_error(str(e), 403)
        log.info("Culling applied: %s", counts)
        return jsonify({"ok": True, **counts, "rejections": len(rejections)})

    return blueprint


def _valid_photo_id(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and 0 < value < 2**63


#: A comparison is a few named numbers and short strings; anything larger is
#: not a measurement but a payload, and the column is not for that.
COMPARISON_MAX_KEYS = 12
COMPARISON_MAX_JSON_CHARS = 1000
COMPARISON_MAX_ABS_INT = 2**53


def _valid_comparison(value: object) -> bool:
    if value is None:
        return True
    if not isinstance(value, dict) or len(value) > COMPARISON_MAX_KEYS:
        return False
    if not all(isinstance(key, str) and _valid_comparison_value(item) for key, item in value.items()):
        return False
    return len(json.dumps(value)) <= COMPARISON_MAX_JSON_CHARS


def _valid_comparison_value(item: object) -> bool:
    """A string, a finite number or None: NaN and Infinity are not JSON and would poison every later read."""
    if item is None or isinstance(item, str):
        return True
    if isinstance(item, bool) or not isinstance(item, (int, float)):
        return False
    if isinstance(item, int):
        # A measurement fits a double; an int past that range would overflow isfinite.
        return abs(item) <= COMPARISON_MAX_ABS_INT
    return math.isfinite(item)


def _parse_rejections(
    raw: object, rejects: list[int], unflag: list[int],
) -> dict[int, JsonDict] | str:
    """The relational rejects of an Apply payload, or the error text.

    Each entry rejects one of ``rejects`` in favor of a keeper that this
    Apply is not rejecting or clearing; a photo appears at most once.
    """
    if not isinstance(raw, list):
        return "rejections must be a list"
    rejected = set(rejects)
    excluded = rejected | set(unflag)
    parsed: dict[int, JsonDict] = {}
    for entry in raw:
        if not isinstance(entry, dict):
            return "rejections must contain objects"
        photo_id = entry.get("photo_id")
        keeper_id = entry.get("keeper_photo_id")
        comparison = entry.get("comparison")
        if not _valid_photo_id(photo_id) or not (keeper_id is None or _valid_photo_id(keeper_id)):
            return "rejections must carry integer photo_id and an integer or null keeper_photo_id"
        if photo_id not in rejected:
            return f"Rejection of photo {photo_id} is not among rejects"
        if keeper_id is None and comparison is not None:
            return "A rejection without a keeper carries no comparison"
        if keeper_id is not None and (keeper_id in excluded or keeper_id == photo_id):
            return f"Keeper {keeper_id} cannot itself be rejected or cleared"
        if photo_id in parsed:
            return f"Photo {photo_id} has more than one rejection"
        if not _valid_comparison(comparison):
            return "rejections comparison must be a small object of numbers and strings"
        parsed[photo_id] = {"keeper_photo_id": keeper_id, "comparison": comparison}
    return parsed
