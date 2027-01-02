"""Rebuild approved launches from retained inputs, never from a progress counter.

Paths are constants here. History can supply values for named arguments only.
The normal launchers still validate those values, check conflicts and open
worker connections. A retry is a new job, linked to the original.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urlencode

from flask import current_app, g, jsonify, request
from job_runner.history import JobHistoryUnavailable
from job_runner.lineage import JobLineage
from web.responses import json_error

if TYPE_CHECKING:
    from db import Database
    from flask import Blueprint
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict
    from web.web_types import GetDb, GetRunner


# Every listed field must be present, even a nullable scope selector. Missing
# input in an old record must never turn a selection into a library-wide run.
LAUNCHES = {
    "thumb_path_backfill": ("/api/thumbnail-cache/recheck", ""),
    "catalog-backup": ("/api/catalog-backups", ""),
    "thumbnails": ("/api/jobs/thumbnails", ""),
    "duplicate-scan": ("/api/duplicates/scan", ""),
    "verify-hashes": ("/api/jobs/verify-hashes", ""),
    "verify-models": ("/api/jobs/verify-all-models", ""),
    "metadata-repair": ("/api/jobs/repair-metadata", ""),
    "folder-health": ("/api/jobs/folder-health", ""),
    "browsing-cache-review": ("/api/storage/review-cleanup", ""),
    "download-taxonomy": ("/api/jobs/download-taxonomy", ""),
    "download-megadetector": ("/api/megadetector/download", ""),
    "audit": ("/api/jobs/audit", "check review"),
    "sharpness": ("/api/jobs/sharpness", "collection_id"),
    "cull": ("/api/jobs/cull", "collection_id separate_file_types time_window phash_threshold cross_bucket_merge"),
    "regroup": ("/api/jobs/regroup", "collection_id"),
    "extract-masks": ("/api/jobs/extract-masks", "collection_id"),
    "previews": ("/api/jobs/previews", "collection_id photo_ids"),
    "offline-cache": ("/api/jobs/offline-cache", "photo_ids preparation_token"),
    "prepare-full-resolution": ("/api/jobs/prepare-full-resolution", "photo_ids preparation_token"),
    "precompute-embeddings": ("/api/jobs/precompute-embeddings", "model_id labels_file"),
    "fetch-labels": ("/api/jobs/fetch-labels", "place_id place_name taxon_groups observation_filter name"),
    "classify": ("/api/jobs/classify", "collection_id labels_file labels_files model_id model_name "
                 "grouping_window similarity_threshold reclassify"),
    "cache-export": ("/api/jobs/cache-export", "types"),
    "video-scan": ("/api/videos/scan", "source"),
    "staging-verify": ("/api/import/orphaned-staging/verify", "path"),
    "card-cleanup-scan": ("/api/card-cleanup/scan", "source recursive"),
    "card-cleanup-verify": ("/api/card-cleanup/verify", "scan_job_id"),
    "library-discovery": ("/api/jobs/library-discovery", "catalog id"),
    "analysis-retry": ("/api/photos/analysis-retry", "photo_ids expected_primary_detection_id expected_reviewer_revision"),
    "representatives": ("/api/representatives/review", "species"),
}
SPECIAL = {"pipeline", "scan", "download-model", "video-proxy", "video-analysis", "subject-search",
           "analyze-subjects", "visual-index", "archive-analysis", "recompute-misses",
           "prepare-inat", "prepare-highlights"}
IMPORTS = {"import", "import-in-place", "import-parts"}
# These workers discover remaining work from durable outputs. They may
# revisit an item to check its inputs, even if the previous run saved it.
INCREMENTAL = {
    "thumbnails", "previews", "extract-masks", "prepare-full-resolution", "offline-cache",
    "precompute-embeddings", "metadata-repair", "classify",
}
REVIEW_AGAIN = {
    "duplicate-cleanup", "assign-locations", "inat-submit", "google-photos",
    "cache-cleanup", "cache-import", "capture-time", "sync", "batch-delete", "release-local-originals",
    "move-photos", "move-folder", "send-to-nas", "staging-delete", "card-cleanup-delete",
    "work-locally-stage", "work-locally-sync", "work-locally-discard", "work-locally-folder-stage",
    "work-locally-folder-sync", "work-locally-folder-discard", "catalog-restore-prepare",
    "retained-cache-cleanup", "retained-cache-maintenance", "browsing-cache-cleanup",
    "export", "inat-export", "publish-site", "export-site", "website-updates", "video-frame",
    "hdr", "focus-stack", "panorama", "prepare-export",
}
MANAGED = {
    "new_images_walk", "missing_originals_scan", "thumbnail-camera-rendering",
    "preview-cache-maintenance", "working_copy_backfill", "exif_search_backfill", "label-list-species-ids",
    "catalog-backups", "load-taxonomy", "highlight-ranking", "edit-suggestions",
}


MISS_FIELDS = {
    "rules", "visual", "collection_id", "folder_id", "rating_min", "keyword", "keyword_match_case",
    "keyword_whole_word", "date_from", "date_to", "color_label", "flag", "since", "detector_confidence",
    "miss_det_confidence", "miss_classifier_override_conf", "miss_bbox_area_min", "miss_oof_ratio",
    "miss_enabled", "include_coverage", "save_defaults",
}
COMPARISON_QUERY = {
    "prepare-inat": "trip folder_id date_from date_to location_id",
    "prepare-highlights": (
        "collection_id year rules folder_id visual library_view scope min_quality confidence_threshold limit_per_bucket "
        "species species_match_case species_whole_word q q_match_case q_whole_word confirmation highlight_selection "
        "species_only chosen_only hide_unidentified include_offline"
    ),
}


def comparison_config(kind: str, selection: JsonDict) -> JsonDict:
    """Capture the filters that define the species list and the chosen photos."""
    query = {key: request.args[key] for key in COMPARISON_QUERY[kind].split() if key in request.args}
    return {"query": query, "selection": selection}


@dataclass(frozen=True)
class Launch:
    path: str
    body: JsonDict
    incremental: bool = False


def _special(kind: str, cfg: JsonDict, workspace: int) -> Launch | None:
    if kind in COMPARISON_QUERY and isinstance(cfg.get("query"), dict) and isinstance(cfg.get("selection"), dict):
        return Launch("/api/jobs/" + kind + "?" + urlencode(cfg["query"]), cfg["selection"])
    if kind == "recompute-misses" and isinstance(cfg.get("filters"), dict):
        filters = cfg["filters"]
        if filters.keys() <= MISS_FIELDS and not filters.get("save_defaults"):
            return Launch("/api/jobs/recompute-misses", filters)
    if kind == "analyze-subjects" and "photo_ids" in cfg and "subject_overrides" in cfg:
        return Launch("/api/photos/burst-evidence", {
            "photo_ids": cfg["photo_ids"], "requested_species": cfg.get("requested_species"),
            "subject_overrides": cfg["subject_overrides"], "compare_subjects": True, "analyze": True,
        })
    if kind == "scan" and "incremental" in cfg:
        roots = cfg.get("roots", [cfg.get("root")])
        if isinstance(roots, list) and roots and all(isinstance(s, str) and s for s in roots):
            return Launch("/api/jobs/scan", {"roots": roots, "incremental": cfg["incremental"]},
                          cfg["incremental"] is True)
    if kind == "download-model":
        if isinstance(cfg.get("repo_id"), str):
            return Launch("/api/jobs/download-hf-model", {"repo_id": cfg["repo_id"]})
        if isinstance(cfg.get("model_id"), str):
            return Launch("/api/jobs/download-model", {"model_id": cfg["model_id"]})
    if kind.startswith("download-") and kind == f"download-{cfg.get('model_id')}" and cfg.get("model_id"):
        return Launch("/api/models/pipeline/download", {"model_id": cfg["model_id"]})
    if kind in ("video-analysis", "video-proxy") and type(cfg.get("clip_id")) is int and cfg.get("digest"):
        action = "analysis" if kind == "video-analysis" else "proxy"
        return Launch(f"/api/videos/{cfg['clip_id']}/{action}?" + urlencode({"v": cfg["digest"]}), {})
    pid = cfg.get("photo_id")
    if type(pid) is int and pid > 0:
        if kind == "subject-search" and cfg.get("mode") in ("burst", "photo"):
            body = {key: cfg[key] for key in ("mode", "detection_id", "revision") if key in cfg}
            return Launch(f"/api/photos/{pid}/subjects/search", dict(body, workspace_id=workspace))
        if kind == "analyze-subjects" and "detection_id" in cfg:
            return Launch(f"/api/photos/{pid}/subjects/analyze", {"detection_id": cfg["detection_id"]})
    if kind == "visual-index" and cfg.get("model_id") and isinstance(cfg.get("download_mb"), int | float):
        return Launch("/api/jobs/visual-index", {}, True)
    if kind == "archive-analysis" and isinstance(cfg.get("options"), dict):
        return Launch("/api/archive/analyze", cfg["options"])
    if kind == "pipeline" and type(cfg.get("collection_id")) is int and cfg.get("collection_id"):
        from services.pipeline_launch import PROCESS_FIELDS
        if all(key in cfg for key in PROCESS_FIELDS) and cfg.get("recoverable") is True:
            body = {key: cfg[key] for key in PROCESS_FIELDS}
            if cfg.get("expected_run") is not None:
                body["expected_run"] = cfg["expected_run"]
                # Path exclusions narrowed the original folder scope; the saved
                # collection already leaves those photos out, and a described
                # collection run does not take them.
                body["exclude_paths"] = []
            return Launch("/api/jobs/pipeline", body, True)
    return None


def launch_for(row: JsonDict, workspace: int) -> Launch | None:
    if (row.get("status") not in ("failed", "cancelled", "completed")
            or row.get("origin") != "user"):
        return None
    kind, cfg = row["type"], row.get("config")
    if not isinstance(cfg, dict) or not isinstance(kind, str):
        return None
    if cfg.get("review_required"):
        return None
    if kind == "catalog-backup":
        if cfg.get("kind") != "manual" or row.get("workspace_id") is not None:
            return None
    elif kind == "thumb_path_backfill":
        if cfg.get("trigger") != "user" or row.get("workspace_id") is not None:
            return None
    elif row.get("workspace_id") != workspace:
        return None
    if kind in ("classify", "pipeline") and cfg.get("reclassify"):
        # Replacing predictions can discard decisions made since the original run.
        return None
    if kind not in LAUNCHES:
        return _special(kind, cfg, workspace)
    path, fields = LAUNCHES[kind]
    if any(key not in cfg for key in fields.split()):
        return None
    if kind == "representatives" and cfg.get("photos") is not None:
        return None
    if kind == "analysis-retry" and "library_review_id" in cfg:
        return None
    if kind == "cache-export" and "review" not in cfg:
        return None
    body = {key: cfg[key] for key in fields.split()}
    if body.get("preparation_token") is None:
        body.pop("preparation_token", None)
    whole_review = kind == "representatives" and cfg["species"] is None
    return Launch(path, body, kind in INCREMENTAL or whole_review)


def describe(rows: list[JsonDict], db: Database) -> None:
    """Offer only actions the server can reconstruct for this particular run."""
    for row in rows:
        kind = row["type"]
        if kind in IMPORTS or row.get("origin") == "system":
            continue
        launch = launch_for(row, db.catalog_key)
        if launch and row.get("recovery_child"):
            row["recovery"] = {"child": row["recovery_child"]}
        elif launch:
            resume = launch.incremental and row["status"] != "completed" and not (
                isinstance(row.get("result"), dict) and row["result"].get("never_started"))
            row["recovery"] = {"restart": True, "resume": resume}
        elif row["status"] in ("failed", "cancelled"):
            if kind in REVIEW_AGAIN or kind in ("classify", "pipeline", "recompute-misses"):
                reason = "Review the current selection and settings in the original tool before trying again."
            elif kind in MANAGED:
                reason = "This task runs as part of another operation. Start it from the original tool."
            else:
                reason = "The saved settings are incomplete or require a new preview. Start again from the original tool."
            row["recovery"] = {"reason": reason}


def _dispatch(db: Database, row: JsonDict, launch: Launch) -> ResponseReturnValue:
    """Use the authenticated caller's reservation and a fresh request for the launcher."""
    cfg = row["config"]
    if request.headers.get("X-Vireo-Review"):
        return json_error("Open Jobs outside the Library review to restart this job.", 409)
    if row["type"] == "visual-index":
        from services.visual_index import setup_plan
        plan = setup_plan(db)
        if plan["model_id"] != cfg["model_id"] or plan["download_mb"] > cfg["download_mb"]:
            return json_error("The model or download changed. Reopen visual search setup.", 409)
        launch = Launch(launch.path, plan, True)
    collection = launch.body.get("collection_id")
    if collection is not None and (type(collection) is not int or not db.collections.get(collection)):
        return json_error("The original collection is unavailable. Select photos again.", 409)
    headers = {}
    if row["type"] in ("audit", "cache-export", "recompute-misses", "library-discovery", "folder-health") and cfg.get("review"):
        headers["X-Vireo-Review"] = cfg["review"]
    # No outbound request. Isolate g (including review projections and DB
    # teardown) from the outer request, which already holds the mutation guard.
    with current_app.app_context(), current_app.test_request_context(
        launch.path, method="POST", json=launch.body, headers=headers,
    ):
        g.recovery_lineage = JobLineage.following(row["id"])
        try:
            return current_app.make_response(current_app.dispatch_request())
        except (OSError, ValueError) as exc:
            # Keep blueprint-specific validation responses (e.g. a moved clip).
            return current_app.make_response(current_app.handle_user_exception(exc))


def register(blueprint: Blueprint, get_db: GetDb, get_runner: GetRunner) -> None:
    admission = threading.Lock()

    @blueprint.post("/api/jobs/<job_id>/restart")
    def restart(job_id: str) -> ResponseReturnValue:
        db, runner = get_db(), get_runner()
        with admission:
            try:
                rows = runner.get_history(db, limit=1, job_id=job_id)
            except JobHistoryUnavailable as exc:
                return json_error(str(exc), 503)
            if not rows:
                return json_error("No finished job found in this library.", 404)
            row = rows[0]
            launch = launch_for(row, db.catalog_key)
            if not launch:
                return json_error("This job cannot be restarted from history.", 409)
            # A second tab, a lost response, or a child that finished before
            # the first response arrived must all lead to the same run.
            previous = row.get("recovery_child")
            if previous:
                return jsonify(job_id=previous, joined=True)
            for child in runner.list_jobs():
                if (child.get("parent_job_id") == job_id and child["type"] == row["type"]
                        and child.get("workspace_id") == row.get("workspace_id")):
                    return jsonify(job_id=child["id"], joined=True)
            return _dispatch(db, row, launch)
