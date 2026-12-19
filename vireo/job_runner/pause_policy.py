"""Audited pause policies for every production job type.

Unknown jobs must explicitly supply ``pausable``; adding a launcher without
considering pause is an error, rather than a silently missing control.
"""

PAUSABLE_JOBS = frozenset({
    "hdr", "focus-stack", "pipeline", "scan", "thumbnails", "duplicate-scan", "verify-hashes",
    "capture-time", "verify-models", "sharpness", "cull", "regroup",
    "precompute-embeddings", "fetch-labels", "metadata-repair", "previews",
    "ingest", "move-photos", "offline-cache", "release-local-originals",
    "prepare-full-resolution", "classify", "develop", "extract-masks",
    "inat-export", "export", "publish-site", "export-site", "import",
    "import-full", "import-in-place", "staging-verify", "staging-delete",
    "card-cleanup-scan",
    "card-cleanup-verify", "card-cleanup-delete", "send-to-nas", "move-folder",
})

DOWNLOAD_REASON = (
    "Pause is unavailable while this downloader or installer is running."
)
LOCAL_TRANSITION_REASON = (
    "Pause is unavailable while switching between local and remote files."
)
INTERNAL_REASON = "This automatic maintenance scan does not support pausing."
SNAPSHOT_REASON = (
    "Pause is unavailable while importing a saved photo list because the list "
    "is reserved until the import finishes."
)

UNPAUSABLE_JOBS = {
    "video-analysis": "Video analysis jobs support cancellation between steps.",
    "video-frame": "Video frame jobs support cancellation between steps.",
    "video-proxy": "Cancel the conversion to stop preparing the playback copy.",
    "video-scan": "Video scan jobs support cancellation between steps.",
    "download-model": DOWNLOAD_REASON,
    "download-taxonomy": DOWNLOAD_REASON,
    "load-taxonomy": "Pause is unavailable while the taxonomy is loaded into the catalog.",
    "download-darktable": DOWNLOAD_REASON,
    "download-megadetector": DOWNLOAD_REASON,
    "sync": "Pause is unavailable while metadata changes are being written to sidecars.",
    "batch-delete": "Pause is unavailable while deleting photos and reconciling the library.",
    "work-locally-stage": LOCAL_TRANSITION_REASON,
    "work-locally-sync": LOCAL_TRANSITION_REASON,
    "work-locally-discard": LOCAL_TRANSITION_REASON,
    "work-locally-folder-stage": LOCAL_TRANSITION_REASON,
    "work-locally-folder-sync": LOCAL_TRANSITION_REASON,
    "work-locally-folder-discard": LOCAL_TRANSITION_REASON,
    "new_images_walk": INTERNAL_REASON,
    "missing_originals_scan": INTERNAL_REASON,
    "thumb_path_backfill": "Thumbnail rechecks support cancellation, but not pausing.",
    "thumbnail-camera-rendering": "Thumbnail re-rendering supports cancellation, but not pausing. A cancelled run continues at the next launch.",
    "preview-cache-maintenance": INTERNAL_REASON,
    "catalog-backups": "Pause is unavailable while a catalog backup is copied. Cancel it instead; it runs again at the next launch.",
    "label-list-species-ids": INTERNAL_REASON,
    "exif_search_backfill": INTERNAL_REASON,
    "highlight-ranking": "Ranking highlights takes a few seconds and cannot be paused.",
    "working_copy_backfill": INTERNAL_REASON,
    "retained-cache-maintenance": "Pause is unavailable while cache files and their records are reconciled.",
    "retained-cache-cleanup": "Pause is unavailable while cache files and their records are reconciled.",
    "catalog-backup": "Pause is unavailable while the catalog is copied; cancel it instead.",
    "catalog-restore-prepare": "Pause is unavailable while the backup is copied; cancel it instead.",
    "panorama": "Pause is unavailable while the panorama tool is running.",
    "subject-search": "Cancel the search to stop looking for animal regions.",
    "analyze-subjects": "Pause is unavailable during this subject analysis request.",
    "analysis-retry": "Pause is unavailable during this analysis retry.",
}


def resolve_pause_policy(job_type, pausable):
    """Return (supports_pause, unavailable_reason), rejecting omissions."""
    reason = UNPAUSABLE_JOBS.get(job_type)
    if pausable is None:
        if job_type in PAUSABLE_JOBS:
            return True, None
        if reason:
            return False, reason
        raise ValueError(f"Job {job_type!r} must declare a pause policy")
    if pausable:
        return True, None
    if job_type == "import-in-place":
        reason = SNAPSHOT_REASON
    if job_type.startswith("download-"):
        reason = DOWNLOAD_REASON
    return False, reason or "This operation does not support pausing."
