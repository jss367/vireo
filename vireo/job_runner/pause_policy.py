"""Audited pause policies for every production job type.

Unknown jobs must explicitly supply ``pausable``; adding a launcher without
considering pause is an error, rather than a silently missing control.
"""

PAUSABLE_JOBS = frozenset({
    "representatives", "website-updates",
    "hdr", "focus-stack", "pipeline", "scan", "thumbnails", "duplicate-scan", "verify-hashes", "audit",
    "capture-time", "verify-models", "sharpness", "cull", "regroup",
    "visual-index", "precompute-embeddings", "fetch-labels", "metadata-repair", "previews",
    "archive-analysis", "move-photos", "offline-cache", "release-local-originals",
    "prepare-full-resolution", "classify", "extract-masks",
    "prepare-highlights", "prepare-inat", "prepare-export", "google-photos", "inat-export", "export", "publish-site", "export-site", "import",
    "import-in-place", "staging-verify", "staging-delete",
    "new_images_walk", "missing_originals_scan", "thumb_path_backfill",
    "thumbnail-camera-rendering", "preview-cache-maintenance", "catalog-backups",
    "label-list-species-ids", "exif_search_backfill", "retained-cache-maintenance",
    "retained-cache-cleanup", "video-analysis", "video-scan", "subject-search",
    "browsing-cache-review", "browsing-cache-cleanup",
    "analyze-subjects", "analysis-retry", "edit-suggestions", "video-frame",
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
    "duplicate-cleanup": "Cancel to stop after the current group or file batch.",
    "assign-locations": "Cancel to stop after the current group of photos.",
    "inat-submit": "Cancel to stop after the current observation.",
    "recompute-misses": "The catalog updates the flags in one pass.",
    "cache-cleanup": "Removing confirmed files cannot be paused.",
    "cache-import": "Importing a bundle cannot be paused.",
    "cache-export": "Cancel to discard the unfinished bundle.",
    "folder-health": "Cancel to stop checking folders.",
    "library-discovery": "Cancel to stop checking watched folders.",
    "video-proxy": "Cancel the conversion to stop preparing the playback copy.",
    "download-model": DOWNLOAD_REASON,
    "download-taxonomy": DOWNLOAD_REASON,
    "load-taxonomy": "Pause is unavailable while the taxonomy is loaded into the catalog.",
    "download-megadetector": DOWNLOAD_REASON,
    "import-parts": "Pause the import, Process or move job of the part that is running instead.",
    "sync": "Pause is unavailable while metadata changes are being written to sidecars.",
    "batch-delete": "Pause is unavailable while deleting photos and reconciling the library.",
    "work-locally-stage": LOCAL_TRANSITION_REASON,
    "work-locally-sync": LOCAL_TRANSITION_REASON,
    "work-locally-discard": LOCAL_TRANSITION_REASON,
    "work-locally-folder-stage": LOCAL_TRANSITION_REASON,
    "work-locally-folder-sync": LOCAL_TRANSITION_REASON,
    "work-locally-folder-discard": LOCAL_TRANSITION_REASON,
    "highlight-ranking": "Ranking highlights takes a few seconds and cannot be paused.",
    "working_copy_backfill": INTERNAL_REASON,
    "catalog-backup": "Pause is unavailable while the catalog is copied; cancel it instead.",
    "catalog-restore-prepare": "Pause is unavailable while the backup is copied; cancel it instead.",
    "panorama": "Pause is unavailable while the panorama tool is running.",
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
    if job_type == "retained-cache-cleanup":
        reason = "Grouping history is cleared in one catalog transaction."
    if job_type.startswith("download-"):
        reason = DOWNLOAD_REASON
    return False, reason or "This operation does not support pausing."
