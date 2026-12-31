"""The name a user reads for each kind of background job.

A job's ``type`` is an internal identifier (``new_images_walk``,
``duplicate-scan``). ``JOB_TYPE_NAMES`` is the one place that says what each
type is called on screen: the status bar, the bottom panel, the Jobs page and
its type filter, the Library job history, and every server message that names
a job. The browser reads the same table as ``window.VIREO_JOB_TYPE_NAMES``
(``/config-defaults.js``), and ``formatJobType`` in
``static/navbar-shared-helpers.js`` applies the same two fallbacks as
``job_type_name``.

A name says what the job does in sentence case, in a form that stays true
while the job is queued, running and finished ("Check folders for new
photos"), because the same name is shown in all three states and in the type
filter.

``vireo/tests/test_job_type_names.py`` fails when a job type the app can
start has no entry here.
"""

from __future__ import annotations

JOB_TYPE_NAMES: dict[str, str] = {
    "representatives": "Compare species photos",
    "website-updates": "Prepare approved website photos",
    "duplicate-cleanup": "Clean up duplicate photos",
    "assign-locations": "Assign photo locations",
    "google-photos": "Upload to Google Photos",
    "inat-submit": "Submit iNaturalist observations",
    "recompute-misses": "Recompute possible misses",
    "cache-cleanup": "Clear cached files",
    "cache-import": "Import saved analysis results",
    "cache-export": "Export saved analysis results",
    "folder-health": "Check folder availability",
    "library-discovery": "Look for new photos in watched folders",
    # Importing and scanning
    "import": "Import photos",
    "import-in-place": "Import photos in place",
    "import-parts": "Import photos in parts",
    "scan": "Scan folders for photos",
    "new_images_walk": "Check folders for new photos",
    "missing_originals_scan": "Check for missing originals",
    "metadata-repair": "Reread missing photo metadata",
    "exif_search_backfill": "Index camera metadata for search",
    "send-to-nas": "Send photos to the NAS",
    "staging-verify": "Verify leftover import files against the archive",
    "staging-delete": "Delete leftover import files",
    "card-cleanup-scan": "Check card files against the archive",
    "card-cleanup-verify": "Verify archive copies of card files",
    "card-cleanup-delete": "Delete verified files from the card",
    # Processing and analysis
    "pipeline": "Process photos",
    "classify": "Identify species",
    "extract-masks": "Extract subject masks",
    "regroup": "Regroup and rescore photos",
    "cull": "Analyze photos for culling",
    "sharpness": "Score sharpness",
    "analyze-subjects": "Analyze subjects",
    "analysis-retry": "Retry subject analysis",
    "visual-index": "Set up visual search",
    "subject-search": "Search nearby frames for a subject",
    "highlight-ranking": "Rank Highlights",
    "prepare-highlights": "Compare photos for Highlights",
    "edit-suggestions": "Prepare suggested edits",
    "precompute-embeddings": "Prepare a species list for a model",
    "fetch-labels": "Download a species list",
    "label-list-species-ids": "Add iNaturalist species IDs to predictions",
    # Thumbnails, previews and working copies
    "thumbnails": "Make thumbnails",
    "thumb_path_backfill": "Recheck thumbnails",
    "thumbnail-camera-rendering": "Re-render dark thumbnails",
    "previews": "Make previews",
    "preview-cache-maintenance": "Preview cache maintenance",
    "prepare-full-resolution": "Prepare full-resolution photos",
    "working_copy_backfill": "Make working copies",
    "offline-cache": "Copy originals for offline use",
    "release-local-originals": "Remove offline copies of originals",
    # Files and metadata
    "sync": "Write metadata to sidecar files",
    "capture-time": "Adjust capture times",
    "audit": "Audit photos",
    "verify-hashes": "Verify photo file hashes",
    "duplicate-scan": "Find duplicate photos",
    "batch-delete": "Delete photos",
    "move-photos": "Move photos",
    "move-folder": "Move a folder",
    "archive-analysis": "Plan an archive move",
    # Work Locally
    "work-locally-stage": "Copy photos for local work",
    "work-locally-sync": "Sync local changes to source storage",
    "work-locally-discard": "Remove the local copy",
    "work-locally-folder-stage": "Copy a folder for local work",
    "work-locally-folder-sync": "Sync a folder's local changes to source storage",
    "work-locally-folder-discard": "Remove a folder's local copy",
    # Exports and sharing
    "export": "Export photos",
    "prepare-export": "Prepare photos for export",
    "panorama": "Stitch a panorama",
    "hdr": "Merge an HDR photo",
    "focus-stack": "Merge a focus stack",
    "prepare-inat": "Prepare iNaturalist observations",
    "inat-export": "Export photos for iNaturalist",
    "publish-site": "Publish the website",
    "export-site": "Export the website",
    # Video
    "video-scan": "Index video clips",
    "video-proxy": "Prepare a video playback copy",
    "video-analysis": "Look for animals in a video",
    "video-frame": "Save a video frame as a photo",
    # Models and taxonomy
    "download-model": "Download a model",
    "download-megadetector": "Download MegaDetector",
    "verify-models": "Verify installed models",
    "download-taxonomy": "Download the taxonomy",
    "load-taxonomy": "Load the taxonomy into the catalog",
    # Storage and backups
    "catalog-backup": "Catalog backup",
    "catalog-backups": "Move catalog backups",
    "catalog-restore-prepare": "Prepare catalog restore",
    "browsing-cache-review": "Review browsing caches",
    "browsing-cache-cleanup": "Clear reviewed browsing caches",
    "retained-cache-cleanup": "Generated file and history cleanup",
    "retained-cache-maintenance": "Storage retention maintenance",
}

# A pipeline-model download names its model in the type: ``download-<model id>``.
MODEL_DOWNLOAD_PREFIX = "download-"


def job_type_name(job_type: object) -> str:
    """The on-screen name of ``job_type``.

    A type missing from the table is one no code starts any more (a row of
    job history from an older release), so it is spelled out in sentence case
    instead of failing.
    """
    key = str(job_type or "")
    if not key:
        return ""
    name = JOB_TYPE_NAMES.get(key)
    if name is not None:
        return name
    if key.startswith(MODEL_DOWNLOAD_PREFIX) and len(key) > len(MODEL_DOWNLOAD_PREFIX):
        return f"Download a model ({key[len(MODEL_DOWNLOAD_PREFIX):]})"
    words = key.replace("_", " ").replace("-", " ").split()
    if not words:
        return ""
    spelled = " ".join("NAS" if word.lower() == "nas" else word.lower() for word in words)
    return spelled[0].upper() + spelled[1:]
