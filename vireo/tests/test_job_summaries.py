"""Human-readable job result text (job_summaries.describe_result)."""

import json

import pytest
from job_summaries import describe_result


def test_storage_maintenance_describes_unused_results():
    out = describe_result("retained-cache-maintenance", {"orphan_results_removed": 2, "expired_views_removed": 1})
    assert "removed 2 unused result files" in out["summary"]
    assert "permanently removed 1 expired saved view" in out["summary"]
    assert "workspace" not in out["summary"].lower()


def test_batch_delete_trash_mode_reads_as_prose():
    result = {"deleted": 28, "failed_photo_ids": [], "ok": True,
              "trash_failed": [], "trashed": 28}
    out = describe_result("batch-delete", result, {"mode": "disk"})
    assert out["summary"] == "28 photos removed from Vireo, 28 files moved to Trash"
    assert out["details"] == []
    assert out["error"] is None
    assert "{" not in out["summary"]
    assert "ok" not in out["summary"]


def test_batch_delete_vireo_only_mode():
    out = describe_result(
        "batch-delete",
        {"ok": True, "deleted": 1, "trashed": 0, "trash_failed": [], "failed_photo_ids": []},
        {"mode": "vireo"},
    )
    assert out["summary"] == "1 photo removed from Vireo, files kept on disk"


def test_batch_delete_lists_trash_failures_and_permanent_wording():
    result = {
        "ok": True, "deleted": 0, "trashed": 0,
        "trash_failed": [
            {"path": "/Volumes/P/DSC_6827.NEF", "error": "Finder Trash timed out after 30s", "photo_id": 1},
            {"path": "/Volumes/P/DSC_6828.NEF"},
        ],
        "failed_photo_ids": [1, 2],
    }
    out = describe_result("batch-delete", result, {"mode": "disk"})
    assert out["summary"] == "Nothing deleted, 2 photos failed"
    assert out["details"][0] == "2 files could not be moved to Trash:"
    assert out["details"][1] == "/Volumes/P/DSC_6827.NEF: Finder Trash timed out after 30s"
    assert out["details"][2] == "/Volumes/P/DSC_6828.NEF"

    permanent = describe_result(
        "batch-delete", {"ok": True, "deleted": 0, "trashed": 3, "trash_failed": []},
        {"mode": "disk_permanent"},
    )
    assert permanent["summary"] == "3 files deleted permanently"


def test_detail_lists_are_capped():
    errors = [f"file{i}.NEF: source file missing" for i in range(25)]
    out = describe_result("export", {"exported": 5, "errors": errors, "destination": "/out"})
    assert out["summary"] == "5 photos exported to /out, 25 errors"
    assert out["details"][0] == "25 errors:"
    assert len(out["details"]) == 12  # heading + 10 items + "and 15 more"
    assert out["details"][-1] == "and 15 more"


def test_known_shapes_from_history():
    cases = {
        ("thumbnails", '{"generated": 644, "skipped": 930, "failed": 0}'):
            "644 thumbnails generated, 930 already up to date",
        ("previews", '{"generated": 0, "skipped": 1574, "total": 1574}'):
            "0 previews generated, 1,574 already up to date",
        ("classify", '{"classified": 7, "groups": 1, "failed": 0, "total": 7}'):
            "7 of 7 photos classified in 1 group",
        ("cull", '{"total_photos": 1574, "suggested_keepers": 852, "suggested_rejects": 722, "species_count": 151}'):
            "1,574 photos reviewed: 852 suggested keepers, 722 suggested rejects across 151 species",
        ("prepare-full-resolution", '{"ok": true, "ready": 151, "copied": 151, "reused": 0, "failed": 0, "total": 151, "bytes": 2995224419, "errors": []}'):
            "151 of 151 full-resolution files ready (151 copied, 2.8 GB)",
        ("verify-models", '{"verified": 0, "failed": [], "ok": []}'):
            "0 models verified",
        ("verify-models", '{"verified": 5, "failed": ["a", "b"], "ok": ["c", "d", "e"]}'):
            "3 of 5 models verified, 2 failed",
        ("fetch-labels", '{"species_count": 10440, "labels_file": "/tmp/labels.txt"}'):
            "10,440 species labels fetched",
        ("regroup", '{"total_photos": 930, "encounter_count": 29, "burst_count": 368, "keep_count": 108, "review_count": 518, "reject_count": 304, "rarity_protected": 31}'):
            "930 photos grouped into 29 encounters and 368 bursts",
        ("sharpness", '{"scored_count": 537, "group_count": 48, "auto_flagged": 48}'):
            "537 photos scored for sharpness in 48 groups, 48 auto-flagged",
        ("download-vit-s14", '{"status": "downloaded", "model_id": "vit-s14"}'):
            "Model vit-s14 downloaded",
        ("ingest", '{"copied": 1406, "skipped_duplicate": 0, "failed": 0, "total": 1406}'):
            "1,406 photos imported",
        ("capture-time", '{"updated": 1, "failed": 0, "failures": [], "shift_minutes": -180, "shifts_vary": false}'):
            "1 photo updated, capture time shifted -3 hours",
        ("duplicate-scan", '{"proposals": [{"status": "resolved"}, {"status": "pending"}]}'):
            "2 duplicate groups found, 1 resolved",
        ("duplicate-scan", '{"proposals": [{"status": "resolved"}], "same_shot_groups": [{}, {}, {"images_and_times_differ": true}]}'):
            "1 duplicate group found, 1 resolved; 2 possible same-shot groups",
        ("duplicate-scan", '{"proposals": [], "same_shot_groups": [{}]}'):
            "No exact duplicates found; 1 possible same-shot group",
        ("publish-site", '{"data_files": ["site.json"], "exported_images": 328, "photo_count": 329, "errors": ["x: missing"]}'):
            "328 of 329 photos published, 1 error",
        ("publish-site", '{"data_files": [], "exported_images": 0, "photo_count": 1, "errors": ["x: missing"]}'):
            "0 of 1 photo published, 1 error",
        ("publish-site", '{"destination": "/Volumes/Lexar/Pictures", "data_files": ["a"], "exported_images": 5656, "errors": ["x: missing"]}'):
            "5,656 images published to /Volumes/Lexar/Pictures, 1 error",
        ("publish-site", '{"destination": "/sites/birds", "index_file": "/sites/birds/index.html", "data_files": ["a"], "pages": ["index.html", "life-list.html", "assets/site.css"], "exported_images": 12, "errors": []}'):
            "12 images and 2 pages published to /sites/birds/index.html",
        ("publish-site", '{"destination": "/sites/birds", "data_files": [], "pages": [], "exported_images": 0, "errors": ["index.html was not made by Vireo"]}'):
            "Nothing published, 1 error",
    }
    for (job_type, raw), expected in cases.items():
        out = describe_result(job_type, json.loads(raw))
        assert out["summary"] == expected, (job_type, out["summary"])


def test_a_website_publish_reports_what_it_reused_and_updated():
    result = {"data_files": ["a"], "exported_images": 490, "reused_images": 487, "unsaved_images": 2,
              "updated_photos": ["DSC_0001.NEF"]}
    out = describe_result("publish-site", result)
    assert out["summary"] == "490 images published, 3 newly rendered and 487 unchanged"
    assert out["details"][:2] == ["Changed while publishing, so prepared again:", "DSC_0001.NEF"]
    assert out["details"][2].startswith("Vireo could not keep 2 finished JPEGs")


@pytest.mark.parametrize("job_type, result, summary", [
    ("publish-site", {"data_files": ["a"], "exported_images": 380},
     "380 images published, 308 edited from the camera's JPEG"),
    ("export", {"exported": 380}, "380 photos exported, 308 edited from the camera's JPEG"),
    ("export-site", {"exported_images": 380, "photo_count": 380},
     "380 of 380 photos exported with 0 albums and life list, 308 edited from the camera's JPEG"),
])
def test_edits_applied_to_the_camera_jpeg_are_named(job_type, result, summary):
    files = [f"DSC_{n:04}.NEF" for n in range(20)]
    out = describe_result(job_type, {**result, "camera_jpeg_count": 308, "camera_jpeg_files": files})
    assert out["summary"] == summary
    assert "could not decode the RAW data" in out["details"][0]
    assert out["details"][1:] == [*files[:10], "and 298 more"]


def test_duplicate_scan_reports_same_shot_groups_whose_images_and_times_differ():
    out = describe_result("duplicate-scan", {"proposals": [], "same_shot_groups": [
        {}, {"images_and_times_differ": True}, {"images_and_times_differ": True}]})
    assert out["summary"] == "No exact duplicates found; 1 possible same-shot group"
    assert out["details"] == ["2 more same-shot groups share a shutter count but differ in image and capture time"]
    alone = describe_result("duplicate-scan", {"proposals": [], "same_shot_groups": [{"images_and_times_differ": True}]})
    assert alone["details"] == ["1 same-shot group shares a shutter count but differs in image and capture time"]


def test_regroup_and_fetch_labels_details():
    out = describe_result("regroup", {"total_photos": 10, "encounter_count": 2, "burst_count": 3,
                                      "keep_count": 4, "review_count": 5, "reject_count": 1,
                                      "rarity_protected": 2})
    assert out["details"] == ["4 keep, 5 review, 1 reject", "2 photos protected as rare species"]
    out = describe_result("fetch-labels", {"species_count": 3, "labels_file": "/x/y.txt"})
    assert out["details"] == ["Saved to /x/y.txt"]
    out = describe_result("fetch-labels", {"species_count": 3, "labels_file": "/x/y.txt",
                                           "disambiguated": 2})
    assert out["details"][0] == (
        "2 labels whose common name is used by more than one species — "
        "saved as “Common Name (Scientific name)”"
    )
    out = describe_result("fetch-labels", {"species_count": 3, "labels_file": "/x/y.txt",
                                           "hybrid_crosses": 88})
    assert out["details"] == [
        "88 hybrid crosses between two species left out — the classifier "
        "cannot tell a cross from its parents",
        "Saved to /x/y.txt",
    ]


def test_explicit_summary_wins():
    out = describe_result("work-locally-folder-sync",
                          {"summary": "10 published, 0 deleted", "folders": [{"ok": True}]})
    assert out["summary"] == "10 published, 0 deleted"
    assert out["details"] == []

    # The authored sentence stays, but details still come from the payload.
    out = describe_result("move-folder", {
        "ok": True, "moved": 8, "errors": ["DSC_1.NEF: stem exists", "DSC_2.NEF: stem exists"],
        "summary": "Moved 8 photos, 2 error(s)",
    })
    assert out["summary"] == "Moved 8 photos, 2 error(s)"
    assert out["details"] == ["2 errors:", "DSC_1.NEF: stem exists", "DSC_2.NEF: stem exists"]


def test_work_locally_sync_says_where_deleted_source_files_went():
    synced = {
        "ok": True, "created_or_modified": 3, "deleted": 2, "trashed": 2,
        "deleted_permanently": 0, "links_removed": 0, "root_folder_id": 8, "files_examined": 9,
    }
    out = describe_result("work-locally-folder-sync", {"folders": [synced]})
    assert out["summary"] == "3 files published, 2 moved to Trash"
    assert out["details"] == []

    out = describe_result("work-locally-sync", {**synced, "trashed": 0, "deleted_permanently": 2})
    assert out["summary"] == "3 files published, 2 deleted permanently"


def test_work_locally_sync_lists_the_files_the_trash_refused():
    kept = [
        {"path": f"/Volumes/NAS/09/culled-{n}.jpg", "error": "Network volume Trash operation failed"}
        for n in range(12)
    ]
    refused = {
        "ok": False, "root_folder_id": 7, "trash_failed": kept, "trash_failed_total": 12,
        "errors": [f"{item['path']}: {item['error']}" for item in kept], "errors_total": 12,
    }
    synced = {
        "ok": True, "created_or_modified": 3, "deleted": 2, "trashed": 2,
        "deleted_permanently": 0, "links_removed": 0, "root_folder_id": 8,
    }
    out = describe_result("work-locally-folder-sync", {
        "ok": False, "folders": [refused, synced], "trash_failed": kept,
        "trash_failed_total": 12, "errors": refused["errors"], "errors_total": 12,
    })
    # The refused folder published nothing; only the finished one is counted.
    assert out["summary"] == (
        "3 files published, 2 moved to Trash, 12 source files kept because the Trash refused them"
    )
    assert out["details"][0] == "12 source files could not be moved to Trash:"
    assert out["details"][1] == "/Volumes/NAS/09/culled-0.jpg: Network volume Trash operation failed"
    assert out["details"][-1] == "and 2 more"
    assert len(out["details"]) == 12

    out = describe_result("work-locally-sync", {**refused, "trash_failed": kept[:1], "trash_failed_total": 1})
    assert out["summary"] == "0 files published, 1 source file kept because the Trash refused it"


def test_move_summary_counts_photos_already_in_the_destination():
    out = describe_result("move-photos", {"moved": 0, "already_in_place": 3, "errors": []})
    assert out["summary"] == "3 photos already in the destination"

    out = describe_result("move-photos", {
        "moved": 2, "already_in_place": 1, "errors": ["c.jpg: copy failed"],
    })
    assert out["summary"] == "2 photos moved, 1 already in the destination, 1 error"


def test_pipeline_notes_are_listed_as_notes_not_errors():
    """A Process run's benign-skip notes ride in its errors list; the
    details call them notes so a green run doesn't claim it erred."""
    note = "[eye_keypoints] Failed to download superanimal-bird weights"
    out = describe_result("pipeline", {
        "stages": {}, "duration": 4.0, "ok": True,
        "errors": [note], "notes": [note],
    })
    assert out["summary"] == "1 note"
    assert out["details"] == ["1 note:", note]

    denied = "[scan] PERMISSION_DENIED: /Volumes/Card"
    out = describe_result("pipeline", {
        "stages": {}, "duration": 4.0, "ok": False,
        "errors": [denied, note], "notes": [note],
    })
    assert out["details"] == ["1 error:", denied, "1 note:", note]


def test_error_only_result_surfaces_error():
    out = describe_result("sync", {"error": "No module named 'xmp_writer'"})
    assert out["error"] == "No module named 'xmp_writer'"
    assert out["summary"] == "No module named 'xmp_writer'"
    assert out["details"] == []

    # A failed download must not invent "Download complete" next to the error.
    out = describe_result("download-vit-b14", {"error": "Connection reset by peer"})
    assert out["summary"] == "Connection reset by peer"
    assert out["details"] == []

    # Job-authored summaries survive alongside the error.
    out = describe_result("move-folder", {"moved": 0, "errors": ["rsync stalled"],
                                          "summary": "Move failed — rsync stalled",
                                          "error": "rsync stalled"})
    assert out["summary"] == "Move failed — rsync stalled"
    assert out["error"] == "rsync stalled"


def test_non_model_downloads_keep_their_details():
    out = describe_result("download-megadetector",
                          {"status": "downloaded", "size": "233.4 MB", "path": "/m/md_v6.onnx"})
    assert out["summary"] == "MegaDetector downloaded (233.4 MB)"
    assert out["details"] == ["Saved to /m/md_v6.onnx"]

    # Unknown downloads may describe their size and location.
    out = describe_result("download-something",
                          {"status": "downloaded", "size": "12 MB", "path": "/x/y"})
    assert out["summary"] == "Download complete"
    assert out["details"] == ["Size: 12 MB", "Path: /x/y"]

    # Model downloads still read as before, including via config.model_id.
    assert describe_result("download-vit-s14", {"status": "downloaded"},
                           {"model_id": "vit-s14"})["summary"] == "Model vit-s14 downloaded"


def test_capture_time_reports_skipped():
    out = describe_result("capture-time", {"updated": 0, "skipped": 12, "failed": 0,
                                           "failures": [], "shift_minutes": 0})
    assert out["summary"] == "0 photos updated, 12 already correct"
    out = describe_result("capture-time", {"updated": 3, "skipped": 2, "failed": 1,
                                           "failures": ["a.NEF: locked"], "shift_minutes": 60})
    assert out["summary"] == "3 photos updated, 2 already correct, capture time shifted +1 hour, 1 failed"
    assert out["details"] == ["Failed:", "a.NEF: locked"]


def test_site_export_summary_reports_partial_results_and_destination():
    out = describe_result('export-site', {
        'exported_images': 8, 'photo_count': 10, 'album_count': 2,
        'destination': '/exports/site-export-example',
        'errors': ['Photo 1: missing', 'Photo 2: unreadable'],
    })
    assert '8 of 10 photos exported' in out['summary']
    assert 'incomplete: 2 errors' in out['summary']
    assert 'Export folder: /exports/site-export-example' in out['details']
    assert 'Photo 1: missing' in out['details']


def test_verify_hashes_reports_every_problem_count():
    out = describe_result("verify-hashes", {
        "checked": 100, "ok": 95, "baselined": 3, "modified": 0, "corrupt": 0,
        "unreadable": 1, "missing": 1, "cancelled": False,
    })
    assert out["summary"] == "100 files checked: 95 unchanged, 3 newly baselined, 1 unreadable, 1 missing"
    out = describe_result("verify-hashes", {
        "checked": 10, "ok": 10, "baselined": 0, "modified": 0, "corrupt": 0,
        "unreadable": 0, "missing": 0, "cancelled": True,
    })
    assert out["summary"] == "10 files checked before cancel: 10 unchanged"
    out = describe_result("verify-hashes", {"checked": 0, "ok": 0, "cancelled": False})
    assert out["summary"] == "0 files checked"


def test_import_without_its_collection_says_processing_did_not_start():
    result = {"ok": True, "indexed": 12, "collection_error": "database is locked"}
    out = describe_result("import-in-place", {**result, "after_import_skipped": "failed to create import collection"})
    assert out["summary"] == "12 photos indexed in place, import collection not created"
    assert out["details"][0] == (
        "Could not create the import collection: database is locked. Processing did not start. "
        "The photos are in the library."
    )
    out = describe_result("import-in-place", {**result, "after_import_skipped": "import-only"})
    assert "Processing" not in out["details"][0]


def test_folder_preparation_counts_photos_without_disclosing_preview_tokens():
    result = {"selected": {"10": "private-token", "11": None}, "automatic": 1, "skipped": 2}
    out = describe_result("prepare-export", result)
    assert out["summary"] == "2 photos prepared for export"
    assert out["details"] == ["1 automatic edit", "2 photos left out of this selection"]
    assert "private-token" not in str(out)


def test_species_photo_review_and_website_staging_read_as_prose():
    out = describe_result("representatives", {"species": 12, "suggested": 2, "compared": 40, "unavailable": 3})
    assert out["summary"] == "12 species checked, 2 better photos to review"
    assert out["details"] == ["40 finalists compared", "3 photos unavailable or inconclusive"]
    out = describe_result("representatives", {"species": 1, "suggested": 0, "compared": 4, "unavailable": 0})
    assert out["summary"] == "1 species checked, no changes suggested"
    out = describe_result("representatives", {"species": 12, "reused": 5, "compared": 9})
    assert out["details"] == ["9 finalists compared", "Reused earlier results for 5 unchanged species"]
    assert describe_result("representatives", {"species": 0})["summary"] == "No confirmed species to compare"
    out = describe_result("website-updates", {"path": "/media/website-updates/abc.json", "count": 3})
    assert out["summary"] == "3 replacements staged for the website"
    assert out["details"] == ["Saved to /media/website-updates/abc.json"]


def test_every_job_has_a_result_describer_or_writes_its_own_summary():
    from job_summaries import _COVERAGE_DESCRIBERS, _DESCRIBERS
    from job_type_names import JOB_TYPE_NAMES

    authored = {
        "audit", "assign-locations", "cache-cleanup", "cache-export", "cache-import",
        "duplicate-cleanup", "folder-health", "inat-submit", "library-discovery", "recompute-misses",
        "browsing-cache-cleanup", "browsing-cache-review", "catalog-backup",
        "catalog-backups", "catalog-restore-prepare", "highlight-ranking",
        "preview-cache-maintenance", "send-to-nas", "thumb_path_backfill",
        "thumbnail-camera-rendering", "google-photos",
    }
    assert JOB_TYPE_NAMES.keys() - _DESCRIBERS.keys() - _COVERAGE_DESCRIBERS.keys() == authored


def test_worker_fields_are_private_by_default_across_all_job_types():
    from job_type_names import JOB_TYPE_NAMES

    private = {
        "publication_token": "internal-example", "unexpected": "internal-example",
        "another_notice": "internal-example", "trace": ["internal-example"],
        "raw": {"secret": "internal-example"}, "internal_counter": 912345,
    }
    for kind in [*JOB_TYPE_NAMES, "download-something", "some-new-job"]:
        result = describe_result(kind, private)
        assert "internal" not in str(result).lower(), kind
        assert "912" not in str(result), kind
    assert not describe_result("some-new-job", private)["summary"]
    assert not describe_result("some-new-job", private)["details"]


def test_unrecognized_result_preserves_only_intentional_messages_and_exact_totals():
    out = describe_result("some-bulk-job", {
        "summary": "3 photos processed", "errors_total": 900,
        "errors": ["Drive missing", {"filename": "x.jpg", "message": "Locked", "token": "private"}],
        "notes": ["Try again after reconnecting."], "unfamiliar": ["private"],
    })
    assert out["summary"] == "3 photos processed"
    assert out["details"] == ["900 errors (showing 2):", "Drive missing", "x.jpg: Locked",
                              "1 note:", "Try again after reconnecting."]
    out = describe_result("unknown", {"error": {"token": "private"}, "errors": [{"debug": "private"}]})
    assert "private" not in str(out)
    assert out["error"]


def test_describer_exception_does_not_expose_worker_fields(monkeypatch):
    from job_summaries import _DESCRIBERS

    def broken(result, config):
        raise ValueError("unsupported result")

    monkeypatch.setitem(_DESCRIBERS, "scan", broken)
    out = describe_result("scan", {"errors": ["Card offline"], "internal": "private"})
    assert out["summary"] == "1 error"
    assert out["details"] == ["1 error:", "Card offline"]


def test_comparison_selects_destination_photo_and_distinguishes_choice_and_review():
    result = {"ok": True, "photo_id": 2, "species": "Northern Cardinal", "publication_token": "private",
              "preparation": {"compared": 12, "measurements_reused": 4},
              "recommendation": {"state": "ready", "primary": 1, "inat": 2, "photos": [
                  {"id": 1, "filename": "cover.jpg", "token": "private"},
                  {"id": 2, "filename": "detail.jpg", "token": "private"}]}}
    out = describe_result("prepare-inat", result)
    assert out["summary"] == "Choose a photo for the observation · Northern Cardinal"
    assert "12 candidate photos checked · Reused measurements for 4 photos" in out["details"]
    assert "detail.jpg" in str(out) and "cover.jpg" not in str(out)
    assert "didn’t post" in str(out) and "private" not in str(out)
    out = describe_result("prepare-highlights", result)
    assert "Highlight ready for review" in out["summary"]
    assert "cover.jpg" in str(out) and "detail.jpg" not in str(out) and "private" not in str(out)
    result["recommendation"]["primary"] = 2
    assert describe_result("prepare-inat", result)["summary"] == "Observation ready for review · Northern Cardinal"
    result["recommendation"]["state"] = "review"
    assert "needs review" in describe_result("prepare-inat", result)["summary"]
    out = describe_result("prepare-inat", {"ok": False, "errors": ["Choose a photo manually"]})
    assert out["summary"] == "No photo prepared"
    assert "Choose a photo manually" in out["details"]
    batch = describe_result("prepare-inat", {"ready": 2, "needs_review": 1, "summary": "2 ready, 1 needs review"})
    assert batch["summary"] == "2 ready, 1 needs review"
    assert "didn’t post" in str(batch)


def test_finished_jobs_describe_counts_and_actions_without_internal_fields():
    cases = [
        ("video-scan", {"indexed": 3, "warnings": ["Unreadable date"]}, "3 videos indexed · 1 warning"),
        ("video-analysis", {"moments": 1, "samples": 11}, "1 possible sighting in 11 frames checked"),
        ("video-proxy", {"ready": True}, "Playback copy ready"),
        ("video-frame", {"photo_id": 8, "path": "/clip.jpg"}, "Video frame saved as a photo"),
        ("edit-suggestions", {"ready": 4, "skipped": 2}, "4 suggested edits ready to review, 2 skipped"),
        ("archive-analysis", {"plan_id": "private"}, "Move plan ready for review. No files moved."),
        ("work-locally-folder-discard", {"folders": [{"discarded": True}]}, "1 local folder copy removed"),
        ("import", {"imported": 5, "skipped": 4}, "5 photos imported from Lightroom, 4 skipped"),
    ]
    for kind, result, expected in cases:
        assert describe_result(kind, result)["summary"] == expected


def test_failure_records_keep_photo_ids_and_prefer_reasons():
    out = describe_result("sync", {"synced": 1, "failed": 2, "failures": [
        {"photo_id": 41, "error": "PermissionError: [Errno 13]", "reason": "File is read-only"},
        {"photo_id": 42, "change_id": 7, "error": "unsupported change type: rating"},
    ]})
    assert out["summary"] == "1 photo synced, 2 failed"
    assert out["details"] == ["Failed:", "Photo 41: File is read-only",
                              "Photo 42: unsupported change type: rating"]


def test_previews_report_failures_and_cull_reports_missing_phash():
    out = describe_result("previews", {"generated": 0, "skipped": 0, "failed": 7, "total": 7})
    assert out["summary"] == "0 previews generated, 7 failed"
    out = describe_result("cull", {"total_photos": 10, "suggested_keepers": 6,
                                   "suggested_rejects": 4, "species_count": 2,
                                   "photos_missing_phash": 3})
    assert out["details"] == [
        "3 photos could not be fingerprinted for scene grouping and were grouped on their own"
    ]
    assert describe_result("cull", {"total_photos": 1, "photos_missing_phash": 0})["details"] == []


def test_culling_summary_explains_provisional_ranking_and_photographer_decisions():
    from keep_safety import KEEP_REVIEW_MESSAGE

    result = {"total_photos": 10, "suggested_keepers": 1, "suggested_rejects": 2,
              "suggested_reviews": 7, "species_count": 2, "keep_review_message": KEEP_REVIEW_MESSAGE}
    out = describe_result("cull", result)
    assert out["summary"] == "10 photos analyzed: 1 kept by you, 7 need review, 2 rejected by you across 2 species"
    assert out["details"] == [KEEP_REVIEW_MESSAGE]


def test_card_cleanup_scan_surfaces_nested_totals():
    out = describe_result("card-cleanup-scan", {
        "cancelled": False,
        "totals": {"deletable": {"count": 120, "bytes": 3_000_000_000},
                   "kept": {"count": 4, "bytes": 90_000_000},
                   "ignored": {"count": 2, "bytes": 0}},
        "source_root": "/Volumes/SD_CARD/DCIM", "manifest_path": "/x/manifest.json",
        "walk_errors": 1,
    })
    assert out["summary"] == "120 card files safe to delete (2.8 GB), 4 to keep (85.8 MB), 2 ignored"
    assert out["details"] == ["Card: /Volumes/SD_CARD/DCIM",
                              "1 folder could not be read during the walk"]
    assert describe_result("card-cleanup-scan", {"cancelled": True})["summary"] == "Scan cancelled"


def test_staging_verify_leads_with_the_verdict():
    base = {"path": "/v/staging/abc", "source_root": "/v/staging/abc/files", "name": "abc",
            "file_count": 40, "bytes": 2_000_000_000, "verified": 40, "unaccounted": 0,
            "unreachable": 0, "details": [], "can_delete": True, "status": "safe_to_delete",
            "inferred_destination": "/Volumes/Photography/2026-08-01"}
    out = describe_result("staging-verify", base)
    assert out["summary"] == "abc: all 40 files identical to the archive copy, safe to delete"
    assert out["details"] == ["Staging folder: /v/staging/abc/files",
                              "Archive destination: /Volumes/Photography/2026-08-01",
                              "Size: 1.9 GB"]

    needs = dict(base, verified=38, unaccounted=2, can_delete=False, status="needs_import",
                 details_total=2,
                 details=[{"path": "/v/staging/abc/files/a.NEF", "rel_path": "a.NEF",
                           "status": "unaccounted", "reason": "different contents"},
                          {"path": "/v/staging/abc/files/b.NEF", "rel_path": "b.NEF",
                           "status": "unaccounted", "reason": None}])
    out = describe_result("staging-verify", needs)
    assert out["summary"] == (
        "abc: 2 files without an identical archive copy, still needs importing "
        "(38 of 40 files identical to the archive copy)"
    )
    assert out["details"][-3:] == ["Not verified:", "a.NEF: different contents", "b.NEF: unaccounted"]

    capped = dict(needs, unaccounted=300, details_total=300)
    assert "Not verified (300 in all):" in describe_result("staging-verify", capped)["details"]

    unreachable = dict(base, verified=0, unreachable=40, can_delete=False, status="unreachable")
    out = describe_result("staging-verify", unreachable)
    assert out["summary"].startswith("abc: 40 files could not be compared because the archive is offline")

    unchecked = dict(base, verified=39, unchecked=1, can_delete=False, status="unchecked")
    out = describe_result("staging-verify", unchecked)
    assert out["summary"] == "abc: 1 entry could not be checked (39 of 40 files identical to the archive copy)"

    empty = dict(base, file_count=0, verified=0, bytes=0)
    assert describe_result("staging-verify", empty)["summary"] == "abc: no files, safe to remove"


def test_staging_delete_says_what_was_deleted_and_what_was_kept():
    base = {"path": "/v/staging/abc", "source_root": "/v/staging/abc/files", "name": "abc",
            "file_count": 40, "bytes": 2_000_000_000, "verified": 40, "details": [],
            "details_total": 0, "deleted": 40, "deleted_bytes": 2_000_000_000,
            "delete_failed": 0, "kept": 0, "folder_removed": True, "ok": True,
            "status": "deleted", "inferred_destination": None}
    out = describe_result("staging-delete", base)
    assert out["summary"] == (
        "abc: 40 files deleted after matching the archive copy (1.9 GB freed), folder removed"
    )

    partial = dict(base, deleted=37, kept=3, delete_failed=1, folder_removed=False, ok=False,
                   details_total=3, status="delete_failed",
                   details=[{"rel_path": "a.NEF", "status": "delete_failed", "reason": "busy"},
                            {"rel_path": "notes.txt", "status": "unaccounted", "reason": "no match"},
                            {"rel_path": "link", "status": "unchecked", "reason": "is a link"}])
    out = describe_result("staging-delete", partial)
    assert out["summary"] == (
        "abc: 37 files deleted after matching the archive copy (1.9 GB freed), "
        "1 could not be deleted, 2 entries kept, folder kept"
    )
    assert out["details"][-4:] == ["Kept:", "a.NEF: busy", "notes.txt: no match", "link: is a link"]


def test_card_cleanup_verify_names_every_problem():
    out = describe_result("card-cleanup-verify", {
        "hashes_total": 120, "hashes_processed": 120, "archive_files_read": 118,
        "verified": 115, "modified": 2, "corrupt": 3, "unreadable": 0,
        "cancelled": False, "remaining": 0, "unblocked_files": 400, "unblocked_bytes": 5_000_000_000,
    })
    assert out["summary"] == "115 of 120 archive copies verified, 2 modified, 3 corrupt"
    assert out["details"] == ["400 card files now cleared for deletion (4.7 GB)"]
    out = describe_result("card-cleanup-verify", {
        "hashes_total": 120, "hashes_processed": 40, "verified": 40, "modified": 0,
        "corrupt": 0, "unreadable": 0, "cancelled": True, "remaining": 80,
    })
    assert out["summary"] == "Cancelled after 40 of 120 archive copies checked"
    assert out["details"] == ["80 archive copies not yet checked"]


def test_card_cleanup_delete_uses_exact_totals_for_sampled_lists():
    skipped = [{"path": f"/card/{i}.NEF", "reason": "changed since scan"} for i in range(500)]
    out = describe_result("card-cleanup-delete", {
        "deleted": 1200, "deleted_bytes": 30_000_000_000,
        "skipped": skipped, "failed": [{"path": "/card/x.NEF", "error": "EACCES"}],
        "skipped_total": 990, "failed_total": 1,
    })
    assert out["summary"] == "1,200 card files deleted (27.9 GB freed), 990 skipped, 1 failed"
    assert out["details"][0] == "Failed:"
    assert out["details"][1] == "/card/x.NEF: EACCES"
    assert out["details"][2] == "Skipped (showing 500 of 990):"
    assert out["details"][-1] == "and 490 more"



def test_import_and_local_copy_describe_their_work():
    out = describe_result("import-in-place", {"discovered": 3, "indexed": 3, "process_job_id": "pipeline-1"})
    assert out["summary"] == "3 photos indexed in place"
    out = describe_result("work-locally-folder-stage",
                          {"folders": [{"ok": True, "root_folder_id": 144, "files": 3275}]})
    assert out["summary"] == "3,275 files copied for local work"
    assert out["details"] == []


def test_known_single_step_results():
    assert describe_result("download-taxonomy", {"ok": True})["summary"] == "Taxonomy downloaded"
    assert describe_result("download-model", {"model_id": "bioclip-2", "weights_path": "hf-hub:x"})["summary"] == "Model bioclip-2 downloaded"
    assert describe_result("scan", {"photos_indexed": 1639})["summary"] == "1,639 photos indexed"
    assert describe_result("sync", {"synced": 101, "failed": 0, "failures": []})["summary"] == "101 photos synced"
    assert describe_result("precompute-embeddings", {"labels": 532, "model": "BioCLIP-2.5"})["summary"] == "532 label embeddings precomputed with BioCLIP-2.5"


def test_failed_job_leads_with_error_and_keeps_partial_progress():
    out = describe_result("classify", {"classified": 344, "total": 548, "failed": 0,
                                       "error": "name 'Image' is not defined"})
    assert out["summary"] == "name 'Image' is not defined"
    assert out["error"] == "name 'Image' is not defined"
    assert out["details"][0] == "344 of 548 photos classified"

    out = describe_result("pipeline", {"stages": {}, "duration": 89.2, "collection_id": 31,
                                       "errors": ["[model_loader] Fatal: incomplete"],
                                       "error": "[model_loader] Fatal: incomplete"})
    assert out["summary"] == "[model_loader] Fatal: incomplete"
    assert "Duration" not in " ".join(out["details"])
    assert out["details"] == []


def test_failed_pipeline_history_leads_with_failure_even_for_existing_rows():
    from job_runner.outcome import attach_result_text, build_summary

    reason = "[extract_masks] 64 of 2355 photos failed mask extraction"
    expected = "Could not create subject masks for 64 of 2,355 photos"
    steps = [
        {"status": "completed", "summary": "Skipped (using collection), 2447 already cached"},
        {"status": "failed", "label": "Extract features", "error": reason},
    ]
    job = {"type": "pipeline", "status": "failed", "steps": steps}
    for result in ({"error": reason}, {}):
        assert build_summary(job, result) == expected
        row = {"type": "pipeline", "status": "failed", "result": result,
               "summary": steps[0]["summary"], "tree": steps}
        assert attach_result_text(row)["summary"] == expected


def test_completed_pipeline_history_summarizes_work_after_skipped_scan():
    from job_runner.outcome import attach_result_text, build_summary

    steps = [{"summary": "Skipped (using collection)"}]
    job = {"type": "pipeline", "status": "completed"}
    assert build_summary({**job, "steps": steps}) == "Processing complete"
    steps.extend([
        {"id": "thumbnails", "summary": "0 thumbnails generated, 16 already up to date"},
        {"id": "previews", "summary": "16 previews cached"},
        {"id": "classify:bird-model", "summary": "16 photos classified"},
        {"id": "regroup", "summary": "3 encounters grouped"},
    ])
    expected = "Processing complete · 16 photos classified"
    assert build_summary({**job, "steps": steps}) == expected
    stored = {"summary": "Skipped (using collection), 16 photos classified", "tree": steps}
    assert attach_result_text({**job, **stored})["summary"] == expected
    without_classification = [step for step in steps if step.get("id") != "classify:bird-model"]
    assert build_summary({**job, "steps": without_classification}) == "Processing complete · 3 encounters grouped"


def test_non_dict_results():
    assert describe_result("x", None) == {"summary": "", "details": [], "error": None}
    assert describe_result("x", "opaque worker value")["summary"] == ""
    assert describe_result("x", 5)["summary"] == ""


def test_legacy_history_summaries_are_recomputed(tmp_path):
    """Rows written before the prose describer carry ``ok: True, deleted:
    28`` summaries; reading them back must yield prose. Step-derived and
    job-authored summaries are left alone."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    runner = JobRunner(db=db)

    rows = [
        ("token", "prepare-inat", '{"ok":true,"photo_id":12,"publication_token":"private"}',
         '[]', "Publication token: private", "{}"),
        ("unknown", "retired-job", '{"signature":"private"}', '[]', "Signature: private", "{}"),
        ("legacy", "batch-delete", '{"ok": true, "deleted": 28, "trashed": 28, "trash_failed": [], "failed_photo_ids": []}',
         '[]', "ok: True, deleted: 28, trashed: 28", '{"mode": "disk"}'),
        ("steps", "scan", '{"photos_indexed": 5}',
         '[{"id": "scan", "label": "Scan", "status": "completed", "summary": "142 folders"}]',
         "142 folders", "{}"),
        ("authored", "move-folder", '{"moved": 0, "summary": "Move failed — rsync timed out"}',
         '[]', "Move failed — rsync timed out", "{}"),
        ("interrupted", "scan", '{"error": "Interrupted by Vireo restart", "interrupted": true, "last_progress_at": "2026-01-01T00:03:00"}',
         '[]', "Interrupted by Vireo restart at 1,234 of 5,000", "{}"),
    ]
    for i, (jid, jtype, result, tree, summary, config) in enumerate(rows):
        db.conn.execute(
            """INSERT INTO job_history
               (id, type, status, started_at, finished_at, duration,
                result, error_count, config, workspace_id, tree, summary)
               VALUES (?, ?, 'completed', ?, ?, 1.0, ?, 0, ?, ?, ?, ?)""",
            (jid, jtype, f"2026-01-01T00:0{i}:00", f"2026-01-01T00:0{i}:01",
             result, config, ws_id, tree, summary),
        )
    db.conn.commit()

    by_id = {r["id"]: r for r in runner.get_history(db, limit=10)}
    assert by_id["token"]["summary"] == "Observation ready for review"
    assert "private" not in str(by_id["token"]["result_details"])
    assert "private" not in by_id["unknown"]["summary"]
    assert by_id["token"]["result"]["publication_token"] == "private"
    assert by_id["legacy"]["summary"] == "28 photos removed from Vireo, 28 files moved to Trash"
    assert by_id["steps"]["summary"] == "142 folders"
    assert by_id["authored"]["summary"] == "Move failed — rsync timed out"
    assert by_id["interrupted"]["summary"] == "Interrupted by Vireo restart at 1,234 of 5,000"
    assert by_id["interrupted"]["result_details"] == []


def test_failed_snapshot_with_partial_result_carries_fatal_error(tmp_path):
    """A worker that stores a partial result and then raises (offline-cache
    does this) must describe the failure in the live snapshot, not only in
    the persisted history row."""
    from db import Database
    from jobs import JobRunner
    from tests.test_jobs import wait_for_job_via_runner

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    runner = JobRunner(db=db)

    def work(job):
        job["result"] = {"cached": 3, "skipped": 0, "failed": 2, "total": 5, "bytes": 10}
        job["_fatal_error"] = "2/5 photos could not be cached: disk full"
        raise RuntimeError("disk full")

    job_id = runner.start("offline-cache", work, workspace_id=ws_id)
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)

    snap = runner.get(job_id)
    assert snap["status"] == "failed"
    assert snap["error"] == "2/5 photos could not be cached: disk full"
    assert snap["summary"] == "2/5 photos could not be cached: disk full"
    assert any("3 originals copied for offline use" in line for line in snap["result_details"])

    row = runner.get_history(db, limit=1)[0]
    assert row["summary"] == snap["summary"]
    assert row["error"] == snap["error"]


def test_runner_history_and_snapshot_carry_prose(tmp_path):
    """Both the history row and the in-memory snapshot expose summary and
    result_details, so the Jobs page never has to render the raw dict."""
    from db import Database
    from jobs import JobRunner
    from tests.test_jobs import wait_for_job_via_runner

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    runner = JobRunner(db=db)

    def work(job):
        return {"ok": True, "deleted": 2, "trashed": 2,
                "trash_failed": [{"path": "/p/a.NEF", "error": "busy"}],
                "failed_photo_ids": [9]}

    job_id = runner.start("batch-delete", work, workspace_id=ws_id,
                          config={"mode": "disk"})
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)

    snap = runner.get(job_id)
    assert snap["summary"] == "2 photos removed from Vireo, 2 files moved to Trash, 1 photo failed"
    assert snap["result_details"] == ["1 file could not be moved to Trash:", "/p/a.NEF: busy"]

    row = runner.get_history(db, limit=1)[0]
    assert row["summary"] == snap["summary"]
    assert row["result_details"] == snap["result_details"]
    assert "{" not in row["summary"]


def test_full_resolution_summary_explains_deleted_photos():
    out = describe_result(
        "prepare-full-resolution",
        {"ok": True, "ready": 1011, "total": 1017, "failed": 0,
         "skipped_deleted": 6, "errors": []},
    )
    assert out["summary"] == (
        "1,011 of 1,017 full-resolution files ready, "
        "6 skipped (deleted during preparation)"
    )
    assert out["error"] is None
    assert out["details"] == []


def test_release_originals_summary_explains_retained_and_unchecked_photos():
    out = describe_result("release-local-originals", {
        "released": 12, "bytes": 2 * 1024**3, "kept": 2, "not_cached": 1,
        "failed": 0, "processed": 15, "total": 17,
        "kept_reasons": ["bird.NEF: Source original has changed since it was cached"],
    })
    assert out["summary"] == (
        "12 cached originals released, 2.0 GB reclaimed, 2 kept, "
        "1 not cached, 2 not checked"
    )
    assert out["details"] == ["bird.NEF: Source original has changed since it was cached"]


def test_partial_failure_leads_with_counts_not_the_error():
    """A job that did its work but had some items fail is 'failed', yet
    its summary is still the counts, with how many failed beside them;
    the first error leads the details."""
    out = describe_result(
        "export",
        {"exported": 410, "errors": [], "error": "c.jpg: disk full", "partial_failure": 3},
    )
    assert out["summary"].endswith("· 3 errors")
    assert "410" in out["summary"]
    assert out["details"][0] == "c.jpg: disk full"
    assert out["error"] == "c.jpg: disk full"


def test_partial_failure_does_not_repeat_a_describer_error_count():
    out = describe_result(
        "move-photos",
        {"moved": 5, "errors": ["x.jpg: already exists at destination"],
         "error": "x.jpg: already exists at destination", "partial_failure": 1},
    )
    assert out["summary"] == "5 photos moved, 1 error"


def test_fatal_failure_still_leads_with_the_error():
    out = describe_result(
        "export", {"exported": 0, "errors": [], "error": "destination unmounted"},
    )
    assert out["summary"] == "destination unmounted"


def test_new_images_walk_leads_with_the_count_and_says_which_folders_were_read():
    out = describe_result("new_images_walk", {
        "files_checked": 138218, "new_count": 37,
        "folders_read": 3, "folders_unchanged": 410,
    })
    assert out["summary"] == (
        "37 new files among 138,218 files checked "
        "(3 folders re-read, 410 unchanged since the last check)"
    )
    out = describe_result("new_images_walk", {
        "files_checked": 9, "new_count": 1, "folders_read": 0,
        "folders_unchanged": 4, "unreachable_roots": ["/Volumes/NAS/Raw"],
        "phase": "1 folder(s) offline, not checked",
    })
    assert out["summary"] == (
        "1 new file among 9 files checked (4 folders unchanged since the last "
        "check, not re-read) · 1 folder offline"
    )
    assert out["details"] == ["Offline, not checked:", "/Volumes/NAS/Raw"]
    # History rows written before the listing cache carry no folder counts.
    out = describe_result("new_images_walk", {"files_checked": 5, "new_count": 0})
    assert out["summary"] == "0 new files among 5 files checked"


def test_missing_originals_scan_leads_with_the_answer():
    out = describe_result("missing_originals_scan", {"deferred": True, "scope": "workspace"})
    assert out["summary"] == "Check deferred until photo transfer finishes"
    out = describe_result("missing_originals_scan", {
        "missing_count": 0, "checked_at": "2026-09-28T19:00:00Z",
        "scope": "workspace", "stale": False,
        "folders_read": 3, "folders_unchanged": 57,
    })
    assert out["summary"] == (
        "No missing originals (3 folders re-read, 57 unchanged since the last check)"
    )
    out = describe_result("missing_originals_scan", {
        "missing_count": 2, "checked_at": "2026-09-28T19:00:00Z",
        "scope": "folder #4", "stale": True, "folders_read": 1,
        "folders_unchanged": 0,
    })
    assert out["summary"] == (
        "2 photos with a missing original in folder #4 (1 folder read) · "
        "Result discarded because the library changed"
    )
    out = describe_result("missing_originals_scan", {"cancelled": True, "scope": "workspace"})
    assert out["summary"] == "Check cancelled"


def test_export_summary_includes_metadata_outcomes():
    out = describe_result('export', {'exported': 1, 'metadata': {
        'description': 'Location (GPS)', 'metadata_free': False,
        'categories': {'location': {'requested': 2, 'written': 1, 'unavailable': 1,
                                    'failed': 0, 'not_attempted': 0}},
    }})
    assert 'metadata requested: Location (GPS)' in out['summary']
    assert any('2 requested, 1 written, 1 unavailable, 0 failed, 0 not attempted' in d
               for d in out['details'])


def test_standalone_classify_result_reports_its_photos_and_groups():
    """The standalone job reports ``burst_groups`` and ``already_classified``
    beside ``classified``; a reclassify of 4,066 photos is not "0 classified"."""
    out = describe_result("classify", {
        "total": 4066, "classified": 4066, "predictions_stored": 4766, "burst_groups": 190,
        "already_classified": 0, "already_labeled": 0, "detected": 3427, "failed": 0,
    })
    assert out["summary"] == "4,066 of 4,066 photos classified in 190 groups"
    cached = describe_result("classify", {
        "total": 50, "classified": 0, "predictions_stored": 40, "burst_groups": 0,
        "already_classified": 50, "failed": 0,
    })
    assert cached["summary"] == "0 of 50 photos classified, 50 cached detections reused"


def test_classify_history_without_photo_count_does_not_invent_zero():
    out = describe_result("classify", {
        "total": 4066, "predictions_stored": 4766, "burst_groups": 190,
    })
    assert out["summary"] == (
        "Classified photo count unavailable (4,066 photos total) in 190 groups"
    )
    assert describe_result("classify", {"predictions_stored": 2})["summary"] == (
        "Classified photo count unavailable"
    )
    assert describe_result("classify", {"classified": 0})["summary"] == "0 photos classified"


def test_classify_cached_detections_are_not_reported_as_photos():
    for count, noun in [(1, "detection"), (3, "detections")]:
        out = describe_result("classify", {
            "classified": 0, "total": 1, "already_classified": count,
            "predictions_stored": 0,
        })
        assert out["summary"] == (
            f"0 of 1 photo classified, {count} cached {noun} reused"
        )


def test_zero_reads_never_certify_unchecked_originals():
    from job_runner.outcome import attach_result_text

    result = {"missing_count": 0, "folders_read": 0, "folders_unchanged": 0}
    job = {"type": "missing_originals_scan", "status": "completed",
           "result": result, "summary": "No missing originals (0 folders read)"}
    assert attach_result_text(dict(job))["summary"] == "No originals checked"
    assert attach_result_text(dict(job))["coverage_incomplete"]
    result["unchecked_folders"] = []
    assert attach_result_text(dict(job))["summary"] == "No originals to check"
    assert not attach_result_text(dict(job)).get("coverage_incomplete")
    result["unchecked_folders"] = ["/nas/A", "/nas/B"]
    row = attach_result_text(dict(job))
    assert row["coverage_incomplete"]
    assert row["summary"] == "No originals checked · 2 folders unavailable"
    assert row["result_details"][1:] == result["unchecked_folders"]
    result["folders_unchanged"] = 1
    assert "No missing originals in checked folders" in attach_result_text(dict(job))["summary"]
    result["unchecked_folders"] = []
    row = attach_result_text(dict(job))
    assert not row.get("coverage_incomplete")
    assert row["summary"] == "No missing originals (1 folder unchanged since the last check, not re-read)"


def test_new_images_reports_skipped_and_incomplete_roots():
    result = {"files_checked": 0, "folders_read": 0, "folders_unchanged": 0,
              "unreachable_roots": ["/nas"], "local_copy_excluded": ["/local"]}
    out = describe_result("new_images_walk", result)
    assert out["coverage_incomplete"]
    assert out["summary"] == "No folders checked · 1 folder offline · 1 folder skipped while working locally"
    assert "/nas" in out["details"] and "/local" in out["details"]
    out = describe_result("new_images_walk", {"files_checked": 0, "folders_read": 1})
    assert not out["coverage_incomplete"]
    assert "1 folder read" in out["summary"]


def test_pipeline_mask_outcomes_take_priority_over_prediction_counts():
    from job_runner.outcome import attach_result_text, build_summary

    counts = {"completed": 1700, "cached": 40, "cached_offline": 7,
              "detector_completed_zero_boxes": 32, "no_qualifying_detection": 471, "no_retained_animal": 7}
    result = {"stages": {"extract_masks": {"total": 1754, "outcomes": {"counts": counts}}}}
    steps = [{"id": "classify:model", "summary": "2707 predictions"}]
    job = {"type": "pipeline", "status": "completed", "result": result}
    expected = "Subject masks for 1,747 of 2,257 photos · 510 without a qualifying subject"
    assert build_summary({**job, "steps": steps}) == expected
    row = attach_result_text({**job, "summary": "Processing complete", "tree": json.dumps(steps)})
    assert row["summary"] == expected
    assert row["coverage_incomplete"]
    counts["unreadable"] = 1
    assert "1 with incomplete mask analysis" in build_summary(job)
    failed = attach_result_text({**job, "status": "failed", "result": {**result, "error": "disk full"}})
    assert failed["summary"] == "disk full"
    assert not failed.get("coverage_incomplete")
    counts.clear()
    counts["cached"] = 7
    assert build_summary({**job, "steps": steps}) == "Processing complete · 2707 predictions"


def test_subject_retry_review_is_separate_from_failed_and_unattempted_photos():
    out = describe_result("analysis-retry", {
        "requested_photo_ids": [1, 2, 3, 4],
        "photos": [{"photo_id": 1, "status": "complete"},
                   {"photo_id": 2, "status": "review", "analysis": {"reasons": ["no_qualifying_subject"]}},
                   {"photo_id": 3, "status": "failed", "error": "changed"}],
        "errors": [{"photo_id": 3, "error": "changed"}],
    })
    assert out["summary"] == ("Subject analysis available for 1 of 4 photos · 1 failed · "
                              "1 for manual review · 1 without results")
    assert "Photo 2: no qualifying subject" in out["details"]
    assert any("changed" in line for line in out["details"])


def test_capped_failures_report_the_total_without_counting_the_sample_twice():
    out = describe_result("export", {
        "exported": 2, "errors": [f"{n}.jpg failed" for n in range(20)], "errors_total": 1100,
    })
    assert out["summary"] == "2 photos exported, 1,100 errors"
    assert out["details"][0] == "1,100 errors (showing 10):"
    assert out["details"][-1] == "9.jpg failed"
    assert describe_result("unknown", {"errors_total": 25})["summary"] == "25 errors"


def test_malformed_notices_never_become_raw_records():
    private = {"token": "private"}
    for kind, payload in [
        ("classify", {"taxonomy_notice": private, "faint_notice": [private]}),
        ("pipeline", {"stages": {"classify": {"faint_notice": private}}}),
        ("release-local-originals", {"kept_reasons": [private]}),
        ("export", {"destination": private}),
        ("cull", {"keep_review_message": private}),
    ]:
        assert "private" not in str(describe_result(kind, payload)), kind
