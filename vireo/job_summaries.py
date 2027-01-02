"""Human-readable text for finished job results.

Jobs return small dicts (``{"deleted": 28, "trashed": 28, ...}``) that are
handy for callers and tests but unreadable when dumped on the Jobs page.
``describe_result`` turns those dicts into one summary sentence plus optional
detail lines so both the history list and the detail panel show prose
instead of raw JSON or ``key: value`` pairs.

Only user-facing messages and fields chosen by a job's describer may appear
here. Worker results also carry private preview tokens, recipes and other
data that callers need but that have no place in job history.
"""

from __future__ import annotations

import logging
import re
from collections import Counter
from collections.abc import Callable
from typing import Any

log = logging.getLogger(__name__)

MAX_DETAIL_ITEMS = 10

# These fields alone do not indicate any progress before a fatal error.
_BOOKKEEPING = {
    "ok", "summary", "photo_ids", "failed_photo_ids", "stages", "duration",
    "collection_id", "workspace_id", "mode", "cancelled", "root_folder_id",
    "interrupted", "last_progress_at", "checkpoint_at", "partial_failure",
    "noop",
}


_MENTIONS_FAILURE = re.compile(r"\b(errors?|failed|failures?)\b", re.IGNORECASE)


def _n(count: Any, singular: str, plural: str | None = None) -> str:
    """``_n(3, "photo")`` -> ``"3 photos"``; ``_n(1, "file")`` -> ``"1 file"``."""
    try:
        value = int(count)
    except (TypeError, ValueError):
        value = 0
    word = singular if value == 1 else (plural or singular + "s")
    return f"{value:,} {word}"


def _int(result: dict, key: str, default: int = 0) -> int:
    try:
        return int(result.get(key) or default)
    except (TypeError, ValueError):
        return default


def _human_bytes(size: Any) -> str:
    try:
        value = float(size)
    except (TypeError, ValueError):
        return ""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024 or unit == "TB":
            if unit == "B":
                return f"{int(value)} B"
            return f"{value:.1f} {unit}"
        value /= 1024
    return ""


def _humanize_key(key: str, *, sentence_case: bool = True) -> str:
    words = str(key).replace("_", " ").replace("-", " ").split()
    if not words:
        return str(key)
    text = " ".join(words)
    text = text.capitalize() if sentence_case else text.lower()
    return re.sub(r"\bnas\b", "NAS", text, flags=re.IGNORECASE)


def _text(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ""


def _item_text(item: Any) -> str:
    """Only named display fields can become part of a detail line."""
    if not isinstance(item, dict):
        return _text(item)
    label = (_text(item.get("filename")) or _text(item.get("path")) or _text(item.get("name"))
             or _text(item.get("model_id")) or _text(item.get("label")))
    if not label and isinstance(item.get("photo_id"), int):
        label = f"Photo {item['photo_id']}"
    reason = _text(item.get("reason")) or _text(item.get("error")) or _text(item.get("message"))
    return f"{label}: {reason}" if label and reason else label or reason


def error_text(err: Any) -> str:
    """Identify failed photos without serializing the worker's error record."""
    text = _item_text(err)
    if isinstance(err, dict) and isinstance(err.get("photo_id"), int) and not text.startswith("Photo "):
        text += f" (photo {err['photo_id']})"
    return text or "No error message was recorded"


def _list_details(items: Any, heading: str, formatter=_item_text) -> list[str]:
    """``heading`` line followed by up to MAX_DETAIL_ITEMS entries.

    Returns nothing at all when no entry renders as text, so a list of
    opaque records never leaves a dangling heading behind.
    """
    if not isinstance(items, list) or not items:
        return []
    lines = []
    for item in items[:MAX_DETAIL_ITEMS]:
        text = formatter(item)
        if text:
            lines.append(text)
    if not lines:
        return []
    remaining = len(items) - MAX_DETAIL_ITEMS
    if remaining > 0:
        lines.append(f"and {remaining:,} more")
    return [heading] + lines


def _message_count(result: dict, key: str = "errors") -> int:
    items = result.get(key)
    return max(_int(result, key + "_total"), len(items) if isinstance(items, list) else 0)


def _message_details(result: dict, key: str, noun: str) -> list[str]:
    items = result.get(key)
    if not isinstance(items, list) or not items:
        return []
    count = _message_count(result, key)
    heading = _n(count, noun)
    if count > len(items):
        # A worker already capped this sample. Do not add an "and N more"
        # based on the sample length when we know the real total.
        items = items[:MAX_DETAIL_ITEMS]
        heading += f" (showing {len(items):,})"
    return _list_details(items, heading + ":", error_text if key == "errors" else _item_text)


def _error_details(result: dict) -> list[str]:
    return _message_details(result, "errors", "error")


def _camera_jpegs(result: dict) -> tuple[str, list[str]]:
    """A summary clause and details naming edited photos rendered from the camera's JPEG."""
    count = _int(result, "camera_jpeg_count")
    if not count:
        return "", []
    # The result keeps the first files only, so the count supplies the rest.
    names = [name for item in (result.get("camera_jpeg_files") or [])[:MAX_DETAIL_ITEMS] if (name := _text(item))]
    if names and count > len(names):
        names.append(f"and {count - len(names):,} more")
    heading = (
        "Vireo could not decode the RAW data of these edited photos and used the camera's JPEG. "
        "Their brightness can differ from the edit preview:"
    )
    return f", {count:,} edited from the camera's JPEG", [heading, *names]


def _messages(result: dict, config: dict) -> tuple[str, list[str]]:
    """The safe fallback, including for jobs with their own summary sentence."""
    parts, details = [], []
    for key, noun in (("errors", "error"), ("warnings", "warning"), ("notes", "note")):
        if count := _message_count(result, key):
            parts.append(_n(count, noun))
            details += _message_details(result, key, noun)
    return ", ".join(parts), details


# --- Per-type describers -------------------------------------------------


def _retained_cache(result: dict, config: dict) -> tuple[str, list[str]]:
    if config.get("cache_type") == "grouping-history":
        return (result.get("summary") or "Grouping history cleanup completed", [])
    deleted = _int(result, "deleted")
    summary = f"Removed {_n(deleted, 'generated file')}; freed {_human_bytes(_int(result, 'freed_bytes'))}"
    details = [f"Generated files remaining: {_human_bytes(_int(result, 'remaining_bytes'))}"]
    if orphans := _int(result, "orphan_results_removed"):
        summary += f"; removed {_n(orphans, 'unused result file')}"
    if expired := _int(result, "expired_views_removed"):
        summary += f", permanently removed {_n(expired, 'expired saved view')}"
    if retired := _int(result, "grouping_snapshots_retired"):
        summary += f"; retired {_n(retired, 'grouping undo snapshot')}"
        details.append(f"Snapshot data removed from catalog: {_human_bytes(_int(result, 'grouping_snapshot_bytes_removed'))}. Database space is reusable.")
    if kept := _int(result, "kept_unverified_sources"):
        summary += f"; kept {_n(kept, 'generated file')} with unverified sources"
        details.append(f"Kept {_n(kept, 'generated file')}: independent sources could not be verified as readable and unchanged.")
    if unsafe := _int(result, "kept_unsafe_paths"):
        summary += f"; left {_n(unsafe, 'file')} whose path led outside its storage folder"
    if errors := _int(result, "errors_total"):
        summary += f"; {_n(errors, 'cleanup error')} (see Jobs for details)"
    return summary, details + _error_details(result)


def _batch_delete(result: dict, config: dict) -> tuple[str, list[str]]:
    deleted = _int(result, "deleted")
    trashed = _int(result, "trashed")
    trash_failed = result.get("trash_failed") or []
    failed_ids = result.get("failed_photo_ids") or []
    mode = (config or {}).get("mode")

    if mode == "disk_permanent":
        file_phrase = _n(trashed, "file") + " deleted permanently"
    else:
        file_phrase = _n(trashed, "file") + " moved to Trash"

    if deleted and trashed:
        summary = f"{_n(deleted, 'photo')} removed from Vireo, {file_phrase}"
    elif deleted:
        summary = f"{_n(deleted, 'photo')} removed from Vireo"
        if mode in ("disk", "disk_permanent"):
            summary += ", no files changed"
        else:
            summary += ", files kept on disk"
    elif trashed:
        summary = file_phrase[0].upper() + file_phrase[1:]
    else:
        summary = "Nothing deleted"
    if failed_ids:
        summary += f", {_n(len(failed_ids), 'photo')} failed"

    details = []
    if trash_failed:
        verb = "deleted" if mode == "disk_permanent" else "moved to Trash"
        details += _list_details(
            trash_failed, f"{_n(len(trash_failed), 'file')} could not be {verb}:"
        )
    return summary, details


def _work_locally_sync(result: dict, config: dict) -> tuple[str, list[str]]:
    """A Work Locally sync: what reached source storage and what was kept.

    The folder-scoped job reports one result per folder under ``folders``;
    the library-scoped one is its own single result. A folder whose
    deletions the Trash refused published nothing, so only the folders that
    finished are counted, and the kept files are listed with the reason.
    """
    folders = result.get("folders")
    results = [f for f in folders if isinstance(f, dict)] if isinstance(folders, list) else [result]
    synced = [f for f in results if f.get("ok") is True]
    parts = [_n(sum(_int(f, "created_or_modified") for f in synced), "file") + " published"]
    for key, phrase in (
        ("trashed", "moved to Trash"),
        ("deleted_permanently", "deleted permanently"),
    ):
        count = sum(_int(f, key) for f in synced)
        if count:
            parts.append(f"{count:,} {phrase}")
    kept = _int(result, "trash_failed_total")
    details: list[str] = []
    if kept:
        parts.append(f"{_n(kept, 'source file')} kept because the Trash refused {'it' if kept == 1 else 'them'}")
        listed = [text for text in map(_item_text, (result.get("trash_failed") or [])[:MAX_DETAIL_ITEMS]) if text]
        details = [f"{_n(kept, 'source file')} could not be moved to Trash:", *listed]
        if kept > len(listed):
            details.append(f"and {kept - len(listed):,} more")
    return ", ".join(parts), details


def _generated(result: dict, config: dict, noun: str = "thumbnail") -> tuple[str, list[str]]:
    generated = _int(result, "generated")
    skipped = _int(result, "skipped")
    failed = _int(result, "failed")
    parts = [_n(generated, noun) + " generated"]
    if skipped:
        parts.append(f"{skipped:,} already up to date")
    if failed:
        parts.append(f"{failed:,} failed")
    return ", ".join(parts), _error_details(result)


def _thumbnails(result, config):
    return _generated(result, config, "thumbnail")


def _previews(result, config):
    return _generated(result, config, "preview")


def _classify(result: dict, config: dict) -> tuple[str, list[str]]:
    classified = _int(result, "classified")
    total = _int(result, "total")
    failed = _int(result, "failed")
    # Process reports ``groups``; the standalone classify job ``burst_groups``.
    groups = _int(result, "groups") or _int(result, "burst_groups")
    cached = _int(result, "already_classified")
    if "classified" not in result:
        summary = "Classified photo count unavailable"
        if total:
            summary += f" ({_n(total, 'photo')} total)"
    elif total:
        summary = f"{classified:,} of {_n(total, 'photo')} classified"
    else:
        summary = _n(classified, "photo") + " classified"
    if groups:
        summary += f" in {_n(groups, 'group')}"
    if cached:
        # Both standalone producers count cached detections, not photos.
        summary += f", {_n(cached, 'cached detection')} reused"
    if failed:
        summary += f", {failed:,} failed"
    # A run that went without the taxonomy (or on its older copy) finished
    # validly but not the way the user set it up; say so first.
    notice = _text(result.get("taxonomy_notice"))
    notice_lines = [notice] if notice else []
    # Photos left without a subject because the detector found only a person
    # or vehicle, and whether a classifier checked them for an animal.
    if faint := _text(result.get("faint_notice")):
        notice_lines.append(faint)
    unsettled = _text(result.get("person_vehicle_only_notice"))
    if unsettled:
        notice_lines.append(unsettled)
    # The model a timm run borrowed to check those regions, and what it found.
    check = result.get("candidate_check") or {}
    if (check.get("examined") or check.get("unread")) and _text(check.get("summary")):
        notice_lines.append(check["summary"])
    return summary, notice_lines + _error_details(result)


def _composite(result: dict, config: dict, name: str) -> tuple[str, list[str]]:
    if not _text(result.get("path")):
        return f"No {name.lower()} saved", _error_details(result)
    return (
        f"{name} created from {_n(_int(result, 'photo_count'), 'photo')}",
        [result["path"], f"{_int(result, 'width'):,} × {_int(result, 'height'):,} pixels"],
    )


def _panorama(result: dict, config: dict) -> tuple[str, list[str]]:
    summary, details = _composite(result, config, "Panorama")
    names = {"spherical": "Spherical", "cylindrical": "Cylindrical", "plane": "Flat"}
    if result.get("path") and result.get("projection") in names:
        details.append(names[result["projection"]] + " projection")
    return summary, details


def _hdr(result: dict, config: dict) -> tuple[str, list[str]]:
    summary, details = _composite(result, config, "HDR merge")
    if result.get("path") and "aligned" in result:
        details.append(
            "Frames aligned to the first photo" if result["aligned"] else "Frames merged as shot, without alignment"
        )
    return summary, details


def _focus_stack(result: dict, config: dict) -> tuple[str, list[str]]:
    summary, details = _composite(result, config, "Focus stack")
    if result.get("path") and _text(result.get("first_photo")) and _text(result.get("last_photo")):
        details.append(f"Frames {result['first_photo']} to {result['last_photo']}, in the order they were shot")
    return summary, details


def _export(result: dict, config: dict) -> tuple[str, list[str]]:
    exported = _int(result, "exported")
    summary = _n(exported, "photo") + " exported"
    destination = _text(result.get("destination"))
    subfolder = _text(result.get("subfolder"))
    if destination:
        summary += f" to {destination}"
        if subfolder:
            summary += f"/{subfolder}"
    if errors := _message_count(result):
        summary += f", {_n(errors, 'error')}"
    clause, camera_jpegs = _camera_jpegs(result)
    summary += clause
    details = _error_details(result) + camera_jpegs
    renamed = _int(result, "renamed")
    if renamed:
        summary += f", {_n(renamed, 'file')} renamed to avoid overwriting"
        for rename in result.get("renames") or []:
            details.append(f"{rename['requested_name']} → {rename['export_name']}")
    metadata = result.get("metadata")
    if isinstance(metadata, dict):
        summary += f"; metadata requested: {metadata.get('description', 'selection unavailable')}"
        for field, counts in metadata.get("categories", {}).items():
            details.append(
                f"{field.replace('_', ' ').capitalize()} (photo counts): "
                f"{counts['requested']} requested, {counts['written']} written, "
                f"{counts['unavailable']} unavailable, {counts['failed']} failed, "
                f"{counts['not_attempted']} not attempted"
            )
    return summary, details


def _cull(result: dict, config: dict) -> tuple[str, list[str]]:
    total = _int(result, "total_photos")
    keepers = _int(result, "suggested_keepers")
    rejects = _int(result, "suggested_rejects")
    species = _int(result, "species_count")
    summary = (
        f"{_n(total, 'photo')} reviewed: {keepers:,} suggested keepers, "
        f"{rejects:,} suggested rejects"
    )
    if "suggested_reviews" in result:
        summary = (
            f"{_n(total, 'photo')} analyzed: {keepers:,} kept by you, "
            f"{_int(result, 'suggested_reviews'):,} need review, {rejects:,} rejected by you"
        )
    if species:
        summary += f" across {_n(species, 'species', 'species')}"
    details = []
    if result.get("keep_review_message"):
        details.append(result["keep_review_message"])
    missing = _int(result, "photos_missing_phash")
    if missing:
        named = [p for p in result.get("unfingerprinted_photos") or [] if isinstance(p, dict)]
        details.append(
            _n(missing, "photo") + " could not be fingerprinted for scene grouping "
            + ("and was grouped on its own" if missing == 1 else "and were grouped on their own")
            + (":" if named else "")
        )
        details.extend(f"{p.get('path')}: {p.get('reason')}" for p in named)
        if named and missing > len(named):
            details.append(f"and {missing - len(named):,} more")
    return summary, details


def _regroup(result: dict, config: dict) -> tuple[str, list[str]]:
    total = _int(result, "total_photos")
    encounters = _int(result, "encounter_count")
    bursts = _int(result, "burst_count")
    summary = (
        f"{_n(total, 'photo')} grouped into {_n(encounters, 'encounter')} "
        f"and {_n(bursts, 'burst')}"
    )
    details = []
    keep = _int(result, "keep_count")
    review = _int(result, "review_count")
    reject = _int(result, "reject_count")
    if keep or review or reject:
        details.append(f"{keep:,} keep, {review:,} review, {reject:,} reject")
    protected = _int(result, "rarity_protected")
    if protected:
        details.append(_n(protected, "photo") + " protected as rare species")
    return summary, details


def _sharpness(result: dict, config: dict) -> tuple[str, list[str]]:
    scored = _int(result, "scored_count")
    groups = _int(result, "group_count")
    flagged = _int(result, "auto_flagged")
    summary = _n(scored, "photo") + " scored for sharpness"
    if groups:
        summary += f" in {_n(groups, 'group')}"
    if flagged:
        summary += f", {flagged:,} auto-flagged"
    return summary, []


def _prepare_full_resolution(result: dict, config: dict) -> tuple[str, list[str]]:
    ready = _int(result, "ready")
    total = _int(result, "total")
    copied = _int(result, "copied")
    reused = _int(result, "reused")
    failed = _int(result, "failed")
    summary = f"{ready:,} of {_n(total, 'full-resolution file')} ready"
    extras = []
    if copied:
        extras.append(f"{copied:,} copied")
    if reused:
        extras.append(f"{reused:,} reused")
    size = _human_bytes(result.get("bytes"))
    if size and _int(result, "bytes"):
        extras.append(size)
    if extras:
        summary += " (" + ", ".join(extras) + ")"
    if failed:
        summary += f", {failed:,} failed"
    skipped_deleted = _int(result, "skipped_deleted")
    if skipped_deleted:
        summary += f", {skipped_deleted:,} skipped (deleted during preparation)"
    return summary, _error_details(result)


def _release_local_originals(result: dict, config: dict) -> tuple[str, list[str]]:
    summary = f"{_n(_int(result, 'released'), 'cached original')} released"
    summary += f", {_human_bytes(result.get('bytes', 0))} reclaimed"
    for key, label in (("kept", "kept"), ("not_cached", "not cached"), ("failed", "failed")):
        if _int(result, key):
            summary += f", {_int(result, key):,} {label}"
    remaining = _int(result, "total") - _int(result, "processed")
    if remaining > 0:
        summary += f", {remaining:,} not checked"
    return summary, _error_details(result) + list(result.get("kept_reasons") or [])


def _verify_models(result: dict, config: dict) -> tuple[str, list[str]]:
    # The producer's ``verified`` is the number of models *checked*; the
    # ``ok`` list holds the ones that actually passed.
    ok = result.get("ok")
    failed = result.get("failed") or []
    checked = _int(result, "verified")
    passed = len(ok) if isinstance(ok, list) else max(checked - len(failed), 0)
    if isinstance(failed, list) and failed:
        summary = f"{passed:,} of {_n(checked or passed + len(failed), 'model')} verified, {len(failed):,} failed"
    else:
        summary = _n(passed, "model") + " verified"
    return summary, _list_details(failed, "Failed verification:")


def _fetch_labels(result: dict, config: dict) -> tuple[str, list[str]]:
    count = _int(result, "species_count")
    details = []
    shared = _int(result, "disambiguated")
    if shared:
        # Counts rewritten labels, not distinct names: one common name two
        # species share produces two of them.
        details.append(
            f"{shared:,} label{'' if shared == 1 else 's'} whose common name "
            "is used by more than one species — saved as “Common Name "
            "(Scientific name)”"
        )
    crosses = _int(result, "hybrid_crosses")
    if crosses:
        details.append(
            f"{crosses:,} hybrid cross{'' if crosses == 1 else 'es'} between "
            "two species left out — the classifier cannot tell a cross from "
            "its parents"
        )
    if _text(result.get("labels_file")):
        details.append(f"Saved to {result['labels_file']}")
    return _n(count, "species label") + " fetched", details


def _label_list_species_ids(result: dict, config: dict) -> tuple[str, list[str]]:
    labels = _int(result, "labels")
    summary = (
        f"Species IDs found for {_int(result, 'labels_identified'):,} of "
        f"{_n(labels, 'label')} in {_n(_int(result, 'label_sets'), 'label list')}; "
        f"{_n(_int(result, 'predictions_updated'), 'prediction')} updated"
    )
    if result.get("cancelled"):
        summary += " before cancel"
    errors = result.get("errors") or []
    if errors:
        summary += f"; {_n(len(errors), 'list')} failed to reach iNaturalist"
    details = _list_details(errors, "Failed, will retry at next start:", error_text)
    legacy = _int(result, "legacy_predictions_updated")
    if legacy:
        details.append(
            f"{_n(legacy, 'prediction')} older than label-list tracking matched by "
            "a name every one of your label lists agrees on"
        )
    unidentified = result.get("unidentified_labels") or []
    total = _int(result, "unidentified_labels_total") or len(unidentified)
    if unidentified:
        heading = f"{_n(total, 'label')} without a single matching iNaturalist species"
        if total > len(unidentified):
            heading += f" (showing {len(unidentified):,})"
        details += _list_details(unidentified, heading + ":")
    return summary, details


def _extract_masks(result: dict, config: dict) -> tuple[str, list[str]]:
    masked = _int(result, "masked")
    skipped = _int(result, "skipped")
    failed = _int(result, "failed")
    parts = [_n(masked, "mask") + " extracted"]
    if skipped:
        parts.append(f"{skipped:,} skipped")
    empty = _int(result, "empty_masks")
    if empty:
        parts.append(f"{empty:,} {_EMPTY_MASK_TEXT}")
    if failed:
        parts.append(f"{failed:,} failed")
    details = _error_details(result)
    details += _empty_mask_details(result.get("empty_mask_photo_ids"), empty)
    return ", ".join(parts), details


# The negative answer is stored without a mask or measurements.
_NO_SUBJECT_OUTCOMES = ("sam_empty_mask", "sam_no_mask", "cached_no_subject")
_EMPTY_MASK_TEXT = "with no subject found by segmentation"


def _empty_mask_details(photo_ids: Any, total: int) -> list[str]:
    """Name the photos segmentation found no subject in, up to the sample kept."""
    if not isinstance(photo_ids, list) or not photo_ids:
        return []
    heading = f"{_n(total, 'photo')} {_EMPTY_MASK_TEXT} (no mask or subject measurement stored)"
    if total > len(photo_ids):
        heading += f", first {len(photo_ids):,} listed"
    return _list_details([{"photo_id": pid} for pid in photo_ids], heading + ":")


def _ingest(result: dict, config: dict) -> tuple[str, list[str]]:
    copied = _int(result, "copied")
    dupes = _int(result, "skipped_duplicate")
    failed = _int(result, "failed")
    total = _int(result, "total")
    summary = _n(copied, "photo") + " imported"
    if total and total != copied:
        summary = f"{copied:,} of {_n(total, 'photo')} imported"
    if dupes:
        summary += f", {dupes:,} already present"
    if failed:
        summary += f", {failed:,} failed"
    return summary, _error_details(result)


def _import_photos(result: dict, config: dict) -> tuple[str, list[str]]:
    summary, details = _imported_photos(result, config)
    if reason := _text(result.get("collection_error")):
        note = "import collection not created"
        summary = f"{summary}, {note}" if summary else note.capitalize()
        consequence = " Processing did not start." if result.get("after_import_skipped") not in (None, "import-only") else ""
        details.insert(0, f"Could not create the import collection: {reason}.{consequence} The photos are in the library.")
    return summary, details


def _imported_photos(result: dict, config: dict) -> tuple[str, list[str]]:
    details = []
    if notice := _text(result.get("working_copy_notice")):
        details.append(notice)
    failures = result.get("working_copy_failures")
    if isinstance(failures, list):
        details += _list_details(failures, _n(len(failures), "working copy failure") + ":")
    if notice := _text(result.get("timing_notice")):
        details.append(notice)
    if result.get("safe_to_format") is False:
        details.append("Keep the source files until you’ve verified the import.")
    # The importer's errors include card-safety notices on successful runs.
    if result.get("ok") is True:
        details += _list_details(result.get("errors"), "Import notes:")
    else:
        details += _error_details(result)
    videos = result.get("videos")
    if isinstance(videos, dict):
        details += _list_details(videos.get("errors"), "Video errors:")
    for key, label in (("missing_paths", "Missing"), ("unreadable_paths", "Unreadable"),
                       ("unindexed_paths", "Not indexed"), ("nas_staging_folders", "Remaining staging folders")):
        details += _list_details(result.get(key), label + ":")
    if "indexed" in result:
        return _n(result["indexed"], "photo") + " indexed in place", details
    if "copied" in result:
        return _ingest(result, config)[0], details
    if "imported" in result:
        summary = _n(result["imported"], "photo") + " imported from Lightroom"
        if skipped := _int(result, "skipped"):
            summary += f", {skipped:,} skipped"
        if failed := _int(result, "failed"):
            summary += f", {failed:,} failed"
        return summary, details
    return "", details


def _import_parts(result: dict, config: dict) -> tuple[str, list[str]]:
    """A split import: the totals, each part's outcome, and what is left."""
    parts = [part for part in result.get("parts") or [] if isinstance(part, dict)]
    summary = _ingest(result, config)[0] + f" in {_n(len(parts), 'part')}"
    if remaining := _int(result, "photos_remaining"):
        summary += f", {remaining:,} left to import"
    details = [f"Part {part.get('number')} ({_n(part.get('photos'), 'photo')}): {_text(part.get('outcome'))}"
               for part in parts]
    return summary, details + _import_photos(result, config)[1]


def _local_stage(result: dict, config: dict) -> tuple[str, list[str]]:
    folders = result.get("folders")
    rows = folders if isinstance(folders, list) else [result]
    copied = sum(_int(row, "files") for row in rows if row.get("ok") and "files" in row)
    return _n(copied, "file") + " copied for local work", _error_details(result)


def _local_discard(result: dict, config: dict) -> tuple[str, list[str]]:
    if result.get("discarded"):
        return "Local copy removed. The library is using source storage.", []
    removed = sum(1 for row in result.get("folders", []) if row.get("discarded"))
    return _n(removed, "local folder copy", "local folder copies") + " removed", _error_details(result)


def _offline_cache(result: dict, config: dict) -> tuple[str, list[str]]:
    summary = _n(result.get("cached"), "original") + " copied for offline use"
    if size := _int(result, "bytes"):
        summary += f" ({_human_bytes(size)})"
    if skipped := _int(result, "skipped"):
        summary += f", {skipped:,} skipped"
    if failed := _int(result, "failed"):
        summary += f", {failed:,} failed"
    return summary, _error_details(result)


def _working_copies(result: dict, config: dict) -> tuple[str, list[str]]:
    summary = _n(result.get("with_working_copy"), "photo") + " with working copies in the library"
    if remaining := _int(result, "remaining"):
        summary += f", {remaining:,} still pending"
    return summary, _error_details(result)


def _exif_search(result: dict, config: dict) -> tuple[str, list[str]]:
    return _n(result.get("indexed"), "photo") + " indexed for camera metadata search", _error_details(result)


def _visual_index(result: dict, config: dict) -> tuple[str, list[str]]:
    parts = [_n(_int(result, "indexed"), "photo") + " indexed for visual search"]
    if skipped := _int(result, "skipped"):
        parts.append(f"{skipped:,} skipped after library changes")
    if failed := _int(result, "failed"):
        parts.append(f"{failed:,} unreadable")
    return ", ".join(parts), _error_details(result)


def _subject_search(result: dict, config: dict) -> tuple[str, list[str]]:
    details = _list_details(result.get("skipped"), "Unavailable photos:")
    if warning := _text(result.get("warning")):
        details.append(warning)
    return "", details + _error_details(result)


def _edit_suggestions(result: dict, config: dict) -> tuple[str, list[str]]:
    parts = [_n(result.get("ready"), "suggested edit") + " ready to review"]
    for key, label in (("none", "without a suggestion"), ("skipped", "skipped"), ("failed", "failed")):
        if count := _int(result, key):
            parts.append(f"{count:,} {label}")
    return ", ".join(parts), _error_details(result)


def _preparation(result: dict, *, inat: bool) -> tuple[str, list[str]]:
    """A recommendation can require a choice even after a successful comparison."""
    details = ["This job didn’t post anything to iNaturalist."] if inat else []
    if inat and "ready" in result:
        # The batch supplies its own counts, including partial failures.
        return "", details + _error_details(result)
    prep = result.get("preparation") or {}
    rec = result.get("recommendation") or {}
    pid = rec.get("inat" if inat else "primary") or result.get("photo_id")
    species = _text(result.get("species"))
    if not pid or result.get("ok") is False:
        summary = "No photo prepared"
    elif rec.get("state") == "review":
        summary = "Photo comparison needs review"
        details.insert(0, "Some candidates could not be checked. Review the photos before choosing one.")
    elif inat and rec.get("primary") and rec["primary"] != pid:
        summary = "Choose a photo for the observation"
    else:
        summary = "Observation ready for review" if inat else "Highlight ready for review"
    if species:
        summary += " · " + species
    selection = next((_text(p.get("filename")) for p in rec.get("photos", []) if p.get("id") == pid), "")
    if selection and rec.get("state") != "review":
        label = "Suggested for iNaturalist" if inat else "Suggested for Highlights"
        details.insert(0, f"{label} · {selection}")
    if "compared" in prep:
        counts = _n(prep["compared"], "candidate photo") + " checked"
        if reused := _int(prep, "measurements_reused"):
            counts += " · Reused measurements for " + _n(reused, "photo")
        details.insert(0, counts)
    if reason := _text(rec.get("reason")):
        details.append(reason)
    if notice := _text(prep.get("measurement_note")):
        details.append(notice)
    return summary, details + _error_details(result)


def _prepare_inat(result: dict, config: dict) -> tuple[str, list[str]]:
    return _preparation(result, inat=True)


def _prepare_export(result: dict, config: dict) -> tuple[str, list[str]]:
    selected = result.get("selected")
    if not isinstance(selected, dict):
        return "", _error_details(result)
    summary = _n(len(selected), "photo") + " prepared for export"
    details = [_n(result["automatic"], "automatic edit")] if result.get("automatic") else []
    if result.get("skipped"):
        details.append(_n(result["skipped"], "photo") + " left out of this selection")
    return summary, details + _error_details(result)


def _prepare_highlights(result: dict, config: dict) -> tuple[str, list[str]]:
    return _preparation(result, inat=False)


def _inat_export(result: dict, config: dict) -> tuple[str, list[str]]:
    summary = _n(len(result.get("exported") or []), "photo") + " exported for iNaturalist"
    if errors := _message_count(result):
        summary += ", " + _n(errors, "error")
    details = ["This job didn’t post anything to iNaturalist."]
    if destination := _text(result.get("destination")):
        details.insert(0, f"Export folder: {destination}")
    return summary, details + _error_details(result)


def _archive_analysis(result: dict, config: dict) -> tuple[str, list[str]]:
    return ("Move plan ready for review. No files moved." if result.get("plan_id") else ""), _error_details(result)


def _video_scan(result: dict, config: dict) -> tuple[str, list[str]]:
    issues, details = _messages(result, config)
    summary = _n(result.get("indexed"), "video") + " indexed"
    return (f"{summary} · {issues}" if issues else summary), details


def _video_analysis(result: dict, config: dict) -> tuple[str, list[str]]:
    moments = _n(result.get("moments"), "possible sighting")
    return f"{moments} in {_n(result.get('samples'), 'frame')} checked", _error_details(result)


def _representatives(result: dict, config: dict) -> tuple[str, list[str]]:
    if "species" not in result:
        return "", _error_details(result)
    species = _int(result, "species")
    if not species:
        return "No confirmed species to compare", _error_details(result)
    suggested = _int(result, "suggested")
    summary = _n(species, "species", "species") + " checked, " + (
        _n(suggested, "better photo") + " to review" if suggested else "no changes suggested"
    )
    details = [_n(result.get("compared"), "finalist") + " compared"]
    if reused := _int(result, "reused"):
        details.append(f"Reused earlier results for {reused:,} unchanged species")
    if unavailable := _int(result, "unavailable"):
        details.append(_n(unavailable, "photo") + " unavailable or inconclusive")
    return summary, details + _error_details(result)


def _website_updates(result: dict, config: dict) -> tuple[str, list[str]]:
    if "count" not in result:
        return "", _error_details(result)
    path = _text(result.get("path"))
    summary = _n(result.get("count"), "replacement") + " staged for the website"
    return summary, ([f"Saved to {path}"] if path else []) + _error_details(result)


def _video_frame(result: dict, config: dict) -> tuple[str, list[str]]:
    path = _text(result.get("path"))
    return ("Video frame saved as a photo" if path else ""), ([path] if path else _error_details(result))


def _video_proxy(result: dict, config: dict) -> tuple[str, list[str]]:
    return ("Playback copy ready" if result.get("ready") else ""), _error_details(result)


def _capture_time(result: dict, config: dict) -> tuple[str, list[str]]:
    updated = _int(result, "updated")
    failed = _int(result, "failed")
    skipped = _int(result, "skipped")
    summary = _n(updated, "photo") + " updated"
    if skipped:
        summary += f", {skipped:,} already correct"
    shift = result.get("shift_minutes")
    if isinstance(shift, (int, float)) and shift and not result.get("shifts_vary"):
        sign = "+" if shift > 0 else "-"
        minutes = abs(int(shift))
        hours, mins = divmod(minutes, 60)
        if hours and mins:
            amount = f"{hours} h {mins} min"
        elif hours:
            amount = _n(hours, "hour")
        else:
            amount = _n(mins, "minute")
        summary += f", capture time shifted {sign}{amount}"
    elif result.get("shifts_vary"):
        summary += ", capture times shifted per photo"
    if failed:
        summary += f", {failed:,} failed"
    details = _list_details(result.get("failures"), "Failed:")
    if "verified_files" in result:
        details.append(_n(_int(result, "verified_files"), "file") + " verified")
        if result.get("backups_removed"):
            details.append(_n(_int(result, "backups_removed"), "temporary backup") + " removed")
        if result.get("cleanup_error"):
            summary += ", backup cleanup stopped"
            details.append(str(result["cleanup_error"]))
        elif failed:
            details.append("No backups removed. Check the files ending in _original before retrying.")
        elif result.get("backup_files"):
            details.append("Backups kept beside the originals with the suffix _original.")
    return summary, details + _nas_writes(result)


def _nas_writes(result: dict) -> list[str]:
    """How a job that corrects photos on a NAS wrote them there."""
    details = []
    if files := _int(result, "nas_files"):
        sent, size = (_human_bytes(_int(result, key)) for key in ("nas_sent_bytes", "nas_file_bytes"))
        details.append(f"{_n(files, 'file')} corrected on the NAS over SSH, "
                       f"sending {sent} of changes for {size} of photos")
    if files := _int(result, "share_files"):
        details.append(f"{_n(files, 'file')} sent whole through the network share, which is slower: "
                       + str(result.get("share_reason")))
    elif reason := result.get("share_reason"):
        details.append(f"No files were corrected through the network share, which Vireo tried instead: {reason}")
    return details


def _download(result: dict, config: dict) -> tuple[str, list[str]]:
    """Model downloads and older downloads with an explicit size and path."""
    model = _text(result.get("name")) or _text(result.get("model_id")) or _text(config.get("model_id"))
    if model and (result.get("model_id") or result.get("status") == "downloaded"):
        return f"Model {model} downloaded", []
    details = []
    if size := _text(result.get("size")):
        details.append(f"Size: {size}")
    if path := _text(result.get("path")):
        details.append(f"Path: {path}")
    return ("Download complete" if result.get("status") == "downloaded" else ""), details


def _download_megadetector(result: dict, config: dict) -> tuple[str, list[str]]:
    summary = "MegaDetector downloaded"
    if _text(result.get("size")):
        summary += f" ({result['size']})"
    details = []
    if _text(result.get("path")):
        details.append(f"Saved to {result['path']}")
    return summary, details


def _download_taxonomy(result: dict, config: dict) -> tuple[str, list[str]]:
    return "Taxonomy downloaded", []


def _load_taxonomy(result: dict, config: dict) -> tuple[str, list[str]]:
    return (
        f"{_int(result, 'taxa_loaded'):,} taxa loaded into the catalog; "
        f"{_n(_int(result, 'keywords_retyped'), 'keyword')} linked or retyped"
    ), []


def _precompute_embeddings(result: dict, config: dict) -> tuple[str, list[str]]:
    labels = _int(result, "labels")
    summary = _n(labels, "label embedding") + " precomputed"
    if _text(result.get("model")):
        summary += f" with {result['model']}"
    return summary, []


def _scan(result: dict, config: dict) -> tuple[str, list[str]]:
    return _n(_int(result, "photos_indexed"), "photo") + " indexed", []


def _folder_reuse(result: dict) -> str:
    """How many folders a periodic check read from disk versus reused
    unchanged, or "" for results that predate the listing cache."""
    if "folders_read" not in result and "folders_unchanged" not in result:
        return ""
    read = _int(result, "folders_read")
    unchanged = _int(result, "folders_unchanged")
    ssh = _int(result, "ssh_folders")
    if ssh:
        parts = [f"{_n(ssh, 'folder')} checked over SSH"]
        if read > ssh:
            parts.append(f"{read - ssh:,} read locally")
        if unchanged:
            parts.append(f"{unchanged:,} unchanged")
        return " (" + ", ".join(parts) + ")"
    if not unchanged:
        return f" ({_n(read, 'folder')} read)"
    if not read:
        return f" ({_n(unchanged, 'folder')} unchanged since the last check, not re-read)"
    return f" ({_n(read, 'folder')} re-read, {unchanged:,} unchanged since the last check)"


def _nothing_checked(result: dict) -> bool:
    return ("folders_read" in result and not _int(result, "folders_read")
            and not _int(result, "folders_unchanged"))


def _new_images_walk(result: dict, config: dict) -> tuple[str, list[str], bool]:
    checked = _int(result, "files_checked")
    summary = (
        f"{_n(_int(result, 'new_count'), 'new file')} among "
        f"{_n(checked, 'file')} checked"
    )
    skipped = result.get("unreachable_roots") or []
    partial = result.get("incomplete_roots") or []
    staged = result.get("local_copy_excluded") or []
    ssh_unchecked = bool(result.get("ssh_unchecked"))
    if ssh_unchecked:
        timed_out = result.get("ssh_timed_out") or []
        details = _list_details(timed_out, "NAS check timed out:")
        details += _list_details([p for p in skipped if p not in timed_out], "Unchecked folders:")
    else:
        details = _list_details(skipped, "Offline, not checked:")
    details += _list_details(partial, "Could not read every entry in:")
    details += _list_details(staged, "Skipped while working locally:")
    if ssh_unchecked and not checked:
        summary = "New image check incomplete" + _folder_reuse(result)
    elif not checked and _nothing_checked(result):
        summary = "No folders checked"
    else:
        summary += _folder_reuse(result)
    if ssh_unchecked:
        summary += f" · Could not check {_n(len(skipped), 'folder')}"
    elif skipped:
        summary += f" · {_n(len(skipped), 'folder')} offline"
    if partial:
        summary += f" · {_n(len(partial), 'folder')} with unreadable entries"
    if staged:
        summary += f" · {_n(len(staged), 'folder')} skipped while working locally"
    return summary, details, bool(skipped or partial or staged or ssh_unchecked)


def _missing_originals_scan(result: dict, config: dict) -> tuple[str, list[str], bool]:
    if result.get("deferred"):
        return "Check deferred until photo transfer finishes", [], False
    if result.get("cancelled"):
        return "Check cancelled", [], False
    missing = _int(result, "missing_count")
    skipped = result.get("unchecked_folders") or []
    empty = _nothing_checked(result) and not missing
    unknown = empty and "unchecked_folders" not in result
    if empty:
        summary = "No originals checked" if skipped or unknown else "No originals to check"
    elif missing:
        summary = f"{_n(missing, 'photo')} with a missing original"
    else:
        summary = "No missing originals in checked folders" if skipped else "No missing originals"
    scope = _text(result.get("scope"))
    if scope and scope != "workspace":
        summary += f" in {scope}"
    if not _nothing_checked(result):
        summary += _folder_reuse(result)
    if skipped:
        summary += f" · {_n(len(skipped), 'folder')} unavailable"
    if result.get("stale"):
        summary += " · Result discarded because the library changed"
    incomplete = bool(skipped or unknown or result.get("stale"))
    return summary, _list_details(skipped, "Unavailable folders:"), incomplete


def _subject_analysis(result: dict, config: dict) -> tuple[str, list[str], bool]:
    photos = result.get("photos")
    requested = result.get("requested_photo_ids") or config.get("photo_ids") or []
    if not isinstance(photos, list) or not (photos or requested):
        summary, details = _messages(result, config)
        return summary, details, False
    counts = Counter(p["status"] for p in photos)
    ready = counts["analyzed"] + counts["cached"] + counts["complete"]
    total = max(len(photos), len(requested))
    parts = [f"Subject analysis available for {ready:,} of {_n(total, 'photo')}"]
    if counts["cached"]:
        parts.append(f"{counts['cached']:,} cached")
    if counts["failed"]:
        parts.append(f"{counts['failed']:,} failed")
    if counts["skipped"]:
        parts.append(f"{counts['skipped']:,} skipped")
    if counts["review"]:
        parts.append(f"{counts['review']:,} for manual review")
    if total > len(photos):
        parts.append(f"{total - len(photos):,} without results")
    details = _error_details(result)
    for status, label in (("skipped", "Skipped"), ("review", "Manual review")):
        rows = [p for p in photos if p["status"] == status]
        details += _list_details(rows, label + ":", _analysis_reason)
    return " · ".join(parts), details, ready < total


def _analysis_reason(photo: dict) -> str:
    reasons = (photo.get("analysis") or {}).get("reasons") or [photo.get("reason")]
    text = ", ".join(_humanize_key(reason, sentence_case=False) for reason in reasons if _text(reason))
    return _item_text({"photo_id": photo.get("photo_id"), "reason": text})


def _mask_coverage(result: dict) -> str:
    """Count one outcome per photo. The worklist total omits ineligible photos."""
    stage = (result.get("stages") or {}).get("extract_masks") or {}
    counts = (stage.get("outcomes") or {}).get("counts") or {}
    if not counts or not all(type(n) is int and n >= 0 for n in counts.values()):
        return ""
    total = sum(counts.values())
    masked = sum(counts.get(k, 0) for k in ("completed", "cached", "cached_offline"))
    if masked == total:
        return ""
    no_subject = sum(counts.get(k, 0) for k in (
        "detector_completed_zero_boxes", "no_qualifying_detection", "no_retained_animal",
    ))
    empty = sum(counts.get(k, 0) for k in _NO_SUBJECT_OUTCOMES)
    parts = [f"Subject masks for {masked:,} of {_n(total, 'photo')}"]
    if no_subject:
        parts.append(f"{no_subject:,} without a qualifying subject")
    if empty:
        parts.append(f"{empty:,} {_EMPTY_MASK_TEXT}")
    if other := total - masked - no_subject - empty:
        parts.append(f"{other:,} with incomplete mask analysis")
    return " · ".join(parts)


def _verify_hashes(result: dict, config: dict) -> tuple[str, list[str]]:
    checked = _int(result, "checked")
    summary = _n(checked, "file") + " checked"
    if result.get("cancelled"):
        summary += " before cancel"
    parts = []
    if _int(result, "ok"):
        parts.append(f"{_int(result, 'ok'):,} unchanged")
    if _int(result, "baselined"):
        parts.append(f"{_int(result, 'baselined'):,} newly baselined")
    problems = [
        ("modified", "modified"), ("corrupt", "corrupt"),
        ("unreadable", "unreadable"), ("missing", "missing"),
    ]
    for key, label in problems:
        if _int(result, key):
            parts.append(f"{_int(result, key):,} {label}")
    if parts:
        summary += ": " + ", ".join(parts)
    elif checked:
        summary += ", no problems found"
    return summary, []


def _card_cleanup_scan(result: dict, config: dict) -> tuple[str, list[str]]:
    if result.get("cancelled"):
        return "Scan cancelled", []
    totals = result.get("totals") or {}

    def bucket(name):
        entry = totals.get(name) or {}
        if isinstance(entry, dict):
            return _int(entry, "count"), _int(entry, "bytes")
        return (int(entry) if isinstance(entry, (int, float)) else 0), 0

    deletable, deletable_bytes = bucket("deletable")
    kept, kept_bytes = bucket("kept")
    ignored, _ = bucket("ignored")
    parts = [_n(deletable, "card file") + " safe to delete"]
    if deletable_bytes:
        parts[-1] += f" ({_human_bytes(deletable_bytes)})"
    parts.append(f"{kept:,} to keep" + (f" ({_human_bytes(kept_bytes)})" if kept_bytes else ""))
    if ignored:
        parts.append(f"{ignored:,} ignored")
    summary = ", ".join(parts)
    details = []
    if _text(result.get("source_root")):
        details.append(f"Card: {result['source_root']}")
    walk_errors = _int(result, "walk_errors")
    if walk_errors:
        details.append(_n(walk_errors, "folder") + " could not be read during the walk")
    return summary, details


def _card_cleanup_verify(result: dict, config: dict) -> tuple[str, list[str]]:
    total = _int(result, "hashes_total")
    processed = _int(result, "hashes_processed")
    verified = _int(result, "verified")
    modified = _int(result, "modified")
    corrupt = _int(result, "corrupt")
    unreadable = _int(result, "unreadable")
    if result.get("cancelled"):
        summary = f"Cancelled after {processed:,} of {_n(total, 'archive copy', 'archive copies')} checked"
    else:
        summary = f"{verified:,} of {_n(total or processed, 'archive copy', 'archive copies')} verified"
    problems = []
    if modified:
        problems.append(f"{modified:,} modified")
    if corrupt:
        problems.append(f"{corrupt:,} corrupt")
    if unreadable:
        problems.append(f"{unreadable:,} unreadable")
    if problems:
        summary += ", " + ", ".join(problems)
    details = []
    unblocked = _int(result, "unblocked_files")
    if unblocked:
        line = _n(unblocked, "card file") + " now cleared for deletion"
        if _int(result, "unblocked_bytes"):
            line += f" ({_human_bytes(result['unblocked_bytes'])})"
        details.append(line)
    if result.get("cancelled") and _int(result, "remaining"):
        details.append(_n(_int(result, "remaining"), "archive copy", "archive copies") + " not yet checked")
    return summary, details


def _card_cleanup_delete(result: dict, config: dict) -> tuple[str, list[str]]:
    deleted = _int(result, "deleted")
    skipped_list = result.get("skipped") or []
    failed_list = result.get("failed") or []
    skipped_total = _int(result, "skipped_total") if "skipped_total" in result else len(skipped_list)
    failed_total = _int(result, "failed_total") if "failed_total" in result else len(failed_list)
    summary = _n(deleted, "card file") + " deleted"
    if _int(result, "deleted_bytes"):
        summary += f" ({_human_bytes(result['deleted_bytes'])} freed)"
    if skipped_total:
        summary += f", {skipped_total:,} skipped"
    if failed_total:
        summary += f", {failed_total:,} failed"
    if result.get("cancelled"):
        summary += f", cancelled with {_int(result, 'remaining'):,} left"
    details = []
    for label, items, total in (("Failed:", failed_list, failed_total),
                                ("Skipped:", skipped_list, skipped_total)):
        if not isinstance(items, list) or not items:
            continue
        heading = label
        if total > len(items):
            heading = f"{label[:-1]} (showing {len(items):,} of {total:,}):"
        details += _list_details(items, heading)
    return summary, details


def _staging_details(result: dict) -> list[str]:
    """Where the staging folder is, and the entries that were not verified."""
    details = []
    if _text(result.get("source_root")):
        details.append(f"Staging folder: {result['source_root']}")
    if _text(result.get("inferred_destination")):
        details.append(f"Archive destination: {result['inferred_destination']}")
    size = _human_bytes(result.get("bytes")) if _int(result, "bytes") else ""
    if size:
        details.append(f"Size: {size}")
    problems = [
        d for d in (result.get("details") or [])
        if isinstance(d, dict) and d.get("status") != "verified"
    ]
    if problems:
        total = _int(result, "details_total")
        heading = "Kept:" if "deleted" in result else "Not verified:"
        if total > len(problems):
            heading = f"{heading[:-1]} ({total:,} in all):"
        details += _list_details(
            [{"path": d.get("rel_path") or d.get("path"),
              "reason": d.get("reason") or d.get("status")}
             for d in problems],
            heading,
        )
    return details


def _staging_verify(result: dict, config: dict) -> tuple[str, list[str]]:
    name = result.get("name") or "Staging folder"
    files = _int(result, "file_count")
    verified = _int(result, "verified")
    status = result.get("status")
    # "Identical" is the whole claim: each counted file was read in full and
    # so was its archive copy.
    tally = f"({verified:,} of {_n(files, 'file')} identical to the archive copy)"
    if status == "safe_to_delete" and not files:
        summary = f"{name}: no files, safe to remove"
    elif status == "safe_to_delete":
        summary = f"{name}: all {_n(files, 'file')} identical to the archive copy, safe to delete"
    elif status == "needs_import":
        summary = (
            f"{name}: {_n(_int(result, 'unaccounted'), 'file')} without an identical "
            f"archive copy, still needs importing {tally}"
        )
    elif status == "unreachable":
        summary = (
            f"{name}: {_n(_int(result, 'unreachable'), 'file')} could not be compared "
            f"because the archive is offline {tally}"
        )
    elif status == "unchecked":
        unchecked = _int(result, "unchecked")
        summary = f"{name}: {_n(unchecked, 'entry', 'entries')} could not be checked {tally}"
    else:
        summary = f"{name}: {tally[1:-1]}"
    return summary, _staging_details(result)


def _staging_delete(result: dict, config: dict) -> tuple[str, list[str]]:
    name = result.get("name") or "Staging folder"
    deleted = _int(result, "deleted")
    summary = f"{name}: {_n(deleted, 'file')} deleted after matching the archive copy"
    if _int(result, "deleted_bytes"):
        summary += f" ({_human_bytes(result['deleted_bytes'])} freed)"
    failed = _int(result, "delete_failed")
    kept = _int(result, "kept") - failed
    if failed:
        summary += f", {failed:,} could not be deleted"
    if kept:
        summary += f", {_n(kept, 'entry', 'entries')} kept"
    summary += ", folder removed" if result.get("folder_removed") else ", folder kept"
    return summary, _staging_details(result)


def _sync(result: dict, config: dict) -> tuple[str, list[str]]:
    synced = _int(result, "synced")
    failed = _int(result, "failed")
    summary = _n(synced, "photo") + " synced"
    if failed:
        summary += f", {failed:,} failed"
    return summary, _list_details(result.get("failures"), "Failed:")


def _publish_site(result: dict, config: dict) -> tuple[str, list[str]]:
    images = _int(result, "exported_images")
    total = _int(result, "photo_count")
    if not result.get("data_files"):
        # The folder's files are replaced only at the very end, so without
        # data files nothing in it changed, whatever was exported to staging.
        summary = f"0 of {_n(total, 'photo')} published" if total else "Nothing published"
        if errors := _message_count(result):
            summary += f", {_n(errors, 'error')}"
        return summary, _error_details(result)
    pages = [p for p in result.get("pages") or [] if str(p).endswith(".html")]
    summary = f"{images:,} of {_n(total, 'photo')}" if total > images else _n(images, "image")
    if pages:
        summary += f" and {_n(len(pages), 'page')}"
    summary += " published"
    target = _text(result.get("index_file")) or _text(result.get("destination"))
    if target:
        summary += f" to {target}"
    if reused := _int(result, "reused_images"):
        summary += f", {images - reused:,} newly rendered and {reused:,} unchanged"
    if errors := _message_count(result):
        summary += f", {_n(errors, 'error')}"
    clause, camera_jpegs = _camera_jpegs(result)
    details = _error_details(result) + camera_jpegs
    if updated := _list_details(result.get("updated_photos"), "Changed while publishing, so prepared again:"):
        details += updated
    if unsaved := _int(result, "unsaved_images"):
        details.append(f"Vireo could not keep {_n(unsaved, 'finished JPEG')}, so the next publish renders "
                       f"{'it' if unsaved == 1 else 'them'} again. Check the free space on the drive.")
    return summary + clause, details


def _export_site(result: dict, config: dict) -> tuple[str, list[str]]:
    summary = (
        f"{_int(result, 'exported_images'):,} of {_int(result, 'photo_count'):,} photos "
        f"exported with {_n(_int(result, 'album_count'), 'album')} and life list"
    )
    if errors := _message_count(result):
        summary += f" — incomplete: {_n(errors, 'error')}"
    clause, camera_jpegs = _camera_jpegs(result)
    details = [f"Export folder: {result['destination']}"] if _text(result.get("destination")) else []
    return summary + clause, details + _error_details(result) + camera_jpegs


def _duplicate_scan(result: dict, config: dict) -> tuple[str, list[str]]:
    proposals = result.get("proposals")
    if not isinstance(proposals, list):
        return _messages(result, config)
    same_shot = result.get("same_shot_groups")
    same_shot = [g for g in same_shot if isinstance(g, dict)] if isinstance(same_shot, list) else []
    differing = sum(1 for g in same_shot if g.get("images_and_times_differ"))
    likely = len(same_shot) - differing
    if not proposals and not same_shot:
        return "No duplicates found", []
    if proposals:
        resolved = sum(1 for p in proposals if isinstance(p, dict) and p.get("status") == "resolved")
        summary = _n(len(proposals), "duplicate group") + " found"
        if resolved:
            summary += f", {resolved:,} resolved"
    else:
        summary = "No exact duplicates found"
    if likely:
        summary += f"; {_n(likely, 'possible same-shot group')}"
    details = []
    if differing:
        verbs = ("shares", "differs") if differing == 1 else ("share", "differ")
        label = "more same-shot group" if likely else "same-shot group"
        details.append(_n(differing, label) + f" {verbs[0]} a shutter count "
                       f"but {verbs[1]} in image and capture time")
    return summary, details


def _move(result: dict, config: dict) -> tuple[str, list[str]]:
    moved = _int(result, "moved")
    in_place = _int(result, "already_in_place")
    if in_place and not moved:
        # Nothing needed moving; "0 photos moved" would read as a failure.
        summary = _n(in_place, "photo") + " already in the destination"
    else:
        summary = _n(moved, "photo") + " moved"
        if in_place:
            summary += f", {in_place:,} already in the destination"
    if errors := _message_count(result):
        summary += f", {_n(errors, 'error')}"
    return summary, _error_details(result)


def _pipeline(result: dict, config: dict) -> tuple[str, list[str], bool]:
    # ``notes`` are the entries of ``errors`` that explain a benign skip
    # (no detections to mask, an optional download that failed). List them
    # as notes, not errors, so a green run's details don't claim it erred.
    notes = result.get("notes")
    errors = result.get("errors")
    if isinstance(notes, list) and notes and isinstance(errors, list):
        result = {**result, "errors": [e for e in errors if e not in notes]}
    summary, details = _messages(result, config)
    if notice := _text(result.get("person_vehicle_only_notice")):
        details.append(notice)
    masks = _mask_coverage(result)
    faint = ((result.get("stages") or {}).get("classify") or {}).get("faint_notice")
    if _text(faint):
        details = [faint, *details]
    outcomes = ((result.get("stages") or {}).get("extract_masks") or {}).get("outcomes") or {}
    samples = outcomes.get("samples") or {}
    counts = outcomes.get("counts") or {}
    photo_ids = [
        sample["photo_id"] for key in _NO_SUBJECT_OUTCOMES
        if isinstance(samples.get(key), list)
        for sample in samples[key] if isinstance(sample, dict) and "photo_id" in sample
    ]
    if photo_ids:
        details = details + _empty_mask_details(photo_ids, sum(_int(counts, key) for key in _NO_SUBJECT_OUTCOMES))
    return masks or summary, details, bool(masks)


_COVERAGE_DESCRIBERS = {
    "pipeline": _pipeline,
    "new_images_walk": _new_images_walk,
    "missing_originals_scan": _missing_originals_scan,
    "analyze-subjects": _subject_analysis,
    "analysis-retry": _subject_analysis,
}


_DESCRIBERS: dict[str, Callable[[dict, dict], tuple[str, list[str]]]] = {
    "retained-cache-cleanup": _retained_cache,
    "retained-cache-maintenance": _retained_cache,
    "batch-delete": _batch_delete,
    "thumbnails": _thumbnails,
    "previews": _previews,
    "classify": _classify,
    "export": _export,
    "panorama": _panorama,
    "hdr": _hdr,
    "focus-stack": _focus_stack,
    "cull": _cull,
    "regroup": _regroup,
    "sharpness": _sharpness,
    "prepare-full-resolution": _prepare_full_resolution,
    "release-local-originals": _release_local_originals,
    "verify-models": _verify_models,
    "fetch-labels": _fetch_labels,
    "label-list-species-ids": _label_list_species_ids,
    "extract-masks": _extract_masks,
    "ingest": _ingest,
    "import": _import_photos,
    "import-in-place": _import_photos,
    "import-parts": _import_parts,
    "metadata-repair": _scan,
    "exif_search_backfill": _exif_search,
    "visual-index": _visual_index,
    "subject-search": _subject_search,
    "edit-suggestions": _edit_suggestions,
    "prepare-inat": _prepare_inat,
    "prepare-highlights": _prepare_highlights,
    "prepare-export": _prepare_export,
    "inat-export": _inat_export,
    "offline-cache": _offline_cache,
    "working_copy_backfill": _working_copies,
    "archive-analysis": _archive_analysis,
    "work-locally-stage": _local_stage,
    "work-locally-folder-stage": _local_stage,
    "work-locally-discard": _local_discard,
    "work-locally-folder-discard": _local_discard,
    "video-scan": _video_scan,
    "video-analysis": _video_analysis,
    "video-proxy": _video_proxy,
    "video-frame": _video_frame,
    "representatives": _representatives,
    "website-updates": _website_updates,
    "download-model": _download,
    "capture-time": _capture_time,
    "publish-site": _publish_site,
    "export-site": _export_site,
    "duplicate-scan": _duplicate_scan,
    "move-folder": _move,
    "move-photos": _move,
    "download-taxonomy": _download_taxonomy,
    "load-taxonomy": _load_taxonomy,
    "download-megadetector": _download_megadetector,
    "precompute-embeddings": _precompute_embeddings,
    "scan": _scan,
    "sync": _sync,
    "verify-hashes": _verify_hashes,
    "card-cleanup-scan": _card_cleanup_scan,
    "staging-verify": _staging_verify,
    "staging-delete": _staging_delete,
    "card-cleanup-verify": _card_cleanup_verify,
    "card-cleanup-delete": _card_cleanup_delete,
    "work-locally-sync": _work_locally_sync,
    "work-locally-folder-sync": _work_locally_sync,
}


def describe_result(job_type: str, result: Any, config: dict | None = None) -> dict:
    """Return ``{"summary": str, "details": [str], "error": str | None}``.

    ``summary`` is one sentence suitable for a list row; ``details`` are
    extra lines for the detail panel (failed files, error messages, paths).
    ``error`` carries the job's fatal error text when the result has one.
    All three are empty/None when there is nothing to say.
    ``coverage_incomplete`` flags gaps independently of the runner's verdict.
    """
    config = config or {}
    if not isinstance(result, dict):
        return {"summary": "", "details": [], "error": None}

    incomplete = False
    error = result.get("error")
    failure = error_text(error) if error else None

    explicit = result.get("summary")
    payload = {k: v for k, v in result.items() if k != "error"}
    authored = isinstance(explicit, str) and bool(explicit.strip())
    if failure and payload.keys() <= _BOOKKEEPING and not authored:
        # ``{"error": ...}`` alone (or only bookkeeping such as the
        # startup sweep's ``interrupted`` stamp): nothing happened worth
        # describing, and running a describer over it would invent "0
        # photos classified" or "Download complete" next to the failure.
        summary, details = "", []
    else:
        describer = _DESCRIBERS.get(job_type)
        if describer is None and job_type.startswith("download-"):
            describer = _download
        if describer is None:
            describer = _messages
        try:
            if coverage := _COVERAGE_DESCRIBERS.get(job_type):
                summary, details, incomplete = coverage(payload, config)
            else:
                summary, details = describer(payload, config)
        except Exception:  # broad: a describer bug must not hide the job's result; the generic summary is used
            log.warning("Job summary describer for %s failed; using the generic summary", job_type, exc_info=True)
            summary, details = _messages(payload, config)
        if authored:
            # The job wrote its own sentence; keep it, but still surface the
            # describer's detail lines (error lists and the like) from the
            # rest of the payload.
            summary = explicit.strip()

    summary = _text(summary)
    details = [line for line in details if isinstance(line, str) and line.strip()]
    partial = result.get("partial_failure")
    if failure and not authored and summary and partial:
        # The run finished its work but some items failed: the counts are
        # the answer ("412 photos imported"), with how many failed beside
        # them and the first error leading the details.
        try:
            failed_count = int(partial)
        except (TypeError, ValueError):
            failed_count = 0
        # Describers that already count failures ("5 moved, 2 errors")
        # say it themselves; don't repeat it.
        if failed_count > 0 and not _MENTIONS_FAILURE.search(summary):
            summary = f"{summary} · {_n(failed_count, 'error')}"
        if failure not in details:
            details.insert(0, failure)
    elif failure and not authored:
        # A failed job leads with why it failed. Whatever partial progress
        # the result records ("344 of 548 photos classified") stays
        # visible as the first detail line rather than competing with the
        # error for the one-line summary.
        if summary and summary != failure and summary + ":" not in details:
            details.insert(0, summary)
        summary = failure
    # A single failure often supplies both the headline and the error sample.
    if failure and failure in summary and details[:2] == ["1 error:", failure]:
        details = details[2:]
    return {
        "summary": summary or "", "details": details, "error": failure,
        "coverage_incomplete": incomplete,
    }
