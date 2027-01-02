"""Giving an edited JPEG its own photo again after pairing folded it into its RAW.

Pairing leaves an editor's export separate (``scanner.companions``), but a
RAW can already hold one as its companion, and the library then shows an
unedited render of the RAW in place of the finished photo. ``separate``
undoes that for the photos the caller names. It never looks for pairs by
itself: many libraries hold years of exports paired this way on purpose.

The JPEG takes over what was decided about the finished photo: the pick, the
highlights and their comparisons, and the boxes measured on the JPEG's frame.
Keywords, rating and location are copied, so both photos keep them. Vireo
edits, albums, iNaturalist submissions and publishing history stay with the
RAW.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import representative_feedback
import subjects
from canonical_schema import EXIF_SUMMARY_COLUMNS
from detection_id import COMPANION_FRAME_RUNTIME
from edited_jpeg import is_edited_export
from metadata import exif_summary_columns, extract_metadata
from pipeline_locks import acquire_photo_mask
from preview_cache import purge_cached_files_for_recycled_id
from scanner.companions import (
    _defer_primary_display_cache_invalidation,
    _run_post_commit_fs_actions,
    rekey_detections,
)
from scanner.exif_fields import _extract_dimensions, _extract_timestamp

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Callable

    from db import Database

log = logging.getLogger(__name__)


class NotSeparable(Exception):
    """This photo's companion cannot become its own photo; says why."""


@dataclass(frozen=True)
class SeparationResult:
    """``separated`` maps RAW ids to new JPEG photo ids; ``skipped``, ids to reasons."""

    separated: dict[int, int]
    skipped: dict[int, str]
    # False when website choices could not be saved or some matches were ambiguous.
    choices_saved: bool


def separate(
    db: Database, photo_ids: list[int], *, vireo_dir: str, thumb_cache_dir: str,
) -> SeparationResult:
    """Split the edited JPEG companion off each photo in ``photo_ids``."""
    separated: dict[int, int] = {}
    skipped: dict[int, str] = {}
    names: dict[str, list[int]] = {}
    companions: dict[int, tuple[sqlite3.Row, Path]] = {}
    for photo_id in dict.fromkeys(photo_ids):
        try:
            companions[photo_id] = _companion_file(db, photo_id)
        except NotSeparable as exc:
            skipped[photo_id] = str(exc)
    metadata = extract_metadata([str(path) for _, path in companions.values()])
    for photo_id, (raw, path) in companions.items():
        file_meta = metadata.get(str(path))
        try:
            if not file_meta:
                raise NotSeparable(f"{path.name} could not be read")
            if not is_edited_export(file_meta):
                raise NotSeparable(f"{path.name} was not exported by a photo editor")
            jpeg_id = _separate_one(
                db, raw, path, file_meta, vireo_dir=vireo_dir, thumb_cache_dir=thumb_cache_dir,
            )
        except NotSeparable as exc:
            skipped[photo_id] = str(exc)
            continue
        separated[photo_id] = jpeg_id
        names.setdefault(path.name, []).append(jpeg_id)
    return SeparationResult(separated, skipped, _repoint_choices(db, names))


def _companion_file(db: Database, photo_id: int) -> tuple[sqlite3.Row, Path]:
    """The RAW row and the path of its companion on disk."""
    raw = db.photos.get(photo_id, verify_workspace=True)
    if raw is None:
        raise NotSeparable("Photo not found")
    name = raw["companion_path"]
    if not name:
        raise NotSeparable("This photo has no paired JPEG")
    folder = db.folders.get(raw["folder_id"])
    path = Path(folder["path"]) / name
    return raw, path


def _separate_one(
    db: Database, raw: sqlite3.Row, path: Path, file_meta: dict[str, Any],
    *, vireo_dir: str, thumb_cache_dir: str,
) -> int:
    raw_id = raw["id"]
    try:
        stat = path.stat()
    except OSError as exc:
        raise NotSeparable(f"{path.name} could not be read") from exc
    with acquire_photo_mask(raw_id), db.transaction(immediate=True):
        known = db.companion_pairing.owner_of(raw["folder_id"], path.name)
        if known is None or known["owner_id"] != raw_id:
            raise NotSeparable(f"{path.name} is no longer paired with this photo")
        # The stored hash describes the file only while its size and time
        # match. Without a hash or time, the next scan reads it again.
        same_file = (known["file_size"], known["file_mtime"]) == (stat.st_size, stat.st_mtime)
        jpeg_id, inserted = db.photos.add(
            raw["folder_id"], path.name, path.suffix.lower(), stat.st_size,
            stat.st_mtime if same_file else None,
            file_hash=known["file_hash"] if same_file else None,
        )
        if not inserted:
            raise NotSeparable(f"{path.name} is already a photo of its own")
        db.companion_pairing.release_companion(raw_id)
        _write_file_columns(db, jpeg_id, raw, file_meta)
        _carry_decisions(db, raw_id, jpeg_id)
        # The boxes keep their unverified-frame marker: the stored rows do not
        # prove which file they were measured on. The JPEG has no detector run
        # of its own yet, so Process measures it again and clears the marker.
        rekey_detections(db, [
            det for det in db.companion_pairing.detections_of(raw_id)
            if det["runtime_fingerprint"] == COMPANION_FRAME_RUNTIME
        ], jpeg_id)
        subjects.sync_primary(db, raw_id)
    purge_cached_files_for_recycled_id(
        thumb_cache_dir, jpeg_id, vireo_dir=vireo_dir, db=db, file_mtime=stat.st_mtime,
    )
    # The RAW's display render may have been made from the JPEG.
    actions: list[Callable[[], None]] = []
    _defer_primary_display_cache_invalidation(
        actions, {"id": raw_id}, vireo_dir, thumb_cache_dir,
    )
    _run_post_commit_fs_actions(actions)
    return jpeg_id


def _write_file_columns(
    db: Database, jpeg_id: int, raw: sqlite3.Row, file_meta: dict[str, Any],
) -> None:
    """Fill the new row from the JPEG's metadata, and its location from the RAW."""
    exif = file_meta.get("EXIF", {})
    width, height = _extract_dimensions(exif, file_meta.get("File", {}), extension=".jpg")
    summary = exif_summary_columns(file_meta)
    columns = {
        "timestamp": _extract_timestamp(exif) or raw["timestamp"],
        "width": width,
        "height": height,
        "latitude": raw["latitude"],
        "longitude": raw["longitude"],
        "exif_data": json.dumps(file_meta),
        **{column: summary.get(column) for column in EXIF_SUMMARY_COLUMNS},
    }
    db.scanning.update_photo(
        jpeg_id, [f"{column}=?" for column in columns], list(columns.values()),
    )


def _carry_decisions(db: Database, raw_id: int, jpeg_id: int) -> None:
    db.photo_visibility.remap({raw_id: jpeg_id})
    db.keyword_provenance.carry_companion_keywords(raw_id, jpeg_id)
    db.photo_keywords.copy_embedded_offered_keys(raw_id, jpeg_id)
    db.species_choices.move_photo(raw_id, jpeg_id)
    raw = db.photos.get(raw_id)
    db.photo_review.set_rating(jpeg_id, raw["rating"] or 0, verify_workspace=False)
    if raw["flag"] == "flagged":
        db.photo_review.transfer_flag_for_merge(raw_id, jpeg_id, "flagged")
        db.photo_review.set_flag(raw_id, "none", verify_workspace=False)


def _repoint_choices(db: Database, names: dict[str, list[int]]) -> bool:
    """Point website choices that name a merged-away JPEG at its new photo.

    The choices file is outside the catalog, so a busy or unreadable file
    leaves the catalog's separation in place and is reported to the caller.
    Missing IDs with multiple filename matches are left unresolved.
    """
    path = representative_feedback.location(db._db_path, db.catalog_key)
    if not names or not os.path.exists(path):
        return True
    all_resolved = True
    try:
        with representative_feedback.edit(path) as data:
            for record in (*data.get("published", ()), *data["choices"]):
                jpeg_ids = names.get(record.get("filename"))
                if not jpeg_ids or db.photos.get(record["preferred"]) is not None:
                    continue
                if len(jpeg_ids) == 1:
                    record["preferred"] = jpeg_ids[0]
                else:
                    all_resolved = False
    except (OSError, ValueError):
        log.exception("Could not update the website's species choices")
        return False
    return all_resolved
