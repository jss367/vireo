"""Make a second, local detector pass before classification chooses its crops."""

from __future__ import annotations

import hashlib
import os
from typing import TYPE_CHECKING

from neighbor_search import BASE, MODEL, search_windows
from retained_regions import clears_floor
from services import detection_store
from species_memberships import detector_covers_frame

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from classify_job.classify_types import DetectionMap, PhotoRecord
    from db import Database
    from focus_point import FocusArea


def _available(db: Database, pid: int, floor: float) -> bool:
    """Leave manual decisions and newly localized subjects alone."""
    if db.subjects.choice(pid) or db.subjects.rejected_regions(pid):
        return False
    if any(db.model_runs.detector_run_is_pinned(pid, model) for model in (BASE, MODEL)):
        return False
    if not db.photos.filter_out_wildlife_excluded([pid]):
        return False
    return not any(
        row["detector_model"] not in ("full-image", MODEL) and not detector_covers_frame(row)
        for row in detection_store.get_detections(db, pid, floor)
    )


def _retry(
    db: Database, photo: PhotoRecord, path: str, predicted: FocusArea, floor: float,
    detections: DetectionMap, stop: Callable[[], bool],
) -> bool:
    from classify_job.candidate_subjects import score_kept_region
    from detector import detect_near_neighbors

    pid = photo["id"]
    base = db.model_runs.detector_run_identity(pid, BASE)
    if not base or not _available(db, pid, floor) or db.model_runs.blank_frame_ids([pid]):
        return False
    # The window changes what the model sees. Keep these results separate
    # from the portable, photo-only MegaDetector artifact, including misses.
    runtime = hashlib.sha256(f"neighbor-v1:{base['runtime_fingerprint']}".encode()).hexdigest()
    identity = (base["input_fingerprint"], photo["file_size"], photo["file_mtime"], predicted)
    source = hashlib.sha256(repr(identity).encode()).hexdigest()
    prior = db.model_runs.detector_run_identity(pid, MODEL)
    if prior and tuple(prior) == (runtime, source) and db.model_runs.detector_run_box_count(pid, MODEL) == 0:
        return False
    if stop():
        return False
    found = detect_near_neighbors(path, predicted)
    if found is None or stop():
        return False
    with db.transaction(immediate=True):
        current = db.photos.get(pid)
        if (not current or any(current[k] != photo[k] for k in ("filename", "folder_id", "file_mtime", "file_size"))
                or db.model_runs.detector_run_identity(pid, BASE) != base
                or db.model_runs.detector_run_identity(pid, MODEL) != prior or not _available(db, pid, floor)):
            return False
        ids = detection_store.write_detection_batch(
            db, pid, MODEL, found, runtime_fingerprint=runtime, input_fingerprint=source,
        )
    if not found or not ids or not clears_floor(found[0], floor):
        return False
    region = found[0]
    detections[pid].append({
        "id": ids[0], "category": "animal", "confidence": region["confidence"], "detector_model": MODEL,
        **{f"box_{k}": region["box"][k] for k in "xywh"},
    })
    score_kept_region(db, pid, ids[0], floor, stop)
    return True


def carry_protected(db: Database, photo_ids: Iterable[int], detections: DetectionMap) -> None:
    """Hand classification the neighbor boxes a manual decision keeps.

    A fresh detector pass cannot reproduce a neighbor crop, and the purge
    keeps one the user decided on. Classify that box rather than the frame.
    """
    from classify_job.detection import _stored_detection_list

    for pid in detection_store.get_detections_for_photos(db, list(photo_ids), None, MODEL):
        if not (db.subjects.choice(pid) or db.subjects.rejected_regions(pid)
                or db.model_runs.detector_run_is_pinned(pid, MODEL)):
            continue
        current = detections.setdefault(pid, [])
        known = {d["id"] for d in current}
        current.extend(
            d for d in _stored_detection_list(db, pid)
            if d["detector_model"] == MODEL and d["id"] not in known
        )


def search_neighbors(
    db: Database, photos: Sequence[PhotoRecord], folders: dict[int, str], detections: DetectionMap,
    floor: float, max_gap: float, stop: Callable[[], bool],
) -> set[int]:
    """Use only the initial detections as evidence, never chain rescues."""
    recovered = set()
    for photo, predicted in list(search_windows(photos, detections, floor, max_gap)):
        if stop():
            break
        folder = folders.get(photo["folder_id"])
        if folder and _retry(db, photo, os.path.join(folder, photo["filename"]), predicted, floor, detections, stop):
            recovered.add(photo["id"])
    return recovered
