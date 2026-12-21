"""Search visible camera frames for suggestions. Only reviewer confirmation can save one."""
from __future__ import annotations

from typing import TYPE_CHECKING

from clipped_subjects import iou
from detection_id import detection_prompt_runtime
from services.subject_frames import render_subject_frame
from subject_tracking import raster, track
from subjects import REVIEWER_MODEL, retained, reviewer_revision, search_state

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    import numpy as np
    from db import Database
    from services.service_types import JobDict, JsonDict

NEIGHBORS_PER_SIDE = 12


def _neighbors(db: Database, origin: int, following: bool) -> Iterator[int]:
    current = origin
    for _ in range(NEIGHBORS_PER_SIDE):
        neighbor = db.subjects.burst_neighbor(current, following=following)
        if neighbor is None or db.subjects.visible_inspection_source(db.require_workspace_id(), neighbor) is None:
            break
        yield neighbor
        current = neighbor


def _box(row: JsonDict) -> dict[str, float]:
    return {k: row["box_" + k] for k in "xywh"}


def _source(db: Database, photo_id: int, region: JsonDict) -> tuple[np.ndarray, dict[str, float]]:
    from masking import require_aligned_detector_prompt

    image, _ = render_subject_frame(db, photo_id, 640)
    with image:
        require_aligned_detector_prompt(image, detection_prompt_runtime(region), detector_model=region["detector_model"])
        return raster(image), _box(region)


def _proposals(db: Database, photo_id: int, identity: str, candidates: list[tuple[str, dict]]) -> list[JsonDict]:
    with db.transaction(join=True):
        db.hold_read_snapshot()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if photo is None:
            raise ValueError("Photo is no longer in this workspace.")
        state = search_state(db, photo_id)
        excluded = [_box(d) for d in retained(db, photo_id)]
        excluded.extend(_box(dict(d)) for d in db.subjects.rejected_regions(photo_id))
    proposals = []
    for method, box in candidates:
        if any(iou(box, other) >= .45 for other in excluded):
            continue
        proposals.append(dict(photo_id=photo_id, filename=photo["filename"], frame_id=identity,
                              subject_state=state, box=box, method=method))
        excluded.append(box)
        if len(proposals) == 4:
            break
    return proposals


def _result(proposals: list[JsonDict], checked: int, skipped: list[JsonDict]) -> JsonDict:
    regions = "region" if len(proposals) == 1 else "regions"
    photos = "photo" if checked == 1 else "photos"
    summary = f"{len(proposals)} proposed {regions}, {checked} {photos} checked"
    if skipped:
        summary += f", {len(skipped)} unavailable"
    return dict(proposals=proposals, checked=checked, skipped=skipped, summary=summary)


def _selected(db: Database, photo_id: int, options: JsonDict) -> JsonDict:
    subjects = retained(db, photo_id)
    if (not subjects or subjects[0]["id"] != options["detection_id"]
            or (subjects[0]["detector_model"] == REVIEWER_MODEL
                and reviewer_revision(subjects[0]) != options.get("revision"))):
        raise ValueError("The selected subject changed. Refresh the photo and try again.")
    return subjects[0]


def _burst(db: Database, photo_id: int, options: JsonDict, report: Callable[[str, int, int], None],
           checkpoint: Callable[[], None]) -> JsonDict:
    seed = _selected(db, photo_id, options)
    neighbors = [pid for following in (False, True) for pid in _neighbors(db, photo_id, following)]
    phase = "Matching the selected animal in nearby photos"
    report(phase, 0, len(neighbors))
    if not neighbors:
        return _result([], 0, [])
    source, box = _source(db, photo_id, seed)
    proposals, skipped = [], []
    for index, pid in enumerate(neighbors):
        checkpoint()
        try:
            image, identity = render_subject_frame(db, pid, 640)
            with image:
                match = track(source, raster(image), box)
            if match:
                proposals.extend(_proposals(db, pid, identity, [("burst", match)]))
        except (ValueError, OSError) as error:
            skipped.append({"photo_id": pid, "reason": str(error)})
        report(phase, index + 1, len(neighbors))
    _selected(db, photo_id, options)
    return _result(proposals, len(neighbors) - len(skipped), skipped)


def _nearby(db: Database, photo_id: int, target: np.ndarray,
            checkpoint: Callable[[], None]) -> list[tuple[str, dict]]:
    matches = []
    for following in (False, True):
        for neighbor in _neighbors(db, photo_id, following):
            checkpoint()
            regions = retained(db, neighbor)
            if not regions:
                continue
            region = regions[0]
            if region["detector_model"] != REVIEWER_MODEL and region["detector_confidence"] < .5:
                continue
            try:
                source, box = _source(db, neighbor, region)
            except (ValueError, OSError):
                # A stale or offline anchor cannot justify a box. Search the current frame independently.
                break
            match = track(source, target, box)
            if match:
                matches.append(("burst", match))
            break
    return matches


def search(db: Database, options: JsonDict, job: JobDict,
           checkpoint: Callable[[], None], cancelled: Callable[[], bool],
           on_progress: Callable[[JsonDict], None] | None = None) -> JsonDict:
    photo_id = options["photo_id"]
    checkpoint()
    if db.photos.get(photo_id, verify_workspace=True) is None:
        raise ValueError("Photo is no longer visible in this workspace.")
    progress = job["progress"]

    def report(phase: str, current: int, total: int) -> None:
        progress.update(phase=phase, current=current, total=total)
        if on_progress:
            on_progress({"phase": phase, "current": current, "total": total})

    if options["mode"] == "burst":
        return _burst(db, photo_id, options, report, checkpoint)
    from classify_job.label_loading import _select_labels
    from subject_discovery import DiscoveryUnavailable, discover

    report("Checking nearby subjects", 0, 1)
    warning = None
    image, identity = render_subject_frame(db, photo_id, 1024)
    with image:
        candidates = _nearby(db, photo_id, raster(image), checkpoint)
        checkpoint()
        progress.update(phase="Searching for animal regions with SAM 2 and BioCLIP")
        variant = db.effective_config().get("pipeline", {}).get("sam2_variant") or "sam2-small"
        labels, _, _ = _select_labels(None, None, db)
        try:
            boxes = discover(image, identity, db.subjects.focus_point(photo_id), variant,
                             checkpoint, cancelled, labels, report)
            candidates.extend(("discovery", box) for box in boxes)
        except DiscoveryUnavailable as error:
            if not candidates:
                raise
            warning = str(error)
    report("Search complete", 1, 1)
    result = _result(_proposals(db, photo_id, identity, candidates), 1, [])
    if warning:
        result["warning"] = warning
    return result
