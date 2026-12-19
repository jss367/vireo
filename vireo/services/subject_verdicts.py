"""The reviewer's verdict on a detector region: not an animal, an animal after all, or none.

A detector proposes boxes and a classifier ranks species inside every one of
them, so a stump or a pine branch can carry a strong "Mule Deer" with no
animal in it. ``reject_region`` records that the user looked and saw no
animal: it writes ``detections.subject_verdict = 'not_animal'``, a
catalog-wide fact about the pixels (a stump is a stump in every workspace),
and from then on the region is not retained anywhere. Every reader that
applies the detector-confidence floor also requires a NULL verdict, so the
box and its predictions leave Review, species evidence, encounter species
labels and primary-subject selection together, and the photo's next box
becomes its primary. Nothing is deleted: the predictions, masks and review
rows stay, so restoring the region (``verdict=None``) brings them back
without reclassifying, and the verdict is one Undo step.

Only the detector's own rerun can retire the row, and the content-addressed
upsert never writes this column, so a rerun that finds the same box keeps
the verdict. Changing the verdict also refreshes the photo's evidence in the
pipeline results cache (``pipeline.refresh_cache_predictions_for_photos``),
which recomputes its encounter's species label from the remaining regions
and touches no other photo.

The opposite mistake has the opposite verdict. MegaDetector labels some
animals "person" or "vehicle", and a photo whose retained regions all carry
those labels has no subject. ``verdict='animal'`` on such a region keeps it
as an animal subject on the reviewer's word: a promoted row in
``subject_candidates`` under ``REVIEWER_CHECK``, exactly what a classifier's
keep writes (``classify_job.candidate_subjects``), so the region reads
``animal`` for every reader, keeps the detector's own label beside it, and
survives a re-detect. It has no species, mask or quality until a Process run
reaches the photo. ``verdict=None`` takes either verdict back.

A region has one verdict at a time. ``not_animal`` on a region the reviewer
kept withdraws the keep, so Undo and Redo replay a single value.

Withdrawing a keep is the one verdict change that deletes. A kept region a
Process run has classified carries species predictions; once nothing keeps
it, it is a person or vehicle region again, and prediction readers do not
select by category, so those predictions would still be shown as evidence.
The ones nobody reviewed are deleted with the region's classifier runs
(``db.predictions.discard_unreviewed``); a prediction with a review decision
stays. Keeping the region again, by hand or through Undo or Redo, does not
bring them back: a Process run identifies it again. The response, and the
Undo or Redo that withdrew the keep, say so (``removed_predictions_notice``).
"""

from __future__ import annotations

import json
import os
from contextlib import contextmanager
from typing import TYPE_CHECKING

import config as cfg
from config import config_value
from pipeline_locks import acquire_photo_mask
from subjects import sync_primary

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Iterator, Mapping, Sequence

    from db import Database
    from services.service_types import JsonDict

NOT_ANIMAL = "not_animal"
ANIMAL = "animal"
VERDICTS = frozenset({NOT_ANIMAL, ANIMAL})
DETECTOR_MODEL = "megadetector-v6"
ACTION_TYPE = "subject_verdict"
ANALYSIS_BUSY_MESSAGE = "Subject analysis is running for this photo. Try again when it finishes."
SOURCE_MAX_LENGTH = 80
REASON_MAX_LENGTH = 300


class SubjectVerdictError(ValueError):
    """A verdict the route must refuse, with the status it answers with."""

    def __init__(self, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.status = status


def validate_verdict(value: object) -> str | None:
    """The verdict a request body carries: ``'not_animal'``, ``'animal'`` or None."""
    if value is None:
        return None
    if not isinstance(value, str) or value not in VERDICTS:
        raise SubjectVerdictError("verdict must be 'not_animal', 'animal' or null")
    return value


def validate_provenance(body: JsonDict) -> tuple[str | None, str | None]:
    """Optional ``source`` (who decided) and ``reason`` (why), bounded."""
    values: list[str | None] = []
    for key, limit in (("source", SOURCE_MAX_LENGTH), ("reason", REASON_MAX_LENGTH)):
        value = body.get(key)
        if value is None:
            values.append(None)
            continue
        if not isinstance(value, str) or not value.strip() or len(value) > limit:
            raise SubjectVerdictError(f"{key} must be a non-empty string of at most {limit} characters")
        values.append(value.strip())
    return values[0], values[1]


def _description(
    verdict: str | None, previous: str | None, source: str | None, reason: str | None,
) -> str:
    if verdict == ANIMAL:
        text = "Kept a person/vehicle region as an animal subject"
    elif verdict == NOT_ANIMAL:
        text = "Rejected region as not an animal"
    elif previous == ANIMAL:
        text = "Returned region to the detector's label"
    else:
        text = "Restored region as a subject"
    if source and reason:
        return f"{text} — {source}: {reason}"
    if source:
        return f"{text} — by {source}"
    if reason:
        return f"{text} — {reason}"
    return text


def removed_predictions_notice(count: int) -> str | None:
    """What the user is told when withdrawing a keep deleted predictions."""
    if count <= 0:
        return None
    return (
        f"Removed {count:,} unreviewed species prediction{'' if count == 1 else 's'} from "
        "this region, which is no longer an animal subject. Keeping it as an animal again "
        "does not bring them back: run Process to identify it."
    )


def _state(detection_id: int, verdict: str | None) -> str:
    return json.dumps({"detection_id": detection_id, "verdict": verdict}, sort_keys=True)


@contextmanager
def _photo_free_of_analysis(photo_id: int) -> Iterator[None]:
    """Hold the photo's mask lock for a verdict write, or refuse at once (409).

    Subject analysis (``subjects.analyze_photo``, the features stage, the
    analysis retry) holds this lock across its own read-then-write of the
    photo's primary state, so a verdict written meanwhile could be projected
    over by a primary computed from the catalog as it stood before. Every
    verdict write therefore takes the lock too, and never waits for it: the
    analysis side takes the photo lock first and SQLite's writer lock second,
    while a verdict writer already holds the writer lock (``/api/undo`` and
    ``/api/redo`` replay under ``under_prediction_decision_lock``;
    ``set_subject_verdict`` opens its immediate transaction first), so
    blocking here would be the lock-order inversion that stalls both sides
    until the busy timeout. A held lock is a 409 the caller's transaction
    rolls back on, as ``PUT /api/photos/<id>/primary-subject`` answers.
    """
    lock = acquire_photo_mask(photo_id)
    if not lock.acquire(blocking=False):
        raise SubjectVerdictError(ANALYSIS_BUSY_MESSAGE, 409)
    try:
        yield
    finally:
        lock.release()


def _apply(db: Database, photo_id: int, detection_id: int, verdict: str | None) -> int:
    """Write the verdict and re-project the photo's primary subject (no commit).

    ``animal`` is the reviewer's keep in ``subject_candidates``; every other
    verdict withdraws that keep, and only ``not_animal`` is stored on the
    detection row. Returns how many unreviewed predictions were deleted
    because the withdrawal left the region a person or vehicle region.
    """
    removed = 0
    with _photo_free_of_analysis(photo_id):
        db.detections.set_subject_verdict(detection_id, NOT_ANIMAL if verdict == NOT_ANIMAL else None)
        if verdict == ANIMAL:
            db.candidate_subjects.keep_by_reviewer(detection_id)
        elif db.candidate_subjects.withdraw_reviewer(detection_id):
            removed = db.predictions.discard_unreviewed(detection_id)
        sync_primary(db, photo_id)
    return removed


def _require_keepable(db: Database, row: sqlite3.Row) -> None:
    """Refuse ``animal`` on a region that keeping would not turn into a subject."""
    if row["category"] == "animal":
        raise SubjectVerdictError("This region is already an animal subject")
    if row["detector_model"] != DETECTOR_MODEL:
        raise SubjectVerdictError("Only a detector's person or vehicle region can be kept as an animal")
    floor = float(config_value(db.get_effective_config(cfg.load()), "detector_confidence"))
    if (row["detector_confidence"] or 0) < floor:
        raise SubjectVerdictError(
            "This region is below the detector confidence threshold, so keeping it would "
            "not make it a subject. Draw a subject box around the animal instead."
        )


def _locked_region(db: Database, detection_id: int) -> tuple[sqlite3.Row, str | None]:
    """The region's row and current verdict, read under the writer lock.

    Called inside ``set_subject_verdict``'s immediate transaction, so the
    row, its workspace visibility and the prior verdict are the state the
    write is serialized after: two overlapping requests cannot both read the
    same prior verdict, and a detach committed after this check cannot slip
    in before the write. Raises ``SubjectVerdictError`` (404) when the
    detection is not in the active workspace and (400) for a full-image
    classification, which has no region to reject.
    """
    row = db.detections.row(detection_id)
    if row is None or db.photos.get(row["photo_id"], verify_workspace=True) is None:
        raise SubjectVerdictError("Detection not found in the active workspace", 404)
    if row["detector_model"] == "full-image":
        raise SubjectVerdictError("A full-image classification has no region to reject")
    if row["subject_verdict"]:
        return row, row["subject_verdict"]
    return row, ANIMAL if db.candidate_subjects.reviewer_kept(detection_id) else None


def set_subject_verdict(
    db: Database, detection_id: int, verdict: str | None, *,
    source: str | None = None, reason: str | None = None,
) -> JsonDict:
    """Record ``verdict`` on one region as one Undo step; return the new state.

    Raises ``SubjectVerdictError`` (404) when the detection is not in the
    active workspace, (400) for a full-image classification, which has no
    region to reject, (400) for ``animal`` on a region that is already an
    animal, is not the detector's, or sits below the detector confidence
    floor, and (409) while subject analysis holds the photo.
    An unchanged verdict writes nothing and reports ``changed: False``.
    ``predictions_removed`` counts the unreviewed predictions a withdrawn
    keep took with it, and ``notice`` is the sentence that says so.
    """
    # One unit of work, taken before anything is read: the detection row,
    # its workspace visibility and the prior verdict are read under the
    # writer lock (``_locked_region``), so the history row's old value is
    # the verdict this write actually replaces, and the verdict, the primary
    # re-projection and the history row commit together (the history prune
    # follows the commit). The writer lock comes first and the photo lock inside
    # ``_apply`` second, the one order every verdict writer uses; every
    # ``SubjectVerdictError`` raised inside rolls the unit back.
    with db.transaction(immediate=True):
        row, previous = _locked_region(db, detection_id)
        photo_id = int(row["photo_id"])
        result: JsonDict = {"photo_id": photo_id, "detection_id": detection_id,
                            "verdict": verdict, "previous_verdict": previous,
                            "changed": previous != verdict}
        if previous == verdict:
            return result
        if verdict == ANIMAL:
            _require_keepable(db, row)
        removed = _apply(db, photo_id, detection_id, verdict)
        result["predictions_removed"] = removed
        notice = removed_predictions_notice(removed)
        if notice:
            result["notice"] = notice
        result["edit_id"] = db.record_edit(
            ACTION_TYPE, _description(verdict, previous, source, reason), _state(detection_id, verdict),
            [{"photo_id": photo_id, "old_value": _state(detection_id, previous),
              "new_value": _state(detection_id, verdict)}],
            source=source, reason=reason,
        )
    return result


def replay_history(
    db: Database, items: Sequence[sqlite3.Row | Mapping[str, object]], *, undo: bool,
) -> int:
    """Put every item's region back to its recorded verdict (undo) or forward (redo).

    Runs inside the caller's transaction. A region the detector has since
    retired is skipped: there is nothing to restore and the photo's primary
    was already re-projected when the row went. Returns how many unreviewed
    predictions the replay deleted by withdrawing a keep.

    Raises ``SubjectVerdictError`` (409) when subject analysis holds one of
    the photos, so the caller's transaction rolls back and nothing is
    replayed; it never waits for that lock (``_photo_free_of_analysis``).
    """
    key = "old_value" if undo else "new_value"
    removed = 0
    for item in items:
        state = json.loads(str(item[key]))
        detection_id = int(state["detection_id"])
        if db.detections.row(detection_id) is None:
            continue
        photo_id = int(str(item["photo_id"]))
        removed += _apply(db, photo_id, detection_id, state["verdict"])
    return removed


def refresh_pipeline_cache(db: Database, db_path: str, photo_ids: Sequence[int]) -> bool:
    """Rewrite every affected workspace's cached evidence; True unless any refresh failed.

    The verdict is catalog-wide, so a photo visible in multiple workspaces
    needs each workspace's cache rewritten with its own effective
    configuration or Process Review there would still list the rejected
    region's species. Each rewrite runs under ``acquire_workspace_regroup``
    so a regroup, detach, or species confirmation on the same workspace
    cannot interleave with the load-modify-dump and silently publish a
    stale snapshot. The catalog write already committed, so a cache that
    cannot be rewritten is reported (the caller tells the user Process
    Review may be stale) rather than failing the verdict.
    """
    from pipeline import load_results_raw, refresh_cache_predictions_for_photos
    from pipeline_locks import acquire_workspace_regroup
    from services.review_refresh import queue_refresh, refresh_pending

    cache_dir = os.path.dirname(db_path)
    photos_by_workspace: dict[int, list[int]] = {}
    for pid in dict.fromkeys(photo_ids):
        for ws_id in db.photo_visibility.workspace_ids_for_photo(pid):
            photos_by_workspace.setdefault(ws_id, []).append(pid)

    original_workspace = db.active_workspace_id
    ok = True
    try:
        for ws_id in sorted(photos_by_workspace):
            ws_photos = photos_by_workspace[ws_id]
            try:
                # ``load_photo_features`` reads ``db.require_workspace_id``
                # and the active workspace's effective config, so switch to
                # each affected workspace before loading its features.
                db.set_active_workspace(ws_id)
                queue_refresh(cache_dir, ws_id, ws_photos)
                with acquire_workspace_regroup(ws_id):
                    refresh_cache_predictions_for_photos(
                        db, cache_dir, ws_id, ws_photos,
                    )
                    refresh_pending(db, load_results_raw(cache_dir, ws_id), cache_dir)
            except (OSError, ValueError, KeyError, TypeError, RuntimeError):
                import logging

                logging.getLogger(__name__).exception(
                    "Could not refresh pipeline cache evidence after a subject "
                    "verdict on %s in workspace %s", ws_photos, ws_id,
                )
                ok = False
    finally:
        db.set_active_workspace(original_workspace)
    return ok
