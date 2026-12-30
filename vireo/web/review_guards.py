"""Compare exactly the review evidence used by a decision under its writer lock."""

from __future__ import annotations

import json
from contextlib import contextmanager
from typing import TYPE_CHECKING

from services.library_views import selection_metadata
from services.photo_review import flag_note
from services.review_groups import saved_groups
from web.review_snapshots import (
    FLAG_FIELDS,
    LOCATION_FIELDS,
    ReviewConflict,
    collection_ids,
    location_state,
    require_workspace,
    subject_states,
    valid_id,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from db import Database
    from services.service_types import JsonDict


def _check_rows(db: Database, guard: JsonDict, ids: list[int], fields: tuple[str, ...]) -> None:
    require_workspace(db, guard.get("workspace_id", 0), ids)
    observed = guard.get("photos")
    if (guard.get("version") != 1 or type(guard["version"]) is not int
            or not isinstance(observed, dict) or set(observed) != {str(i) for i in ids}
            or not ids or not all(map(valid_id, ids))):
        raise ReviewConflict("Expected a version 1 review for every target", "invalid_review", ids, 400)
    rows = db.photos.review_rows(ids)
    statuses = db.locations.get_photo_statuses(ids) if fields == LOCATION_FIELDS else {}
    subjects = subject_states(db, list(rows)) if fields == FLAG_FIELDS else {}
    changed = []
    for pid in ids:
        row = rows.get(pid)
        if row is None:
            changed.append(pid)
            continue
        if fields == FLAG_FIELDS:
            row["flag_note"] = flag_note(db, pid, row["flag"])
            row["subject"] = subjects[pid]
            if row["subject"]["choice_unavailable"]:
                changed.append(pid)
                continue
        else:
            row.update(location_state(db, pid, statuses[pid]))
        actual = {field: row[field] for field in fields}
        # JSON booleans must not compare equal to numeric IDs or coordinates.
        if json.dumps(actual, sort_keys=True) != json.dumps(observed[str(pid)], sort_keys=True):
            changed.append(pid)
    if changed:
        raise ReviewConflict("Review evidence changed. No changes saved.", "review_changed", changed)
    if "collection_id" in guard:
        scope = collection_ids(db, guard["collection_id"])
        missing = set(ids).difference(scope)
        if missing:
            raise ReviewConflict("Photos left the collection", "collection_changed", sorted(missing))
        if "groups" in guard:
            _check_groups(db, scope, guard["groups"], ids)


def _check_groups(db: Database, scope: list[int], digests: object, ids: list[int]) -> None:
    if not isinstance(digests, list) or not digests or any(not isinstance(d, str) for d in digests):
        raise ReviewConflict("Expected group digests", "invalid_review", ids, 400)
    groups = saved_groups(db, scope)
    members = {group["digest"]: group["photo_ids"] for encounter in groups["encounters"]
               for group in [encounter, *encounter["bursts"]]}
    if set(digests).difference(members) or set(ids).difference(pid for d in digests for pid in members[d]):
        raise ReviewConflict("Grouping changed or unavailable. No changes saved.", "grouping_changed", ids)


def _guard(body: JsonDict, ids: list[int], *, groups: bool = False) -> JsonDict | None:
    if "observed_review" not in body:
        return None
    value = body["observed_review"]
    keys = {"version", "workspace_id", "photos", "collection_id"}
    if groups:
        keys.add("groups")
    if (not isinstance(value, dict) or value.keys() - keys
            or ("groups" in value and "collection_id" not in value)):
        raise ReviewConflict("Invalid observed_review", "invalid_review", ids, 400)
    return value


def check_location(db: Database, body: JsonDict, ids: list[int]) -> None:
    """In the route's atomic edit, after any network lookup and before its first mutation."""
    guard = _guard(body, ids)
    if guard is not None:
        db.hold_writer_lock()
        _check_rows(db, guard, ids, LOCATION_FIELDS)


def check_editable(db: Database, ids: list[int], *, marks: bool = False) -> None:
    """Recheck the whole Library selection under the writer lock before saving.

    A rating, flag or color label is a mark in the catalog that reads no
    file, so ``marks`` admits a photo whose folder is offline. Every other
    edit needs each photo online.
    """
    visible = db.photo_visibility.visible_photo_ids(ids) == ids
    if visible and (marks or db.library.can_edit(ids)):
        return
    raise ReviewConflict(
        "All selected photos must be visible. No changes saved." if marks
        else "All selected photos must be visible and online. No changes saved.",
        "photos_unavailable", ids,
    )


def inspector_targets(
    db: Database, body: JsonDict, ids: list[int], *, location: bool = False, marks: bool = False,
) -> list[int]:
    """Recheck the displayed tags, wildlife exclusions and target availability in the edit transaction."""
    observed = "inspector_revision" in body or "only_unlocated" in body
    if not observed and body.get("require_editable") is not True:
        return ids
    db.hold_writer_lock()
    check_editable(db, ids, marks=marks)
    if not observed:
        return ids
    revision, mark_revision, _, unlocated, _ = selection_metadata(db, ids)
    supplied = body.get("inspector_revision")
    if supplied != revision and not (marks and supplied == mark_revision):
        raise ReviewConflict("Photos or keywords changed. Refresh before editing.", "keywords_changed", ids)
    if "only_unlocated" in body:
        if not location or body["only_unlocated"] is not True or not unlocated:
            raise ReviewConflict("No missing locations to fill.", "invalid_selection", ids, 400)
        return unlocated
    return ids


@contextmanager
def metadata_guard(db: Database, body: JsonDict, ids: list[int], *, marks: bool = False) -> Iterator[None]:
    """Keep the inspector's eligibility check and metadata write in one transaction.

    ``marks`` is for a rating or a color label, which an offline photo accepts."""
    if body.get("require_editable") is not True and "inspector_revision" not in body:
        yield
        return
    if not isinstance(ids, list) or not all(map(valid_id, ids)):
        raise ReviewConflict("Expected a list of photo IDs", "invalid_request", [], 400)
    with db.transaction(immediate=True):
        inspector_targets(db, body, ids, marks=marks)
        yield


@contextmanager
def flag_guard(db: Database, body: JsonDict, ids: list[int]) -> Iterator[None]:
    guard = _guard(body, ids, groups=True)
    require_editable = body.get("require_editable") is True or "inspector_revision" in body
    if guard is None and not require_editable:
        yield
        return
    lock = None
    if guard is not None and "groups" in guard:
        from pipeline_locks import acquire_workspace_regroup

        require_workspace(db, guard.get("workspace_id", 0), ids)
        lock = acquire_workspace_regroup(db.catalog_key)
        if not lock.acquire(blocking=False):
            raise ReviewConflict("Grouping busy. No changes saved.", "grouping_busy", ids)
    try:
        with db.transaction(immediate=True):
            if guard is not None:
                _check_rows(db, guard, ids, FLAG_FIELDS)
            if require_editable:
                inspector_targets(db, body, ids, marks=True)
            yield
    finally:
        if lock is not None:
            lock.release()
