"""Local, workspace-bound catalog projections for automated photo review."""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING

from flask import Blueprint, jsonify, request
from services.detection_store import get_detections_for_photos
from services.photo_review import flag_note
from services.review_groups import grouping_jobs, saved_groups
from web.location_edits import serialize_photo_location
from web.request_args import reject_visual_collection

if TYPE_CHECKING:
    from db import Database
    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict, JsonError
    from web.web_types import GetDb, GetRunner

FLAG_FIELDS = ("flag", "flag_note", "rating", "subject")
LOCATION_FIELDS = ("latitude", "longitude", "reviewed_latitude", "reviewed_longitude",
                   "location_status", "location", "location_state")
QUALITY_FIELDS = ("quality_score", "sharpness", "subject_sharpness", "subject_size")


class ReviewConflict(Exception):
    def __init__(self, message: str, code: str, ids: list[int], status: int = 409) -> None:
        super().__init__(message)
        self.code, self.ids, self.status = code, ids, status


def valid_id(value: object) -> bool:
    return type(value) is int and 0 < value < 2**63


def require_workspace(db: Database, expected: int, ids: list[int]) -> None:
    if not valid_id(expected):
        raise ReviewConflict("Expected a positive workspace ID", "invalid_workspace", ids, 400)
    if expected != db.active_workspace_id or expected != db.workspaces.most_recently_opened_id():
        raise ReviewConflict("The active workspace changed", "workspace_changed", ids)


def collection_ids(db: Database, collection: int) -> list[int]:
    if not valid_id(collection):
        raise ReviewConflict("Expected a positive collection ID", "invalid_collection", [], 400)
    row = db.collections.get(collection)
    if row is None or row["visual_json"] is not None:
        raise ReviewConflict("Collection unavailable in this workspace", "collection_changed", [])
    try:
        return db.collections.get_photo_ids(collection)
    except ValueError as exc:
        raise ReviewConflict("Cannot resolve collection rules", "invalid_collection", [], 400) from exc


def subject_states(db: Database, ids: list[int]) -> dict[int, JsonDict]:
    """Same retained animal order as the panel, loading full rows only for reviewer revisions."""
    import subjects

    detections = get_detections_for_photos(db, ids)
    result = {}
    for pid in ids:
        primary = next((d for d in detections.get(pid, [])
                        if d["category"] == "animal" and d["detector_model"] != "full-image"), None)
        choice = db.subjects.choice(pid)
        detection = primary["id"] if primary else None
        revision = None
        if primary and primary["detector_model"] == subjects.REVIEWER_MODEL:
            revision = subjects.reviewer_revision(db.detections.row(primary["id"]))
        result[pid] = {
            "primary_detection_id": detection,
            "selection": "manual" if choice else "automatic",
            "choice_unavailable": bool(choice and choice["detection_id"] != detection),
            "revision": revision,
        }
    return result


def location_state(db: Database, pid: int, status: str) -> JsonDict:
    return {"location": serialize_photo_location(db, pid), "location_status": status,
            "location_state": json.loads(db.edit_history.photo_location_state(pid))}


def photo_snapshot(db: Database, ids: list[int], include: list[str]) -> JsonDict:
    rows = db.photos.review_rows(ids)
    statuses = db.locations.get_photo_statuses(list(rows))
    subjects = subject_states(db, list(rows)) if "subject" in include else {}
    photos = []
    for pid in ids:
        if pid not in rows:
            continue
        row = rows[pid]
        row["path"] = os.path.join(row.pop("folder_path"), row["filename"])
        row["file_hash"] = row["file_hash"] or None
        row["disk_status"] = "unchecked"
        row.update(location_state(db, pid, statuses[pid]))
        row["species_assignments"] = db.species_provenance.assignments(pid)
        row["flag_note"] = flag_note(db, pid, row["flag"])
        if "subject" in include:
            row["subject"] = subjects[pid]
        if "quality" not in include:
            for field in QUALITY_FIELDS:
                row.pop(field)
        photos.append(row)
    return {"photos": photos, "unavailable": [pid for pid in ids if pid not in rows]}


def _response(payload: JsonDict) -> Response:
    response = jsonify(payload)
    response.cache_control.no_store = True
    return response


def create_review_snapshots_blueprint(get_db: GetDb, get_runner: GetRunner, json_error: JsonError) -> Blueprint:
    blueprint = Blueprint("review_snapshots", __name__)

    @blueprint.app_errorhandler(ReviewConflict)
    def conflict(error: ReviewConflict) -> ResponseReturnValue:
        return _response({"error": str(error), "code": error.code, "photo_ids": error.ids}), error.status

    @blueprint.post("/api/review/photos")
    def review_photos() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.keys() - {"expected_workspace_id", "photo_ids", "include"}:
            return json_error("Expected workspace, photo_ids and optional include")
        ids = body.get("photo_ids")
        if (not isinstance(ids, list) or not 1 <= len(ids) <= 200
                or not all(map(valid_id, ids)) or len(set(ids)) != len(ids)):
            return json_error("Supply 1 to 200 distinct positive photo IDs")
        include = body.get("include", [])
        if not isinstance(include, list) or any(field not in ("subject", "quality") for field in include):
            return json_error("include accepts only subject and quality")
        db = get_db()
        workspace = body.get("expected_workspace_id", 0)
        with db.transaction():
            db.hold_read_snapshot()
            require_workspace(db, workspace, ids)
            result = photo_snapshot(db, ids, include)
        return _response({"workspace_id": workspace, "guards": {"flag": list(FLAG_FIELDS),
                          "location": list(LOCATION_FIELDS), "version": 1}, **result})

    @blueprint.get("/api/review/groups")
    def review_groups() -> ResponseReturnValue:
        keys = {"expected_workspace_id", "collection_id"}
        if set(request.args) != keys or any(len(request.args.getlist(k)) != 1 for k in keys):
            return json_error("Supply only expected_workspace_id and collection_id")
        workspace = request.args.get("expected_workspace_id", type=int)
        collection = request.args.get("collection_id", type=int)
        if workspace is None or collection is None or not valid_id(collection):
            return json_error("Expected positive workspace and collection IDs")
        db = get_db()
        with db.transaction():
            db.hold_read_snapshot()
            require_workspace(db, workspace, [])
            error = reject_visual_collection(db, collection, json_error=json_error)
            if error:
                return error
            ids = collection_ids(db, collection)
            result = saved_groups(db, ids)
        jobs = grouping_jobs(get_runner().list_jobs(), workspace)
        return _response({"workspace_id": workspace, "collection_id": collection, "photo_ids": ids,
                          "jobs": jobs, **result})

    return blueprint
