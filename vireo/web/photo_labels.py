"""Library-scoped photo color-label endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

from config import settings_write_lock
from flask import Blueprint, jsonify, request
from repositories.photo_labels import VALID_COLOR_LABELS
from services.library_actions import apply_batch
from services.photo_labels import PhotoLabelService
from web.review_guards import metadata_guard

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonError
    from web.web_types import GetDb


def create_photo_labels_blueprint(get_db: GetDb, json_error: JsonError) -> Blueprint:
    blueprint = Blueprint("photo_labels", __name__)

    @blueprint.get("/api/photos/color_labels")
    def get_labels() -> ResponseReturnValue:
        ids_str = request.args.get("ids", "")
        if not ids_str:
            return jsonify({})
        photo_ids = [
            int(value)
            for value in ids_str.split(",")
            if value.strip().isdigit()
        ]
        labels = PhotoLabelService(get_db()).labels_for_photos(photo_ids)
        return jsonify(labels)

    @blueprint.get("/api/color-label-descriptions")
    def get_descriptions() -> ResponseReturnValue:
        descriptions = PhotoLabelService(get_db()).descriptions()
        return jsonify(descriptions)

    @blueprint.put("/api/color-label-descriptions/<color>")
    def set_description(color: str) -> ResponseReturnValue:
        if color not in VALID_COLOR_LABELS:
            return json_error(f"color must be one of {VALID_COLOR_LABELS}")
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or "description" not in body:
            return json_error("description required")
        try:
            with settings_write_lock:
                description = PhotoLabelService(get_db()).set_description(
                    color, body["description"]
                )
        except ValueError as exc:
            return json_error(str(exc))
        return jsonify({"color": color, "description": description})

    @blueprint.post("/api/photos/<int:photo_id>/color_label")
    def set_label(photo_id: int) -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        color = body.get("color")
        if color is not None and color not in VALID_COLOR_LABELS:
            return json_error(f"color must be one of {VALID_COLOR_LABELS}")
        try:
            PhotoLabelService(get_db()).set_label(photo_id, color)
        except LookupError:
            return json_error("not found", 404)
        except ValueError as exc:
            return json_error(str(exc), 403)
        return jsonify({"ok": True})

    @blueprint.post("/api/batch/color_label")
    def set_labels() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("Expected a label change")
        if "library_manifest" in body:
            if body.get("color_label") is not None and body["color_label"] not in VALID_COLOR_LABELS:
                return json_error(f"color must be one of {VALID_COLOR_LABELS}")
            try:
                ids = apply_batch(get_db(), body, "color_label")
            except ValueError as exc:
                return json_error(str(exc), 409)
            return jsonify(ok=True, updated=len(ids))
        photo_ids = body.get("photo_ids", [])
        color = body.get("color")
        if color is not None and color not in VALID_COLOR_LABELS:
            return json_error(f"color must be one of {VALID_COLOR_LABELS}")
        if not photo_ids:
            return json_error("photo_ids required")
        db = get_db()
        with metadata_guard(db, body, photo_ids, marks=True):
            updated = PhotoLabelService(db).set_labels(photo_ids, color)
        return jsonify({"ok": True, "updated": updated})

    return blueprint
