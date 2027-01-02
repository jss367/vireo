"""``/api/photos/separate-edited-jpegs``: split edited JPEGs out of their RAWs."""

from __future__ import annotations

from typing import TYPE_CHECKING

from app_paths import media_root
from flask import Blueprint, jsonify, request
from services import companion_separation
from web.request_args import too_many_photo_ids

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonError
    from web.web_types import AppConfig, GetDb

# Each photo's JPEG is read from its drive inside the request.
MAX_PHOTOS = 200


def create_companion_separation_blueprint(
    get_db: GetDb, json_error: JsonError, config: AppConfig,
) -> Blueprint:
    """Build the blueprint. ``THUMB_CACHE_DIR`` is read from ``config`` per request."""
    blueprint = Blueprint("companion_separation", __name__)

    @blueprint.route("/api/photos/separate-edited-jpegs", methods=["POST"])
    def api_separate_edited_jpegs() -> ResponseReturnValue:
        """Give each named RAW's edited JPEG companion its own photo.

        ``separated`` lists the RAW and new photo ids. ``skipped`` says why
        each other photo was left alone. ``website_choices_saved`` is false
        if a website choice had multiple filename matches or saving failed.
        """
        body = request.get_json(silent=True)
        photo_ids = body.get("photo_ids") if isinstance(body, dict) else None
        if not isinstance(photo_ids, list) or not photo_ids or any(
            isinstance(pid, bool) or not isinstance(pid, int) for pid in photo_ids
        ):
            return json_error("photo_ids must be a list of photo ids", 400)
        if len(photo_ids) > MAX_PHOTOS:
            return json_error(too_many_photo_ids(len(photo_ids), MAX_PHOTOS), 400)
        cache = config["THUMB_CACHE_DIR"]
        result = companion_separation.separate(
            get_db(), photo_ids, vireo_dir=media_root(cache), thumb_cache_dir=cache,
        )
        return jsonify({
            "separated": [
                {"raw_photo_id": raw_id, "photo_id": jpeg_id}
                for raw_id, jpeg_id in result.separated.items()
            ],
            "skipped": [
                {"photo_id": photo_id, "reason": reason}
                for photo_id, reason in result.skipped.items()
            ],
            "website_choices_saved": result.choices_saved,
        })

    return blueprint
