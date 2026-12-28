"""Read-only Cornell access and local, user-reported upload history."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flask import Blueprint, jsonify, request
from services import ebird
from web.responses import json_error

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.visual_scope import VisualScope
    from web.web_types import GetDb


def create_ebird_blueprint(get_db: GetDb, visual: VisualScope) -> Blueprint:
    bp = Blueprint("ebird", __name__)

    @bp.errorhandler(ValueError)
    def invalid(exc: ValueError) -> ResponseReturnValue:
        return json_error(str(exc), 409)

    @bp.post("/api/ebird/compare")
    def compare() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Choose a checklist to compare.")
        return jsonify(ebird.compare(get_db(), visual, body, request.headers.get("X-eBirdApiToken", "")))

    @bp.post("/api/ebird/mark")
    def mark() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Choose an upload to mark.")
        return jsonify(mark=ebird.mark(get_db(), body))

    return bp
