"""User-facing page routes, separated from API and service logic.

Besides the plain template pages this owns the entry points around them:
``/`` and ``/welcome`` (which redirect based on setup state), the
``/config-defaults.js`` globals script every page loads first, and
``/favicon.ico``.
"""

from __future__ import annotations

import json
import os
import sys
from typing import TYPE_CHECKING

import config as cfg
from classification_readiness import classification_readiness
from config import config_value
from flask import (
    Blueprint,
    Response,
    abort,
    current_app,
    redirect,
    render_template,
    request,
    send_from_directory,
)
from job_type_names import JOB_TYPE_NAMES

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from web.web_types import GetDb

_STATIC_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static"
)


_TEMPLATES = {
    "/library": "library.html",
    "/best-batch": "best_batch.html",
    "/review": "review.html",
    "/edit": "photo_editor.html",
    "/lightroom": "lightroom.html",
    "/cull": "cull.html",
    "/pipeline": "pipeline.html",
    "/pipeline/review": "pipeline_review.html",
    "/pipeline/rapid-review": "pipeline_rapid_review.html",
    "/library-tools": "workspace.html",
    "/id-conflicts": "id_conflicts.html",
    "/settings": "settings.html",
    "/system-health": "system_health.html",
    "/storage": "storage.html",
    "/shortcuts": "shortcuts.html",
    "/keywords": "keywords.html",
    "/jobs": "jobs.html",
    "/duplicates": "duplicates.html",
    "/move": "move.html",
    "/highlights": "highlights.html",
    "/inaturalist": "inaturalist.html",
    "/life-list": "life_list.html",
    "/website": "website.html",
    "/locations/review": "location_review.html",
    "/misses": "misses.html",
    "/logs": "logs.html",
    "/import": "import.html",
    "/card-cleanup": "card_cleanup.html",
    "/dashboard": "stats.html",
}


def _file_manager_labels() -> dict[str, str]:
    """Friendly OS file-manager wording for UI labels.

    Keeps Linux/Windows users from seeing macOS-only "Finder" terminology in
    menus and buttons. Keyed off the *server* platform because the reveal
    action shells out server-side (``open`` / ``explorer`` / ``xdg-open``).
    """
    if sys.platform == "darwin":
        return {
            "name": "Finder",
            "reveal": "Reveal in Finder",
            "editor_placeholder": "/Applications/Adobe Lightroom Classic/Adobe Lightroom Classic.app",
        }
    if sys.platform.startswith("win"):
        return {
            "name": "File Explorer",
            "reveal": "Show in File Explorer",
            "editor_placeholder": r"C:\Program Files\Adobe\Adobe Lightroom Classic\lightroom.exe",
        }
    return {
        "name": "file manager",
        "reveal": "Reveal in file manager",
        "editor_placeholder": "/usr/bin/gimp",
    }


def create_pages_blueprint(get_db: GetDb) -> Blueprint:
    """Build the pages blueprint.

    Only the database accessor is injected: ``/``, ``/welcome`` and
    ``/config-defaults.js`` read setup state and the effective preview size
    from the request's database. Everything else they use (config file,
    classification readiness, file-manager wording) is importable directly.
    """
    blueprint = Blueprint("pages", __name__)

    def _register_template_route(path: str, template: str) -> None:
        endpoint = path.strip("/").replace("/", "_").replace("-", "_") or "index"

        def render_page() -> str:
            if template in ("library.html", "life_list.html"):
                return render_template(template, bird_names=cfg.get("bird_names"))
            return render_template(template)

        blueprint.add_url_rule(path, endpoint, render_page)

    for path, template in _TEMPLATES.items():
        _register_template_route(path, template)

    @blueprint.get("/edit/<int:photo_id>")
    def photo_editor(photo_id: int) -> ResponseReturnValue:
        del photo_id
        return render_template("photo_editor.html")

    @blueprint.get("/map")
    def map_page() -> ResponseReturnValue:
        return render_template("map.html", active_page="map")

    @blueprint.get("/browse")
    def previous_browse() -> ResponseReturnValue:
        # Keep repeated parameters and encoded filter expressions intact.
        target = "/library"
        if request.query_string:
            target += "?" + request.query_string.decode("latin-1")
        return redirect(target)

    @blueprint.get("/workspace")
    def previous_tools() -> ResponseReturnValue:
        return redirect("/library-tools")

    @blueprint.get("/stats")
    def legacy_stats() -> ResponseReturnValue:
        return redirect("/dashboard")

    @blueprint.get("/compare")
    def legacy_compare() -> ResponseReturnValue:
        return redirect("/id-conflicts")

    @blueprint.get("/audit")
    def audit() -> ResponseReturnValue:
        if "library_review" in request.args or "collection_id" in request.args:
            db = get_db()
            token = request.args.get("library_review")
            if not token or db.library.review_target(token) != (db.catalog_key, request.args.get("collection_id", type=int)):
                abort(409, "Audit review unavailable. Reopen the view in Library.")
        return render_template("audit.html")

    @blueprint.get("/id-conflicts/review")
    def fixed_id_conflicts() -> ResponseReturnValue:
        """Use a dedicated URL so versions without fixed review support cannot open All Photos."""
        db = get_db()
        token = request.args.get("library_review")
        collection = request.args.get("collection_id", type=int)
        if not token or db.library.review_target(token) != (db.catalog_key, collection):
            abort(409, "Review unavailable. Reopen the fixed collection in Library.")
        return render_template("id_conflicts.html")

    @blueprint.route("/config-defaults.js")
    def config_defaults_js() -> ResponseReturnValue:
        """Expose backend defaults to browser code without template literals.

        Templates are kept strictly Jinja-free (see
        ``test_templates_jinja_free_except_includes``), so platform-aware
        wording is injected here as ``window.*`` globals. This script is loaded
        first in ``_navbar.html``, before any navbar or page script runs.
        """
        from models import DEFAULT_MODEL_ID, KNOWN_MODELS
        from move import rsync_install_guidance

        labels = _file_manager_labels()
        config = cfg.load()
        preview_max_size = get_db().get_effective_config(config).get("preview_max_size")
        starter = next(m for m in KNOWN_MODELS if m["id"] == DEFAULT_MODEL_ID)
        welcome_starter = {
            "id": starter["id"],
            "name": starter["name"],
            "size_mb": starter.get("size_mb", 0),
        }
        return Response(
            "window.VIREO_CONFIG_DEFAULTS = "
            + json.dumps(cfg.DEFAULTS, separators=(",", ":"))
            + ";\nwindow.VIREO_FULL_PREVIEW_MAX_SIZE = "
            + json.dumps(1920 if preview_max_size is None else preview_max_size)
            + ";\nwindow.VIREO_TIME_FORMAT = "
            + json.dumps(config_value(config, "time_format"))
            + ";\nwindow.VIREO_PLATFORM = "
            + json.dumps(sys.platform)
            + ";\nwindow.VIREO_RSYNC_INSTALL = "
            + json.dumps(rsync_install_guidance())
            + ";\nwindow.VIREO_REVEAL_LABEL = "
            + json.dumps(labels["reveal"])
            + ";\nwindow.VIREO_FILE_MANAGER_NAME = "
            + json.dumps(labels["name"])
            + ";\nwindow.VIREO_EDITOR_PATH_PLACEHOLDER = "
            + json.dumps(labels["editor_placeholder"])
            + ";\nwindow.VIREO_CONFIG_RECOVERY = "
            + json.dumps(cfg.config_recovery_notice())
            + ";\nwindow.VIREO_WELCOME_STARTER = "
            + json.dumps(welcome_starter, separators=(",", ":"))
            + ";\nwindow.VIREO_JOB_TYPE_NAMES = "
            + json.dumps(JOB_TYPE_NAMES, separators=(",", ":"))
            + ";\n",
            mimetype="application/javascript",
            headers={"Cache-Control": "no-store"},
        )

    @blueprint.route("/")
    def index() -> ResponseReturnValue:
        # Google Desktop OAuth redirects to the bare loopback origin.
        if request.args.get("state", "").startswith("google-photos-"):
            from web.google_photos import oauth_callback

            return oauth_callback(current_app.extensions["publishing_schedule"].google)
        # Resume onboarding until the install can actually classify, OR the
        # user explicitly finished/skipped setup. Redirecting on
        # "model downloaded" alone stranded a user who bailed after the model
        # download but before the labels step: setup_complete stays false yet
        # the model is on disk, so they'd land back in the blocked pipeline.
        if classification_readiness(get_db())["ready"] or cfg.load().get("setup_complete"):
            return redirect("/library")
        return redirect("/welcome")

    @blueprint.route("/welcome")
    def welcome() -> ResponseReturnValue:
        if not request.args.get("force") and (
            classification_readiness(get_db())["ready"] or cfg.load().get("setup_complete")
        ):
            return redirect("/library")
        # The starter model's id, name and size reach the page through
        # ``window.VIREO_WELCOME_STARTER`` in ``/config-defaults.js`` because
        # templates stay Jinja-free (see
        # ``test_templates_jinja_free_except_includes``).
        return render_template("welcome.html")

    @blueprint.route("/favicon.ico")
    def favicon() -> ResponseReturnValue:
        return send_from_directory(
            _STATIC_DIR,
            "favicon.png",
            mimetype="image/png",
        )

    return blueprint
