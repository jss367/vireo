"""Saved views and selections in the photo library."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flask import Blueprint, jsonify, request
from library_view import LibraryView, positive
from photo_payload import render_key_for_recipe
from preview_cache import lightbox_fit_preview_sizes
from services import library_actions, library_highlights
from services.library_views import ResolvedView, edit_saved
from services.navigation import read_navigation
from web.media_originals import OriginalRoutes
from web.media_previews import _PreviewServer
from web.media_thumbnails import _serve_photo_thumbnail

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from repositories.catalog_read_cache import CatalogReadCache
    from services.render_cache import RenderCache
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope
    from web.web_types import AppConfig, GetDb, SuggestEdits


def _body() -> JsonDict:
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        raise ValueError("Expected a view definition")
    return data


def create_library_blueprint(
    get_db: GetDb, config: AppConfig, visual: VisualScope, cache: CatalogReadCache, render_cache: RenderCache,
    *, suggest_edits: SuggestEdits,
) -> Blueprint:
    bp = Blueprint("library", __name__)
    originals = OriginalRoutes(get_db, config, library=True)
    previews = _PreviewServer(
        get_db, config, library=True, invalid_preview_cache_paths=render_cache.invalid_preview_cache_paths,
        clear_preview_cache_invalid=render_cache.clear_preview_cache_invalid,
    )

    @bp.errorhandler(ValueError)
    def invalid(exc: ValueError) -> ResponseReturnValue:
        return jsonify(error=str(exc)), 400

    @bp.get("/api/library/history")
    def library_history() -> ResponseReturnValue:
        offset = int(request.args.get("offset", "0"))
        if not 0 <= offset < 2**63:
            raise ValueError("Invalid history offset")
        return jsonify(get_db().library.import_history(offset))

    @bp.get("/api/library/views")
    def library_catalog() -> ResponseReturnValue:
        db = get_db()
        if request.args.get("reviews") == "1":
            owner = db.catalog_key
            return jsonify(catalog=db.library.catalog(), active=owner, reviews=db.library.reviews(owner))
        return jsonify(
            catalog=db.library.catalog(),
            origins=db.library.origins(),
            saved=db.library.list_saved(),
        )

    @bp.post("/api/library/views")
    def save_view() -> ResponseReturnValue:
        db = get_db()
        with db.transaction(immediate=True):
            row = edit_saved(db, _body(), visual)
        return jsonify(id=row["id"], revision=row["revision"])

    @bp.post("/api/library/resolve")
    def resolve_view() -> ResponseReturnValue:
        db = get_db()
        body = _body()
        with db.transaction():
            db.hold_read_snapshot()
            resolved = ResolvedView(db, body, visual)
            if "photo_id" in body:
                pid = positive(body["photo_id"])
                detail = db.library.details(resolved.rel, pid)
                if detail["status"] == "missing":
                    cached = {row["size"] for row in db.caches.preview_sizes(pid)}
                    detail["preview_sizes"] = sorted(cached & previews.allowed_preview_sizes())
                else:
                    detail["preview_sizes"] = lightbox_fit_preview_sizes(db.effective_config().get("preview_max_size"))
                detail["versions"] = [
                    {"id": v["id"], "name": v.get("name"), "kind": v["kind"]} for v in db.photo_versions.list(pid)
                ]
                detail["render_key"] = render_key_for_recipe(db.get_photo_edit_recipe(pid))
                detail["highlights"] = library_highlights.viewer_choices(db, resolved.rel, pid)
                return jsonify(detail)
            if body.get("ids_only") is True:
                return jsonify(ids=db.library.identities(resolved.rel))
            result = resolved.summary()
            if not body.get("preview"):
                result.update(resolved.page(body))
                cards = result.get("photos") or result.get("groups") or []
                if cards:
                    recipes = db.edits.get_photo_recipes([card["id"] for card in cards])
                    for card in cards:
                        card["render_key"] = render_key_for_recipe(recipes.get(card["id"]))
            return jsonify(result)

    @bp.post("/api/library/species-highlights")
    def change_highlights() -> ResponseReturnValue:
        db = get_db()
        body = _body()
        with db.transaction(immediate=True):
            resolved = ResolvedView(db, body, visual)
            choice = library_highlights.change(db, resolved.rel, body)
        if body["action"] in ("add", "best"):
            suggest_edits(db, [body["photo_id"]], "Suggested edits for new highlights")
        return jsonify(choice)

    @bp.post("/api/library/navigation")
    def navigate() -> ResponseReturnValue:
        db = get_db()
        body = _body()
        section = body.get("section")
        if not isinstance(section, str):
            raise ValueError("Choose a section")

        def compute() -> JsonDict:
            return ResolvedView(db, body, visual, section).navigation(section)

        if body.get("view") is None or "collection_id" in body:
            with db.transaction():
                db.hold_read_snapshot()
                return jsonify(compute())

        # A section lists alternatives under every constraint except its own.
        # Validate before omitting that choice from the cache key. Retain the
        # catalog, source, saved ID and revision, including for snapshots.
        view = LibraryView.parse(body["view"]).data
        view.get("choices", {}).pop(section, None)
        return jsonify(read_navigation(db, cache, section, "library", {**body, "view": view}, compute))

    @bp.get("/api/library/media/<catalog>/<int:photo_id>/<kind>")
    def media(catalog: str, photo_id: int, kind: str) -> ResponseReturnValue:
        db = get_db()
        if catalog != db.library.catalog() or not db.library.contains(positive(photo_id)):
            return "", 404
        if kind == "original":
            return originals.serve_original_photo(photo_id)
        if kind == "preview":
            return previews.serve_photo_preview(photo_id)
        if kind == "thumbnail":
            photo = db.photos.get(photo_id)
            if photo:
                return _serve_photo_thumbnail(get_db, config, db, photo_id, photo, f"{photo_id}.jpg")
        return "", 404

    @bp.post("/api/library/preview")
    def preview_targets() -> ResponseReturnValue:
        return jsonify(library_actions.preview(get_db(), _body(), visual))

    @bp.post("/api/library/collections")
    def create_set() -> ResponseReturnValue:
        return jsonify(library_actions.materialize(get_db(), _body()))

    return bp
