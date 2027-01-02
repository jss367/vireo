"""Saved views and selections in the photo library."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import TYPE_CHECKING

from config import config_value
from filter_fields import SUGGEST_FIELDS
from flask import Blueprint, current_app, g, jsonify, request
from jobs import WorkspaceBusyError
from library_view import LibraryView, digest, positive
from photo_payload import (
    attach_detections,
    attach_location_names,
    attach_location_statuses,
    attach_prediction_confidence,
    attach_species,
    render_key_for_recipe,
)
from preview_cache import lightbox_fit_preview_sizes
from services import archive_changes, browse_queries, library_actions, library_highlights, library_videos
from services.library_views import ResolvedView, VisualSetupRequired, edit_saved
from services.missing_originals import get_folder_health_version
from services.navigation import read_navigation
from services.photo_review import flag_note
from web.app_hooks import claim_search_lane
from web.media_originals import OriginalRoutes
from web.media_previews import _PreviewServer
from web.media_thumbnails import _serve_photo_thumbnail

if TYPE_CHECKING:
    from db import Database
    from flask.typing import ResponseReturnValue
    from repositories.catalog_read_cache import CatalogReadCache
    from services.render_cache import RenderCache
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope
    from web.web_types import AppConfig, GetDb, SuggestEdits


def _attach_grid_badges(db: Database, cards: list[JsonDict]) -> None:
    """Read only the displayed covers and keep submission details out of the grid."""
    fields = db.effective_config().get("browse_card_fields") or []
    if "species" in fields:
        attach_species(db, cards)
    if "location_name" in fields:
        attach_location_names(db, cards)
    # Every card says whether it has coordinates: Show on map reads it
    # whether or not the card field that displays it is on.
    attach_location_statuses(db, cards)
    if "prediction_confidence" in fields:
        attach_prediction_confidence(db, cards)
    ids = [card["id"] for card in cards]
    copies = db.photo_versions.counts(ids)
    excluded = db.photo_review.wildlife_excluded_states(ids)
    submitted = db.inat.get_submissions(ids)
    best = db.species_curation.best_photo_ids_on_page(ids)
    for card in cards:
        pid = card["id"]
        if pid in copies:
            card["virtual_copy_count"] = copies[pid]
        if pid in submitted:
            card["inat_submitted"] = True
        if excluded.get(pid):
            card["wildlife_excluded"] = True
        if pid in best:
            card["is_species_representative"] = True


def _source_geometry(recipe: JsonDict | None) -> bool:
    """Detection coordinates refer to the uncropped, unwarped original."""
    if not recipe:
        return True
    adjustments = recipe.get("adjustments") or {}
    return not (any(recipe.get(key) for key in ("crop", "rotation", "flip", "straighten"))
                or adjustments.get("distortion") or adjustments.get("lens_profile"))


def _body() -> JsonDict:
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        raise ValueError("Expected a view definition")
    return data


def _filter_choices(db: Database, resolved: ResolvedView, facet: object) -> ResponseReturnValue:
    """Collect scoped suggestions, including clips for the mixed-media species picker."""
    if not isinstance(facet, dict) or not isinstance(facet.get("field"), str) or facet["field"] not in SUGGEST_FIELDS:
        raise ValueError("Unknown filter field")
    query = facet.get("q")
    if query is not None and not isinstance(query, str):
        raise ValueError("Expected a filter search term")
    limit = positive(facet.get("limit", 20))
    mixed = facet["field"] == "species" and facet.get("videos") is True
    clips = library_videos.species_counts(resolved) if mixed else []
    values = db.library.source().filter_choices(
        facet["field"], rules=resolved.rules, folder_id=resolved.folder,
        q=query, limit=limit,
        include_species=(clip["value"] for clip in clips),
    )
    if mixed:
        return jsonify(values=values, videos=clips)
    return jsonify(values=values)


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
        if isinstance(exc, VisualSetupRequired):
            return jsonify(error=str(exc), code="visual_setup_required"), 400
        return jsonify(error=str(exc)), 400

    @bp.get("/api/library/history")
    def library_history() -> ResponseReturnValue:
        offset = int(request.args.get("offset", "0"))
        if not 0 <= offset < 2**63:
            raise ValueError("Invalid history offset")
        return jsonify(get_db().library.import_history(offset))

    def catalog_revision(db: Database) -> str | None:
        revision = cache.revision(Path(db._db_path))
        return digest(revision) if revision is not None else None

    @bp.get("/api/library/views")
    def library_catalog() -> ResponseReturnValue:
        db = get_db()
        if request.args.get("activity") == "1":
            return jsonify(
                catalog=db.library.catalog(), catalog_revision=catalog_revision(db),
                latest=db.library.latest_import(), health=get_folder_health_version(db),
                archive_version=archive_changes.version(db),
            )
        if request.args.get("reviews") == "1":
            owner = db.catalog_key
            return jsonify(catalog=db.library.catalog(), active=owner, reviews=db.library.reviews(owner))
        if request.args.get("deleted") == "1":
            return jsonify(catalog=db.library.catalog(), deleted=db.library.recently_deleted(time.time()))
        settings = db.effective_config()
        return jsonify(
            catalog=db.library.catalog(),
            active=db.catalog_key,
            card_fields=settings.get("browse_card_fields"),
            thumb_default=settings.get("browse_thumb_default"),
            origins=db.library.origins(),
            saved=db.library.list_saved(),
            tools_read_library=db.library.tools_read_library(db.catalog_key),
            whole_collection=db.library.whole_collection(db.catalog_key),
        )

    @bp.post("/api/library/views")
    def save_view() -> ResponseReturnValue:
        db = get_db()
        with db.transaction(immediate=True):
            row = edit_saved(db, _body(), visual)
        return jsonify(id=row["id"], revision=row["revision"])

    @bp.post("/api/library/inspector")
    def inspect_selection() -> ResponseReturnValue:
        body = _body()
        db = get_db()
        with db.transaction():
            db.hold_read_snapshot()
            resolved = ResolvedView(db, body, visual)
            if body.get("summary") is True and "selection" not in body:
                return jsonify(tags=db.library.top_tags(resolved.rel))
            if "metadata_id" not in body:
                return jsonify(resolved.inspector(body.get("selection")))
            # Only an expanded metadata section needs the original EXIF and a
            # sidecar read. Check the full view before reading a Library-only row.
            pid = positive(body["metadata_id"])
            detail = db.library.details(resolved.rel, pid)
            photo = db.photos.get(pid)
            corrections = db.photos.capture_time_history(pid)
            if photo is None:
                raise ValueError("Photo is no longer in this view.")
        try:
            groups = json.loads(photo["exif_data"] or "{}")
        except (TypeError, ValueError):
            groups = {}
        data = {"groups": groups if isinstance(groups, dict) else {}, "tags": detail["tags"],
                "capture_time_history": corrections}
        if detail["status"] in ("ok", "partial"):
            # Never hold the catalog snapshot across a network drive read.
            from web.photos import _attach_photo_file_fields
            _attach_photo_file_fields(db, photo, data)
        return jsonify(data)

    @bp.get("/api/library/keyword-choices")
    def keyword_choices() -> ResponseReturnValue:
        term = request.args.get("q", "").strip()
        location = request.args.get("type") == "location"
        return jsonify(get_db().library.keyword_choices(term, location) if term else [])

    def photo_detail(db: Database, resolved: ResolvedView, pid: int) -> JsonDict:
        detail = db.library.details(resolved.rel, pid)
        if detail["status"] == "missing":
            cached = {row["size"] for row in db.caches.preview_sizes(pid)}
            detail["preview_sizes"] = sorted(cached & previews.allowed_preview_sizes())
        else:
            detail["preview_sizes"] = lightbox_fit_preview_sizes(db.effective_config().get("preview_max_size"))
        detail["color_label"] = db.photo_labels.get(pid)
        detail["flag_note"] = flag_note(db, pid, detail["flag"])
        detail["versions"] = [
            {"id": v["id"], "name": v.get("name"), "kind": v["kind"]} for v in db.photo_versions.list(pid)
        ]
        detail["render_key"] = render_key_for_recipe(db.get_photo_edit_recipe(pid))
        detail["highlights"] = library_highlights.viewer_choices(db, resolved.rel, pid)
        return detail

    @bp.post("/api/library/resolve")
    def resolve_view() -> ResponseReturnValue:
        db = get_db()
        claim_search_lane(db)
        body = _body()
        # Sample before pinning the snapshot so a racing commit can cause
        # an extra check but never make an older grid look current.
        revision = catalog_revision(db) if body.get("tool") == "browse" else None
        with db.transaction():
            db.hold_read_snapshot()
            resolved = ResolvedView(db, body, visual)
            if body.get("analysis") is True:
                floor = config_value(db.effective_config(), "detector_confidence")
                return jsonify(db.photos.library_analysis(resolved.rel, floor))
            if body.get("dashboard_coverage") is True:
                floor = config_value(db.effective_config(), "detector_confidence")
                return jsonify(
                    folders=db.stats.library_coverage(resolved.rel, floor),
                    charts=db.stats.library_charts(resolved.rel),
                    attention=db.stats.library_attention(
                        resolved.rel, config_value(db.effective_config(), "preview_max_size"),
                        db.pending_changes.count(), floor,
                    ),
                )
            if body.get("predicted_species") is True:
                return jsonify(species=db.library.predicted_species(resolved.rel))
            if body.get("calendar") is True:
                return jsonify(resolved.calendar())
            if body.get("check_edits") is True:
                ids = body.get("selection")
                if not isinstance(ids, list) or not ids:
                    raise ValueError("Select photos to edit.")
                resolved.browse_rules(ids)
                rows = db.library.selection_targets(ids)
                return jsonify(editable=db.library.editable_targets(rows), files_moving=db.library.files_moving(rows))
            if body.get("browse_rules") is True:
                ids = body.get("selection")
                rules = resolved.browse_rules(ids)
                if body.get("prepare") is True:
                    if not isinstance(ids, list) or not ids:
                        raise ValueError("Select photos to prepare.")
                    return jsonify(rules=rules, preparation_token=library_actions.preparation_token(db, ids))
                return jsonify(rules=rules)
            if "facet" in body:
                return _filter_choices(db, resolved, body["facet"])
            if "photo_id" in body:
                return jsonify(photo_detail(db, resolved, positive(body["photo_id"])))
            if body.get("ids_only") is True:
                if resolved.ranked is not None or "sort" in body or "group" in body or body.get("stacks"):
                    result: JsonDict = {"ids": resolved.ordered_ids(body)}
                    if resolved.coverage is not None:
                        result["coverage"] = resolved.coverage
                    return jsonify(result)
                return jsonify(ids=db.library.identities(resolved.rel))
            if not body.get("preview"):
                resolved.prepare_page()
            result = resolved.summary()
            if "retain" in body:
                retain = body["retain"]
                if not isinstance(retain, list):
                    raise ValueError("Expected a list of selected photos")
                result["retained"] = db.library.retained(resolved.rel, [positive(pid) for pid in retain])
            result["folder_health"] = get_folder_health_version(db)
            if body.get("tool") == "browse":
                result["catalog_revision"] = revision
                result["archive_version"] = archive_changes.version(db)
                if choice := resolved.view.data.get("choices", {}).get("folders"):
                    result["folder_paths"] = db.library.chosen_folder_paths(choice)
            if body.get("tool") == "review":
                result["review"] = resolved.review()
                if body.get("review_tool") == "cull":
                    result["cull"] = db.stats.cull_coverage(resolved.rel)
            if not body.get("preview"):
                result.update(resolved.page(body))
                # The text checklist and taxonomy summary have no photo covers to hydrate.
                cards = result.get("photos") or [g for g in result.get("groups") or [] if "id" in g]
                if result.get("photos"):
                    _attach_grid_badges(db, cards)
                if cards:
                    ids = [card["id"] for card in cards]
                    recipes = db.edits.get_photo_recipes(ids)
                    if body.get("detections") is True:
                        attach_detections(db, [
                            card for card in cards if card.get("folder_status") != "missing"
                            and _source_geometry(recipes.get(card["id"]))
                        ])
                    labels = db.photo_labels.get_for_photos(ids)
                    for card in cards:
                        card["color_label"] = labels.get(card["id"])
                        # Inspect needs both values before the first preview request.
                        card["edit_recipe"] = recipes.get(card["id"])
                        card["render_key"] = render_key_for_recipe(card["edit_recipe"])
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
        claim_search_lane(db)
        body = _body()
        section = body.get("section")
        if not isinstance(section, str):
            raise ValueError("Choose a section")

        def compute() -> JsonDict:
            result = ResolvedView(db, body, visual, section).navigation(section)
            if section == "folders":
                browse_queries.mark_staged_folders(result["folders"], current_app.config["THUMB_CACHE_DIR"])
            return result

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
        body = _body()
        if g.get("nas_transfer_active") and body.get("action") not in ("rating", "flag"):
            raise WorkspaceBusyError(
                "Only ratings, flags and highlights can be changed during a NAS transfer. "
                "Wait for the transfer to finish, then try again."
            )
        return jsonify(library_actions.preview(get_db(), body, visual))

    @bp.post("/api/library/collections")
    def create_set() -> ResponseReturnValue:
        return jsonify(library_actions.materialize(get_db(), _body()))

    return bp
