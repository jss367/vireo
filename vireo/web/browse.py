"""Browse: the photo grid's first paint, summary, filter bar and selection panel.

* ``/api/browse/init`` is the combined first-paint payload (photos, folder
  tree, keywords, collections, folder-health snapshot) read from one SQLite
  snapshot, and ``/api/browse/summary`` the scoped summary strip.
* ``/api/filters/*`` backs the filter bar: the field registry, the configured
  quick-filter shortcuts, and typeahead values with live counts.
* ``/api/selection/*`` aggregates keywords, pending predictions and wildlife
  state across a multi-photo selection.
* ``/api/browse`` (GET), ``/api/browse/photo-counts`` and ``/api/browse/mkdir``
  are the folder picker's filesystem listing, per-folder photo counts and
  directory creation.
"""

from __future__ import annotations

import json
import os
import time
from typing import TYPE_CHECKING

import filter_shortcuts
from config import config_value
from ebird_names import catalog_names
from filter_fields import SUGGEST_FIELDS, fields_for_api
from flask import Blueprint, current_app, g, jsonify, request
from photo_payload import prepare_browse_photo_dicts
from services import archive_changes, browse_queries, missing_originals, workspace_config
from services.navigation import date_navigation, place_navigation, read_navigation
from services.prediction_ambiguity import ambiguous_prediction_ids
from services.species_choices import PhotoScope
from services.species_navigation import species_navigation
from services.visual_scope import collection_rules_state, inject_active_visual_model
from species_memberships import subject_is_whole_frame
from web.app_hooks import claim_search_lane
from web.collections import _collection_accepts_manual_photos
from web.request_args import (
    MAX_PER_PAGE,
    parse_selection_photo_ids,
    reject_visual_collection,
    request_bool_arg,
    request_rules_arg,
    request_visual_arg,
)
from web.species_best import scope_from

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from flask.typing import ResponseReturnValue
    from repositories.catalog_read_cache import CatalogReadCache
    from services.scan_work import ConfigLoader
    from services.service_types import JsonDict, JsonError
    from services.visual_scope import VisualScope
    from species_identity import SpeciesResolver
    from web.web_types import GetDb

# Folder-picker photo counts are a hint: stop walking a folder after this
# long, and stop the whole request after the second budget.
PHOTO_COUNT_PATH_BUDGET_SECS = 1.5
PHOTO_COUNT_REQUEST_BUDGET_SECS = 5.0


class _BadFirstPaintScope(Exception):
    """A first-paint scope the catalog refused (its ``ValueError`` message)."""


def _first_paint_photos(
    db: Database, cfg: ConfigLoader, *, stacks: bool, folder_id: int | None, collection_id: int | None, page: int,
    per_page: int, sort: str,
) -> tuple[list[Row], int, int, int | None]:
    """The first page of photos (or stacks) for Browse's first paint.

    Returns ``(photos, total, underlying_total, stack_count)``;
    ``stack_count`` is None without stacks. Raises ``_BadFirstPaintScope``
    for a scope the catalog refuses.
    """
    stack_count = None
    try:
        if stacks:
            stack_cfg = workspace_config.browse_stack_settings(db, cfg.load())
            photos = db.collections.query_browse_stacks(
                [], folder_id=folder_id, collection_id=collection_id,
                page=page, per_page=per_page, sort=sort,
                stack_config=stack_cfg,
            )
            stack_totals = db.collections.browse_stack_totals(
                [], folder_id=folder_id, collection_id=collection_id,
                stack_config=stack_cfg,
            )
            total = stack_totals["total"]
            stack_count = stack_totals["stack_count"]
            underlying_total = db.collections.count_photos_for_rules(
                [], folder_id=folder_id, collection_id=collection_id,
            )
        else:
            photos = db.photos.list_page(
                folder_id=folder_id,
                collection_id=collection_id,
                page=page,
                per_page=per_page,
                sort=sort,
            )
    except ValueError as exc:
        raise _BadFirstPaintScope(str(exc)) from exc
    if not stacks:
        if not any([folder_id, collection_id]):
            total = db.photos.count()
        else:
            try:
                total = db.photos.count_filtered(
                    folder_id=folder_id,
                    collection_id=collection_id,
                )
            except ValueError as exc:
                raise _BadFirstPaintScope(str(exc)) from exc
        underlying_total = total
    return photos, total, underlying_total, stack_count


def _first_paint_focus(
    db: Database, photos: list[Row], focus_photo_id: int | None, *, folder_id: int | None, collection_id: int | None,
    page: int, per_page: int, sort: str,
) -> tuple[list[Row], int | None, int]:
    """Place a focused deep link: ``(photos, focus_index, focus_page)``.

    ``photos`` is replaced by the page that holds the focus target when that
    is not the requested page. Raises ``_BadFirstPaintScope`` for a scope the
    catalog refuses.
    """
    # Photo deep links need the target's position in the exact sort
    # order used by this first paint. Returning the zero-based index
    # and its bounded page from this read snapshot avoids probing
    # serial 50-photo pages until the target happens to appear. The
    # extra ordered-id query is opt-in so ordinary Browse loads do not
    # pay for it.
    #
    # When the target is already in the first-page ``photos`` fetched
    # above (the common case — Highlights and most native actions open
    # a photo whose sorted position is on page 1), compute the index
    # from that page directly.  Materializing every folder ID would
    # add O(folder size) latency and memory to the critical first
    # paint on 100K- and 1M-photo libraries, even when no lookup is
    # needed.
    focus_index = None
    focus_page = page
    if focus_photo_id is not None:
        local_index = None
        for offset, row in enumerate(photos):
            if row["id"] == focus_photo_id:
                local_index = offset
                break
        if local_index is not None:
            focus_index = (page - 1) * per_page + local_index
        else:
            try:
                focus_index = db.photos.get_position(
                    focus_photo_id,
                    folder_id=folder_id,
                    collection_id=collection_id,
                    sort=sort,
                )
            except ValueError as exc:
                raise _BadFirstPaintScope(str(exc)) from exc
        # Return only the bounded page containing the target from the
        # same SQLite read snapshot as its position and total. Sending
        # every preceding row can freeze Browse for a focus deep in a
        # million-photo folder; independent parallel offset requests,
        # meanwhile, allow ingestion/deletion to create overlaps,
        # gaps, and stale totals. One target page avoids both failure
        # modes, and ordinary lazy paging resumes after it.
        if focus_index is not None:
            focus_page = focus_index // per_page + 1
            if focus_page != page:
                try:
                    photos = db.photos.list_page(
                        folder_id=folder_id,
                        collection_id=collection_id,
                        page=focus_page,
                        per_page=per_page,
                        sort=sort,
                    )
                except ValueError as exc:
                    raise _BadFirstPaintScope(str(exc)) from exc
    return photos, focus_index, focus_page


def _first_paint_collection_dicts(db: Database, collections: list[Row]) -> list[JsonDict]:
    """The sidebar's collection rows, flagged degraded or not addable."""
    collection_dicts: list[JsonDict] = []
    for c in collections:
        d = dict(c)
        # Flag degraded rules at first paint so a fast click on the
        # sidebar row can't fall into the 400 /photos path before
        # loadCollectionCounts() lands. Only validate the rules — do
        # not run COUNT(DISTINCT p.id) per collection here; that
        # N+1 is what the async loadCollectionCounts() call in
        # bootstrapBrowse() was designed to avoid, and re-adding it
        # to the critical first-paint path makes opening Browse wait
        # on every smart-collection query. Malformed JSON is treated
        # as degraded too — those rules would 400 downstream just
        # like an unresolvable rule.
        parsed_rules, degraded = collection_rules_state(db, c["rules"])
        if degraded:
            d["can_add_photos"] = False
            d["count_error"] = True
            collection_dicts.append(d)
            current_app.logger.warning(
                "Collection %s (%s) has unresolvable rules; marking degraded",
                c["id"],
                c["name"],
            )
            continue
        else:
            # A visual-only collection stores ``rules: []`` which
            # ``_collection_accepts_manual_photos`` treats as addable,
            # but ``/add-photos`` would just append to ``photo_ids``
            # without touching ``visual_json`` — the manually added
            # photos would only show up in the reopened collection
            # if they also matched the hidden visual clause, making
            # the add silently ineffective.
            d["can_add_photos"] = (
                c["visual_json"] is None
                and _collection_accepts_manual_photos(parsed_rules)
            )
        collection_dicts.append(d)
    return collection_dicts


def _pending_predictions_by_species(
    resolver: SpeciesResolver, pending: list[Row], ambiguous_row_ids: set[int],
) -> dict[str, JsonDict]:
    """Bucket a selection's pending predictions by consensus species key."""
    by_key: dict[str, JsonDict] = {}
    for row in pending:
        # Group by the species the accept path will actually apply, not
        # the raw per-frame label: for a burst whose frames disagree,
        # ``accept_prediction`` uses the individual-vote consensus, so a
        # Robin/Robin/Sparrow burst must aggregate under Robin — the
        # Sparrow minority frame would otherwise surface its own bucket
        # advertising an Accept button that tags Robin.
        identity = resolver.consensus(row)
        species = identity.display_name
        if not species:
            continue
        key = identity.key
        entry = by_key.setdefault(key, {
            "species": species,
            "models": set(),
            "rows_by_photo": {},
            "confidences": [],
        })
        entry["models"].add(row["model"])
        # ``row["confidence"]`` is the classifier's confidence in the
        # row's own per-frame label. For a burst whose consensus differs
        # from that label — a Sparrow-labelled frame in a Robin-majority
        # burst — the raw score reflects Sparrow evidence, not Robin,
        # and pooling it under Robin would rank the bucket at Sparrow's
        # 95% and let the earlier threshold filter keep Robin actionable
        # on the strength of a vote for someone else. Only credit
        # confidence when the raw label agrees with the consensus.
        raw_species = row["species"]
        row_matches_consensus = bool(
            raw_species
            and resolver.prediction(row).key == key
        )
        if row_matches_consensus:
            entry["confidences"].append(row["confidence"] or 0.0)
        ambiguous = row["id"] in ambiguous_row_ids
        # One photo can hold several detections of the same species, or
        # the same detection classified by several models. Keep every
        # matching prediction id so the batch accept flips them all —
        # keywording the photo once and leaving nothing pending in Review.
        # Submitting only the top-confidence id would accept that row,
        # keyword the photo, and then hide the sibling rows behind the
        # "already keyworded" filter with no way to resolve them.
        photo_entry = entry["rows_by_photo"].setdefault(row["photo_id"], {
            "ids": [],
            "max_confidence": None,
            "ambiguous": False,
            "whole_frame": True,
        })
        if not subject_is_whole_frame(row):
            photo_entry["whole_frame"] = False
        photo_entry["ids"].append((row["confidence"] or 0, row["id"]))
        if ambiguous:
            photo_entry["ambiguous"] = True
        if row_matches_consensus:
            conf = row["confidence"] or 0
            if (
                photo_entry["max_confidence"] is None
                or conf > photo_entry["max_confidence"]
            ):
                photo_entry["max_confidence"] = conf
    return by_key


def _species_keyword_ids_by_key(db: Database, resolver: SpeciesResolver) -> dict[str, list[int]]:
    """Species keyword ids grouped by resolved species key."""
    # Resolve "already carries this species" against linked taxa, not
    # spelling, so a hierarchical Birds|Verdin tag counts as keyworded.
    # Look up existing rows only — asking here must not create keywords.
    kids_by_key: dict[str, list[int]] = {}
    for row in db.keyword_taxa.species_identity_rows():
        source = {"taxon_id": row["source_id"], "scientific_name": row["scientific_name"]} if row["source_id"] else None
        identity = resolver.resolve(row["name"], row["scientific_name"], source)
        kids_by_key.setdefault(identity.key, []).append(row["id"])
    return kids_by_key


def _prediction_suggestion(
    db: Database, key: str, entry: JsonDict, order: dict[int, int], kids_by_key: dict[str, list[int]],
) -> JsonDict:
    """One species bucket of the selection's prediction suggestions."""
    predicted_ids = sorted(entry["rows_by_photo"], key=lambda p: order[p])
    # Legacy duplicates can resolve to one species while having
    # different local taxon links. Count every matching keyword,
    # rather than letting the arbitrary first row hide the others.
    keyworded = set()
    for kid in kids_by_key.get(key, []):
        keyworded.update(db.photo_species.get_photos_with_equivalent_species(predicted_ids, kid))
    missing_ids = [p for p in predicted_ids if p not in keyworded]
    # A pending prediction on an already-keyworded photo still has to
    # go somewhere: dropping it would leave Review holding the same
    # row the panel just told the user was "already keyworded", and
    # the user has no way to clear it from Browse. ``accept_prediction``
    # already supports a status-only accept — ``add_keyword`` is
    # idempotent and the ``already_has_species`` branch skips the
    # re-tag — so an unambiguous keyworded row is safe to include
    # here. Ambiguous keyworded rows still route to Review, same as
    # ambiguous missing ones, because their resolution needs Review's
    # full comparison UI.
    acceptable, ambiguous_ids, ambiguous_photos = [], [], []
    acceptable_photos = []
    for pid in predicted_ids:
        row = entry["rows_by_photo"][pid]
        # Highest confidence first so a stable, obvious order lands in
        # the payload (and any downstream truncation keeps the
        # strongest evidence per photo).
        ids_here = [
            rid for _c, rid in sorted(row["ids"], reverse=True)
        ]
        if row["ambiguous"]:
            ambiguous_ids.extend(ids_here)
            ambiguous_photos.append(pid)
        else:
            acceptable.extend(ids_here)
            acceptable_photos.append(pid)
    # Photo-level count for the button label. A photo with several
    # matching detections contributes several ids to ``acceptable``, so
    # ``len(acceptable)`` overcounts the photos that would be touched.
    acceptable_photo_count = len(acceptable_photos)
    already_keyworded_acceptable = sum(
        1 for pid in acceptable_photos if pid in keyworded
    )
    return {
        "species": entry["species"],
        "models": sorted(entry["models"]),
        "predicted_count": len(predicted_ids),
        # Count of photos already carrying this species keyword. Kept
        # informational — the panel labels them so the user knows
        # some of the "Accept on N" targets will status-only flip
        # without re-tagging.
        "keyworded_count": len(predicted_ids) - len(missing_ids),
        # Subset of ``acceptable_photo_count`` whose keyword is
        # already present. Lets the UI say "already keyworded on M
        # of N" without recomputing the intersection client-side.
        "acceptable_keyworded_count": already_keyworded_acceptable,
        "predicted_photo_ids": predicted_ids,
        "missing_photo_ids": missing_ids,
        "prediction_ids": acceptable + ambiguous_ids,
        "acceptable_prediction_ids": acceptable,
        "acceptable_photo_ids": acceptable_photos,
        "acceptable_photo_count": acceptable_photo_count,
        "ambiguous_prediction_ids": ambiguous_ids,
        "ambiguous_photo_ids": ambiguous_photos,
        # Photos whose only evidence for this species is a guess for the full
        # picture, where Vireo located no animal behind the name.
        "whole_frame_photo_count": sum(
            1 for pid in predicted_ids if entry["rows_by_photo"][pid]["whole_frame"]
        ),
        # ``confidences`` can be empty when every credit-eligible row
        # was a minority frame whose raw label disagreed with the
        # consensus (see _pending_predictions_by_species). ``None`` renders as
        # ``formatPredictionConfidence(null)`` → "confidence unknown"
        # rather than inventing a 0% or misattributing a minority
        # frame's score to the consensus species.
        "min_confidence": (
            min(entry["confidences"]) if entry["confidences"] else None
        ),
        "max_confidence": (
            max(entry["confidences"]) if entry["confidences"] else None
        ),
    }


def _is_visual_collection(db: Database, collection_id: int | None) -> bool:
    """Whether Browse's first paint must show an empty grid for this scope."""
    # ``db.photos.list_page(collection_id=...)`` / ``count_filtered_photos`` both
    # expand only ``collections.rules`` — the same rules-only path guarded
    # elsewhere by ``reject_visual_collection``. A visual-only collection
    # stores ``rules: []``, so running it through that path here would
    # silently widen first paint to every library photo. The client's
    # ``bootstrapBrowse()`` calls ``filterByCollection()`` right after,
    # which reloads through ``/api/photos/query`` with the visual clause,
    # but the wrong grid still flashes between the two — and any failure
    # before ``filterByCollection()`` runs leaves the user staring at the
    # widened scope. Drop the ``collection_id`` from the photo query and
    # return an empty grid so the wrong data can never appear.
    # Folders/keywords/collections are still returned so the sidebar
    # bootstraps.
    if collection_id is not None:
        coll_row = db.collections.get(collection_id)
        if coll_row is not None and coll_row["visual_json"] is not None:
            return True
    return False


def create_browse_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    *,
    visual_scope: VisualScope,
    summary_cache: CatalogReadCache,
) -> Blueprint:
    """Build the browse, filter-bar and selection blueprint.

    ``visual_scope`` is the app's one ``VisualScope``: it owns the per-app
    query-text embedding cache, so the summary and typeahead routes must share
    ``create_app``'s instance rather than build their own. ``MAX_PER_PAGE``
    is the page-size cap shared with the ``/api/photos`` listing routes.
    ``services.prediction_ambiguity.ambiguous_prediction_ids`` is the one
    definition of "a bare Accept must not act on this prediction";
    ``batch-accept`` re-derives the same verdict under the prediction-decision
    lock, and the selection panel's split must match it.
    """
    blueprint = Blueprint("browse", __name__)

    # -- Browse grid --

    @blueprint.route("/api/browse/init")
    def api_browse_init() -> ResponseReturnValue:
        """Combined endpoint for browse page initial load — one request instead of five."""
        import config as cfg
        db = get_db()
        page = max(1, request.args.get("page", 1, type=int))
        default_per_page = config_value(cfg.load(), "photos_per_page")
        per_page = max(1, min(request.args.get("per_page", default_per_page, type=int), MAX_PER_PAGE))
        sort = request.args.get("sort", "date")
        folder_id = request.args.get("folder_id", None, type=int)
        collection_id = request.args.get("collection_id", None, type=int)
        focus_photo_id = request.args.get("focus_photo_id", None, type=int)
        # A focused deep link needs the requested photo itself to be a grid
        # item. If it is a hidden member of a stack, stack pagination cannot
        # express its position, so focused loads deliberately use ordinary
        # photo rows; the user can re-enable stacks after the handoff.
        stacks = request_bool_arg("stacks") and focus_photo_id is None

        # Keep the combined first-paint payload on one SQLite read snapshot.
        # Independent SELECT snapshots can straddle a background folder-health
        # commit and combine pre-transition photos/missing IDs with a
        # post-transition folder tree. Since the navbar poll may already have
        # completed, there is no guaranteed immediate observation to repair
        # that split response.
        db.begin()

        visual_first_paint = _is_visual_collection(db, collection_id)

        # Snapshot the library's missing-folder IDs so the client's
        # navbar can seed ``_missingFoldersLastIds`` from this init response.
        # Without a baseline, the first /api/folders/missing observation
        # returns false when a background ``MissingOriginals.folder_health_loop`` flip runs
        # between init and the poll — later polls then see the same IDs and
        # never dispatch, leaving Browse stuck showing the pre-flip state.
        #
        # This is the first read in the explicit transaction above, so every
        # photo / folder / keyword / collection read below shares the same
        # health snapshot. Ordering alone is insufficient: if the background
        # health loop commits after this query but before folders.tree(),
        # and the navbar's initial poll already finished, no immediate poll
        # remains to repair the mixed response.
        missing_folders = db.folders.missing()
        missing_folder_ids = [f["id"] for f in missing_folders]
        folder_health_version = missing_originals.get_folder_health_version(db)

        # First paint is scope-only (folder / collection / sort); metadata
        # filter deep links compile into the filter bar client-side, which
        # reloads through /api/photos/query once initialized (Phase 5 —
        # legacy per-field params removed from this endpoint).
        if visual_first_paint or request_bool_arg("defer_photos"):
            photos, total, underlying_total, stack_count = [], 0, 0, 0
            focus_index, focus_page = None, page
        else:
            scope: JsonDict = dict(folder_id=folder_id, collection_id=collection_id, sort=sort)
            try:
                photos, total, underlying_total, stack_count = _first_paint_photos(
                    db, cfg, stacks=stacks, page=page, per_page=per_page, **scope,
                )
                photos, focus_index, focus_page = _first_paint_focus(
                    db, photos, focus_photo_id,
                    page=page, per_page=per_page, **scope,
                )
            except _BadFirstPaintScope as exc:
                db.rollback()
                return json_error(str(exc), 400)
        folders = browse_queries.folder_tree(db, current_app.config["THUMB_CACHE_DIR"])
        keywords = db.keyword_tree.get_tree()
        collections = db.collections.list_all()

        photo_dicts = prepare_browse_photo_dicts(db, photos)
        collection_dicts = _first_paint_collection_dicts(db, collections)

        response_payload = {
            "photos": photo_dicts,
            "total": total,
            "page": page,
            "per_page": per_page,
            "folders": folders,
            "archive_version": archive_changes.version(db),
            "keywords": [dict(k) for k in keywords],
            "collections": collection_dicts,
            "missing_folder_ids": missing_folder_ids,
            # Photos the grid leaves out because their folder is offline. With
            # none left to show, the page says so and does not greet an empty library.
            "offline_photo_count": sum(f["photo_count"] for f in missing_folders),
            "folder_health_version": folder_health_version,
            "focus_index": focus_index,
            "focus_page": focus_page,
            # Browse checks this catalog key before removing a folder.
            "active_workspace_id": db.catalog_key,
            "active_workspace_name": (db.catalog_settings.get(db.catalog_key) or {"name": ""})["name"],
        }
        if stacks:
            response_payload["underlying_total"] = underlying_total
            response_payload["stack_count"] = stack_count
        response = jsonify(response_payload)
        # End the read transaction after every value in the response has been
        # materialized. rollback() is intentional: this endpoint is read-only
        # and it releases the snapshot without implying a write commit.
        db.rollback()
        return response

    @blueprint.route("/api/browse/summary")
    def api_browse_summary() -> ResponseReturnValue:
        db = get_db()
        claim_search_lane(db)
        folder_id = request.args.get("folder_id", None, type=int)
        collection_id = request.args.get("collection_id", None, type=int)
        # ``get_browse_summary`` narrows through ``_build_collection_query``,
        # which reads only ``collections.rules``. Without ``visual``, a saved
        # visual collection would silently widen the summary to every
        # metadata match. Browse itself clears
        # ``activeCollectionId`` when opening a collection into the filter
        # bar, so its ``/api/browse/summary`` calls never carry a visual
        # collection id; this guards direct API callers.
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err
        try:
            rules = request_rules_arg(db)
            visual = request_visual_arg()
            rules, _visual_info = visual_scope.apply_to_rules(
                db, rules, visual,
                collection_id=collection_id, folder_id=folder_id,
            )
        except ValueError as e:
            return json_error(str(e), 400)
        try:
            summary = browse_queries.get_browse_summary(
                db, folder_id=folder_id,
                collection_id=collection_id,
                rules=rules, cache=summary_cache if visual is None and not g.get("library_review") else None,
            )
        except ValueError as e:
            return json_error(str(e), 400)
        return jsonify(summary)

    @blueprint.route("/api/filters/fields")
    def api_filter_fields() -> ResponseReturnValue:
        """The filter field registry: one source of truth for the UI picker
        (labels, categories, types, operators, enum values, suggest flags).
        """
        return jsonify({"fields": fields_for_api()})

    @blueprint.route("/api/filters/shortcuts")
    def api_filter_shortcuts() -> ResponseReturnValue:
        """The configured quick-filter buttons for the filter bar's row.

        ``shortcuts`` is the stored list with the behavior the bar needs
        derived from each rule's shape (see filter_shortcuts.py); ``groups``
        is the same list split into the containers it renders; ``defaults``
        backs the Settings "restore the built-in buttons" action, so both
        sides read one definition of what the built-ins are.
        """
        import config as cfg

        shortcuts = filter_shortcuts.from_config(cfg.load())
        return jsonify({
            "shortcuts": shortcuts,
            "groups": filter_shortcuts.grouped(shortcuts),
            "defaults": filter_shortcuts.DEFAULT_SHORTCUTS,
        })

    @blueprint.post("/api/browse/species", defaults={"section": "species"})
    @blueprint.post("/api/browse/navigation/<section>")
    def api_species_navigation(section: str) -> ResponseReturnValue:
        """Available choices under the other constraints, including visual search."""
        if section not in ("species", "places", "dates", "folders"):
            return json_error("Unknown navigation section", 404)
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected a navigation scope", 400)
        scope = scope_from(db, body, json_error=json_error, visual_scope=visual_scope)
        if not isinstance(scope, PhotoScope):
            return scope
        workspace_id = db.catalog_key

        def compute() -> dict[str, object]:
            rows = db.collections.navigation_counts(section, scope)
            if section == "folders":
                return dict(folders=[dict(row) for row in rows], workspace_id=workspace_id)
            workspace = db.catalog_settings.get(workspace_id)
            if section == "species":
                tree = species_navigation(rows, catalog_names(db))
            else:
                tree = {"places": place_navigation, "dates": date_navigation}[section](rows)
            return dict(**tree, workspace_id=workspace_id, workspace=workspace["name"] if workspace else "")

        try:
            key = dict(scope.as_json(), workspace_id=workspace_id)
            if body.get("visual") is not None:
                key["visual"] = body["visual"]
            cache = None if g.get("library_review") else summary_cache
            return jsonify(read_navigation(db, cache, section, "browse", key, compute))
        except ValueError as exc:
            return json_error(str(exc), 400)

    @blueprint.route("/api/filters/values")
    def api_filter_values() -> ResponseReturnValue:
        """Typeahead values with live counts for a suggest-capable field.

        ``rules`` (JSON, optional) is the active expression minus the rule
        being edited, so counts answer "how many results would I get" under
        the user's other selections — never a global COUNT(*).
        ``folder_id``/``collection_id`` (optional) narrow the count set to
        the page-scope restriction Browse applies to ``/api/photos/query``,
        so a folder- or dashboard-collection-scoped Browse view shows
        typeahead counts that match its visible grid instead of the whole
        workspace.
        """
        db = get_db()
        field = request.args.get("field", "")
        if field not in SUGGEST_FIELDS:
            return json_error(f"field {field!r} does not support value suggestions", 400)
        raw_rules = request.args.get("rules")
        rules = []
        if raw_rules:
            try:
                rules = json.loads(raw_rules)
            except ValueError:
                return json_error("rules must be valid JSON", 400)
        q = request.args.get("q") or None
        folder_id = request.args.get("folder_id", None, type=int)
        collection_id = request.args.get("collection_id", None, type=int)
        # ``get_filter_field_values`` narrows counts through
        # ``_build_collection_query``, which reads only ``collections.rules``.
        # Without ``visual``, a saved visual collection would silently widen
        # the typeahead counts to every metadata match.
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err
        # Clamp ``limit`` to a positive bounded range. Werkzeug's ``type=int``
        # cheerfully parses ``?limit=0``/``?limit=-5`` (SQLite treats a
        # negative ``LIMIT`` as "no limit" and returns everything), and
        # ``?limit=999999`` on a large library would load an unbounded
        # suggestions list. Fallback to the 20-default when parsing fails.
        # The folder field uses the repository's 10,000 subtree-facet
        # allowance instead of the 500 default: the folder picker renders
        # a hierarchy of every library folder, not a 50-value preview,
        # and clamping to 500 silently truncates scoped folder lists past
        # that point.
        limit_raw = request.args.get("limit", 20, type=int)
        if limit_raw is None:
            limit_raw = 20
        limit_cap = 10000 if field == "folder" else 500
        limit = max(1, min(limit_raw, limit_cap))
        rules = inject_active_visual_model(db, rules)
        try:
            visual = request_visual_arg()
            rules, _visual_info = visual_scope.apply_to_rules(
                db, rules, visual,
                collection_id=collection_id, folder_id=folder_id,
            )
        except ValueError as exc:
            return json_error(str(exc), 400)
        try:
            values = db.collections.get_filter_field_values(
                field, rules=rules, q=q, limit=limit,
                folder_id=folder_id, collection_id=collection_id,
            )
        except ValueError as exc:
            return json_error(str(exc), 400)
        return jsonify({"field": field, "values": values})

    # -- Selection panel --

    @blueprint.route("/api/selection/keyword-suggestions", methods=["POST"])
    def api_selection_keyword_suggestions() -> ResponseReturnValue:
        """Return selected keywords and which selected photos carry each one."""
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids, err = parse_selection_photo_ids(db, body, json_error=json_error)
        if err is not None:
            return err

        # Row order doesn't matter: ``keywords`` is fully sorted below.
        keywords_by_photo = db.photo_keywords.get_for_photos(photo_ids)

        selected_count = len(photo_ids)
        by_keyword = {}
        for photo_id, photo_keywords in keywords_by_photo.items():
            for row in photo_keywords:
                entry = by_keyword.setdefault(
                    row["id"],
                    {
                        "id": row["id"],
                        "name": row["name"],
                        "type": row["type"],
                        "photo_ids": set(),
                    },
                )
                entry["photo_ids"].add(photo_id)

        keywords = []
        for entry in by_keyword.values():
            count = len(entry["photo_ids"])
            missing_count = selected_count - count
            present_photo_ids = [
                pid for pid in photo_ids if pid in entry["photo_ids"]
            ]
            missing_photo_ids = [
                pid for pid in photo_ids if pid not in entry["photo_ids"]
            ]
            item = {
                "id": entry["id"],
                "name": entry["name"],
                "type": entry["type"],
                "count": count,
                "missing_count": missing_count,
                "present_photo_ids": present_photo_ids,
                "missing_photo_ids": missing_photo_ids,
            }
            keywords.append(item)
        keywords.sort(
            key=lambda item: (-item["count"], item["name"].lower(), item["id"])
        )
        suggestions = [item for item in keywords if 0 < item["count"] < selected_count]
        return jsonify({
            "selected_count": selected_count,
            "keywords": keywords,
            "suggestions": suggestions,
        })

    @blueprint.route("/api/selection/prediction-suggestions", methods=["POST"])
    def api_selection_prediction_suggestions() -> ResponseReturnValue:
        """Aggregate pending predictions across a selection, grouped by species.

        The keyword panel next to this one answers "what have I already
        tagged"; this answers "what does the classifier think I should tag".
        Aggregation is by species match key rather than prediction id because
        each selected photo carries its own prediction row.

        Predictions the Browse panel must not offer a bare Accept for —
        those with an alternative sibling, or a disagreement/refinement
        against existing keywords — are returned separately in
        ``ambiguous_prediction_ids`` so the button can name the count it
        will actually act on. ``CORE_PHILOSOPHY.md`` forbids an "Accept on
        38" that quietly accepts 35.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids, err = parse_selection_photo_ids(db, body, json_error=json_error)
        if err is not None:
            return err

        # Apply the library's confidence floor, exactly as the single-photo
        # panel does. Without it a real catalog fills this list with 2%-and-up
        # noise wearing an actionable "Accept on 1" button. The hidden count
        # is reported rather than dropped.
        import config as cfg
        threshold = db.get_effective_config(cfg.load()).get(
            "classifier_confidence", 0.0
        ) or 0.0
        all_pending = db.predictions.get_rows(photo_ids=photo_ids, status="pending")
        pending = [
            row for row in all_pending if (row["confidence"] or 0.0) >= threshold
        ]
        below_threshold_count = len(all_pending) - len(pending)
        # Which of these rows a bare Accept must not touch — an alternative
        # sibling, or a disagreement/refinement against the photo's *current*
        # species keywords. Computed by the same helper ``batch-accept``
        # re-runs before writing, so the button's promise and the endpoint's
        # precondition cannot describe different sets.
        ambiguous_row_ids = ambiguous_prediction_ids(db, pending)

        from species_identity import SpeciesResolver
        resolver = SpeciesResolver(db=db)
        order = {pid: i for i, pid in enumerate(photo_ids)}
        by_key = _pending_predictions_by_species(
            resolver, pending, ambiguous_row_ids,
        )
        kids_by_key = _species_keyword_ids_by_key(db, resolver)

        results = []
        # No bucket is dropped for an empty ``entry["confidences"]``. Legacy
        # burst votes can select a consensus different from a row's raw
        # species label. Selecting only minority frames from such a burst
        # can therefore produce a valid bucket with no credited confidence.
        # ``SpeciesResolver.consensus`` supports those legacy votes today.
        #
        # The credit gate does not use raw-label scores for a different
        # consensus species. The bucket still reports the selected photos,
        # while ``None`` confidence renders as "confidence unknown" instead
        # of quoting one species' score beside another's name.
        for key, entry in by_key.items():
            results.append(
                _prediction_suggestion(db, key, entry, order, kids_by_key)
            )
        # Breadth first, then strength: the panel collapses to the top few, so
        # a species predicted on every selected photo at 100% must outrank one
        # predicted on the same photos at 20%.
        results.sort(key=lambda item: (
            -item["predicted_count"],
            -(item["max_confidence"] or 0.0),
            item["species"].lower(),
        ))
        return jsonify({
            "selected_count": len(photo_ids),
            "predictions": results,
            "threshold": threshold,
            "below_threshold_count": below_threshold_count,
        })

    @blueprint.route("/api/selection/wildlife-state", methods=["POST"])
    def api_selection_wildlife_state() -> ResponseReturnValue:
        """Aggregate wildlife_excluded state across the full selection.

        The browse panel may hold IDs that are not yet loaded into the
        client-side grid (e.g. after "Select all matching"), so the counts
        must be derived server-side or the batch include/exclude controls
        would silently omit off-page photos and hide the buttons that
        should still be available for them.

        Any submitted IDs that are missing or outside the library
        are reported as ``missing_count`` so the panel can surface an
        incomplete selection instead of implying the counts cover
        everything the user picked. Without that signal the state endpoint
        and the batch endpoint disagree on what "the selection" means and
        the panel can show actions for a subset that then fail when
        applied to the full list.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        raw_ids = body.get("photo_ids", [])
        if not isinstance(raw_ids, list):
            return json_error("photo_ids required")

        photo_ids = []
        seen = set()
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return json_error("photo_ids must be integers")
            if raw not in seen:
                photo_ids.append(raw)
                seen.add(raw)
        if not photo_ids:
            return jsonify({
                "requested_count": 0,
                "selected_count": 0,
                "included_count": 0,
                "excluded_count": 0,
                "missing_count": 0,
            })

        states = db.photo_review.wildlife_excluded_states(photo_ids)
        excluded = sum(1 for state in states.values() if state)
        included = len(states) - excluded

        accessible = included + excluded
        return jsonify({
            "requested_count": len(photo_ids),
            "selected_count": accessible,
            "included_count": included,
            "excluded_count": excluded,
            "missing_count": len(photo_ids) - accessible,
        })

    # -- Folder picker --

    @blueprint.route("/api/browse", methods=["GET"])
    def api_browse() -> ResponseReturnValue:
        """List subdirectories at a given path for folder browser."""
        from image_loader import is_excluded_scan_path
        path = request.args.get("path", os.path.expanduser("~"))
        # Reject macOS app-managed library bundles before any stat:
        # ``os.path.isdir`` on a ``.photoslibrary`` path — or a symlink to one
        # — itself trips the "access data from other apps" TCC prompt, and the
        # folder picker hits this listing endpoint before posting children to
        # ``/api/browse/photo-counts``, so the per-child guard there is too
        # late on its own.
        if is_excluded_scan_path(path):
            return json_error("path is not a valid directory")
        if not os.path.isdir(path):
            return json_error("path is not a valid directory")
        dirs = []
        try:
            for name in sorted(os.listdir(path), key=str.casefold):
                if name.startswith("."):
                    continue
                full = os.path.join(path, name)
                # Skip excluded bundles (and symlinks resolving to them)
                # before ``os.path.isdir`` would stat them.
                if is_excluded_scan_path(full):
                    continue
                if os.path.isdir(full):
                    dirs.append({"name": name, "path": full})
        except PermissionError:
            return json_error("permission denied", 403)
        return jsonify({"path": path, "dirs": dirs})

    @blueprint.route("/api/browse/photo-counts", methods=["POST"])
    def api_browse_photo_counts() -> ResponseReturnValue:
        """Return recursive photo-file counts for a list of folder paths.

        Used by the folder browser to show per-folder counts next to each
        subfolder so users can see which folders contain photos before
        selecting one.

        A count is a hint, not an import, so each folder gets
        ``PHOTO_COUNT_PATH_BUDGET_SECS`` and the request
        ``PHOTO_COUNT_REQUEST_BUDGET_SECS``: without them, browsing
        ``/Volumes`` counts every photo on the boot disk and the NAS share,
        holding a server thread for over a minute after the user moved on. A
        folder whose count ran out of time is listed in ``incomplete`` with
        the photos found so far (a lower bound); a folder never reached
        before the request budget ran out is left out of ``counts``.
        """
        body = request.get_json(silent=True) or {}
        paths = body.get("paths", [])
        file_types = body.get("file_types", [])
        if not isinstance(paths, list):
            return json_error("paths must be a list", 400)

        from image_loader import ScanCancelled, is_excluded_scan_path
        from ingest import discover_source_files

        ft = file_types if file_types else "both"
        counts = {}
        incomplete = []
        request_deadline = time.monotonic() + PHOTO_COUNT_REQUEST_BUDGET_SECS
        for p in paths:
            # Non-string entries (dicts, lists, numbers) can't be dict keys
            # and aren't valid paths — skip them rather than 500.
            if not isinstance(p, str):
                continue
            # Reject macOS app-managed library bundles before any stat:
            # ``os.path.isdir`` on a ``.photoslibrary`` path — or a symlink to
            # one — itself trips the "access data from other apps" TCC prompt,
            # and the folder browser sends every child of ``~/Pictures`` here
            # the moment the picker opens.
            if is_excluded_scan_path(p):
                counts[p] = 0
                continue
            if time.monotonic() >= request_deadline:
                break
            if not os.path.isdir(p):
                counts[p] = 0
                continue
            deadline = min(
                time.monotonic() + PHOTO_COUNT_PATH_BUDGET_SECS,
                request_deadline,
            )
            found = [0]

            def on_progress(_checked: int, found_so_far: int, found: list[int] = found) -> None:
                found[0] = found_so_far

            try:
                discovered = discover_source_files(
                    p, file_types=ft, recursive=True,
                    cancel_check=lambda deadline=deadline: time.monotonic() >= deadline,
                    progress_callback=on_progress,
                )
                counts[p] = len(discovered)
            except ScanCancelled:
                counts[p] = found[0]
                incomplete.append(p)
            except (OSError, PermissionError):
                counts[p] = 0
        return jsonify({"counts": counts, "incomplete": incomplete})

    @blueprint.route("/api/browse/mkdir", methods=["POST"])
    def api_browse_mkdir() -> ResponseReturnValue:
        """Create a new directory."""
        body = request.get_json(silent=True) or {}
        path = body.get("path", "")
        if not path:
            return json_error("path is required")
        if not os.path.isabs(path):
            return json_error("path must be absolute")
        try:
            os.makedirs(path, exist_ok=True)
        except OSError as e:
            return json_error(str(e), 500)
        return jsonify({"name": os.path.basename(path), "path": path})

    return blueprint
