"""Best photo of each species: ``/api/species-best`` and its choose route.

``GET /api/species-best`` lists the best photos of each species within a
scope (a folder, a collection, a universal-filter rule tree, or everything),
each with the decision that put its first photo there
(``species_best.build_species_best_payload``). ``distinct_bursts=1`` lists
only the best-ranked frame of each burst, and ``meta.missing_folders`` counts
the photos left out because their folder is marked missing.

``POST /api/species-best/choose`` records that one photo is the best of a
species among others (``services.species_choices.choose_best``): over the
photos named in ``over``, or over every other chosen photo of the species
within the scope sent. ``source`` and ``reason`` say who decided and why,
with the bounds a flag write has. A highlight leads the species everywhere,
so a reviewer sends ``check_library`` to be refused (409, code
``compare_library_first``) while the library holds strong photos of the
species the choice was not compared with (``services.library_rivals``).

Both are aliased under ``/api/v1`` for headless reviewers.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, TypeGuard

from flask import Blueprint, jsonify, request
from services import decision_history
from services.library_rivals import uncompared
from services.species_choices import MAX_CHOICE_OVER, PhotoScope, choose_best, contenders_in_scope
from services.visual_scope import VisualScope, coerce_collection_id, inject_active_visual_model, validate_visual_arg
from species_best import SpeciesBestQuery, build_species_best_payload
from web.photo_review import flag_provenance
from web.request_args import reject_visual_collection, request_bool_arg

if TYPE_CHECKING:
    from collections.abc import Mapping

    from db import Database
    from flask.typing import ResponseReturnValue
    from services.service_types import ErrorResponse, JsonDict, JsonError
    from web.web_types import GetDb, SuggestEdits


def _valid_photo_id(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and 0 < value < 2**63


def scope_from(
    db: Database, values: Mapping[str, object], *, json_error: JsonError,
    visual_scope: VisualScope | None = None, include_offline: bool = False,
) -> PhotoScope | ErrorResponse:
    """The scope named by ``folder_id`` / ``collection_id`` / ``rules``, or
    the 400 response saying what is wrong with them. ``rules`` may be a JSON
    string (a query parameter) or an already-parsed tree (a JSON body).

    ``include_offline`` makes the scope hold the photos in folders that are
    not reachable, including the ones a visual search matches."""
    raw_folder = values.get("folder_id")
    folder_id = None
    if raw_folder not in (None, ""):
        if isinstance(raw_folder, bool) or not isinstance(raw_folder, (int, str)):
            return json_error("folder_id must be an integer", 400)
        try:
            folder_id = int(raw_folder)
        except ValueError:
            return json_error("folder_id must be an integer", 400)
    if folder_id is not None and not 0 < folder_id < 2**63:
        return json_error("Invalid folder", 400)
    collection_id = coerce_collection_id(values.get("collection_id"))
    if collection_id is False or (collection_id is not None and not 0 < collection_id < 2**63):
        return json_error("collection_id must be a positive integer", 400)
    if visual_scope is None:
        invalid = reject_visual_collection(db, collection_id, json_error=json_error)
        if invalid is not None:
            return invalid
    rules = values.get("rules")
    if isinstance(rules, str):
        if not rules.strip():
            rules = None
        else:
            try:
                rules = json.loads(rules)
            except ValueError:
                return json_error("rules must be valid JSON", 400)
    if rules is not None:
        rules = inject_active_visual_model(db, rules)
    if visual_scope is not None and collection_id is not None:
        row = db.collections.get(collection_id)
        if row is None:
            return json_error("Collection not found in the library", 404)
        if row["visual_json"] is not None:
            try:
                visual = validate_visual_arg(json.loads(row["visual_json"]))
                rules, info = visual_scope.apply_to_rules(
                    db, rules, visual, collection_id=collection_id, folder_id=folder_id,
                    include_offline_folders=include_offline,
                )
            except ValueError as exc:
                return json_error(str(exc), 400)
            if not info or info["status"] != "ok":
                return json_error("Visual search is unavailable for this collection", 400)
    if visual_scope is not None and values.get("visual") is not None:
        raw = values.get("visual")
        try:
            visual = validate_visual_arg(json.loads(raw) if isinstance(raw, str) else raw)
            rules, info = visual_scope.apply_to_rules(
                db, rules, visual, collection_id=collection_id, folder_id=folder_id,
                include_offline_folders=include_offline,
            )
        except ValueError as exc:
            return json_error(str(exc), 400)
        if not info or info["status"] != "ok":
            return json_error("Visual search is unavailable for this view", 400)
    return PhotoScope(
        folder_id=folder_id,
        collection_id=collection_id if isinstance(collection_id, int) else None,
        rules=rules, include_offline=include_offline,
    )


def _parse_over(body: JsonDict) -> tuple[list[int] | None, str | None]:
    """``(over, None)`` (None when absent), or ``(None, message)``."""
    raw = body.get("over")
    if raw is None:
        return None, None
    if not isinstance(raw, list) or not all(_valid_photo_id(v) for v in raw):
        return None, "over must be a list of photo ids"
    over = list(dict.fromkeys(raw))
    if len(over) > MAX_CHOICE_OVER:
        return None, f"over may name at most {MAX_CHOICE_OVER} photos"
    return over, None


def _photos_error(db: Database, photo_ids: list[int]) -> tuple[str, int] | None:
    """``(message, status)`` when a photo is unknown or outside the library."""
    found = db.photos.existing_ids(photo_ids)
    missing = [pid for pid in photo_ids if pid not in found]
    if missing:
        return f"Unknown photo ids: {missing}", 404
    workspace_id = db.catalog_key
    outside = [
        pid for pid in photo_ids
        if not db.workspace_folders.photo_in_workspace(pid, workspace_id)
    ]
    if outside:
        return f"Photo ids do not belong to the library: {outside}", 403
    return None


def _library_refusal(
    db: Database, species: str, photo_id: int, over: list[int] | None, scope: PhotoScope,
) -> ResponseReturnValue | None:
    """The 409 naming the library's photos the choice was not compared with."""
    beaten = over if over is not None else contenders_in_scope(db, species, scope)
    rivals = uncompared(db, species, photo_id, beaten)
    if not rivals:
        return None
    ids = ", ".join(str(rival["id"]) for rival in rivals)
    also = [pid for pid in beaten if pid != photo_id]
    if over is not None:
        retry = "with these ids and the ones you already compared in over."
    else:
        retry = "with these ids in over"
        if also:
            retry += f", and the highlights it was already chosen over: {', '.join(map(str, also[:MAX_CHOICE_OVER]))}"
        retry += "."
    if not scope.is_everything:
        retry += (" Leave out folder_id, collection_id, rules and dates, which cannot be combined with over. "
                  "Only the photos in over are then recorded as beaten.")
    if len(also) + len(rivals) > MAX_CHOICE_OVER:
        # The list may already hold some of the photos the first choice needs.
        first = ", ".join(str(rival["id"]) for rival in uncompared(db, species, photo_id, ()))
        retry += (f" over holds at most {MAX_CHOICE_OVER} ids: send {first} first, with as many of the others "
                  "as fit, then make the same choice again over the rest.")
    return jsonify({
        "error": (
            f"Nothing was saved. A highlight leads {species} across the whole library, and photo {photo_id} "
            f"was not compared with these strong photos from other days: {ids}. View them. If {photo_id} is "
            f"still the best, send the choice again {retry} If one of these is better, choose it instead, "
            "or leave the species as it is."
        ),
        "code": "compare_library_first",
        "compare_with": rivals,
    }), 409


def create_species_best_blueprint(
    get_db: GetDb, json_error: JsonError, *, suggest_edits: SuggestEdits | None = None,
) -> Blueprint:
    """Build the best-photo-of-each-species blueprint."""
    blueprint = Blueprint("species_best", __name__)

    @blueprint.route("/api/species-best")
    def api_species_best() -> ResponseReturnValue:
        db = get_db()
        scope = scope_from(db, request.args, json_error=json_error)
        if not isinstance(scope, PhotoScope):
            return scope
        species = (request.args.get("species") or "").strip() or None
        query = SpeciesBestQuery(
            scope=scope,
            species=species,
            per_species=request.args.get("per_species", 1, type=int),
            include_unconfirmed=request_bool_arg("include_unconfirmed"),
            distinct_bursts=request_bool_arg("distinct_bursts"),
            confidence_threshold=request.args.get(
                "confidence_threshold", 0.70, type=float,
            ),
        )
        try:
            payload = build_species_best_payload(db, query)
        except ValueError as exc:
            return json_error(str(exc), 400)
        return jsonify(payload)

    @blueprint.route("/api/species-best/choose", methods=["POST"])
    def api_species_best_choose() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("JSON object body required", 400)
        species = body.get("species")
        species = species.strip() if isinstance(species, str) else ""
        species = db.keyword_taxa.resolve_species_display(species) if species else ""
        if not species:
            return json_error("species required", 400)
        photo_id = body.get("photo_id")
        if not _valid_photo_id(photo_id):
            return json_error("photo_id must be an integer", 400)
        over, error = _parse_over(body)
        if error:
            return json_error(error, 400)
        provenance, error = flag_provenance(body)
        if provenance is None:
            return json_error(error or "invalid source or reason", 400)
        scope = scope_from(db, body, json_error=json_error)
        if not isinstance(scope, PhotoScope):
            return scope
        if over is not None and not scope.is_everything:
            return json_error(
                "send over (the photos it was chosen over) or a scope "
                "(folder_id, collection_id, rules), not both", 400,
            )
        photos_error = _photos_error(db, [photo_id, *(over or [])])
        if photos_error:
            return json_error(*photos_error)
        if not db.species_curation.photo_is_life_list_preference_eligible(
            species, photo_id,
        ):
            return json_error(
                f"photo {photo_id} is not a confirmed, unrejected photo of "
                f"{species}; confirm the species on it first", 400,
            )
        source, reason = provenance
        try:
            refusal = (
                _library_refusal(db, species, photo_id, over, scope)
                if body.get("check_library") is True else None
            )
            if refusal is not None:
                return refusal
            with decision_history.highlight(db, species, "Chose best photo", source=source, reason=reason):
                choice = choose_best(
                    db, species, photo_id, over=over, scope=scope,
                    source=source, reason=reason,
                )
        except ValueError as exc:
            return json_error(str(exc), 400)
        if suggest_edits is not None:
            suggest_edits(db, [photo_id], "Suggested edits for new highlights")
        return jsonify({"ok": True, **choice})

    return blueprint
