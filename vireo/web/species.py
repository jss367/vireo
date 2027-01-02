"""Species name lookups: the accepted-species list and name autocomplete.

``/api/species`` lists species with accepted predictions in the
library; ``/api/species/search`` suggests names for hand-tagging from the
active label sets plus existing species keywords.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from typing import TYPE_CHECKING, cast

from db import text_search_match
from ebird_names import catalog_names
from flask import Blueprint, jsonify, request
from services.edit_history import run_atomic_edit
from web.request_args import request_bool_arg

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import ErrorResponse, JsonDict, JsonError
    from web.web_types import GetDb

log = logging.getLogger(__name__)


def create_species_blueprint(get_db: GetDb, json_error: JsonError, db_path: str) -> Blueprint:
    """Build the species blueprint.

    Only the database accessor is injected; label sets and the text matcher
    are imported directly.
    """
    blueprint = Blueprint("species", __name__)

    @blueprint.post("/api/photos/<int:photo_id>/species/<int:keyword_id>/provenance")
    def api_species_provenance(photo_id: int, keyword_id: int) -> ResponseReturnValue:
        """Update one existing assignment's evidence as an undoable decision."""
        from services.species_provenance import validate_provenance
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return jsonify({"error": "request body must be a JSON object"}), 400
        # Serialize with label removal/replacement and keep evidence validation
        # and the history snapshot in the same transaction.
        if not all(0 < key < 2**63 for key in (photo_id, keyword_id)):
            return jsonify({"error": "photo and keyword IDs must be positive signed 64-bit integers"}), 400
        def review() -> ResponseReturnValue:
            if not db.photos.get(photo_id, verify_workspace=True):
                return jsonify({"error": "photo not found"}), 404
            assignments = db.species_provenance.assignments(photo_id)
            assignment = next((a for a in assignments if a['keyword_id'] == keyword_id), None)
            if assignment is None:
                return jsonify({"error": "species assignment not found"}), 404
            try:
                provenance = validate_provenance(db, [photo_id], body, existing_assignment=assignment)
            except ValueError as exc:
                return jsonify({"error": str(exc)}), 400
            # Not None: ``assignment`` is this photo_keywords row, read in the
            # same write transaction.
            before = cast("JsonDict", db.species_provenance.state(photo_id, keyword_id))
            if before['species_provenance'] and json.loads(before['species_provenance']) == provenance:
                return jsonify({"ok": True, "species_assignments": assignments})
            db.species_provenance.set(photo_id, keyword_id, provenance)
            after = db.species_provenance.state(photo_id, keyword_id)
            db.record_edit(
                'species_provenance', f"Updated species evidence for {assignment['species']}",
                str(keyword_id), [{'photo_id': photo_id,
                    'old_value': json.dumps({'keyword_id': keyword_id, 'state': before}),
                    'new_value': json.dumps({'keyword_id': keyword_id, 'state': after})}],
                source=provenance.get('reviewer'), reason=provenance.get('reason'),
            )
            return jsonify({"ok": True, "species_assignments": db.species_provenance.assignments(photo_id)})

        try:
            db.begin_immediate()
        except sqlite3.OperationalError:
            return jsonify({"error": "Another review decision is in progress; try again"}), 503
        # The unit adopts the BEGIN IMMEDIATE just taken; a refusal rolls back.
        return run_atomic_edit(db, review)

    @blueprint.get("/api/species/assignment-conflicts")
    def outstanding_assignment_conflicts() -> ResponseReturnValue:
        db = get_db()
        return jsonify(assignments=db.species_provenance.outstanding_reviews(db.catalog_key))

    @blueprint.post("/api/photos/<int:photo_id>/species/<int:keyword_id>/review")
    def review_assignment(photo_id: int, keyword_id: int) -> ResponseReturnValue:
        from services import assignment_reviews, prediction_decisions
        from services.identity_alternatives import IdentityHistoryConflict, refresh_species_caches

        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or max(photo_id, keyword_id) >= 2**63:
            return json_error('Invalid assignment review request')

        def write() -> JsonDict | ErrorResponse:
            ws = body.get('observed_workspace_id')
            if type(ws) is not int or ws != db.catalog_key or ws != db.catalog_key:
                return json_error('The library changed. Reload before reviewing.', 409)
            if not db.photos.get(photo_id, verify_workspace=True):
                return json_error('Photo not found', 404)
            try:
                return {'entry_id': assignment_reviews.decide(db, photo_id, keyword_id, body)}
            except ValueError as exc:
                return json_error(str(exc))
            except IdentityHistoryConflict as exc:
                return json_error(str(exc), 409)
        result = prediction_decisions.under_prediction_decision_lock(db, write, json_error=json_error)
        if not isinstance(result, dict):
            return result
        if body.get('action') in ('amend', 'remove'):
            result['pipeline_cache_stale'] = bool(refresh_species_caches(db, os.path.dirname(db_path), [photo_id]))
        return jsonify(result)

    @blueprint.route("/api/species")
    def api_species() -> ResponseReturnValue:
        db = get_db()
        species = db.photo_species.get_accepted_species()
        return jsonify({"species": species})

    @blueprint.route("/api/species/search")
    def api_species_search() -> ResponseReturnValue:
        """Search species names from active label sets for autocomplete."""
        q = request.args.get("q", "").strip()
        match_case = request_bool_arg("match_case")
        whole_word = request_bool_arg("whole_word")
        if len(q) < 2:
            return jsonify([])

        from labels import get_active_labels, normalized_label_set

        matches = []
        seen = set()
        for label_set in get_active_labels():
            labels_file = label_set.get("labels_file", "")
            if not labels_file or not os.path.exists(labels_file):
                continue
            try:
                # The normalized set, not the raw file: a prompt
                # classification refuses to attribute must not be offered
                # for hand-tagging either, and the qualified spellings are
                # what predictions will be named. A hybrid cross is the
                # exception: the classifier is never asked for one, so
                # tagging by hand is the only way to record it.
                normalized = normalized_label_set(label_set)
                for name in (*normalized, *normalized.hybrid_crosses):
                    name_key = name.casefold()
                    if (
                        text_search_match(name, q, match_case, whole_word)
                        and name_key not in seen
                    ):
                        seen.add(name_key)
                        matches.append(name)
                        if len(matches) >= 20:
                            break
            except Exception:
                # broad: one unreadable label set must not break autocomplete.
                log.warning("Could not read label set %s for species search", labels_file, exc_info=True)
            if len(matches) >= 20:
                break

        # Also search existing species keywords in the database
        db = get_db()
        for kw_name in db.keyword_taxa.species_names_matching(q, match_case, whole_word):
            name_key = kw_name.casefold()
            if name_key not in seen:
                seen.add(name_key)
                matches.append(kw_name)

        # A pick writes a keyword. Offer the existing catalog spelling for
        # an alias hit, so the search cannot create a second tag for the bird.
        matched = {tid for tid, name in catalog_names(db).items() if text_search_match(name, q, match_case, whole_word)}
        if matched:
            for keyword in db.species_curation.get_life_list_keywords():
                if keyword["taxon_id"] in matched:
                    matched.remove(keyword["taxon_id"])
                    name = keyword["species"]
                    if name.casefold() not in seen:
                        seen.add(name.casefold())
                        matches.append(name)
        if db.catalog_key:
            from video_sightings import confirmed_rows

            for row in confirmed_rows(db):
                name = row["species"]
                if name.casefold() not in seen and any(
                    text_search_match(field, q, match_case, whole_word)
                    for field in (name, row["scientific_name"], row["common_name"]) if field
                ):
                    seen.add(name.casefold())
                    matches.append(name)
        return jsonify(matches[:20])

    return blueprint
