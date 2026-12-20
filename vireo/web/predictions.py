"""Prediction review: listing, Compare, and the accept/reject decisions.

* ``/api/predictions`` lists predictions (optionally scoped to a collection,
  rules, a visual search or explicit ``photo_ids``) with nested alternatives
  and the current-keyword ambiguity verdict; ``/api/predictions/compare`` is
  the side-by-side Compare payload; ``/api/predictions/group/<id>`` reads one
  burst group.
* The decision routes -- ``<id>/accept``, ``<id>/accept-subject``,
  ``<id>/reject``, ``<id>/reviewed``, ``<id>/replace-keywords``,
  ``batch-accept``, ``batch-reject`` and ``group/apply`` -- write
  ``prediction_review`` state, so each takes the shared prediction-decision
  lock through ``services.prediction_decisions`` (``PREDICTION_DECISION_ROUTES``
  there lists them by view name, so renaming a view breaks the match).
"""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, Any, cast

import id_conflicts
from db import Database
from flask import Blueprint, jsonify, request
from keyword_normalization import keyword_match_key
from photo_payload import (
    attach_nested_edit_recipes,
    attach_species_representatives,
    render_key_for_recipe,
)
from services import keyword_tagging, prediction_decisions, review_decisions
from services.edit_history import prediction_status_item
from services.pending_changes import queue_keyword_add
from services.prediction_ambiguity import ambiguous_prediction_ids, effective_category_resolver, prediction_is_ambiguous
from services.prediction_evidence import DECISIONS, attach_prediction_evidence
from services.review_cards import (
    ReviewCardConflict,
    accept_review_card,
    attach_review_cards,
    reject_review_card,
    validate_review_card,
)
from services.visual_scope import inject_active_visual_model
from web.request_args import (
    MAX_SELECTION_PHOTOS,
    parse_selection_photo_ids,
    reject_visual_collection,
    request_rules_arg,
    request_visual_arg,
    too_many_photo_ids,
)

if TYPE_CHECKING:
    from sqlite3 import Row

    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.edit_history import HistoryItem
    from services.service_types import ErrorResponse, JsonDict, JsonError
    from services.visual_scope import RuleTree, VisualScope
    from web.web_types import AppConfig, GetDb


log = logging.getLogger(__name__)

def _request_photo_ids_arg() -> list[int] | None:
    """Parse the optional ``photo_ids`` query param (comma-separated ints).

    Returns None when absent so callers keep their unscoped behaviour, and
    raises ValueError on a malformed value so a typo surfaces as a 400
    rather than silently widening the query to the whole workspace.

    Capped at the same 1000 ids ``parse_selection_photo_ids`` allows:
    ``/api/predictions`` runs one ``photo_in_workspace`` query per id, so
    an unbounded list turns a single GET into unbounded database work.
    """
    raw = request.args.get("photo_ids")
    if raw is None or raw.strip() == "":
        return None
    ids = []
    seen = set()
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            pid = int(part)
        except ValueError as exc:
            raise ValueError("photo_ids must be integers") from exc
        if pid not in seen:
            ids.append(pid)
            seen.add(pid)
    if not ids:
        raise ValueError("photo_ids must contain at least one id")
    if len(ids) > MAX_SELECTION_PHOTOS:
        raise ValueError(too_many_photo_ids(len(ids), MAX_SELECTION_PHOTOS))
    return ids


def _species_replacement_taxonomy() -> Any:
    """The local taxonomy a replace-species accept compares neighbours with.

    Loaded once per accept, not per photo. ``None`` (no readable taxonomy
    file) degrades replace-species to protecting exact-name keywords only,
    and the warning says so.
    """
    from taxonomy import load_local_taxonomy

    try:
        taxonomy = load_local_taxonomy()
    except (OSError, ValueError):
        log.warning(
            "Taxonomy unavailable for species replacement; "
            "protecting only exact-name keywords",
            exc_info=True,
        )
        return None
    if taxonomy is None:
        log.warning(
            "No readable taxonomy for species replacement; "
            "protecting only exact-name keywords",
        )
    return taxonomy


def create_predictions_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    config: AppConfig,
    *,
    visual_scope: VisualScope,
) -> Blueprint:
    """Build the prediction listing, Compare and review-decision blueprint.

    ``config`` is ``app.config``, read at request time for Compare's
    ``ID_CONFLICTS_SNAPSHOTS`` store. ``visual_scope`` is the app's one
    ``VisualScope`` (it owns the per-app query-text embedding cache), so the
    listing shares ``create_app``'s instance rather than building its own.

    ``services.prediction_ambiguity`` is the one definition of "a bare Accept
    must not act on this prediction"; the browse blueprint's selection panel
    uses the same ``ambiguous_prediction_ids`` so its split matches what
    ``batch-accept`` re-derives under the lock here.
    """
    blueprint = Blueprint("predictions", __name__)

    def _query_predictions_with_alternatives(
        db: Database, collection_id: int | None, explicit_photo_ids: list[int] | None, status: str | None,
        rules: RuleTree | None,
    ) -> tuple[list[Row], list[Row]]:
        """The Review queue's predictions and their nested alternatives.

        Returns ``(preds, alt_preds)``; raises ``ValueError`` on a bad rule.
        """
        if collection_id:
            photos = db.collections.get_photos(collection_id, per_page=999999)
            photo_ids = [p["id"] for p in photos]
            # An explicit ``photo_ids`` narrows the collection rather than
            # replacing it, so a Browse panel opened inside a collection
            # can't surface a photo the collection excludes.
            if explicit_photo_ids is not None:
                allowed = set(photo_ids)
                photo_ids = [
                    pid for pid in explicit_photo_ids if pid in allowed
                ]
            preds = (
                db.predictions.get_rows(photo_ids=photo_ids, status=status, rules=rules)
                if photo_ids
                else []
            )
        else:
            preds = db.predictions.get_rows(
                photo_ids=explicit_photo_ids, status=status, rules=rules,
            )

        # Fetch alternatives to attach to their parent predictions.
        # Constrain by the returned parents' photo_ids and skip ``rules``
        # for this lookup: row-level parent predicates (e.g.
        # ``prediction_confidence >= 0.8`` or
        # ``prediction_status is pending``) evaluate against each row's
        # own values, so alternatives — whose status is
        # ``alternative`` and whose confidence/species usually differ
        # from the matching parent — would otherwise be dropped by
        # ``filter_prediction_rows_by_rules`` before ``alts_by_key`` is
        # built. The parent would then render with an empty
        # ``alternatives`` list and the user could not accept an
        # alternate species in that filtered view. The
        # ``(detection_id, model)`` key in ``alts_by_key`` already
        # restricts attachment to alternatives whose parent is in
        # ``preds``, so no extra rows leak into the response.
        alt_preds = []
        if not status or status == "pending":
            parent_photo_ids = list({
                p["photo_id"] for p in preds
                if p["photo_id"] is not None
            })
            if parent_photo_ids:
                alt_preds = db.predictions.get_rows(
                    photo_ids=parent_photo_ids, status="alternative",
                )
        return preds, alt_preds

    def _enrich_prediction_rows(db: Database, preds: list[Row], alt_preds: list[Row]) -> list[JsonDict]:
        """Enrich top-level predictions and nest their alternatives under them."""
        from species_identity import SpeciesResolver, resolved_prediction_taxonomy
        resolver = SpeciesResolver(db=db)

        # Index alternatives by (detection_id, model)
        alts_by_key: dict[tuple[object, object], list[JsonDict]] = {}
        for a in alt_preds:
            ad = dict(a)
            key = (ad["detection_id"], ad["model"])
            alts_by_key.setdefault(key, []).append({
                "id": ad["id"],
                "species": ad["species"],
                "confidence": ad["confidence"],
                **resolved_prediction_taxonomy(ad, resolver),
            })

        # Enrich predictions and attach alternatives
        results = []
        pred_dicts = [dict(p) for p in preds]
        attach_species_representatives(db, pred_dicts)
        recipes_by_photo = db.edits.get_photo_recipes({
            pid for p in pred_dicts if (pid := p.get("photo_id")) is not None
        })
        # Same recomputation as the selection aggregator: the stored
        # ``category`` is a classify-time snapshot, so a keyword added
        # after classification leaves it stale. Compare each pending
        # prediction against the CURRENT species keywords on its photo and
        # expose the fresh disposition as ``effective_category`` so
        # Browse's single-photo panel can route now-conflicting predictions
        # to Review instead of offering a bare Accept.
        pending_photo_ids = {
            d.get("photo_id") for d in pred_dicts
            if d.get("status") != "alternative" and d.get("photo_id") is not None
        }
        effective_category_of = effective_category_resolver(
            db, pending_photo_ids,
        )
        for d in pred_dicts:
            if d.get("status") == "alternative":
                continue  # alternatives are nested, not top-level
            d["edit_recipe"] = recipes_by_photo.get(d["photo_id"])
            d["render_key"] = render_key_for_recipe(d["edit_recipe"])
            # Species the accept path will actually apply. For an ordinary
            # prediction this is the row's own species; for a grouped/burst
            # prediction whose frames disagree, ``accept_prediction`` derives
            # the burst consensus from ``individual`` vote counts. The Browse
            # panel labels and groups rows by this so a Sparrow frame in a
            # majority-Robin burst never surfaces a Sparrow row whose Accept
            # actually tags Robin. Computed before the comparison below
            # because that species is the one that would land on the photo.
            identity = resolver.consensus(d)
            d["consensus_species"] = identity.display_name
            d["consensus_species_key"] = identity.key
            d["species_key"] = resolver.prediction(d).key
            # A custom-label row's stored taxonomy may be another species'
            # guess; the payload carries the label's resolved binomial.
            d.update(resolved_prediction_taxonomy(d, resolver))
            effective_category = (
                effective_category_of(
                    d.get("photo_id"), d.get("consensus_species"), identity,
                    d.get("detection_id"),
                )
                if effective_category_of is not None else None
            )
            d["effective_category"] = effective_category
            if prediction_is_ambiguous(effective_category, d.get("category")):
                # Name only the keywords this detection was compared
                # against: another subject's species is not something this
                # prediction disagrees with. Without a fresh comparison,
                # fall back to every species keyword on the photo.
                if effective_category_of is not None:
                    d["existing_species"] = effective_category_of.compared_species(
                        d.get("photo_id"), d.get("detection_id"),
                    )
                else:
                    keywords = db.photo_keywords.get_for_photo(d["photo_id"])
                    d["existing_species"] = [
                        k["name"] for k in keywords
                        if db.keyword_taxa.is_species(k["id"])
                    ]
            # Attach alternatives
            key = (d.get("detection_id"), d.get("model"))
            d["alternatives"] = alts_by_key.get(key, [])
            results.append(d)
        return results

    def _attach_photo_states(db: Database, response: JsonDict, explicit_photo_ids: list[int]) -> None:
        """Add per-photo ``photo_states`` and ``match_states`` to ``response``."""
        response["photo_states"] = {
            str(pid): state
            for pid, state in db.predictions.get_states(explicit_photo_ids).items()
        }
        # Whether the best label in the list actually matched, per photo.
        # A prediction row carries a softmax confidence, which is a
        # ranking within the list and cannot distinguish "this is a chat"
        # from "nothing here is a chat, but this is closest". Sent with the
        # same per-photo gating as photo_states: Browse's panel shows one
        # photo, Review asks for the entire queue and must not pay for it.
        import config as cfg
        import match_confidence
        effective_cfg = db.get_effective_config(cfg.load())
        response["match_states"] = {
            str(pid): match_confidence.summarize_photo(
                db.model_runs.get_match_scores_for_photo(pid),
                effective_cfg,
                unscored_current_runs=(
                    db.model_runs.get_unscored_current_prediction_runs(pid)
                ),
            )
            for pid in explicit_photo_ids
        }

    @blueprint.route("/api/predictions")
    def api_predictions() -> ResponseReturnValue:
        db = get_db()
        collection_id = request.args.get("collection_id", None, type=int)
        status = request.args.get("status", None)
        # Browse's detail panel asks for one photo's predictions. Reusing this
        # route rather than adding a per-photo one keeps a single definition of
        # "a prediction" — latest-fingerprint dedup, nested alternatives and
        # ``existing_species`` enrichment all come along, so the Browse panel
        # can never disagree with Review about what is pending.
        try:
            explicit_photo_ids = _request_photo_ids_arg()
        except ValueError as e:
            return json_error(str(e), 400)
        if explicit_photo_ids is not None:
            for pid in explicit_photo_ids:
                if not db.workspace_folders.photo_in_workspace(pid, db.require_workspace_id()):
                    return json_error(
                        f"Photo {pid} does not belong to the active workspace",
                        403,
                    )
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err
        try:
            rules = request_rules_arg()
            visual = request_visual_arg()
            # Fill in the active visual model on any UI-emitted
            # ``has_visual_index`` rule that omits it. /api/photos/query
            # already injects here; the Review GET path must do the same
            # so a workspace with stale embeddings from an inactive model
            # doesn't include predictions for photos that aren't indexed
            # by the currently-active visual model.
            rules = inject_active_visual_model(rules)
            # Forward ``collection_id`` so ``visual_info`` (matched /
            # candidates / indexed) describes the collection-scoped Review
            # queue the filter bar chip is showing — not a workspace-wide
            # proxy that misrepresents the actual queue and also wastes
            # embedding work on photos outside it.
            rules, visual_info = visual_scope.apply_to_rules(
                db, rules, visual, collection_id=collection_id,
            )
        except ValueError as e:
            return json_error(str(e), 400)
        page_info: JsonDict = {}
        page_ids = explicit_photo_ids
        if "after_photo" in request.args:
            after = request.args.get("after_photo", type=int)
            size = request.args.get("page_size", type=int) if "page_size" in request.args else 64
            workspace = db.require_workspace_id()
            if (after is None or after < 0 or after >= 2**63 or size is None or not 1 <= size <= 512
                    or collection_id or explicit_photo_ids is not None or rules or visual or status):
                return json_error("Invalid workspace prediction page", 400)
            if after and request.args.get("workspace_id", type=int) != workspace:
                return json_error("Workspace changed. Reload Review.", 409)
            ids = db.predictions.review_photo_page(after, size + 1)
            page_ids = ids[:size]
            page_info = {"workspace_id": workspace, "next_photo": ids[size - 1] if len(ids) > size else None}
        try:
            preds, alt_preds = _query_predictions_with_alternatives(
                db, collection_id, page_ids, status, rules,
            )
        except ValueError as e:
            return json_error(str(e), 400)

        results = _enrich_prediction_rows(db, preds, alt_preds)
        attach_review_cards(results)
        if request.args.get('evidence') == '1':
            import config as cfg
            attach_prediction_evidence(db, results, db.get_effective_config(cfg.load()))
        # Surface the visual clause's status so the Review filter bar's
        # visual chip can warn on fallback. Without this the chip would
        # advertise a visual search while Accept All / bulk operations ran
        # over the broadened metadata-only prediction set. Response is a
        # dict envelope so the field can travel alongside the list;
        # callers unwrap ``data.predictions``.
        response: JsonDict = {"predictions": results, **page_info}
        if visual_info is not None:
            response["visual"] = visual_info
        # Only the per-photo callers (Browse's detail panel) need this, and
        # only they can afford it — Review asks for the whole workspace queue.
        # Without it an empty list is ambiguous: "never classified" and
        # "classified, found nothing" would render identically.
        if explicit_photo_ids is not None:
            _attach_photo_states(db, response, explicit_photo_ids)
        return jsonify(response)

    @blueprint.route('/api/detections/<int:detection_id>/evidence-review', methods=['POST'])
    def api_detection_evidence_review(detection_id: int) -> ResponseReturnValue:
        """Save subject uncertainty independently of species decisions and flags."""
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error('Expected an object')
        decision = body.get('decision')
        if not isinstance(decision, str) or decision not in DECISIONS:
            return json_error('Unknown evidence decision')
        revision = body.get('observed_revision')
        if type(revision) is not int or revision < 0:
            return json_error('observed_revision must be a nonnegative integer')
        db = get_db()

        def save() -> ErrorResponse | Response:
            if type(body.get('observed_workspace_id')) is not int or (
                body['observed_workspace_id'] != db.require_workspace_id()
                or body['observed_workspace_id'] != db.workspaces.most_recently_opened_id()
            ):
                return json_error('Workspace changed; reload Review', 409)
            current = db.predictions.evidence_review(detection_id)
            if current is None:
                return json_error('Detection not found in the active workspace', 404)
            if current['revision'] != revision:
                return json_error('Subject assessment changed; reload Review', 409)
            db.predictions.set_evidence_review(detection_id, decision)
            return jsonify({'ok': True, 'decision': decision, 'revision': revision + 1})

        return prediction_decisions.under_prediction_decision_lock(db, save, json_error=json_error)

    _COMPARE_MAX_PER_PAGE = 200

    def _compare_photo_ids(name: str = "photo_id") -> tuple[None, None] | tuple[None, ErrorResponse] | tuple[list[int], None]:
        """Parse repeated photo id args, or ``(None, None)`` when absent."""
        values = request.args.getlist(name)
        if not values:
            return None, None
        if len(values) > MAX_SELECTION_PHOTOS:
            return None, json_error(too_many_photo_ids(len(values), MAX_SELECTION_PHOTOS, name=f"{name}s"))
        try:
            photo_ids = [int(value) for value in values]
        except (TypeError, ValueError):
            return None, json_error(f"{name} must be an integer")
        if any(photo_id <= 0 for photo_id in photo_ids):
            return None, json_error(f"{name} must be a positive integer")
        return photo_ids, None

    def _attach_comparison_render_keys(db: Database, photos: list[JsonDict]) -> list[JsonDict]:
        """Give ID Conflicts rows the fingerprint their thumbnail URLs need.

        The page builds ``/thumbnails/<id>.jpg`` through ``vireoThumbnailUrl``
        like every other grid, and that URL only carries an ``er`` fingerprint
        when the photo dict does. Thumbnails answer ``Cache-Control: public,
        max-age=86400``, so without one a browser that cached a row's
        thumbnail before an edit keeps showing the pre-edit image for a day.

        These rows are keyed by ``photo_id`` rather than ``id``, so they
        cannot go through ``attach_edit_recipes``.
        """
        if not photos:
            return photos
        recipes = db.edits.get_photo_recipes(
            [photo["photo_id"] for photo in photos],
        )
        for photo in photos:
            recipe = recipes.get(photo["photo_id"])
            photo["edit_recipe"] = recipe
            photo["render_key"] = render_key_for_recipe(recipe)
        return photos

    def _comparison_snapshot(
        db: Database, collection_id: int, requested_models: list[str], min_confidence: float,
        refresh_ids: list[int] | None,
    ) -> id_conflicts.Snapshot:
        """The ID Conflicts snapshot for this request, rebuilt when it is spent."""
        workspace_id = db.require_workspace_id()
        store = config["ID_CONFLICTS_SNAPSHOTS"]
        snapshot = store.get(request.args.get("token"))
        if snapshot is not None and not snapshot.matches(
            collection_id, workspace_id,
            id_conflicts.resolve_models(snapshot.all_models, requested_models),
            min_confidence,
        ):
            # The page changed something the snapshot was derived under —
            # collection, workspace, shown models or the conflict threshold —
            # so it has to be derived again.
            snapshot = None
        # A grouped decision can pull in a sibling carrying a model nothing in
        # the snapshot had. The rows, the columns and every count in there
        # were derived without it, so the snapshot is spent: serving from it
        # would put a column on the page whose numbers never considered the
        # model naming it. Derive the comparison again now, on this request.
        # That makes one decision click pay for a full rebuild, which on a
        # catalog-sized collection is seconds — but it takes a sibling
        # carrying a model no other photo in the collection has, and the
        # alternative is answering with numbers we know are wrong.
        if (
            snapshot is not None
            and refresh_ids
            and snapshot.patch(db, refresh_ids)
        ):
            store.discard(snapshot.token)
            snapshot = None
        if snapshot is None:
            snapshot = store.put(id_conflicts.build_snapshot(
                db, collection_id, workspace_id,
                models=requested_models, min_confidence=min_confidence,
            ))
        return snapshot

    @blueprint.route("/api/predictions/compare")
    def api_predictions_compare() -> ResponseReturnValue:
        """One page of the ID Conflicts comparison, plus every count it shows.

        Deriving what a row means — its status, whether the models disagree,
        whether it still needs review — takes a full pass over the
        collection's predictions and the taxonomy, so the result is kept as a
        snapshot (see id_conflicts) and the browser is handed a token to come
        back with. Filtering, sorting, searching and paging then run against
        that snapshot instead of re-deriving anything, and the rows on screen
        are rebuilt from the database so what the user acts on is current.

        Passing ``photo_id`` instead returns just those rows, with no
        snapshot: that is how a decision refreshes what it changed.
        """
        db = get_db()
        collection_id = request.args.get("collection_id", None, type=int)
        if not collection_id:
            return json_error("collection_id required")
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err

        requested_photo_ids, err = _compare_photo_ids()
        if err is not None:
            return err

        requested_models = request.args.getlist("model")
        min_confidence = request.args.get("min_confidence", type=float)
        if min_confidence is None:
            min_confidence = id_conflicts.DEFAULT_MIN_CONFIDENCE
        min_confidence = min(1.0, max(0.0, min_confidence))

        if requested_photo_ids is not None:
            built = id_conflicts.build_comparison(
                db, collection_id, photo_ids=requested_photo_ids,
            )
            visible = id_conflicts.resolve_models(
                built["models"], requested_models,
            )
            for photo in built["photos"]:
                id_conflicts.attach_assessment(photo, visible, min_confidence)
            _attach_comparison_render_keys(db, built["photos"])
            return jsonify(built)

        refresh_ids, err = _compare_photo_ids("refresh_photo_id")
        if err is not None:
            return err

        snapshot = _comparison_snapshot(
            db, collection_id, requested_models, min_confidence, refresh_ids,
        )

        per_page = request.args.get("per_page", 60, type=int) or 60
        per_page = min(_COMPARE_MAX_PER_PAGE, max(1, per_page))
        selection = id_conflicts.select(
            snapshot.records,
            snapshot.models,
            filter_id=request.args.get("filter", "all"),
            excludes=request.args.getlist("exclude"),
            query=request.args.get("q", ""),
            match_case=request.args.get("match_case") == "1",
            whole_word=request.args.get("whole_word") == "1",
            sort=request.args.get("sort", "review_priority"),
            page=request.args.get("page", 1, type=int) or 1,
            per_page=per_page,
        )
        return jsonify({
            "token": snapshot.token,
            "models": snapshot.all_models,
            "visible_models": snapshot.models,
            "taxonomy_available": snapshot.taxonomy_available,
            "photos": _attach_comparison_render_keys(db, id_conflicts.page_rows(
                db, collection_id, selection.photo_ids,
                snapshot.models, snapshot.min_confidence,
            )),
            "page": selection.page,
            "per_page": per_page,
            "total": selection.total,
            "summary": selection.summary,
            "filter_counts": selection.filter_counts,
            "exclusion_counts": selection.exclusion_counts,
            "filters": [
                {"id": fid, "label": label} for fid, label in id_conflicts.FILTERS
            ],
            "sorts": [
                {"id": sid, "label": label} for sid, label in id_conflicts.SORTS
            ],
            "excludes": [
                {"id": eid, "label": label} for eid, label in id_conflicts.EXCLUDES
            ],
        })

    @blueprint.route("/api/predictions/<int:pred_id>/reviewed", methods=["POST"])
    def api_mark_prediction_reviewed(pred_id: int) -> ResponseReturnValue:
        """Mark a pending prediction as reviewed, atomically.

        Under the same lock as the accept/reject routes. The existing
        pending-only precondition was correct but was read outside a
        transaction, so a batch-accept that landed between the read and the
        write could accept the row and then the reviewed write would overwrite
        the batch's ``accepted`` status with ``reviewed`` — losing the
        accept and the keyword together. Holding the writer lock across the
        read and the write is what makes the precondition actually mean what
        it says.
        """
        db = get_db()
        def _decide_mark_prediction_reviewed() -> ResponseReturnValue:
            pred = db.predictions.get_decision_row(pred_id)
            if pred is None:
                return json_error("prediction not found", 404)
            # Only pending predictions may transition to reviewed. Without
            # this guard a stale/double request or a direct API call against
            # an already accepted/rejected prediction would silently
            # overwrite the prior decision, corrupting review state and
            # audit history.
            if pred["status"] != "pending":
                return json_error(
                    f'prediction already {pred["status"]}; cannot mark reviewed',
                    409,
                )
            item = prediction_status_item(
                db, pred["photo_id"], [pred_id],
                lambda: review_decisions.update_prediction_status(db, pred_id, "reviewed"),
            )
            assert item is not None  # The guarded pending -> reviewed transition changed state.
            db.record_edit(
                "prediction_status",
                f'Marked prediction "{pred["species"]}" reviewed',
                "reviewed", [item],
            )
            return jsonify({"ok": True})
        return prediction_decisions.under_prediction_decision_lock(
            db, _decide_mark_prediction_reviewed, json_error=json_error, prediction_ids=[pred_id],
        )

    def _replacement_preview(db: Database, pred_id: int) -> JsonDict | None:
        """Report the current species and proposed ID, including off-page burst members."""
        plan = db.keyword_provenance.prediction_acceptance_plan(pred_id)
        if plan is None:
            return None
        species, _, _, targets = plan
        photo_ids = sorted({photo_id for photo_id, _ in targets})
        photos = db.photos.get_by_ids(photo_ids)
        before: dict[int, list[str]] = {pid: [] for pid in photo_ids}
        for row in db.photo_species.attached_species_rows(photo_ids):
            before[row["photo_id"]].append(row["name"])
        return {
            "species": species,
            "prediction_ids": sorted(pid for _, pid in targets),
            "photos": [
                {"id": pid, "filename": photos[pid]["filename"], "before": before[pid]}
                for pid in photo_ids
            ],
        }

    @blueprint.get("/api/predictions/replacement-preview")
    def api_replacement_preview() -> ResponseReturnValue:
        pred_ids, error = _compare_photo_ids("prediction_id")
        if error:
            return error
        if not pred_ids or len(pred_ids) > _COMPARE_MAX_PER_PAGE:
            return json_error("Select one page of predictions to preview.")
        db = get_db()
        if prediction_decisions.out_of_workspace_prediction_ids(db, pred_ids):
            return json_error("Prediction outside this workspace.", 404)
        previews: dict[str, JsonDict] = {}
        covered: set[int] = set()
        for pred_id in pred_ids:
            if pred_id in covered:
                continue
            if _prediction_status(db, pred_id) in _DECIDED_PREDICTION_STATUSES:
                return json_error("Prediction already decided. Refresh ID Conflicts.", 409)
            preview = _replacement_preview(db, pred_id)
            if not preview or not preview["photos"]:
                return json_error("Prediction unavailable. Refresh ID Conflicts.", 409)
            previews[str(pred_id)] = preview
            covered.update(preview["prediction_ids"])
        return jsonify(previews)

    @blueprint.route("/api/predictions/<int:pred_id>/replace-keywords", methods=["POST"])
    def api_replace_species_keywords_with_prediction(pred_id: int) -> ResponseReturnValue:
        """Accept a prediction and replace existing species keywords atomically.

        Takes the prediction-decision lock: a concurrent batch-reject of the
        same row could otherwise mark it ``rejected`` while this strips the
        old species keywords, leaving the photo tagged with a rejected
        species and the old species gone beyond undo.
        """
        db = get_db()
        def _decide_replace_species_keywords_with_prediction() -> ResponseReturnValue:
            current_status = _prediction_status(db, pred_id)
            if current_status is None:
                return json_error("prediction not found", 404)
            if current_status in _DECIDED_PREDICTION_STATUSES:
                return json_error(
                    f"prediction already {current_status}; cannot accept",
                    409,
                )
            body = request.get_json(silent=True) or {}
            if isinstance(body, dict) and "preview" in body and body["preview"] != _replacement_preview(db, pred_id):
                return json_error("Species or burst members changed. Review the replacement again.", 409)
            # accept_prediction(replace_species=True) strips existing
            # species/taxonomy keywords from *every* photo it tags (the whole
            # group, not just this photo) inside one transaction, so grouped
            # photos are replaced consistently.
            result = review_decisions.accept_prediction(
                db, pred_id, replace_species=True,
                species_taxonomy=_species_replacement_taxonomy(),
            )
            if result is None:
                return json_error("prediction not found", 404)
            items = [
                {
                    "photo_id": a["photo_id"],
                    "old_value": ", ".join(a.get("old_species", [])),
                    "new_value": result["species"],
                }
                for a in result["affected"]
            ]
            is_batch = len(items) > 1
            desc = f'Replaced species keyword with "{result["species"]}"'
            if is_batch:
                desc += f" across {len(items)} photos"
            db.record_edit(
                "prediction_replace_species",
                desc,
                result["species"],
                items,
                is_batch=is_batch,
            )
            # Same reason as ``api_accept_prediction``: replace goes through
            # the same grouped expansion, so a looping caller needs the rows
            # this transaction decided rather than the one it asked about.
            return jsonify({
                "ok": True,
                "prediction_ids": result["accepted_prediction_ids"],
                "photo_ids": result["photo_ids"],
            })
        return prediction_decisions.under_prediction_decision_lock(
            db, _decide_replace_species_keywords_with_prediction, json_error=json_error, prediction_ids=[pred_id],
        )

    def _parse_batch_accept_body(
        db: Database, body: JsonDict,
    ) -> tuple[list[int], str | None, list[int] | None, ErrorResponse | None]:
        """Validate a ``batch-accept`` payload before its lock is taken.

        Returns ``(pred_ids, expected_species, all_photo_ids, error)``;
        ``pred_ids`` is ``[]`` when ``error`` is set.
        """
        # ``replace_species=True`` strips conflicting species keywords from
        # every tagged photo, but the batch endpoint records one
        # ``prediction_accept`` edit whose ``old_value`` carries only the
        # prediction id — no room for the removed keyword names. Undoing
        # that entry would restore prediction status but leave the
        # replaced species permanently gone. The single-photo replace
        # route (``/api/predictions/<id>/replace-keywords``) sidesteps this
        # by recording ``prediction_replace_species``, which is explicitly
        # non-undoable. Refuse the flag here rather than silently drop it
        # so a mis-wired caller learns immediately.
        if bool(body.get("replace_species")):
            return [], None, None, json_error(
                "replace_species is not supported on batch-accept because "
                "the batched undo entry cannot restore removed keywords; "
                "use /api/predictions/<pred_id>/replace-keywords for a "
                "single-photo replacement",
                400,
            )
        # An explicit selection extends the accept to photos without a
        # matching prediction. Their keyword additions share the same undo.
        all_photo_ids: list[int] | None = None
        if "photo_ids" in body:
            all_photo_ids, err = parse_selection_photo_ids(db, body, json_error=json_error)
            if err is not None:
                return [], None, None, err
        if all_photo_ids is not None and body.get("prediction_ids") == []:
            pred_ids, err = [], None
        else:
            pred_ids, err = _parse_prediction_ids(db, body)
        if err is not None:
            return [], None, None, err

        # ``expected_species`` is the species the button in Browse names —
        # what "Accept on 38 Bald Eagle" would tag. Passed through so the
        # endpoint can refuse to accept a row whose grouping (and therefore
        # ``accept_prediction``'s applied species) drifted after the panel
        # rendered but before the lock. Omission preserves compatibility,
        # including grouped rows, but skips drift detection. Grouped callers
        # must send the rendered species to guard against grouping changes.
        raw_expected = body.get("expected_species")
        expected_species = (
            raw_expected.strip() if isinstance(raw_expected, str) else None
        ) or None
        if all_photo_ids is not None and not expected_species:
            return [], None, None, json_error(
                "expected_species required when accepting on all photos"
            )
        return pred_ids, expected_species, all_photo_ids, None

    @blueprint.route("/api/predictions/batch-accept", methods=["POST"])
    def api_batch_accept_predictions() -> ResponseReturnValue:
        """Accept many predictions of one species as a single action.

        Browse's selection panel accepts a species across the whole selection.
        This goes through ``accept_prediction`` rather than
        ``/api/batch/keyword`` because a prediction has two halves: the
        keyword tag AND the ``prediction_review`` status. Tagging alone would
        leave every photo still pending in Review, so the same work would have
        to be done a second time there.

        The whole batch lands as ONE ``prediction_accept`` edit so a single
        undo reverses it, matching the per-photo ``changed_tag`` / ``no_tag``
        encoding ``api_accept_prediction`` already uses.

        With ``photo_ids`` and ``expected_species``, Browse's "Accept on all"
        also adds that species to every selected photo missing it. Existing
        keywords are preserved. Prediction decisions still follow the checks
        below; photos without an acceptable prediction get keyword-only undo
        items. ``accepted`` counts photos changed by either part of the action.

        Contract: every row this endpoint accepts is one that is still
        undecided, still unambiguous, and still from the current label set *at
        the moment of the write* — judged against the database rather than
        against whatever the caller's panel believed. All three preconditions
        are re-derived here: statuses via ``_decided_prediction_ids``,
        staleness via ``_superseded_prediction_ids``, ambiguity via
        ``ambiguous_prediction_ids`` (the same helper that produced the
        panel's ``acceptable_prediction_ids``). Rows failing any of them are
        skipped, never accepted, and counted back in ``already_decided``,
        ``skipped_superseded`` and ``skipped_ambiguous``. A stale payload can
        therefore accept less than the caller asked for, but never something
        the caller was not shown as acceptable.

        "At the moment of the write" is literal, not approximate: the checks
        and the writes run inside one ``BEGIN IMMEDIATE`` transaction
        (``prediction_decisions.begin_prediction_decision``), so no other
        connection can decide these rows in between. Two overlapping requests
        are serialized by SQLite's writer lock — the second reads what the
        first committed and skips accordingly, rather than acting on state it
        read before the first one wrote.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        pred_ids, expected_species, all_photo_ids, err = _parse_batch_accept_body(db, body)
        if err is not None:
            return err

        # Everything from here to the commit is one transaction, taken with
        # the writer lock held from the first read (see
        # ``prediction_decisions.begin_prediction_decision``). The
        # preconditions below are only worth what their atomicity with the
        # write is worth: read them
        # outside the transaction and a second overlapping request can pass the
        # same checks against the same pre-write state.
        #
        # ``_parse_prediction_ids`` stays outside deliberately — it validates
        # the payload's shape and workspace ownership, which is not the state
        # these preconditions race against, and it can walk a 1,000-photo
        # selection. The lock is held for the decision, not for parsing. The
        # in-lock ``prediction_decisions.out_of_workspace_prediction_ids``
        # filter re-checks the workspace half so a folder detach that lands in
        # the window between parse and lock cannot tag a now-foreign photo.
        def _decide_batch_accept_predictions() -> ResponseReturnValue:
            selection_ids = all_photo_ids
            if selection_ids is not None:
                # Recheck ownership inside the write transaction, including
                # photos that have no prediction rows to validate below.
                selection_ids, err = parse_selection_photo_ids(db, body, json_error=json_error)
                if err is not None:
                    return err
                selected = set(selection_ids)
                if any(row["photo_id"] not in selected for row in _load_prediction_rows(db, pred_ids)):
                    return json_error("prediction_ids must belong to the selected photos")
            return _batch_accept_under_lock(db, pred_ids, expected_species, selection_ids)
        return prediction_decisions.under_prediction_decision_lock(
            db, _decide_batch_accept_predictions, json_error=json_error,
        )

    def _batch_accept_under_lock(
        db: Database, pred_ids: list[int], expected_species: str | None = None,
        all_photo_ids: list[int] | None = None,
    ) -> ErrorResponse | Response:
        """The checks and writes of ``batch-accept``, inside its transaction.

        All checks and writes run with the writer lock held. Writes and
        history become visible together when the caller's transaction
        commits; this helper does not commit independently.
        """
        pred_ids, skipped = _filter_batch_accept_rows(db, pred_ids, expected_species)
        items, keyword_id, species, err = _accept_submitted_predictions(db, pred_ids)
        if err is not None:
            return err

        has_accepted_predictions = bool(items)
        if all_photo_ids is not None:
            # _parse_batch_accept_body requires expected_species with a selection.
            keyword_id, species = _extend_accept_to_selection(
                db, items, keyword_id, species, cast(str, expected_species), all_photo_ids,
            )

        # History joins the same transaction rather than committing after it:
        # the accepted statuses and the entry that undoes them become visible
        # together, so no reader can see accepted rows with no way back.
        if items:
            photo_count = len({item["photo_id"] for item in items})
            desc = (
                f'Accepted prediction: added "{species}"' if has_accepted_predictions
                else f'Added species "{species}"'
            )
            if photo_count > 1:
                desc += f" to {photo_count} photos"
            db.record_edit(
                "prediction_accept", desc, str(keyword_id), items,
                is_batch=photo_count > 1,
            )
        return jsonify({
            "ok": True,
            "accepted": len({item["photo_id"] for item in items}),
            # Reported rather than folded into ``accepted``: a caller that
            # resubmits should be able to tell "nothing to do, already
            # decided" from "nothing matched". Named ``already_decided``
            # rather than ``already_accepted`` because it counts rejected
            # rows too — a field whose name implies a narrower set than it
            # holds is the kind of quiet mis-description CORE_PHILOSOPHY.md
            # rules out, and this count is the only signal a caller gets for
            # rows the batch deliberately left alone.
            "already_decided": len(skipped["already_decided"]),
            # Rows still pending but no longer safe to bare-accept, because
            # the photo's keywords moved after the panel rendered. Reported
            # separately from ``already_decided`` because the user's next step
            # differs: a decided row needs nothing, an ambiguous one needs
            # Review. Browse turns this into a toast rather than letting the
            # count vanish between "Accept on 35" and 33 accepts.
            "skipped_ambiguous": len(skipped["ambiguous"]),
            # Rows still pending, but from a label set a later classification
            # run replaced. Its own count for the same reason: the user's next
            # step is neither "nothing" nor "Review" — the refreshed panel
            # simply shows the current prediction in this row's place, and a
            # count folded into ``skipped_ambiguous`` would send them hunting
            # for a keyword conflict that does not exist.
            "skipped_superseded": len(skipped["superseded"]),
            # Rows whose photo left the workspace between parse and lock. A
            # panel refresh drops the photo from view, so the user's next
            # step is neither Review nor a re-run — just the refresh — and
            # folding it into any of the other counts would misname it.
            "skipped_out_of_workspace": len(skipped["out_of_workspace"]),
            # Rows whose current consensus species no longer matches the one
            # the button named — another tab ungrouped the burst, or per-vote
            # edits shifted the winner. Only computed when the caller passed
            # ``expected_species``; otherwise 0.
            "skipped_species_drifted": len(skipped["drifted"]),
            "species": species,
        })

    def _filter_batch_accept_rows(
        db: Database, pred_ids: list[int], expected_species: str | None,
    ) -> tuple[list[int], JsonDict]:
        """Drop the submitted rows ``batch-accept`` must skip, under its lock.

        Returns the rows still to accept and the skipped id sets by reason,
        each reported back to the caller under its own count.
        """
        # Make a submission of an already-decided row a no-op rather than a
        # second accept. A double-clicked Accept button or a stale panel would
        # otherwise re-accept rows that are already accepted: the keyword now
        # exists, so the second pass records a status-only ``no_tag`` item
        # whose "previous" status is a fiction — undoing it would knock a
        # long-accepted prediction back to pending while keeping the keyword.
        # ``rejected`` rows are skipped for a sharper reason: when the user
        # accepts an alternative in Review or another tab, this row's sibling
        # wins and this row becomes the rejected loser. Accepting it from a
        # payload Browse rendered before that happened would tag the photo
        # with the species the user just rejected, and the batch's undo entry
        # would then reset the whole sibling scope to pending/alternative
        # instead of restoring the winner's accepted state.
        already_decided = _decided_prediction_ids(db, pred_ids)
        pred_ids = [pid for pid in pred_ids if pid not in already_decided]

        # Drop rows whose label set the catalog has moved past. Re-classifying
        # a detection after Browse rendered the panel leaves the old row
        # ``pending`` — nothing rewrites it — while every read path, including
        # the panel that produced this payload, has already switched to the
        # newest ``labels_fingerprint``. Accepting the old row would tag the
        # photo from a label set nothing displays and mark accepted a row the
        # user can no longer see, while the current prediction stayed pending.
        #
        # Before the ambiguity check so the two counts stay disjoint: a
        # superseded row is reported as superseded, not as a conflict the user
        # would go to Review to resolve and never find.
        superseded_ids = _superseded_prediction_ids(db, pred_ids)
        pred_ids = [pid for pid in pred_ids if pid not in superseded_ids]

        # Re-derive ambiguity instead of trusting the payload. The decided
        # filter above only catches rows whose *status* moved; a row can stay
        # ``pending`` and still stop being safe to bare-accept, because
        # ambiguity is a function of the photo's current species keywords.
        # Add a Golden Eagle keyword from Review or a second tab after Browse
        # rendered "Accept on 35", and the Bald Eagle row Browse listed as
        # acceptable is now a conflict — the panel would route it to Review,
        # but the button in the stale document still posts it. Skipping it
        # here is what makes "Accept" mean the same thing at click time as it
        # did at render time (``CORE_PHILOSOPHY.md``, no black boxes).
        #
        # Skipped rather than a 400 for the same reason ``already_decided``
        # is: the rest of the batch is still exactly what the user asked for,
        # and the panel refresh that follows re-renders the skipped rows in
        # their ambiguous form, with the Review hand-off. Failing the whole
        # call would strand 34 honest accepts on one row that moved.
        ambiguous_ids = ambiguous_prediction_ids(
            db, _load_prediction_rows(db, pred_ids),
        )
        pred_ids = [pid for pid in pred_ids if pid not in ambiguous_ids]

        # A folder detach — itself a write — can happen between
        # ``_parse_prediction_ids`` and ``BEGIN IMMEDIATE``. Re-check
        # workspace ownership here so a batch cannot tag a photo that left
        # the workspace in that window (and cannot write workspace-scoped
        # ``prediction_review`` state for a row it no longer owns). Skipped
        # rather than 403 for the same reason ``already_decided`` is: the
        # rest of the batch is still exactly what the user asked for, and
        # failing the whole call would strand honest accepts on one row that
        # moved.
        out_of_workspace_ids = (
            prediction_decisions.out_of_workspace_prediction_ids(db, pred_ids)
        )
        pred_ids = [pid for pid in pred_ids if pid not in out_of_workspace_ids]

        # The button in Browse names one species and the endpoint should
        # apply exactly that species. Consensus can drift after render:
        # another tab ungrouping the burst clears ``individual`` votes so
        # ``accept_prediction`` falls back to the raw per-frame label, and
        # per-vote edits can shift the winner. Skip rows whose current
        # consensus no longer matches. Omission preserves the compatibility
        # contract even for grouped rows, but cannot detect species drift;
        # new grouped callers must send the species their button names.
        drifted_ids = _species_drifted_prediction_ids(
            db, _load_prediction_rows(db, pred_ids), expected_species,
        )
        pred_ids = [pid for pid in pred_ids if pid not in drifted_ids]
        return pred_ids, {
            "already_decided": already_decided,
            "superseded": superseded_ids,
            "ambiguous": ambiguous_ids,
            "out_of_workspace": out_of_workspace_ids,
            "drifted": drifted_ids,
        }

    def _accept_submitted_predictions(
        db: Database, pred_ids: list[int],
    ) -> tuple[list[JsonDict], int | None, str | None, ErrorResponse | None]:
        """Accept the filtered ``batch-accept`` rows, building its undo items.

        Returns ``(items, keyword_id, species, error)``; on a mixed-species
        batch the transaction is rolled back, ``error`` is the response and
        ``items`` is empty.
        """
        # Confine the whole batch to the rows the caller actually submitted.
        # ``accept_prediction`` otherwise expands a grouped (burst) accept to
        # every row in the group, tagging photos the user never selected.
        #
        # The limit travels as prediction ids, not as any photo set derived
        # from them, because a photo is not a unique key for a prediction row:
        # one burst photo can carry a row per classifier model and a row per
        # detection. Under a photo-set limit — batch-wide or per
        # ``(group, model)`` bucket — submitting photo A's model-X row and
        # photo B's model-Y row lets A's grouped accept reach B's model-X row,
        # a row the panel deliberately omitted (below threshold, ambiguous, or
        # already accepted). Row identity has no such projection to get wrong,
        # whatever column next distinguishes two rows on one photo. Note this
        # set is built *after* both filters above, so a row that was decided
        # elsewhere, or that has since become ambiguous, cannot be re-accepted
        # through a sibling's group expansion either.
        submitted_pred_ids = set(pred_ids)
        # A grouped accept resolves every submitted sibling in its group in
        # one call — including each one's losing alternatives, which
        # ``accept_prediction`` now rejects per accepted row rather than only
        # for the entry row. So the remaining siblings in this loop are
        # already fully done; re-entering them was O(N^2) in group size and
        # appended a second, status-only history item per photo whose
        # recorded "previous" status is a fiction.
        handled: set[int] = set()
        items: list[JsonDict] = []
        keyword_id: int | None = None
        species: str | None = None
        species_key = None
        for pid in pred_ids:
            if pid in handled:
                continue
            result = review_decisions.accept_prediction(
                db, pid,
                prediction_ids=submitted_pred_ids,
            )
            handled.add(pid)
            if result is None:
                continue
            accepted_now = result.get("accepted_prediction_ids", ())
            handled.update(accepted_now)
            if not accepted_now:
                # A no-op accept (nothing in this row's scope) changed
                # nothing, so it carries no species to reconcile against
                # the batch's — and its ``keyword_id`` may be None because
                # no keyword was created. Folding it into the check below
                # would 400 a perfectly uniform batch.
                continue
            # Browse groups predictions by species identity, not keyword ID.
            # Different aliases can legitimately tag different keyword rows
            # of that species. Record the actual ID on each history item so
            # undo/redo reverses exactly that tag, while still rejecting a
            # batch that resolves to genuinely different species.
            if keyword_id is None:
                keyword_id, species = result["keyword_id"], result["species"]
                species_key = result["species_key"]
            elif result["species_key"] != species_key:
                return [], None, None, json_error(
                    "prediction_ids must all resolve to one species", 400,
                )
            for a in result["affected"]:
                if a.get("changed_tag", True):
                    old_value = str(a["prediction_id"])
                else:
                    old_value = json.dumps({
                        "prediction_id": a["prediction_id"],
                        "no_tag": True,
                    })
                items.append({
                    "photo_id": a["photo_id"],
                    "old_value": old_value,
                    "new_value": str(result["keyword_id"]),
                })

        return items, keyword_id, species, None

    def _extend_accept_to_selection(
        db: Database, items: list[JsonDict], keyword_id: int | None, species: str | None, expected_species: str,
        all_photo_ids: list[int],
    ) -> tuple[int, str | None]:
        """Tag the rest of an "Accept on all" selection and queue its sidecars.

        Appends keyword-only undo items to ``items`` and rewrites every tagging
        item's ``old_value`` with its sidecar queue metadata. Returns the
        ``(keyword_id, species)`` the batch tagged.
        """
        if keyword_id is None:
            from species_identity import SpeciesResolver
            resolver = SpeciesResolver(db=db)
            identity = resolver.display(expected_species)
            # Only bind the resolved taxon when ``expected_species``
            # carried an explicit ``(scientific)``/``(taxon N)``
            # qualifier. A bare common name is name-only inference,
            # and routing it through ``add_source_species``
            # refuses to reuse an unlinked same-name keyword the async
            # ``mark_species_keywords`` pass has not touched yet,
            # minting a suffixed duplicate such as
            # ``California Towhee (taxon 42)``. Mirrors the guard in
            # ``accept_prediction`` so both accept paths behave the
            # same for a legacy/name-only bucket.
            explicit = resolver.explicit_source(expected_species) is not None
            # add_keyword returns the new or existing keyword's id.
            keyword_id = cast(int, db.keywords.add(
                identity.display_name, is_species=True,
                source_taxon_id=identity.taxon_id if explicit else None,
            ))
            species = db.keywords.name_of(keyword_id)
        already_tagged = db.photo_species.get_photos_with_equivalent_species(all_photo_ids, keyword_id)
        for photo_id in all_photo_ids:
            if photo_id in already_tagged:
                continue
            keyword_tagging.tag_photo(db, photo_id, keyword_id, source="manual")
            items.append({
                "photo_id": photo_id,
                "old_value": json.dumps({"keyword_only": True}),
                "new_value": str(keyword_id),
            })

        # Every new tag in Accept on all needs the same sidecar handling,
        # including tags already added by accept_prediction above.
        for item in items:
            old_value = item["old_value"]
            old_meta: JsonDict = (
                json.loads(old_value) if old_value.startswith("{")
                else {"prediction_id": int(old_value)}
            )
            if old_meta.get("no_tag"):
                continue
            photo_id = item["photo_id"]
            # The keyword this batch just tagged, so it exists.
            item_species = cast(str, db.keywords.name_of(int(item["new_value"])))
            flat_removals = db.pending_changes.flat_keyword_removals(photo_id, item_species)
            # accept_prediction queues an add directly. Reconcile it
            # with any pending removal before applying the shared helper.
            db.pending_changes.cancel(photo_id, "keyword_add", item_species)
            queue_keyword_add(db, photo_id, item_species)
            # Keep the suppression records cleared by the add, including
            # those in other workspaces sharing this photo's sidecar.
            old_meta.update(symmetric_keyword_queue=True, flat_removals=flat_removals)
            item["old_value"] = json.dumps(old_meta)
        return keyword_id, species

    def _load_prediction_rows(db: Database, pred_ids: list[int]) -> list[Row]:
        """Load ``pred_ids`` by id in the shape ``ambiguous_prediction_ids`` wants.

        By id, not through ``get_predictions(photo_ids=...)``, which adds
        unsubmitted siblings and drops superseded rows; staleness is reported
        separately by ``_superseded_prediction_ids``.
        """
        return db.predictions.get_rows_by_ids(pred_ids)

    # The one definition of "already decided" for every prediction-decision
    # endpoint (batch and single-row alike). ``pending`` rows are the normal
    # case; ``alternative`` is not a decision, so this list deliberately omits
    # it — but that only means the rows survive *this* filter. ``batch-reject``
    # then acts on them (a reject sweeps the runners-up down with the winner);
    # ``batch-accept`` still refuses every row on a ``(detection, model)`` that
    # carries one, via ``ambiguous_prediction_ids`` below, because promoting a
    # runner-up picks a winner the user was never shown. Skipped there is
    # reported as ``skipped_ambiguous``, never ``already_decided``: the two
    # counts name different problems with different next steps.
    #
    # ``reviewed`` is included because it *is* a decision: the user pressed
    # "Reviewed" in Review to say "I looked at this and chose not to act". A
    # later accept or reject flip would overwrite that decision the same way a
    # stale accept overwrites a rejected row's sibling scope, and the history
    # entry the flip records reports a "previous" status of ``pending`` — a
    # fiction. Batch endpoints skip the row and report it as
    # ``already_decided``; single-row endpoints refuse with 409, mirroring
    # ``api_mark_prediction_reviewed``'s own precondition.
    # Owned by ``Database`` so the grouped-accept expansion and this module
    # read one tuple; Browse's panel mirrors the same three values in
    # ``PREDICTION_DECIDED_STATUSES``.
    _DECIDED_PREDICTION_STATUSES = Database.DECIDED_PREDICTION_STATUSES

    def _decided_prediction_ids(db: Database, pred_ids: list[int]) -> set[int]:
        """Which of ``pred_ids`` already have a decision recorded.

        The shared "still actionable" precondition of both batch endpoints: a
        decision may have landed since the panel rendered (a double click, a
        second tab, Review), and acting on it again records a false
        "previous" status in history.
        """
        return db.predictions.decided_ids(pred_ids)

    def _prediction_status(db: Database, pred_id: int) -> str | None:
        """Current review status of one prediction in the active workspace.

        ``"pending"`` when no ``prediction_review`` row exists, ``None`` for an
        unknown id. Single-row decision routes check it against
        ``_DECIDED_PREDICTION_STATUSES``, the batch routes' precondition.
        """
        return db.predictions.current_status(pred_id)

    def _superseded_prediction_ids(db: Database, pred_ids: list[int]) -> set[int]:
        """Which of ``pred_ids`` are not on their detection's newest label set for their classifier model.

        Scoped per ``(detection_id, classifier_model)``: a row stays current
        relative to its own model even when another model's row is newer, so
        two models' labels for one detection do not supersede each other.
        Reported apart from ambiguity: a superseded row needs no decision,
        the panel refresh shows the current row in its place.
        """
        return db.predictions.superseded_ids(pred_ids)

    def _parse_observed_statuses(body: JsonDict) -> tuple[dict[int, str], ErrorResponse | None]:
        """Validate ``/api/predictions/group/apply``'s render-time baseline.

        The burst modal sends ``observed``: the status it displayed for each
        group member when it loaded (``{prediction_id: status}``). Returns
        ``(observed, None)`` or ``(None, error_response)``.

        Absent or empty means "no baseline", and the route then applies
        unconditionally — the server can only refuse what the client claims to
        have seen. That is not a hole a caller can pick its way through so
        much as the honest limit of the check; the one caller
        (``review.html``'s ``grmApply``) always sends it, and
        ``test_group_apply_client_sends_the_observed_baseline`` fails if that
        stops being true.
        """
        raw = body.get("observed")
        if raw is None:
            return {}, None
        if not isinstance(raw, dict):
            return {}, json_error(
                "observed must be an object mapping prediction id to status"
            )
        observed = {}
        for key, value in raw.items():
            try:
                pred_id = int(key)
            except (TypeError, ValueError):
                return {}, json_error(
                    "observed keys must be prediction ids"
                )
            if not isinstance(value, str):
                return {}, json_error(
                    "observed values must be status strings"
                )
            observed[pred_id] = value
        return observed, None

    def _group_pick_prediction_ids(
        db: Database, photo_ids: list[int], observed: dict[int, str],
    ) -> dict[int, list[int]]:
        """The prediction rows a group-apply pick accepts, keyed by photo.

        The modal's ``observed`` baseline names the burst member it showed for
        each photo, so a pick accepts exactly those rows. A photo with no
        observed row (an older client sends no baseline) falls back to its
        burst member rows, or failing those its rows that are not
        ``alternative`` runners-up. Other predictions on the photo are left
        alone either way.
        """
        by_photo = {pid: [] for pid in photo_ids}
        if not by_photo:
            return by_photo
        if observed:
            observed_photos = db.predictions.photo_ids_by_prediction(sorted(observed))
            for pred_id, photo_id in observed_photos.items():
                if photo_id in by_photo:
                    by_photo[photo_id].append(pred_id)
        missing = [pid for pid, ids in by_photo.items() if not ids]
        if missing:
            grouped = {}
            for row in db.predictions.non_alternative_rows_for_photos(missing):
                by_photo[row["photo_id"]].append(row["id"])
                if row["in_group"]:
                    grouped.setdefault(row["photo_id"], []).append(row["id"])
            # Prefer the burst member rows: a runner-up that a reject turned
            # ``rejected`` is not ``alternative``, but it is still not the
            # member the burst modal showed.
            by_photo.update(grouped)
        return by_photo

    def _snapshot_pick_prior_statuses(db: Database, pick_pred_ids: dict[int, list[int]]) -> dict[int, dict[int, str]]:
        """Prior review status of every row a group pick can rewrite, by photo.

        Returns ``{photo_id: {pred_id: status}}`` covering each pick row and
        every sibling in its (detection, classifier model, label set) scope
        that has an explicit ``prediction_review`` entry in the active
        workspace — exactly the rows ``_accept_group_pick_rows`` may write.
        A row with no entry is omitted: the generic reset in
        ``Database._undo_prediction_accept_statuses`` lands it at
        ``alternative`` / ``pending`` on undo, which matches "no row".

        Two re-open cases need this. A pick can promote a member the user
        rejected, and a pick can settle a sibling the user had accepted (an
        accepted alternative, whose grouped primary was rejected). The
        generic scope reset would restore neither decision.
        """
        pick_to_photo = {pred_id: pid
                         for pid, ids in pick_pred_ids.items()
                         for pred_id in ids}
        if not pick_to_photo:
            return {}
        out = {}
        for row in db.predictions.scope_review_statuses(sorted(pick_to_photo)):
            photo_id = pick_to_photo[row["pick_id"]]
            out.setdefault(photo_id, {})[row["prediction_id"]] = row["status"]
        return out

    def _accept_group_pick_rows(db: Database, pick_pred_ids: dict[int, list[int]]) -> None:
        """Accept each pick's rows and settle their siblings, in-transaction.

        Mirrors a single Accept: within each accepted row's (detection,
        classifier model, label set) scope, ``pending`` and ``alternative``
        siblings become ``rejected``. Unlike a single Accept, an ``accepted``
        sibling is rejected too: the burst modal re-opens decided bursts, so
        a pick can promote a grouped primary whose alternative the user had
        accepted earlier, and leaving that alternative accepted would leave
        two accepted rows in one scope. ``_snapshot_pick_prior_statuses``
        records the sibling's prior ``accepted`` so undo restores it, and
        ``Database._redo_prediction_accept_statuses`` re-rejects it on redo.
        """
        accepted_by_scope: dict[tuple[int, str, str], set[int]] = {}
        for ids in pick_pred_ids.values():
            for pred_id in ids:
                review_decisions.update_prediction_status(db, pred_id, "accepted")
                detection_id, model, fingerprint = db.predictions.get_scope(pred_id)
                accepted_by_scope.setdefault((detection_id, model, fingerprint), set()).add(pred_id)
        for scope, accepted_ids in accepted_by_scope.items():
            sibling_ids = db.predictions.open_scope_sibling_ids(
                *scope, sorted(accepted_ids),
            )
            for sid in sibling_ids:
                review_decisions.update_prediction_status(db, sid, "rejected")

    def _stale_group_apply_photos(db: Database, observed: dict[int, str]) -> set[int]:
        """Photos whose group member was decided or regenerated since the modal rendered.

        Group apply cannot use the "already decided" precondition: the burst
        modal opens on any grouped card, including one this user already
        decided, and re-opening a burst to change its split is legitimate.
        It compares the observed rows returned by the repository lookup.
        Missing or deleted observed rows are omitted and do not invalidate
        the photo; current grouped rows can still be applied in that case.
        Two kinds of movement on returned rows invalidate a photo:

        1. **Status drift on an observed row.** An observed row's stored
           status is no longer the one the client displayed — a decision that
           landed from Browse or a second tab after the modal opened. A
           deliberate re-decision passes (observed ``accepted`` still matches
           current ``accepted``); a foreign decision does not.
        2. **Superseded label set.** An observed row is no longer the latest
           ``labels_fingerprint`` for its ``(detection, classifier_model)`` —
           classification reran between render and click and inserted new
           prediction rows for the same detections. The old row still exists
           with an unchanged status, so shape 1 alone would clear the check.
           But the write below (``update_predictions_status_by_photo``) does
           not respect the observed set: it rewrites every prediction on the
           photo, including the newly inserted rows the modal never saw, and
           applies the modal's stale species to them.

        Photo-level because the write is: ``update_predictions_status_by_photo``
        restates every prediction of the photo, so one stale member
        invalidates the whole photo's write, not just its own row.

        The latest-fingerprint expression is the one
        ``_superseded_prediction_ids``, ``get_predictions`` and
        ``get_top_prediction_for_photo`` all use: newest ``created_at``, ties
        broken by ``id``. The decision preconditions rely on that single
        definition of "current".
        """
        if not observed:
            return set()
        stale = set()
        for row in db.predictions.statuses_with_supersession(list(observed)):
            if (row["status"] != observed[row["prediction_id"]]
                    or row["is_superseded"]):
                stale.add(row["photo_id"])
        return stale

    def _species_drifted_prediction_ids(db: Database, rows: list[Row], expected_species: str | None) -> set[int]:
        """Which of ``rows`` no longer resolve to the species Browse rendered.

        Both accept panels group by species and label the button with the
        species they will apply — "Accept on 38 Bald Eagle". If the row's
        grouping changes between render and click, ``accept_prediction``
        will now apply a different species than the button named. Two known
        shapes:

        * ``/api/predictions/group/apply`` in another tab ungroups a burst
          member, so the row's ``individual`` votes are cleared and
          ``SpeciesResolver.consensus`` falls back to the raw per-frame
          label — a Robin-consensus row for a frame whose own species column
          reads Sparrow now accepts as Sparrow, not the Robin the button
          named.
        * Re-running consensus after a per-vote edit shifts the winner (Robin
          4 → Robin 2, Sparrow 4).

        Both let the endpoint tag the photo with a species the caller was
        never shown as the target of this click, and the shared "all resolve
        to one species" precondition below doesn't catch it when *every* row
        drifts to the same new species.

        No-ops when ``expected_species`` is falsy, including grouped rows
        accepted through the compatibility contract. Grouped callers must
        send the rendered species to detect drift. Resolved identities admit
        common/scientific aliases; unresolved labels compare as text.

        Returns the drifted-row subset of ``rows`` ids.
        """
        rows = list(rows)
        if not rows or not expected_species:
            return set()
        from species_identity import SpeciesResolver
        resolver = SpeciesResolver(db=db)
        expected_key = resolver.display(expected_species).key
        drifted = set()
        for row in rows:
            current = resolver.consensus(row)
            if current.key != expected_key and keyword_match_key(current.display_name) != keyword_match_key(expected_species):
                drifted.add(row["id"])
        return drifted

    def _parse_prediction_ids(db: Database, body: JsonDict) -> tuple[list[int], ErrorResponse | None]:
        """Validate a batch payload's ``prediction_ids``.

        Returns ``(prediction_ids, None)`` or ``([], error_response)``.
        Every id must exist and belong to a photo in the active workspace, so
        a batch can never reach across a workspace boundary.

        Size is bounded in the one unit the producer bounds: photos. These
        payloads come from ``/api/selection/prediction-suggestions``, which
        accepts at most ``MAX_SELECTION_PHOTOS`` photos and then emits every
        matching prediction row for them — a count it does not (and should
        not) cap, since a photo legitimately carries one row per detection per
        classifier model. Any id cap would be a rows-per-photo guess; counting
        distinct photos holds by construction, since any payload the
        suggestions endpoint can emit spans at most the photo selection it was
        given.
        """
        raw_ids = body.get("prediction_ids", [])
        if not isinstance(raw_ids, list) or not raw_ids:
            return [], json_error("prediction_ids required")
        pred_ids = []
        seen = set()
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return [], json_error("prediction_ids must be integers")
            if raw not in seen:
                pred_ids.append(raw)
                seen.add(raw)

        # A legal payload runs to many thousands of ids, so the lookup is
        # chunked under SQLite's variable limit, and it stops as soon as the
        # payload outgrows a legal selection rather than resolving the rest
        # of a runaway request.
        photo_by_pred = db.predictions.photo_ids_by_prediction(
            pred_ids, stop_after_photos=MAX_SELECTION_PHOTOS,
        )
        if len(set(photo_by_pred.values())) > MAX_SELECTION_PHOTOS:
            return [], json_error(
                f"too many photos in selection: at most {MAX_SELECTION_PHOTOS} per request", 400,
            )
        for pid in pred_ids:
            if pid not in photo_by_pred:
                return [], json_error(f"Prediction {pid} not found", 404)
        # One workspace query per distinct photo, not per prediction id:
        # several rows on one photo must not cost several round trips each.
        for photo_id in dict.fromkeys(photo_by_pred.values()):
            if not db.workspace_folders.photo_in_workspace(photo_id, db.require_workspace_id()):
                return [], json_error(
                    f"Photo {photo_id} does not belong to the "
                    "active workspace", 403,
                )
        return pred_ids, None

    @blueprint.route("/api/predictions/batch-reject", methods=["POST"])
    def api_batch_reject_predictions() -> ResponseReturnValue:
        """Reject many predictions as a single undoable action.

        A photo with several detections carries one prediction row per
        detection, so Browse groups them into one species row. Dismissing that
        row must be one Cmd-Z, not one per detection.

        Contract, and the transaction that backs it, are ``batch-accept``'s:
        the preconditions and the writes share one ``BEGIN IMMEDIATE``
        transaction, so an Accept and a Reject fired before the panel reloads
        are serialized instead of interleaved. Rows already decided, or from a
        superseded label set, are skipped and counted back.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        pred_ids, err = _parse_prediction_ids(db, body)
        if err is not None:
            return err

        def _decide_batch_reject_predictions() -> ResponseReturnValue:
            return _batch_reject_under_lock(db, pred_ids)
        return prediction_decisions.under_prediction_decision_lock(
            db, _decide_batch_reject_predictions, json_error=json_error,
        )

    def _batch_reject_under_lock(db: Database, pred_ids: list[int]) -> Response:
        """The checks and writes of ``batch-reject``, inside its transaction."""
        # The same filter ``batch-accept`` applies, through the same helper —
        # not a parallel copy that can be tightened on one side only. Without
        # it, a stale panel — or an Accept then Reject before the panel
        # reloads — overwrites an ``accepted`` row with ``rejected`` while the
        # species keyword the accept added stays on the photo: keyword state
        # and review state then contradict each other, and nothing in the UI
        # points at the contradiction. Re-rejecting an already ``rejected``
        # row is skipped for the matching reason: it appends a history item
        # whose ``old_value`` of "pending" never happened.
        already_decided = _decided_prediction_ids(db, pred_ids)
        pred_ids = [pid for pid in pred_ids if pid not in already_decided]

        # Superseded rows are skipped on this side too, through the same
        # helper. A reject writes no keyword, so the damage is smaller than a
        # stale accept's — but it is the same misreport: the user dismisses a
        # species, the row that vanished from every panel is the one marked
        # ``rejected``, and the current prediction the panel *does* show stays
        # pending. One rule, one implementation, both endpoints — the lesson
        # the status precondition already taught here.
        superseded_ids = _superseded_prediction_ids(db, pred_ids)
        pred_ids = [pid for pid in pred_ids if pid not in superseded_ids]

        # Same shape as batch-accept: the workspace half of
        # ``_parse_prediction_ids`` runs outside the lock and a folder detach
        # can slip through in the parse→lock window. A reject writes no
        # keyword, but a workspace-scoped ``prediction_review`` row for a
        # now-foreign photo is the same class of leak the accept side
        # closes, and both endpoints filter identically for the same reason
        # they share ``_decided_prediction_ids``: a rule with two
        # implementations drifts.
        out_of_workspace_ids = (
            prediction_decisions.out_of_workspace_prediction_ids(db, pred_ids)
        )
        pred_ids = [pid for pid in pred_ids if pid not in out_of_workspace_ids]

        items = []
        species = None
        for pid in pred_ids:
            pred = db.predictions.get_decision_row(pid)
            if pred is None:
                continue
            species = species or pred["species"]
            item = _reject_prediction_row(db, pid)
            if item is not None:
                items.append(item)

        # In the same transaction as the statuses it records, for the reason
        # ``batch-accept`` gives.
        if items:
            photo_count = len({item["photo_id"] for item in items})
            desc = f'Rejected prediction "{species}"'
            if photo_count > 1:
                desc += f" on {photo_count} photos"
            db.record_edit(
                "prediction_status", desc, "rejected", items,
                is_batch=photo_count > 1,
            )
        return jsonify({
            "ok": True,
            "rejected": len(items),
            # Reported rather than folded into ``rejected``, under the same
            # name batch-accept uses: a caller that resubmits should be able
            # to tell "nothing to do, already decided" from "nothing matched".
            "already_decided": len(already_decided),
            # Same name and meaning as on the accept side: rows a later
            # classification run replaced.
            "skipped_superseded": len(superseded_ids),
            # Same name and meaning as on the accept side: rows whose photo
            # left the workspace between parse and lock. Reported so a
            # panel-refresh caller can distinguish "detached mid-flight"
            # from "already rejected" or "superseded".
            "skipped_out_of_workspace": len(out_of_workspace_ids),
        })

    def _review_card_decision(db: Database, pred_id: int, decision: str, body: JsonDict) -> ResponseReturnValue:
        """Validate an explicit Review card under the caller's decision lock."""
        ids = body.get('review_prediction_ids')
        workspace = body.get('observed_workspace_id')
        if not isinstance(ids, list) or not ids or len(ids) > 10000 or any(
            type(pid) is not int or pid <= 0 for pid in ids
        ) or type(workspace) is not int:
            return json_error('review_prediction_ids and observed_workspace_id are required', 400)
        try:
            rows = validate_review_card(db, pred_id, list(dict.fromkeys(ids)), workspace)
        except ReviewCardConflict as exc:
            return json_error(str(exc), 409)
        # One decision's unit of work for every member and its history; a
        # partial failure rolls everything back.
        result = accept_review_card(db, rows) if decision == 'accept' else reject_review_card(db, rows)
        return jsonify(result)

    @blueprint.route("/api/predictions/<int:pred_id>/accept", methods=["POST"])
    def api_accept_prediction(pred_id: int) -> ResponseReturnValue:
        """Accept a single prediction as one atomic decision.

        Serialized with every other prediction-decision route through
        ``prediction_decisions.begin_prediction_decision`` — batch-accept,
        batch-reject, single reject, replace-keywords, accept-subject,
        mark-reviewed. Without the lock, a double-clicked Accept, or an Accept
        fired while a batch-reject for the same row is in flight, can both
        pass their status precondition against the same pre-write state and
        both commit. The reject wins the write; the accept's keyword stays on
        the photo; keyword state and review state then contradict each other
        and undo restores a state that never existed. Holding SQLite's writer
        lock across the read *and* the write makes the check-then-write
        indivisible, exactly as the batch endpoints already do.
        """
        db = get_db()
        def _decide_accept_prediction() -> ResponseReturnValue:
            body = request.get_json() if request.is_json else {}
            if not isinstance(body, dict):
                return json_error('JSON body must be an object', 400)
            if 'review_prediction_ids' in body:
                return _review_card_decision(db, pred_id, 'accept', body)
            if prediction_decisions.out_of_workspace_prediction_ids(db, [pred_id]):
                return json_error("Prediction does not belong to the active workspace", 404)
            current_status = _prediction_status(db, pred_id)
            # Missing row falls through to ``accept_prediction`` returning None
            # — the endpoint's historical contract for unknown ids is a 200
            # no-op, not a 404.
            if current_status in _DECIDED_PREDICTION_STATUSES:
                return json_error(
                    f"prediction already {current_status}; cannot accept",
                    409,
                )
            result = review_decisions.accept_prediction(db, pred_id)
            if result and result["affected"]:
                # ``changed_tag=False`` means the photo already carried an
                # equivalent species (hierarchical or root) so the accept only
                # flipped ``prediction_review.status``. Encode that as a JSON
                # ``no_tag`` payload so undo/redo can reverse the status change
                # without untagging (or re-tagging) a keyword the user
                # deliberately kept. Regular accepts use the compact
                # ``str(prediction_id)`` form, which stored edit-history rows
                # also carry.
                def _make_item(a: JsonDict) -> JsonDict:
                    if a.get('changed_tag', True):
                        old_value = str(a['prediction_id'])
                    else:
                        old_value = json.dumps({
                            'prediction_id': a['prediction_id'],
                            'no_tag': True,
                        })
                    return {
                        'photo_id': a['photo_id'],
                        'old_value': old_value,
                        'new_value': str(result['keyword_id']),
                    }
                items = [_make_item(a) for a in result['affected']]
                is_batch = len(result['affected']) > 1
                desc = f'Accepted prediction: added "{result["species"]}"'
                if is_batch:
                    desc += f' to {len(result["affected"])} photos'
                db.record_edit(
                    'prediction_accept', desc, str(result['keyword_id']),
                    items, is_batch=is_batch,
                )
            # Name every row this call decided, not just the one in the URL.
            # A grouped accept expands through the burst, so a caller looping
            # over a selection can have its next row already decided *by this
            # response* — and would otherwise meet the 409 above and report a
            # decision that did land as "not applied". Reporting the ids is
            # the only version of that answer the caller can trust: it is what
            # this transaction wrote, not an inference from a later status
            # read that cannot say who wrote it. Matches the shape
            # ``accept-subject`` already returns.
            return jsonify({
                "ok": True,
                "prediction_ids": (
                    result["accepted_prediction_ids"] if result else []
                ),
                "photo_ids": result["photo_ids"] if result else [],
            })
        return prediction_decisions.under_prediction_decision_lock(
            db, _decide_accept_prediction, json_error=json_error,
        )

    def _subject_accept_items(affected: list[JsonDict]) -> list[HistoryItem]:
        """Keep each alias's real tag mutation and all agreeing model scopes."""
        by_keyword: dict[tuple[int, int], JsonDict] = {}
        for row in affected:
            key = (row["photo_id"], row["keyword_id"])
            meta = by_keyword.setdefault(key, {"prediction_ids": [], "no_tag": True})
            meta["prediction_ids"].append(int(row["prediction_id"]))
            meta["no_tag"] = meta["no_tag"] and not row.get("changed_tag", True)
        items: list[HistoryItem] = []
        for (photo_id, keyword_id), meta in by_keyword.items():
            if not meta["no_tag"]:
                del meta["no_tag"]
            items.append({
                "photo_id": photo_id, "old_value": json.dumps(meta), "new_value": str(keyword_id),
            })
        return items

    @blueprint.route("/api/predictions/<int:pred_id>/accept-subject", methods=["POST"])
    def api_accept_subject_species(pred_id: int) -> ResponseReturnValue:
        """Accept an additional-subject species from Compare, atomically.

        Under the same lock as every other prediction-decision route (see
        ``api_accept_prediction``). The precondition check is on the entry
        row's status: if the user marked it reviewed, or a race with a batch
        endpoint already accepted/rejected it, this endpoint must refuse
        rather than overwrite that decision.
        """
        db = get_db()
        def _decide_accept_subject_species() -> ResponseReturnValue:
            current_status = _prediction_status(db, pred_id)
            if current_status is None:
                return json_error("prediction not found", 404)
            if current_status in _DECIDED_PREDICTION_STATUSES:
                return json_error(
                    f"prediction already {current_status}; cannot accept",
                    409,
                )
            result = review_decisions.accept_subject_species(db, pred_id)
            if result is None:
                return json_error("prediction not found", 404)
            if result["affected"]:
                # One history item per actual keyword, with status-only
                # aliases marked no_tag so replay never invents their tags.
                db.record_edit(
                    "prediction_accept",
                    f'Accepted additional subject species: added "{result["species"]}"',
                    str(result["keyword_id"]),
                    _subject_accept_items(result["affected"]),
                )
            return jsonify({
                "ok": True,
                "species": result["species"],
                "prediction_ids": result["prediction_ids"],
                "photo_ids": [result["photo_id"]],
            })
        return prediction_decisions.under_prediction_decision_lock(
            db, _decide_accept_subject_species, json_error=json_error,
        )

    @blueprint.route("/api/predictions/<int:pred_id>/reject", methods=["POST"])
    def api_reject_prediction(pred_id: int) -> ResponseReturnValue:
        """Reject a single prediction as one atomic decision.

        Serialized with every other prediction-decision route through
        ``prediction_decisions.begin_prediction_decision`` (see
        ``api_accept_prediction``) and refused on a terminal status. Without
        the lock, a reject that read during a Browse batch accept could
        overwrite the accepted status after the batch committed, leaving the
        species keyword on a row marked rejected.
        """
        db = get_db()
        def _decide_reject_prediction() -> ResponseReturnValue:
            body = request.get_json() if request.is_json else {}
            if not isinstance(body, dict):
                return json_error('JSON body must be an object', 400)
            if 'review_prediction_ids' in body:
                return _review_card_decision(db, pred_id, 'reject', body)
            if prediction_decisions.out_of_workspace_prediction_ids(db, [pred_id]):
                return json_error("Prediction does not belong to the active workspace", 404)
            # Review state lives in prediction_review now; predictions.model
            # is renamed to classifier_model. Sibling-alternative rejection
            # goes through the workspace-scoped review table.
            pred = db.predictions.get_decision_row(pred_id)
            # prediction_review has an FK on prediction_id; writing review
            # state for a missing pred would raise an IntegrityError and
            # return 500 where the legacy endpoint returned a harmless
            # no-op. Gate the write on existence so stale IDs stay a clean
            # 404.
            if pred is None:
                return json_error("prediction not found", 404)
            if pred["status"] in _DECIDED_PREDICTION_STATUSES:
                return json_error(
                    f'prediction already {pred["status"]}; cannot reject',
                    409,
                )
            # A burst card's "Not X" answers for the whole burst, the way its
            # "Tag N photos" accept does (``accept_prediction`` expands across
            # the group). Rejecting only the lead left the other members
            # pending and hidden behind a card that read "Rejected", where a
            # later Accept All would tag them X. Expansion follows the accept
            # rule: it only discovers members that are still undecided.
            targets = [(pred["photo_id"], pred_id)]
            if pred["group_id"]:
                for gp in db.predictions.burst_group_members(
                    pred["group_id"], pred["model"], pred_id,
                ):
                    if gp["status"] not in _DECIDED_PREDICTION_STATUSES:
                        targets.append((gp["photo_id"], gp["id"]))
            rejected_ids = []
            items = []
            for _target_photo, target_id in targets:
                rejected_ids.append(target_id)
                item = _reject_prediction_row(db, target_id)
                if item is not None:
                    items.append(item)
            target_photos = list(dict.fromkeys(t[0] for t in targets))
            desc = f'Rejected prediction "{pred["species"]}"'
            if len(target_photos) > 1:
                desc += f" on {len(target_photos)} photos"
            db.record_edit(
                'prediction_status',
                desc,
                'rejected',
                items,
                is_batch=len(target_photos) > 1,
            )
            return jsonify({"ok": True, "rejected_prediction_ids": rejected_ids})
        return prediction_decisions.under_prediction_decision_lock(
            db, _decide_reject_prediction, json_error=json_error,
        )

    def _reject_prediction_row(db: Database, pred_id: int) -> HistoryItem | None:
        """Reject one prediction and its ``alternative`` siblings, in-transaction."""
        pred = db.predictions.get_decision_row(pred_id)
        ids = [pred_id, *db.predictions.alternative_sibling_ids(
            pred["detection_id"], pred["model"], pred["labels_fingerprint"], pred_id,
        )]

        def apply() -> None:
            for target_id in ids:
                review_decisions.update_prediction_status(db, target_id, "rejected")

        return prediction_status_item(db, pred["photo_id"], ids, apply)

    @blueprint.route("/api/predictions/group/<group_id>")
    def api_prediction_group(group_id: str) -> ResponseReturnValue:
        """Get all predictions and photo data for a burst group."""
        db = get_db()
        preds = db.predictions.get_group(group_id)
        rows = [dict(p) for p in preds]
        attach_nested_edit_recipes(db, rows)
        return jsonify(rows)

    def _write_group_flags_and_species(
        db: Database, actionable_picks: list[int], actionable_rejects: list[int],
        species: str, description: str, actionable_clears: list[int] | None = None,
    ) -> tuple[int | None, str, list[int], ErrorResponse | None]:
        """Group apply's flag and species-keyword writes, under its lock.

        Returns ``(kid, local_species, added_picks, error)``: the species
        keyword (or None), its stored spelling, the picks that newly gained
        it, and a 403 response when a write refused. The flag writes'
        current attribution is republished per zone so Cull sees the
        photographer's prediction-group decisions as confirmed.
        """
        local_species = species
        # Flag picks and add species keyword. None of these writes commits:
        # the enclosing decision unit owns the transaction, and an
        # intermediate commit would release the writer lock mid-decision.
        try:
            if local_species:
                kid = db.keywords.add(
                    local_species, is_species=True,
                )
                # Queue/record the stored spelling (see api_add_keyword).
                stored_name = db.keywords.name_of(kid)
                if stored_name:
                    local_species = stored_name
                already_has_species = db.photo_species.get_photos_with_equivalent_species(
                    actionable_picks, kid
                )
                added_picks = []
                for pid in actionable_picks:
                    db.photo_review.set_flag(pid, "flagged")
                    if pid in already_has_species:
                        continue
                    keyword_tagging.tag_photo(db, pid, kid, source="manual")
                    db.pending_changes.queue(
                        pid, "keyword_add", local_species,
                    )
                    added_picks.append(pid)

            else:
                # No species — still flag picks
                kid = None
                already_has_species = set()
                added_picks = []
                for pid in actionable_picks:
                    db.photo_review.set_flag(pid, "flagged")

            # Reject rejects
            for pid in actionable_rejects:
                db.photo_review.set_flag(pid, "rejected")

            # Explicit "Clear flag" choices remove the saved flag; untouched
            # candidates are never listed here and keep theirs.
            for pid in actionable_clears or []:
                db.photo_review.set_flag(pid, "none")

            # Republish current attribution for every explicit zone decision.
            # The flag UPDATE trigger wiped prior attribution; without this,
            # Cull would show these photographer picks/rejects as unverified.
            if actionable_picks:
                db.photo_review.set_current_flag_note(
                    actionable_picks, "flagged", description,
                )
            if actionable_rejects:
                db.photo_review.set_current_flag_note(
                    actionable_rejects, "rejected", description,
                )
            if actionable_clears:
                db.photo_review.set_current_flag_note(
                    actionable_clears, "none", description,
                )
        except ValueError as e:
            # ``prediction_decisions.under_prediction_decision_lock``'s
            # finally will roll back the still-open transaction; returning
            # here just short-circuits the rest of the writes.
            return None, species, [], json_error(str(e), 403)
        return kid, local_species, added_picks, None

    def _record_group_flag_history(
        db: Database, actionable_picks: list[int], actionable_rejects: list[int],
        old_flags: dict[int, str], desc: str, actionable_clears: list[int] | None = None,
    ) -> int | None:
        """Queue group apply's flag sidecar changes and record their undo entry.

        Returns the ``edit_id`` of the recorded flag edit (or ``None`` when
        there was nothing to record) so the caller can attach replay
        attribution to the same transaction.
        """
        # Record flag history for all picks + rejects
        flag_items = []
        for pid in actionable_picks:
            if pid in old_flags:
                flag_items.append({'photo_id': pid, 'old_value': old_flags[pid], 'new_value': 'flagged'})
        for pid in actionable_rejects:
            if pid in old_flags:
                flag_items.append({'photo_id': pid, 'old_value': old_flags[pid], 'new_value': 'rejected'})
        for pid in actionable_clears or []:
            if pid in old_flags:
                flag_items.append({'photo_id': pid, 'old_value': old_flags[pid], 'new_value': 'none'})
        if not flag_items:
            return None
        for item in flag_items:
            db.queue_flag_change_if_enabled(
                item["photo_id"], item["new_value"]
            )
        return db.record_edit(
            'flag', desc, 'group_apply', flag_items,
            is_batch=True,
        )

    def _record_group_pick_accepts(
        db: Database, actionable_picks: list[int], observed: dict[int, str], kid: int | None, local_species: str,
        added_picks: list[int],
    ) -> None:
        """Accept each group pick's member rows and record one undo entry."""
        # A pick accepts its burst member, the way a single Accept does:
        # the member row becomes ``accepted`` and the open siblings in its
        # (detection, model, label set) scope become ``rejected``. Writing
        # ``accepted`` over every prediction on the photo also accepted
        # the alternative species the modal only listed as runners-up.
        pick_pred_ids = _group_pick_prediction_ids(
            db, actionable_picks, observed,
        )
        # Snapshot the pre-apply status of every row the accept can
        # rewrite (the picks and their scope siblings) so undo restores
        # it. Without this, a re-open of an already-applied burst would
        # undo a previously rejected pick back to ``pending``, and a
        # previously accepted sibling back to ``alternative``; the
        # generic scope reset in
        # ``Database._undo_prediction_accept_statuses`` cannot tell that
        # a row wasn't at the default state before the accept.
        prior_pick_statuses = _snapshot_pick_prior_statuses(
            db, pick_pred_ids,
        )
        _accept_group_pick_rows(db, pick_pred_ids)

        # One history entry covers the keyword and the statuses, so undo
        # restores both together. An undo that removed only the keyword would
        # leave the rows accepted, and a later single Accept of the photo
        # would answer 409.
        accept_items = []
        for pid in actionable_picks:
            ids = pick_pred_ids.get(pid) or []
            tagged = pid in added_picks
            if not ids and not tagged:
                continue
            if ids:
                meta = {"prediction_id": ids[0], "prediction_ids": ids}
                if not tagged:
                    meta["no_tag"] = True
                photo_priors = prior_pick_statuses.get(pid) or {}
                if photo_priors:
                    # JSON object keys are strings; keep the encoded form
                    # so ``_undo_prediction_accept_statuses`` sees the
                    # same shape after ``json.loads`` on undo.
                    meta["prior_statuses"] = {
                        str(pred_id): status
                        for pred_id, status in photo_priors.items()
                    }
                old_value = json.dumps(meta)
            else:
                old_value = ''
            accept_items.append({
                'photo_id': pid,
                'old_value': old_value,
                'new_value': str(kid) if kid is not None else '',
            })
        if accept_items:
            has_rows = any(pick_pred_ids.get(pid) for pid in actionable_picks)
            n = len(accept_items)
            if kid is not None:
                desc = f'Added "{local_species}" to {n} photos (group prediction)'
            else:
                desc = f'Accepted group prediction on {n} photos'
            db.record_edit(
                'prediction_accept' if has_rows else 'keyword_add',
                desc,
                str(kid) if kid is not None else '',
                accept_items,
                is_batch=n > 1,
            )

    def _normalize_group_apply_zones(
        picks: object, rejects: object, clears: object,
    ) -> tuple[list[int], list[int], list[int], ErrorResponse | None]:
        """Validate shape, dedup, and reject overlap for picks/rejects/clears.

        ``clears`` names photos whose flag the photographer explicitly
        cleared in the burst, as opposed to candidates left untouched.

        Returns ``(picks, rejects, clears, err_response)``. Validates shape BEFORE
        dedup: ``dict.fromkeys`` treats ``1`` and ``"1"`` as distinct keys
        even though SQLite's INTEGER affinity resolves both to the same
        row, so a mixed payload would survive dedup and still collide on
        ``(edit_id, photo_id)`` in flag_attribution_history. Same bar as
        /api/culling/apply.
        """
        for name, value in (("picks", picks), ("rejects", rejects), ("clears", clears)):
            if not isinstance(value, list):
                return [], [], [], json_error(f"{name} must be a list")
            if any(
                isinstance(pid, bool) or not isinstance(pid, int) or not 0 < pid < 2**63
                for pid in value
            ):
                return [], [], [], json_error(f"{name} must contain valid integer photo ids")
        picks = list(dict.fromkeys(cast("list[int]", picks)))
        rejects = list(dict.fromkeys(cast("list[int]", rejects)))
        clears = list(dict.fromkeys(cast("list[int]", clears)))
        overlap = set(picks) & set(rejects)
        if overlap:
            pid = next(iter(sorted(overlap)))
            return [], [], [], json_error(
                f"Photo {pid} listed in both picks and rejects", 400,
            )
        overlap = (set(picks) | set(rejects)) & set(clears)
        if overlap:
            pid = next(iter(sorted(overlap)))
            return [], [], [], json_error(
                f"Photo {pid} listed in both clears and picks or rejects", 400,
            )
        return picks, rejects, clears, None

    def _apply_prediction_group_decisions(
        db: Database, picks: list[int], rejects: list[int], removed: list[int],
        species: str, observed: dict[int, str], *, flags_only: bool = False,
        clears: list[int] | None = None,
    ) -> ResponseReturnValue:
        """Everything that runs under the prediction-decision lock, in one txn.

        The stale filter, flag/keyword writes, and prediction status writes
        all run inside ``BEGIN IMMEDIATE``: an earlier version filtered stale
        photos and committed the flag/keyword writes *before* taking the lock,
        which let a decision landing in that window leave the photo flagged
        and keyworded while the in-lock recheck refused to update prediction
        status. Holding the write lock across the read that governs the
        writes closes that race.
        """
        # A decision that committed since the modal rendered wins over this
        # apply; those photos drop before any of *this* apply's writes land.
        stale_photos = _stale_group_apply_photos(db, observed)
        actionable_picks = [pid for pid in picks if pid not in stale_photos]
        actionable_rejects = [pid for pid in rejects if pid not in stale_photos]
        actionable_clears = [pid for pid in (clears or []) if pid not in stale_photos]
        if flags_only:
            # Flags-only saves accept no species and leave prediction rows
            # untouched, so a deferred subject assessment does not block them.
            species = ""
        else:
            target_ids = _group_pick_prediction_ids(db, actionable_picks, observed)
            db.predictions.require_identifiable_subjects([
                pred_id for ids in target_ids.values() for pred_id in ids
            ])

        old_flags = {}
        for pid in actionable_picks + actionable_rejects + actionable_clears:
            old = db.photos.get(pid)
            if old:
                old_flags[pid] = old["flag"] or "none"
        # An explicit clear only writes where a saved flag exists; clearing an
        # already-unflagged photo changes nothing and records no history.
        actionable_clears = [
            pid for pid in actionable_clears if old_flags.get(pid, "none") != "none"
        ]
        all_flag_pids = actionable_picks + actionable_rejects + actionable_clears

        # Capture attribution BEFORE the flag UPDATEs so Undo can restore the
        # exact prior note (or lack of one). The invalidation trigger fires on
        # every set_flag — _write_group_flags_and_species republishes a current
        # note per zone and the snapshot below keeps Undo lossless.
        before_attributions = db.photo_review.flag_attributions(all_flag_pids)

        flag_desc = (
            f"Group prediction: flagged {len(actionable_picks)}, "
            f"rejected {len(actionable_rejects)}"
        )
        if actionable_clears:
            flag_desc += f", cleared {len(actionable_clears)}"
        kid, local_species, added_picks, err = _write_group_flags_and_species(
            db, actionable_picks, actionable_rejects, species, flag_desc,
            actionable_clears,
        )
        if err is not None:
            return err

        flag_edit_id = _record_group_flag_history(
            db, actionable_picks, actionable_rejects, old_flags, flag_desc,
            actionable_clears,
        )
        if flag_edit_id is not None and all_flag_pids:
            db.photo_review.record_flag_attribution_history(
                flag_edit_id, all_flag_pids, before_attributions,
                db.photo_review.flag_attributions(all_flag_pids),
            )

        if not flags_only:
            _record_group_pick_accepts(
                db, actionable_picks, observed, kid, local_species, added_picks,
            )
            for pid in actionable_rejects:
                review_decisions.update_predictions_status_by_photo(db, pid, 'rejected')

        # Ungrouping is not a decision — it changes which rows the burst modal
        # shows together, not what any of them means — so it is not gated on
        # the baseline.
        for pred_id in removed:
            review_decisions.ungroup_prediction(db, pred_id)
        # Reported even when zero so the client can tell "nothing was stale"
        # from an older server that never checked.
        return jsonify({"ok": True, "already_decided": len(stale_photos)})

    @blueprint.route("/api/predictions/group/apply", methods=["POST"])
    def api_prediction_group_apply() -> ResponseReturnValue:
        """Apply pick/reject decisions and species to a burst group."""
        db = get_db()
        body = request.get_json(silent=True) or {}
        picks = body.get("picks", [])  # list of photo_ids
        rejects = body.get("rejects", [])  # list of photo_ids
        removed = body.get("removed", [])  # list of prediction_ids to ungroup
        species = body.get("species", "")
        flags_only = body.get("flags_only", False)
        if not isinstance(flags_only, bool):
            return json_error("flags_only must be a boolean", 400)
        observed, observed_err = _parse_observed_statuses(body)
        if observed_err is not None:
            return observed_err

        clears = body.get("clears", [])  # list of photo_ids whose flag was cleared
        picks, rejects, clears, zones_err = _normalize_group_apply_zones(
            picks, rejects, clears,
        )
        if zones_err is not None:
            return zones_err

        for pid in picks + rejects + clears:
            if not db.workspace_folders.photo_in_workspace(pid, db.require_workspace_id()):
                return json_error(f"Photo {pid} is not in the active workspace", 403)

        return prediction_decisions.under_prediction_decision_lock(
            db,
            lambda: _apply_prediction_group_decisions(
                db, picks, rejects, removed, species, observed, flags_only=flags_only,
                clears=clears,
            ),
            json_error=json_error,
        )

    return blueprint
