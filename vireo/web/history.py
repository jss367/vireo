"""Edit history: undo, redo and the edit-history log.

``/api/undo`` and ``/api/redo`` (plus their ``/status`` probes) reverse or
replay the newest undoable ``edit_history`` entry for the library;
``/api/edit-history`` pages through the log. Undo and redo are
prediction-decision routes (they restore ``prediction_review`` statuses), so
they run their check-then-write under the shared lock in
``services.prediction_decisions``.

The follow-up helpers only these routes use live here too: re-reading edit
recipes after an ``edit_recipe`` entry flips, refreshing the pipeline cache's
species fields after a species-affecting entry flips, and detecting whether
an entry changed any flags.
"""

from __future__ import annotations

import json
import logging
import os
from typing import TYPE_CHECKING

from flask import Blueprint, g, jsonify, request
from jobs import WorkspaceBusyError
from services import decision_history, prediction_decisions, subject_selections, subject_verdicts
from services.edit_history import redo_last_undo, undo_last_edit
from services.render_cache import queue_edit_recipe_sync

if TYPE_CHECKING:
    from db import Database
    from flask.typing import ResponseReturnValue
    from services.service_types import ErrorResponse, JsonDict, JsonError
    from web.web_types import GetDb, InvalidatePhotoRenderCache

log = logging.getLogger(__name__)


def _check_transfer_action(action: str) -> None:
    if g.get("nas_transfer_active") and action not in {"flag", "rating", decision_history.HIGHLIGHT}:
        raise WorkspaceBusyError(
            "Only flags, ratings and highlights can be undone or redone during a NAS transfer. "
            "Wait for the transfer to finish, then try again."
        )


def create_history_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    db_path: str,
    *,
    invalidate_photo_render_cache: InvalidatePhotoRenderCache,
) -> Blueprint:
    """Build the undo/redo and edit-history blueprint.

    ``db_path`` locates the pipeline cache directory beside the catalog.

    ``invalidate_photo_render_cache`` is the app's
    ``services.render_cache.RenderCache`` method, shared with
    ``web.photo_edit_recipes``: undoing or redoing an ``edit_recipe`` entry
    must drop the same render caches and queue the same XMP sync rows
    (``services.render_cache.queue_edit_recipe_sync``) a direct recipe write
    does.
    """
    blueprint = Blueprint("history", __name__)

    def _edit_recipe_history_updates(db: Database, edit_id: int) -> dict[str, JsonDict | None]:
        from edit_recipe import recipe_to_json
        photo_ids = db.edit_history.item_photo_ids(edit_id)
        if not photo_ids:
            return {}
        invalidate_photo_render_cache(db, photo_ids)
        updates: dict[str, JsonDict | None] = {}
        with db.transaction():
            for photo_id in photo_ids:
                recipe = db.get_photo_edit_recipe(photo_id)
                updates[str(photo_id)] = recipe
                queue_edit_recipe_sync(
                    db, photo_id, recipe_to_json(recipe) or "",
                )
        return updates

    def _refresh_pipeline_cache_species_from_edit(db: Database, entry: JsonDict) -> bool:
        """Rewrite the pipeline cache's species fields to match the DB after
        undo / redo of a species-affecting edit.

        The ``/api/encounters/species`` route writes the new confirmed set
        onto its target burst (or encounter) and persists the cache in the
        same request, so undo / redo of that write leaves the cache showing
        the pre-undo confirmed set even though the DB tags have flipped. Read
        the affected photos' current species from the DB and rebuild the
        cache's per-photo, per-burst, and per-encounter species fields so a
        Process / Rapid Review reload matches what ``/api/encounters/species``
        would see now.

        Returns ``False`` only when the refresh failed, so the caller can
        tell the user Process Review may be stale; ``True`` otherwise,
        including when the entry had nothing to refresh.
        """
        action = entry.get("action_type") if entry else None
        saved_before_grouping = False
        if action == "pipeline_grouping":
            # A species edit whose cache write changed the encounter
            # structure is recorded as a grouping edit wrapping the photo
            # edit; the grouping restore already put bursts and encounters
            # back from its snapshot, so only the per-photo lists remain.
            try:
                payload = json.loads(entry.get("new_value") or "{}")
            except (TypeError, ValueError):
                payload = {}
            saved_before_grouping = bool(payload.get("saved_before_grouping"))
            if payload.get("photo_only") and not saved_before_grouping:
                # Retired after its cache snapshot went stale: the newer
                # cache belongs to a later analysis and must stay untouched;
                # only the photo edit was reversed.
                return True
            action = (payload.get("photo_edit") or {}).get("action_type")
        if action not in (decision_history.REPLACE, decision_history.GROUP,
                          "species_replace", "keyword_add", "prediction_accept", "identity_alternatives", "assignment_review", "subject_identification",
                          subject_verdicts.ACTION_TYPE, subject_selections.ACTION_TYPE):
            return True
        if action in (decision_history.REPLACE, decision_history.GROUP):
            photo_ids = entry["species_photo_ids"]
        else:
            photo_ids = [
                pid for pid in db.edit_history.item_photo_ids(entry["id"], distinct=True)
                if pid is not None
            ]
        if not photo_ids:
            return True
        if action in (subject_verdicts.ACTION_TYPE, subject_selections.ACTION_TYPE):
            # A verdict changes which regions the photo retains, so its
            # cached evidence (not its confirmed species) is what to redo.
            return subject_verdicts.refresh_pipeline_cache(db, db_path, photo_ids)
        try:
            if saved_before_grouping or action in (
                decision_history.REPLACE, decision_history.GROUP,
                "identity_alternatives", "assignment_review", "subject_identification",
            ):
                from services.identity_alternatives import refresh_species_caches
                return not refresh_species_caches(db, os.path.dirname(db_path), photo_ids)
            with db.transaction(join=True):
                db.hold_read_snapshot()
                identities = db.photo_species.get_species_for_photos(photo_ids, include_identities=True)
            species_by_photo = {pid: [entry['name'] for entry in identities.get(pid, [])] for pid in photo_ids}
            # Photos with no surviving species tags must still be included so
            # the cache clears their confirmed_species_list — get_species_
            # keywords_for_photos omits them entirely.
            for pid in photo_ids:
                species_by_photo.setdefault(pid, [])
            from pipeline import refresh_cache_species_for_photos
            cache_dir = os.path.dirname(db_path)
            # Photos only: burst overrides and encounter fields are owned by
            # the grouping/species-confirm history entries (restored from
            # their recorded snapshots), and a plain keyword edit never
            # changed them.
            refresh_cache_species_for_photos(
                cache_dir, db.catalog_key, species_by_photo,
                photos_only=True, identities_by_photo=identities,
            )
        except Exception:  # broad: the undo already committed; a stale pipeline cache must not fail it
            log.exception(
                "Failed to refresh review cache species after undo/redo of %s",
                action,
            )
            return False
        return True

    def _history_response(
        db: Database, result: JsonDict, operation: str,
        edit_recipe_updates: dict[str, JsonDict | None] | None,
    ) -> JsonDict:
        """The undo/redo response for ``result``, the entry just reversed.

        A pipeline cache that could not be refreshed adds
        ``pipeline_cache_stale`` and a ``warning`` saying what it means;
        the history change itself stands. ``notice`` is something the replay
        did that the description does not say (a withdrawn keep deleting the
        region's unreviewed predictions). ``entry_id`` carries the
        ``edit_history`` row id so the client can tell when a later
        undo/redo is this entry's own inverse (its successful cache
        refresh then resyncs the same photos a failed one left stale).
        """
        cache_refreshed = _refresh_pipeline_cache_species_from_edit(db, result)
        response: JsonDict = {
            "ok": True,
            "undone" if operation == "Undo" else "redone": result["description"],
            "entry_id": result["id"],
            "flags_changed": _history_flags_changed(db, result),
        }
        if result["action_type"] == "rating":
            ids = db.edit_history.item_photo_ids(result["id"], distinct=True)
            rows = db.photos.flags_ratings_and_eyes(ids)
            response["ratings"] = {str(pid): row["rating"] or 0 for pid, row in rows.items()}
        if edit_recipe_updates is not None:
            response["action_type"] = "edit_recipe"
            response["edit_recipes"] = edit_recipe_updates
        if result.get("notice"):
            response["notice"] = result["notice"]
        if not cache_refreshed:
            response["pipeline_cache_stale"] = True
            response["warning"] = (
                f"{operation} saved, but Vireo could not update the saved "
                "Review results to match, so they may still list "
                "the old species for these photos."
            )
        return response

    def _history_flags_changed(db: Database, entry: JsonDict) -> bool:
        action = entry["action_type"]
        if action == "pipeline_grouping":
            payload = json.loads(entry["new_value"])
            if payload.get("flag_items"):
                return True
            action = (payload.get("photo_edit") or {}).get("action_type")
        if action == decision_history.GROUP:
            return entry["flags_changed"]
        if action != "flag":
            return False
        return db.edit_history.has_changed_items(entry["id"])

    @blueprint.route("/api/undo", methods=["POST"])
    def api_undo() -> ResponseReturnValue:
        """Undo the most recent undoable edit.

        A prediction-decision route, so it takes the shared writer lock:
        ``prediction_accept`` entries restore ``prediction_review`` statuses,
        and undo is check-then-write like every other decision path — it reads
        the newest undoable entry, then rewrites the statuses that entry
        recorded. Without the lock it can restore a status on top of a batch
        decision that landed in between, and two overlapping undos can pick
        the same entry and apply it twice.

        A ``CacheRestore`` wraps the decision so a grouping or species-cache
        entry's pipeline-cache save is put back if the outer unit's commit
        fails after ``restore_grouping_edit`` /
        ``restore_species_confirm_cache_edit`` have already exited.
        """
        db = get_db()
        undone = []
        stale: list[Exception] = []

        from services.grouping_history import (
            CacheRestore,
            GroupingHistoryConflict,
            GroupingHistoryStale,
        )
        from services.identity_alternatives import IdentityHistoryConflict, IdentityHistoryStale

        cache_restore = CacheRestore()

        def _apply() -> ErrorResponse | None:
            body = request.get_json(silent=True) or {}
            if not isinstance(body, dict):
                return json_error("Expected a JSON object")
            if "edit_id" in body:
                if type(body["edit_id"]) is not int:
                    return json_error("edit_id must be an integer")
                latest = db.edit_history.latest_undoable()
                if latest is None or latest["id"] != body["edit_id"]:
                    return json_error("This edit is no longer the latest undoable edit", 409)
            try:
                entry = undo_last_edit(db, cache_restore=cache_restore, check_action=_check_transfer_action)
            except (GroupingHistoryStale, IdentityHistoryStale, decision_history.Superseded) as exc:
                # The stale entry was retired: that retirement commits with
                # the decision, and the caller reports the 409 afterwards.
                stale.append(exc)
                return None
            except subject_verdicts.SubjectVerdictError as exc:
                # Subject analysis holds the photo: refuse, and the decision
                # rolls back whatever the replay wrote before it noticed.
                return json_error(str(exc), exc.status)
            if entry is None:
                return json_error("nothing to undo")
            undone.append(entry)
            return None

        try:
            with cache_restore:
                early = prediction_decisions.under_prediction_decision_lock(
                    db, _apply, json_error=json_error,
                )
        except (GroupingHistoryConflict, IdentityHistoryConflict, decision_history.Conflict) as exc:
            return json_error(str(exc), 409)
        if early is not None:
            return early
        if stale:
            return json_error(str(stale[0]), 409)
        result = undone[0]
        edit_recipe_updates = None
        if result.get("action_type") == "edit_recipe":
            # Deliberately outside the locked section: this queues XMP sync
            # rows and commits them itself, and it touches no prediction
            # state, so it has nothing to serialize against.
            edit_recipe_updates = _edit_recipe_history_updates(db, result["id"])
        return jsonify(_history_response(db, result, "Undo", edit_recipe_updates))

    @blueprint.route("/api/undo/status")
    def api_undo_status() -> ResponseReturnValue:
        db = get_db()
        latest = db.edit_history.latest_undoable()
        if not latest:
            return jsonify({"available": False, "description": "", "count": 0})
        total = db.edit_history.count_undoable()
        return jsonify({
            "available": True,
            "description": latest["description"],
            "id": latest["id"],
            "count": total,
        })

    @blueprint.route("/api/redo", methods=["POST"])
    def api_redo() -> ResponseReturnValue:
        """Redo the most recently undone edit.

        Under the prediction decision lock for the reason ``api_undo`` gives,
        and under a ``CacheRestore`` scope for the reason ``api_undo`` gives.
        """
        db = get_db()
        redone = []
        stale: list[Exception] = []

        from services.grouping_history import (
            CacheRestore,
            GroupingHistoryConflict,
            GroupingHistoryStale,
        )
        from services.identity_alternatives import IdentityHistoryConflict, IdentityHistoryStale

        cache_restore = CacheRestore()

        def _apply() -> ErrorResponse | None:
            try:
                entry = redo_last_undo(db, cache_restore=cache_restore, check_action=_check_transfer_action)
            except (GroupingHistoryStale, IdentityHistoryStale, decision_history.Superseded) as exc:
                # Retired with the decision; reported after it, as in undo.
                stale.append(exc)
                return None
            except subject_verdicts.SubjectVerdictError as exc:
                # Refused and rolled back, as in undo.
                return json_error(str(exc), exc.status)
            if entry is None:
                return json_error("nothing to redo")
            redone.append(entry)
            return None

        try:
            with cache_restore:
                early = prediction_decisions.under_prediction_decision_lock(
                    db, _apply, json_error=json_error,
                )
        except (GroupingHistoryConflict, IdentityHistoryConflict, decision_history.Conflict) as exc:
            return json_error(str(exc), 409)
        if early is not None:
            return early
        if stale:
            return json_error(str(stale[0]), 409)
        result = redone[0]
        edit_recipe_updates = None
        if result.get("action_type") == "edit_recipe":
            # Outside the locked section, for the reason ``api_undo`` gives.
            edit_recipe_updates = _edit_recipe_history_updates(db, result["id"])
        return jsonify(_history_response(db, result, "Redo", edit_recipe_updates))

    @blueprint.route("/api/redo/status")
    def api_redo_status() -> ResponseReturnValue:
        db = get_db()
        latest = db.edit_history.oldest_redoable()
        if not latest:
            return jsonify({"available": False, "description": ""})
        return jsonify({
            "available": True,
            "description": latest["description"],
        })

    @blueprint.route("/api/edit-history")
    def api_edit_history() -> ResponseReturnValue:
        db = get_db()
        limit = min(max(1, request.args.get("limit", 50, type=int)), 1000)
        offset = max(0, request.args.get("offset", 0, type=int))
        return jsonify(db.edit_history.list_recent(limit=limit, offset=offset))

    return blueprint
