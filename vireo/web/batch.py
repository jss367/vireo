"""Batch edits over a photo selection: every ``/api/batch/*`` route.

Location (free text, a Google place or saved location keyword, and each
photo's own EXIF GPS resolved to a place), Best Batch flag/reject, keyword
add and remove, wildlife-classification exclusion, and delete. Request
parsing and payloads come from ``web.location_edits`` and
``web.request_args``; sidecar queueing from ``services.pending_changes``;
Google result-language handling from ``places``. The per-photo equivalents
live in ``web.photo_location_keywords``.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import places
from db import KEYWORD_TYPES
from flask import Blueprint, current_app, jsonify, request
from keep_safety import best_batch_application_error
from services import keyword_tagging
from services.edit_history import atomic_edit, change_photo_location, run_atomic_edit
from services.offline_removal import OfflineCopiesAtRisk, OfflineRemoval
from services.pending_changes import (
    queue_keyword_add,
    queue_keyword_remove,
    queue_location_sync_if_enabled,
)
from web.location_edits import (
    LOCATION_NAME_PIPE_ERROR,
    extract_keyword_id,
    extract_place_id,
    location_name_conflict_payload,
    location_name_conflict_response,
    normalize_client_place_details,
    serialize_photo_location,
)
from web.operations import Operation, operation_job
from web.operations import start as start_operation
from web.request_args import MAX_SELECTION_PHOTOS, parse_selection_photo_ids, too_many_photo_ids
from web.review_guards import check_location, inspector_targets, metadata_guard

if TYPE_CHECKING:
    from db import Database
    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.gps_locations import ValueOrError
    from services.service_types import ErrorResponse, JsonDict, JsonError
    from web.background_jobs import JobLaunch
    from web.location_edits import LocationErrors
    from web.web_types import GetDb, InvalidateMissingOriginals, RunBatchDelete


def _finish_batch_location(db: Database, photo_ids: list[int], items: list[JsonDict], location_name: str, new_value: str) -> Response:
    """Record a batch location edit in the route's unit and build the response."""
    if items:
        db.record_edit(
            "photo_location",
            f"set location: {location_name} on {len(items)} photos",
            new_value,
            items,
            is_batch=True,
        )
    return jsonify({
        "ok": True,
        "updated": len(items),
        "location": serialize_photo_location(db, photo_ids[0]),
    })


def _apply_exif_places(db: Database, body: JsonDict, payload: JsonDict) -> Response:
    """Save each group's place on its photos, in the caller's unit of work."""
    if "observed_review" in body:
        targets = [pid for group in payload["groups"] for pid in group["photo_ids"]]
        check_location(db, body, targets)
    details_by_place_id = payload.pop("_details_by_place_id", {})
    keyword_id_by_place_id = {}
    items = []
    group_errors = []
    for group in payload["groups"]:
        place_id = group["place_id"]
        details = details_by_place_id.get(place_id)
        if not details:
            group_errors.append({
                "place_id": place_id,
                "summary": group.get("summary") or place_id,
                "error": "missing_details",
                "code": "missing_details",
                "message": (
                    "Google Maps didn’t return enough information for this "
                    "place. Search again and choose another result."
                ),
            })
            continue
        try:
            # A savepoint: a group whose chain conflicts leaves no
            # partial chain behind while the other groups apply.
            with db.transaction():
                leaf_id = db.upsert_place_chain(details)
        except RuntimeError as err:
            group_errors.append({
                "place_id": place_id,
                "summary": group.get("summary") or place_id,
                **location_name_conflict_payload(err),
            })
            continue
        keyword_id_by_place_id[place_id] = leaf_id

        for pid in group["photo_ids"]:
            item = change_photo_location(db, pid, leaf_id)
            if item is not None:
                items.append(item)

    if items:
        place_count = len(keyword_id_by_place_id)
        db.record_edit(
            "photo_location",
            (
                f"resolved GPS locations for {len(items)} "
                f"{'photo' if len(items) == 1 else 'photos'} "
                f"across {place_count} "
                f"{'place' if place_count == 1 else 'places'}"
            ),
            "from_exif",
            items,
            is_batch=True,
        )

    payload["updated"] = len(items)
    payload["group_errors"] = group_errors
    payload["keyword_ids"] = {
        place_id: keyword_id
        for place_id, keyword_id in keyword_id_by_place_id.items()
    }
    return jsonify(payload)


def create_batch_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    *,
    location_errors: LocationErrors,
    bulk_gps_location_payload: Callable[..., ValueOrError[JsonDict]],
    run_batch_delete: RunBatchDelete,
    invalidate_missing_originals: InvalidateMissingOriginals,
) -> Blueprint:
    """Build the batch-edit blueprint.

    Everything injected is shared with routes or startup work still in
    ``create_app`` (or with other blueprints), so it is passed in rather than
    moved: ``location_errors`` is the app's one
    ``web.location_edits.LocationErrors`` (bound to ``json_error``);
    ``bulk_gps_location_payload`` resolves a selection's EXIF GPS to places
    and is shared with the import blueprint; ``run_batch_delete`` runs the
    delete phases shared with the photos blueprint and the batch-delete job
    launcher; ``invalidate_missing_originals`` drops the missing-originals
    cache after photos are deleted.
    """
    blueprint = Blueprint("batch", __name__)

    @blueprint.post("/api/jobs/assign-locations")
    @operation_job
    def assign_locations(ctx: JobLaunch) -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        raw = body.get("photo_ids")
        if not isinstance(raw, list) or not raw or any(type(i) is not int or i <= 0 for i in raw):
            return json_error("Select photos to assign a location.")
        if "inspector_revision" in body or "observed_review" in body:
            return json_error("Use the inspector to apply this review.")
        ids = list(dict.fromkeys(raw))
        apply = assign_text if body.get("text") is True else assign

        def work(op: Operation) -> JsonDict:
            done = 0
            last: JsonDict = {}
            op.progress("Assigning locations", 0, len(ids))
            for offset in range(0, len(ids), MAX_SELECTION_PHOTOS):
                if op.runner.is_cancelled(op.id):
                    break
                chunk = ids[offset:offset + MAX_SELECTION_PHOTOS]
                values = {**body, "photo_ids": chunk}
                result = current_app.make_response(run_atomic_edit(op.db, lambda values=values: apply(op.db, values)))
                if result.status_code >= 400:
                    payload = result.get_json()
                    payload["completed"] = done
                    payload["error"] = f"{done} of {len(ids)} assigned. " + payload["error"]
                    return op.response((jsonify(payload), result.status_code), payload["error"])
                last = result.get_json()
                done += len(chunk)
                op.checkpoint_result(completed=done, summary=f"Assigned locations to {done:,} of {len(ids):,} photos")
                op.progress("Assigning locations", done, len(ids))
            return op.response(jsonify({**last, "completed": done}),
                               f"Assigned locations to {done:,} of {len(ids):,} photos")

        return start_operation(ctx, "assign-locations", body, work, config={"total": len(ids)})

    def location_targets(db: Database, body: JsonDict) -> tuple[list[int], ErrorResponse | None]:
        """Validate the whole selection before either location route writes to it."""
        raw_ids = body.get("photo_ids", [])
        if not isinstance(raw_ids, list) or not raw_ids:
            return [], json_error("photo_ids required", 400)
        if any(isinstance(pid, bool) or not isinstance(pid, int) for pid in raw_ids):
            return [], json_error("photo_ids must contain only integers", 400)
        ids = list(dict.fromkeys(raw_ids))

        # Plain ID lists stay capped. For the inspector, verify visibility and
        # tags in bulk under the writer lock so the full edit has one undo step.
        inspected = "inspector_revision" in body
        if not inspected and len(ids) > MAX_SELECTION_PHOTOS:
            return [], json_error(too_many_photo_ids(len(ids), MAX_SELECTION_PHOTOS), 400)
        targets = inspector_targets(db, body, ids, location=True)
        if not inspected:
            for pid in targets:
                error = location_errors.photo_location_edit_error(db, pid)
                if error is not None:
                    return [], error
        return targets, None

    @blueprint.route("/api/batch/location/text", methods=["POST"])
    @atomic_edit(get_db)
    def api_batch_set_photo_location_text() -> ResponseReturnValue:
        """Attach one free-text location keyword to multiple photos."""
        return assign_text(get_db(), request.get_json(silent=True) or {})

    def assign_text(db: Database, body: JsonDict) -> ResponseReturnValue:
        photo_ids, error = location_targets(db, body)
        if error is not None:
            return error

        name = body.get("name") or ""
        if not name.strip():
            return json_error("missing name", 400)
        stripped = name.strip()
        # Reject at assignment time: Lightroom reserves ``|`` for the
        # hierarchy delimiter, and ``SidecarEditor.set_location_keywords``
        # cannot round-trip it.
        if "|" in stripped:
            return json_error(LOCATION_NAME_PIPE_ERROR, 400)
        # JSON values: float() rejects anything unusable.
        latitude: Any = body.get("latitude")
        longitude: Any = body.get("longitude")
        if (latitude is None) != (longitude is None):
            return json_error("latitude and longitude must be provided together", 400)
        if latitude is not None:
            try:
                latitude = float(latitude)
                longitude = float(longitude)
            except (TypeError, ValueError):
                return json_error("invalid coordinates", 400)
            if (
                not math.isfinite(latitude)
                or not math.isfinite(longitude)
                or not -90 <= latitude <= 90
                or not -180 <= longitude <= 180
            ):
                return json_error("invalid coordinates", 400)

        check_location(db, body, photo_ids)
        try:
            leaf_id = db.get_or_create_text_location(stripped)
        except ValueError:
            return json_error("missing name", 400)
        if latitude is not None:
            # A custom name chosen from the map should be available as a
            # nearby saved suggestion next time. Preserve an existing
            # location's established map point when the name is reused.
            db.locations.fill_missing_coordinates(leaf_id, latitude, longitude)

        items = []
        for pid in photo_ids:
            item = change_photo_location(db, pid, leaf_id)
            if item is not None:
                items.append(item)
        return _finish_batch_location(db, photo_ids, items, stripped, str(leaf_id))

    @blueprint.route("/api/batch/location", methods=["POST"])
    @atomic_edit(get_db)
    def api_batch_set_photo_location() -> ResponseReturnValue:
        """Attach one Google place location to multiple photos."""
        return assign(get_db(), request.get_json(silent=True) or {})

    def assign(db: Database, body: JsonDict) -> ResponseReturnValue:
        photo_ids, error = location_targets(db, body)
        if error is not None:
            return error

        keyword_id = extract_keyword_id(body)
        place_id = extract_place_id(body)
        if keyword_id is None and not place_id:
            return json_error("missing place_id", 400)

        if keyword_id is not None:
            check_location(db, body, photo_ids)
            keyword_error = location_errors.location_keyword_edit_error(db, keyword_id)
            if keyword_error is not None:
                return keyword_error

            location_name = db.keywords.name_of(keyword_id) or "unknown"
            items = []
            for pid in photo_ids:
                item = change_photo_location(db, pid, keyword_id)
                if item is not None:
                    items.append(item)
            return _finish_batch_location(
                db, photo_ids, items, location_name, str(keyword_id),
            )

        details = normalize_client_place_details(body)
        if details is None:
            import config as cfg
            maps_config = cfg.load()
            key = maps_config.get("google_maps_api_key", "")
            if not key:
                return location_errors.google_maps_not_configured_error()
            details = places.place_details_for_language(
                place_id,
                key,
                places.result_language(maps_config),
            )
            if details is None:
                return location_errors.google_place_not_found_error()

        check_location(db, body, photo_ids)
        try:
            leaf_id = db.upsert_place_chain(details)
        except RuntimeError as err:
            return location_name_conflict_response(err)

        items = []
        for pid in photo_ids:
            item = change_photo_location(db, pid, leaf_id)
            if item is not None:
                items.append(item)
        return _finish_batch_location(
            db, photo_ids, items, details.get('name', 'unknown'), str(leaf_id),
        )

    @blueprint.route("/api/batch/location/from-exif", methods=["POST"])
    def api_batch_set_photo_locations_from_exif() -> ResponseReturnValue:
        """Resolve each photo's EXIF GPS to a place and optionally apply it.

        Body:
          - ``{"photo_ids": [1, 2], "apply": false}``
          - ``{"collection_id": 7, "apply": true}``

        Preview mode performs/caches reverse-geocode lookups and returns
        grouped assignments without linking keywords. Apply mode reuses the
        same resolution path. Google is asked before any write, so other jobs
        can save while a large selection resolves. To choose an inferred park, include
        ``outing_choices: [{"place_id": ..., "photo_ids": [...]}]`` with
        IDs from that outing's inferred_photo_ids and the full source selection.
        Other photos keep their direct GPS suggestions.
        """
        body = request.get_json(silent=True) or {}
        apply_changes = body.get("apply") is True
        db = get_db()

        lookups = {}
        payload, error = bulk_gps_location_payload(db, body, grid_cache=lookups)
        if error is not None:
            return error
        # Set whenever there is no error.
        payload = cast("JsonDict", payload)
        if not apply_changes:
            payload.pop("_details_by_place_id", None)
            return jsonify(payload)

        def apply_saved_lookups() -> ResponseReturnValue:
            # A photo can gain a location, move or leave during the lookups.
            db.hold_writer_lock()
            current, error = bulk_gps_location_payload(db, body, grid_cache=lookups, ask_google=False)
            return error if error is not None else _apply_exif_places(db, body, cast("JsonDict", current))

        return run_atomic_edit(db, apply_saved_lookups)

    @blueprint.route("/api/batch/best-batch-flags", methods=["POST"])
    def api_batch_best_batch_flags() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        best_photo_id = body.get("best_photo_id")
        reject_photo_ids = body.get("reject_photo_ids", [])
        if isinstance(best_photo_id, bool) or not isinstance(best_photo_id, int):
            return json_error("best_photo_id must be an integer")
        if not isinstance(reject_photo_ids, list):
            return json_error("reject_photo_ids must be a list")
        normalized_reject_ids = []
        seen_reject_ids = set()
        for pid in reject_photo_ids:
            if isinstance(pid, bool) or not isinstance(pid, int):
                return json_error("reject_photo_ids must contain only integers")
            if pid == best_photo_id:
                return json_error("best_photo_id cannot also be rejected")
            if pid not in seen_reject_ids:
                normalized_reject_ids.append(pid)
                seen_reject_ids.add(pid)

        desired_flags = {best_photo_id: "flagged"}
        desired_flags.update({pid: "rejected" for pid in normalized_reject_ids})
        photo_ids = list(desired_flags.keys())
        photos_map = db.photos.get_by_ids(photo_ids)
        if len(photos_map) != len(photo_ids):
            return json_error("One or more photos were not found", 404)
        try:
            for pid in photo_ids:
                db._verify_photo_in_workspace(pid)
        except ValueError as e:
            return json_error(str(e), 403)

        # Ranking and legacy writes can set raw flags without manual approval.
        states = db.photo_review.culling_flag_states(photo_ids)
        from subject_readiness import attach_flag_confirmations
        gate_rows = {pid: dict(photos_map[pid]) for pid in photo_ids}
        attach_flag_confirmations(gate_rows.values(), states)
        safety_error = best_batch_application_error(gate_rows, best_photo_id, normalized_reject_ids)
        if safety_error:
            return json_error(safety_error, 409)

        reject_count = len(normalized_reject_ids)
        description = (
            f"Best Batch: flagged best photo and rejected {reject_count} "
            f"{'photo' if reject_count == 1 else 'photos'}"
        )
        # Capture attribution BEFORE any writes so Undo can restore the
        # exact prior note (or lack of one for a legacy flag). The flag
        # UPDATE trigger invalidates attribution rows; without the
        # republish below the explicit Best Batch decision would show as
        # unverified in Cull even for photos already flagged "flagged".
        with db.transaction(immediate=True, join=True):
            before_attributions = db.photo_review.flag_attributions(photo_ids)
            items = []
            flagged_ids = []
            rejected_ids = []
            for pid in photo_ids:
                new_flag = desired_flags[pid]
                old_flag = photos_map[pid]["flag"]
                db.photo_review.set_flag(pid, new_flag, verify_workspace=False)
                db.queue_flag_change_if_enabled(pid, new_flag)
                items.append({
                    "photo_id": pid,
                    "old_value": old_flag,
                    "new_value": new_flag,
                })
                if new_flag == "flagged":
                    flagged_ids.append(pid)
                elif new_flag == "rejected":
                    rejected_ids.append(pid)
            if flagged_ids:
                db.photo_review.set_current_flag_note(flagged_ids, "flagged", description)
            if rejected_ids:
                db.photo_review.set_current_flag_note(rejected_ids, "rejected", description)
            edit_id = db.record_edit(
                "flag",
                description,
                "best_batch_apply",
                items,
                is_batch=True,
            )
            db.photo_review.record_flag_attribution_history(
                edit_id, photo_ids, before_attributions,
                db.photo_review.flag_attributions(photo_ids),
            )
        return jsonify({
            "ok": True,
            "updated": len(items),
            "photos": {
                str(pid): {"flag": desired_flags[pid]}
                for pid in photo_ids
            },
        })

    @blueprint.route("/api/batch/keyword", methods=["POST"])
    @atomic_edit(get_db)
    def api_batch_keyword() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        photo_ids, error = parse_selection_photo_ids(
            db, body, json_error=json_error, limit=None,
        )
        if error is not None:
            return error
        inspector_targets(db, body, photo_ids)
        keyword_id = body.get("keyword_id")
        name = body.get("name", "")
        name = name.strip() if isinstance(name, str) else ""
        if not photo_ids:
            return json_error("photo_ids required")
        if keyword_id is not None:
            if isinstance(keyword_id, bool) or not isinstance(keyword_id, int):
                return json_error("keyword_id must be an integer")
            keyword_row = db.keywords.get_row(keyword_id)
            if keyword_row is None:
                return json_error("keyword not found", 404)
            kid = keyword_row["id"]
            name = keyword_row["name"]
        else:
            if not name:
                return json_error("photo_ids and name required")
            # Route kw_type through add_keyword so its type-reconciliation logic
            # runs (preserves existing user-typed rows; only upgrades 'general').
            # See api_add_keyword for the rationale.
            kw_type_raw = body.get("type")
            kw_type = (
                kw_type_raw
                if isinstance(kw_type_raw, str) and kw_type_raw in KEYWORD_TYPES
                else None
            )
            try:
                with db.transaction():
                    kid = db.keywords.add(name, kw_type=kw_type)
            except ValueError as exc:
                return json_error(str(exc))
            # Queue/record the stored spelling (see api_add_keyword).
            stored = db.keywords.name_of(kid)
            if stored is not None:
                name = stored

        extra = {}
        if "inspector_revision" in body:
            stored_tag = db.keywords.species_assignment_identity(kid)
            if not stored_tag:
                return json_error("keyword not found", 404)
            if stored_tag["type"] == "location":
                return json_error("Use Location to assign a place.", 400)
            extra["keyword_type"] = "taxonomy" if stored_tag["is_species"] else stored_tag["type"]
        already_tagged = db.photo_keywords.photo_ids_tagged_with(kid, photo_ids)
        added_ids = [pid for pid in photo_ids if pid not in already_tagged]

        with db.transaction():
            for pid in added_ids:
                keyword_tagging.tag_photo(db, pid, kid, source='manual')
                queue_keyword_add(db, pid, name)
            items = [{'photo_id': pid, 'old_value': '', 'new_value': str(kid)} for pid in added_ids]
            if items:
                db.record_edit('keyword_add', f'Added "{name}" to {len(added_ids)} photos',
                               str(kid), items, is_batch=True)
        return jsonify({"ok": True, "updated": len(added_ids), "keyword_id": kid, **extra})

    @blueprint.route("/api/batch/wildlife-excluded", methods=["POST"])
    def api_batch_wildlife_excluded() -> ResponseReturnValue:
        """Include or exclude a selection from wildlife processing.

        Missing or out-of-workspace IDs are skipped rather than rejecting
        the entire batch so the endpoint stays consistent with
        ``/api/selection/wildlife-state``: the state endpoint aggregates
        over the accessible subset, and this endpoint applies the change
        to the same subset instead of failing when the panel-supplied
        selection contains a stray ID. The count of skipped IDs is
        returned so the caller can surface it in the same transparent way
        as the state endpoint's ``missing_count``.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        raw_ids = body.get("photo_ids", [])
        excluded = body.get("excluded")
        if not isinstance(raw_ids, list) or not raw_ids:
            return json_error("photo_ids required")
        if not isinstance(excluded, bool):
            return json_error("excluded must be a boolean")

        photo_ids = []
        seen = set()
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return json_error("photo_ids must be integers")
            if raw not in seen:
                photo_ids.append(raw)
                seen.add(raw)

        # Inspector writes require the entire observed selection. Legacy
        # requests still skip missing photos and report their count.
        with metadata_guard(db, body, photo_ids), db.transaction():
            accessible_state = db.photo_review.wildlife_excluded_states(photo_ids)
            accessible_ids = [pid for pid in photo_ids if pid in accessible_state]
            skipped_count = len(photo_ids) - len(accessible_ids)

            desired = 1 if excluded else 0
            changed_ids = [
                photo_id
                for photo_id in accessible_ids
                if accessible_state[photo_id] != desired
            ]
            items = []
            for photo_id in changed_ids:
                old_value = "1" if accessible_state[photo_id] else "0"
                db.update_photo_wildlife_excluded(
                    photo_id, excluded, verify_workspace=False,
                )
                items.append({
                    "photo_id": photo_id,
                    "old_value": old_value,
                    "new_value": "1" if excluded else "0",
                })

            if items:
                description = (
                    "Excluded from wildlife classification"
                    if excluded
                    else "Included in wildlife classification"
                )
                db.record_edit(
                    "wildlife_excluded",
                    f"{description}: {len(items)} photos",
                    "1" if excluded else "0",
                    items,
                    is_batch=True,
                )

        return jsonify({
            "ok": True,
            "updated": len(changed_ids),
            "wildlife_excluded": excluded,
            "photo_ids": changed_ids,
            "skipped_count": skipped_count,
        })

    @blueprint.route("/api/batch/keyword-remove", methods=["POST"])
    @atomic_edit(get_db)
    def api_batch_keyword_remove() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids = body.get("photo_ids", [])
        keyword_id = body.get("keyword_id")
        if not isinstance(photo_ids, list) or not photo_ids:
            return json_error("photo_ids required")
        if isinstance(keyword_id, bool) or not isinstance(keyword_id, int):
            return json_error("keyword_id must be an integer")

        clean_ids = []
        seen = set()
        for raw in photo_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return json_error("photo_ids must be integers")
            if raw not in seen:
                clean_ids.append(raw)
                seen.add(raw)
        if not clean_ids:
            return json_error("photo_ids required")

        inspector_targets(db, body, clean_ids)
        keyword_row = db.keywords.species_assignment_identity(keyword_id)
        if keyword_row is None:
            return json_error("keyword not found", 404)

        for pid in clean_ids:
            if not db.workspace_folders.photo_in_workspace(pid, db.catalog_key):
                return json_error(
                    f"Photo {pid} does not belong to the library", 403
                )

        tagged_set = db.photo_keywords.photo_ids_tagged_with(keyword_id, clean_ids)
        removed_ids = [pid for pid in clean_ids if pid in tagged_set]
        name = keyword_row["name"]
        is_location = (keyword_row["type"] or "") == "location"
        # Untags, their sidecar work and the one undo entry land together.
        with db.transaction():
            for pid in removed_ids:
                keyword_tagging.untag_photo(db, pid, keyword_id, _record_history=True)
                queue_keyword_remove(db, pid, name)
                # See ``api_remove_keyword``: a ``keyword_remove`` on a
                # ``type='location'`` tag leaves the sidecar's
                # ``vireo:locationKeywords`` marker and ownership claim in
                # place. Queue a ``location`` change so the next sync clears
                # the marker (or rewrites it to a still-tagged location).
                if is_location:
                    queue_location_sync_if_enabled(db, pid)

            items = [
                {"photo_id": pid, "old_value": str(keyword_id), "new_value": ""}
                for pid in removed_ids
            ]
            if items:
                db.record_edit(
                    "keyword_remove",
                    f'Removed "{name}" from {len(removed_ids)} photos',
                    str(keyword_id),
                    items,
                    is_batch=True,
                )
        response = {"ok": True, "updated": len(removed_ids)}
        if "inspector_revision" in body:
            response["keyword_type"] = "taxonomy" if keyword_row["is_species"] else keyword_row["type"]
        return jsonify(response)

    @blueprint.app_errorhandler(OfflineCopiesAtRisk)
    def offline_warning(exc: OfflineCopiesAtRisk) -> ResponseReturnValue:
        return jsonify(error=str(exc), code="offline_copies_at_risk", photo_ids=exc.ids,
                       names=exc.names, version=exc.version), 409

    @blueprint.route("/api/batch/save-offline", methods=["POST"])
    def api_save_offline() -> ResponseReturnValue:
        """Save the threatened copies independently of any removal request."""
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected a selection and destination.")
        ids = body.get("photo_ids")
        destination = body.get("destination")
        if not isinstance(ids, list) or not ids or any(type(pid) is not int for pid in ids):
            return json_error("Select the photos to save.")
        if not isinstance(destination, str) or not destination.strip():
            return json_error("Choose a folder for the copies.")
        guard = OfflineRemoval(current_app.config["THUMB_CACHE_DIR"], body.get("version"))
        try:
            folder = guard.save(get_db(), ids, destination)
        except ValueError as exc:
            return json_error(str(exc))
        except OSError as exc:
            return json_error(f"Could not save all offline files. Nothing was removed. {exc}", 409)
        return jsonify(folder=folder, saved=len(ids))

    @blueprint.route("/api/batch/delete", methods=["POST"])
    def api_batch_delete() -> ResponseReturnValue:
        """Delete photos from Vireo, optionally moving files to trash.

        ``mode: "disk_permanent"`` deletes the files with no Trash copy and
        is refused without ``confirm_permanent: true``.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids = body.get("photo_ids", [])
        mode = body.get("mode", "vireo")
        include_companions = body.get("include_companions", False)

        try:
            result = run_batch_delete(
                db, photo_ids, mode, include_companions,
                confirm_permanent=body.get("confirm_permanent") is True,
                offline_confirmation=body.get("offline_confirmation"),
            )
        except ValueError as exc:
            return json_error(str(exc))
        if result.get("deleted"):
            invalidate_missing_originals()
        return jsonify(result)

    return blueprint
