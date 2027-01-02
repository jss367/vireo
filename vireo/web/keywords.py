"""Keywords: the keyword tree, identity reconciliation, and keyword edits.

The ``/api/keywords/*`` routes back the Keywords page and the keyword
pickers: listing (``/api/keywords``, ``/api/keywords/all``), identity
grouping and location-match reconciliation, merge preview/apply,
case-insensitive duplicate detection and cleanup, and per-keyword rename,
retype, move to the top level and delete. Renames and deletes queue the XMP sidecar changes the
edit implies (``keyword_add`` / ``keyword_remove`` and, for location
keywords, a ``location`` change for every descendant-tagged photo).

Linking a keyword to a Google place (``/api/keywords/<id>/link-place``)
lives with the other place routes in ``web/locations.py``.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from flask import Blueprint, jsonify, request
from services import double_species_names
from services.maintenance_history import clean_keywords_with_history
from services.pending_changes import queue_keyword_add, queue_keyword_remove, queue_location_sync_if_enabled
from web.location_edits import accuracy_error
from web.settings import LOCATION_KEYWORDS_SETTING, workspace_effective_setting

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict, JsonError
    from web.web_types import GetDb

log = logging.getLogger(__name__)

# The fields PUT /api/keywords/<id> may change, with the coordinate range for
# latitude and longitude. update_keyword accepts the same names.
_COORDINATE_LIMITS = {"latitude": 90.0, "longitude": 180.0}
_KEYWORD_UPDATE_FIELDS = {"name", "type", "taxon_id", *_COORDINATE_LIMITS}


def _keyword_update_fields(body: JsonDict) -> tuple[JsonDict, str | None]:
    """Return ``(fields, error)`` for a keyword PUT body.

    ``fields`` keeps only the keys update_keyword may write: splatting the
    raw body into ``update_keyword(keyword_id, **body)`` would turn a stray
    ``keyword_id`` key into a TypeError (500) and store a string or object
    latitude as-is. ``error`` names the first invalid field, or is None.
    """
    fields = {k: v for k, v in body.items() if k in _KEYWORD_UPDATE_FIELDS}
    if "name" in fields and not isinstance(fields["name"], str):
        return fields, "name must be a string"
    if "taxon_id" in fields and fields["taxon_id"] is not None and (
        not isinstance(fields["taxon_id"], int)
        or isinstance(fields["taxon_id"], bool)
    ):
        return fields, "taxon_id must be an integer or null"
    for key, limit in _COORDINATE_LIMITS.items():
        if key not in fields or fields[key] is None:
            continue
        value = fields[key]
        if (
            isinstance(value, bool) or not isinstance(value, int | float)
            or not -limit <= value <= limit
        ):
            return fields, f"{key} must be a number from {-limit:g} to {limit:g} or null"
        fields[key] = float(value)
    return fields, None


def _location_pipe_rename_error(body: JsonDict, old_row: Row | None) -> str | None:
    """The refusal for a ``|`` in a rename that lands on a location, or None."""
    # Reject '|' in a rename that lands on a location keyword before we
    # ever touch the row. ``get_or_create_text_location`` refuses pipes
    # at creation time because XMP keyword hierarchies reserve it as the
    # delimiter and there is no reversible XMP encoding. Once such a rename
    # lands, every sync of a photo tagged with the row raises in
    # ``SidecarEditor.set_location_keywords``, leaving the ``location``
    # change queued forever and blocking any other edit that shares
    # its sidecar transaction. Guard both a name-only rename of an
    # existing location and a retype-into-location that also renames.
    rename_target = body.get("name")
    if isinstance(rename_target, str) and "|" in rename_target:
        effective_type = body.get("type")
        if not isinstance(effective_type, str):
            effective_type = old_row["type"] if old_row is not None else None
        if effective_type == "location":
            return (
                "location name may not contain '|' -- XMP keyword "
                "hierarchies reserve it as the level delimiter"
            )
    return None


def _location_rename_requeue_skips(db: Database, affected: list[Row]) -> dict[int, bool]:
    """``{workspace_id: skip}`` for a location-to-location rename.

    A workspace with ``write_location_keywords_to_xmp`` on skips the
    keyword_remove + keyword_add requeue; see
    ``_queue_keyword_rename_sidecars``.
    """
    skip_keyword_requeue_by_ws: dict[int, bool] = {}
    import config as cfg

    try:
        global_cfg = cfg.load()
    except Exception:  # broad: cfg.load() absorbs read errors; this guards its type repair so the rename commits
        log.warning("Could not load config for location rename requeue", exc_info=True)
        global_cfg = {}
    for row in affected:
        ws_id = row["workspace_id"]
        if ws_id in skip_keyword_requeue_by_ws:
            continue
        ws = db.catalog_settings.get(ws_id)
        raw = ws["config_overrides"] if ws else None
        skip_keyword_requeue_by_ws[ws_id] = (
            workspace_effective_setting(
                raw, global_cfg, LOCATION_KEYWORDS_SETTING,
            )
        )
    return skip_keyword_requeue_by_ws


def _queue_keyword_rename_sidecars(db: Database, old_row: Row, new_row: Row, affected: list[Row]) -> None:
    """Carry a keyword rename into species preferences and queued XMP edits."""
    old_name = old_row["name"]
    new_name = new_row["name"]
    old_is_species_keyword = (
        old_row["is_species"] == 1 or old_row["type"] == "taxonomy"
    )
    new_is_species_keyword = (
        new_row["is_species"] == 1 or new_row["type"] == "taxonomy"
    )
    if old_is_species_keyword and new_is_species_keyword:
        pairs = [
            (row["photo_id"], row["workspace_id"]) for row in affected
        ]
        db.species_curation.rename_photo_preferences(
            old_name,
            new_name,
            pairs,
        )
    # A pure location-to-location rename is handled entirely by the
    # ``location`` change _queue_location_path_changes queues WHEN
    # ``write_location_keywords_to_xmp`` is on for the affected
    # workspace: set_location_keywords() writes both flat and
    # hierarchical entries under the new leaf and claims full
    # marker ownership because the sidecar is stripped of the old
    # marker's entries first. Queueing a keyword_add for the new
    # leaf in that case would land it in ``dc:subject`` BEFORE
    # set_location_keywords() runs, at which point it looks
    # pre-existing (existed_flat=True) and gets only hierarchical
    # ownership; a later clear would then leave the renamed flat
    # leaf in XMP indefinitely.
    #
    # When the setting is OFF for a workspace, however, the queued
    # ``location`` change only runs marker cleanup at sync time;
    # set_location_keywords() never writes the new flat leaf, so
    # a pre-existing flat XMP keyword under the OLD name (from a
    # manual entry or an earlier period when the setting was on)
    # would stay behind indefinitely. Fall back to the ordinary
    # keyword_remove + keyword_add for those workspaces so the
    # flat leaf still gets renamed in XMP.
    location_to_location_rename = (
        old_row["type"] == "location"
        and new_row["type"] == "location"
    )
    skip_keyword_requeue_by_ws = (
        _location_rename_requeue_skips(db, affected)
        if location_to_location_rename else {}
    )
    for row in affected:
        if skip_keyword_requeue_by_ws.get(row["workspace_id"], False):
            continue
        queue_keyword_remove(db, row["photo_id"], old_name, workspace_id=row["workspace_id"])
        queue_keyword_add(db, row["photo_id"], new_name, workspace_id=row["workspace_id"])


def _queue_location_retype_add(db: Database, old_row: Row | None, new_row: Row | None, affected: list[Row]) -> None:
    """Keep the flat leaf of a location keyword retyped without a rename."""
    # A location→non-location retype with no name change queues a
    # ``location`` change (``_queue_location_path_changes``) but no
    # keyword_add — the name-change block didn't run. sync_to_xmp()
    # therefore resolves no location path for the photo and
    # remove_vireo_location_keywords()
    # strips the marker-owned flat leaf, leaving XMP without a keyword
    # that the DB still assigns to the photo. Queue an ordinary
    # keyword_add so the flat leaf survives the location cleanup as
    # the user's newly ``general`` keyword. Name-changed retypes
    # already had the add queued for the new spelling.
    if (
        old_row is not None and new_row is not None
        and old_row["type"] == "location"
        and new_row["type"] != "location"
        and old_row["name"] == new_row["name"]
    ):
        for row in affected:
            queue_keyword_add(
                db, row["photo_id"], new_row["name"],
                workspace_id=row["workspace_id"],
            )


def _queue_location_path_changes(
    db: Database, old_row: Row | None, new_row: Row | None, location_affected: list[Row],
) -> None:
    """Requeue ``location`` sync for every photo under a changed location."""
    # If a location keyword's name or type changed, requeue a
    # ``location`` change for every descendant-tagged photo so
    # ``sync_to_xmp`` rewrites the sidecar's hierarchy path and
    # ``vireo:locationKeywords`` marker under the new spelling.
    # ``keyword_remove``/``keyword_add`` only rewrites the flat
    # ``dc:subject`` entry (and only for a leaf rename); the hierarchy
    # and marker require the ``location`` change type. ``queue_change``
    # dedupes silently, so re-running an already-queued photo is
    # harmless.
    if location_affected and old_row is not None and new_row is not None:
        old_was_location = old_row["type"] == "location"
        new_is_location = new_row["type"] == "location"
        name_changed = old_row["name"] != new_row["name"]
        type_changed = old_row["type"] != new_row["type"]
        if (old_was_location or new_is_location) and (
            name_changed or type_changed
        ):
            for row in location_affected:
                db.pending_changes.queue(
                    row["photo_id"],
                    "location",
                    "effective",
                    workspace_id=row["workspace_id"],
                )


def _save_place_point(
    db: Database, keyword_id: int, data: JsonDict, fields: JsonDict, json_error: JsonError,
) -> ResponseReturnValue:
    """Save one location atomically, including its pending sidecar changes."""
    if set(fields) != set(_COORDINATE_LIMITS):
        return json_error("Supply latitude and longitude together, separately from other edits.", 400)
    radius = data.get("accuracy_m")
    if invalid := accuracy_error(radius):
        return json_error(invalid, 400)
    if (fields["latitude"] is None) != (fields["longitude"] is None):
        return json_error("Supply both coordinates or clear both.", 400)
    if radius is not None and fields["latitude"] is None:
        return json_error("Accuracy requires coordinates.", 400)
    with db.transaction(immediate=True):
        row = db.keyword_merges.identity_fields(keyword_id)
        if row is None:
            return json_error("Keyword not found.", 404)
        if row["type"] != "location":
            return json_error("Only location keywords have map pins.", 400)
        if "expected" in data and data["expected"] != {
            key: row[key] for key in ("name", "place_id", "latitude", "longitude", "accuracy_m")
        }:
            return json_error("This location changed. Reopen the keyword manager and try again.", 409)
        moved = any(row[key] != value for key, value in fields.items())
        affected = db.photo_keywords.photo_workspaces_tagged_with(keyword_id) if moved else []
        ids = [photo["photo_id"] for photo in affected]
        before = db.locations.get_effective(ids, verify_workspace=False)
        db.keyword_tree.apply_update(keyword_id, {**fields, "accuracy_m": radius})
        after = db.locations.get_effective(ids, verify_workspace=False)
        # Leave unrelated sidecar work untouched when a camera, reviewed
        # point or another tagged place still supplies the same location.
        for photo in affected:
            pid = photo["photo_id"]
            if before.get(pid) != after.get(pid):
                queue_location_sync_if_enabled(db, pid, workspace_id=photo["workspace_id"])
    return jsonify({"ok": True, "keyword_id": keyword_id, "merged": False})


def create_keywords_blueprint(get_db: GetDb, json_error: JsonError) -> Blueprint:
    """Build the keywords blueprint.

    Nothing beyond ``get_db`` and ``json_error`` is injected: sidecar
    queueing comes from ``services.pending_changes`` and the per-workspace
    location-keywords setting from ``web.settings``.
    """
    blueprint = Blueprint("keywords", __name__)

    @blueprint.route("/api/keywords/all")
    def api_all_keywords() -> ResponseReturnValue:
        db = get_db()
        keywords = db.keyword_tree.list_all()
        return jsonify([dict(k) for k in keywords])

    @blueprint.route('/api/keywords/identities')
    def api_keyword_identities() -> ResponseReturnValue:
        from keyword_identity import grouped_keywords
        return jsonify(grouped_keywords(get_db(), library=request.args.get("library") == "1"))

    @blueprint.route('/api/keywords/location-matches')
    def api_keyword_location_matches() -> ResponseReturnValue:
        from keyword_identity import location_candidates
        return jsonify(location_candidates(get_db(), library=request.args.get("library") == "1"))

    @blueprint.route('/api/keywords/reconcile-location', methods=['POST'])
    def api_reconcile_keyword_location() -> ResponseReturnValue:
        from keyword_identity import reconcile_location
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or any(
            type(body.get(key)) is not int for key in ('source_id', 'target_id')
        ):
            return json_error('source_id and target_id must be integers', 400)
        try:
            result = reconcile_location(
                get_db(), body['source_id'], body['target_id'], library=request.args.get("library") == "1",
            )
        except ValueError as error:
            return json_error(str(error), 400)
        return jsonify(result)

    @blueprint.route('/api/keywords/double-names', methods=['POST'])
    def api_keyword_double_names() -> ResponseReturnValue:
        """The species stored under several names, and the merge that gives each iNaturalist's name.

        Asks iNaturalist for the current names, sending only taxon IDs. Changes
        nothing: each merge goes through ``merge-preview`` and ``merge``.
        """
        from inat import InatApiError
        try:
            return jsonify(double_species_names.review(get_db(), library=request.args.get("library") == "1"))
        except InatApiError as error:
            return json_error(str(error), 502)

    @blueprint.route('/api/keywords/merge-preview', methods=['POST'])
    @blueprint.route('/api/keywords/merge', methods=['POST'])
    def api_merge_keywords() -> ResponseReturnValue:
        from keyword_identity import merge_keywords, preview_keyword_merge
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error('Expected a keyword selection and a keyword to keep.', 400)
        overrides = body.get('overrides')
        if overrides is not None and not isinstance(overrides, dict):
            return json_error('Expected the merge settings as an object.', 400)
        try:
            args = (get_db(), body.get('keyword_ids'), body.get('target_id'))
            library = request.args.get("library") == "1"
            if request.path.endswith('/merge-preview'):
                result = preview_keyword_merge(*args, overrides, library=library)
            else:
                result = merge_keywords(*args, body.get('preview_token'), overrides, library=library)
        except ValueError as error:
            return json_error(str(error), 400)
        return jsonify(result)

    @blueprint.route("/api/keywords")
    def api_keywords() -> ResponseReturnValue:
        db = get_db()
        keywords = db.keyword_tree.get_tree()
        return jsonify([dict(k) for k in keywords])

    @blueprint.route("/api/keywords/duplicates")
    def api_keyword_duplicates() -> ResponseReturnValue:
        """Find case-insensitive duplicate keywords within library.

        Groups by the same slot key as merge_duplicate_keywords()
        — (LOWER(name), parent_id, type, species-bearing) — so the UI does
        not report legitimate same-name-different-slot rows (a taxonomy
        `Robin` and an individual `Robin`, a legacy species-bearing general
        and an ordinary general homonym, or leaves under different parents)
        as duplicates the cleanup endpoint can never actually merge.
        """
        db = get_db()
        ws = db.catalog_key
        dupes = db.keyword_tree.workspace_duplicate_groups(ws)
        results = []
        for d in dupes:
            # Cleanup keeps the earliest variant; set iteration order must
            # not choose a different spelling for the suggested survivor.
            ids = sorted({int(x) for x in d["ids"].split(",")})
            # Count photos per variant within the library
            variants = []
            for kid in ids:
                row = db.photo_keywords.workspace_photo_count(kid, ws)
                if row and row["cnt"] > 0:
                    variants.append({"id": kid, "name": row["name"], "photo_count": row["cnt"]})
            if len(variants) > 1:
                results.append({"variants": variants, "keep": variants[0]["name"]})
        return jsonify(results)

    @blueprint.route("/api/keywords/clean", methods=["POST"])
    def api_clean_keywords() -> ResponseReturnValue:
        """Merge case-insensitive duplicate keywords."""
        db = get_db()
        merged = clean_keywords_with_history(db)
        log.info("Keyword cleanup: merged %d duplicates", merged)
        return jsonify({"ok": True, "merged": merged})

    @blueprint.route("/api/keywords/top-level", methods=["POST"])
    def api_move_keywords_to_top_level() -> ResponseReturnValue:
        from keyword_identity import move_to_top_level
        body = request.get_json(silent=True)
        ids = body.get("keyword_ids") if isinstance(body, dict) else None
        if not isinstance(ids, list) or not ids or any(type(kid) is not int for kid in ids):
            return json_error("keyword_ids must be a list of integers", 400)
        db = get_db()
        with db.transaction():
            moved, blocked = move_to_top_level(db, ids)
        return jsonify({"moved": moved, "blocked": blocked})

    @blueprint.route("/api/keywords/<int:keyword_id>", methods=["PUT"])
    def api_update_keyword(keyword_id: int) -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("Expected a keyword edit.", 400)
        fields, invalid = _keyword_update_fields(body)
        if invalid is not None:
            return json_error(invalid, 400)
        if "accuracy_m" in body:
            return _save_place_point(db, keyword_id, body, fields, json_error)
        body = fields
        # Capture old identity and tagged photos BEFORE the update: a rename
        # or retype can merge this row into a normalized same-slot peer, in
        # which case the original id and its photo_keywords rows are gone
        # afterwards (update_keyword returns the surviving id).
        old_row = db.keyword_tree.rename_state(keyword_id)
        if old_row is None:
            return json_error("keyword not found", 404)
        affected = []
        # Capture affected photos whenever a rename OR a retype is being
        # requested: update_keyword's merge-into-peer path can move photo
        # tags for either kind of change (a type-only PUT with an existing
        # same-name peer under the new type moves the tagged photos onto the
        # peer's stored spelling), and without the snapshot the
        # keyword_remove/keyword_add sidecar queueing below iterates an
        # empty list and XMP keeps exporting the old spelling until another
        # edit occurs.
        if body.get("name") or body.get("type"):
            affected = db.photo_keywords.photo_workspaces_tagged_with(keyword_id)
        # Additionally snapshot photos whose SIDECAR LOCATION path would go
        # stale from this update. A location-keyword rename does not just
        # change ``dc:subject`` (the flat leaf, which the ``affected`` set
        # above covers): it also invalidates the sidecar's
        # ``vireo:locationKeywords`` marker and ``lr:hierarchicalSubject``
        # entry. Renaming an ANCESTOR is worse still -- no photo is tagged
        # with the ancestor directly, so ``affected`` is empty and the
        # sidecar's hierarchy keeps the old ancestor name forever. Recurse
        # down from ``keyword_id`` to catch every descendant-leaf-tagged
        # photo. The gate on ``old_row["type"] == "location"`` covers a
        # rename or a retype away from location; a retype INTO location is
        # rare but also queued so a sidecar written under a former
        # non-location role gets its marker cleaned up on the next sync.
        location_affected = []
        if old_row is not None and (
            old_row["type"] == "location"
            or (isinstance(body.get("type"), str) and body["type"] == "location")
        ):
            location_affected = db.photo_keywords.subtree_photo_workspaces(keyword_id)
        # Reject '|' in a rename that lands on a location keyword before we
        # ever touch the row (see _location_pipe_rename_error).
        invalid = _location_pipe_rename_error(body, old_row)
        if invalid is not None:
            return json_error(invalid, 400)
        # Apply the update first — if it raises, no sidecar changes are queued
        try:
            with db.transaction():
                effective_id = db.update_keyword(keyword_id, **body)
        except ValueError as e:
            return json_error(str(e), 400)
        # Queue sidecar updates only after a successful DB update, using the
        # STORED spelling of the surviving row — update_keyword normalizes
        # the requested name, so it can differ from the raw request value.
        new_row = db.keyword_tree.rename_state(effective_id)
        # The sidecar work for the rename lands as one unit.
        with db.transaction():
            if (
                old_row is not None and new_row is not None
                and old_row["name"] != new_row["name"]
            ):
                _queue_keyword_rename_sidecars(db, old_row, new_row, affected)
            _queue_location_retype_add(db, old_row, new_row, affected)
            _queue_location_path_changes(db, old_row, new_row, location_affected)
        # keywords.html's updateType/renameKeyword/bulk-apply handlers refetch
        # only when `merged` is truthy; without it the UI keeps the deleted
        # source id and its next edit/delete would 404 or hit the wrong row.
        merged = effective_id != keyword_id
        return jsonify({"ok": True, "keyword_id": effective_id, "merged": merged})

    @blueprint.route("/api/keywords/<int:keyword_id>", methods=["DELETE"])
    def api_delete_keyword(keyword_id: int) -> ResponseReturnValue:
        db = get_db()
        # Queue sidecar removals for all affected workspaces
        kw_row = db.keywords.get_row(keyword_id)
        if kw_row is None:
            return json_error("keyword not found", 404)
        # The sidecar removals and the delete land together.
        with db.transaction():
            _delete_keyword_with_sidecars(db, keyword_id, kw_row)
        return jsonify({"ok": True})

    def _delete_keyword_with_sidecars(db: Database, keyword_id: int, kw_row: Row) -> None:
        if kw_row:
            affected = db.photo_keywords.photo_workspaces_tagged_with(keyword_id)
            for row in affected:
                queue_keyword_remove(db, row["photo_id"], kw_row["name"], workspace_id=row["workspace_id"])
            # Deleting a location ancestor detaches its children (they
            # become root-level keywords) but no photo is tagged with the
            # ancestor directly, so ``affected`` is empty and no
            # ``keyword_remove`` reaches the sidecar. Meanwhile the
            # descendant leaves that ARE tagged still export their old
            # hierarchy path (e.g. ``France|Paris``) and the
            # ``vireo:locationKeywords`` marker keeps pointing at the
            # deleted ancestor. Snapshot every descendant-tagged photo
            # (recursively, including the keyword itself for the leaf
            # case) and queue a ``location`` change so ``sync_to_xmp``
            # rewrites the hierarchy path and marker under the surviving
            # ancestor chain on the next sync. ``queue_change`` dedupes,
            # so the same photo appearing under ``affected`` above is
            # harmless.
            if kw_row["type"] == "location":
                location_descendants = db.photo_keywords.subtree_photo_workspaces(keyword_id)
                for row in location_descendants:
                    db.pending_changes.queue(
                        row["photo_id"],
                        "location",
                        "effective",
                        workspace_id=row["workspace_id"],
                    )
        db.keyword_tree.delete(keyword_id)

    return blueprint
