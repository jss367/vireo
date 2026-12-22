"""Photo data API: the ``/api/photos`` listing, query, and per-photo routes.

Browse listing and paging (``/api/photos``, ``/api/photos/query``,
``/api/photos/ids``, ``/api/photos/by-ids``, ``/api/photos/calendar``,
``/api/photos/geo``, ``/api/photos/companion-count``), photo detail
(``/api/photos/<id>``, also served as ``/api/v1/photos[/<id>]`` by the alias
table in ``create_app``), text and similarity search, best-batch scoring,
region sharpness, subjects and primary subject, the wildlife-exclusion toggle,
open-in-external-editor, supported extensions, and the Missing Originals
routes (``/api/photos/missing*``).

Per-photo edit recipes live in ``web/photo_edit_recipes.py``; per-photo
keyword and location edits in ``web/photo_location_keywords.py``.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import subprocess
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

import config as cfg
from app_paths import media_root
from best_batch import DEFAULT_BEST_BATCH_MAX_PHOTOS, best_batch_scope, build_best_batch_response, limit_batch_rows
from burst_evidence import (
    DEFAULT_CLOSE_CALL_MARGIN,
    DEFAULT_FOCUS_CROP_SIZE,
    MAX_CLOSE_CALL_MARGIN,
    MAX_FOCUS_CROP_SIZE,
    MIN_FOCUS_CROP_SIZE,
    build_evidence_pack,
    numeric_query_arg,
)
from config import config_value
from db import Database
from file_replace import replace_file
from flask import Blueprint, after_this_request, jsonify, request
from highlights_payload import photo_highlight_entries
from photo_payload import (
    attach_detections,
    attach_edit_recipes,
    attach_location_statuses,
    attach_nested_edit_recipes,
    attach_prediction_confidence,
    attach_species,
    attach_species_representatives,
    prepare_browse_photo_dicts,
    render_key_for_recipe,
)
from proc import no_window_kwargs
from render_fingerprint import cache_save_options as _render_cache_save_options
from render_fingerprint import metadata_cache_matches as _render_metadata_cache_matches
from render_fingerprint import render_cache_fields as _camera_render_cache_fields
from render_source import (
    companion_image_can_replace_raw_result as _companion_image_can_replace_raw_result,
)
from render_source import (
    image_is_smaller_than_expected as _image_is_smaller_than_expected,
)
from render_source import path_satisfies_recipe_render as _path_satisfies_recipe_render
from render_source import (
    recipe_render_source as _recipe_render_source,
)
from render_source import (
    recipe_source_dimensions as _recipe_source_dimensions,
)
from services import browse_queries, workspace_config, workspace_folders
from services.photo_deletion import permanent_delete_error
from services.photo_review import flag_note
from services.visual_scope import inject_active_visual_model, validate_visual_arg
from sidecar_identity import SidecarCleanup, trash_orphaned_sidecars
from web.app_hooks import claim_search_lane
from web.background_jobs import make_background_job
from web.location_edits import (
    serialize_photo_location,
)
from web.request_args import (
    MAX_FOCUS_PHOTO_IDS,
    MAX_PER_PAGE,
    focus_candidate_ids,
    reject_visual_collection,
    request_bool_arg,
    request_flag_filter,
    request_location_status_filter,
    request_missing_originals_folder_id,
    request_rules_arg,
    request_visual_arg,
    too_many_photo_ids,
)
from web.responses import photo_not_found_error
from working_copy_cache import working_copy_publication_guard

if TYPE_CHECKING:
    from sqlite3 import Row

    import numpy as np
    from flask import Response
    from flask.typing import ResponseReturnValue
    from float_image import FloatImage
    from PIL import Image
    from services.service_types import ErrorResponse, JobDict, JsonDict, JsonError
    from services.trash import TrashService
    from services.visual_scope import RuleTree, VisualScope
    from subject_ranking import SubjectComparison
    from web.background_jobs import JobLaunch
    from web.web_types import (
        AppConfig,
        GetDb,
        GetRunner,
        InvalidateMissingOriginals,
        MissingOriginalsPayload,
        RunBatchDelete,
        StartMissingOriginalsScan,
    )

log = logging.getLogger(__name__)

# An image a handoff render decodes: Pillow, or a float RAW buffer.
type AnyImage = Image.Image | FloatImage
# ``image_loader.load_image`` (tests substitute fakes).
type LoadImage = Callable[..., AnyImage | None]


# A Leaflet marker is substantially heavier than its JSON source row. Keep a
# hard ceiling as a final safety net for very large libraries; the Map UI
# clearly reports truncation and lets users narrow the shared filters.
MAP_RENDER_PHOTO_LIMIT = 10_000


def _map_selection_ids(raw: object) -> list[int]:
    """Validate a Map selection's ``photo_ids``: non-empty integers, deduplicated."""
    if not isinstance(raw, list) or not raw:
        raise ValueError("photo_ids must be a non-empty list")
    for value in raw:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("photo_ids must be integers")
    return list(dict.fromkeys(raw))


def _within_selection(selection_ids: list[int], rules: RuleTree | None) -> JsonDict:
    """``rules`` (None, a flat list or a group) narrowed to the selected photos."""
    clauses: list[JsonDict] = [{"field": "photo_ids", "value": selection_ids}]
    if isinstance(rules, list):
        clauses.extend(rules)
    elif rules is not None:
        clauses.append(rules)
    return {"mode": "all", "rules": clauses}


def _map_selection_summary(db: Database, selection_ids: list[int], shown: list[Row], *, filtered: bool) -> dict[str, int]:
    """Account for every selected photo the map shows or leaves off.

    The buckets partition the selection, so the Map page can say why each
    missing photo is missing rather than just how many markers it drew:
    the map filters hid it, it has no coordinates, its folder is offline
    or missing, or it is no longer in this workspace (deleted, or the
    selection came from another tab before a workspace switch).
    """
    visible = db.photo_visibility.visible_photo_ids(selection_ids)
    statuses = db.locations.get_photo_statuses(visible)
    located = {pid for pid in visible if statuses.get(pid, "none") != "none"}
    if filtered:
        plottable = {
            row["id"] for row in db.locations.get_geolocated_photos(
                rules=_within_selection(selection_ids, None),
            )
        }
    else:
        plottable = {row["id"] for row in shown}
    return {
        "selected": len(selection_ids),
        "shown": len(shown),
        "hidden_by_filters": len(plottable) - len(shown),
        "without_location": len(visible) - len(located),
        "folder_unavailable": len(located - plottable),
        "not_in_workspace": len(selection_ids) - len(visible),
    }


def _unplottable_map_focus(db: Database, photo_id: int) -> JsonDict:
    """Explain why a deep-linked photo is absent from the Map's photo set.

    ``reason`` is ``not_found`` (no such photo in the active workspace),
    ``unavailable`` (its folder is offline or missing, so the map excludes
    it regardless of coordinates), or ``no_coordinates`` (folder is
    available but the photo has no EXIF GPS pair and no assigned location
    with coordinates; ``location_keywords`` lists the name-only locations
    that could be linked to a place).

    Folder availability is checked before coordinate status: a photo in a
    missing folder with a name-only location keyword would otherwise be
    reported as ``no_coordinates``, promising that linking the keyword
    puts it on the map, when the map's folder-status filter would keep it
    off regardless.
    """
    photo = db.photos.get(photo_id, verify_workspace=True)
    if photo is None:
        return {"id": photo_id, "reason": "not_found"}
    focus = {"id": photo_id, "filename": photo["filename"]}
    folder_status = db.photos.get_folder_statuses([photo_id]).get(photo_id)
    if folder_status not in ("ok", "partial"):
        focus["reason"] = "unavailable"
        return focus
    status = db.locations.get_photo_statuses([photo_id]).get(photo_id, "none")
    if status != "none":
        focus["reason"] = "unavailable"
        return focus
    focus["reason"] = "no_coordinates"
    focus["location_keywords"] = [
        {"id": k["id"], "name": k["name"]}
        for k in db.photo_keywords.get_for_photo(photo_id)
        if k["type"] == "location"
    ]
    return focus


def _text_search_response(db: Database, emb_pairs: list[tuple[int, bytes]], query_vec: np.ndarray, *,
                          threshold: float, limit: int,
                          ids_only: bool, model_name: str) -> Response:
    """Rank ``emb_pairs`` against ``query_vec`` and build the search response."""
    import numpy as np

    # Build matrix and compute similarities
    photo_ids = [pid for pid, _ in emb_pairs]
    emb_matrix = np.stack(
        [np.frombuffer(blob, dtype=np.float32) for _, blob in emb_pairs]
    )
    similarities = emb_matrix @ query_vec

    # Filter and sort
    mask = similarities >= threshold
    filtered_ids = [photo_ids[i] for i in range(len(photo_ids)) if mask[i]]
    filtered_sims = similarities[mask]
    total_matches = len(filtered_ids)

    # Top-N by similarity
    if total_matches > 0:
        ranked_indices = np.argsort(filtered_sims)[::-1]
        if ids_only:
            return jsonify({
                "photo_ids": [filtered_ids[idx] for idx in ranked_indices],
                "total_matches": total_matches,
                "model_used": model_name,
            })
        top_indices = ranked_indices[:limit]
        top_pids = [filtered_ids[idx] for idx in top_indices]
        top_sims = [float(filtered_sims[idx]) for idx in top_indices]
        photos_map = db.photos.get_by_ids(top_pids)
        photo_dicts = []
        sims_by_pid = {}
        for pid, sim in zip(top_pids, top_sims, strict=False):
            if pid in photos_map:
                photo_dicts.append(dict(photos_map[pid]))
                sims_by_pid[pid] = round(sim, 4)
        attach_species(db, photo_dicts)
        attach_location_statuses(db, photo_dicts)
        attach_species_representatives(db, photo_dicts)
        attach_detections(db, photo_dicts)
        attach_edit_recipes(db, photo_dicts)
        results = [
            {
                "photo": photo,
                "similarity": sims_by_pid[photo["id"]],
            }
            for photo in photo_dicts
        ]
    else:
        if ids_only:
            return jsonify({
                "photo_ids": [],
                "total_matches": 0,
                "model_used": model_name,
            })
        results = []

    return jsonify({
        "results": results,
        "total_matches": total_matches,
        "model_used": model_name,
    })


# ``photo_ids`` holds the request's raw JSON ids; non-integers are skipped.
def _sort_missing_removals(
    db: Database, ws_id: int, photo_ids: Sequence[Any], delete_sidecars: bool,
) -> tuple[list[int], list[int], list[int], int, list[str]]:
    """Recheck each photo's original before a Missing Originals removal.

    Returns ``(confirmed_ids, restored_ids, folder_offline_ids, skipped,
    sidecar_targets)``: still missing, back on disk, under an unreachable
    folder, unusable ids, and the originals whose sidecars to delete.
    """
    confirmed_ids: list[int] = []
    restored_ids: list[int] = []
    folder_offline_ids: list[int] = []
    skipped = 0
    sidecar_targets: list[str] = []
    folder_online_cache: dict[str, bool] = {}

    def folder_accessible(folder_path: str) -> bool:
        # A path that stats as a directory but cannot be enumerated (a
        # NAS/share ACL denial, no search permission) makes
        # ``os.path.exists`` unreliable for every child, so it counts as
        # offline too.
        cached = folder_online_cache.get(folder_path)
        if cached is not None:
            return cached
        accessible = False
        if os.path.isdir(folder_path):
            try:
                with os.scandir(folder_path):
                    accessible = True
            except OSError:
                accessible = False
        folder_online_cache[folder_path] = accessible
        return accessible

    for raw_id in photo_ids:
        try:
            pid = int(raw_id)
        except (TypeError, ValueError):
            skipped += 1
            continue
        row = db.photos.file_in_workspace(pid, ws_id)
        if not row:
            skipped += 1
            continue
        folder_path = row["folder_path"]
        if not folder_accessible(folder_path):
            # The parent folder/NAS mount is currently unreachable, so
            # ``os.path.exists(src)`` would return False for every row
            # regardless of whether the original was restored before
            # the volume went offline. Deleting under that ambiguity
            # would remove valid Vireo rows; leave the decision for a
            # later scan (once folder health flips or the volume comes
            # back) instead.
            folder_offline_ids.append(pid)
            continue
        src = os.path.join(folder_path, row["filename"])
        if os.path.exists(src):
            # Original is back on disk — the cached "missing" verdict
            # was stale. Keep the Vireo row (and its sidecar).
            restored_ids.append(pid)
            continue
        confirmed_ids.append(pid)
        if delete_sidecars:
            sidecar_targets.append(src)
    return confirmed_ids, restored_ids, folder_offline_ids, skipped, sidecar_targets


# How many kept sidecars a response names; ``sidecars_failed_total`` has them all.
SIDECARS_FAILED_LISTED = 20


def _sidecar_failure_fields(cleanup: SidecarCleanup) -> JsonDict:
    """The response fields naming the sidecars the Trash refused and kept."""
    return {
        "sidecars_failed": cleanup.failures[:SIDECARS_FAILED_LISTED],
        "sidecars_failed_total": len(cleanup.failures),
    }


def _score_sharpness_region(db: Database, raw: object, vireo_dir: str) -> JsonDict:
    """Score one requested region; the region's result row."""
    from image_loader import load_working_image
    from sharpness import _score_from_pil

    if not isinstance(raw, dict):
        return {
            "photo_id": None,
            "sharpness": None,
            "error": "region must be an object",
        }
    raw_photo_id: Any = raw.get("photo_id")  # JSON; int() below rejects bad values
    if isinstance(raw_photo_id, bool):
        return {
            "photo_id": None,
            "sharpness": None,
            "error": "invalid photo_id",
        }
    try:
        photo_id = int(raw_photo_id)
    except (TypeError, ValueError):
        return {
            "photo_id": None,
            "sharpness": None,
            "error": "invalid photo_id",
        }
    photo = db.photos.get(photo_id, verify_workspace=True)
    if not photo:
        return {"photo_id": photo_id, "sharpness": None, "error": "not found"}

    folder = db.folders.get(photo["folder_id"])
    if not folder:
        return {"photo_id": photo_id, "sharpness": None, "error": "folder not found"}

    photo_dict = dict(photo)
    folders = {folder["id"]: folder["path"]}
    # A user reviewing a burst is actively using these working
    # copies; stamp them so quota eviction does not treat them as
    # the least recently used files in the cache.
    img = load_working_image(
        photo_dict, vireo_dir, max_size=1024, folders=folders,
        record_access=True,
    )
    if img is None:
        return {"photo_id": photo_id, "sharpness": None, "error": "could not load image"}

    def _float(name: str, default: float, region: JsonDict = raw) -> float:
        raw_value = region.get(name, default)
        try:
            value = float(raw_value)
        except (TypeError, ValueError):
            raise ValueError(f"invalid {name}") from None
        if not math.isfinite(value):
            raise ValueError(f"invalid {name}")
        return value

    try:
        source_w = _float("source_w", photo["width"] or img.width)
        source_h = _float("source_h", photo["height"] or img.height)
        x = _float("x", 0)
        y = _float("y", 0)
        w = _float("w", source_w)
        h = _float("h", source_h)
    except ValueError as exc:
        return {
            "photo_id": photo_id,
            "sharpness": None,
            "error": str(exc),
        }

    if source_w <= 0 or source_h <= 0:
        source_w, source_h = img.width, img.height

    scale_x = img.width / source_w
    scale_y = img.height / source_h
    try:
        ix = max(0, min(img.width - 1, int(round(x * scale_x))))
        iy = max(0, min(img.height - 1, int(round(y * scale_y))))
        iw = max(1, int(round(w * scale_x)))
        ih = max(1, int(round(h * scale_y)))
    except OverflowError:
        return {
            "photo_id": photo_id,
            "sharpness": None,
            "error": "invalid region bounds",
        }
    if ix + iw > img.width:
        iw = img.width - ix
    if iy + ih > img.height:
        ih = img.height - iy

    if iw < 2 or ih < 2:
        score = None
    else:
        score = _score_from_pil(img, (ix, iy, iw, ih))
    return {
        "photo_id": photo_id,
        "sharpness": score,
        "region": {"x": ix, "y": iy, "w": iw, "h": ih},
    }


def _map_visible_photos(
    db: Database, photos: list[Row], focus_photo_id: int | None, selection_ids: list[int] | None,
) -> tuple[list[Row], JsonDict | None]:
    """The Map's rendered rows: ``(visible_photos, unplottable_focus)``."""
    unplottable_focus = None
    if (
        focus_photo_id is not None
        and selection_ids is None
        and all(p["id"] != focus_photo_id for p in photos)
    ):
        # Plotting the whole library around a photo that is not on it
        # reads as "here is your photo". Send no markers and say why.
        unplottable_focus = _unplottable_map_focus(db, focus_photo_id)
        visible_photos = []
    else:
        visible_photos = list(photos[:MAP_RENDER_PHOTO_LIMIT])
    # A deep-linked photo must remain reachable even when it falls beyond
    # the safety ceiling in the default date ordering. Replace the last
    # visible row rather than exceeding the bound.
    if (
        focus_photo_id is not None
        and visible_photos
        and all(p["id"] != focus_photo_id for p in visible_photos)
    ):
        focused = next((p for p in photos if p["id"] == focus_photo_id), None)
        if focused is not None:
            visible_photos[-1] = focused
    return visible_photos, unplottable_focus


def _attach_photo_file_fields(db: Database, photo: Row, result: JsonDict) -> None:
    """Add the on-disk path and XMP sidecar fields to a photo detail."""
    # Read XMP sidecar keywords
    folder = db.folders.get(photo["folder_id"])
    if folder:
        # Full on-disk path: mirrors the folder-join logic in
        # api_files_reveal. Exposed so the browse-grid "Copy Path"
        # right-click action can read a real filesystem path from the
        # detail response.
        result["path"] = os.path.join(folder["path"], photo["filename"])
        result["folder_name"] = os.path.basename(folder["path"])
        xmp_path = os.path.join(
            folder["path"],
            os.path.splitext(photo["filename"])[0] + ".xmp",
        )
        xmp_keywords = []
        xmp_exists = os.path.exists(xmp_path)
        if xmp_exists:
            from xmp import read_keywords

            xmp_keywords = sorted(read_keywords(xmp_path))
        result["xmp_exists"] = xmp_exists
        result["xmp_keywords"] = xmp_keywords
        result["xmp_path"] = xmp_path
    else:
        result["path"] = ""
        result["folder_name"] = ""
        result["xmp_exists"] = False
        result["xmp_keywords"] = []
        result["xmp_path"] = ""


def _attach_species_reviews(db: Database, photo_id: int, result: JsonDict) -> None:
    reviews = db.species_provenance.reviews(photo_id)
    result["assignment_reviews"] = list(reviews.values())
    result["review_workspace_id"] = db.require_workspace_id()
    result["species_assignments"] = db.species_provenance.assignments(photo_id, reviews=reviews)
    names_by_keyword = {a["keyword_id"]: a for a in result["species_assignments"]}
    for keyword in result["keywords"]:
        names = names_by_keyword.get(keyword["id"], {})
        keyword.update({key: names[key] for key in (
            "display_name", "synonyms", "taxon_id", "source_taxon_id", "scientific_name",
        ) if key in names})


def create_photos_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    get_runner: GetRunner,
    db_path: str,
    config: AppConfig,
    *,
    visual_scope: VisualScope,
    missing_originals_payload: MissingOriginalsPayload,
    start_missing_originals_scan: StartMissingOriginalsScan,
    invalidate_missing_originals: InvalidateMissingOriginals,
    run_batch_delete: RunBatchDelete,
    trash: TrashService,
) -> Blueprint:
    """Build the ``/api/photos`` data blueprint.

    ``config`` is ``app.config`` (``THUMB_CACHE_DIR`` is read at request
    time). The subject-analysis launcher builds its own ``background_job``
    from ``get_runner`` / ``db_path``, as ``web/export.py`` does.

    Per-app state injected from ``create_app``: ``visual_scope`` (the app's
    one ``VisualScope``, which owns the per-app query-text embedding cache),
    the Missing Originals cache methods (``missing_originals_payload``,
    ``start_missing_originals_scan``, ``invalidate_missing_originals`` --
    the app's ``MissingOriginals``), ``run_batch_delete`` (the app's
    ``PhotoDeletion``, shared with ``/api/batch/delete`` and the
    batch-delete job), and ``trash`` (the app's ``TrashService``, which the
    Missing Originals sidecar cleanup moves leftover sidecars through).
    """
    blueprint = Blueprint("photos", __name__)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    @blueprint.route("/api/photos/extensions")
    def api_photos_extensions() -> ResponseReturnValue:
        """Return the distinct lowercased file extensions present in the
        active workspace, sorted.

        The smart-collection rule editor uses this to populate the value
        dropdown for the Extension field. Free-text was silent-failure
        prone — typing ``JPG`` matched nothing because rows are stored as
        ``.jpg``.
        """
        db = get_db()
        return jsonify(workspace_folders.get_workspace_extensions(db))

    @blueprint.route("/api/photos/missing")
    def api_photos_missing() -> ResponseReturnValue:
        """Return cached Missing Originals scan status without filesystem work."""
        db = get_db()
        try:
            folder_id = request_missing_originals_folder_id(db)
        except ValueError as exc:
            return json_error(str(exc))
        except LookupError:
            return json_error("folder not found", 404)
        return jsonify(missing_originals_payload(db, folder_id))

    @blueprint.route("/api/photos/missing/check", methods=["POST"])
    def api_photos_missing_check() -> ResponseReturnValue:
        """Start or reuse a background Missing Originals scan."""
        db = get_db()
        try:
            folder_id = request_missing_originals_folder_id(db)
        except ValueError as exc:
            return json_error(str(exc))
        except LookupError:
            return json_error("folder not found", 404)
        body = request.get_json(silent=True) or {}
        automatic = bool(body.get("automatic"))
        payload = start_missing_originals_scan(
            db,
            folder_id=folder_id,
            automatic=automatic,
        )
        status_code = 202 if payload.get("pending") else 200
        return jsonify(payload), status_code

    @blueprint.route("/api/photos/missing/delete-sidecars", methods=["POST"])
    def api_photos_missing_delete_sidecars() -> ResponseReturnValue:
        """Move leftover .xmp sidecar files to the Trash for photos whose original is gone.

        Body: ``{"photo_ids": [int, ...]}``.

        IDs are resolved server-side against the active workspace — the
        client never names paths directly. Only sidecars whose photo row is
        in the active workspace and whose source is verified missing are
        touched, so a request cannot name an arbitrary ``.xmp`` on disk.

        Response: ``{deleted, skipped, sidecars_failed, sidecars_failed_total}``.
        A sidecar the Trash refuses stays on disk and is listed in
        ``sidecars_failed`` with the reason.
        """
        body = request.get_json(silent=True) or {}
        photo_ids = body.get("photo_ids") or []
        if not isinstance(photo_ids, list):
            return json_error("photo_ids must be a list")

        db = get_db()
        ws_id = db.active_workspace_id
        if ws_id is None:
            return json_error("No active workspace", 400)
        # The same per-photo recheck as /api/photos/missing/remove: rows
        # outside the workspace, under an unreachable folder, or whose
        # original came back are skipped without touching their sidecars.
        (
            _confirmed_ids, restored_ids, folder_offline_ids, skipped,
            sidecar_targets,
        ) = _sort_missing_removals(db, ws_id, photo_ids, True)
        cleanup = trash_orphaned_sidecars(sidecar_targets, trash.trash_paths)
        skipped += len(restored_ids) + len(folder_offline_ids) + cleanup.skipped
        return jsonify({
            "deleted": cleanup.cleaned,
            "skipped": skipped,
            **_sidecar_failure_fields(cleanup),
        })

    @blueprint.route("/api/photos/missing/remove", methods=["POST"])
    def api_photos_missing_remove() -> ResponseReturnValue:
        """Delete Vireo rows for photos whose originals are still gone.

        Body: ``{"photo_ids": [int, ...], "delete_sidecars": bool,
        "mode": "vireo"|"disk"|"disk_permanent"}``. ``disk_permanent`` also
        needs ``"confirm_permanent": true``.

        A ready ``/api/photos/missing`` cache is served for up to
        ``services.missing_originals.STALE_SECONDS`` (30 min) without a filesystem
        recheck, so a photo whose original came back between the last
        scan and the user clicking Remove would otherwise be deleted
        from Vireo by trusting the cache. This endpoint pre-checks each
        photo's source on disk in the active workspace and only forwards
        the still-missing IDs to the shared batch-delete implementation.
        Sidecar cleanup follows the same guard, so a restored original
        never loses its ``.xmp`` either. Leftover sidecars go to the Trash
        in every mode: ``mode`` says what happens to the photos' own files,
        and a sidecar is the only copy of its metadata. One the Trash
        refuses stays on disk; its photo row is still removed, and the
        Audit page's stray-sidecar check lists the file afterwards.

        Response: ``{deleted, restored: [ids], skipped, sidecars_deleted,
        sidecars_skipped, sidecars_failed, sidecars_failed_total, mode}``.
        ``restored`` lets the client show which photos were saved from the
        cache-driven delete so the modal can surface them (e.g. via toast)
        instead of silently discarding the request. ``sidecars_failed``
        names the sidecars that were kept, with the Trash's reason.
        """
        body = request.get_json(silent=True) or {}
        photo_ids = body.get("photo_ids") or []
        if not isinstance(photo_ids, list):
            return json_error("photo_ids must be a list")
        delete_sidecars = bool(body.get("delete_sidecars"))
        mode = body.get("mode", "vireo")
        if mode not in ("vireo", "disk", "disk_permanent"):
            return json_error(
                "mode must be 'vireo', 'disk', or 'disk_permanent'"
            )
        # Checked before the sidecar cleanup below, so a refused request
        # removes nothing.
        confirm_permanent = body.get("confirm_permanent") is True
        unconfirmed = permanent_delete_error(mode, confirm_permanent)
        if unconfirmed:
            return json_error(unconfirmed)

        db = get_db()
        ws_id = db.active_workspace_id
        if ws_id is None:
            return json_error("No active workspace", 400)
        (
            confirmed_ids, restored_ids, folder_offline_ids, skipped,
            sidecar_targets,
        ) = _sort_missing_removals(db, ws_id, photo_ids, delete_sidecars)

        cleanup = SidecarCleanup()
        if delete_sidecars and mode != "vireo":
            cleanup = trash_orphaned_sidecars(sidecar_targets, trash.trash_paths)
        deleted_count = 0
        if confirmed_ids:
            try:
                result = run_batch_delete(
                    db, confirmed_ids, mode, include_companions=False,
                    confirm_permanent=confirm_permanent,
                    offline_confirmation=body.get("offline_confirmation"),
                )
            except ValueError as exc:
                return json_error(str(exc))
            deleted_count = int(result.get("deleted") or 0)
            if deleted_count:
                invalidate_missing_originals()

        # Cancellation of an offline-copy warning must leave sidecars alone.
        if delete_sidecars and mode == "vireo":
            cleanup = trash_orphaned_sidecars(sidecar_targets, trash.trash_paths)

        # A cache invalidation is still worth doing when everything came
        # back online: the ready payload we just refused to trust for
        # deletion is also the one the banner will keep serving until the
        # next scan. Dropping it now forces a fresh check the next time
        # the banner/modal asks, so the restored photos stop appearing
        # as ghosts. Do the same when we deferred rows because a folder
        # was offline: the cache is unreliable evidence for those IDs and
        # the next scan (or health flip) needs to replace it.
        if deleted_count == 0 and (restored_ids or folder_offline_ids):
            invalidate_missing_originals()

        return jsonify({
            "deleted": deleted_count,
            "restored": restored_ids,
            "folder_offline": folder_offline_ids,
            "skipped": skipped,
            "sidecars_deleted": cleanup.cleaned,
            "sidecars_skipped": cleanup.skipped,
            **_sidecar_failure_fields(cleanup),
            "mode": mode,
        })

    @blueprint.route("/api/photos")
    def api_photos() -> ResponseReturnValue:
        import config as cfg
        db = get_db()
        page = request.args.get("page", 1, type=int)
        default_per_page = config_value(cfg.load(), "photos_per_page")
        per_page = max(1, min(request.args.get("per_page", default_per_page, type=int), MAX_PER_PAGE))
        sort = request.args.get("sort", "date")
        folder_id = request.args.get("folder_id", None, type=int)
        collection_id = request.args.get("collection_id", None, type=int)
        # Rules-only path: ``db.photos.list_page``'s collection restriction is
        # built by ``_build_collection_query`` and evaluates ``rules`` alone.
        # ``/api/v1/photos`` aliases this view, so a headless caller that
        # scopes to a visual collection here would silently widen to every
        # metadata match instead of the saved visual result set.
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err
        rating_min = request.args.get("rating_min", None, type=int)
        date_from = request.args.get("date_from", None)
        date_to = request.args.get("date_to", None)
        keyword = request.args.get("keyword", None)
        keyword_match_case = request_bool_arg("keyword_match_case")
        keyword_whole_word = request_bool_arg("keyword_whole_word")
        color_label = request.args.get("color_label", None)
        try:
            flag = request_flag_filter()
            location_status = request_location_status_filter()
        except ValueError as e:
            return json_error(str(e), 400)

        try:
            photos = db.photos.list_page(
                folder_id=folder_id,
                collection_id=collection_id,
                page=page,
                per_page=per_page,
                sort=sort,
                rating_min=rating_min,
                date_from=date_from,
                date_to=date_to,
                keyword=keyword,
                keyword_match_case=keyword_match_case,
                keyword_whole_word=keyword_whole_word,
                color_label=color_label,
                flag=flag,
                location_status=location_status,
            )
        except ValueError as exc:
            return json_error(str(exc), 400)

        # Total count — use count_photos for unfiltered, otherwise use efficient COUNT query
        if not any([folder_id, collection_id, rating_min, date_from, date_to, keyword, color_label, flag, location_status]):
            total = db.photos.count()
        else:
            try:
                total = db.photos.count_filtered(
                    folder_id=folder_id,
                    collection_id=collection_id,
                    rating_min=rating_min,
                    date_from=date_from,
                    date_to=date_to,
                    keyword=keyword,
                    keyword_match_case=keyword_match_case,
                    keyword_whole_word=keyword_whole_word,
                    color_label=color_label,
                    flag=flag,
                    location_status=location_status,
                )
            except ValueError as exc:
                return json_error(str(exc), 400)

        photo_dicts = [dict(p) for p in photos]
        attach_location_statuses(db, photo_dicts)
        attach_species(db, photo_dicts)
        attach_species_representatives(db, photo_dicts)
        attach_detections(db, photo_dicts)
        attach_edit_recipes(db, photo_dicts)

        return jsonify(
            {
                "photos": photo_dicts,
                "total": total,
                "page": page,
                "per_page": per_page,
            }
        )

    @blueprint.route("/api/photos/query", methods=["POST"])
    def api_photos_query() -> ResponseReturnValue:
        """Universal-filter photo query: a smart-collection rule tree plus
        sort and paging. Response shape matches /api/photos so pages can
        switch fetch paths without re-plumbing their renderers.

        ``focus_photo_id`` (optional) serves the page holding that photo
        rather than the requested one and adds ``focus_index`` /
        ``focus_page`` to the response — what Browse re-sorts around so a
        change of sort order keeps the user's selected photo on screen
        without paging forward until it appears. ``page`` reports the page
        actually served, so it equals ``focus_page`` whenever the photo was
        found. A photo the query does not match reports ``focus_index:
        null`` and leaves the requested page alone.

        Design: docs/plans/2026-07-19-universal-filters-design.md.
        """
        db = get_db()
        claim_search_lane(db)
        payload = request.get_json(silent=True)
        if payload is None or not isinstance(payload, dict):
            return json_error("request body must be a JSON object", 400)
        query = _PhotosQuery(db, payload, json_error)
        for check in (
            query.read_paging,
            query.read_scope,
            query.read_focus,
            query.read_visual,
            query.read_availability,
        ):
            err = check()
            if err is not None:
                return err

        # Offset pagination is only self-consistent within one snapshot, and
        # that applies to the visual path too: a deletion landing between the
        # id ordering and ``get_photos_by_ids`` drops rows out of the page the
        # focused position described, so the photo Browse is holding onto goes
        # missing and the selection is cleared. Open the snapshot here — ahead
        # of the visual clause, which returns before the rules path's ``BEGIN``
        # — and release it on every exit, error paths included. Reads only;
        # ``rollback`` is what releases it.
        if query.focus_photo_id is not None:
            db.begin()

            @after_this_request
            def _release_focus_snapshot(response: Response) -> Response:
                if db.in_transaction:
                    db.rollback()
                return response

        visual_info = None
        if query.visual is not None:
            try:
                visual_info, ordered_ids, sims_by_pid = visual_scope.resolve(
                    db, query.rules, query.visual,
                    collection_id=query.collection_id,
                    folder_id=query.folder_id,
                    include_offline_folders=(
                        query.include_offline or query.include_availability
                    ),
                )
            except ValueError as exc:
                return json_error(str(exc), 400)
            if ordered_ids is not None:
                # Healthy visual clause: results are the similarity-ranked
                # matches; sort is relevance by design while it is active.
                # A healthy clause returns similarities with its ordered ids.
                return query.visual_response(
                    visual_info, ordered_ids, cast("dict[int, float]", sims_by_pid),
                )
            # Unhealthy: fall through to metadata-only results with the
            # status attached so the UI can say why — never silently zero.

        if payload.get("ids_only"):
            return query.rules_ids_response(visual_info)
        # A target sitting on a page boundary can move onto the adjacent
        # page when ingestion or deletion commits between the position lookup
        # and the page fetch below. The response would still carry a valid
        # ``focus_page`` while the rows it returns omit the photo — and
        # Browse deliberately does not page towards a focused target, so it
        # would clear the very selection this path exists to preserve. Hold
        # one SQLite read snapshot across the lookup, the counts and the page,
        # the same guarantee ``/api/browse/init`` gives its focused first
        # paint. Opt-in, so ordinary Browse paging keeps its
        # transaction-free behaviour.
        #
        # ``try``/``finally`` rather than ``/api/browse/init``'s rollback
        # before each error return: the enrichers and count queries below can
        # raise something other than ValueError, and the snapshot has to be
        # released on those paths too.
        focus_snapshot = query.focus_photo_id is not None
        if focus_snapshot and not db.in_transaction:
            db.begin()
        try:
            return query.rules_page_response(visual_info)
        finally:
            # rollback(), not commit(): this endpoint is read-only, and the
            # rollback is what releases the snapshot.
            if focus_snapshot and db.in_transaction:
                db.rollback()

    @blueprint.route("/api/photos/ids")
    def api_photo_ids() -> ResponseReturnValue:
        """Return every photo ID matching the current Browse filters."""
        db = get_db()
        sort = request.args.get("sort", "date")
        folder_id = request.args.get("folder_id", None, type=int)
        collection_id = request.args.get("collection_id", None, type=int)
        # Rules-only path — see ``api_photos``. ``db.photos.get_ids`` also
        # goes through ``_build_collection_query``, so a visual collection
        # id would silently widen to every metadata match.
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err
        rating_min = request.args.get("rating_min", None, type=int)
        date_from = request.args.get("date_from", None)
        date_to = request.args.get("date_to", None)
        keyword = request.args.get("keyword", None)
        keyword_match_case = request_bool_arg("keyword_match_case")
        keyword_whole_word = request_bool_arg("keyword_whole_word")
        color_label = request.args.get("color_label", None)
        try:
            flag = request_flag_filter()
            location_status = request_location_status_filter()
        except ValueError as e:
            return json_error(str(e), 400)

        try:
            photo_ids = db.photos.get_ids(
                folder_id=folder_id,
                collection_id=collection_id,
                sort=sort,
                rating_min=rating_min,
                date_from=date_from,
                date_to=date_to,
                keyword=keyword,
                keyword_match_case=keyword_match_case,
                keyword_whole_word=keyword_whole_word,
                color_label=color_label,
                flag=flag,
                location_status=location_status,
            )
        except ValueError as exc:
            return json_error(str(exc), 400)
        return jsonify({"photo_ids": photo_ids, "total": len(photo_ids)})

    @blueprint.route("/api/photos/calendar")
    def api_photos_calendar() -> ResponseReturnValue:
        db = get_db()
        claim_search_lane(db)
        from datetime import date

        year = request.args.get("year", date.today().year, type=int)
        folder_id = request.args.get("folder_id", None, type=int)
        collection_id = request.args.get("collection_id", None, type=int)
        # ``get_calendar_data`` narrows through ``_build_collection_query``,
        # which reads only ``collections.rules``. Without ``visual``, a saved
        # visual collection would silently widen calendar counts to every
        # metadata match.
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err
        try:
            rules = request_rules_arg()
            visual = request_visual_arg()
            rules, _visual_info = visual_scope.apply_to_rules(
                db, rules, visual,
                collection_id=collection_id, folder_id=folder_id,
            )
        except ValueError as e:
            return json_error(str(e), 400)
        try:
            data = db.photos.get_calendar_data(
                year=year, folder_id=folder_id,
                collection_id=collection_id,
                rules=rules,
            )
        except ValueError as e:
            return json_error(str(e), 400)
        return jsonify(data)

    @blueprint.route("/api/photos/<int:photo_id>")
    def api_photo_detail(photo_id: int) -> ResponseReturnValue:
        db = get_db()
        # verify_workspace: this response exposes the absolute path and
        # xmp_path, so a photo outside the active workspace must 404 —
        # mirrors serve_thumbnail / api_files_reveal.
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return photo_not_found_error(legacy_error="not found")

        result = dict(photo)
        attach_location_statuses(db, [result])
        if result["location_status"] == "reviewed_gps":
            position = db.locations.reviewed_position(photo_id)
            if position and position["evidence"].startswith(("pin:", "gpx:")):
                field = "manual_position" if position["evidence"].startswith("pin:") else "gpx_position"
                result[field] = {"latitude": position["latitude"], "longitude": position["longitude"]}

        # Parse exif_data JSON into metadata field
        raw_exif = result.pop("exif_data", None)
        if raw_exif:
            try:
                result["metadata"] = json.loads(raw_exif)
            except (ValueError, TypeError):
                result["metadata"] = None
        else:
            result["metadata"] = None

        keywords = db.photo_keywords.get_for_photo(photo_id)
        result["keywords"] = [dict(k) for k in keywords]
        _attach_species_reviews(db, photo_id, result)
        # Export naming uses the species-rank keyword list, which is narrower
        # than the detail payload's life-list identifications (that list can
        # also contain genus/family rows). Expose the exact export metadata so
        # editor filename previews agree with the file the worker will write.
        result["species"] = db.photo_species.get_species_for_photos(
            [photo_id]
        ).get(photo_id, [])

        # Representative block: the photo's eligible species plus whether this
        # photo is the primary species representative. Only the primary (item 0
        # of species_curation.get_representative_lists, which sorts newest-selection
        # first) flips these flags — secondary reps stay false so shared UI
        # code (context menus, panel buttons) can still offer to promote them
        # via set_species_representative's re-select-to-newest behavior.
        # Keep the legacy ``life_list`` key because shared lightbox/menu code
        # reads it.
        representatives = db.species_curation.get_representative_lists(eligible_only=True)
        life_list_species = db.species_curation.get_photo_life_list_species(photo_id)
        primary_by_species = {
            species: (photo_ids[0] if photo_ids else None)
            for species, photo_ids in representatives.items()
        }
        result["life_list"] = [
            {
                "species": s,
                "is_current_photo": photo_id == primary_by_species.get(s),
                "is_species_representative": photo_id == primary_by_species.get(s),
            }
            for s in life_list_species
        ]
        result["species_representatives"] = result["life_list"]
        result["highlight_list"] = photo_highlight_entries(db, photo_id)

        # Location section: pre-resolved leaf + parent chain so the photo
        # detail panel can render the filled state without a second roundtrip.
        result["location"] = serialize_photo_location(db, photo_id)
        result["edit_recipe"] = db.get_photo_edit_recipe(photo_id)
        result["render_key"] = render_key_for_recipe(result["edit_recipe"])
        # Who set the current flag and why, when a reviewer said so (a
        # headless adjudicator's reject carries its source and reason); None
        # for a hand flag or a flag changed since without history.
        result["flag_note"] = flag_note(db, photo_id, result.get("flag"))
        from camera_denoise import resolve_profile
        from image_loader import RAW_EXTENSIONS
        result["original_is_raw"] = os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
        result["denoise_profile"] = resolve_profile(photo)
        from lens_profiles import resolve_profile as resolve_lens_profile
        result["lens_profile"] = resolve_lens_profile(photo)
        # The shared lightbox normally warms /original after /full settles.
        # In full-resolution preview mode /full already redirects to /original,
        # so tell the client not to repeat that potentially expensive RAW work.
        import config as cfg
        preview_max_size = db.get_effective_config(cfg.load()).get("preview_max_size")
        result["full_uses_original"] = preview_max_size == 0
        # A small photo's natural dimensions cannot reveal the configured cap.
        result["full_preview_max_size"] = 1920 if preview_max_size is None else preview_max_size

        _attach_photo_file_fields(db, photo, result)

        return jsonify(result)

    @blueprint.route("/api/photos/by-ids", methods=["POST"])
    def api_photos_by_ids() -> ResponseReturnValue:
        """Return selected photos in caller order, scoped to the active workspace."""
        db = get_db()
        body = request.get_json(silent=True) or {}
        raw_ids = body.get("photo_ids", [])
        if not isinstance(raw_ids, list):
            return json_error("photo_ids must be a list", 400)
        if not raw_ids:
            return json_error("photo_ids required", 400)
        if len(raw_ids) > 500:
            return json_error(too_many_photo_ids(len(raw_ids), 500), 400)

        photo_ids = []
        seen = set()
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return json_error("photo_ids must be integers", 400)
            if raw in seen:
                continue
            seen.add(raw)
            photo_ids.append(raw)

        photos = []
        for pid in photo_ids:
            photo = db.photos.get(pid, verify_workspace=True)
            if photo:
                photos.append(dict(photo))
        attach_location_statuses(db, photos)
        attach_species(db, photos)
        attach_species_representatives(db, photos)
        attach_detections(db, photos)
        attach_prediction_confidence(db, photos)
        attach_edit_recipes(db, photos)
        return jsonify({"photos": photos})

    @blueprint.route("/api/photos/companion-count", methods=["POST"])
    def api_photos_companion_count() -> ResponseReturnValue:
        """How many of these photos have a companion file.

        The delete dialog's "Also delete N companion files" checkbox is a
        claim about the whole selection, and Browse can hold ids it has never
        loaded — every frame of a collapsed stack, or a Select all that
        reaches past the loaded page. Counting client-side over the loaded
        ones only hid the checkbox and left those companions on disk, so the
        count is taken here instead, against the same rows the delete will
        resolve.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        raw_ids = body.get("photo_ids", [])
        if not isinstance(raw_ids, list):
            return json_error("photo_ids must be a list", 400)
        photo_ids = []
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return json_error("photo_ids must be integers", 400)
            photo_ids.append(raw)
        return jsonify({"count": db.photos.count_with_companions(photo_ids)})

    def _comparison_args(
        db: Database, values: Mapping[str, Any], rows: list[Row],
    ) -> tuple[SubjectComparison | None, ErrorResponse | None]:
        from subject_ranking import parse_comparison, resolve_subject
        try:
            comparison = parse_comparison(values)
            if comparison:
                ids = {r["id"] for r in rows}
                if set(comparison.subject_overrides) - ids:
                    raise ValueError("subject_overrides must refer to photos in this comparison")
                for pid in comparison.subject_overrides:
                    resolve_subject(db, pid, comparison)
        except ValueError as exc:
            return None, json_error(str(exc))
        return comparison, None

    @blueprint.route("/api/photos/<int:photo_id>/best-batch")
    def api_photo_best_batch(photo_id: int) -> ResponseReturnValue:
        """Find neighboring burst frames and rank the best photo in that batch."""
        db = get_db()
        max_gap = request.args.get("gap_seconds", 8.0, type=float)
        max_photos = request.args.get("max_photos", DEFAULT_BEST_BATCH_MAX_PHOTOS, type=int)
        max_gap = max(0.0, min(max_gap, 120.0))
        max_photos = max(2, max_photos)

        burst, method_or_error = best_batch_scope(db, photo_id, max_gap_seconds=max_gap, max_photos=None)
        if burst is None:
            return json_error(method_or_error, 404)
        rows = limit_batch_rows(burst, photo_id, max_photos)

        comparison, err = _comparison_args(db, request.args, rows)
        if err is not None:
            return err
        result, error = build_best_batch_response(db, photo_id, rows, comparison=comparison)
        if error:
            return json_error(error, 404)
        # build_best_batch_response returns a result whenever error is empty.
        result = cast("JsonDict", result)
        result["scope_method"] = method_or_error
        result["burst_photo_count"] = len(burst)
        attach_nested_edit_recipes(db, result)
        return jsonify(result)

    def _selected_best_batch_rows(
        db: Database, body: object, *, single_subject: bool = False,
    ) -> tuple[list[int], list[Row], ErrorResponse | None]:
        """``(photo_ids, rows, None)`` for a selected-photos batch body, or
        ``([], [], error_response)``.

        Shared by the Best Batch and burst-evidence POST routes so both
        accept integer ids in caller order. At least two must be visible
        in an online folder. Subject evidence can use one available photo.
        """
        if not isinstance(body, dict):
            return [], [], json_error("request body must be a JSON object")
        raw_ids = body.get("photo_ids", [])
        if not isinstance(raw_ids, list) or not raw_ids:
            return [], [], json_error("photo_ids required")

        photo_ids: list[int] = []
        seen: set[int] = set()
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return [], [], json_error("photo_ids must be integers", 400)
            if raw in seen:
                continue
            seen.add(raw)
            photo_ids.append(raw)
        if len(photo_ids) < 2 and not single_subject:
            return [], [], json_error("at least two selected photos are required", 400)

        rows = db.photos.best_batch_rows_by_ids(photo_ids)
        by_id = {row["id"]: row for row in rows}
        rows = [by_id[pid] for pid in photo_ids if pid in by_id]
        if not rows and single_subject:
            return [], [], json_error("No selected photo is available", 404)
        if len(rows) < 2 and not (single_subject and len(photo_ids) == 1):
            return [], [], json_error("at least two selected photos are required", 400)
        return photo_ids, rows, None

    @blueprint.route("/api/photos/best-batch", methods=["POST"])
    def api_selected_photos_best_batch() -> ResponseReturnValue:
        """Rank an explicit selected set as a temporary best-batch group."""
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids, rows, err = _selected_best_batch_rows(db, body)
        if err is not None:
            return err

        comparison, err = _comparison_args(db, body, rows)
        if err is not None:
            return err
        result, error = build_best_batch_response(db, photo_ids[0], rows, comparison=comparison)
        if error:
            return json_error(error, 404)
        # build_best_batch_response returns a result whenever error is empty.
        result = cast("JsonDict", result)
        result["scope_method"] = "selected_photos"
        attach_nested_edit_recipes(db, result)
        return jsonify(result)

    def _evidence_pack_args() -> tuple[float, int, ErrorResponse | None]:
        """``(margin, focus_size, None)`` from the request, or ``(0.0, 0, error)``."""
        try:
            margin = numeric_query_arg(request.args, "margin", DEFAULT_CLOSE_CALL_MARGIN,
                                       float, 0, MAX_CLOSE_CALL_MARGIN)
            focus_size = numeric_query_arg(request.args, "focus_size", DEFAULT_FOCUS_CROP_SIZE,
                                           int, MIN_FOCUS_CROP_SIZE, MAX_FOCUS_CROP_SIZE)
        except ValueError as exc:
            return 0.0, 0, json_error(str(exc))
        return margin, focus_size, None

    @blueprint.route("/api/photos/<int:photo_id>/burst-evidence")
    def api_photo_burst_evidence(photo_id: int) -> ResponseReturnValue:
        """The burst around one photo as an evidence pack.

        The Best Batch ranking (same scope rules and scorer as
        ``/api/photos/<id>/best-batch``) plus ``coverage`` (how many frames
        have detection, mask, quality and eye features), ``ambiguity`` (the
        rule-based reasons the scorer's pick needs a reviewer), ``scoring``
        (the settings the verdict depends on) and, per card, the 1:1
        ``focus_crop_url`` and its mask-shaded twin. ``margin`` and
        ``focus_size`` tune the close-call gap and the crop side. See
        ``docs/plans/2026-10-17-burst-evidence-adjudication-design.md``.
        """
        db = get_db()
        margin, focus_size, err = _evidence_pack_args()
        if err is not None:
            return err
        try:
            max_gap = numeric_query_arg(request.args, "gap_seconds", 8.0, float, 0, 120)
            max_photos = numeric_query_arg(request.args, "max_photos", DEFAULT_BEST_BATCH_MAX_PHOTOS, int, 2)
        except ValueError as exc:
            return json_error(str(exc))
        burst, method_or_error = best_batch_scope(db, photo_id, max_gap_seconds=max_gap, max_photos=None)
        if burst is None:
            return json_error(method_or_error, 404)
        rows = limit_batch_rows(burst, photo_id, max_photos)
        comparison, err = _comparison_args(db, request.args, rows)
        if err is not None:
            return err
        pack = build_evidence_pack(
            db, photo_id, rows,
            effective_cfg=db.get_effective_config(cfg.load()),
            margin=margin, focus_size=focus_size, comparison=comparison,
        )
        pack["scope_method"] = method_or_error
        pack["burst_photo_count"] = len(burst)
        return jsonify(pack)

    @blueprint.route("/api/photos/burst-evidence", methods=["POST"])
    @background_job
    def api_selected_photos_burst_evidence(ctx: JobLaunch) -> ResponseReturnValue:
        """The evidence pack for an explicit selection (``{"photo_ids": [...]}``).

        Selected-subject evidence also accepts one photo. Returns the same pack
        as ``GET /api/photos/<id>/burst-evidence`` with ``scope_method``
        ``selected_photos``.
        """
        db = get_db()
        margin, focus_size, err = _evidence_pack_args()
        if err is not None:
            return err
        body = request.get_json(silent=True) or {}
        photo_ids, rows, err = _selected_best_batch_rows(db, body, single_subject=True)
        if err is not None:
            return err
        comparison, err = _comparison_args(db, body, rows)
        if err is not None:
            return err
        if len(rows) == 1 and comparison is None:
            return json_error("at least two selected photos are required", 400)
        if "analyze" in body and not isinstance(body["analyze"], bool):
            return json_error("analyze must be a boolean")
        if body.get("analyze"):
            if comparison is None:
                return json_error("A species or subject selection is required for comparison analysis")
            from subject_analysis import analyze_comparison
            ids = [row["id"] for row in rows]
            effective = db.get_effective_config(cfg.load())
            return ctx.start("analyze-subjects", lambda job: analyze_comparison(ctx, job, ids, comparison, effective),
                             config={"photo_ids": ids, "requested_species": comparison.requested_species})
        pack = build_evidence_pack(
            db, photo_ids[0], rows,
            effective_cfg=db.get_effective_config(cfg.load()),
            margin=margin, focus_size=focus_size, comparison=comparison,
        )
        from analysis_moves import estimate
        pack["scope_method"] = "selected_photos"
        pack["verification"] = estimate(db, [row["id"] for row in rows])
        return jsonify(pack)

    def _map_request_scope(
        db: Database, folder_id: int | None,
    ) -> tuple[list[int] | None, RuleTree | None, JsonDict | None]:
        """``(selection_ids, rules, visual_info)`` for a Map request.

        Raises ``ValueError`` for a malformed body, rules or visual clause.
        """
        selection_ids = None
        if request.method == "POST":
            body = request.get_json(silent=True)
            if not isinstance(body, dict):
                raise ValueError("request body must be a JSON object")
            selection_ids = _map_selection_ids(body.get("photo_ids"))
            rules = body.get("rules") or None
            visual = validate_visual_arg(body.get("visual"))
        else:
            rules = request_rules_arg()
            visual = request_visual_arg()
        # Fill in the active visual model on any UI-emitted
        # ``has_visual_index`` rule that omits it. Without this a Map
        # filter for "has index" (rule sent without a ``model`` key)
        # would match any embedding row, so a workspace with stale
        # embeddings from an inactive model would surface photos that
        # are not indexed for the currently-active visual search —
        # /api/photos/query already injects here (line 5691), so the
        # Map path must match to stay consistent.
        rules = inject_active_visual_model(rules)
        # Restrict the visual candidate set to plottable photos so a
        # workspace whose only embeddings live on non-plottable photos
        # doesn't return ``status: ok`` with ids that
        # ``locations.get_geolocated_photos`` then intersects to zero — the user
        # would see a "visual match" chip over an empty map with no
        # fallback / no-index warning.
        plottable_ids = (
            db.locations.get_plottable_photo_ids(folder_id=folder_id)
            if visual is not None else None
        )
        if plottable_ids is not None and selection_ids is not None:
            selected = set(selection_ids)
            plottable_ids = [pid for pid in plottable_ids if pid in selected]
        rules, visual_info = visual_scope.apply_to_rules(
            db, rules, visual, folder_id=folder_id,
            candidate_photo_ids=plottable_ids,
        )
        return selection_ids, rules, visual_info

    @blueprint.route("/api/photos/geo", methods=["GET", "POST"])
    def api_photos_geo() -> ResponseReturnValue:
        """Plottable photos for the Map page.

        GET reads the filter bar's ``rules`` and ``visual`` from the query
        string. POST carries them in a JSON body together with
        ``photo_ids`` — a Browse selection opened with View on Map, which
        can be too long for a URL — and limits the map to those photos. Its
        response adds ``selection``, which accounts for every selected photo
        the map does not show.
        """
        db = get_db()
        folder_id = request.args.get("folder_id", None, type=int)
        focus_photo_id = request.args.get("photo_id", None, type=int)
        try:
            selection_ids, rules, visual_info = _map_request_scope(db, folder_id)
        except ValueError as e:
            return json_error(str(e), 400)

        try:
            photos = db.locations.get_geolocated_photos(
                folder_id=folder_id,
                rules=(
                    rules if selection_ids is None
                    else _within_selection(selection_ids, rules)
                ),
            )
        except ValueError as e:
            return json_error(str(e), 400)

        total_photos = db.photos.count()
        total_without_coordinates = db.locations.count_photos_without_coordinates()
        total_geolocated = total_photos - total_without_coordinates

        total_filtered = len(photos)
        visible_photos, unplottable_focus = _map_visible_photos(
            db, photos, focus_photo_id, selection_ids,
        )

        photo_dicts = [dict(p) for p in visible_photos]
        attach_edit_recipes(db, photo_dicts)

        response = {
            "photos": photo_dicts,
            "total_filtered": total_filtered,
            "total_rendered": len(photo_dicts),
            "render_limit": MAP_RENDER_PHOTO_LIMIT,
            "truncated": (
                unplottable_focus is None and total_filtered > len(photo_dicts)
            ),
            "total_photos": total_photos,
            "total_geolocated": total_geolocated,
            "total_without_coordinates": total_without_coordinates,
            # Compatibility for older clients; new UI uses coordinate-neutral
            # names because assigned locations are included in these totals.
            "total_with_gps": total_geolocated,
            "total_without_gps": total_without_coordinates,
        }
        # Surface the visual clause's status so the filter bar's visual
        # chip can warn on fallback — without this the chip advertises a
        # visual search that silently returned metadata-only matches.
        if visual_info is not None:
            response["visual"] = visual_info
        if selection_ids is not None:
            response["selection"] = _map_selection_summary(
                db, selection_ids, photos,
                filtered=rules is not None or folder_id is not None,
            )


        if unplottable_focus is not None:
            response["unplottable_focus"] = unplottable_focus
        return jsonify(response)

    @blueprint.route("/api/photos/<int:photo_id>/wildlife_excluded", methods=["POST"])
    def api_set_wildlife_excluded(photo_id: int) -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        excluded = body.get("excluded")
        if not isinstance(excluded, bool):
            return json_error("excluded must be a boolean")
        old = db.photos.get(photo_id)
        if not old:
            return photo_not_found_error(legacy_error="not found")
        old_value = "1" if old["wildlife_excluded"] else "0"
        new_value = "1" if excluded else "0"
        with db.transaction():
            try:
                db.update_photo_wildlife_excluded(photo_id, excluded)
            except ValueError as e:
                # The workspace check fails before any write.
                return json_error(str(e), 403)
            db.record_edit(
                "wildlife_excluded",
                "Excluded from wildlife classification" if excluded else "Included in wildlife classification",
                new_value,
                [{"photo_id": photo_id, "old_value": old_value, "new_value": new_value}],
            )
        return jsonify({"ok": True, "wildlife_excluded": excluded})

    @blueprint.route("/api/photos/sharpness/regions", methods=["POST"])
    def api_photo_region_sharpness() -> ResponseReturnValue:
        """Score sharpness for explicit per-photo image regions.

        The burst-review UI sends the visible crop inside each comparison
        thumbnail, expressed in the coordinate space of the image currently
        laid out in the browser. We map that crop onto the 1024px working
        image used by the existing sharpness scorer.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object", 400)
        regions = body.get("regions")
        if not isinstance(regions, list):
            return json_error("regions must be a list")
        max_regions = 200
        if len(regions) > max_regions:
            return json_error(f"too many regions (max {max_regions})", 400)

        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        results = []

        for raw in regions:
            results.append(_score_sharpness_region(db, raw, vireo_dir))

        return jsonify({"results": results})

    @blueprint.route("/api/photos/analysis-readiness", methods=["POST"])
    def api_selected_analysis_readiness() -> ResponseReturnValue:
        from services.analysis_retry import MAX_READINESS_IDS, explain_selected
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            body = {}
        ids = body.get("photo_ids")
        if isinstance(ids, list) and len(ids) > MAX_READINESS_IDS:
            return json_error(too_many_photo_ids(len(ids), MAX_READINESS_IDS), 400)
        try:
            return jsonify(explain_selected(db, ids, db.get_effective_config(cfg.load())))
        except ValueError as exc:
            return json_error(str(exc), 400)

    @blueprint.route("/api/photos/analysis-retry", methods=["POST"])
    @background_job
    def api_selected_analysis_retry(ctx: JobLaunch) -> ResponseReturnValue:
        from services.analysis_retry import requested_ids, run_retry, selected_ids
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            body = {}
        try:
            review = None
            if "import_review" in body:
                from web.import_reviews import validate_retry
                review = validate_retry(db, get_runner, body, requested_ids(body.get("photo_ids")))
            ids = selected_ids(db, body.get("photo_ids"))
        except LookupError as exc:
            return json_error(str(exc), 404)
        except ValueError as exc:
            return json_error(str(exc), 400)
        expected = body.get("expected_workspace_id")
        if expected is not None and (type(expected) is not int or expected != db.active_workspace_id):
            return json_error("Active workspace changed; preview the selection again", 409)
        expected_primary = body.get("expected_primary_detection_id")
        if expected_primary is not None and (type(expected_primary) is not int or expected_primary <= 0):
            return json_error("expected_primary_detection_id must be a positive integer", 400)
        effective = db.get_effective_config(cfg.load())
        cache_dir = media_root(config["THUMB_CACHE_DIR"])
        revision = body.get("expected_reviewer_revision")
        if revision is not None and (expected_primary is None or not isinstance(revision, str)):
            return json_error("A reviewer revision requires the selected detection ID", 400)
        return ctx.start("analysis-retry",
                         lambda job: run_retry(ctx, job, ids, effective, cache_dir,
                                               progress=lambda data: ctx.runner.push_event(job["id"], "progress", data),
                                               results_dir=os.path.dirname(db_path),
                                               expected_primary_detection_id=expected_primary, expected_reviewer_revision=revision),
                         config={"photo_ids": ids, "workspace_id": db.require_workspace_id(),
                                 **({"library_review_id": review} if review is not None else {})},
                         extra={"photo_ids": ids, "workspace_id": db.require_workspace_id()})

    @blueprint.route("/api/photos/species-evidence", methods=["POST"])
    def api_species_review_evidence() -> ResponseReturnValue:
        """Read exact-selection identification evidence without running analysis."""
        from services.species_review_evidence import build_species_evidence, selection_ids

        try:
            ids = selection_ids(request.get_json(silent=True))
        except ValueError as exc:
            return json_error(str(exc), 400)
        db = get_db()
        if any(db.photos.get(pid, verify_workspace=True) is None for pid in ids):
            return json_error("A selected photo is not visible in the active workspace", 404)
        return jsonify(build_species_evidence(db, ids))

    @blueprint.get("/api/photos/<int:photo_id>/mask-reviews/<int:review_id>.png")
    def api_reviewed_subject_mask(photo_id: int, review_id: int) -> ResponseReturnValue:
        from flask import Response
        db = get_db()
        if db.photos.get(photo_id, verify_workspace=True) is None:
            return json_error("Photo not found", 404)
        mask = db.subjects.reviewed_mask(photo_id, review_id)
        return Response(mask, mimetype="image/png") if mask else json_error("Mask not found", 404)

    @blueprint.put("/api/photos/<int:photo_id>/mask-review")
    def api_review_subject_mask(photo_id: int) -> ResponseReturnValue:
        from web.media_common import _comparison_media_subject
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("verdict") not in ("valid", "invalid"):
            return json_error("Choose a valid or invalid mask verdict")
        if not isinstance(body.get("mask_digest"), str):
            return json_error("Mask digest is required")
        if type(body.get("detection_id")) is not int:
            return json_error("Choose a detection from this photo")
        if type(body.get("expected_revision")) is not int or not 0 <= body["expected_revision"] < 2**63:
            return json_error("Send the displayed mask review revision")
        from analysis_moves import reading, validate
        from subject_ranking import source_path

        db = get_db()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if photo is None:
            return json_error("Photo not found", 404)
        try:
            with reading(db, photo_id, source_path(db, photo), verify=True), db.transaction(immediate=True):
                validate(db, photo_id, mapping_only=True)
                photo = db.photos.get(photo_id, verify_workspace=True)
                if photo is None:
                    return json_error("Photo not found", 404)
                detection, analysis = _comparison_media_subject(db, photo, body, db.get_effective_config(cfg.load()))
                revision = db.subjects.save_mask_review(photo_id, detection["id"], body["analysis_key"], body["mask_digest"], body["verdict"],
                    {k: detection["box_" + k] for k in "xywh"}, analysis["mask_png"],
                    expected_revision=body["expected_revision"])
        except (OSError, ValueError) as exc:
            return json_error(str(exc), 409)
        return jsonify({"verdict": body["verdict"], "revision": revision})

    @blueprint.route("/api/photos/<int:photo_id>/subjects")
    def api_photo_subjects(photo_id: int) -> ResponseReturnValue:
        from subjects import visible_payload
        result = visible_payload(get_db(), photo_id, coverage=request.args.get("coverage") == "1")
        if result is None:
            return json_error("not found", 404)
        return jsonify(result)

    @blueprint.post("/api/photos/<int:photo_id>/subjects/search")
    @background_job
    def api_subject_search(ctx: JobLaunch, photo_id: int) -> ResponseReturnValue:
        from services.subject_search import search

        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("mode") not in ("burst", "photo"):
            return json_error("Choose a burst or photo search")
        if type(body.get("workspace_id")) is not int or body["workspace_id"] != ctx.workspace_id:
            return json_error("The workspace changed. Reload the photo.", 409)
        if get_db().photos.get(photo_id, verify_workspace=True) is None:
            return json_error("Photo not found", 404)
        options = {"photo_id": photo_id, "mode": body["mode"]}
        if body["mode"] == "burst":
            if type(body.get("detection_id")) is not int or not 0 <= body["detection_id"] < 2**53:
                return json_error("Choose a subject to find in the burst")
            if body.get("revision") is not None and not isinstance(body["revision"], str):
                return json_error("Invalid subject revision")
            options.update(detection_id=body["detection_id"], revision=body.get("revision"))

        def work(job: JobDict) -> JsonDict:
            with contextlib.closing(ctx.thread_db()) as db:
                return search(db, options, job, lambda: ctx.checkpoint(job),
                              lambda: ctx.runner.cancellation_requested(job["id"]),
                              on_progress=lambda data: ctx.runner.push_event(job["id"], "progress", data))

        return ctx.start("subject-search", work, config=options)

    @blueprint.route("/api/photos/<int:photo_id>/subjects/analyze", methods=["POST"])
    @background_job
    def api_analyze_photo_subjects(ctx: JobLaunch, photo_id: int) -> ResponseReturnValue:
        db = get_db()
        if db.photos.get(photo_id, verify_workspace=True) is None:
            return json_error("not found", 404)
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("Expected an object")
        detection_id = body.get("detection_id")
        from subjects import retained
        if detection_id is not None and (type(detection_id) is not int
                or not any(d["id"] == detection_id for d in retained(db, photo_id))):
            return json_error("Choose a retained subject from this photo")
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])

        def work(job: JobDict) -> JsonDict:
            from image_loader import subject_box_image_path
            from subject_analysis import analyze_selected_subject
            from subject_ranking import SubjectComparison
            from subjects import analyze_photo
            thread_db = ctx.thread_db()
            try:
                job["progress"].update(total=1, current=0)
                ctx.checkpoint(job)
                photo = thread_db.photos.get(photo_id, verify_workspace=True)
                if photo is None:
                    raise ValueError("Photo is no longer in this workspace")
                folders = {f["id"]: f["path"] for f in thread_db.folders.tree()}
                path = subject_box_image_path(photo, vireo_dir, folders)
                job["progress"]["current_file"] = photo["filename"]
                count = analyze_photo(thread_db, photo_id, path, detection_id=detection_id,
                                      force=detection_id is not None, checkpoint=lambda: ctx.check_cancelled(job))
                if detection_id is not None:
                    ctx.checkpoint(job)
                    comparison = SubjectComparison(subject_overrides={photo_id: detection_id})
                    outcome = analyze_selected_subject(thread_db, photo, comparison,
                                                       thread_db.get_effective_config(cfg.load()), lambda: ctx.checkpoint(job))
                elif count:
                    outcome = {"status": "analyzed", "reason": "retained_subject_boxes_measured"}
                elif retained(thread_db, photo_id):
                    outcome = {"status": "skipped", "reason": "no_new_box_measurements"}
                else:
                    outcome = {"status": "skipped", "reason": "no_retained_subjects"}
                job["progress"]["current"] = 1
                return {"photo_id": photo_id, "detection_id": detection_id, "subjects_analyzed": count,
                        "photos": [{"photo_id": photo_id, **outcome}]}
            finally:
                thread_db.close()

        return ctx.start("analyze-subjects", work, config={"photo_id": photo_id, "detection_id": detection_id})

    def _save_subject_selection(photo_id: int, *, reviewer_box: bool = False) -> ResponseReturnValue:
        from services import subject_selections, subject_verdicts
        from subjects import payload
        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected a JSON object")
        required = "box" if reviewer_box and body.get("operation") != "remove" else "detection_id"
        if required not in body:
            return json_error(f"{required} is required")
        try:
            source, reason = subject_verdicts.validate_provenance(body)
            result = subject_selections.set_selection(
                db, photo_id, body, reviewer_box=reviewer_box, source=source, reason=reason,
            )
        except subject_verdicts.SubjectVerdictError as exc:
            return json_error(str(exc), exc.status)
        except ValueError as exc:
            return json_error(str(exc))
        if not subject_verdicts.refresh_pipeline_cache(db, db_path, [photo_id]):
            result["warning"] = "Subject saved, but Review could not be refreshed. Reload it before comparing photos."
        return jsonify({**payload(db, photo_id), **result})

    @blueprint.route("/api/photos/<int:photo_id>/subjects/reviewer-box", methods=["PUT"])
    def api_reviewer_subject_box(photo_id: int) -> ResponseReturnValue:
        return _save_subject_selection(photo_id, reviewer_box=True)

    @blueprint.route("/api/photos/<int:photo_id>/primary-subject", methods=["PUT"])
    def api_primary_subject(photo_id: int) -> ResponseReturnValue:
        return _save_subject_selection(photo_id)

    @blueprint.route("/api/detections/<int:detection_id>/subject-verdict", methods=["POST"])
    def api_detection_subject_verdict(detection_id: int) -> ResponseReturnValue:
        """Record the reviewer's verdict on a detector region, or take it back.

        Body: ``{"verdict": "not_animal" | "animal" | null, "source"?: str,
        "reason"?: str}``. ``not_animal`` rejects a region as background;
        ``animal`` keeps a person/vehicle region as an animal subject, which
        then needs a Process run for its species, mask and quality. One Undo
        step; the photo's primary subject and its cached evidence in Process
        Review follow. Answers with the photo's subject panel payload plus
        the verdict, so the panel can re-render from it.
        """
        from services import subject_verdicts
        from subjects import payload

        body = request.get_json(silent=True)
        if not isinstance(body, dict) or "verdict" not in body:
            return json_error(
                "verdict is required: 'not_animal' to reject the region, 'animal' to keep a "
                "person or vehicle region as an animal, null to take the verdict back"
            )
        db = get_db()
        try:
            verdict = subject_verdicts.validate_verdict(body["verdict"])
            source, reason = subject_verdicts.validate_provenance(body)
            result = subject_verdicts.set_subject_verdict(
                db, detection_id, verdict, source=source, reason=reason,
            )
        except subject_verdicts.SubjectVerdictError as exc:
            return json_error(str(exc), exc.status)
        response: JsonDict = {"ok": True, **result, "subjects": payload(db, result["photo_id"])}
        if result["changed"] and not subject_verdicts.refresh_pipeline_cache(
            db, db_path, [result["photo_id"]],
        ):
            response["pipeline_cache_stale"] = True
            response["warning"] = (
                "Saved, but Vireo could not update the saved Review results "
                "to match, so they may still list this region's species."
            )
        return jsonify(response)

    @blueprint.route("/api/photos/open-external", methods=["POST"])
    def api_photos_open_external() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        photo_ids = body.get("photo_ids")
        if not isinstance(photo_ids, list) or not photo_ids:
            return json_error("photo_ids required")
        if not all(isinstance(pid, int) for pid in photo_ids):
            return json_error("photo_ids must be a list of integers")

        db = get_db()
        run = _OpenExternal(
            db,
            {f["id"]: f["path"] for f in db.folders.tree()},
            media_root(config["THUMB_CACHE_DIR"]),
            json_error,
        )
        photo_paths = run.photo_paths(photo_ids)
        if not photo_paths:
            return json_error("No photos found", 404)

        error = run.select_editor(body)
        if error is not None:
            return error
        error = run.resolve_app_bundle()
        if error is not None:
            return error

        file_paths = []
        for photo, path in photo_paths:
            handoff_path, handoff_error = run.handoff_path(photo, path)
            if handoff_error:
                return json_error(handoff_error, 500)
            file_paths.append(handoff_path)
        if run.is_darktable_editor():
            file_paths, error = run.darktable_paths(photo_paths, file_paths)
            if error is not None:
                return error

        try:
            error = run.launch(file_paths)
            if error is not None:
                return error
        except (OSError, subprocess.SubprocessError, ValueError) as e:
            log.warning("Failed to open external editor: %s", e, exc_info=True)
            return json_error(str(e), 500)

        return jsonify({"opened": len(file_paths)})

    @blueprint.route("/api/photos/search")
    def api_photo_text_search() -> ResponseReturnValue:
        """Search photos by text query using CLIP cosine similarity."""
        query = request.args.get("q", "").strip()
        if not query:
            return json_error("Missing query parameter 'q'")

        limit = min(max(1, request.args.get("limit", 50, type=int)), 1000)
        threshold = request.args.get("threshold", 0.15, type=float)
        folder_id = request.args.get("folder_id", None, type=int)
        collection_id = request.args.get("collection_id", None, type=int)
        ids_only = request.args.get("ids_only", "").lower() in ("1", "true", "yes")

        db = get_db()
        err = reject_visual_collection(db, collection_id, json_error=json_error)
        if err is not None:
            return err

        # Determine current model
        from models import get_active_model
        active_model = get_active_model()
        if not active_model:
            return jsonify({"results": [], "total_matches": 0, "model_used": None,
                            "reason": "no_model"})

        model_name = active_model["name"]
        model_type = active_model.get("model_type", "bioclip")

        # timm models don't produce CLIP embeddings — text search unsupported
        if model_type == "timm":
            return jsonify({"results": [], "total_matches": 0, "model_used": model_name,
                            "reason": "model_no_text_search"})

        try:
            scope_rules = request_rules_arg()
        except ValueError as e:
            return json_error(str(e), 400)

        candidate_photo_ids = None
        if scope_rules is not None:
            try:
                candidate_photo_ids = db.collections.query_photo_ids(
                    scope_rules,
                    collection_id=collection_id,
                    folder_id=folder_id,
                )
            except ValueError as e:
                return json_error(str(e), 400)
        elif collection_id is not None:
            candidate_photo_ids = db.collections.get_photo_ids(collection_id)
        elif folder_id is not None:
            # Candidate scope arrives as rules / a collection / a folder —
            # the legacy per-field scope params were removed in Phase 5
            # (no caller sends them; visual search runs through
            # /api/photos/query).
            candidate_photo_ids = db.photos.get_ids(folder_id=folder_id)

        if candidate_photo_ids == []:
            if ids_only:
                return jsonify({
                    "photo_ids": [],
                    "total_matches": 0,
                    "model_used": model_name,
                })
            return jsonify({
                "results": [],
                "total_matches": 0,
                "model_used": model_name,
            })

        # Load embeddings for current model
        emb_pairs = db.masks_features.photos_with_embedding(
            model_name, photo_ids=candidate_photo_ids
        )
        if not emb_pairs:
            return jsonify({"results": [], "total_matches": 0, "model_used": model_name,
                            "reason": "no_embeddings"})

        # Encode query text
        from text_encoder import encode_text
        model_str = active_model["model_str"]
        weights_path = active_model.get("weights_path", "")
        try:
            query_vec = encode_text(query, model_str=model_str, pretrained_str=weights_path)
        except Exception as e:  # broad: model inference errors are undocumented; answered as a 500 with the reason
            log.exception("Text encoding failed for query=%r model=%s", query, model_name)
            return json_error(f"Text encoding failed: {e}", status=500)

        return _text_search_response(
            db, emb_pairs, query_vec,
            threshold=threshold, limit=limit, ids_only=ids_only,
            model_name=model_name,
        )

    @blueprint.route("/api/photos/<int:photo_id>/similar")
    def api_photo_similar(photo_id: int) -> ResponseReturnValue:
        """Find photos with similar embeddings to the given photo."""
        import numpy as np

        db = get_db()
        limit = min(max(1, request.args.get("limit", 20, type=int)), 1000)

        # Compare against the active classifier's embedding. The per-model
        # cache means a photo classified under BioCLIP-2 cannot be compared
        # to one classified under BioCLIP-3 — that mixing is exactly what
        # Phase 1 of the storage philosophy refactor stops.
        from models import get_active_model
        active_model = get_active_model()
        if not active_model:
            return json_error("No active classifier configured")
        model_name = active_model["name"]
        if active_model.get("model_type", "bioclip") == "timm":
            return json_error("Active classifier does not produce embeddings")

        source_blob = db.masks_features.get_embedding(photo_id, model_name)
        if not source_blob:
            return json_error(
                f"No {model_name} embedding for this photo — "
                "run classification first"
            )
        source_emb = np.frombuffer(source_blob, dtype=np.float32)

        # Load all workspace embeddings for the same model, then drop the
        # source photo before stacking.
        rows = [
            (pid, blob)
            for pid, blob in db.masks_features.photos_with_embedding(model_name)
            if pid != photo_id
        ]

        if not rows:
            return jsonify({"similar": [], "total_compared": 0})

        # Compute cosine similarities (embeddings are already normalized)
        photo_ids = []
        embeddings = []
        for pid, blob in rows:
            photo_ids.append(pid)
            embeddings.append(np.frombuffer(blob, dtype=np.float32))

        emb_matrix = np.stack(embeddings)
        similarities = emb_matrix @ source_emb

        # Get top-N most similar
        top_indices = np.argsort(similarities)[::-1][:limit]
        top_pids = [photo_ids[idx] for idx in top_indices]
        top_sims = [float(similarities[idx]) for idx in top_indices]
        photos_map = db.photos.get_by_ids(top_pids)

        results = []
        for pid, sim in zip(top_pids, top_sims, strict=False):
            if pid in photos_map:
                results.append(
                    {
                        "photo": dict(photos_map[pid]),
                        "similarity": round(sim, 4),
                    }
                )
        attach_nested_edit_recipes(db, results)

        return jsonify(
            {
                "similar": results,
                "total_compared": len(rows),
            }
        )

    return blueprint


@dataclass
class _RulesPage:
    """One rules-path page with the counts and focus position it was read
    under."""

    photos: list
    total: int
    underlying_total: int
    stack_count: int | None = None
    focus_index: int | None = None
    focus_resolved_id: int | None = None


class _PhotosQuery:
    """One ``/api/photos/query`` request.

    ``api_photos_query`` calls the request checks in order; each reads what
    it needs from the JSON body onto this object and returns the error
    response that ends the request, or None to continue. The response
    builders then serve the healthy visual clause or the rules path.
    """

    def __init__(self, db: Database, payload: JsonDict, json_error: JsonError) -> None:
        self.db = db
        self.payload = payload
        self.json_error = json_error

    def read_paging(self) -> ErrorResponse | None:
        payload = self.payload
        json_error = self.json_error
        rules = payload.get("rules")
        if rules is None:
            rules = []
        self.rules = rules
        page = payload.get("page", 1)
        per_page = payload.get("per_page", 50)
        sort = payload.get("sort", "date")
        stacks = payload.get("stacks", False)
        if not isinstance(page, int) or isinstance(page, bool) or page < 1:
            return json_error("page must be a positive integer", 400)
        if not isinstance(per_page, int) or isinstance(per_page, bool) or per_page < 1:
            return json_error("per_page must be a positive integer", 400)
        # sort feeds an unhashable-unsafe ``sort_map.get(sort, ...)`` in
        # ``query_photos``; a JSON array/object here would raise TypeError
        # (not ValueError) and bypass the 400 handler below.
        if not isinstance(sort, str):
            return json_error("sort must be a string", 400)
        if not isinstance(stacks, bool):
            return json_error("stacks must be a boolean", 400)
        self.page = page
        self.per_page = min(per_page, MAX_PER_PAGE)
        self.group = payload.get("group_by", "")
        if self.group not in ("", "day", "place", "folder", "species"):
            return json_error("Unknown photo grouping", 400)
        self.sort = f"{self.group}:{sort}" if self.group else sort
        self.stacks = stacks
        return None

    def read_scope(self) -> ErrorResponse | None:
        json_error = self.json_error
        collection_id = self.payload.get("collection_id")
        if collection_id is not None and (
            not isinstance(collection_id, int) or isinstance(collection_id, bool)
        ):
            return json_error("collection_id must be an integer", 400)
        # Rules-only scoping path: ``query_photo_ids`` / ``query_photos`` /
        # ``count_photos_for_rules`` all funnel through
        # ``_append_collection_restriction`` → ``_build_collection_query``,
        # which reads only ``collections.rules``. An API/headless caller
        # posting ``{"collection_id": <visual id>}`` would therefore silently
        # widen to every metadata match instead of the saved visual result
        # set; the Browse reopen path sends the stored ``rules`` +
        # ``visual`` without relying on ``collection_id``.
        err = reject_visual_collection(self.db, collection_id, json_error=json_error)
        if err is not None:
            return err
        folder_id = self.payload.get("folder_id")
        if folder_id is not None and (
            not isinstance(folder_id, int) or isinstance(folder_id, bool)
        ):
            return json_error("folder_id must be an integer", 400)
        self.collection_id = collection_id
        self.folder_id = folder_id
        return None

    def read_focus(self) -> ErrorResponse | None:
        """Browse sends ``focus_photo_id`` when a re-sort has to stay with
        the photo the user has selected: serve the page that photo landed on
        instead of page 1, and report where it is so the caller can anchor
        its loaded window there. A photo that no longer matches reports
        ``focus_index: null`` and the requested page — never a silent
        substitution the grid would have no way to notice.

        ``focus_photo_ids`` is the same question asked of several photos at
        once, for a caller holding a card that stands for more than one:
        every frame of a selected stack shares the card's position, so any
        frame this result set still contains can place it. The response
        names the one that answered, since the caller cannot assume it was
        the frame it would have asked about first.
        """
        json_error = self.json_error
        focus_photo_id = self.payload.get("focus_photo_id")
        if focus_photo_id is not None and (
            not isinstance(focus_photo_id, int) or isinstance(focus_photo_id, bool)
        ):
            return json_error("focus_photo_id must be an integer", 400)
        focus_photo_ids = self.payload.get("focus_photo_ids")
        if focus_photo_ids is not None and (
            not isinstance(focus_photo_ids, list)
            or len(focus_photo_ids) > MAX_FOCUS_PHOTO_IDS
            or any(not isinstance(pid, int) or isinstance(pid, bool)
                   for pid in focus_photo_ids)
        ):
            return json_error(
                "focus_photo_ids must be a list of at most "
                f"{MAX_FOCUS_PHOTO_IDS} integers", 400,
            )
        self.focus_candidates = focus_candidate_ids(focus_photo_id, focus_photo_ids)
        # One name for "is this a focused request" from here down, so the
        # snapshot, the lookups and the response stay in step.
        self.focus_photo_id = (
            self.focus_candidates[0] if self.focus_candidates else None
        )
        return None

    def read_visual(self) -> ErrorResponse | None:
        self.rules = inject_active_visual_model(self.rules)
        try:
            self.visual = validate_visual_arg(self.payload.get("visual"))
        except ValueError as exc:
            return self.json_error(str(exc), 400)
        return None

    def read_availability(self) -> ErrorResponse | None:
        include_offline = self.payload.get("include_offline", False)
        include_availability = self.payload.get("include_availability", False)
        if not isinstance(include_offline, bool):
            return self.json_error("include_offline must be a boolean", 400)
        if not isinstance(include_availability, bool):
            return self.json_error("include_availability must be a boolean", 400)
        # Offline rows are display-only. IDs-only responses feed selection
        # and bulk actions, so those remain restricted to actionable photos.
        if self.payload.get("ids_only"):
            include_offline = False
        self.include_offline = include_offline
        self.include_availability = include_availability
        return None

    def _add_focus_fields(self, response: JsonDict, focus_index: int | None, focus_resolved_id: int | None) -> None:
        if self.focus_candidates:
            response["focus_index"] = focus_index
            response["focus_page"] = self.page
            response["focus_photo_id"] = focus_resolved_id

    def visual_response(self, visual_info: JsonDict, ordered_ids: list[int], sims_by_pid: dict[int, float]) -> Response:
        """Serve a healthy visual clause's similarity-ranked matches."""
        ordered_ids, folder_statuses, availability = self._visual_availability(
            ordered_ids,
        )
        stack_items = self._visual_stack_items(ordered_ids, folder_statuses)
        labels = {}
        if self.group:
            labels = self.db.collections.group_labels(self.group, ordered_ids)
            if stack_items is not None:
                stack_items.sort(key=lambda item: labels[item["cover_id"]])
            else:
                ordered_ids.sort(key=lambda pid: labels[pid])
        if self.payload.get("ids_only"):
            return self._visual_ids_response(ordered_ids, visual_info, stack_items)
        logical_ids = (
            [item["cover_id"] for item in stack_items]
            if stack_items is not None else ordered_ids
        )
        focus_index, focus_resolved_id = self._visual_focus(
            stack_items, logical_ids,
        )
        photo_dicts = self._visual_page_photos(
            logical_ids, stack_items, sims_by_pid, folder_statuses,
        )
        if labels:
            for photo in photo_dicts:
                photo["browse_group"] = labels[photo["id"]]
        response = {
            "photos": photo_dicts,
            "total": len(logical_ids),
            "page": self.page,
            "per_page": self.per_page,
            "visual": visual_info,
        }
        self._add_focus_fields(response, focus_index, focus_resolved_id)
        if self.stacks:
            # Availability totals below are photo counts, so the
            # underlying (unstacked) total is what they must agree
            # with — never the stack count.
            response["underlying_total"] = len(ordered_ids)
            # _visual_stack_items builds the stacks whenever Stacks is on.
            response["stack_count"] = sum(
                len(item["member_ids"]) > 1 for item in cast("list[JsonDict]", stack_items)
            )
        if availability is not None:
            response.update(availability)
        return jsonify(response)

    def _visual_availability(
        self, ordered_ids: list[int],
    ) -> tuple[list[int], dict[int, str] | None, dict[str, int] | None]:
        availability = None
        folder_statuses = None
        if self.include_offline or self.include_availability:
            inventory_ids = ordered_ids
            folder_statuses = self.db.photos.get_folder_statuses(inventory_ids)
            available_ids = [
                pid for pid in inventory_ids
                if folder_statuses.get(pid) in ("ok", "partial")
            ]
            if not self.include_offline:
                ordered_ids = available_ids
            availability = {
                "inventory_total": len(inventory_ids),
                "available_total": len(available_ids),
                "offline_total": len(inventory_ids) - len(available_ids),
            }
        return ordered_ids, folder_statuses, availability

    def _visual_ids_response(
        self, ordered_ids: list[int], visual_info: JsonDict, stack_items: list[JsonDict] | None,
    ) -> Response:
        if stack_items is not None:
            # Same cover-first flattening the paginated visual
            # branch below applies, so Select-all-matching
            # inserts each stack's visible cover ahead of its
            # hidden members and Best Batch, burst-review,
            # and export preview start from the visible first
            # card rather than a hidden burst frame.
            stacked_ids = []
            seen_ids = set()
            for item in stack_items:
                cover = item["cover_id"]
                if cover not in seen_ids:
                    stacked_ids.append(cover)
                    seen_ids.add(cover)
                for member in item["member_ids"]:
                    if member in seen_ids:
                        continue
                    stacked_ids.append(member)
                    seen_ids.add(member)
            return jsonify({"ids": stacked_ids,
                            "total": len(stacked_ids),
                            "visual": visual_info})
        return jsonify({"ids": ordered_ids, "total": len(ordered_ids),
                        "visual": visual_info})

    def _visual_stack_items(self, ordered_ids: list[int], folder_statuses: dict[int, str] | None) -> list[JsonDict] | None:
        db = self.db
        # Offline members are display-only, so they never join a
        # stack: each one stays its own item and is left out of the
        # duplicate / burst tallies. Same rule the SQL projection
        # applies in ``_browse_stack_query_parts``.
        offline_ids = (
            [
                pid for pid in ordered_ids
                if folder_statuses.get(pid) not in ("ok", "partial")
            ]
            if self.include_offline and folder_statuses is not None
            else None
        )
        return (
            db.collections.collapse_browse_stack_photo_ids(
                ordered_ids, standalone_ids=offline_ids,
                stack_config=workspace_config.browse_stack_settings(db, cfg.load()),
            )
            if self.stacks else None
        )

    def _visual_focus(self, stack_items: list[JsonDict] | None, logical_ids: list[int]) -> tuple[int | None, int | None]:
        """A healthy visual clause has every matching id in memory already,
        so the focused page is a list index rather than another query."""
        focus_index = None
        focus_resolved_id = None
        if self.focus_candidates:
            # Earliest-placed candidate, so a stack whose first
            # frames this clause dropped is still placed by the ones
            # it kept — the same rule the SQL path applies.
            wanted = set(self.focus_candidates)
            if stack_items is not None:
                for item_index, item in enumerate(stack_items):
                    hit = wanted.intersection(
                        [item["cover_id"], *item["member_ids"]]
                    )
                    if hit:
                        focus_index = item_index
                        focus_resolved_id = min(hit)
                        break
            else:
                placed = [
                    (logical_ids.index(pid), pid)
                    for pid in wanted if pid in logical_ids
                ]
                if placed:
                    focus_index, focus_resolved_id = min(placed)
            if focus_index is not None:
                self.page = focus_index // self.per_page + 1
        return focus_index, focus_resolved_id

    def _visual_page_photos(
        self, logical_ids: list[int], stack_items: list[JsonDict] | None, sims_by_pid: dict[int, float],
        folder_statuses: dict[int, str] | None,
    ) -> list[JsonDict]:
        db = self.db
        per_page = self.per_page
        start = (self.page - 1) * per_page
        page_ids = logical_ids[start:start + per_page]
        photos_map = db.photos.get_by_ids(page_ids)
        page_stack_items = (
            stack_items[start:start + per_page]
            if stack_items is not None else None
        )
        photo_dicts = prepare_browse_photo_dicts(
            db,
            [photos_map[pid] for pid in page_ids if pid in photos_map],
            stack_items=page_stack_items,
        )
        similarity_by_cover = {
            item["cover_id"]: max(
                (
                    sims_by_pid[pid]
                    for pid in item["member_ids"]
                    if pid in sims_by_pid
                ),
                default=None,
            )
            for item in (page_stack_items or [])
        }
        for entry in photo_dicts:
            entry["similarity"] = similarity_by_cover.get(
                entry["id"], sims_by_pid.get(entry["id"]),
            )
            if self.include_offline and folder_statuses is not None:
                entry["folder_status"] = folder_statuses.get(entry["id"])
        return photo_dicts

    def rules_ids_response(self, visual_info: JsonDict | None) -> ErrorResponse | Response:
        """Select-all and other bulk flows need the complete matching id
        set; it must resolve exactly the photos the filtered grid shows, so
        it shares this endpoint. Under
        ``stacks=true`` emit each stack's cover ahead of its hidden members
        — matching the collection ``/photo-ids`` projection — so Best Batch,
        burst-review, and export preview start from the visible first card
        rather than a hidden burst frame.
        """
        db = self.db
        try:
            if self.stacks:
                ids = browse_queries.query_photo_ids_stacked(
                    db, self.rules, sort=self.sort,
                    collection_id=self.collection_id, folder_id=self.folder_id,
                    stack_config=workspace_config.browse_stack_settings(db, cfg.load()),
                )
            else:
                ids = db.collections.query_photo_ids(self.rules, sort=self.sort,
                                         collection_id=self.collection_id,
                                         folder_id=self.folder_id)
        except ValueError as exc:
            return self.json_error(str(exc), 400)
        payload_out = {"ids": ids, "total": len(ids)}
        if visual_info is not None:
            payload_out["visual"] = visual_info
        return jsonify(payload_out)

    def rules_page_response(self, visual_info: JsonDict | None) -> ErrorResponse | Response:
        """Serve one page of the rule tree's matches; runs inside the
        focused request's read snapshot."""
        try:
            result = self._query_rules_page()
        except ValueError as exc:
            return self.json_error(str(exc), 400)

        photo_dicts = prepare_browse_photo_dicts(self.db, result.photos)

        response = {
            "photos": photo_dicts,
            "total": result.total,
            "page": self.page,
            "per_page": self.per_page,
        }
        self._add_focus_fields(
            response, result.focus_index, result.focus_resolved_id,
        )
        if self.stacks:
            response["underlying_total"] = result.underlying_total
            response["stack_count"] = result.stack_count
        if self.include_offline or self.include_availability:
            try:
                inventory_total, available_total = self._rules_availability(
                    result.underlying_total,
                )
            except ValueError as exc:
                return self.json_error(str(exc), 400)
            response.update({
                "inventory_total": inventory_total,
                "available_total": available_total,
                "offline_total": max(0, inventory_total - available_total),
            })
        if visual_info is not None:
            response["visual"] = visual_info
        return jsonify(response)

    def _query_rules_page(self) -> _RulesPage:
        db = self.db
        rules = self.rules
        sort = self.sort
        collection_id = self.collection_id
        folder_id = self.folder_id
        include_offline = self.include_offline
        focus_index = None
        focus_resolved_id = None
        # One stack configuration for the whole request. The position
        # below has to be read under exactly the grouping the page
        # fetch uses, or a focused re-sort lands on the wrong page.
        stack_cfg = workspace_config.browse_stack_settings(db, cfg.load()) if self.stacks else None
        if self.focus_candidates:
            # Stacked Browse pages logical items, so a hidden member
            # resolves to the page its cover sits on.
            found = (
                db.collections.query_browse_stack_position_first(
                    rules, self.focus_candidates, sort=sort,
                    collection_id=collection_id, folder_id=folder_id,
                    include_offline_folders=include_offline,
                    stack_config=stack_cfg,
                )
                if self.stacks
                else db.collections.query_photo_position_first(
                    rules, self.focus_candidates, sort=sort,
                    collection_id=collection_id, folder_id=folder_id,
                    include_offline_folders=include_offline,
                )
            )
            if found is not None:
                focus_resolved_id, focus_index = found
                self.page = focus_index // self.per_page + 1
        underlying_total = db.collections.count_photos_for_rules(
            rules,
            collection_id=collection_id,
            folder_id=folder_id,
            include_offline_folders=include_offline,
        )
        if self.stacks:
            photos = db.collections.query_browse_stacks(
                rules, sort=sort, page=self.page, per_page=self.per_page,
                collection_id=collection_id, folder_id=folder_id,
                include_offline_folders=include_offline,
                stack_config=stack_cfg,
            )
            stack_totals = db.collections.browse_stack_totals(
                rules, collection_id=collection_id, folder_id=folder_id,
                include_offline_folders=include_offline,
                stack_config=stack_cfg,
            )
            return _RulesPage(
                photos=photos,
                total=stack_totals["total"],
                underlying_total=underlying_total,
                stack_count=stack_totals["stack_count"],
                focus_index=focus_index,
                focus_resolved_id=focus_resolved_id,
            )
        photos = db.collections.query_photos(
            rules, sort=sort, page=self.page, per_page=self.per_page,
            collection_id=collection_id, folder_id=folder_id,
            include_offline_folders=include_offline,
        )
        return _RulesPage(
            photos=photos,
            total=underlying_total,
            underlying_total=underlying_total,
            focus_index=focus_index,
            focus_resolved_id=focus_resolved_id,
        )

    def _rules_availability(self, underlying_total: int) -> tuple[int, int]:
        """Availability is always reported in photos, never in stacks: the
        notice reads "N of M photos available", so it has to agree with the
        sidebar collection count and with ``underlying_total`` — ``total``
        is the logical item count once Stacks collapses it.
        """
        db = self.db
        inventory_total = (
            underlying_total
            if self.include_offline
            else db.collections.count_photos_for_rules(
                self.rules,
                collection_id=self.collection_id,
                folder_id=self.folder_id,
                include_offline_folders=True,
            )
        )
        available_total = (
            db.collections.count_photos_for_rules(
                self.rules,
                collection_id=self.collection_id,
                folder_id=self.folder_id,
            )
            if self.include_offline
            else underlying_total
        )
        return inventory_total, available_total


@dataclass
class _HandoffSource:
    """The source one Open External handoff render decodes, and where the
    render and its cache metadata are written."""

    source_path: str
    using_working_copy: bool
    fallback_path: str
    fallback_available: bool
    # Set by ``_open_handoff_source`` before anything reads them.
    out_dir: str = ""
    out_path: str = ""
    meta_path: str = ""
    source_mtime: float | None = None
    expected_meta: JsonDict = field(default_factory=dict)


class _OpenExternal:
    """One ``/api/photos/open-external`` request.

    ``api_photos_open_external`` validates the body, then calls the phases in
    order: collect the photos' original paths, pick the editor, resolve a
    macOS ``.app`` bundle, render each photo's edit-recipe handoff, convert
    Nikon HE NEFs for darktable, and launch. Each phase that can end the
    request returns the error response, or None to continue.
    """

    def __init__(self, db: Database, folders: dict[int, str], vireo_dir: str, json_error: JsonError) -> None:
        self.db = db
        self.folders = folders
        self.vireo_dir = vireo_dir
        self.json_error = json_error
        self.selected_editor = None
        self.editor_path = ""
        self.app_bundle = None

    def photo_paths(self, photo_ids: list[int]) -> list[tuple[Row, str]]:
        photo_paths: list[tuple[Row, str]] = []
        for pid in photo_ids:
            photo = self.db.photos.get(pid)
            if not photo:
                continue
            folder_path = self.folders.get(photo["folder_id"], "")
            if folder_path:
                photo_paths.append((
                    photo,
                    os.path.join(folder_path, photo["filename"]),
                ))
        return photo_paths

    def recipe_source(self, photo: Row, recipe: JsonDict, fallback_path: str) -> tuple[str, bool]:
        from image_loader import RAW_EXTENSIONS

        vireo_dir = self.vireo_dir
        folders = self.folders
        primary_is_raw = (
            os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
        )

        if recipe.get("crop"):
            source_path, using_working_copy = _recipe_render_source(
                photo, recipe, 0, vireo_dir, folders,
            )
            return source_path or fallback_path, bool(using_working_copy)

        # For RAW primaries, skip the working-copy short-circuit while the
        # RAW source is available: legacy working copies predate the
        # highlight-preserving RAW decode and would feed the editor a
        # clipped JPEG to apply the recipe to. If the RAW source is
        # offline/missing, the working copy is the only local fallback.
        wc_rel = photo["working_copy_path"]
        if wc_rel and (
            not primary_is_raw or not os.path.exists(fallback_path)
        ):
            wc_path = (
                wc_rel if os.path.isabs(wc_rel)
                else os.path.join(vireo_dir, wc_rel)
            )
            if (
                os.path.exists(wc_path)
                and _path_satisfies_recipe_render(wc_path, photo, recipe, 0)
            ):
                return wc_path, True

        folder_path = folders.get(photo["folder_id"])
        if folder_path:
            raw_source_available = os.path.exists(fallback_path)
            # For RAW primaries, skip the companion JPEG while the RAW is
            # available so edits render from the preserve-highlights decode.
            # If the RAW volume is offline, a full-size sidecar is the best
            # remaining local source.
            if not primary_is_raw or not raw_source_available:
                companion_path = photo["companion_path"]
                if companion_path:
                    companion = os.path.join(folder_path, companion_path)
                    if (
                        os.path.exists(companion)
                        and _path_satisfies_recipe_render(
                            companion, photo, recipe, 0,
                        )
                    ):
                        return companion, False
            original = os.path.join(folder_path, photo["filename"])
            if os.path.exists(original):
                return original, False
        return fallback_path, False

    def handoff_path(self, photo: Row, fallback_path: str) -> tuple[str | None, str | None]:
        recipe = self.db.get_photo_edit_recipe(photo["id"])
        if not recipe:
            return fallback_path, None

        from edit_recipe import recipe_to_json
        from image_edits import EDIT_MATH_VERSION
        from image_loader import (
            RAW_DECODE_LINEAR,
            RAW_EXTENSIONS,
            load_image,
        )

        source_path, using_working_copy = self.recipe_source(
            photo, recipe, fallback_path,
        )
        src = _HandoffSource(
            source_path=source_path,
            using_working_copy=using_working_copy,
            fallback_path=fallback_path,
            fallback_available=bool(
                fallback_path and os.path.isfile(fallback_path)
            ),
        )
        # When the original is offline the working copy is the only usable
        # local source; the retry-from-original recovery below cannot save
        # us. Hold the publication/eviction guard through the exists →
        # getmtime → decode window so quota enforcement cannot unlink the
        # working copy mid-handoff. Guard is an RLock, so nested
        # acquisitions inside load_image are safe.
        pin_working_copy = src.using_working_copy and not src.fallback_available
        source_pin_cm = (
            working_copy_publication_guard()
            if pin_working_copy else contextlib.nullcontext()
        )
        with source_pin_cm:
            error = self._open_handoff_source(photo, src)
            if error is not None:
                return None, error
            recipe_json = recipe_to_json(recipe) or ""
            # Include the edit-math version so a math bump invalidates this
            # handoff render: the JPEG is keyed by recipe/source/mtime,
            # none of which change when only the per-pixel rendering math
            # changes, so without this we'd keep handing editors the stale
            # render.
            src.expected_meta = {
                "recipe": recipe_json,
                "source_path": src.source_path,
                "source_mtime": src.source_mtime,
                "edit_math_version": EDIT_MATH_VERSION,
                **_camera_render_cache_fields(photo, recipe, src.source_path),
            }
            if self._cached_handoff_is_fresh(src, photo, recipe):
                return src.out_path, None

            # Derive the decode mode from the primary photo's extension
            # rather than source_path so a future change to source_path
            # resolution (working copy, companion JPEG fallback, etc.)
            # cannot silently bypass RAW_DECODE_LINEAR for a
            # RAW primary.
            primary_is_raw = (
                os.path.splitext(photo["filename"])[1].lower()
                in RAW_EXTENSIONS
            )
            raw_decode = (
                RAW_DECODE_LINEAR if primary_is_raw else None
            )
            load_kwargs = {"raw_decode": raw_decode} if raw_decode else {}
            img = load_image(src.source_path, max_size=None, **load_kwargs)
            img = self._retry_from_original(src, img, load_kwargs, load_image)
        if primary_is_raw:
            img = self._companion_fallback(photo, src, img, load_image)
        if img is None:
            return None, f"{photo['filename']}: failed to load image"
        self._write_handoff_render(photo, recipe, src, img)
        return src.out_path, None

    @staticmethod
    def _retry_from_original(
        src: _HandoffSource, img: AnyImage | None, load_kwargs: JsonDict, load_image: LoadImage,
    ) -> AnyImage | None:
        """Retry a failed working-copy decode from the original; the image.

        On a successful retry ``src`` is re-pointed at the original.
        """
        fallback_path = src.fallback_path
        if img is None and src.using_working_copy and fallback_path and (
            os.path.isfile(fallback_path)
            and os.path.abspath(fallback_path)
            != os.path.abspath(src.source_path)
        ):
            # Working copy was evicted between validation and decode.
            # Retry from the original before the companion fallback so
            # RAW primaries still use the highlight-preserving decode.
            retry_img = load_image(
                fallback_path, max_size=None, **load_kwargs,
            )
            if retry_img is not None:
                img = retry_img
                src.source_path = fallback_path
                src.using_working_copy = False
                with contextlib.suppress(OSError):
                    src.source_mtime = os.path.getmtime(src.source_path)
                src.expected_meta["source_path"] = src.source_path
                src.expected_meta["source_mtime"] = src.source_mtime
        return img

    def _write_handoff_render(self, photo: Row, recipe: JsonDict, src: _HandoffSource, img: AnyImage) -> None:
        """Render ``recipe`` onto ``img`` and publish the handoff JPEG.

        Closes ``img`` (and the render) whether or not the write succeeds.
        """
        import local_masks as _local_masks
        from image_edits import apply_recipe_to_loaded_image

        vireo_dir = self.vireo_dir
        rendered = None
        tmp_path = None
        fd = None
        try:
            rendered = apply_recipe_to_loaded_image(
                img, recipe,
                camera_metadata=photo,
                native_size=_recipe_source_dimensions(photo),
                local_mask=_local_masks.load_snapshot(
                    vireo_dir, photo["id"], recipe,
                ),
            )
            quality = config_value(cfg.load(), "working_copy_quality")
            fd, tmp_path = tempfile.mkstemp(
                prefix=f".{photo['id']}.", suffix=".jpg.tmp", dir=src.out_dir,
            )
            os.close(fd)
            fd = None
            rendered.save(tmp_path, format="JPEG", quality=quality,
                          **_render_cache_save_options(photo, recipe, src.fallback_path, image=rendered))
            replace_file(tmp_path, src.out_path)
            src.expected_meta.update(_camera_render_cache_fields(photo, recipe, image=rendered))
            with open(src.meta_path, "w", encoding="utf-8") as f:
                json.dump(src.expected_meta, f, sort_keys=True)
        except Exception:  # broad: close and remove the unpublished temporary upload, then re-raise
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
            with contextlib.suppress(OSError):
                if tmp_path:
                    os.unlink(tmp_path)
            raise
        finally:
            if rendered is not None:
                rendered.close()
            if rendered is not img:
                img.close()

    def _open_handoff_source(self, photo: Row, src: _HandoffSource) -> str | None:
        """Confirm the resolved source still exists, lay out the handoff
        output paths, and read the source mtime; return the "source file
        missing" error, or None."""
        if not src.source_path or not os.path.isfile(src.source_path):
            if src.using_working_copy and src.fallback_available:
                # Quota enforcement can unlink the working copy between
                # recipe-source resolution and this existence check.
                # Fall back to the original before reporting missing.
                src.source_path = src.fallback_path
                src.using_working_copy = False
            else:
                return f"{photo['filename']}: source file missing"

        src.out_dir = os.path.join(self.vireo_dir, "external-edits")
        os.makedirs(src.out_dir, exist_ok=True)
        src.out_path = os.path.join(src.out_dir, f"{photo['id']}.jpg")
        src.meta_path = os.path.join(src.out_dir, f"{photo['id']}.json")
        try:
            src.source_mtime = os.path.getmtime(src.source_path)
        except FileNotFoundError:
            if src.using_working_copy and src.fallback_available:
                src.source_path = src.fallback_path
                src.using_working_copy = False
                src.source_mtime = os.path.getmtime(src.source_path)
            else:
                return f"{photo['filename']}: source file missing"
        return None

    @staticmethod
    def _cached_handoff_is_fresh(src: _HandoffSource, photo: Row, recipe: JsonDict) -> bool:
        try:
            if os.path.isfile(src.out_path) and os.path.isfile(src.meta_path):
                with open(src.meta_path, encoding="utf-8") as f:
                    cached_meta = json.load(f)
                if _render_metadata_cache_matches(
                    src.out_path, cached_meta, src.expected_meta, photo, recipe, src.fallback_path,
                ):
                    return True
        except (OSError, ValueError, TypeError):
            pass
        return False

    def _companion_fallback(
        self, photo: Row, src: _HandoffSource, img: AnyImage | None, load_image: LoadImage,
    ) -> AnyImage | None:
        # libraw may return the embedded JPEG when it cannot
        # demosaic — that preview is typically much smaller than the
        # full-size companion JPEG, so the handoff would apply the
        # recipe to clipped pixels even when a usable sidecar exists.
        # Trigger the companion fallback when the RAW failed outright
        # or came back undersized (both axes checked, shared helper).
        expected_w, expected_h = _recipe_source_dimensions(photo)
        needs_companion = img is None or _image_is_smaller_than_expected(
            img, expected_w, expected_h,
        )
        if not needs_companion:
            return img
        # libraw can't decode this RAW (unsupported variant, corrupt
        # sensor data, no usable embedded JPEG) or only produced an
        # undersized embedded preview. Fall back to the full-size
        # companion JPEG so Open External still works for RAW+JPEG
        # pairs that have a usable handoff JPEG. Cache key stays on
        # the RAW source so a future RAW replacement (mtime bump)
        # re-tries the RAW; we accept that companion-only edits
        # won't invalidate this render — matching the cache
        # contract used elsewhere for RAW-primary photos.
        folder_path = self.folders.get(photo["folder_id"])
        companion_path = photo["companion_path"]
        if folder_path and companion_path:
            companion_abs = os.path.join(folder_path, companion_path)
            if (
                os.path.exists(companion_abs)
                and os.path.abspath(companion_abs)
                != os.path.abspath(src.source_path)
            ):
                companion_img = load_image(companion_abs, max_size=None)
                # Prefer companion when it covers the expected size on
                # both axes — a long-edge-only check misses cases like
                # a 6000x3376 embedded preview "tying" a 6000x4000
                # sidecar and losing the short-edge content.
                if companion_img is not None and _companion_image_can_replace_raw_result(
                    companion_img, img, expected_w, expected_h,
                ):
                    if img is None:
                        log.info(
                            "External-edit RAW decode failed for "
                            "photo %s; falling back to companion "
                            "JPEG %s",
                            photo["id"], companion_abs,
                        )
                    else:
                        log.info(
                            "External-edit RAW decode fell back to "
                            "undersized embedded JPEG (%dx%d) for "
                            "photo %s; using companion JPEG %s "
                            "(%dx%d)",
                            img.size[0], img.size[1], photo["id"],
                            companion_abs,
                            companion_img.size[0],
                            companion_img.size[1],
                        )
                        img.close()
                    img = companion_img
                elif companion_img is not None:
                    companion_img.close()
        return img

    def select_editor(self, body: JsonDict) -> ErrorResponse | None:
        json_error = self.json_error
        editors = cfg.get_editors()
        editor_index = body.get("editor_index")
        if editor_index is None:
            # No index = use the first configured editor (or fall through to
            # the OS default if no editors are configured at all).
            self.selected_editor = editors[0] if editors else None
            editor = self.selected_editor["path"] if self.selected_editor else ""
        else:
            if not isinstance(editor_index, int) or isinstance(editor_index, bool):
                return json_error("editor_index must be an integer")
            if not editors:
                return json_error(
                    "No external editors configured. Add one in Settings.", 400
                )
            if editor_index < 0 or editor_index >= len(editors):
                return json_error(
                    f"editor_index {editor_index} out of range "
                    f"(have {len(editors)} editor(s))", 400
                )
            self.selected_editor = editors[editor_index]
            editor = self.selected_editor["path"]
        self.editor_path = os.path.expanduser(editor) if editor else ""
        return None

    def resolve_app_bundle(self) -> ErrorResponse | None:
        """On macOS, an .app bundle is a directory — execing it raises EACCES.
        Resolve the bundle when the user gives the parent folder (e.g.
        /Applications/Adobe Lightroom Classic/) and route through `open -a`.
        """
        import sys

        json_error = self.json_error
        editor_path = self.editor_path
        if sys.platform == "darwin" and editor_path:
            if editor_path.endswith(".app"):
                self.app_bundle = editor_path
            elif os.path.isdir(editor_path):
                try:
                    bundles = [
                        entry for entry in sorted(os.listdir(editor_path))
                        if entry.endswith(".app")
                    ]
                except OSError:
                    bundles = []
                if len(bundles) == 1:
                    self.app_bundle = os.path.join(editor_path, bundles[0])
                elif len(bundles) > 1:
                    return json_error(
                        f"Multiple .app bundles found in {editor_path} "
                        f"({', '.join(bundles)}). "
                        "Set the editor to a specific .app bundle.",
                        500,
                    )
                else:
                    return json_error(
                        f"No .app bundle found in {editor_path}. "
                        "Set the editor to the .app bundle directly.",
                        500,
                    )
        return None

    def is_darktable_editor(self) -> bool:
        parts = [
            self.selected_editor.get("name", "") if self.selected_editor else "",
            self.editor_path,
            self.app_bundle or "",
        ]
        return "darktable" in " ".join(parts).lower()

    def darktable_paths(
        self, photo_paths: list[tuple[Row, str]], file_paths: list[str],
    ) -> tuple[list[str], ErrorResponse | None]:
        from develop import convert_to_dng, is_nikon_high_efficiency_nef

        converted_paths = []
        for (photo, _original_path), input_path in zip(
            photo_paths, file_paths, strict=True,
        ):
            try:
                metadata = (
                    json.loads(photo["exif_data"])
                    if photo["exif_data"] else None
                )
            except (TypeError, json.JSONDecodeError):
                metadata = None

            if not is_nikon_high_efficiency_nef(input_path, metadata=metadata):
                converted_paths.append(input_path)
                continue

            out_dir = os.path.join(self.vireo_dir, "external-dng", str(photo["id"]))
            stem = os.path.splitext(os.path.basename(input_path))[0]
            cached = os.path.join(out_dir, f"{stem}.dng")
            cached_alt = os.path.join(out_dir, f"{stem}.DNG")
            source_mtime = (
                os.path.getmtime(input_path)
                if os.path.exists(input_path) else 0
            )
            fresh_cached = None
            for candidate in (cached, cached_alt):
                if (
                    os.path.isfile(candidate)
                    and os.path.getmtime(candidate) >= source_mtime
                ):
                    log.info(
                        "Using cached DNG for darktable external editor: %s",
                        candidate,
                    )
                    fresh_cached = candidate
                    break
            if fresh_cached:
                converted_paths.append(fresh_cached)
                continue

            log.info(
                "Converting Nikon HE NEF for darktable external editor: %s",
                input_path,
            )
            conversion = convert_to_dng(
                cfg.get("dng_converter_bin") or "",
                input_path,
                out_dir,
            )
            if not conversion["success"]:
                return [], self.json_error(
                    "Nikon High Efficiency NEF detected, but DNG conversion failed: "
                    f"{conversion['error']}",
                    500,
                )
            converted_paths.append(conversion["output_path"])
        return converted_paths, None

    def launch(self, file_paths: list[str]) -> ErrorResponse | None:
        import subprocess
        import sys

        json_error = self.json_error
        app_bundle = self.app_bundle
        editor_path = self.editor_path
        if app_bundle:
            # `open -a` returns quickly after launching; capture the exit
            # so launch failures surface instead of disappearing silently.
            result = subprocess.run(
                ["open", "-a", app_bundle] + file_paths,
                capture_output=True, text=True, timeout=30,
                **no_window_kwargs(),
            )
            if result.returncode != 0:
                err = (result.stderr or result.stdout or "open failed").strip()
                log.warning("open -a %s failed: %s", app_bundle, err)
                return json_error(err, 500)
        elif editor_path:
            subprocess.Popen([editor_path] + file_paths, **no_window_kwargs())
        elif sys.platform == "darwin":
            result = subprocess.run(
                ["open"] + file_paths,
                capture_output=True, text=True, timeout=30,
                **no_window_kwargs(),
            )
            if result.returncode != 0:
                err = (result.stderr or result.stdout or "open failed").strip()
                log.warning("open %s failed: %s", file_paths, err)
                return json_error(err, 500)
        elif sys.platform == "win32":
            for fp in file_paths:
                os.startfile(fp)
        else:
            for fp in file_paths:
                subprocess.Popen(["xdg-open", fp], **no_window_kwargs())
        return None
