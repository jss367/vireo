"""Workspaces: CRUD, activation, folder membership, config and new-images.

Every ``/api/workspaces/*`` endpoint owned by the core app lives here, plus the
``/api/workspace/tabs/*`` navigation endpoints and the
``/api/workspace/classification-inventory`` coverage panel. The local-workspace and
local-folder staging routes under ``/api/workspaces/active/...`` have their own
blueprints (``web.local_workspace`` / ``web.local_folder``).
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from config import config_value, settings_write_lock
from db import ALL_NAV_IDS, DEFAULT_TABS
from flask import Blueprint, abort, jsonify, request
from job_runner.lineage import JobLineage
from services import stage_counts, workspace_folders, workspace_lifecycle
from services.local_folder import (
    affected_workspace_ids as local_folder_workspace_ids,
)
from services.local_folder import (
    local_root_for_folder,
    local_roots_under_folder,
    workspace_local_root_ids,
)
from services.local_workspace import (
    folder_has_local_workspace,
    has_local_workspace,
    stage_boundary_lock,
)
from services.missing_originals import HEAVY_JOB_TYPES as MISSING_ORIGINALS_HEAVY_JOB_TYPES
from web.settings import (
    LOCATION_KEYWORDS_SETTING,
    _with_warning,
    queue_location_keyword_cleanup_reporting,
    workspace_effective_setting,
)

if TYPE_CHECKING:
    import threading
    from sqlite3 import Row

    from db import Database
    from flask import Response
    from flask.typing import ResponseReturnValue
    from jobs import JobRunner
    from services.service_types import ErrorResponse, JobDict, JsonDict, JsonError
    from web.web_types import GetDb, GetRunner, InvalidateMissingOriginals

log = logging.getLogger(__name__)

# How long a request that *starts* a new-images walk waits for it before
# answering ``pending``. Small libraries finish inside this window and
# get a real count synchronously. Kept under the 0.5s slow-request
# threshold so a normal cold probe never logs as a slow request.
_NEW_IMAGES_SYNC_WAIT_SECS = 0.4


def _inventory_pair(label_set: str, label_set_path: str | None, fingerprint: str, is_tol: bool,
                    is_intrinsic: bool, db_pair: JsonDict, total: int) -> JsonDict:
    """Build one (model × label-set) row for the classification inventory."""
    classified = db_pair.get("classified_dets", 0)
    pending = max(0, total - classified) if not is_intrinsic else max(
        0, total - classified
    )
    if classified == 0:
        status = "never_run"
    elif pending == 0:
        status = "complete"
    else:
        status = "partial"
    denom = classified + pending
    coverage = round(100.0 * classified / denom, 1) if denom > 0 else 0.0
    return {
        "label_set": label_set,
        "label_set_path": label_set_path,
        "fingerprint": fingerprint,
        "is_tol": is_tol,
        "is_intrinsic": is_intrinsic,
        "status": status,
        "classified_dets": classified,
        "pending_dets": pending,
        "coverage_pct": coverage,
        "photos_covered": db_pair.get("photos_covered", 0),
        "last_run": db_pair.get("last_run"),
        "median_top1_conf": db_pair.get("median_top1_conf"),
        "median_sample_size": db_pair.get("median_sample_size", 0),
    }


def _inventory_subtotal(pairs: list[JsonDict]) -> JsonDict:
    """Sum classified/pending across a model's pairs into a subtotal dict."""
    classified = sum(p["classified_dets"] for p in pairs)
    pending = sum(p["pending_dets"] for p in pairs)
    denom = classified + pending
    coverage = round(100.0 * classified / denom, 1) if denom > 0 else 0.0
    return {
        "classified_dets": classified,
        "pending_dets": pending,
        "coverage_pct": coverage,
    }


def _inventory_label_sets() -> tuple[list[JsonDict], list[JsonDict]]:
    """Usable saved label sets (deduped by fingerprint) and unusable ones.

    Returns ``(label_sets, unusable_label_sets)``.
    """
    from labels import get_saved_labels, load_label_set
    from labels_fingerprint import compute_fingerprint

    # Available label sets: read each saved .txt and recompute fingerprint
    # so the inventory's identity matches what the classify job would use.
    label_sets = []
    unusable_label_sets = []
    seen_paths = set()
    for ls in get_saved_labels():
        path = ls.get("labels_file", "")
        if not path or not os.path.exists(path) or path in seen_paths:
            continue
        seen_paths.add(path)
        try:
            species = load_label_set(path, ls)
        except OSError:
            continue
        name = ls.get("name") or os.path.splitext(os.path.basename(path))[0]
        if not species:
            # ``compute_fingerprint([])`` is the ToL sentinel, so an
            # empty set would claim Tree of Life's row: its counts
            # would be double-billed under the set's own name, and a
            # non-ToL model would show an impossible regional pair.
            # It classifies nothing — name it as unusable instead.
            unusable_label_sets.append({
                "name": name,
                "filename": os.path.basename(path),
                "skipped": len(getattr(species, "dropped_ambiguous", ())),
            })
            continue
        label_sets.append({
            "name": name,
            "path": path,
            "filename": os.path.basename(path),
            "fingerprint": compute_fingerprint(species),
        })

    # Dedupe by fingerprint: duplicate-content files (rename/copy) share a
    # fingerprint and the same db_pair stats. Emitting both rows would
    # double-count subtotals and inflate pending coverage. Keep the
    # alphabetically-first name as the canonical representative.
    deduped_by_fp = {}
    for ls in sorted(label_sets, key=lambda x: x["name"].lower()):
        deduped_by_fp.setdefault(ls["fingerprint"], ls)
    label_sets = list(deduped_by_fp.values())
    return label_sets, unusable_label_sets


def _inventory_model_entry(m: JsonDict, model_name: str, label_sets: list[JsonDict],
                           db_pairs: dict[tuple[str, str], JsonDict], total_dets: int,
                           seen_keys: set[tuple[str, str]]) -> JsonDict:
    """One registry model's inventory entry: a pair per label set it uses."""
    from labels_fingerprint import TOL_SENTINEL
    from models import supports_tree_of_life

    # Capability question — does this model TYPE ship ToL text
    # embeddings? Ask supports_tree_of_life(model_str), not the raw
    # `files` manifest: bioclip-2.5's ToL artifacts are declared
    # under `optional_files` so a straight `"tol_embeddings.npy" in
    # m.get("files", [])` would drop ToL coverage from this
    # inventory entirely — no current-pair emit and no stale-row
    # for prior ToL runs, because TOL_SENTINEL is always in
    # current_fps for the model.
    supports_tol = supports_tree_of_life(m.get("model_str", ""))
    is_closed_set = m.get("model_type") == "timm"

    pairs = []
    if is_closed_set:
        key = (model_name, TOL_SENTINEL)
        pairs.append(_inventory_pair(
            label_set="(intrinsic)", label_set_path=None,
            fingerprint=TOL_SENTINEL, is_tol=False, is_intrinsic=True,
            db_pair=db_pairs.get(key, {}), total=total_dets,
        ))
        seen_keys.add(key)
    else:
        for ls in sorted(label_sets, key=lambda x: x["name"].lower()):
            key = (model_name, ls["fingerprint"])
            pairs.append(_inventory_pair(
                label_set=ls["name"], label_set_path=ls["filename"],
                fingerprint=ls["fingerprint"], is_tol=False,
                is_intrinsic=False,
                db_pair=db_pairs.get(key, {}), total=total_dets,
            ))
            seen_keys.add(key)
        if supports_tol:
            key = (model_name, TOL_SENTINEL)
            pairs.append(_inventory_pair(
                label_set="Tree of Life", label_set_path=None,
                fingerprint=TOL_SENTINEL, is_tol=True,
                is_intrinsic=False,
                db_pair=db_pairs.get(key, {}), total=total_dets,
            ))
            seen_keys.add(key)

    return {
        "id": m.get("id"),
        "name": model_name,
        "supports_tol": supports_tol,
        "downloaded": bool(m.get("downloaded")),
        "legacy": False,
        "subtotal": _inventory_subtotal(pairs),
        "pairs": pairs,
    }


def _inventory_legacy_models(
    db_pairs: dict[tuple[str, str], JsonDict], registry_names: set[str], total_dets: int,
    seen_keys: set[tuple[str, str]],
) -> list[JsonDict]:
    """Inventory entries for models in the DB but not in the registry."""
    from labels_fingerprint import TOL_SENTINEL

    # Legacy: a (model, fp) in the DB whose model isn't in the current
    # registry. Group those rows under one entry per legacy model name.
    models_out = []
    legacy_groups = {}
    for (model_name, fp), p in db_pairs.items():
        if model_name in registry_names:
            continue
        legacy_groups.setdefault(model_name, []).append((fp, p))
    for model_name, fp_pairs in sorted(legacy_groups.items()):
        pairs = []
        for fp, p in sorted(fp_pairs, key=lambda x: x[0]):
            pairs.append(_inventory_pair(
                label_set=("Tree of Life" if fp == TOL_SENTINEL
                           else "fp:" + fp[:8]),
                label_set_path=None, fingerprint=fp,
                is_tol=(fp == TOL_SENTINEL), is_intrinsic=False,
                db_pair=p, total=total_dets,
            ))
            seen_keys.add((model_name, fp))
        models_out.append({
            "id": None,
            "name": model_name,
            "supports_tol": False,
            "downloaded": False,
            "legacy": True,
            "subtotal": _inventory_subtotal(pairs),
            "pairs": pairs,
        })
    return models_out


def _inventory_stale(
    db: Database, db_pairs: dict[tuple[str, str], JsonDict], registry_names: set[str], label_sets: list[JsonDict],
) -> list[JsonDict]:
    """Rows from current models whose label fingerprint is no longer on disk."""
    from labels import load_merged_labels
    from labels_fingerprint import TOL_SENTINEL, compute_fingerprint

    # Stale: a (current model, fingerprint) in the DB whose fingerprint
    # is not currently on disk and isn't TOL. Single-file fingerprints
    # come from the label_sets above; merged-set fingerprints come from
    # the labels_fingerprints sidecar (one row per distinct merge the
    # classify job has ever produced). A merged row is current if all
    # its sources still exist and re-merging them reproduces the same
    # fingerprint; otherwise the contents drifted and it's stale.
    current_fps = {ls["fingerprint"] for ls in label_sets} | {TOL_SENTINEL}
    for row in db.model_runs.get_labels_fingerprints():
        sources = row.get("sources") or []
        if len(sources) <= 1:
            continue  # single-file already covered by label_sets
        if not all(os.path.exists(s) for s in sources):
            continue
        try:
            merged = load_merged_labels([{"labels_file": source} for source in sources])
        except OSError:
            continue
        if compute_fingerprint(merged) == row["fingerprint"]:
            current_fps.add(row["fingerprint"])
    stale = []
    for (model_name, fp), p in db_pairs.items():
        if model_name not in registry_names:
            continue  # legacy, already grouped
        if fp in current_fps:
            continue
        # The stale UI labels this column "Predictions", so report rows
        # from `predictions` (one per species) rather than distinct
        # detection IDs from `classifier_runs`. A top-k run with k species
        # per detection would otherwise undercount stale work.
        stale.append({
            "model": model_name,
            "fingerprint": fp,
            "stale_count": p.get("predictions_count", 0),
            "last_run": p.get("last_run"),
        })
    return stale


def _new_images_walk_compute(db_path: str, ws_id: int, walk_result: JsonDict, walk_error: JsonDict,
                            checkpoint: Callable[[], None], should_yield: Callable[[], bool],
                            requested: bool) -> Callable[..., JsonDict]:
    """The cache worker's compute: one full new-images walk of ``ws_id``.

    Records the result, or the exception, in the holders the recorded job
    reads once the walk ends.
    """
    import dir_listing_cache
    from db import Database
    from new_images import DiscoveryDeferred, count_new_images_for_workspace

    def compute(progress_callback: Callable[..., None] | None = None) -> JsonDict:
        while True:
            try:
                # A transfer can rebase catalog paths. Restart the whole
                # pass with a fresh connection, root list, and known paths.
                with Database(db_path) as wdb:
                    wdb.set_active_workspace(ws_id)
                    result = count_new_images_for_workspace(
                        wdb, ws_id, sample_limit=None,
                        progress_callback=progress_callback,
                        listing_cache=dir_listing_cache.get_shared(),
                        checkpoint=checkpoint, should_yield=should_yield, manual=requested,
                    )
                    walk_result["result"] = result
                    return result
            except DiscoveryDeferred:
                # The root worker has exited and closed every iterator;
                # no file, directory, or database handle is retained here.
                checkpoint()
            except Exception as e:
                walk_error["exc"] = e
                raise

    return compute


def _new_images_walk_job_payload(progress_state: JsonDict, result: JsonDict) -> JsonDict:
    """The recorded new-images job's result: final totals and caveats."""
    unreachable = result.get("unreachable_roots") or []
    incomplete = result.get("incomplete_roots") or []
    payload = {
        "files_checked": progress_state["checked"],
        "new_count": progress_state["found"],
        # Nothing new, every folder reachable and none left out as a staged
        # local copy: a routine all-clear. A skipped folder is a caveat.
        "noop": (
            not progress_state["found"] and not unreachable and not incomplete
            and not result.get("local_copy_excluded")
        ),
        # Which folders this walk read from disk and which it
        # reused unchanged since the last look.
        "folders_read": result.get("folders_read", 0),
        "folders_unchanged": result.get("folders_unchanged", 0),
    }
    if result.get("ssh_folders"):
        payload["ssh_folders"] = result["ssh_folders"]
    if result.get("ssh_unchecked"):
        payload["ssh_unchecked"] = result["ssh_unchecked"]
    if result.get("ssh_timed_out"):
        payload["ssh_timed_out"] = result["ssh_timed_out"]
    # An offline volume is a completed walk with a caveat, not
    # a failure: name the roots that were skipped so the Jobs
    # panel tells the same story as the banner.
    if unreachable:
        payload["unreachable_roots"] = list(unreachable)
        payload["phase"] = (f"{len(unreachable)} folder(s) unchecked" if result.get("ssh_unchecked")
                            else f"{len(unreachable)} folder(s) offline, not checked")
    if incomplete:
        payload["incomplete_roots"] = list(incomplete)
    # Staged local-copy sources were left out on purpose; the
    # banner names them, and so does the job.
    local_copies = result.get("local_copy_excluded") or []
    if local_copies:
        payload["local_copy_excluded"] = list(local_copies)
    return payload


def _new_images_walk_progress_callback(runner: JobRunner, job_id: str, progress_state: JsonDict) -> Callable[..., None]:
    """Mirror walk progress into ``progress_state`` and the job's events."""

    def progress_callback(files_checked: int, new_found: int) -> None:
        progress_state["checked"] = files_checked
        progress_state["found"] = new_found
        runner.push_event(
            job_id,
            "progress",
            {
                "current": files_checked,
                "total": 0,
                "phase": (
                    f"{files_checked:,} checked, {new_found:,} new"
                ),
                "files_checked": files_checked,
                "new_count": new_found,
            },
        )

    return progress_callback


def _move_folders_local_copy_guard(
    db: Database, ws_id: int, folder_ids: list[int],
) -> tuple[dict[int, list[int]], str | None]:
    """Refuse a move that would abandon a local session; map descendant roots.

    Returns ``(descendant_root_ids_by_folder, error message)``.
    """
    # Match the folder-unlink route: block moves that would abandon a
    # local session and, for the ancestor case, remember descendant
    # roots so we can sweep their rebased workspace_folders rows over
    # to the target after the move. move_folders_to_workspace uses a
    # folders.path subtree walk, so a rebased descendant hides from
    # it and would otherwise be orphaned on the source workspace.
    descendant_root_ids_by_folder: dict[int, list[int]] = {}
    for fid in folder_ids:
        local_root_id = local_root_for_folder(db, fid)
        if local_root_id is not None:
            linked_workspaces = local_folder_workspace_ids(db, local_root_id)
            if linked_workspaces == [ws_id]:
                return {}, (
                    "This is the last workspace linked to a local folder. "
                    "Sync or discard its local copy before moving it."
                )
        descendant_ids = local_roots_under_folder(db, fid)
        descendant_root_ids_by_folder[fid] = descendant_ids
        for descendant_id in descendant_ids:
            linked_workspaces = local_folder_workspace_ids(db, descendant_id)
            if linked_workspaces == [ws_id]:
                return {}, (
                    "This workspace is the last one linked to a subfolder's "
                    "local copy. Sync or discard the local copy before "
                    "moving this folder."
                )
    return descendant_root_ids_by_folder, None


def _new_workspace_move_error(db: Database, ws_id: int, folder_ids: list[int]) -> str | None:
    """Why the selected folders cannot seed a new workspace, or None."""
    if not db.workspaces.get(ws_id):
        return f"Source workspace {ws_id} not found"
    source_folder_ids = {f["id"] for f in workspace_folders.get_workspace_folders(db, ws_id)}
    for fid in folder_ids:
        if fid not in source_folder_ids:
            return f"Folder {fid} does not belong to source workspace {ws_id}"
    from db import _path_for_subtree_match

    source_folders = workspace_folders.get_workspace_folders(db, ws_id)
    selected = set(folder_ids)
    remaining_paths = [_path_for_subtree_match(f["path"]) for f in source_folders
                       if f["id"] not in selected and f["path"]]
    if any(_path_for_subtree_match(f["path"]).startswith(parent + "/")
           for f in source_folders if f["id"] in selected and f["path"]
           for parent in remaining_paths):
        return (
            "Cannot move a folder that is covered by another source workspace folder; "
            "move the covering folder or remove it first"
        )
    return None


def create_workspace_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    all_pages: list[dict[str, str]],
    *,
    get_runner: GetRunner,
    invalidate_missing_originals: InvalidateMissingOriginals,
    new_images_walk_progress: dict[tuple[str, int], dict[str, int]],
) -> Blueprint:
    """Build the workspaces blueprint.

    Per-app state injected from ``create_app``:

    - ``get_runner``: returns the app's ``JobRunner`` (new-images walks are
      recorded jobs, and walks defer while storage moves or heavy jobs run).
    - ``invalidate_missing_originals``: drops cached Missing Originals payloads
      when workspace membership changes or a workspace id is created/deleted.
    - ``new_images_walk_progress``: the ``app._new_images_walk_progress`` dict,
      so pending new-images responses report live walk totals.

    The curated workspace config and subject-types writes take
    ``config.settings_write_lock`` so they can't race a schema-driven
    settings autosave; automatic background walks defer on the Missing
    Originals scan's heavy job types.
    """
    blueprint = Blueprint("workspaces", __name__)

    def _nav_id() -> tuple[str, ErrorResponse | None]:
        """``(nav_id, None)``, or ``("", error)``."""
        body = request.get_json(silent=True) or {}
        nav_id = body.get("nav_id")
        if not isinstance(nav_id, str):
            return "", json_error("nav_id must be a string", 400)
        if nav_id not in ALL_NAV_IDS:
            return "", json_error("nav_id is not a known page", 400)
        return nav_id, None

    @blueprint.post("/api/workspace/tabs/pin")
    def pin_tab() -> ResponseReturnValue:
        nav_id, error = _nav_id()
        if error:
            return error
        db = get_db()
        # Read-modify-write of the tab list: hold the lock across both.
        with db.transaction(immediate=True):
            tabs = db.workspaces.pin_tab(nav_id)
        return jsonify({"ok": True, "tabs": tabs})

    @blueprint.post("/api/workspace/tabs/unpin")
    def unpin_tab() -> ResponseReturnValue:
        nav_id, error = _nav_id()
        if error:
            return error
        db = get_db()
        with db.transaction(immediate=True):
            tabs = db.workspaces.unpin_tab(nav_id)
        return jsonify({"ok": True, "tabs": tabs})

    @blueprint.post("/api/workspace/tabs/reorder")
    def reorder_tabs() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        tabs = body.get("tabs")
        if not isinstance(tabs, list):
            return json_error("tabs must be a list", 400)
        db = get_db()
        try:
            with db.transaction():
                result = db.workspaces.set_tabs(tabs)
        except ValueError as exc:
            return json_error(str(exc), 400)
        return jsonify({"ok": True, "tabs": result})

    @blueprint.get("/api/workspace/tabs")
    def get_tabs() -> ResponseReturnValue:
        db = get_db()
        try:
            tabs = db.workspaces.get_tabs()
        except (sqlite3.Error, RuntimeError):
            log.warning("Could not read workspace tabs; showing defaults", exc_info=True)
            tabs = list(DEFAULT_TABS)
        return jsonify({"workspace_id": db.active_workspace_id, "tabs": tabs, "all_pages": all_pages})

    @blueprint.route("/api/workspaces")
    def api_get_workspaces() -> ResponseReturnValue:
        db = get_db()
        workspaces = db.workspaces.list_all()
        return jsonify([dict(w) for w in workspaces])

    @blueprint.route("/api/workspaces/active")
    def api_get_active_workspace() -> ResponseReturnValue:
        db = get_db()
        ws = db.workspaces.get(db.active_workspace_id)
        if not ws:
            return json_error("No active workspace", 404)
        result = dict(ws)
        # Navigation only needs workspace identity. Folder photo counts can
        # take seconds on large libraries and must not delay the switcher.
        if request.args.get("include_folders") != "0":
            result["folders"] = [dict(f) for f in workspace_folders.get_workspace_folder_roots(db, ws["id"])]
        return jsonify(result)

    def _validate_workspace_config_overrides(overrides: object, db: Database) -> ErrorResponse | None:
        """Validate ``config_overrides`` before persist. Returns an error
        response (from ``json_error``) on rejection, or None on success.

        Shared by POST /api/workspaces and PUT /api/workspaces/<id> so a
        workspace created with a bogus ``pipeline.default_process_id`` can't
        later feed the import/process settings or chaining hook a nonexistent
        process — the update path already rejects it and the create path
        must too, otherwise the create endpoint becomes a validation bypass.
        """
        # Anything else would be persisted as-is and crash the labels
        # accessors that expect a JSON object (or NULL) in this column.
        if overrides is not None and not isinstance(overrides, dict):
            return json_error("config_overrides must be an object or null")
        # workspace_effective_setting() reads this override with bool(), so a
        # stored string like "false" would resolve to True and the PUT
        # True -> False transition check would never queue the XMP keyword
        # cleanup. A stored null would likewise read as False and override a
        # global True. Require a real boolean when the key is present; omit it
        # to inherit the global value. This matches the schema (a non-nullable
        # bool) and is stricter than config_schema.validate_value, which
        # coerces strings.
        if LOCATION_KEYWORDS_SETTING in (overrides or {}) and not isinstance(
            cast("JsonDict", overrides)[LOCATION_KEYWORDS_SETTING], bool
        ):
            return json_error(f"{LOCATION_KEYWORDS_SETTING} must be a boolean")
        pipeline_overrides = (overrides or {}).get("pipeline")
        # Translate the legacy ``pipeline.default_strategy`` (hardcoded strategy
        # name) to ``pipeline.default_process_id`` before existence checks.
        # An older client (or a workspace payload restored from a pre-migration
        # backup) that still sends the legacy key would otherwise fall through
        # this validator — non-schema pipeline keys are stored as-is — and
        # `get_effective_config()` would then see `default_process_id: null`,
        # so imports read only the new key and silently run import-only
        # instead of the requested after-import process. Mirror the
        # /api/settings/import translation exactly: unknown/removed names map
        # to null (import only). If both keys are present the new one wins
        # and the legacy key is dropped so it can't resurface on a later read.
        if (
            isinstance(pipeline_overrides, dict)
            and "default_strategy" in pipeline_overrides
        ):
            import process_strategies as ps

            legacy = pipeline_overrides.pop("default_strategy")
            if "default_process_id" not in pipeline_overrides:
                seed_name = (
                    ps.LEGACY_STRATEGY_NAMES.get(legacy)
                    if isinstance(legacy, str) else None
                )
                translated_pid = None
                if seed_name is not None:
                    match = next(
                        (
                            p for p in db.processes.list_all()
                            if p["name"] == seed_name
                        ),
                        None,
                    )
                    if match is not None:
                        translated_pid = match["id"]
                pipeline_overrides["default_process_id"] = translated_pid
        # pipeline.default_process_id: None means "no automatic processing
        # after import" (the chaining hook short-circuits on it) and is
        # accepted as-is; a non-null value must name a real saved_processes
        # row so the chaining hook never fails hours later on a dangling id.
        if (
            isinstance(pipeline_overrides, dict)
            and pipeline_overrides.get("default_process_id") is not None
        ):
            pid = pipeline_overrides["default_process_id"]
            if not isinstance(pid, int) or isinstance(pid, bool):
                return json_error("default_process_id must be an integer or null")
            if db.processes.get(pid) is None:
                return json_error(f"unknown process id: {pid}")
        return None

    def _workspace_name_error(db: Database, name: object, *, ws_id: int | None = None) -> ErrorResponse | None:
        """Why ``name`` can't name a workspace, or None when it can.

        ``workspaces.name`` is UNIQUE, so a taken name would otherwise
        surface as a 500 from the IntegrityError; ``ws_id`` is the workspace
        being renamed, which may keep its own name.
        """
        if not isinstance(name, str) or not name.strip():
            return json_error("Name is required")
        taken_id = db.workspaces.id_for_name(name.strip())
        if taken_id is not None and taken_id != ws_id:
            return json_error(
                f"A workspace named {name.strip()!r} already exists", 409,
            )
        return None

    @blueprint.route("/api/workspaces", methods=["POST"])
    def api_create_workspace() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        name = body.get("name", "")
        err = _workspace_name_error(db, name)
        if err is not None:
            return err
        name = name.strip()
        config_overrides = body.get("config_overrides")
        err = _validate_workspace_config_overrides(config_overrides, db)
        if err is not None:
            return err
        folder_ids = body.get("folder_ids", [])
        # Check every id before creating anything: a bad id failing halfway
        # through linking, after the workspace row is committed, would leave
        # another workspace behind on each retry of the same request.
        if not isinstance(folder_ids, list) or any(
            not isinstance(fid, int) or isinstance(fid, bool)
            for fid in folder_ids
        ):
            return json_error("folder_ids must be a list of integers")
        unknown = [
            fid for fid in dict.fromkeys(folder_ids)
            if db.folders.get(fid) is None
        ]
        if unknown:
            return json_error(f"Unknown folder ids: {unknown}", 404)
        # A folder already covered by another workspace's
        # local_workspace_folders row points at that workspace's managed local
        # copy, not the original NAS path. Silently linking it into a
        # brand-new workspace would make imports and edits here share the
        # managed copy, so the owning workspace's later sync could publish
        # them or discard could delete them. This mirrors the same check that
        # POST /api/workspaces/<id>/folders already runs; without it, an API
        # client can bypass the guard by supplying folder_ids at create time.
        # The check + create + link run under stage_boundary_lock so a stage
        # claim cannot slip between "guard says free" and add_workspace_folder.
        try:
            with stage_boundary_lock():
                for folder_id in folder_ids:
                    staged_by, owner_ws = folder_has_local_workspace(db, folder_id)
                    if staged_by:
                        return json_error(
                            f"Folder is staged locally by workspace {owner_ws}. "
                            "Sync or discard that workspace's local copy before linking the folder here.",
                            409,
                        )
                with db.transaction():
                    ws_id = db.create_workspace(name, config_overrides=config_overrides)
                # SQLite can reuse the rowid of a deleted workspace here, so a
                # ready Missing Originals payload cached under the old
                # workspace could otherwise be served to this fresh workspace
                # until its own scan overwrites the entry — mirroring the
                # new-images cache guard in db.create_workspace.
                invalidate_missing_originals(workspace_ids=[ws_id])
                # Seed the standard smart collections (All Photos, Flagged, etc.).
                # Startup only seeds the active workspace, so without this a
                # workspace created via the API never gets defaults until it's
                # active during a future Vireo restart — which is how a
                # workspace in the wild ended up with zero defaults and broke
                # "All Photos" in the pipeline collection picker.
                with db.transaction():
                    db.collections.create_defaults(workspace_id=ws_id)
                # Link selected folders if provided
                with db.transaction():
                    for folder_id in folder_ids:
                        workspace_folders.add_workspace_folder(db, ws_id, folder_id)
                    db.workspace_folders.mark_roots(ws_id, folder_ids)
                ws = db.workspaces.get(ws_id)
            # The workspace this request just created.
            return jsonify(dict(cast("Row", ws)))
        except Exception as e:  # broad: creation failures (duplicate name, bad overrides) answer with the reason
            log.warning("Workspace creation failed", exc_info=True)
            return json_error(str(e))

    @blueprint.route("/api/workspaces/<int:ws_id>", methods=["PUT"])
    def api_update_workspace(ws_id: int) -> ResponseReturnValue:
        db = get_db()
        existing_ws = db.workspaces.get(ws_id)
        if not existing_ws:
            return json_error("Workspace not found", 404)
        body = request.get_json(silent=True) or {}
        kwargs = {}
        if "name" in body:
            err = _workspace_name_error(db, body["name"], ws_id=ws_id)
            if err is not None:
                return err
            kwargs["name"] = body["name"].strip()
        overrides_changing = "config_overrides" in body
        if overrides_changing:
            overrides = body["config_overrides"]
            err = _validate_workspace_config_overrides(overrides, db)
            if err is not None:
                return err
            kwargs["config_overrides"] = overrides
        if "ui_state" in body:
            kwargs["ui_state"] = body["ui_state"]
        # A full workspace update can silently swap the ``config_overrides``
        # object, including its own override for ``write_location_keywords_to_xmp``.
        # The per-key PATCH and DELETE endpoints already run the effective-value
        # transition check that queues cleanup on a True → False flip; the
        # bulk PUT must too, otherwise the located photos in this workspace
        # keep their Vireo-written keywords and markers in XMP indefinitely.
        prev_effective_location_keywords = None
        if overrides_changing:
            import config as cfg
            global_cfg = cfg.load()
            prev_effective_location_keywords = workspace_effective_setting(
                existing_ws["config_overrides"],
                global_cfg,
                LOCATION_KEYWORDS_SETTING,
            )
        try:
            with db.transaction():
                db.workspaces.update(ws_id, **kwargs)
        except sqlite3.IntegrityError:
            # A concurrent rename took the name after the check above.
            db.rollback()
            return json_error(
                f"A workspace named {kwargs.get('name')!r} already exists", 409,
            )
        # The workspace this request just updated.
        ws = cast("Row", db.workspaces.get(ws_id))
        warning = None
        if overrides_changing and prev_effective_location_keywords:
            new_effective = workspace_effective_setting(
                ws["config_overrides"],
                global_cfg,
                LOCATION_KEYWORDS_SETTING,
            )
            if not new_effective:
                warning = queue_location_keyword_cleanup_reporting(db, ws_id)
        return jsonify(_with_warning(dict(ws), warning))

    @blueprint.route("/api/workspaces/<int:ws_id>", methods=["DELETE"])
    def api_delete_workspace(ws_id: int) -> ResponseReturnValue:
        db = get_db()
        # Prevent deleting the last workspace
        workspaces = db.workspaces.list_all()
        if len(workspaces) <= 1:
            return json_error("Cannot delete the only workspace")
        # Prevent deleting the active workspace
        if ws_id == db.active_workspace_id:
            return json_error("Cannot delete the active workspace. Switch first.")
        # Guard and delete run under stage_boundary_lock so a stage claim
        # cannot commit between the check and the workspace DELETE.
        with stage_boundary_lock():
            if has_local_workspace(db, ws_id):
                return json_error(
                    "Cannot delete a workspace with local work. Switch to it and sync or discard the local copy first.",
                    409,
                )
            # Only block when this workspace is the last remaining link to a
            # local root. If other workspaces still share the local copy,
            # deleting this workspace is equivalent to unlinking one non-final
            # workspace_folders row — which the folder-unlink route already
            # permits and delete_workspace cascades the same way.
            for root_id in workspace_local_root_ids(db, ws_id):
                if local_folder_workspace_ids(db, root_id) == [ws_id]:
                    return json_error(
                        "This workspace is the last one linked to a local folder. "
                        "Sync or discard its local copy before deleting the workspace.",
                        409,
                    )
            try:
                cleanup_errors = workspace_lifecycle.delete_workspace(db, ws_id)
            except ValueError as e:
                return json_error(str(e), 409)
        # Drop this workspace's cached Missing Originals payload so a
        # later workspace that reuses this SQLite rowid can't be served
        # the deleted workspace's ghost photos / folder paths.
        invalidate_missing_originals(workspace_ids=[ws_id])
        return jsonify({"ok": True, "cleanup_errors": cleanup_errors})

    @blueprint.route("/api/workspaces/<int:ws_id>/activate", methods=["POST"])
    def api_activate_workspace(ws_id: int) -> ResponseReturnValue:
        db = get_db()
        ws = db.workspaces.get(ws_id)
        if not ws:
            return json_error("Workspace not found", 404)
        from datetime import datetime

        # Save current page path to the outgoing workspace's ui_state
        body = request.get_json(silent=True) or {}
        current_path = body.get("current_path")
        if current_path and db.active_workspace_id:
            old_ws = db.workspaces.get(db.active_workspace_id)
            if old_ws:
                try:
                    ui = json.loads(old_ws["ui_state"]) if old_ws["ui_state"] else {}
                except (json.JSONDecodeError, TypeError):
                    ui = {}
                ui["last_path"] = current_path
                with db.transaction():
                    db.workspaces.update(db.active_workspace_id, ui_state=ui)

        # Activate the new workspace
        db.set_active_workspace(ws_id)
        with db.transaction():
            db.collections.create_defaults(workspace_id=ws_id)
        with db.transaction():
            db.workspaces.update(ws_id, last_opened_at=datetime.now().isoformat())

        # Return the target workspace's saved page path
        restore_path = None
        if ws["ui_state"]:
            try:
                ui = json.loads(ws["ui_state"]) if isinstance(ws["ui_state"], str) else ws["ui_state"]
                restore_path = ui.get("last_path")
            except (json.JSONDecodeError, TypeError):
                pass

        return jsonify({"ok": True, "workspace": dict(ws), "restore_path": restore_path})

    @blueprint.route("/api/workspaces/<int:ws_id>/pin", methods=["POST"])
    def api_pin_workspace(ws_id: int) -> ResponseReturnValue:
        db = get_db()
        ws = db.workspaces.get(ws_id)
        if not ws:
            return json_error("Workspace not found", 404)
        body = request.get_json(silent=True) or {}
        pinned = body.get("pinned", True)
        if not isinstance(pinned, bool):
            return json_error("`pinned` must be a boolean")
        from datetime import datetime
        with db.transaction():
            db.workspaces.update(
                ws_id,
                pinned_at=datetime.now().isoformat() if pinned else None,
            )
        # update() above refused an unknown workspace.
        return jsonify(dict(cast("Row", db.workspaces.get(ws_id))))

    @blueprint.route("/api/workspaces/<int:ws_id>/folders", methods=["GET"])
    def api_workspace_folders(ws_id: int) -> ResponseReturnValue:
        db = get_db()
        folders = workspace_folders.get_workspace_folder_roots(db, ws_id)
        return jsonify([dict(f) for f in folders])

    @blueprint.route("/api/workspaces/<int:ws_id>/folders", methods=["POST"])
    def api_add_workspace_folder(ws_id: int) -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        folder_id = body.get("folder_id")
        if not folder_id:
            return json_error("folder_id is required")
        # Pre-check both sides of the link — an unknown id would otherwise
        # hit the workspace_folders FK and 500.
        if not db.workspaces.get(ws_id):
            return json_error("Workspace not found", 404)
        if not db.folders.get(folder_id):
            return json_error("Folder not found", 404)
        # A workspace with active local state has folder paths rebased into
        # the managed copy and a manifest covering those paths. Silently
        # adding a folder here would leave the UI showing a folder that the
        # manifest and local_workspace_folders don't cover, so a later sync
        # or discard could not act on it consistently. Guards and INSERT run
        # under stage_boundary_lock so a stage claim cannot commit between
        # them.
        with stage_boundary_lock():
            if has_local_workspace(db, ws_id):
                return json_error(
                    "Cannot change folder membership while working locally. Sync or discard the local copy first.",
                    409,
                )
            # A folder already covered by another workspace's
            # local_workspace_folders points at that workspace's managed copy,
            # not the original NAS path. Linking it into a second workspace
            # would silently make edits or imports there share the managed
            # copy, so the owning workspace's later sync could publish them
            # to the source and discard could delete them. Refuse until the
            # owning workspace's local copy is resolved.
            staged_by, owner_ws = folder_has_local_workspace(db, folder_id)
            if staged_by:
                return json_error(
                    f"Folder is staged locally by workspace {owner_ws}. "
                    "Sync or discard that workspace's local copy before linking the folder here.",
                    409,
                )
            workspace_folders.add_workspace_folder(db, ws_id, folder_id)
        # A newly linked folder can introduce ghosts (or resolve them if it
        # was previously offline). The missing-originals cache is keyed by
        # workspace, so leaving a stale ready payload here would keep serving
        # the old membership's answer until the next scan.
        invalidate_missing_originals()
        return jsonify({"ok": True})

    @blueprint.route("/api/workspaces/<int:ws_id>/folders/<int:folder_id>", methods=["DELETE"])
    def api_remove_workspace_folder(ws_id: int, folder_id: int) -> ResponseReturnValue:
        db = get_db()
        # Pre-check the workspace — an unknown id would otherwise hit the
        # workspace_folder_removals FK when we record the tombstone and 500.
        if not db.workspaces.get(ws_id):
            return json_error("Workspace not found", 404)
        # Removing a staged root while local work is active would leave
        # local_workspace_folders and the manifest covering paths the UI no
        # longer shows, so a later sync could publish/delete files for a
        # folder the workspace has already dropped. Guard and DELETE run
        # under stage_boundary_lock so a stage claim cannot commit between
        # them.
        with stage_boundary_lock():
            if has_local_workspace(db, ws_id):
                return json_error(
                    "Cannot change folder membership while working locally. Sync or discard the local copy first.",
                    409,
                )
            local_root_id = local_root_for_folder(db, folder_id)
            if local_root_id is not None:
                linked_workspaces = local_folder_workspace_ids(db, local_root_id)
                if linked_workspaces == [ws_id]:
                    return json_error(
                        "This is the last workspace linked to a local folder. "
                        "Sync or discard its local copy before removing it.",
                        409,
                    )
            # Ancestor case: the folder being unlinked is not itself a staged
            # root, but a descendant local session lives beneath it. Staging
            # rebased the descendant's folders.path under local-folders/, so
            # remove_workspace_folder_tree()'s folders.path subtree walk misses
            # it and would leave a hidden non-root workspace_folders row that
            # still contributes to affected_workspace_ids. Refuse when this
            # workspace is the last remaining link (matches the exact-folder
            # branch above); otherwise sweep the descendant session's rows
            # ourselves after the standard subtree unlink.
            descendant_root_ids = local_roots_under_folder(db, folder_id)
            for descendant_id in descendant_root_ids:
                linked_workspaces = local_folder_workspace_ids(db, descendant_id)
                if linked_workspaces == [ws_id]:
                    return json_error(
                        "This workspace is the last one linked to a subfolder's "
                        "local copy. Sync or discard the local copy before "
                        "removing this folder.",
                        409,
                    )
            workspace_folders.remove_workspace_folder_tree(db, ws_id, folder_id)
            for descendant_id in descendant_root_ids:
                mapped_ids = db.workspace_folders.local_session_folder_ids(descendant_id)
                db.photo_visibility.revoke_for_folders(ws_id, mapped_ids)
                db.workspace_folders.unlink_exact(ws_id, mapped_ids)
            if descendant_root_ids:
                db.commit()
        # Unlinking a folder tree removes photos from the workspace's scope;
        # the cached ready payload would otherwise keep listing ghosts from
        # the now-detached folders until a manual rescan.
        invalidate_missing_originals()
        return jsonify({"ok": True})

    @blueprint.route("/api/workspaces/<int:ws_id>/move-folders", methods=["POST"])
    def api_move_workspace_folders(ws_id: int) -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        folder_ids = body.get("folder_ids", [])
        target_ws_id = body.get("target_workspace_id")
        new_ws_name = (body.get("new_workspace_name") or "").strip()

        if not folder_ids:
            return json_error("folder_ids is required")
        if not target_ws_id and not new_ws_name:
            return json_error("Provide target_workspace_id or new_workspace_name")
        if target_ws_id and new_ws_name:
            return json_error("Provide target_workspace_id or new_workspace_name, not both")

        # Block folder-membership mutation while either side is working
        # locally: moving a folder off a staged workspace would leave its
        # manifest covering a folder the UI no longer shows, and moving one
        # onto a workspace whose paths are rebased would leave the new folder
        # untracked by the manifest. Guards and mutation run under
        # stage_boundary_lock so a stage claim on either side cannot commit
        # between check and write.
        with stage_boundary_lock():
            if has_local_workspace(db, ws_id):
                return json_error(
                    "Cannot move folders out of a workspace working locally. Sync or discard the local copy first.",
                    409,
                )
            if target_ws_id and has_local_workspace(db, target_ws_id):
                return json_error(
                    "Cannot move folders into a workspace working locally. Sync or discard the local copy first.",
                    409,
                )

            descendant_root_ids_by_folder, guard_error = (
                _move_folders_local_copy_guard(db, ws_id, folder_ids)
            )
            if guard_error is not None:
                return json_error(guard_error, 409)

            # Validate source workspace and folder ownership before creating a
            # new workspace to avoid orphans if the move would fail.
            if new_ws_name:
                move_error = _new_workspace_move_error(db, ws_id, folder_ids)
                if move_error is not None:
                    return json_error(move_error)
                try:
                    with db.transaction():
                        target_ws_id = db.create_workspace(new_ws_name)
                except Exception as e:  # broad: creation failures are answered with the reason
                    log.warning("Workspace creation for folder move failed", exc_info=True)
                    return json_error(f"Failed to create workspace: {e}")

            # Given in the body, or created just above.
            target_ws_id = cast(int, target_ws_id)
            try:
                result = workspace_folders.move_folders_to_workspace(db, ws_id, target_ws_id, folder_ids)
                result["target_workspace_id"] = target_ws_id
                # Transfer the rebased descendant rows the subtree walk missed
                # so the target workspace can reach the shared local session
                # through its new ancestor root and the source no longer keeps
                # a hidden link to it.
                swept = False
                for descendant_ids in descendant_root_ids_by_folder.values():
                    for descendant_id in descendant_ids:
                        mapped_ids = db.workspace_folders.local_session_folder_ids(descendant_id)
                        db.photo_visibility.revoke_for_folders(ws_id, mapped_ids)
                        db.workspace_folders.transfer_exact(
                            ws_id, target_ws_id, mapped_ids,
                        )
                        if mapped_ids:
                            swept = True
                if swept:
                    db.commit()
                # Moving folders changes membership on both source and target
                # workspaces, so any cached missing-originals payloads for either
                # side would go stale.
                invalidate_missing_originals()
                return jsonify(result)
            except ValueError as e:
                return json_error(str(e))

    @blueprint.route("/api/workspaces/active/config")
    def api_workspace_config() -> ResponseReturnValue:
        """Get the active workspace's config overrides."""
        db = get_db()
        ws = db.workspaces.get(db.active_workspace_id)
        if not ws:
            return jsonify({})
        overrides = {}
        if ws["config_overrides"]:
            try:
                overrides = json.loads(ws["config_overrides"]) if isinstance(ws["config_overrides"], str) else ws["config_overrides"]
            except (TypeError, ValueError):
                log.warning("Workspace %s has unreadable config overrides", ws["id"], exc_info=True)
        return jsonify(overrides)

    @blueprint.route("/api/workspaces/active/config", methods=["POST"])
    def api_set_workspace_config() -> ResponseReturnValue:
        """Set config overrides for the active workspace."""
        db = get_db()
        body = request.get_json(silent=True) or {}
        # Only allow workspace-overridable keys
        allowed = {"classification_threshold", "grouping_window_seconds", "similarity_threshold", "detector_confidence", "review_min_confidence"}
        import math

        import config_schema as schema

        # ``v`` is the request's JSON value for ``k``.
        def _invalid(k: str, v: Any) -> str | None:
            """Why ``v`` can't be stored for ``k``, or None when it can.

            review_min_confidence is Pipeline Review's confidence slider,
            kept only as a workspace override, so it has no schema entry;
            the slider posts a percentage.
            """
            if k == "review_min_confidence":
                if (
                    isinstance(v, bool) or not isinstance(v, int | float)
                    or not math.isfinite(v) or not 0 <= v <= 100
                ):
                    return "review_min_confidence must be a number from 0 to 100"
                return None
            try:
                schema.validate_value(k, v)
            except schema.ValidationError as e:
                return f"invalid value for {k}: {e}"
            return None

        # Share the schema-driven settings write lock so an autosave in the
        # All-settings region can't race with a curated workspace-form save
        # and silently drop a recent override.
        with settings_write_lock:
            ws = db.workspaces.get(db.active_workspace_id)
            existing = {}
            if ws and ws["config_overrides"]:
                try:
                    existing = json.loads(ws["config_overrides"]) if isinstance(ws["config_overrides"], str) else ws["config_overrides"]
                except (TypeError, ValueError):
                    log.warning(
                        "Workspace %s has unreadable config overrides; this save replaces them",
                        ws["id"], exc_info=True,
                    )
            if not isinstance(existing, dict):
                existing = {}
            # A value such as "abc" or {} is invalid for the setting, so new
            # writes are refused. Pipeline Review posts the whole
            # override object back with only its slider changed, so a value
            # equal to what is already stored is not a new write: refusing
            # it would block the slider behind an invalid value stored
            # without this check (readers fall back past it, see
            # ``config_schema.repair_types``).
            updates = {}
            for k, v in body.items():
                if k not in allowed:
                    continue
                if v is not None and v != existing.get(k):
                    error = _invalid(k, v)
                    if error is not None:
                        return json_error(error)
                    if k != "review_min_confidence":
                        v = schema.validate_value(k, v)
                updates[k] = v
            for k, v in updates.items():
                if v is None:
                    existing.pop(k, None)
                else:
                    existing[k] = v
            with db.transaction():
                db.workspaces.update(db.require_workspace_id(), config_overrides=existing if existing else None)
        return jsonify({"ok": True, "overrides": existing})

    @blueprint.route("/api/workspaces/active/subject-types", methods=["GET"])
    def api_get_active_subject_types() -> ResponseReturnValue:
        """Return the active workspace's effective subject_types — global
        defaults merged with workspace overrides. The workspace settings UI
        needs this rather than just the override JSON, so checkboxes render
        the actual current state when the user has only customized at the
        global config layer."""
        db = get_db()
        types = sorted(db.get_subject_types())
        return jsonify({"types": types})

    @blueprint.route("/api/workspaces/<int:ws_id>/subject-types", methods=["PUT"])
    def api_set_subject_types(ws_id: int) -> ResponseReturnValue:
        """Set the subject_types config override for a workspace.

        Unknown type values are dropped (logged). An empty list is allowed
        (logged warning) and effectively disables the 'identified' filter.
        """
        from db import KEYWORD_TYPES
        db = get_db()
        body = request.get_json(silent=True) or {}
        raw_types = body.get("types")
        if not isinstance(raw_types, list):
            return json_error("types must be a list")
        # Guard the membership test against non-string entries (e.g. nested
        # lists or objects). `x in frozenset` raises TypeError on unhashable
        # input — that would 500 the request instead of dropping the bad
        # element per the documented "unknown values are dropped" contract.
        cleaned = [t for t in raw_types if isinstance(t, str) and t in KEYWORD_TYPES]
        dropped = [t for t in raw_types if not isinstance(t, str) or t not in KEYWORD_TYPES]
        if dropped:
            log.warning(
                "subject-types: dropped unknown values %s for ws=%s",
                dropped, ws_id,
            )
        if not cleaned:
            log.warning("subject-types: empty list set for workspace %s", ws_id)
        # Share the schema-driven settings write lock so a concurrent
        # autosave on the same workspace can't read this same overrides
        # snapshot and overwrite our subject_types change with stale data.
        with settings_write_lock:
            ws = db.workspaces.get(ws_id)
            if not ws:
                return json_error("workspace not found", 404)
            existing = {}
            if ws["config_overrides"]:
                try:
                    existing = json.loads(ws["config_overrides"]) if isinstance(ws["config_overrides"], str) else ws["config_overrides"]
                except (TypeError, ValueError):
                    log.warning(
                        "Workspace %s has unreadable config overrides; this save replaces them",
                        ws_id, exc_info=True,
                    )
                    existing = {}
            # `config_overrides` is JSON, so a previous PUT /api/workspaces/<id>
            # could have stored a list/string/number. Coerce to {} before key
            # assignment to keep this endpoint from 500-ing on malformed state.
            if not isinstance(existing, dict):
                existing = {}
            existing["subject_types"] = cleaned
            with db.transaction():
                db.workspaces.update(ws_id, config_overrides=existing)
        return jsonify({"types": cleaned})

    def _new_images_walk_fns(db: Database, ws_id: int, *, requested: bool) -> tuple[Callable[..., JsonDict], Callable[..., Callable[..., None]], Callable[[], bool]]:
        """Return ``(compute, on_spawn, spawned)`` for a transparent background
        new-images walk, shared by the navbar probe and the snapshot POST.

        ``requested`` is True when the user asked for this walk (the banner's
        snapshot click, "Check again"); otherwise it is the navbar's own
        periodic probe, recorded as a system job.

        ``spawned()`` reports whether the most recent ``kickoff_compute`` that
        received this ``on_spawn`` actually started a worker. Only that
        request should block briefly for a result: while a multi-minute walk
        over a NAS is in flight, a follow-up poll (the client re-polls every
        3s) that sat out the full grace period too would log hundreds of
        "slow request" warnings per walk and tie up a Flask worker per tab
        for nothing — the answer is always ``pending``.

        The walk always runs with ``sample_limit=None`` so the cached result
        carries the complete list of new-file paths. That is what lets a
        banner click turn straight into a snapshot of exactly the files the
        banner advertised, instead of forcing a second multi-minute re-walk
        of the whole library. Memory cost is one path string per *new* file,
        which is small even for a full re-import.

        ``on_spawn`` surfaces the walk as a recorded job in the bottom
        panel and mirrors its progress into ``new_images_walk_progress``
        so pending API responses can report live totals.
        """
        db_path = db._db_path
        # Shared holder for the cache worker's exception (if any), read by
        # the recorded job's work_fn after the cache event fires. Without
        # this, a walk that raises (e.g. unreadable volume, DB error) would
        # still mark the job ``completed`` while ``/api/.../new-images``
        # returns the error from ``get_recent_error`` — contradictory state
        # in the bottom panel.
        walk_error = {"exc": None}
        walk_result = {"result": None}
        spawn_state = {"spawned": False}

        walk_job: dict[str, str] = {}
        def checkpoint() -> None:
            get_runner().wait_for_background_io(walk_job.get("id"))
        def should_yield() -> bool:
            runner = get_runner()
            if runner.cancellation_requested(walk_job.get("id")):
                raise RuntimeError("Background work cancelled")
            # Unwind the root walk before waiting. Parking its heartbeat
            # would make the stall watchdog mark a healthy drive offline.
            return runner.storage_transfer_active() or runner.pause_requested(walk_job.get("id"))
        compute = _new_images_walk_compute(db_path, ws_id, walk_result, walk_error, checkpoint, should_yield, requested)

        # Surface the walk as a recorded job so the user can see it in the
        # bottom panel rather than wondering why their workspace is silent.
        # ``on_spawn`` only fires when this kickoff actually starts a new
        # worker (cache truly cold) — cache hits and reuse of an in-flight
        # walk skip job creation, so navbar polls don't clutter the list.
        ws_row = db.workspaces.get(ws_id)
        ws_name = ws_row["name"] if ws_row else f"workspace #{ws_id}"
        runner = get_runner()

        def on_spawn(spawn_event: threading.Event) -> Callable[..., None]:
            spawn_state["spawned"] = True
            progress_state = {"checked": 0, "found": 0}
            new_images_walk_progress[(db_path, ws_id)] = progress_state

            def job_work_fn(job: JobDict) -> JsonDict:
                # Mirror the cache worker's lifecycle. ``spawn_event`` fires
                # in the worker's finally clause, so we wake when the walk
                # ends regardless of success or failure. Final totals come
                # from progress_state, which the cache worker populated via
                # progress_callback. If the walk raised, re-raise the same
                # exception so JobRunner marks the job ``failed`` with the
                # original message — keeping the bottom panel and the
                # ``/api/.../new-images`` payload in agreement.
                spawn_event.wait()
                if walk_error["exc"] is not None:
                    raise walk_error["exc"]
                result = walk_result["result"] or {}
                return _new_images_walk_job_payload(progress_state, result)

            job_id = runner.start(
                "new_images_walk",
                job_work_fn,
                ephemeral=False,
                counts_for_badge=True,
                workspace_id=ws_id,
                config={"workspace_name": ws_name},
                lineage=None if requested else JobLineage.system(
                    "Regular check of your workspace folders for photos not "
                    "yet in Vireo"
                ),
            )
            walk_job["id"] = job_id

            return _new_images_walk_progress_callback(runner, job_id, progress_state)

        return compute, on_spawn, (lambda: spawn_state["spawned"])

    def _new_images_walk_progress_fields(db_path: str, ws_id: int) -> JsonDict:
        """Live totals of the current/most recent walk for pending payloads."""
        progress = new_images_walk_progress.get((db_path, ws_id)) or {}
        return {
            "files_checked": progress.get("checked", 0),
            "new_count_so_far": progress.get("found", 0),
        }

    def _new_images_walk_blocked_by_move() -> bool:
        """True while a storage move owns the source/archive filesystem.

        The navbar probe is automatic and can otherwise start a whole-library
        walk seconds after a move begins.  On SMB/NAS libraries that doubles
        metadata/read pressure at exactly the point rsync is building its
        file list.  Return a deferred pending response instead; the existing
        client poll starts the walk after the move reaches a terminal state.
        """
        return get_runner().storage_transfer_active()

    def _new_images_deferred_reason(*, manual: bool = False) -> str | None:
        if _new_images_walk_blocked_by_move():
            return "storage_move_active"
        if manual:
            return None
        for job in get_runner().list_jobs():
            if (job.get("status") in ("running", "pausing", "paused", "queued")
                    and job.get("type") in MISSING_ORIGINALS_HEAVY_JOB_TYPES - {"new_images_walk"}):
                return "foreground_job_active"
        return None

    @blueprint.route("/api/workspaces/active/new-images")
    def api_workspace_new_images() -> ResponseReturnValue:
        db = get_db()
        ws_id = db.active_workspace_id
        if ws_id is None:
            return jsonify({"workspace_id": None, "new_count": 0, "per_root": [], "sample": []})

        def response_payload(result: JsonDict) -> JsonDict:
            """Return a small client payload while keeping full paths in cache."""
            payload = dict(result)
            payload["workspace_id"] = ws_id
            sample = payload.get("sample") or []
            payload["sample"] = sample[:5]
            payload.pop("sample_complete", None)
            return payload

        # The "Check again" button's follow-up GET carries this marker so
        # the deferral that hides automatic polls behind foreground work
        # doesn't also swallow a click the user just made. Without it, a
        # recheck during a long pipeline would leave the button stuck on
        # "Checking..." for the remainder of the job.
        manual_recheck = request.args.get("manual_recheck", "").lower() in ("1", "true", "yes")

        cache = db._new_images_cache
        db_path = db._db_path
        cached = cache.get(db_path, ws_id)
        if cached is not None:
            return jsonify(response_payload(cached))

        # If a recent compute failed and we're still inside the backoff
        # window, surface the error instead of kicking off another walk.
        # Without this, the navbar's pending re-poll keeps hammering a
        # broken volume / DB and the UI is stuck "checking" forever.
        recent_err = cache.get_recent_error(db_path, ws_id)
        if recent_err is not None:
            return jsonify({
                "workspace_id": ws_id,
                "new_count": None,
                "per_root": [],
                "sample": [],
                "error": recent_err,
            })

        deferred_reason = _new_images_deferred_reason(manual=manual_recheck)
        if deferred_reason and not cache.has_inflight(db_path, ws_id):
            return jsonify({
                "workspace_id": ws_id,
                "new_count": None,
                "per_root": [],
                "sample": [],
                "pending": True,
                "deferred_reason": deferred_reason,
            })

        # Cache cold: run the filesystem walk in a background thread so the
        # navbar's poll doesn't tie up a Flask worker for seconds while
        # os.walk grinds through a large library. Wait briefly so small
        # libraries (and the test suite's tmp_path filesystems) still
        # observe a real count synchronously; longer walks return
        # ``pending: true`` and the front-end re-polls.
        compute, on_spawn, spawned = _new_images_walk_fns(
            db, ws_id, requested=manual_recheck,
        )
        event = cache.kickoff_compute(
            db_path, ws_id, compute, on_spawn=on_spawn,
            can_start=lambda: _new_images_deferred_reason(manual=manual_recheck) is None,
        )
        if spawned() and event.wait(timeout=_NEW_IMAGES_SYNC_WAIT_SECS):
            cached = cache.get(db_path, ws_id)
            if cached is not None:
                return jsonify(response_payload(cached))
            # Compute finished but produced no cached entry — it must have
            # raised. Surface the error captured by the worker.
            recent_err = cache.get_recent_error(db_path, ws_id)
            if recent_err is not None:
                return jsonify({
                    "workspace_id": ws_id,
                    "new_count": None,
                    "per_root": [],
                    "sample": [],
                    "error": recent_err,
                })

        return jsonify({
            "workspace_id": ws_id,
            "new_count": None,
            "per_root": [],
            "sample": [],
            "pending": True,
            **_new_images_walk_progress_fields(db_path, ws_id),
        })

    @blueprint.route("/api/workspaces/active/new-images/recheck", methods=["POST"])
    def api_workspace_new_images_recheck() -> ResponseReturnValue:
        """User-initiated "Check again" from the offline banner.

        The automatic path already recovers on its own — a result that
        skipped an offline root is cached for only 30s and the reachability
        gate re-probes on the same cadence — but the user cannot see either
        timer. Someone who just remounted the share and is looking at a
        banner saying their folders are offline needs a way to say "look
        now". Drop the cached walk (and its error backoff) for this
        workspace plus every cached volume verdict; the client's follow-up
        poll then starts a genuinely fresh walk.
        """
        import dir_listing_cache
        import new_images
        import volume_reachability

        db = get_db()
        ws_id = db.active_workspace_id
        if ws_id is None:
            return jsonify({"workspace_id": None, "rechecked": False})
        volume_reachability.invalidate_caches()
        # "Look now" means read every folder again, not trust the listings
        # the automatic checks remembered.
        dir_listing_cache.get_shared().clear()
        # An offline answer can also come from the walk-side watchdog rather
        # than a volume probe, and that registry is separate: without this a
        # root whose walk wedged would be reported offline again without the
        # remounted share ever being touched.
        new_images.forget_stalled_walks()
        db.invalidate_new_images_cache_for_workspace(ws_id)
        return jsonify({"workspace_id": ws_id, "rechecked": True})

    @blueprint.route("/api/workspaces/active/new-images/snapshot", methods=["POST"])
    def api_workspace_new_images_snapshot_create() -> ResponseReturnValue:
        db = get_db()
        ws_id = db.active_workspace_id
        if ws_id is None:
            return jsonify({"error": "no active workspace"}), 400
        cache = db._new_images_cache
        db_path = db._db_path

        def create_snapshot_from_result(result: JsonDict) -> Response:
            file_paths = list(result.get("sample") or [])
            with db.transaction():
                snap_id = db.workspaces.create_new_images_snapshot(file_paths)
            folders = sorted({os.path.dirname(p) for p in file_paths})
            return jsonify({
                "snapshot_id": snap_id,
                "file_count": len(file_paths),
                "folders": folders,
            })

        # Trust a live cached walk. The banner count the user just clicked
        # came from exactly this cache entry (walks always run with
        # ``sample_limit=None``), so snapshotting it means the pipeline
        # covers precisely the set the banner advertised — and the click
        # resolves instantly instead of forcing a multi-minute re-walk of
        # the whole library. Files that land on disk after that walk are
        # simply picked up by a later probe and the banner reappears:
        # self-healing, and honest about what was processed. Scans and
        # imports invalidate this cache, so a stale entry can't survive the
        # very actions that consume new images.
        cached = cache.get(db_path, ws_id)
        if cached is not None and cached.get("sample_complete"):
            return create_snapshot_from_result(cached)

        recent_err = cache.get_recent_error(db_path, ws_id)
        if recent_err is not None:
            return jsonify({"error": recent_err}), 500

        if _new_images_walk_blocked_by_move():
            return jsonify({
                "pending": True,
                "deferred_reason": "storage_move_active",
                **_new_images_walk_progress_fields(db_path, ws_id),
            }), 202

        # Cache cold (e.g. a scan just invalidated it): kick off — or
        # coalesce onto — a background walk. ``kickoff_compute`` reuses an
        # in-flight walk for the current generation, so repeated clicks and
        # poll loops can never stack walks or restart one mid-flight.
        # ``on_spawn`` registers the same recorded bottom-panel job the
        # navbar probe gets, so a click-triggered walk is just as visible.
        compute, on_spawn, spawned = _new_images_walk_fns(db, ws_id, requested=True)
        event = cache.kickoff_compute(
            db_path, ws_id, compute, on_spawn=on_spawn,
            can_start=lambda: _new_images_deferred_reason(manual=True) is None,
        )
        if spawned() and event.wait(timeout=_NEW_IMAGES_SYNC_WAIT_SECS):
            cached = cache.get(db_path, ws_id)
            if cached is not None and cached.get("sample_complete"):
                return create_snapshot_from_result(cached)
            recent_err = cache.get_recent_error(db_path, ws_id)
            if recent_err is not None:
                return jsonify({"error": recent_err}), 500

        # Still walking. Report live progress so the client can show
        # "N files checked, M new so far" instead of an opaque spinner.
        return jsonify({
            "pending": True,
            **_new_images_walk_progress_fields(db_path, ws_id),
        }), 202

    @blueprint.route(
        "/api/workspaces/active/new-images/snapshot/<int:snapshot_id>",
        methods=["GET"],
    )
    def api_workspace_new_images_snapshot_get(snapshot_id: int) -> ResponseReturnValue:
        db = get_db()
        if db.active_workspace_id is None:
            abort(404)
        snap = db.workspaces.get_new_images_snapshot(snapshot_id)
        if snap is None:
            abort(404)
        from new_images import snapshot_folder_counts

        paths = snap["file_paths"]
        folder_counts = snapshot_folder_counts(paths)
        files_sample = paths[:5]
        return jsonify({
            "file_count": snap["file_count"],
            "folder_paths": sorted(folder_counts),
            "folder_counts": folder_counts,
            "files_sample": files_sample,
        })


    @blueprint.route("/api/workspace/classification-inventory")
    def api_workspace_classification_inventory() -> ResponseReturnValue:
        """Per-(model × label-set) classification coverage for the active workspace.

        Builds a cross-product of downloaded or previously used classifier
        models × label sets on disk, merges in counts from `classifier_runs`, identifies
        stale rows (predictions whose fingerprint no longer matches any
        label file) and legacy rows (predictions from a model not in the
        current registry), and returns a structured payload for the
        dashboard inventory panel. See
        ``docs/plans/2026-05-06-classification-inventory-design.md``.
        """
        import config as cfg
        from models import get_models

        db = get_db()
        ws_id = db.active_workspace_id
        if not ws_id:
            return json_error("No active workspace", status=400)
        ws = db.workspaces.get(ws_id)
        min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")

        db_inv = stage_counts.get_classification_inventory(db, ws_id, min_conf=min_conf)
        total_dets = db_inv["total_real_detections"]
        db_pairs = {
            (p["classifier_model"], p["labels_fingerprint"]): p
            for p in db_inv["pairs"]
        }

        label_sets, unusable_label_sets = _inventory_label_sets()

        # Keep the full registry for identifying legacy and stale results.
        # Custom models without an explicit model_type default to bioclip
        # (same as classify/pipeline).
        all_models = [
            m for m in get_models()
            if m.get("model_type", "bioclip") in ("bioclip", "timm")
        ]

        models_out = []
        seen_keys = set()  # (model_name, fingerprint) we've placed in models_out
        used_model_names = {model_name for model_name, _fp in db_pairs}

        for m in all_models:
            model_name = m.get("name") or m.get("id")
            # Uninstalled models with no history in this workspace are not
            # pending work and should not inflate inventory coverage totals.
            if not m.get("downloaded") and model_name not in used_model_names:
                continue
            models_out.append(_inventory_model_entry(
                m, model_name, label_sets, db_pairs, total_dets, seen_keys,
            ))

        registry_names = {m.get("name") or m.get("id") for m in all_models}
        models_out.extend(_inventory_legacy_models(
            db_pairs, registry_names, total_dets, seen_keys,
        ))
        stale = _inventory_stale(db, db_pairs, registry_names, label_sets)

        # Grand total: classified across all rows (including stale/legacy);
        # pending across the current cross-product only (forward-looking work).
        grand_classified_all = sum(
            p.get("classified_dets", 0) for p in db_inv["pairs"]
        )
        grand_pending = sum(
            pp["pending_dets"] for m in models_out
            for pp in m["pairs"] if not m["legacy"]
        )
        denom = grand_classified_all + grand_pending
        grand_coverage = (
            round(100.0 * grand_classified_all / denom, 1) if denom > 0 else 0.0
        )

        return jsonify({
            "workspace_id": ws_id,
            "workspace_name": ws["name"] if ws else None,
            "min_conf": min_conf,
            "total_real_detections": total_dets,
            "total_photos": db.photos.count(),
            "models": models_out,
            "stale": stale,
            # Saved sets that produce no usable prompt at all, so they have
            # no inventory row of their own. Named rather than dropped in
            # silence (CORE_PHILOSOPHY: no black boxes).
            "unusable_label_sets": unusable_label_sets,
            "grand_total": {
                "classified_dets": grand_classified_all,
                "pending_dets": grand_pending,
                "coverage_pct": grand_coverage,
                "total_predictions_rows": db_inv["total_predictions_rows"],
            },
        })

    return blueprint
