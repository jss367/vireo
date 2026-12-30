"""Storage: the Storage page's disk-usage report and cache housekeeping.

``/api/storage`` measures every Vireo-managed location (catalog, generated
caches, working copies, offline originals, masks, models, Hugging Face cache)
and the volumes backing them. The ``/api/storage/*`` routes list, delete and
clear regenerable cache files, reclaim SAM mask variants and stale masks, and
open a storage folder in the platform file browser.
"""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from typing import TYPE_CHECKING

from app_paths import media_root
from db import Database
from disk_usage import directory_bytes
from flask import Blueprint, jsonify, request
from proc import no_window_kwargs
from services import subject_masks, workspace_config
from web.app_hooks import check_search_lane, claim_search_lane
from web.background_jobs import make_background_job
from web.operations import cache_action
from working_copy_cache import working_copy_stats

if TYPE_CHECKING:
    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.service_types import ErrorResponse, JobDict, JsonDict, JsonError
    from services.trash import TrashService
    from web.background_jobs import JobLaunch
    from web.web_types import AppConfig, GetDb, GetRunner

log = logging.getLogger(__name__)


class _RecentMeasurement[T]:
    """Share a completed filesystem scan across page visits to this app.

    A measurement is reused for five minutes, and only while ``fingerprint``
    (when given) returns what it returned when the measurement was taken. A
    change made outside the Storage page, such as removing a model in
    Settings, therefore shows on the next visit instead of five minutes later.
    """

    def __init__(self, fingerprint: Callable[[], object] | None = None) -> None:
        self._lock = threading.Lock()
        self._result: tuple[T, float] | None = None
        self._expires = 0.0
        self._fingerprint = fingerprint
        self._measured_state: object = None

    def invalidate(self) -> None:
        with self._lock:
            self._result = None

    def _state(self) -> object:
        return self._fingerprint() if self._fingerprint is not None else None

    def read(self, measure: Callable[[], T], *, allow_recent: bool) -> tuple[T, float]:
        with self._lock:
            state = self._state()
            if (allow_recent and self._result is not None and time.monotonic() < self._expires
                    and state == self._measured_state):
                return self._result
            self._result = None
            self._measured_state = state
            self._result = measure(), time.time()
            self._expires = time.monotonic() + 300
            return self._result


def _model_storage_fingerprint() -> object:
    """Folder state of the downloaded models and the Hugging Face cache.

    The Storage overview reports both, and Settings installs and removes
    models without visiting Storage.
    """
    from models import DEFAULT_MODELS_DIR
    from services.storage_paths import huggingface_cache_dir, tree_fingerprint

    return (tree_fingerprint(DEFAULT_MODELS_DIR), tree_fingerprint(huggingface_cache_dir()))


def _assemble_storage_locations(
    *, db_path: str, storage_root: str, thumb_root: str, emb_dir: str, models_dir: str, hf_cache: str,
    emb_size: int, models_size: int, hf_size: int, other_entries: list[JsonDict],
    is_within: Callable[[str, str], bool],
) -> list[tuple[str, str, str]]:
    """Named locations for /api/storage, with the storage_root label and the
    thumbnail entry adjusted for split cache/data layouts (fresh installs).
    Advertising storage_root as "containing thumbnails" when they live in a
    separate cache root would be a user-visible untruth, and omitting the
    cache root would hide its free-space warnings and Open folder affordance.
    """
    from services.storage_paths import location_id as managed_location_id

    locations = [("catalog", "Catalog and masks", os.path.dirname(db_path))]
    if is_within(thumb_root, storage_root):
        locations.append((
            "generated",
            "Thumbnails, previews, working copies, and offline originals",
            storage_root,
        ))
    else:
        locations.append((
            "generated", "Previews, working copies, and offline originals",
            storage_root,
        ))
        locations.append(("thumbnails", "Thumbnails", thumb_root))
    if emb_size:
        locations.append(("embeddings", "Label embeddings", emb_dir))
    if models_size:
        locations.append(("models", "Downloaded models", models_dir))
    if hf_size:
        locations.append(("hf_cache", "Hugging Face cache", hf_cache))
    for entry in other_entries:
        path = entry["path"] if os.path.isdir(entry["path"]) else os.path.dirname(entry["path"])
        if not any(is_within(path, existing) for _id, _label, existing in locations):
            locations.append((managed_location_id(path), "Additional managed storage", path))
    return locations


def _volume_for_path(path: str) -> JsonDict:
    """Mounted volume (name, mount path, free and total bytes) holding ``path``."""
    usage_path = os.path.realpath(path)
    while not os.path.exists(usage_path):
        parent = os.path.dirname(usage_path)
        if parent == usage_path:
            break
        usage_path = parent
    try:
        usage = shutil.disk_usage(usage_path)
        free_bytes = usage.free
        capacity_bytes = usage.total
    except OSError:
        free_bytes = None
        capacity_bytes = None

    mount_path = usage_path
    while not os.path.ismount(mount_path):
        parent = os.path.dirname(mount_path)
        if parent == mount_path:
            break
        mount_path = parent
    if sys.platform.startswith("win"):
        name = os.path.splitdrive(mount_path)[0] or mount_path
    elif mount_path == os.path.sep:
        name = "System volume"
    else:
        name = os.path.basename(mount_path.rstrip(os.path.sep)) or mount_path
    return {
        "name": name,
        "mount_path": mount_path,
        "free": free_bytes,
        "capacity": capacity_bytes,
    }


def create_storage_blueprint(
    get_db: GetDb, json_error: JsonError, db_path: str, config: AppConfig, *,
    get_runner: GetRunner, trash: TrashService,
) -> Blueprint:
    """Build the storage blueprint.

    ``config`` is the Flask app's config mapping (``THUMB_CACHE_DIR``,
    ``CARD_CLEANUP_DIR``, ``COMPUTATION_CACHE_DIR``), read when a request runs
    rather than when the app is built.
    """
    blueprint = Blueprint("storage", __name__)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    overview: _RecentMeasurement[JsonDict] = _RecentMeasurement(_model_storage_fingerprint)
    retained_files: _RecentMeasurement[list[JsonDict]] = _RecentMeasurement()

    def _retained_config() -> JsonDict:
        import config as cfg
        return {**cfg.load(), "THUMB_CACHE_DIR": config["THUMB_CACHE_DIR"],
                "COMPUTATION_CACHE_DIR": config["COMPUTATION_CACHE_DIR"]}

    def retained_progress(ctx: JobLaunch, job: JobDict, phase: str = "Checking retained generated files") -> Callable[[int, int, str], None]:
        last = 0.0

        def progress(current: int, total: int, path: str) -> None:
            nonlocal last
            now = time.monotonic()
            if 0 < current < total and now - last < 0.25:
                return
            last = now
            ctx.runner.push_event(job["id"], "progress", {
                "current": current, "total": total,
                "current_file": os.path.basename(path), "phase": phase,
            })
        return progress

    @blueprint.route("/api/storage/retention", methods=["POST"])
    @background_job
    def api_storage_retention(ctx: JobLaunch) -> ResponseReturnValue:
        import config as cfg
        import config_schema as schema
        from services.retained_cache import cleanup, source_verifier

        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("Expected a JSON object")
        keys = ("retained_cache_max_mb", "retained_cache_max_age_days", "grouping_history_max_mb")
        try:
            values = {key: schema.validate_value(key, body.get(key)) for key in keys}
        except schema.ValidationError as exc:
            return json_error(str(exc))
        with cfg.settings_write_lock:
            raw = cfg.read_raw_config_file()
            raw.update(values)
            cfg.save(raw)
        settings = _retained_config()

        def work(job: JobDict) -> JsonDict:
            with ctx.thread_db() as db:
                result = cleanup(settings, db.storage.source_folder_paths(),
                                 source_is_readable=source_verifier(
                                     db, settings, lambda: ctx.check_cancelled(job),
                                     read_checkpoint=lambda: ctx.checkpoint(job)),
                                 checkpoint=lambda: ctx.checkpoint(job), progress=retained_progress(ctx, job))
                ctx.checkpoint(job)
                with db.transaction(immediate=True):
                    retired = db.prune_edit_history()
                ctx.runner.push_event(job["id"], "progress", {
                    "phase": "Pruning edit history", "current": 1, "total": 1, "current_file": "",
                })
                for key, count in retired.items():
                    result[key] = result.get(key, 0) + count
                return result
        return ctx.start("retained-cache-maintenance", work, config=values)

    @blueprint.route("/api/storage/retained")
    def api_storage_retained() -> ResponseReturnValue:
        from services.retained_cache import summary
        settings = _retained_config()
        caches, _ = retained_files.read(lambda: summary(settings), allow_recent=_allow_recent_measurement())
        return jsonify({
            "caches": caches,
            "grouping_history": get_db().storage.grouping_history(),
            "maintenance": get_db().storage.latest_maintenance(),
            "policy": {key: settings[key] for key in (
                "retained_cache_max_mb", "retained_cache_max_age_days", "grouping_history_max_mb",
            )},
        })

    @blueprint.route("/api/storage/retained/clear", methods=["POST"])
    @background_job
    def api_storage_retained_clear(ctx: JobLaunch) -> ResponseReturnValue:
        from services.retained_cache import FAMILIES, PRESERVED_FAMILIES, cleanup
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("Expected a JSON object")
        family = body.get("type")
        if not isinstance(family, str) or (family not in FAMILIES and family != "grouping-history"):
            return json_error("Unknown retained cache type")
        if family in PRESERVED_FAMILIES:
            return json_error("External editor files may contain unique edits. Save a separate copy before removing them manually.")
        if family == "grouping-history" and body.get("confirm_history_loss") is not True:
            return json_error("Confirm that grouping undo and redo snapshots will be removed")
        settings = _retained_config()

        def work(job: JobDict) -> JsonDict:
            with ctx.thread_db() as db:
                if family == "grouping-history":
                    db.begin_immediate()
                    with db.transaction():
                        ids = db.storage.grouping_payload_ids()
                        for edit_id in ids:
                            ctx.checkpoint(job)
                            db.edit_history.retire_stale_grouping_entry(edit_id)
                    return {"deleted": len(ids), "summary":
                            f"Removed {len(ids)} grouping undo and redo snapshots; photo edits were retained."}

                result = cleanup(settings, db.storage.source_folder_paths(), family=family,
                                 clear=True, checkpoint=lambda: ctx.checkpoint(job), progress=retained_progress(ctx, job))
                return result

        return ctx.start("retained-cache-cleanup", work, config={"cache_type": family},
                         pausable=False if family == "grouping-history" else None)

    def _storage_masks_data(db: Database) -> JsonDict:
        """Build the shared mask-storage payload once per storage refresh."""
        import config as cfg

        min_detector_conf = workspace_config.catalog_detector_confidence(
            db, cfg.load()
        )
        variants = db.masks_features.variants_summary()
        stale_count = db.masks_features.count_stale(detector_confidence=min_detector_conf)
        return {
            "variants": variants,
            "total_bytes": sum(v["bytes"] for v in variants),
            "stale_count": stale_count,
            # Masks a schema migration stopped trusting and kept, per
            # migration and reason, until Process proves or replaces them.
            "set_aside": db.masks_features.count_set_aside(),
            "path": os.path.join(os.path.dirname(db_path), "masks"),
        }

    def _allow_recent_measurement() -> bool:
        return request.headers.get("X-Vireo-Storage-Visit") == "1"

    @blueprint.route("/api/storage")
    def api_storage() -> ResponseReturnValue:
        import config as cfg
        from media_budget import raw_limit, shared_limit
        from working_copy_cache import working_copy_quota_bytes

        claim_search_lane(get_db())
        check_search_lane()
        report, measured_at = overview.read(measure_storage, allow_recent=_allow_recent_measurement())
        working = {**report["working_copies"], "quota_bytes": working_copy_quota_bytes()}
        settings = cfg.load()
        shared = {
            "quota_bytes": shared_limit(settings),
            "raw_limit_bytes": raw_limit(settings),
            "raw_bytes": directory_bytes(os.path.join(media_root(config["THUMB_CACHE_DIR"]), "raw-cache")),
        }
        return jsonify({**report, "working_copies": working, "photo_cache": shared, "measured_at": measured_at})

    def measure_storage() -> JsonDict:
        """Comprehensive storage info for the storage management panel."""
        from classifier import CACHE_DIR as EMB_CACHE_DIR
        from models import DEFAULT_MODELS_DIR
        from services.storage_paths import auxiliary_paths as owned_auxiliary_paths
        from services.storage_paths import cache_directory_usage
        from storage_breakdown import group_auxiliary_storage

        tree_sizes: dict[str, int] = {}

        def cache_stats(path: str, *, include_paired: bool = False) -> JsonDict:
            count, size, tree_size = cache_directory_usage(path, include_paired, checkpoint=check_search_lane)
            tree_sizes[os.path.abspath(path)] = tree_size
            return {"count": count, "size": size, "path": path}

        db_size = os.path.getsize(db_path) if os.path.exists(db_path) else 0
        thumb = cache_stats(config["THUMB_CACHE_DIR"])
        preview_dir = os.path.join(
            media_root(config["THUMB_CACHE_DIR"]), "previews"
        )
        preview = cache_stats(preview_dir, include_paired=True)
        working = working_copy_stats(
            media_root(config["THUMB_CACHE_DIR"])
        )
        emb = cache_stats(EMB_CACHE_DIR)
        models_size = directory_bytes(DEFAULT_MODELS_DIR, checkpoint=check_search_lane)
        tree_sizes[os.path.abspath(DEFAULT_MODELS_DIR)] = models_size
        db = get_db()
        offline_size = db.caches.offline_original_total_bytes()
        offline_count = db.caches.offline_original_cached_count()
        masks = _storage_masks_data(db)
        masks_size = masks["total_bytes"]
        storage_root = media_root(config["THUMB_CACHE_DIR"])

        # HuggingFace cache — only the Vireo-relevant repos, split per model
        # with whether an install still uses each entry (services.hf_cache).
        from services import hf_cache as hf_cache_service

        hf_inventory = hf_cache_service.inventory()
        hf_cache = hf_inventory["path"]
        hf_size = hf_inventory["size"]
        hf_models = hf_inventory["entries"]

        def _is_within(path: str, root: str) -> bool:
            try:
                return os.path.commonpath(
                    [os.path.abspath(path), os.path.abspath(root)]
                ) == os.path.abspath(root)
            except (OSError, ValueError):
                return False

        named_storage = [
            ("Database", db_path, db_size),
            ("Thumbnails", thumb["path"], thumb["size"]),
            ("Previews", preview["path"], preview["size"]),
            ("Working Copies", working["path"], working["size"]),
            ("Label Embeddings", EMB_CACHE_DIR, emb["size"]),
            ("Models", DEFAULT_MODELS_DIR, models_size),
            ("Offline Originals", os.path.join(storage_root, "offline"), offline_size),
            ("Subject masks", masks["path"], masks_size),
            ("Hugging Face Cache", hf_cache, hf_size),
        ]
        auxiliary_paths = owned_auxiliary_paths(
            db_path, config["THUMB_CACHE_DIR"], config, db,
        )
        other_entries = []
        measured_paths = []
        # Measure each top-level auxiliary path once, then remove the bytes
        # already represented by a named category. This also exposes files
        # nested in cache folders that their flat/DB-backed counters omit.
        for path in sorted(set(map(os.path.abspath, auxiliary_paths)), key=len):
            if any(_is_within(path, parent) for parent in measured_paths):
                continue
            # As with os.walk(storage_root), do not follow directory links
            # into unrelated data or back into an already-counted cache.
            if os.path.islink(path) and os.path.isdir(path):
                continue
            measured_paths.append(path)
            try:
                if os.path.isfile(path):
                    size = os.path.getsize(path)
                else:
                    size = directory_bytes(path, measured=tree_sizes, checkpoint=check_search_lane)
            except OSError:
                continue
            accounted = sum(
                named_size for _name, named_path, named_size in named_storage
                if _is_within(named_path, path)
            )
            remaining = max(0, size - accounted)
            if remaining:
                other_entries.append({"path": path, "size": remaining})
        other_categories = group_auxiliary_storage(other_entries, os.path.abspath(db_path))
        other_size = sum(category["size"] for category in other_categories)
        total = sum(size for _name, _path, size in named_storage) + other_size
        reclaimable = thumb["size"] + preview["size"] + emb["size"]

        raw_locations = _assemble_storage_locations(
            db_path=db_path, storage_root=storage_root,
            thumb_root=os.path.abspath(config["THUMB_CACHE_DIR"]),
            emb_dir=EMB_CACHE_DIR, models_dir=DEFAULT_MODELS_DIR, hf_cache=hf_cache,
            emb_size=emb["size"], models_size=models_size, hf_size=hf_size,
            other_entries=other_entries, is_within=_is_within,
        )

        locations_by_path = {}
        for location_id, label, path in raw_locations:
            normalized = os.path.abspath(path)
            if normalized not in locations_by_path:
                locations_by_path[normalized] = {
                    "id": location_id,
                    "path": normalized,
                    "labels": [],
                    "volume": _volume_for_path(normalized),
                }
            locations_by_path[normalized]["labels"].append(label)
        locations = list(locations_by_path.values())

        volumes_by_mount = {}
        for location in locations:
            volume = location["volume"]
            mount = volume["mount_path"]
            if mount not in volumes_by_mount:
                volumes_by_mount[mount] = dict(volume)
                volumes_by_mount[mount]["location_ids"] = []
            volumes_by_mount[mount]["location_ids"].append(location["id"])

        inventory = list(named_storage)
        inventory.extend((category["name"], item["path"], item["size"])
                         for category in other_categories for item in category["entries"])
        for name, path, size in inventory:
            if not size:
                continue
            volume = _volume_for_path(path)
            drive = volumes_by_mount.setdefault(volume["mount_path"], {**volume, "location_ids": []})
            drive.setdefault("items", []).append({"name": name, "path": path, "size": size})

        return {
            "total": total,
            "reclaimable": reclaimable,
            "storage_root": storage_root,
            "locations": locations,
            "volumes": list(volumes_by_mount.values()),
            "database": {"size": db_size, "path": db_path},
            "thumbnails": thumb,
            "previews": preview,
            "working_copies": working,
            "other": {
                "size": other_size, "path": storage_root,
                "categories": other_categories,
            },
            "embeddings": emb,
            "models": {"size": models_size, "path": DEFAULT_MODELS_DIR},
            "hf_cache": {
                "size": hf_size, "path": hf_cache, "models": hf_models,
                **{key: hf_inventory.get(key, 0) for key in
                   ("unused_size", "installed_size", "retained_size")},
            },
            "offline_originals": {
                "count": offline_count,
                "size": offline_size,
                "path": os.path.join(media_root(config["THUMB_CACHE_DIR"]), "offline"),
            },
            "masks": {"size": masks_size, **masks},
        }

    @blueprint.route("/api/storage/masks")
    def api_storage_masks() -> ResponseReturnValue:
        """Per-variant SAM mask summary (counts, bytes, active counts)
        plus stale-mask count for the storage dashboard."""
        return jsonify(_storage_masks_data(get_db()))

    @blueprint.route("/api/storage/masks/delete-variant", methods=["POST"])
    @cache_action(get_db, "Delete masks for a variant")
    def api_storage_masks_delete_variant(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Delete all photo_masks rows + files for the given variant.
        Returns 400 when the variant is currently active for any photo.
        """
        variant = body.get("variant", "")
        if not variant:
            return json_error("variant required")
        try:
            with db.transaction():
                n = db.masks_features.delete_for_variant(variant)
        except ValueError as e:
            return json_error(str(e), 400)
        log.info("Deleted %d masks for variant %s", n, variant)
        return jsonify({"ok": True, "deleted": n})

    @blueprint.route("/api/storage/masks/delete-inactive", methods=["POST"])
    @cache_action(get_db, "Delete inactive masks")
    def api_storage_masks_delete_inactive(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Delete all non-active variant masks across all photos."""
        with db.transaction():
            n = db.masks_features.delete_inactive()
        log.info("Deleted %d inactive-variant masks", n)
        return jsonify({"ok": True, "deleted": n})

    @blueprint.route("/api/storage/masks/delete-stale", methods=["POST"])
    @cache_action(get_db, "Delete stale masks")
    def api_storage_masks_delete_stale(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Delete masks whose stored prompt no longer matches the current
        primary detection. Skips active variants."""
        import config as cfg

        # Use the same catalog threshold as the stale count above.
        min_detector_conf = workspace_config.catalog_detector_confidence(
            db, cfg.load()
        )
        n = subject_masks.delete_stale_masks(db, detector_confidence=min_detector_conf)
        log.info("Deleted %d stale masks", n)
        # Edit-mask snapshots piggyback on the same sweep: unreferenced,
        # aged-out snapshot files (no current recipe or edit-history entry
        # points at them) are reclaimed alongside stale live masks.
        import local_masks
        # Snapshots live under media_root(THUMB_CACHE_DIR) — the same root the
        # snapshot POST endpoint writes to and every render call site reads
        # from — which is not always dirname(db_path) when create_app is
        # given a custom thumb-dir under a different parent.
        gc = local_masks.gc_edit_masks(
            db, media_root(config["THUMB_CACHE_DIR"])
        )
        if gc["deleted"]:
            log.info(
                "Deleted %d unreferenced edit-mask snapshots", gc["deleted"]
            )
        return jsonify({
            "ok": True, "deleted": n, "snapshots_deleted": gc["deleted"],
        })

    @blueprint.route("/api/storage/files")
    def api_storage_files() -> ResponseReturnValue:
        """List individual files in a cache directory."""
        from classifier import CACHE_DIR as EMB_CACHE_DIR

        cache_type = request.args.get("type", "")
        dirs = {
            "thumbnails": config["THUMB_CACHE_DIR"],
            "previews": os.path.join(
                media_root(config["THUMB_CACHE_DIR"]), "previews"
            ),
            "embeddings": EMB_CACHE_DIR,
        }
        cache_dir = dirs.get(cache_type)
        if not cache_dir:
            return json_error("Unknown cache type")

        raw_limit = request.args.get("limit", type=int)
        limit = raw_limit if raw_limit and raw_limit > 0 else None

        # Load embedding manifest for display names
        manifest = {}
        if cache_type == "embeddings":
            from classifier import _embedding_cache_service
            manifest = _embedding_cache_service().read_manifest()

        files = []
        truncated = False
        directories = [(cache_dir, "")]
        if cache_type == "previews":
            directories.append((os.path.join(cache_dir, "paired"), "paired/"))
        from contextlib import ExitStack
        from itertools import chain, zip_longest

        def named_files(entries: Iterable[os.DirEntry[str]], prefix: str) -> Iterator[tuple[os.DirEntry[str], str]]:
            for info in entries:
                if info.is_file() and info.name != "manifest.json":
                    yield info, prefix

        with ExitStack() as stack:
            iterators = []
            for directory, prefix in directories:
                if os.path.isdir(directory):
                    entries = stack.enter_context(os.scandir(directory))
                    ordered = sorted(entries, key=lambda e: e.name) if limit is None else entries
                    iterators.append(named_files(ordered, prefix))
            # Share bounded listings between cache families so a large ordinary
            # cache cannot hide all paired previews from the Storage control.
            combined = (chain.from_iterable(zip_longest(*iterators)) if limit is not None
                        else chain.from_iterable(iterators))
            for item in combined:
                if item is None:
                    continue
                if limit is not None and len(files) >= limit:
                    truncated = True
                    break
                info, prefix = item
                entry = {"name": prefix + info.name, "size": info.stat().st_size}
                if info.name in manifest:
                    entry["meta"] = manifest[info.name]
                files.append(entry)
        return jsonify({
            "type": cache_type,
            "path": cache_dir,
            "files": files,
            "truncated": truncated,
            "limit": limit,
        })

    def _clear_storage_cache(db: Database, cache_type: str) -> Response | ErrorResponse:
        if cache_type == "previews":
            preview_dir = os.path.join(
                media_root(config["THUMB_CACHE_DIR"]), "previews"
            )
            if os.path.isdir(preview_dir):
                shutil.rmtree(preview_dir)
                log.info("Preview cache cleared")
            # Keep preview_cache table in sync with the filesystem so
            # Settings "Current usage" and eviction don't see phantoms.
            with db.transaction():
                db.caches.preview_clear_all()
            return jsonify({"ok": True})
        elif cache_type == "thumbnails":
            thumb_dir = config["THUMB_CACHE_DIR"]
            if os.path.isdir(thumb_dir):
                shutil.rmtree(thumb_dir)
                log.info("Thumbnail cache cleared")
            # Keep photos.thumb_path in sync with disk so the dashboard
            # coverage card and the pipeline plan don't see phantoms —
            # the column is the fast proxy that gates "thumbnail done"
            # in count_photos_missing_thumb, while the actual stage
            # gates on os.path.exists. Leaving thumb_path populated
            # after wiping the cache would make the Previews pill
            # report "Already done" even though the next run would
            # regenerate every thumbnail.
            with db.transaction():
                db.photos.clear_all_thumb_paths()
            return jsonify({"ok": True})
        elif cache_type == "embeddings":
            from classifier import CACHE_DIR

            if os.path.isdir(CACHE_DIR):
                shutil.rmtree(CACHE_DIR)
                log.info("Embedding cache cleared")
            return jsonify({"ok": True})
        else:
            return json_error("Unknown cache type")

    @blueprint.route("/api/storage/clear", methods=["POST"])
    @cache_action(get_db, "Clear selected cache")
    def api_storage_clear(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Clear a specific cache."""
        return _clear_storage_cache(db, body.get("type", ""))

    @blueprint.route("/api/storage/review-cleanup", methods=["POST"])
    @background_job
    def api_review_cleanup(ctx: JobLaunch) -> ResponseReturnValue:
        from classifier import CACHE_DIR
        from services.browsing_cleanup import PATTERNS, review

        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Expected cleanup options.")
        selection = body.get("selection")
        if selection is not None and (
            not isinstance(selection, dict) or not selection or body.get("confirm") is not True
            or any(k not in PATTERNS or not isinstance(v, str) for k, v in selection.items())
        ):
            return json_error("Confirm the reviewed cache categories.")
        settings = _retained_config()

        def work(job: JobDict) -> JsonDict:
            try:
                with ctx.thread_db() as db:
                    return review(db, settings, CACHE_DIR, selection, lambda: ctx.checkpoint(job),
                                  retained_progress(ctx, job, "Checking browsing caches"), lambda: ctx.check_cancelled(job))
            finally:
                if selection:
                    overview.invalidate()

        return ctx.start("browsing-cache-cleanup" if selection else "browsing-cache-review", work)

    @blueprint.route("/api/storage/clear-safe", methods=["POST"])
    @cache_action(get_db, "Clear browsing caches")
    def api_storage_clear_safe(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Clear every regenerable cache without touching models or originals."""
        for cache_type in ("thumbnails", "previews", "embeddings"):
            _clear_storage_cache(db, cache_type)
        return jsonify({
            "ok": True,
            "cleared": ["thumbnails", "previews", "embeddings"],
        })

    @blueprint.route("/api/storage/hf-cache")
    def api_storage_hf_cache() -> ResponseReturnValue:
        """Per-model Hugging Face cache entries, each marked installed or unused."""
        from services import hf_cache as hf_cache_service

        return jsonify(hf_cache_service.inventory())

    @blueprint.route("/api/storage/hf-cache/remove", methods=["POST"])
    @cache_action(get_db, "Remove model cache files")
    def api_storage_hf_cache_remove(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Remove cache entries by keys, unused entries, or existing model folders.

        Keys are the ones the inventory handed out; anything else is a 404,
        so the request cannot name a path of its own.
        """
        from services import hf_cache as hf_cache_service

        if not isinstance(body, dict):
            return json_error("Expected a JSON object")
        if sum(key in body for key in ("keys", "unused", "installed")) != 1:
            return json_error("Choose exactly one of keys, unused, or installed")
        if any(key in body and body[key] is not True for key in ("unused", "installed")):
            return json_error("unused and installed must be true when supplied")
        keys = body.get("keys")
        if not (body.get("unused") or body.get("installed")) and (
            not isinstance(keys, list) or not keys
            or not all(isinstance(k, str) for k in keys)
        ):
            return json_error("keys (a list of entry keys), unused: true, or installed: true required")
        try:
            if body.get("unused"):
                result = hf_cache_service.remove_unused()
            elif body.get("installed"):
                result = hf_cache_service.remove_installed()
            else:
                # Without ``unused``, the check above required a non-empty
                # list of keys, so ``or []`` never applies; it only narrows
                # the type. (The route body runs standalone in a test, so it
                # uses no module-level helper such as ``cast``.)
                result = hf_cache_service.remove(keys or [])
        except KeyError as exc:
            return json_error(f"Unknown cache entry: {exc.args[0]}", 404)
        except hf_cache_service.DownloadInProgress as exc:
            return json_error(
                f"Model cache access is busy ({exc}); try again shortly", 409,
            )
        except hf_cache_service.UnsafeCacheCleanup as exc:
            return json_error(f"Cache cleanup refused: {exc}", 409)
        # ``ok`` is the deletion's own verdict: a failed path stays listed in the
        # fresh inventory, and the page must not toast success over it.
        return jsonify({
            "ok": not result["failed"], **result, **hf_cache_service.inventory(),
        })

    @blueprint.route("/api/storage/cleanup", methods=["POST"])
    @cache_action(get_db, "Clean up storage")
    def api_storage_cleanup(db: Database, body: JsonDict) -> ResponseReturnValue:
        from services.storage_cleanup import cleanup_for, remove
        from services.storage_paths import auxiliary_paths, location_id

        if not isinstance(body, dict) or body.get("confirm") is not True:
            return json_error("Confirm cleanup first.")
        for owned in auxiliary_paths(db_path, config["THUMB_CACHE_DIR"], config, db):
            path = os.path.abspath(owned)
            if location_id(path) != body.get("location"):
                continue
            reviewed = cleanup_for(path, os.path.abspath(db_path))
            if not reviewed or reviewed.token != body.get("token"):
                break
            try:
                remove(reviewed, path, os.path.abspath(db_path), trash)
            except ValueError as exc:
                return json_error(str(exc), 409)
            except OSError:
                log.exception("Storage cleanup failed for %s", path)
                return json_error("Cleanup could not finish. Check the remaining files and try again.", 500)
            finally:
                overview.invalidate()
            return jsonify({"ok": True})
        return json_error("The files changed. Refresh Storage and review them again.", 409)

    @blueprint.route("/api/storage/open-folder", methods=["POST"])
    def api_storage_open_folder() -> ResponseReturnValue:
        """Open one of Vireo's server-selected storage paths."""
        from classifier import CACHE_DIR as EMB_CACHE_DIR
        from models import DEFAULT_MODELS_DIR
        from services.storage_paths import auxiliary_paths, huggingface_cache_dir
        from services.storage_paths import location_id as managed_location_id

        location_id = (request.get_json(silent=True) or {}).get(
            "location", "generated"
        )
        locations = {
            "catalog": os.path.dirname(db_path),
            "generated": media_root(config["THUMB_CACHE_DIR"]),
            "thumbnails": config["THUMB_CACHE_DIR"],
            "embeddings": EMB_CACHE_DIR,
            "models": DEFAULT_MODELS_DIR,
            "hf_cache": huggingface_cache_dir(),
        }
        from services.retained_cache import roots
        locations.update({"retained-" + family: path for family, path in roots(config).items()})
        for owned_path in auxiliary_paths(db_path, config["THUMB_CACHE_DIR"], config, get_db()):
            if location_id == managed_location_id(owned_path) and os.path.isfile(owned_path):
                from export import reveal_exported_files
                return jsonify({"ok": reveal_exported_files([owned_path])})
            directory = owned_path if os.path.isdir(owned_path) else os.path.dirname(owned_path)
            locations[managed_location_id(directory)] = directory
        path = locations.get(location_id)
        if path is None:
            return json_error("Unknown storage location")
        path = os.path.abspath(path)
        if not os.path.isdir(path):
            return jsonify({"ok": False, "reason": "storage folder not found"})
        try:
            if sys.platform == "darwin":
                proc = subprocess.run(
                    ["open", "--", path], timeout=5, check=False,
                    capture_output=True, text=True, **no_window_kwargs(),
                )
            elif sys.platform.startswith("win"):
                proc = subprocess.run(
                    ["explorer", path], timeout=5, check=False,
                    capture_output=True, text=True, **no_window_kwargs(),
                )
            else:
                proc = subprocess.run(
                    ["xdg-open", path], timeout=5, check=False,
                    capture_output=True, text=True, **no_window_kwargs(),
                )
            if not sys.platform.startswith("win") and proc.returncode != 0:
                reason = (proc.stderr or proc.stdout or "").strip()
                return jsonify({
                    "ok": False,
                    "reason": reason or f"open command exited {proc.returncode}",
                })
        except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
            return jsonify({"ok": False, "reason": str(exc)})
        return jsonify({"ok": True})

    @blueprint.route("/api/storage/delete-files", methods=["POST"])
    @cache_action(get_db, "Delete selected cached files", file_batches=True)
    def api_storage_delete_files(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Delete specific files from a cache directory."""
        from classifier import CACHE_DIR as EMB_CACHE_DIR

        cache_type = body.get("type", "")
        filenames = body.get("files", [])
        dirs = {
            "thumbnails": config["THUMB_CACHE_DIR"],
            "previews": os.path.join(
                media_root(config["THUMB_CACHE_DIR"]), "previews"
            ),
            "embeddings": EMB_CACHE_DIR,
        }
        cache_dir = dirs.get(cache_type)
        if not cache_dir:
            return json_error("Unknown cache type")
        if not filenames:
            return json_error("No files specified")

        deleted = 0
        # Keep preview_cache rows in sync when previews are deleted directly
        # via this endpoint (stats page). Matches {pid}_{size}.jpg only;
        # legacy {pid}.jpg files have no tracking row to remove.
        preview_rows_removed = 0
        # Keep photos.thumb_path in sync when individual thumbnail files
        # are removed — same reason as the storage/clear path: the column
        # is the planner's fast proxy and would otherwise report phantoms.
        thumb_ids_cleared = []
        if cache_type in ("previews", "thumbnails"):
            import re
            sized_pat = re.compile(r"^(\d+)_(\d+)\.jpg$")
            thumb_pat = re.compile(r"^(\d+)\.jpg$")
        for fname in filenames:
            # Prevent path traversal
            safe = os.path.basename(fname)
            is_paired = cache_type == "previews" and fname == f"paired/{safe}"
            fp = os.path.join(cache_dir, "paired" if is_paired else "", safe)
            if os.path.isfile(fp):
                os.remove(fp)
                deleted += 1
                if is_paired:
                    with db.transaction():
                        db.caches.paired_preview_delete(safe)
                elif cache_type == "previews":
                    m = sized_pat.match(safe)
                    if m:
                        with db.transaction():
                            db.caches.preview_delete(int(m.group(1)), int(m.group(2)))
                        preview_rows_removed += 1
                elif cache_type == "thumbnails":
                    m = thumb_pat.match(safe)
                    if m:
                        thumb_ids_cleared.append(int(m.group(1)))
        if cache_type == "previews" and preview_rows_removed:
            log.info("Removed %d preview_cache rows alongside files", preview_rows_removed)
        if cache_type == "thumbnails" and thumb_ids_cleared:
            # The write is chunked under SQLite's SQLITE_MAX_VARIABLE_NUMBER
            # cap (999 on older builds). The storage UI's "delete selected"
            # can send thousands of files at once; a single statement with
            # one bind per id would raise OperationalError after the files
            # have already been removed, leaving photos.thumb_path out of
            # sync with disk.
            with db.transaction():
                db.photos.clear_thumb_paths(thumb_ids_cleared)
            log.info(
                "Cleared photos.thumb_path for %d photos alongside files",
                len(thumb_ids_cleared),
            )
        log.info("Deleted %d files from %s cache", deleted, cache_type)
        return jsonify({"ok": True, "deleted": deleted})

    return blueprint
