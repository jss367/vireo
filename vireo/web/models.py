"""Models, taxonomy info, species-label and classifier endpoints.

Also the classifier's model-side readiness (``/api/classify/readiness``,
``/api/classify/config``), the MegaDetector download/delete, and the label
embedding cache (``/api/embedding-cache`` list/clear, ``/api/embedding-matrix``)
— the per-model text embeddings that belong to a downloaded classifier.
"""

from __future__ import annotations

import logging
import os
import re
import sys
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING

from app_paths import default_path
from classification_readiness import classification_readiness
from config import config_value
from db import Database
from flask import Blueprint, jsonify, request
from model_manifest import PIPELINE_MODELS
from services import workspace_config
from services.hf_cache_lock import cache_access
from web.background_jobs import make_background_job
from web.operations import cache_action

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict, JsonError
    from web.background_jobs import JobLaunch
    from web.web_types import GetDb, GetRunner

log = logging.getLogger(__name__)


def pipeline_models_dir() -> str:
    """Directory holding downloaded pipeline model weights."""
    return default_path("models")



def create_models_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    get_runner: GetRunner,
    db_path: str,
    *,
    count_keywords: Callable[[], int],
) -> Blueprint:
    """Build the models blueprint.

    ``count_keywords`` calls the startup
    database's ``keywords.count`` (``init_db`` in ``create_app``), which
    ``/api/classify/config`` reports as the taxonomy species count.
    """
    blueprint = Blueprint("models", __name__)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    @blueprint.route("/api/models/status")
    def api_models_status() -> ResponseReturnValue:
        """Lightweight model readiness check for first-launch detection."""
        from models import get_models

        r = classification_readiness(get_db())
        active = r["active"]

        all_models = get_models()

        return jsonify({
            "needs_setup": not r["ready"],
            "classification": {
                "ready": r["ready"],
                "model_ready": r["model_downloaded"],
                "labels_ready": r["labels_ready"],
                "model_name": active["name"] if active else None,
                "model_id": active["id"] if active else None,
            },
            "available_models": [
                {
                    "id": m["id"],
                    "name": m["name"],
                    "description": m.get("description", ""),
                    "size_mb": m.get("size_mb", 0),
                    "state": m.get("state"),
                    "downloaded": m.get("downloaded", False),
                    "model_type": m.get("model_type", "bioclip"),
                }
                for m in all_models
            ],
        })

    @blueprint.route("/api/models")
    def api_models() -> ResponseReturnValue:
        from models import get_active_model, get_models

        active = get_active_model()
        return jsonify(
            {
                "models": get_models(),
                "active_id": active["id"] if active else None,
            }
        )

    @blueprint.route("/api/models/<path:model_id>", methods=["DELETE"])
    def api_remove_model(model_id: str) -> ResponseReturnValue:
        """Remove a model's weights from disk and unregister it."""
        from services.model_removal import remove_model

        removed = remove_model(model_id)
        if removed is None:
            return json_error("Model not found", 404)
        log.info("Removed model: %s", model_id)
        return jsonify({"ok": True, **removed})

    @blueprint.route("/api/models/active", methods=["POST"])
    def api_set_active_model() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        model_id = body.get("model_id")
        if not model_id:
            return json_error("model_id required")
        from models import set_active_model

        set_active_model(model_id)
        return jsonify({"ok": True})

    @blueprint.route("/api/models/custom", methods=["POST"])
    def api_add_custom_model() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        if not isinstance(body.get("name", ""), str) or not isinstance(body.get("weights_path", ""), str):
            return json_error("name and weights_path must be strings")
        name = body.get("name", "").strip()
        weights_path = body.get("weights_path", "").strip()
        model_str = body.get("model_str", "Custom ONNX")
        if not name or not weights_path:
            return json_error("name and weights_path required")
        if not isinstance(model_str, str) or not model_str.strip():
            return json_error("model_str must be a non-empty string")
        from models import custom_model_directory, register_model, validate_custom_model_config

        try:
            weights_path = custom_model_directory(weights_path, model_str)
            validate_custom_model_config(weights_path)
        except ValueError as exc:
            return json_error(str(exc))

        slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") or "model"
        model_id = f"custom-{slug}-{uuid.uuid4().hex[:12]}"
        register_model(model_id, name, model_str, weights_path, "Custom model")
        return jsonify({"ok": True, "model_id": model_id})

    @blueprint.route("/api/taxonomy/info")
    def api_taxonomy_info() -> ResponseReturnValue:
        from models import get_taxonomy_info

        # ``catalog_taxa`` is what keyword creation can match against: the
        # file being on disk does not mean it was loaded into this catalog.
        return jsonify({**get_taxonomy_info(), "catalog_taxa": get_db().taxa.count()})

    @blueprint.route("/api/labels/search-places")
    def api_labels_search_places() -> ResponseReturnValue:
        q = request.args.get("q", "")
        if len(q) < 2:
            return jsonify([])
        from labels import search_places

        return jsonify(search_places(q))

    @blueprint.route("/api/labels/taxon-groups")
    def api_labels_taxon_groups() -> ResponseReturnValue:
        from labels import TAXON_GROUPS

        return jsonify([{"key": k, "name": v["name"]} for k, v in TAXON_GROUPS.items()])

    @blueprint.route("/api/labels/observation-filters")
    def api_labels_observation_filters() -> ResponseReturnValue:
        from labels import OBSERVATION_FILTERS

        return jsonify([
            {"key": k, "name": v["name"], "description": v["description"]}
            for k, v in OBSERVATION_FILTERS.items()
        ])

    @blueprint.route("/api/labels")
    def api_labels_list() -> ResponseReturnValue:
        from labels import get_active_labels as get_global_active_labels
        from labels import get_saved_labels, label_set_summary

        def summarize(meta: JsonDict) -> JsonDict:
            """Drop the per-label identity map, keep what it implies.

            ``label_identities`` is megabytes on a regional list and the
            page never reads it — but the page must still say how many
            species this set contributes and how many of its names the
            classifier cannot use, so those counts travel in its place.
            ``species_count`` is what the file holds; ``usable_count`` is
            what a run receives, and they differ when names are shared
            between species (``ambiguous_count``) or name a cross between
            two species (``hybrid_cross_count``).
            """
            trimmed = {k: v for k, v in meta.items() if k != "label_identities"}
            path = meta.get("labels_file")
            if path and os.path.exists(path):
                try:
                    # Memoized on the files' size+mtime: this endpoint
                    # answers for every saved set on each Settings and
                    # Pipeline load, and normalizing a regional list is
                    # ~0.5s of work that only changes when the files do.
                    usable, skipped, hybrid_crosses = label_set_summary(meta)
                    trimmed["usable_count"] = usable
                    trimmed["ambiguous_count"] = skipped
                    trimmed["hybrid_cross_count"] = hybrid_crosses
                except Exception:  # broad: one unreadable label set must not break the listing
                    log.warning(
                        "Could not inspect %s for ambiguous labels", path,
                        exc_info=True,
                    )
            return trimmed

        db = get_db()
        saved = [summarize(meta) for meta in get_saved_labels()]
        saved_by_file = {s["labels_file"]: s for s in saved if s.get("labels_file")}
        ws_labels = workspace_config.classification_labels(db)
        if ws_labels is not None:
            # Resolve workspace labels to metadata
            active = []
            for p in ws_labels:
                if os.path.exists(p):
                    meta = saved_by_file.get(p, {"labels_file": p})
                    active.append(meta)
        else:
            # Same trimmed objects as ``saved`` so the identity map is not
            # re-attached through the active list. Look the entry up rather
            # than passing ``summarize(meta)`` as a ``get`` default: that
            # default is evaluated eagerly, so every active set would be
            # re-read and re-merged even when its trimmed copy is in hand.
            active = []
            for meta in get_global_active_labels():
                known = saved_by_file.get(meta.get("labels_file"))
                active.append(known if known is not None else summarize(meta))
        return jsonify(
            {
                "labels": saved,
                "active": active,
            }
        )

    @blueprint.route("/api/labels", methods=["DELETE"])
    def api_delete_labels() -> ResponseReturnValue:
        from labels import delete_labels

        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        labels_file = body.get("labels_file")
        if not labels_file:
            return json_error("labels_file required")
        try:
            delete_labels(labels_file)
        except ValueError as exc:
            return json_error(str(exc))
        # Every workspace that had this set selected, not just the active
        # one: a selection naming a deleted file blocks classification and
        # no checkbox can clear it, because the UI lists only files it can
        # find.
        db = get_db()
        with db.transaction():
            db.catalog_settings.forget_label_file(labels_file)
        return jsonify({"ok": True})

    @blueprint.route("/api/labels/active", methods=["POST"])
    def api_set_active_labels() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        # Accept new list format or old single-path format
        labels_files = body.get("labels_files")
        if labels_files is None:
            single = body.get("labels_file")
            if not single:
                return json_error("labels_files or labels_file required")
            labels_files = [single]
        db = get_db()
        workspace_config.set_workspace_active_labels(db, labels_files)
        return jsonify({"ok": True})

    @blueprint.route("/api/models/pipeline")
    def api_models_pipeline() -> ResponseReturnValue:
        """Download status of every pipeline model in :data:`PIPELINE_MODELS`.

        A model is "downloaded" when all its files are present, "incomplete"
        when only some are (DINOv2's ~1 MB ``model.onnx`` graph cannot run
        without its ``model.onnx.data`` weights), and "not downloaded" when
        none are. ``disk_bytes`` is everything in the model's folder, which is
        what Delete frees.
        """
        from disk_usage import directory_bytes

        models_dir = pipeline_models_dir()
        models = []
        for model_id, spec in PIPELINE_MODELS.items():
            model_dir = os.path.join(models_dir, spec["subfolder"])
            present = [f for f in spec["files"] if os.path.isfile(os.path.join(model_dir, f))]
            if len(present) == len(spec["files"]):
                status = "downloaded"
            elif present:
                status = "incomplete"
            else:
                status = "not downloaded"
            models.append({
                "id": model_id,
                "name": spec["name"],
                "role": spec["role"],
                "description": spec["description"],
                "size_estimate": spec["size_estimate"],
                "status": status,
                "disk_bytes": directory_bytes(model_dir) if status == "downloaded" else None,
            })
        return jsonify({"models": models})

    @blueprint.route("/api/models/pipeline/download", methods=["POST"])
    @background_job
    def api_models_pipeline_download(ctx: JobLaunch) -> ResponseReturnValue:
        """Download a pipeline model (ONNX) by ID from jss367/vireo-onnx-models."""
        body = request.get_json(silent=True) or {}
        model_id = body.get("model_id")
        if not model_id:
            return json_error("model_id required")

        if model_id not in PIPELINE_MODELS:
            return json_error(f"Unknown processing model: {model_id}")

        @cache_access
        def work(job: JobDict) -> JsonDict:
            from hub_download import DownloadBatch, fetch_hub_file
            from models import ONNX_REPO

            spec = PIPELINE_MODELS[model_id]
            subfolder = spec["subfolder"]
            model_dir = os.path.join(pipeline_models_dir(), subfolder)
            os.makedirs(model_dir, exist_ok=True)
            batch = DownloadBatch(ONNX_REPO, model_dir, subfolder=subfolder)
            files = batch.pending(spec["files"])

            total = len(files)
            for fi, filename in enumerate(files):
                ctx.runner.push_event(job["id"], "progress", {
                    "phase": f"Downloading {fi + 1}/{total}: {filename}...",
                    "current": fi,
                    "total": total, "unit": "files",
                })

                MAX_RETRIES = 3
                for attempt in range(1, MAX_RETRIES + 1):
                    try:
                        with ctx.download_progress(job):
                            fetch_hub_file(
                                ONNX_REPO, filename,
                                os.path.join(model_dir, filename),
                                subfolder=subfolder,
                                revision=batch.revision,
                            )
                        batch.record(filename)
                        break
                    except Exception as exc:  # broad: hf_hub_download raises many network types; the last retry re-raises
                        if attempt == MAX_RETRIES:
                            raise
                        wait = 2 ** attempt
                        import time
                        log.warning(
                            "Download attempt %d/%d for %s/%s failed (%s), "
                            "retrying in %ds...",
                            attempt, MAX_RETRIES, subfolder, filename, exc, wait,
                        )
                        ctx.runner.push_event(job["id"], "progress", {
                            "phase": f"Retrying {filename} in {wait}s "
                                     f"(attempt {attempt}/{MAX_RETRIES})...",
                            "current": fi, "total": total, "unit": "files",
                        })
                        time.sleep(wait)

            batch.finish()
            ctx.runner.push_event(job["id"], "progress", {
                "phase": "Download complete", "current": total, "total": total, "unit": "files",
            })
            return {"status": "downloaded", "model_id": model_id}

        # The job type embeds the model id, so it cannot be enumerated in
        # CATALOG_INDEPENDENT_JOB_TYPES. Downloading ONNX weights into
        # ~/.vireo/models touches no catalog row, so it must not hold Work
        # Locally hostage.
        return ctx.start(
            f"download-{model_id}", work, config={"model_id": model_id},
            blocks_local_transitions=False, pausable=False,
        )

    @blueprint.route("/api/models/pipeline/delete", methods=["POST"])
    def api_models_pipeline_delete() -> ResponseReturnValue:
        """Delete a pipeline model's folder from ~/.vireo/models/.

        ``model_id`` must be a key of :data:`PIPELINE_MODELS`; the directory
        removed is that entry's ``subfolder``, never a path built from the
        request. A prefix check alone let ``sam2-large/../..`` resolve to the
        parent of the models directory and rmtree the whole Vireo data dir.

        Hold ``DOWNLOAD_LOCK`` across the install rmtree and the cache purge:
        ``/api/models/pipeline/download`` writes into the same ``model_dir``
        under this lock, so without it an overlapping delete could erase an
        in-progress install (making its remaining copies fail), or a new
        download could land in the gap after rmtree but before the purge
        begins and recreate files the response just claimed to have deleted.
        On a non-blocking miss, answer 409 — ``purge_outcome`` would
        otherwise fold ``DownloadInProgress`` into an ``ok: false`` HTTP 200
        payload, hiding the conflict.
        """
        import shutil

        from services.hf_cache_lock import DOWNLOAD_LOCK

        body = request.get_json(silent=True) or {}
        model_id = body.get("model_id")
        if not model_id or not isinstance(model_id, str):
            return json_error("model_id required")
        spec = PIPELINE_MODELS.get(model_id)
        if spec is None:
            return json_error(f"Unknown processing model: {model_id}", status=404)

        try:
            acquired = DOWNLOAD_LOCK.acquire(blocking=False)
        except (ImportError, OSError) as exc:
            return json_error(
                f"Cannot establish the shared model/cache guard: {exc}", status=503)
        if not acquired:
            return json_error(
                "Another model or cache operation is in progress; try again shortly", status=409)
        try:
            model_dir = os.path.join(pipeline_models_dir(), spec["subfolder"])
            removed = []
            if os.path.isdir(model_dir):
                shutil.rmtree(model_dir)
                removed.append(model_dir)
            # The download left a copy in the Hugging Face cache that only an
            # installed model benefits from; take it along so it does not sit
            # invisibly in Storage as "Hugging Face Cache". The lock is held
            # here, so ``_delete_selected``'s re-entrant acquire succeeds.
            try:
                from services.hf_cache import purge_outcome, purge_subfolder
                cache = purge_outcome(purge_subfolder, spec["subfolder"])
            except Exception as exc:  # pragma: no cover  # broad: HF cache cleanup must not fail the delete
                log.warning("Could not purge HF cache for %s: %s", model_id, exc, exc_info=True)
                cache = {"ok": False, "cache_cleanup": {"freed": 0, "failed": [
                    {"key": model_id, "error": str(exc)},
                ]}}

            # Clear the cached session singletons so the next use reloads (or
            # reports the model as missing) instead of serving stale weights.
            if model_id == "megadetector-v6":
                import detector
                detector._session = None
            elif model_id.startswith("sam2-"):
                import masking
                masking._encoder_session = None
                masking._decoder_session = None
                masking._sam2_variant_loaded = None
            elif model_id.startswith("vit-"):
                import dino_embed as dinov2_mod
                dinov2_mod._session = None
                dinov2_mod._variant_loaded = None
            elif model_id.startswith("superanimal-"):
                import keypoints
                keypoints._sessions.pop(model_id, None)

            return jsonify({"deleted": removed, "count": len(removed), "model_id": model_id, **cache})
        finally:
            DOWNLOAD_LOCK.release()

    @blueprint.route("/api/classify/readiness")
    def api_classify_readiness() -> ResponseReturnValue:
        """Check what's ready for classification and what will need work."""
        from classifier import _embedding_is_cached, _resolve_model_dir
        from labels import get_active_labels, get_saved_labels, load_label_set, load_merged_labels
        from models import get_active_model, get_models

        model_id = request.args.get("model_id", "")
        labels_file = request.args.get("labels_file", "")
        labels_files = request.args.getlist("labels_files")

        # Resolve model
        models = get_models()
        model = None
        if model_id:
            model = next((m for m in models if m["id"] == model_id), None)
        if not model:
            model = get_active_model()

        model_ready = bool(model and model.get("downloaded"))
        model_name = model["name"] if model else "None"
        model_size = model.get("size_mb", 0) if model else 0
        model_source = model.get("source", "") if model else ""
        model_type = model.get("model_type", "bioclip") if model else "bioclip"
        needs_download = not model_ready and (
            model_source.startswith("hf-hub:") or model_source == "timm"
        )

        from metadata import exiftool_status as get_exiftool_status
        from metadata import find_homebrew

        exiftool_probe = get_exiftool_status()
        exiftool_status = {
            "installed": exiftool_probe["available"],
            "version": exiftool_probe["version"],
            "bundled": bool(getattr(sys, "_MEIPASS", None) and exiftool_probe["available"]),
            "brew_available": find_homebrew() is not None,
            "hint": exiftool_probe["hint"],
        }

        # timm models have a fixed class set — no labels needed
        if model_type == "timm":
            return jsonify(
                {
                    "model_name": model_name,
                    "model_ready": model_ready,
                    "model_size_mb": model_size,
                    "needs_download": needs_download,
                    "labels_name": "Built-in (10K iNat21 species)",
                    "labels_count": 10000,
                    "use_tol": False,
                    "embeddings_cached": True,  # no embeddings to compute
                    "exiftool": exiftool_status,
                }
            )

        # Resolve labels (BioCLIP path)
        use_tol = False
        label_count = 0
        label_name = ""
        labels = []
        labels_selected = False

        if labels_file:
            # Single file override from query param (classify page picker)
            if os.path.exists(labels_file):
                saved_meta = next(
                    (ls for ls in get_saved_labels()
                     if ls.get("labels_file") == labels_file), None,
                )
                labels = load_label_set(labels_file, saved_meta)
                label_count = len(labels)
                labels_selected = True
                if saved_meta:
                    label_name = saved_meta.get("name", labels_file)
        elif labels_files:
            # Multiple files override from query param
            active_sets = []
            saved = get_saved_labels()
            saved_by_file = {s["labels_file"]: s for s in saved}
            for p in labels_files:
                meta = saved_by_file.get(p, {"labels_file": p})
                active_sets.append(meta)
            labels = load_merged_labels(active_sets)
            label_count = len(labels)
            # Same rule as classify_job._any_present: an open tab can send
            # a path deleted since it rendered, and that is a fallback, not
            # a refusal — readiness must not promise a block the job will
            # not perform.
            labels_selected = any(
                os.path.exists(ls.get("labels_file", "")) for ls in active_sets
            )
            names = [s.get("name", os.path.basename(s["labels_file"])) for s in active_sets]
            label_name = ", ".join(names)
        else:
            db = get_db()
            ws_labels = workspace_config.classification_labels(db)
            if ws_labels is not None:
                saved_by_file = {s["labels_file"]: s for s in get_saved_labels()}
                active_sets = [saved_by_file.get(p, {"labels_file": p}) for p in ws_labels if os.path.exists(p)]
            else:
                active_sets = get_active_labels()
            if active_sets:
                labels = load_merged_labels(active_sets)
                label_count = len(labels)
                labels_selected = True
                names = [s.get("name", os.path.basename(s["labels_file"])) for s in active_sets]
                label_name = ", ".join(names)
            else:
                from models import supports_tree_of_life, tree_of_life_ready
                model_str_check = model.get("model_str", "") if model else ""
                model_dir_check = model.get("weights_path") if model else None
                if tree_of_life_ready(model_str_check, model_dir_check):
                    use_tol = True
                    label_name = "Tree of Life (all species)"
                elif supports_tree_of_life(model_str_check):
                    # ToL-capable model whose artifacts aren't installed
                    # yet (e.g. bioclip-2.5 before its HF upload lands).
                    # Tell the user what's missing rather than falsely
                    # advertising ToL-ready and crashing at classify time.
                    label_name = (
                        "Tree of Life files not installed — click Repair "
                        "in Settings → Models, or download a species list"
                    )
                else:
                    label_name = "No labels — download a species list in Settings"

        # A selection that classifies nothing is not "no labels":
        # classify_job raises and the planner marks it blocked, so the
        # preflight panel has to say so too rather than rendering nothing.
        # ``labels_selected`` separates that from the genuine no-selection
        # case, which still falls back to Tree of Life.
        labels_skipped = len(getattr(labels, "dropped_ambiguous", ()))
        labels_blocked = bool(labels_selected and not labels and not use_tol)

        # Check embedding cache
        embeddings_cached = False
        if model and not use_tol and labels:
            model_dir = _resolve_model_dir(
                model.get("model_str", ""), model.get("weights_path")
            )
            embeddings_cached = _embedding_is_cached(
                labels, model.get("model_str", ""), model_dir
            )

        return jsonify(
            {
                "model_name": model_name,
                "model_ready": model_ready,
                "model_size_mb": model_size,
                "needs_download": needs_download,
                "labels_name": label_name,
                "labels_count": label_count,
                "labels_blocked": labels_blocked,
                "labels_skipped": labels_skipped,
                "use_tol": use_tol,
                "embeddings_cached": embeddings_cached,
                "exiftool": exiftool_status,
            }
        )

    @blueprint.route("/api/classify/config")
    def api_classify_config() -> ResponseReturnValue:
        """Return classifier configuration from model registry."""
        import config as cfg
        from models import get_active_model, get_taxonomy_info

        active = get_active_model()
        tax = get_taxonomy_info()
        user_cfg = get_db().get_effective_config(cfg.load())
        return jsonify(
            {
                "model_name": active["name"] if active else "No model",
                "model_str": active["model_str"] if active else "",
                "weights_path": active["weights_path"] if active else "",
                "weights_available": active["downloaded"] if active else False,
                "taxonomy_available": tax["available"],
                "taxonomy_species_count": count_keywords(),
                "default_threshold": user_cfg["classification_threshold"],
                "default_grouping_window": user_cfg["grouping_window_seconds"],
                "default_similarity_threshold": config_value(user_cfg, "similarity_threshold"),
            }
        )

    @blueprint.route("/api/embedding-cache")
    def api_embedding_cache() -> ResponseReturnValue:
        """Return info about cached label embeddings."""
        from classifier import CACHE_DIR

        if not os.path.isdir(CACHE_DIR):
            return jsonify({"entries": [], "total_size": 0})
        from embedding_cache import CHECKPOINT_SUFFIX

        entries = []
        total_size = 0
        for f in sorted(os.listdir(CACHE_DIR)):
            if f.endswith(CHECKPOINT_SUFFIX):
                # Partial progress from a paused or interrupted
                # computation, not a usable embedding set.
                continue
            if f.endswith(".npy") or f.endswith(".pt"):
                fp = os.path.join(CACHE_DIR, f)
                size = os.path.getsize(fp)
                total_size += size
                entries.append({"file": f, "size": size})
        # Reusable individual labels live below their encoder identity.
        # Aggregate them instead of shipping thousands of filenames to Settings.
        label_size = 0
        label_count = 0
        for root, _dirs, files in os.walk(os.path.join(CACHE_DIR, "labels")):
            for name in files:
                if name.endswith(".npy") and not name.endswith(CHECKPOINT_SUFFIX):
                    try:
                        label_size += os.path.getsize(os.path.join(root, name))
                        label_count += 1
                    except FileNotFoundError:
                        pass  # a concurrent cache clear won
        if label_count:
            entries.append({"file": "Reusable species labels", "size": label_size, "label_count": label_count})
            total_size += label_size
        return jsonify({"entries": entries, "total_size": total_size})

    @blueprint.route("/api/embedding-matrix")
    def api_embedding_matrix() -> ResponseReturnValue:
        """Return which model+labels combinations have cached embeddings."""
        from classifier import _embedding_is_cached, _resolve_model_dir
        from labels import get_saved_labels, normalized_label_set
        from models import get_models

        # Only BioCLIP-style models use per-label text embeddings. timm models
        # have a fixed class head and never need embedding precomputation, so
        # excluding them here prevents the Settings UI from offering a
        # "Compute" button that would fail with a missing-file error.
        models = [
            m for m in get_models()
            if m["downloaded"] and m.get("model_type", "bioclip") != "timm"
        ]
        label_sets = get_saved_labels()

        matrix = []
        for ls in label_sets:
            labels_file = ls.get("labels_file", "")
            if not labels_file or not os.path.exists(labels_file):
                continue
            # Cached on the files' stamps: both Settings and Storage load
            # this matrix, and it needs every saved set's full list to ask
            # whether its embeddings are cached.
            labels = normalized_label_set(ls)
            row = {
                "labels_name": ls.get("name", ""),
                "labels_file": labels_file,
                "species_count": len(labels),
                # No prompt survived, so there is nothing to embed: the row
                # stays visible (the set is on disk and the user is looking
                # for it) but says why instead of offering a Compute button
                # whose job can only fail.
                "unusable": not labels,
                "skipped": len(getattr(labels, "dropped_ambiguous", ())),
                "models": {},
            }
            for m in models:
                model_dir = _resolve_model_dir(m["model_str"], m.get("weights_path"))
                row["models"][m["id"]] = {
                    "cached": _embedding_is_cached(
                        labels, m["model_str"], model_dir
                    ),
                    "model_name": m["name"],
                }
            matrix.append(row)

        return jsonify(
            {
                "models": [{"id": m["id"], "name": m["name"]} for m in models],
                "matrix": matrix,
            }
        )

    @blueprint.route("/api/embedding-cache", methods=["DELETE"])
    @cache_action(get_db, "Clear label embeddings")
    def api_embedding_cache_clear(db: Database, body: JsonDict) -> ResponseReturnValue:
        """Clear all cached label embeddings."""
        import shutil

        from classifier import CACHE_DIR

        if os.path.isdir(CACHE_DIR):
            shutil.rmtree(CACHE_DIR)
            log.info("Embedding cache cleared")
        return jsonify({"ok": True})

    @blueprint.route("/api/megadetector/download", methods=["POST"])
    @background_job
    def api_megadetector_download(ctx: JobLaunch) -> ResponseReturnValue:
        """Download MegaDetector ONNX model as a background job."""

        @cache_access
        def work(job: JobDict) -> dict[str, str]:
            from detector import MEGADETECTOR_ONNX_DIR, MEGADETECTOR_ONNX_PATH
            from hub_download import fetch_hub_file
            from models import ONNX_REPO

            os.makedirs(MEGADETECTOR_ONNX_DIR, exist_ok=True)

            ctx.runner.push_event(job["id"], "progress", {
                "phase": "Downloading MegaDetector ONNX model...",
                "current": 0, "total": 1,
            })

            with ctx.download_progress(job):
                dest = fetch_hub_file(
                    ONNX_REPO, "model.onnx", MEGADETECTOR_ONNX_PATH,
                    subfolder="megadetector-v6",
                )

            if not os.path.isfile(dest):
                raise RuntimeError("Download completed but ONNX file not found")

            size_mb = round(os.path.getsize(dest) / 1024 / 1024, 1)
            return {"status": "downloaded", "size": f"{size_mb} MB", "path": dest}

        return ctx.start("download-megadetector", work)

    @blueprint.route("/api/megadetector/delete", methods=["POST"])
    def api_megadetector_delete() -> ResponseReturnValue:
        """Delete MegaDetector ONNX model from disk."""
        import shutil

        import detector
        from detector import MEGADETECTOR_ONNX_DIR

        removed = []
        if os.path.isdir(MEGADETECTOR_ONNX_DIR):
            shutil.rmtree(MEGADETECTOR_ONNX_DIR)
            removed.append(MEGADETECTOR_ONNX_DIR)

        # Clear the cached singleton so it reloads next time
        detector._session = None

        return jsonify({"deleted": removed, "count": len(removed)})

    return blueprint
