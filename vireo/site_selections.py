"""Private, disposable choices for automatic website publishing.

Keep one snapshot per catalog and workspace. Only the selected photo IDs,
their revision checks and output-only edits survive. Rebuild the actual site
from the current catalog, including its current sharing settings, every time.
"""

import hashlib
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import detector
import keypoints
from artifact_flight import atomic_write_bytes
from edit_recipe import normalize_recipe
from export import _file_identity, _source_identities
from image_edits import EDIT_MATH_VERSION
from local_masks import range_brush_refs, snapshot_path
from services import edit_suggestions
from sql_chunks import chunked

log = logging.getLogger(__name__)

# Bump for ranking, sampling or publication changes. A bump expires all
# comparisons unless photo_preparation can prove a render change irrelevant.
_SELECTION_VERSION = 15


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _settings(run):
    eyes = ("eye_detect_enabled", "eye_detection_conf_gate", "eye_window_k")
    models = [_file_identity(detector.MEGADETECTOR_ONNX_PATH)]
    if run.pipeline.get("eye_detect_enabled"):
        for model in ("superanimal-bird", "superanimal-quadruped"):
            for name in ("model.onnx", "config.json"):
                models.append(_file_identity(os.path.join(keypoints.MODELS_DIR, model, name)))
    return (_SELECTION_VERSION, EDIT_MATH_VERSION, run.floor, run.wc_max,
            [run.pipeline.get(k) for k in eyes], models)


def _files(media_dir, row, recipe, copies):
    folder, filename = row["folder_path"], row["filename"]
    sources = _source_identities(row, folder, os.path.join(folder, filename))
    if row["working_copy_path"]:
        sources.append(_file_identity(os.path.join(media_dir, row["working_copy_path"])))
    if row["mask_path"]:
        sources.append(_file_identity(row["mask_path"]))
    for version in (recipe, *copies):
        local = (version or {}).get("local")
        if local:
            refs = range_brush_refs(local) | {local["mask"]["ref"]}
            sources.extend(_file_identity(snapshot_path(media_dir, row["id"], ref)) for ref in sorted(refs))
    return sources


def catalog_inputs(db, ids, rows=None, copies=None):
    if rows is None:
        rows = db.photos.publication_inputs(ids)
    evidence = edit_suggestions.fingerprints(db, ids, publication=True)
    if any(pid not in rows or rows[pid]["flag"] == "rejected" or pid not in evidence for pid in ids):
        return None
    if copies is None:
        copies = db.photo_versions.publication_copies(ids)
    return {pid: _digest((rows[pid], evidence[pid], copies.get(pid))) for pid in ids}


def candidate_inputs(run, ids, *, volumes=None):
    """Fingerprint each photo's catalog rows and files, and register them for reuse."""
    rows = run.db.photos.publication_inputs(ids)
    copies = run.db.photo_versions.publication_copies(ids)
    catalog = catalog_inputs(run.db, ids, rows, copies)
    if not catalog:
        return None
    recipes = run.db.edits.get_photo_recipes(ids)
    media_dir = run.media_dir
    if volumes:
        for folder in dict.fromkeys(rows[pid]["folder_path"] for pid in ids):
            run.checkpoint()
            volumes.check(folder)

    def files(pid):
        return _files(media_dir, rows[pid], recipes.get(pid), copies.get(pid, ()))

    # Overlap network file stats, keeping SQLite on the job thread.
    # Limit outstanding work on cancellation.
    inputs = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        stamps = pool.map(files, ids, buffersize=8) if len(ids) > 1 else map(files, ids)
        for pid, sources in zip(ids, stamps, strict=True):
            run.checkpoint()
            if volumes and len(sources[0]) == 1:
                # A path without a file identity can mean the share dropped
                # after the initial probe. Stop submitting more file stats.
                volumes.check(rows[pid]["folder_path"], refresh=True)
            if run.prepared:
                run.prepared.register(pid, catalog[pid], sources, recipes.get(pid))
            inputs.append(_digest((catalog[pid], sources)))
    return inputs


def selection_key(run, entry, candidates, limit, cover, life):
    """Fingerprint the ordered pool and the inputs of every possible challenger.

    A settled Highlight or a pool of Picks can exclude thousands of originals.
    Keep membership and priority for the whole list, but only stat files the
    chooser could reach. Bound the EXIF read and allow cancellation between rows.
    """
    fields = ("id", "timestamp", "flag", "is_highlighted", "highlight_score", "quality_score",
              "species_presence", "scored_on_other_subject", "scored_region_is_background",
              "empty_subject_mask", "eye_reliable", "highlight_rank", "edit_recipe")
    order = [[photo.get(k) for k in fields] for photo in entry["photos"]]
    inputs = []
    for ids in chunked([p["id"] for p in candidates], 128):
        run.checkpoint()
        batch = candidate_inputs(run, ids)
        if batch is None:
            if run.prepared:
                run.prepared.complete = False
            return None
        inputs.extend(batch)
    return _digest((_settings(run), run.representative_weights, life, limit, cover, entry.get("species"), entry.get("taxon_id"),
                    entry.get("taxonomic_class"), entry.get("best_decision"), order, inputs))


class SiteSelections:
    """Stage valid choices in memory until the website has been committed."""

    def __init__(self, cache_dir, db_path, workspace_id):
        catalog = _digest(os.path.abspath(db_path))[:20]
        self.path = Path(cache_dir) / "site-selections" / f"{catalog}-{workspace_id}.json"
        self.pending = {}
        self.previous = {}
        try:
            data = json.loads(self.path.read_bytes())
            if isinstance(data, dict):
                self.previous = data
        except FileNotFoundError:
            pass
        except (OSError, ValueError, RecursionError):
            log.warning("Could not read website selections. Recomputing.", exc_info=True)

    def lookup(self, key, candidates, limit):
        record = self.previous.get(key)
        if not isinstance(record, dict):
            return None
        try:
            choices = record["choices"]
            if not isinstance(choices, list) or not 0 < len(choices) <= limit:
                return None
            if record["checksum"] != _digest((key, choices)):
                return None
            remaining = {p["id"] for p in candidates}
            for pid, revision, recipe, from_copy in choices:
                if type(pid) is not int or not isinstance(revision, str):
                    return None
                if not isinstance(from_copy, bool) or (from_copy and recipe is None):
                    return None
                remaining.remove(pid)
                if recipe is not None:
                    if not isinstance(recipe, dict):
                        return None
                    normalized = normalize_recipe(recipe)
                    if not normalized or normalized != recipe:
                        return None
            return choices
        except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
            return None

    def remember(self, key, choices):
        self.pending[key] = {"choices": choices, "checksum": _digest((key, choices))}

    def save(self):
        try:
            atomic_write_bytes(json.dumps(self.pending).encode(), str(self.path))
        except OSError:
            log.warning("Could not save website selections. The site was published.", exc_info=True)
