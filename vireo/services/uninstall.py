"""Desktop cleanup. Apply a selection only while the server is offline.

The webview supplies category names and a preview fingerprint, never a path.
Keep registrations for reinstall and keep shared downloads independently
selectable. Never recursively delete a directory, even a model directory.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
import sys
from contextlib import nullcontext
from dataclasses import dataclass, field
from itertools import groupby
from pathlib import Path
from typing import TYPE_CHECKING

import models
import runtime
from app_paths import default_path, migration_journal
from db import Database
from model_manifest import KNOWN_MODELS, PIPELINE_MODELS
from send2trash import send2trash
from services import hf_cache
from services.hf_cache_lock import DOWNLOAD_LOCK
from services.hf_cache_tree import CacheTree, supported

if TYPE_CHECKING:
    from services.service_types import JsonDict

CATEGORIES = ("models", "caches", "logs", "shared", "catalog")
MEDIA = ("working", "offline", "staging", "local-folders", "local-workspaces",
         "external-edits", "external-dng", "edit-masks", "masks")


def _path(name: str) -> Path:
    return Path(default_path(name))


def _linked(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _overlap(first: Path, second: Path) -> bool:
    # APFS can alias paths that differ only in case.
    if sys.platform == "darwin":
        first, second = Path(str(first).casefold()), Path(str(second).casefold())
    return first.is_relative_to(second) or second.is_relative_to(first)


def _identity(path: Path, tree: CacheTree | None = None) -> tuple[int, int, int, int]:
    info = path.lstat() if tree is None else tree.lstat(str(path))
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"Expected a regular file at {path}")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


@dataclass
class Plan:
    protected: list[Path]
    files: dict[str, dict[Path, tuple[int, int, int, int]]] = field(
        default_factory=lambda: {key: {} for key in CATEGORIES})
    blocked: dict[str, str] = field(default_factory=dict)
    roots: dict[Path, Path] = field(default_factory=dict)
    shared: list[str] = field(default_factory=list)
    shared_size: int = 0

    def collect(self, group: str, directory: Path, pattern: str) -> None:
        if not os.path.lexists(directory):
            return
        root = directory.resolve()
        if (_linked(directory) or not directory.is_dir()
                or any(_overlap(root, p) for p in self.protected)):
            self.blocked[group] = f"Review the linked or shared folder in Storage: {directory}"
            return
        self.roots[directory] = root
        match = re.compile(pattern).fullmatch
        for path in directory.iterdir():
            if match(path.name) and not _linked(path) and path.is_file():
                self.files[group][path] = _identity(path)

    def summary(self) -> JsonDict:
        sizes = {key: sum(info[2] for info in entries.values()) for key, entries in self.files.items()}
        sizes["shared"] = self.shared_size
        # Logs grow while the app is open. SQLite can checkpoint the catalog
        # during shutdown, so bind it to the file identity, not the byte count.
        stamp = hashlib.sha256(json.dumps([self.shared, self.shared_size]).encode())
        for key in ("models", "caches", "catalog"):
            for path in sorted(self.files[key]):
                info = self.files[key][path]
                stamp.update(json.dumps([str(path), info[:2] if key == "catalog" else info]).encode())
        return {"sizes": sizes, "blocked": self.blocked, "stamp": stamp.hexdigest(), "catalog": default_path("database")}

    def delete(self, key: str) -> None:
        # On POSIX, pin each parent through the last unlink so a directory
        # swap cannot redirect cleanup into a library. On Windows, recheck
        # junctions, resolved parents and individual file identities.
        for parent, paths in groupby(self.files[key], key=lambda path: path.parent):
            root = self.roots[parent]
            if _linked(parent) or parent.resolve() != root:
                raise ValueError(f"Folder changed during cleanup: {parent}")
            # Close one folder before pinning the next, even for installations
            # with more model directories than the process descriptor limit.
            with CacheTree(str(root)) if supported() else nullcontext() as tree:
                for path in paths:
                    target = root / path.name
                    if (tree is None and parent.resolve() != root
                            or _identity(target, tree) != self.files[key][path]):
                        raise ValueError(f"File changed during cleanup: {path}")
                    if tree is None:
                        target.unlink()
                    else:
                        tree.unlink(str(target))


def _collect_models(plan: Plan) -> None:
    root = _path("models")
    if _linked(root):
        plan.blocked["models"] = "Review the linked models folder in Storage."
        return
    registry = _path("model_config")
    if _linked(registry):
        raise ValueError("Review the linked model registry before cleanup.")
    entries = json.loads(registry.read_bytes())["models"] if registry.exists() else []
    if not isinstance(entries, list) or not all(isinstance(m, dict) for m in entries):
        raise ValueError("Review the damaged model registry before cleanup.")
    custom = [Path(m["weights_path"]).resolve() for m in entries
              if m.get("weights_path") and not models._model_is_managed(m)]
    names = {m["id"]: m["files"] + m.get("optional_files", []) for m in KNOWN_MODELS}
    names.update({m["subfolder"]: m["files"] for m in PIPELINE_MODELS.values()})
    for entry in entries:
        if entry.get("weights_path") and models._model_is_managed(entry):
            path = Path(entry["weights_path"])
            if (path.parent == root and path.name not in names and path.name != ".."
                    and not _linked(path) and path.is_dir()):
                # Additional Hugging Face downloads have no bundled manifest.
                names[path.name] = [p.name for p in path.iterdir() if p.suffix == ".onnx"]
    for name, files in names.items():
        folder = root / name
        if any(_overlap(folder.resolve(), p) for p in custom):
            continue
        if files:
            plan.collect("models", folder, "|".join(map(re.escape, files)))


def _collect_caches(plan: Plan) -> None:
    previews = _path("data") / "previews"
    plan.collect("caches", _path("thumbnails"), r"\d+(?:_raw|_jpeg)?\.jpg")
    plan.collect("caches", previews, r"\d+(?:_\d+)?\.jpg")
    if not _linked(previews):
        plan.collect("caches", previews / "paired", r"\d+_\d+_(?:raw|jpeg|source)_[a-f0-9]+\.jpg")
    plan.collect("caches", _path("embeddings"), r"[a-f0-9]{64}(?:\.partial)?\.npy|manifest\.json")


def _catalog_guard(db: Database, plan: Plan) -> None:
    if db.storage.has_pending_changes():
        plan.blocked["catalog"] = "Sync pending metadata changes in all workspaces first."
    elif (db.storage.local_copy_paths() or db.caches.offline_original_cached_count()
          or db.working_copies.count_with_working_copy()):
        plan.blocked["catalog"] = "Review working copies and offline originals in Storage first."
    for name in MEDIA:
        folder = _path("data") / name
        if _linked(folder) or (folder.exists() and (not folder.is_dir() or any(folder.iterdir()))):
            plan.blocked["catalog"] = f"Keep the catalog to preserve work in {folder}. Review it separately."
            break
    for key in ("database", "config"):
        path = _path(key)
        if _linked(path):
            plan.blocked["catalog"] = f"Review the linked file separately: {path}"
        elif path.exists():
            plan.files["catalog"][path] = _identity(path)


def _measure(db: Database) -> Plan:
    plan = Plan([Path(p).resolve() for p in db.storage.source_folder_paths() + db.storage.local_copy_paths() if p])
    _catalog_guard(db, plan)
    if _linked(_path("models").parent):
        plan.blocked["models"] = plan.blocked["caches"] = "Review the linked cache folder separately."
    else:
        _collect_models(plan)
        _collect_caches(plan)
    plan.collect("logs", _path("log").parent, r"vireo\.log(?:\.[123])?")
    if sys.platform == "darwin":
        plan.collect("logs", _path("desktop_logs_macos"), r"Vireo(?:_[0-9_-]+)?\.log")
    plan.shared, plan.shared_size = hf_cache.removable_inventory()
    if plan.shared and not supported():
        plan.blocked["shared"] = "Safe removal of shared downloads is unavailable on this platform."
    if "caches" in plan.blocked:
        plan.blocked["catalog"] = "Review the shared or linked caches before removing the catalog."
    return plan


def _apply(db: Database, plan: Plan, selection: JsonDict) -> None:
    selected = selection.get("selected")
    if (not isinstance(selected, list) or not selected
            or any(key not in CATEGORIES for key in selected)):
        raise ValueError("Choose cleanup categories in Vireo.")
    if plan.summary()["stamp"] != selection.get("stamp"):
        raise ValueError("Storage changed. Reopen Vireo and review the sizes again.")
    for key in selected:
        if key in plan.blocked:
            raise ValueError(plan.blocked[key])
    if "catalog" in selected and plan.files["caches"] and "caches" not in selected:
        raise ValueError("Clear image caches with the catalog to avoid reusing old photo IDs.")
    if "shared" in selected and plan.shared:
        result = hf_cache.remove(plan.shared)
        if result["failed"]:
            raise OSError(result["failed"][0]["error"])
    for key in ("models", "logs", "caches"):
        if key in selected:
            plan.delete(key)
    if "caches" in selected:
        with db.transaction():
            db.photos.clear_all_thumb_paths()
            db.caches.preview_clear_all()


def _trash_catalog(plan: Plan) -> None:
    path = _path("database")
    if any(os.path.lexists(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal")):
        raise ValueError("Catalog files are still open. The catalog and settings were kept.")
    for item, info in plan.files["catalog"].items():
        if _identity(item)[:2] != info[:2]:
            raise ValueError(f"File changed during cleanup: {item}")
    send2trash([str(item) for item in plan.files["catalog"]])


def cleanup(request: str) -> JsonDict:
    """Rebuild the entire plan under both locks before applying any deletion."""
    if os.path.lexists(migration_journal()):
        raise ValueError("Finish storage migration before uninstalling.")
    if _linked(_path("data")) or _linked(_path("database")) or not _path("database").is_file():
        raise ValueError("Review the missing or linked catalog manually.")
    apply = request != "preview"
    selection = json.loads(request) if apply else {}
    if not isinstance(selection, dict):
        raise ValueError("Invalid cleanup request.")
    if apply and runtime.acquire_single_instance(os.getpid())[0] != "acquired":
        raise ValueError("Quit all other Vireo servers before cleanup.")
    try:
        if not DOWNLOAD_LOCK.acquire(blocking=False):
            raise ValueError("Wait for model downloads to finish.")
        try:
            with Database(default_path("database"), initialize_schema=False) as db:
                plan = _measure(db)
                if not apply:
                    return plan.summary()
                _apply(db, plan, selection)
            if "catalog" in selection["selected"]:
                _trash_catalog(plan)
            return {"ok": True}
        finally:
            DOWNLOAD_LOCK.release()
    finally:
        if apply:
            runtime.release_single_instance()


def run_cleanup(request: str) -> int:
    try:
        result = cleanup(request)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error) as exc:
        print(json.dumps({"error": str(exc)}))
        return 1
    print(json.dumps(result))
    return 0
