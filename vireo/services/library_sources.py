"""Catalog folder discovery. Only explicitly enabled sources can schedule work."""
from __future__ import annotations

import json
import logging
import os
import sqlite3
import stat
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING

import dir_listing_cache
import volume_reachability
from app_paths import media_root
from db import Database
from image_loader import is_excluded_scan_path, load_image
from library_view import canonical, digest, positive
from new_images import count_new_images_for_workspace
from services.imports import ImportFailure

if TYPE_CHECKING:
    from services.imports import ImportService
    from services.service_types import JsonDict

log = logging.getLogger(__name__)
BATCH = 500


def identity(path: str) -> str:
    if not volume_reachability.get_shared().check(path)[1] or is_excluded_scan_path(path):
        raise ValueError("Folder is offline or inside a managed package")
    info = os.stat(path)
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("Choose a folder")
    return canonical([info.st_dev, info.st_ino])


def inside(path: str, parent: str) -> bool:
    try:
        return os.path.commonpath([os.path.normcase(path), os.path.normcase(parent)]) == os.path.normcase(parent)
    except ValueError:
        return False


def configure(db: Database, body: JsonDict, *, preview: bool = False) -> JsonDict:
    key = positive(body["id"]) if "id" in body else None
    mode = body.get("mode", "review")
    recursive = body.get("recursive", True)
    if mode not in ("review", "auto", "paused") or not isinstance(recursive, bool):
        raise ValueError("Choose a folder policy")
    process = positive(body["process_id"]) if body.get("process_id") is not None else None
    raw = body.get("path")
    if not isinstance(raw, str) or not os.path.isabs(raw) or is_excluded_scan_path(raw):
        raise ValueError("Choose an absolute folder path outside managed packages")
    path = os.path.realpath(raw)
    if os.path.dirname(path) == path:
        raise ValueError("Choose a photo folder below the filesystem root")
    exclusions = body.get("exclusions", [])
    if not isinstance(exclusions, list):
        raise ValueError("Expected a list of excluded subfolders")
    skip = []
    for entry in exclusions:
        if not isinstance(entry, str) or not entry or os.path.isabs(entry) or ".." in Path(entry).parts:
            raise ValueError("Enter subfolders relative to this folder")
        child = os.path.realpath(os.path.join(path, entry))
        if child == path or not inside(child, path):
            raise ValueError("Exclusions must be inside this folder")
        skip.append(os.path.relpath(child, path))
    old = db.library.source_by_id(key) if key else None
    signature = old["identity"] if old and mode == "paused" and old["path"] == path else identity(path)
    if old and signature != old["identity"] and body.get("relink") is not True:
        raise ValueError("The folder has changed. Verify the original location and relink it.")
    source = dict(path=path, identity=signature, mode=mode, recursive=recursive, exclusions=canonical(skip),
                  process_id=process, import_context=(old and old["import_context"]) or db.require_workspace_id())
    with db.transaction(immediate=True):
        if old and db.library.source_by_id(key)["revision"] != body.get("revision"):
            raise ValueError("Folder settings changed. Reopen Library folders.")
        for row in db.library.sources():
            if row["id"] != key and (inside(path, row["path"]) or inside(row["path"], path)
                                     or signature == row["identity"]):
                raise ValueError(f"Overlaps an existing library folder: {row['path']}")
        if preview:
            return dict(source, id=key or 0, revision=body.get("revision", 0))
        if "coverage" in body and digest(source) != body["coverage"]:
            raise ValueError("Folder changed. Preview it again.")
        key = db.library.configure_source(key, source)
    return db.library.source_by_id(key)


def stamp(path: str) -> tuple[int, ...]:
    info = os.stat(path, follow_symlinks=False)
    if not info.st_size or not stat.S_ISREG(info.st_mode) or os.path.realpath(path) != path:
        raise ValueError("File is empty, a link, or unavailable")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def exclusions(db: Database, source: JsonDict, cache: str) -> list[str]:
    root = source["path"]
    skip = [os.path.join(root, name) for name in json.loads(source["exclusions"])]
    data = media_root(cache)
    if inside(data, root) and data != root:
        skip.append(data)
    for candidate in [*db.library.outputs(), cache]:
        if not isinstance(candidate, str) or not os.path.isabs(candidate):
            continue
        path = os.path.normpath(candidate)
        if inside(root, path):
            raise ValueError("This folder overlaps a known output or cache. Choose a separate originals folder.")
        if inside(path, root):
            skip.append(path)
    return skip


def reserve_output(db: Database, destination: str) -> None:
    """Exclude outputs before the first file is created, even across restarts."""
    if not destination:
        return
    path = os.path.realpath(destination)
    with db.transaction(immediate=True):
        for row in db.library.sources():
            if inside(row["path"], path):
                raise ValueError("Choose an output folder separate from your library folders.")
            if inside(path, row["path"]) and next(iter(db.library.catalog_paths(path)), None):
                raise ValueError("This folder contains originals. Choose a dedicated output folder.")
        db.library.register_output(path)


def validate_batch(db: Database, batch: JsonDict, cache: str) -> None:
    source = db.library.source_by_id(batch["id"])
    root = source["path"]
    if (source["revision"] != batch["revision"] or source["mode"] == "paused"
            or source["identity"] != identity(root)):
        raise ValueError("Folder changed or paused. Check it again.")
    skip = exclusions(db, source, cache)
    if db.library.existing_files(batch["files"]):
        raise ValueError("Files were imported elsewhere. Check again.")
    for path, before in batch["files"].items():
        if (not inside(path, root) or any(inside(path, parent) for parent in skip)
                or stamp(path) != before or is_excluded_scan_path(path)):
            raise ValueError("Files changed while waiting. Check this folder again.")


class LibrarySources:
    """One scanner per app. A review is bound to the observed paths and file identities."""

    def __init__(self, service: ImportService) -> None:
        self.service = service
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.wake = threading.Event()
        self.unreadable: dict[str, tuple[int, ...]] = {}
        self.previous: dict[int, tuple[int, float, JsonDict]] = {}

    def start(self) -> None:
        threading.Thread(target=self._run, daemon=True, name="Library folders").start()

    def _run(self) -> None:
        delay = 15
        while not self.stopped.is_set():
            self.wake.wait(delay)
            self.wake.clear()
            if self.stopped.is_set():
                return
            delay = 120
            try:
                with Database(self.service.db_path, initialize_schema=False) as db:
                    for source in db.library.sources():
                        if self.stopped.is_set():
                            return
                        if source["mode"] == "paused" or not source["import_context"]:
                            continue
                        db.set_active_workspace(source["import_context"])
                        try:
                            result = self.check(db, source["id"], automatic=True)
                            if result.get("waiting"):
                                delay = 20
                        except (ValueError, OSError) as exc:
                            log.info("Library folder %s deferred: %s", source["id"], exc)
            except (sqlite3.Error, OSError, RuntimeError):
                log.exception("Library folder check failed")

    def check(self, db: Database, key: int, *, automatic: bool = False, token: str | None = None) -> JsonDict:
        if not self.lock.acquire(blocking=False):
            raise ValueError("Another folder check is running")
        try:
            source = db.library.source_by_id(key)
            if source["mode"] == "paused" or not source["import_context"]:
                raise ValueError("Resume this folder before checking it")
            if source["job"]:
                job = self.service.get_runner().get(source["job"])
                if job and job["status"] not in ("completed", "cancelled", "failed"):
                    return {"message": "Import in progress", "job": source["job"]}
            try:
                result = self._check(db, source, automatic, token)
            except (OSError, ValueError) as exc:
                with db.transaction():
                    db.library.source_result(source, time.time(), str(exc), None)
                raise
            with db.transaction():
                db.library.source_result(source, time.time(), result["message"], result.get("job"))
            return result
        finally:
            self.lock.release()

    def preview(self, db: Database, body: JsonDict) -> JsonDict:
        source = configure(db, body, preview=True)
        if not self.lock.acquire(blocking=False):
            raise ValueError("Another folder check is running")
        try:
            report = self._check(db, source, False, None, preview=True)
            report["coverage"] = digest({k: v for k, v in source.items() if k not in ("id", "revision")})
            return report
        finally:
            self.lock.release()

    def _check(self, db: Database, source: JsonDict, automatic: bool, token: str | None,
               *, preview: bool = False) -> JsonDict:
        from services.import_in_place import enqueue_library_batch

        key = source["id"]
        path = source["path"]
        if source["identity"] != identity(path):
            raise ValueError("A different folder is mounted here. Relink the original folder.")
        skip = exclusions(db, source, self.service.config["THUMB_CACHE_DIR"])
        scan = count_new_images_for_workspace(
            db, source["import_context"], sample_limit=None,
            library_root={**source, "exclusions": skip}, manual=not automatic,
            listing_cache=dir_listing_cache.get_shared() if automatic else None,
        )
        if scan["unreachable_roots"] or scan["incomplete_roots"]:
            raise ValueError("Folder unavailable or partially checked. No files added.")
        now = time.monotonic()
        revision, last, previous = self.previous.get(key, (0, 0., {}))
        files: JsonDict = {}
        skipped = 0
        for filename in sorted(scan["sample"]):
            if len(files) == BATCH:
                break
            try:
                current = stamp(filename)
                if self.unreadable.get(filename) == current:
                    skipped += 1
                    continue
                files[filename] = current
            except (OSError, ValueError):
                skipped += 1
        occupied = db.library.existing_files(files)
        for filename in occupied:
            del files[filename]
        batch = dict(id=key, revision=source["revision"], files=files)
        receipt = digest(batch)
        if not preview:
            self.previous[key] = source["revision"], now, files
        message = f"{scan['new_count']} new photos"
        if occupied:
            message += f" · {len(occupied)} existing records need review"
        if skipped:
            message += f" · {skipped} unreadable or incomplete"
        if scan["local_copy_excluded"]:
            message += f" · {len(scan['local_copy_excluded'])} excluded folders"
        result: JsonDict = dict(message=message, count=len(files), token=receipt, sample=list(files)[:5])
        if preview:
            known = sum(1 for r in db.library.catalog_paths(path)
                     if (source["recursive"] or r["folder_path"] == path)
                     and not any(inside(r["folder_path"], s) for s in skip))
            return dict(result, existing=known, excluded=skip)
        if token is not None and token != receipt:
            raise ValueError("The files or settings changed. Check again before adding.")
        if not files or (token is None and not (automatic and source["mode"] == "auto")):
            return result
        if automatic:
            batch["files"] = {p: s for p, s in files.items()
                              if revision == source["revision"] and now - last >= 10 and previous.get(p) == s}
            if not batch["files"]:
                return dict(result, waiting=True, message=message + " · waiting for copies to finish")
            for filename, current in list(batch["files"].items()):
                if self.stopped.is_set():
                    raise ValueError("Library is closing")
                if load_image(filename, max_size=64) is None:
                    self.unreadable[filename] = current
                    del batch["files"][filename]
            if not batch["files"]:
                return dict(result, message=message + " · could not decode images. Check the originals.")
        if self.stopped.is_set():
            raise ValueError("Library is closing")
        job = enqueue_library_batch(self.service, db, source, batch)
        if isinstance(job, ImportFailure):
            raise ValueError(job.message)
        self.previous.pop(key, None)
        return dict(job=job, message=f"Queued {len(batch['files'])} photos. Follow progress in Jobs.")
