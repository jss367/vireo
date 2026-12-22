"""Coordinate discovery and frozen import batches for one open catalog."""
from __future__ import annotations

import logging
import sqlite3
import threading
import time
from typing import TYPE_CHECKING

import dir_listing_cache
from db import Database
from image_loader import load_image
from library_view import digest
from new_images import count_new_images_for_workspace
from services.imports import ImportFailure
from services.library_sources import configure, exclusions, identity, inside, stamp

if TYPE_CHECKING:
    from services.imports import ImportService
    from services.service_types import JsonDict

log = logging.getLogger(__name__)
BATCH = 500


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
                if any(job["type"] in ("import", "import-in-place")
                       and job["status"] in ("running", "queued", "paused")
                       for job in self.service.get_runner().list_jobs()):
                    raise ValueError("Waiting for an import to finish. Check again when it completes.")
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

    def _candidate_files(self, db: Database, paths: list[str]) -> tuple[JsonDict, int, int]:
        """Fill one batch without letting unlinked catalog records block later files."""
        files: JsonDict = {}
        skipped = occupied = 0
        ordered = sorted(paths)
        for start in range(0, len(ordered), BATCH):
            chunk = ordered[start:start + BATCH]
            existing = db.library.existing_files(chunk)
            occupied += len(existing)
            for filename in chunk:
                if filename in existing:
                    continue
                try:
                    current = stamp(filename)
                    if self.unreadable.get(filename) == current:
                        skipped += 1
                        continue
                    files[filename] = current
                    if len(files) == BATCH:
                        return files, occupied, skipped
                except (OSError, ValueError):
                    skipped += 1
        return files, occupied, skipped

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
        files, occupied, skipped = self._candidate_files(db, scan["sample"])
        batch = dict(id=key, revision=source["revision"], files=files)
        receipt = digest(batch)
        if not preview:
            self.previous[key] = source["revision"], now, files
        message = f"{scan['new_count'] - occupied} new photos"
        if occupied:
            message += f" · {occupied} existing records need review"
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
