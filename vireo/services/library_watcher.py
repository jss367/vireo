"""Coordinate discovery and frozen import batches for one open catalog."""
from __future__ import annotations

import logging
import sqlite3
import threading
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

import dir_listing_cache
from db import Database
from image_loader import load_image
from job_runner.lineage import JobLineage
from job_runner.options import JobVisibility
from job_runner.work_control import JobCancelled, repeat_on_pause
from library_view import digest
from new_images import count_new_images_for_workspace
from services.imports import ImportFailure
from services.library_sources import configure, exclusions, identity, inside, stamp

if TYPE_CHECKING:
    from services.imports import ImportService
    from services.service_types import JobDict, JsonDict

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
        self.delay = 15
        while not self.stopped.is_set():
            self.wake.wait(self.delay)
            self.wake.clear()
            if self.stopped.is_set():
                return
            self.delay = 120
            completed = None
            try:
                with Database(self.service.db_path, initialize_schema=False) as db:
                    if any(s["mode"] != "paused" for s in db.library.sources()):
                        completed = threading.Event()
                        job_id = self.schedule(db.catalog_key, completed)
                if completed is not None:
                    while not self.stopped.is_set() and not completed.wait(1):
                        # A cancelled launch may never enter the worker.
                        job = self.service.get_runner().get(job_id)
                        if not job or job["status"] in {"failed", "completed", "cancelled"}:
                            break
            except (sqlite3.Error, OSError, RuntimeError):
                log.exception("Library folder check failed")

    def schedule(self, catalog: int, completed: threading.Event) -> str:
        runner = self.service.get_runner()

        def work(job: JobDict) -> JsonDict:
            try:
                return discover(job)
            finally:
                completed.set()

        def discover(job: JobDict) -> JsonDict:
            def check_source(probe: Callable[[], None]) -> JsonDict:
                def checkpoint() -> None:
                    if self.stopped.is_set():
                        raise JobCancelled()
                    probe()

                return self.check(db, source["id"], automatic=True, checkpoint=checkpoint)

            with Database(self.service.db_path, initialize_schema=False) as db:
                db.verify_catalog_key(catalog)
                sources = [s for s in db.library.sources() if s["mode"] != "paused"]
                errors, changed, checked = [], 0, 0
                self.delay = 120
                for source in sources:
                    if self.stopped.is_set() or runner.is_cancelled(job["id"]):
                        raise JobCancelled()
                    runner.push_event(job["id"], "progress", dict(phase="Looking for new photos",
                        current=checked, total=len(sources), unit="folders", current_file=source["path"]))
                    try:
                        result = repeat_on_pause(runner, job["id"], check_source)
                        if result.get("waiting"):
                            self.delay = 20
                        if result["message"] != source.get("status") and result.get("count"):
                            changed += 1
                        checked += 1
                    except (OSError, ValueError) as exc:
                        errors.append(f"{source['path']} — {exc}")
                runner.push_event(job["id"], "progress", dict(phase="Checked Library folders",
                    current=checked, total=len(sources), unit="folders", current_file=""))
                return dict(ok=not errors, errors=errors, noop=not changed and not errors,
                            summary=f"Checked {checked} of {len(sources)} folders · {changed} with new results")

        job_id, joined, _ = runner.start_singleton(
            "library-discovery", work, singleton_key=f"auto-{catalog}", workspace_id=catalog,
            lineage=JobLineage.system("Check watched Library folders for new photos"),
            visibility=JobVisibility(counts_for_badge=False), blocks_local_transitions=False,
        )
        if joined:
            completed.set()
        return job_id

    def check(self, db: Database, key: int, *, automatic: bool = False, token: str | None = None,
              checkpoint: Callable[[], None] | None = None) -> JsonDict:
        if not self.lock.acquire(blocking=False):
            raise ValueError("Another folder check is running")
        try:
            source = db.library.source_by_id(key)
            if source["mode"] == "paused":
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
                result = self._check(db, source, automatic, token, checkpoint=checkpoint)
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
               *, preview: bool = False, checkpoint: Callable[[], None] | None = None) -> JsonDict:
        from services.import_in_place import enqueue_library_batch

        key = source["id"]
        path = source["path"]
        if source["identity"] != identity(path):
            raise ValueError("A different folder is mounted here. Relink the original folder.")
        skip = exclusions(db, source, self.service.config["THUMB_CACHE_DIR"])
        scan = count_new_images_for_workspace(
            db, db.catalog_key, sample_limit=None,
            checkpoint=checkpoint,
            library_root={**source, "exclusions": skip}, manual=not automatic,
            listing_cache=dir_listing_cache.get_shared() if automatic else None,
        )
        if checkpoint:
            checkpoint()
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
        if checkpoint:
            checkpoint()
        job = enqueue_library_batch(self.service, db, source, batch)
        if isinstance(job, ImportFailure):
            raise ValueError(job.message)
        self.previous.pop(key, None)
        return dict(job=job, count=len(batch["files"]),
                    message=f"Queued {len(batch['files'])} photos. Follow progress in Jobs.")
