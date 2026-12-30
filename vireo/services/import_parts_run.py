"""The ``import-parts`` job: one import carried out as several smaller ones.

For each part the job starts an ordinary import, which chains its own
processing and NAS transfer, and follows those jobs until the part has left
this computer. Only then does it measure the disk again and choose the next
part. It copies, moves and deletes nothing itself.

It stops, and names what the user has to do, when a part does not import
completely, when a part's photos stay on this computer, when the source or the
NAS changes, or when the space runs out. A failed Process run does not stop
it: those photos still reach the NAS. Photos in parts that never started are
counted in ``photos_remaining``, and ``import_parts.continue_import`` picks
them up.

The card verdict covers the whole source. It is safe to format only when every
file on it is in a part whose import verified it, no XMP sidecar was left
behind, and the source still matches what was planned.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from app_paths import media_root
from db import Database
from disk_space_watch import read_disks, space_warning, tightest_disk
from import_job.part_plan import ImportPart, build_units, next_part
from import_job.result import _import_partial_scope
from import_job.snapshots import _capture_source_snapshots
from import_job.state import ImportParams
from ingest import _allowed_source_extensions, _source_file_timestamps, discover_source_files
from job_runner.reservations import WorkspaceBusyError
from local_processing import MIN_PART_BYTES, directory_bytes, format_bytes, max_source_bytes, usable_bytes
from services.import_part_archive import archive_checks, verify_archive
from services.import_photos import PartLaunch, enqueue_import_photos
from services.imports import ImportFailure, _import_failed_before_start, import_photos_ok
from sidecar_identity import is_sidecar_name, photo_sidecars

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from pathlib import Path

    from import_job.part_plan import PartUnit
    from jobs import JobRunner
    from services.imports import ImportService
    from services.service_types import JobDict, JsonDict

log = logging.getLogger(__name__)

PARTS_JOB_TYPE = "import-parts"

POLL_SECONDS = 1.0
# How long to wait for a finished part's space to show up as free.
SPACE_WAIT_SECONDS = 300.0

_LIVE = ("queued", "running", "pausing", "paused")
_COUNTS = ("copied", "verified", "skipped_duplicate", "unverified_duplicate", "failed")


class _Stopped(RuntimeError):
    """The remaining parts must not start; the message says why."""


class _Cancelled(Exception):
    """The user cancelled the split import."""


# What can end a part: a stop this job words itself, or the disk, the catalog
# or the runner failing underneath it.
_FAILURES = (OSError, sqlite3.Error, ValueError, RuntimeError)


@dataclass
class _Source:
    """The source as it was when the parts were planned."""

    files: list[Path]
    stats: dict[str, tuple[int, int]]
    snapshots: JsonDict
    selected: set[str]
    vanished: int
    errors: list[str]


@dataclass
class _Progress:
    """What the parts have done so far, as the result reports it."""

    counts: dict[str, int] = field(default_factory=lambda: dict.fromkeys(_COUNTS, 0))
    folders: dict[str, dict[str, int]] = field(default_factory=dict)
    photo_ids: set[int] = field(default_factory=set)
    parts: list[JsonDict] = field(default_factory=list)
    tagging: JsonDict = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    unsafe_files: list[JsonDict] = field(default_factory=list)
    notices: list[str] = field(default_factory=list)
    sidecar_failures: list[str] = field(default_factory=list)
    started: set[str] = field(default_factory=set)
    verified_paths: set[str] = field(default_factory=set)
    finished_files: int = 0

    def add_import(self, number: int, result: JsonDict) -> None:
        """Fold one part's import result into the totals."""
        for key in _COUNTS:
            self.counts[key] += int(result.get(key) or 0)
        for folder, counts in (result.get("folders") or {}).items():
            merged = self.folders.setdefault(folder, dict.fromkeys(counts, 0))
            for key, count in counts.items():
                merged[key] = merged.get(key, 0) + count
        self.photo_ids.update(carried_scope({}, result))
        self.sidecar_failures += result.get("sidecar_failures") or []
        if notice := result.get("working_copy_notice"):
            self.notices.append(f"Part {number}: {notice}")
        _merge_tagging(self.tagging, result.get("tagging") or {})


@dataclass(frozen=True)
class UnfinishedPart:
    """A part whose import was cancelled or interrupted, with files it already copied."""

    import_job_id: str
    paths: list[str]
    photo_ids: list[int]


def earlier_imports(db: Database, parts_job_ids: list[str]) -> list[sqlite3.Row]:
    """The parts' imports of earlier runs that got as far as copying, oldest first."""
    return [row for job_id in parts_job_ids for row in db.job_history.followers(job_id, "import")
            if not _import_failed_before_start(_decoded(row["result"]))]


def unfinished_part(db: Database, parts_job_ids: list[str]) -> UnfinishedPart | None:
    """The part an earlier run was still copying when it stopped, if its copies remain.

    Its import is resumed, so the copies in its staging folder are adopted
    instead of being left behind.
    """
    imports = earlier_imports(db, parts_job_ids)
    if not imports or not _is_unfinished(imports[-1]) or _completed_retry(db, imports[-1]):
        return None
    config, result = _decoded(imports[-1]["config"]), _decoded(imports[-1]["result"])
    staged = directory_bytes(config["managed_staging"]["destination"])
    if not staged:
        return None
    return UnfinishedPart(
        imports[-1]["id"], config["include_paths"], sorted(carried_scope(config, result)))


def carried_scope(config: JsonDict, result: JsonDict) -> set[int]:
    """Every photo an import landed, recovered, or took over from the run it retried."""
    return {photo_id for ids in (
        config.get("carry_photo_ids"), result.get("photo_ids"),
        result.get("carried_photo_ids"), result.get("recovered_photo_ids"),
    ) for photo_id in ids or []}


def _is_unfinished(row: sqlite3.Row) -> bool:
    result = _decoded(row["result"])
    return bool(row["status"] == "cancelled" or result.get("cancelled") or result.get("interrupted"))


def _completed_retry(db: Database, row: sqlite3.Row) -> JsonDict | None:
    """The result of a later retry that imported every photo of this part."""
    selected = set(_decoded(row["config"])["include_paths"])
    for retry in db.job_history.terminal_import_lineage(row["workspace_id"], row["id"], row["id"], []):
        result = _decoded(retry["result"])
        if (retry["id"] != row["id"] and not _is_unfinished(retry) and import_photos_ok(result)
                and set(_decoded(retry["config"]).get("include_paths") or []) == selected
                and result.get("copied", 0) + result.get("skipped_duplicate", 0) == len(selected)):
            return result
    return None


def incomplete_part(db: Database, earlier: list[str]) -> str | None:
    """A failed copy needs its own full retry before the remaining parts can start."""
    for row in earlier_imports(db, earlier):
        if not _is_unfinished(row) and not import_photos_ok(_decoded(row["result"])) and not _completed_retry(db, row):
            return row["id"]
    return None


def _merge_tagging(total: JsonDict, part: JsonDict) -> None:
    for key, value in part.items():
        if isinstance(value, bool) or key not in total:
            total[key] = list(value) if isinstance(value, list) else value
        elif isinstance(value, int) or key == "errors":
            total[key] += value


def request_body(config: JsonDict) -> JsonDict:
    """Rebuild the import request a split import's config was made from."""
    body = {key: config[key] for key in (
        "sources", "folder_template", "file_types", "skip_duplicates", "verify_by_hash",
        "trust_likely_duplicates", "recursive", "after_import", "tags", "location_choices",
        "allow_missing_exiftool",
    )}
    body["local_processing"] = True
    if config.get("remote_target_id"):
        body["remote_target_id"] = config["remote_target_id"]
        body["remote_subpath"] = config.get("remote_subpath") or ""
    else:
        body["destination"] = config["destination"]
    return body


class PartsRun:
    """The background work of one split import."""

    def __init__(self, service: ImportService, runner: JobRunner, config: JsonDict) -> None:
        self.service = service
        self.runner = runner
        self.config = config
        self.staging = media_root(service.config["THUMB_CACHE_DIR"])
        self.done = _Progress()
        self.job: JobDict = {}
        self.units: list[PartUnit] = []
        self.source: _Source | None = None
        self.stage = ""
        self.planned = False
        self.collection: tuple[int, str] | None = None
        self.unfinished: UnfinishedPart | None = None
        self.resumed_units = 0
        self.earlier_checks: dict[str, str] = {}
        self.earlier_paths: set[str] = set()

    # -- The run -------------------------------------------------------------

    def work(self, job: JobDict) -> JsonDict:
        self.job = job
        self.runner.set_steps(job["id"], [{"id": "plan", "label": "Plan the parts"}])
        self.runner.update_step(job["id"], "plan", status="running")
        cancelled = False
        with Database(self.service.db_path) as db:
            db.verify_catalog_key(self.config["workspace_id"])
            try:
                self.source = self._read_source()
                self._check_same_source(self.source)
                self._recall_earlier_parts(db)
                self._plan_units(self.source)
                while self.units:
                    self._run_part(db)
                self._group_all(db)
                if self.earlier_checks:
                    self._report("Verifying earlier parts on the NAS")
                    self._verify(db, self.earlier_checks)
                    self.done.verified_paths.update(self.earlier_paths)
            except _Cancelled:
                cancelled = True
            except _FAILURES as failure:
                # Returned rather than raised, so the result still says which
                # photos are left.
                if not isinstance(failure, _Stopped):
                    log.exception("Split import %s stopped", job["id"])
                self.done.errors.append(str(failure))
            return self._result(db, cancelled)

    def _checkpoint(self) -> None:
        if self.runner.cancellation_requested(self.job["id"]):
            raise _Cancelled

    def _sleep(self) -> None:
        self._checkpoint()
        threading.Event().wait(POLL_SECONDS)
        self._checkpoint()

    # -- Planning ------------------------------------------------------------

    def _discover(self, errors: list[str]) -> list[Path]:
        """Every photo and XMP sidecar on the source, each once."""
        extensions = [*_allowed_source_extensions(self.config["file_types"]), ".xmp"]
        found: dict[Path, None] = {}
        for source in self.config["sources"]:
            self._checkpoint()
            found.update(dict.fromkeys(discover_source_files(
                source, extensions, recursive=self.config["recursive"],
                onerror=lambda exc: errors.append(f"Could not read part of the source: {exc}"),
            )))
        return list(found)

    def _read_source(self) -> _Source:
        self._report("Reading the source")
        errors: list[str] = []
        found = self._discover(errors)
        files = [path for path in found if not is_sidecar_name(path.name)]
        stats = {}
        for path in files:
            try:
                stat = path.stat()
            except OSError as exc:
                raise _Stopped(f"Could not read {path}: {exc}") from exc
            stats[str(path)] = (stat.st_size, stat.st_mtime_ns)
        chosen = self.config.get("include_paths")
        selected = set(stats) if chosen is None else set(chosen) & set(stats)
        return _Source(
            files=files, stats=stats, selected=selected, errors=errors,
            snapshots=_capture_source_snapshots(found, self.config["sources"]),
            vanished=0 if chosen is None else len(set(chosen) - set(stats)),
        )

    def _check_same_source(self, source: _Source) -> None:
        planned = self.config.get("source_snapshots")
        if planned and planned != source.snapshots:
            raise _Stopped(
                "The source changed since this import stopped, so Vireo cannot tell which photos were left. "
                "Start a new import. Photos already in the library are skipped as duplicates.")

    def _recall_earlier_parts(self, db: Database) -> None:
        """Count the parts of the stopped runs this one continues."""
        for row in earlier_imports(db, self.config["earlier_job_ids"]):
            config, result = _decoded(row["config"]), _decoded(row["result"])
            retried = _completed_retry(db, row) if _is_unfinished(row) or not import_photos_ok(result) else None
            paths = set(config["include_paths"])
            if paths <= self.done.started or (retried is None and _is_unfinished(row)):
                continue
            result = retried or result
            if not import_photos_ok(result):
                raise _Stopped(f"Retry the failed part in Jobs ({row['id']}) before continuing.")
            self.done.photo_ids.update(carried_scope(config, result))
            self.done.started |= paths
            self.done.finished_files += len(paths)
            if result.get("part_verified"):
                checks = archive_checks(self.config["destination"], config["managed_staging"]["destination"],
                                        paths, result, just_moved=False)
                for path, digest in checks.items():
                    if self.earlier_checks.setdefault(path, digest) != digest:
                        raise _Stopped(f"Conflicting NAS copies for {path}. Keep the card.")
                self.earlier_paths.update(paths)
            self.done.parts.append({
                "number": len(self.done.parts) + 1, "photos": len(paths), "import_job_id": row["id"],
                "outcome": "Imported by an earlier run", "staging": config["managed_staging"]["destination"],
            })
        self.unfinished = unfinished_part(db, self.config["earlier_job_ids"])

    def _plan_units(self, source: _Source) -> None:
        waiting = [path for path in source.files
                   if str(path) in source.selected and str(path) not in self.done.started]
        if not waiting:
            raise _Stopped("No photos are left to import. Preview the source again.")
        self._report("Reading capture times")
        times = _source_file_timestamps(waiting, pause_callback=self._checkpoint)
        resumed = set(self.unfinished.paths) if self.unfinished else set()
        first, rest = (
            build_units(
                {path: source.stats[str(path)][0] for path in waiting if (str(path) in resumed) is chosen},
                times, self.config["folder_template"])
            for chosen in (True, False))
        self.units = first + rest
        self.resumed_units = len(first)
        self.planned = True
        self.runner.update_step(
            self.job["id"], "plan", status="completed",
            summary=f"{len(waiting):,} photos, {format_bytes(self._bytes_left())}")
        self._save()

    def _bytes_left(self) -> int:
        if not self.planned:
            return self.config.get("bytes_remaining") or 0
        return sum(unit.size for unit in self.units)

    # -- One part ------------------------------------------------------------

    def _run_part(self, db: Database) -> None:
        # A resumed part keeps the files and the room it already has.
        resume, self.unfinished = (self.unfinished if self.resumed_units else None), None
        if not resume:
            self._prepare_part_space(db)
        count = self.resumed_units if resume else next_part(self.units, self._wait_for_space())
        if not count:
            raise _Stopped(self._no_space_message())
        paths = [path for unit in self.units[:count] for path in unit.paths]
        number = len(self.done.parts) + 1
        size = sum(unit.size for unit in self.units[:count])
        part = {"number": number, "photos": len(paths), "bytes": size, "outcome": "Running"}
        step = f"part-{number}"
        self.stage = f"Part {number}"
        if (total := self.config["estimated_parts"]) and number <= total:
            self.stage += f" of about {total}"
        self.runner.append_step(
            self.job["id"], step, f"Part {number}: {len(paths):,} photos, {format_bytes(size)}", status="pending")
        self.runner.update_step(self.job["id"], step, status="running")
        self.done.parts.append(part)
        try:
            self._check_part_source(paths)
            import_job = self._import_part(db, part, paths, count, resume)
            self._follow_to_nas(db, part, import_job)
            self._verify(db, archive_checks(
                self.config["destination"], part.get("staging", ""), set(paths), import_job["result"],
                just_moved=bool(part.get("move_job_ids")),
            ))
            if import_job["result"].get("part_verified"):
                self.done.verified_paths.update(paths)
        except (_Cancelled, *_FAILURES) as end:
            stopped = not isinstance(end, _Cancelled)
            part["outcome"] = str(end) if stopped else (
                "Its processing and NAS transfer continue as their own jobs" if part.get("imported")
                else "Cancelled. Importing the remaining photos picks up where it stopped")
            self.runner.update_step(
                self.job["id"], step, status="failed" if stopped else "cancelled",
                summary=None if stopped else part["outcome"], error=str(end) if stopped else None,
                error_count=int(stopped))
            raise
        self.done.finished_files += len(paths)
        warning = part.get("processing_error")
        part["outcome"] = "On the NAS" + (", but not fully processed" if warning else "")
        self.runner.update_step(
            self.job["id"], step, status="failed" if warning else "completed",
            summary=part["outcome"], error=warning, error_count=int(bool(warning)))
        self._save()

    def _verify(self, db: Database, checks: dict[str, str]) -> None:
        if not checks:
            return
        self._check_nas()
        try:
            verify_archive(db, self.service, self.config, checks,
                           lambda: self.runner.cancellation_requested(self.job["id"]))
        except (OSError, ValueError, RuntimeError) as exc:
            self._checkpoint()
            raise _Stopped(f"Could not verify the NAS archive. Keep the card. {exc}") from exc
        self._checkpoint()

    def _prepare_part_space(self, db: Database) -> None:
        """Make room for a viable part without clearing the cache for a whole card."""
        from local_processing import RESERVED_FREE_BYTES, estimate_required_bytes
        from working_copy_cache import make_room

        target = max(self.units[0].size, min(MIN_PART_BYTES, self._bytes_left()))
        make_room(db, self.staging, self.staging, estimate_required_bytes(target), RESERVED_FREE_BYTES)

    def _wait_for_space(self) -> int:
        """How many source bytes fit now; waits for a finished part's space to come back."""
        needed = min(MIN_PART_BYTES, self._bytes_left())
        deadline = time.monotonic() + SPACE_WAIT_SECONDS
        while True:
            capacity = max_source_bytes(usable_bytes(self.staging))
            fits = capacity >= needed and next_part(self.units, capacity) > 0
            freeing = any("bytes" in part for part in self.done.parts)
            if fits or not freeing or time.monotonic() >= deadline:
                return capacity if fits else 0
            self._report("Waiting for the space the last part used to become free")
            self._sleep()

    def _no_space_message(self) -> str:
        return (
            f"This computer has {format_bytes(usable_bytes(self.staging))} it can use, which is too little for "
            f"another part. {self._photos_left():,} photos were not imported. Free up space, then import the "
            "remaining photos. On a Mac, Time Machine snapshots can hold the space of deleted files for up to a day."
        )

    def _photos_left(self) -> int:
        """Photos in parts that never started; a continued run knows the count before it plans."""
        if not self.planned:
            return self.config.get("photos_remaining") or 0
        return sum(len(unit.paths) for unit in self.units)

    def _check_part_source(self, paths: Iterable[str]) -> None:
        """Refuse a part whose files are not the ones that were planned."""
        assert self.source is not None
        for path in paths:
            try:
                stat = os.stat(path)
            except OSError as exc:
                raise _Stopped(
                    f"Vireo can no longer read {path}. Reconnect the source, then import the remaining photos."
                ) from exc
            if (stat.st_size, stat.st_mtime_ns) != self.source.stats[path]:
                raise _Stopped(f"{path} changed since this import started. Start a new import for the remaining photos.")

    def _import_part(
        self, db: Database, part: JsonDict, paths: list[str], count: int, resume: UnfinishedPart | None,
    ) -> JobDict:
        """Run the part's import; its photos are processed and moved by the jobs it chains."""
        job_id = self._launch(db, part["number"], paths, resume)
        part["import_job_id"] = job_id
        self._save()
        try:
            finished = self._follow(db, job_id, "copying and cataloging")
        except _Cancelled:
            self.runner.cancel_job(job_id)
            finished = self._follow(db, job_id, "stopping", ignore_cancel=True)
            self._record_import(part, paths, finished, count)
            raise
        self._record_import(part, paths, finished, count)
        result = finished["result"]
        if result.get("cancelled") or finished["status"] == "cancelled":
            raise _Stopped(f"The import of part {part['number']} was cancelled." + self._then_continue())
        if _import_failed_before_start(result):
            raise _Stopped(f"Part {part['number']} could not start: {result.get('error') or 'unknown error'}")
        if not import_photos_ok(result):
            reason = result.get("error") or "; ".join((result.get("errors") or [])[:3]) or "unknown error"
            raise _Stopped(
                f"Part {part['number']} did not import completely ({reason}). Retry it from its own import job."
                + self._then_continue())
        return finished

    def _launch(self, db: Database, number: int, paths: list[str], resume: UnfinishedPart | None) -> str:
        """Start the part's import, as a retry of the one it resumes."""
        assert self.source is not None
        body = {
            **request_body(self.config), "include_paths": paths,
            "previewed_count": len(self.source.files), "checked_count": len(paths),
        }
        if resume:
            body.update(parent_import_job_id=resume.import_job_id, carry_photo_ids=resume.photo_ids)
        launch = PartLaunch(ImportPart(number, len(self.source.files)), self.job["id"], self.config)
        self._check_nas()
        outcome = self._when_free(lambda: enqueue_import_photos(self.service, db, body, launch))
        if isinstance(outcome, ImportFailure):
            raise _Stopped(f"Part {number} could not start: {outcome.message}")
        return outcome["job_id"]

    def _when_free[T](self, start: Callable[[], T]) -> T:
        """Start a job, waiting while a transfer the user started holds the library."""
        while True:
            try:
                return start()
            except WorkspaceBusyError as busy:
                self._report(f"{self.stage}: {busy}")
                self._sleep()

    def _check_nas(self) -> None:
        """Copy a part only while the NAS it must reach is the one chosen at the start."""
        from import_staging import check_staged_mount

        if self.config.get("remote_target_id"):
            return
        mounts = self.config["destination_mounts"]
        try:
            check_staged_mount(self.config["destination"], mounts["mount_baseline"], mounts["mount_identities"])
        except ValueError as exc:
            raise _Stopped(f"{exc} Photos in parts that have not started are still on the source.") from exc

    def _record_import(self, part: JsonDict, paths: list[str], finished: JobDict, count: int) -> None:
        """Count a part's import; a part that copied nothing stays in the plan."""
        result = finished["result"]
        if _import_failed_before_start(result):
            return
        self.done.add_import(part["number"], result)
        if result.get("cancelled") or finished["status"] == "cancelled":
            return
        part["imported"] = True
        part["process_job_id"] = result.get("process_job_id")
        # The final check looks here for photos that never left this computer.
        if staging := (finished.get("config") or {}).get("managed_staging"):
            part["staging"] = staging["destination"]
        self.done.started |= set(paths)
        del self.units[:count]
        if not result.get("part_verified"):
            # The line about other parts is this job's to settle.
            self.done.unsafe_files += [
                entry for entry in result.get("unsafe_files") or []
                if not entry["path"].startswith(f"Part {part['number']} of")
            ]
        self._save()

    def _then_continue(self) -> str:
        left = self._photos_left()
        return f" Then import the remaining {left:,} photos." if left else ""

    # -- Following the part's own jobs ---------------------------------------

    def _follow_to_nas(self, db: Database, part: JsonDict, import_job: JobDict) -> None:
        """Wait until the part's photos are processed and verified on the NAS."""
        result = import_job["result"]
        if not (carried_scope({}, result) or result.get("process_job_id")):
            return  # Every file was already in the library, so nothing was copied.
        process_id = result.get("process_job_id")
        source_job = import_job["id"]
        # The job that started the transfers records any folder whose transfer did not start.
        handoff = result
        if process_id:
            processed = self._follow(db, process_id, "processing")
            source_job = process_id
            handoff = processed["result"]
            if processed["status"] != "completed":
                part["processing_error"] = (
                    f"Processing of part {part['number']} {processed['status']}: "
                    f"{_job_error(processed)}")
        elif result.get("after_import_skipped"):
            part["processing_error"] = (
                f"Part {part['number']} was not processed: {result['after_import_skipped']}")
        moves = [self._follow(db, job_id, "sending to the NAS")
                 for job_id in self._jobs_after(db, source_job, "move-folder")]
        part["move_job_ids"] = [move["id"] for move in moves]
        if error := part.get("processing_error"):
            self.done.errors.append(error)
        unsent = [move for move in moves if move["status"] != "completed"]
        not_started = [str(error) for error in handoff.get("after_move_errors") or []]
        if note := handoff.get("after_move_note"):
            not_started.append(str(note))
        if moves and not unsent and not not_started:
            return
        reason = "; ".join(
            [_job_error(move) for move in unsent] + not_started) or "no transfer ran"
        raise _Stopped(
            f"Part {part['number']}'s photos did not reach the NAS ({reason}). They are still on this computer. "
            "Use Send to NAS to move them." + self._then_continue())

    def _jobs_after(self, db: Database, job_id: str, job_type: str) -> list[str]:
        live = [job["id"] for job in self.runner.list_jobs()
                if job.get("parent_job_id") == job_id and job["type"] == job_type]
        saved = [row["id"] for row in db.job_history.followers(job_id, job_type)]
        return list(dict.fromkeys(live + saved))

    def _follow(self, db: Database, job_id: str, doing: str, *, ignore_cancel: bool = False) -> JobDict:
        """Wait for a job to end, showing its progress as this job's own."""
        while True:
            current = self.runner.get(job_id)
            if current is None:
                # Finished jobs leave memory after an hour; history keeps them.
                row = db.job_history.get(job_id)
                if row is None:
                    raise _Stopped(f"Vireo lost track of the job {job_id}. Check it in Jobs.")
                current = dict(row)
            if current["status"] not in _LIVE:
                return {**current, "config": _decoded(current.get("config")), "result": _decoded(current.get("result"))}
            state = {"paused": "paused while ", "queued": "waiting to start "}.get(current["status"], "")
            inner = current.get("progress") or {}
            why = inner.get("pause_reason") if current["status"] in ("pausing", "paused") else None
            self._report(f"{self.stage}: {state}{doing}" + (f". {why}" if why else ""), inner)
            if ignore_cancel:
                threading.Event().wait(POLL_SECONDS)
            else:
                self._sleep()

    def _group_all(self, db: Database) -> None:
        """Group the whole import once, so a burst cut between parts is whole again."""
        frozen = self.config["after_import_snapshot"]
        imported = [part for part in self.done.parts if part.get("process_job_id") or "bytes" not in part]
        if frozen["skip_regroup"] or len(imported) < 2 or not self.done.photo_ids:
            return
        self.stage = "All parts"
        self.runner.append_step(self.job["id"], "group", "Group the whole import", status="pending")
        self.runner.update_step(self.job["id"], "group", status="running")
        collection_id, name = self._collection(db)
        # Every other stage already ran on each part.
        grouping = {**frozen, "skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True,
                    "eye_scoring": not frozen["skip_eye_keypoints"]}
        job_id, _warning, blocker = self._when_free(lambda: self.service.enqueue_process_job(
            db, self.runner, self.config["workspace_id"], collection_id=collection_id,
            process_id=self.config["after_import"], chained_from=self.job["id"], expanded=grouping,
        ))
        grouped = self._follow(db, job_id, "grouping") if job_id else None
        error = blocker if grouped is None else (None if grouped["status"] == "completed" else _job_error(grouped))
        if error:
            self.done.errors.append(f"The whole import could not be grouped together: {error}")
        self.runner.update_step(
            self.job["id"], "group", status="failed" if error else "completed",
            summary=None if error else f"Grouped as {name}", error=error, error_count=int(bool(error)))

    def _collection(self, db: Database) -> tuple[int, str]:
        """The collection of the whole import, created once."""
        if self.collection is None:
            self.collection = self.service._create_import_collection(
                db, sorted(self.done.photo_ids), label=" (all parts)")
        return self.collection

    # -- Reporting -----------------------------------------------------------

    def _report(self, phase: str, inner: JsonDict | None = None) -> None:
        """Publish progress: photos whose part is finished, and the current job's own count."""
        inner = inner or {}
        total = len(self.source.selected) if self.source else 0
        self.runner.push_event(self.job["id"], "progress", {
            "phase": phase, "current": self.done.finished_files, "total": total,
            "current_file": inner.get("current_file") or "",
            "phase_label": inner.get("phase") or None,
            "phase_current": inner.get("current") or None, "phase_total": inner.get("total") or None,
            "space_warning": None if inner.get("pause_reason") else space_warning(tightest_disk(read_disks([self.staging]))),
        })

    def _save(self) -> None:
        """Keep what a restart needs: the counts, the parts, and what is left."""
        self.job["partial_result"] = self._summary()
        self.runner.flush_partial_result(self.job)

    def _summary(self) -> JsonDict:
        done = self.done
        return {
            **done.counts,
            "discovered": len(self.source.files) if self.source else 0,
            "folders": done.folders,
            "parts": [dict(part) for part in done.parts],
            "photos_remaining": self._photos_left(),
            "bytes_remaining": self._bytes_left(),
            "source_snapshots": self.config.get("source_snapshots") or (
                self.source.snapshots if self.source else {}),
            "local_processing": True,
        }

    def _result(self, db: Database, cancelled: bool) -> JsonDict:
        done = self.done
        source = self.source
        left = self._photos_left()
        if left or source is None or not self.planned:
            unsafe = [{"path": "Photos not imported", "reason": f"{left:,} photos are only on the source"}] if left else []
        else:
            unsafe = self._card_problems(source)
        unsafe += done.unsafe_files
        errors = done.errors + (source.errors if source else [])
        result: dict[str, Any] = {
            **self._summary(),
            "photo_ids": sorted(done.photo_ids),
            "tagging": done.tagging or None,
            "sidecar_failures": done.sidecar_failures,
            "working_copy_notice": " ".join(done.notices) or None,
            "cancelled": cancelled,
            "unsafe_files": unsafe,
            "safe_to_format": self.planned and not (unsafe or errors or cancelled),
            "unverified_duplicates_only": False,
            "ok": not (errors or cancelled or done.sidecar_failures or done.counts["failed"]),
            "errors": errors + done.sidecar_failures,
        }
        if not self.planned and not left:
            del result["photos_remaining"]
        if done.photo_ids and self.planned and not left and not cancelled:
            result["collection_id"], result["collection_name"] = self._collection(db)
        return result

    def _card_problems(self, source: _Source) -> list[JsonDict]:
        """Why the source must be kept, once every selected photo was imported."""
        problems = []
        if missing := source.vanished:
            problems.append(("Files missing at import time", f"{missing:,} selected files were no longer on the source"))
        if unchosen := len(set(source.stats) - source.selected):
            problems.append(("Deselected files", f"{unchosen:,} files you deselected were not copied"))
        if unverified := len(source.selected - self.done.verified_paths):
            problems.append(("Unverified files", (
                f"{unverified:,} files are in parts that were not verified byte for byte")))
        problems += [
            (f"Part {part['number']}", "Its photos are still on this computer and have not all reached the NAS")
            for part in self.done.parts if part.get("staging") and directory_bytes(part["staging"])]
        if _import_partial_scope(ImportParams(
                sources=self.config["sources"], destination=self.config["destination"],
                file_types=self.config["file_types"], recursive=self.config["recursive"])):
            problems.append(("Files outside this import", (
                "The file types or folders you chose do not cover everything on the source")))
        errors: list[str] = []
        try:
            found = self._discover(errors)
        except _Cancelled:
            return [{"path": "Final check", "reason": "Cancelled before the source was checked again"}]
        problems += [("Source", error) for error in errors]
        if _capture_source_snapshots(found, self.config["sources"]) != source.snapshots:
            problems.append(("Source", "The source changed during the import. Import again."))
        owned = {_identity(sidecar) for path in self.done.verified_paths for sidecar in photo_sidecars(path)}
        problems += [(str(path), "No verified archive copy of this XMP sidecar") for path in found
                     if is_sidecar_name(path.name) and _identity(str(path)) not in owned]
        return [{"path": path, "reason": reason} for path, reason in problems]


def _identity(path: str) -> tuple[int, int] | None:
    try:
        stat = os.stat(path)
    except OSError:
        return None
    return stat.st_dev, stat.st_ino


def _decoded(value: object) -> JsonDict:
    """A job's config or result, which history rows store as JSON text."""
    if isinstance(value, str):
        value = json.loads(value)
    return value if isinstance(value, dict) else {}


def _job_error(job: JobDict) -> str:
    result = job["result"]
    errors = [str(error) for error in result.get("errors") or job.get("errors") or []]
    return str(result.get("error") or "; ".join(errors[:3]) or result.get("summary") or "see its job for details")
