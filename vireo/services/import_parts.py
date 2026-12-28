"""Starting an import that is larger than this computer's free space.

An import that processes photos locally before the NAS transfer needs room
for every original at once. When the selection does not fit,
``enqueue_import`` starts an ``import-parts`` job instead of one import. That
job (``services.import_parts_run``) imports a part, waits until the part is
processed and verified on the NAS, and starts the next in the space it freed.

Photos leave this computer only by reaching the NAS, so an import the user
asked to keep local cannot be split. ``enqueue_import`` refuses it and says
what would make it possible.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from app_paths import media_root
from ingest import discover_source_files
from job_runner.lineage import JobLineage
from local_processing import estimate_parts, format_bytes, max_source_bytes, total_file_bytes, usable_bytes
from services.import_parts_run import PARTS_JOB_TYPE, PartsRun, incomplete_part, unfinished_part
from services.import_photos import admit_import_request, validate_import_request
from services.imports import ImportFailure

if TYPE_CHECKING:
    from pathlib import Path

    from db import Database
    from jobs import JobRunner
    from services.import_photos import _ImportPhotosRequest
    from services.imports import ImportService
    from services.service_types import JobDict, JsonDict

_LIVE = ("queued", "running", "pausing", "paused")


def enqueue_import(service: ImportService, db: Database, body: JsonDict) -> JsonDict | ImportFailure:
    """Start an import, in parts when ``split_to_fit`` is set and it needs them."""
    split = body.get("split_to_fit", False)
    if not isinstance(split, bool):
        return ImportFailure("split_to_fit must be a boolean")
    if not split or body.get("local_processing") is not True or body.get("parent_import_job_id") is not None:
        return service.import_photos(db, body)
    request = validate_import_request(service, db, body)
    if isinstance(request, ImportFailure):
        return request
    try:
        total = total_file_bytes(_selected_files(request))
        usable = usable_bytes(media_root(service.config["THUMB_CACHE_DIR"]))
    except OSError as exc:
        return ImportFailure(f"Could not measure the free space on this computer: {exc}", 503)
    parts, covered = estimate_parts(usable, total)
    if total <= max_source_bytes(usable) or not parts:
        # It fits, or not even one part does. A single import reports the
        # shortfall itself and keeps its recovery choices.
        return admit_import_request(service, db, request)
    if request.defer_nas_transfer:
        return ImportFailure(
            "These photos do not fit on this computer at once. Vireo can import them in parts, but only "
            "if it sends each part to the NAS before it starts the next. Turn off “Keep photos local "
            "until I choose Send to NAS” to import in parts.",
            409,
            details={"split_needs_transfer": True, "parts": _estimate(usable, total)},
        )
    failure = request.snapshot_after_import_process()
    if failure is not None:
        return failure
    return _start(service, _parts_config(request, parts if covered >= total else None))


def _selected_files(request: _ImportPhotosRequest) -> list[Path]:
    """The photo files this request would import, each once."""
    files = dict.fromkeys(
        path for source in request.sources
        for path in discover_source_files(source, request.file_types, recursive=request.recursive)
    )
    chosen = request.include_paths
    return [path for path in files if chosen is None or str(path) in chosen]


def _parts_config(request: _ImportPhotosRequest, parts: int | None) -> JsonDict:
    """The split import's config: one import's settings, frozen for every part."""
    staging = request.managed_staging or {}
    return {
        **request.job_config(),
        # Each part plans its own staging folder; no photo uses this one.
        "managed_staging": None,
        "destination_mounts": {
            "mount_baseline": staging.get("mount_baseline"),
            "mount_identities": staging.get("mount_identities"),
        },
        # None when the space is expected to run out before the last part.
        "estimated_parts": parts,
        "earlier_job_ids": [],
    }


def _start(service: ImportService, config: JsonDict, follows: str | None = None) -> JsonDict:
    runner = service.get_runner()
    # The parts reserve the library themselves. A NAS transfer waits for every
    # blocking job to end, and this one ends only after the transfers do.
    job_id = runner.start(
        PARTS_JOB_TYPE, PartsRun(service, runner, config).work, config=config,
        workspace_id=config["workspace_id"], blocks_local_transitions=False,
        lineage=JobLineage.following(follows),
    )
    return {"job_id": job_id, "estimated_parts": config["estimated_parts"]}


def continue_import(service: ImportService, db: Database, job_id: str) -> JsonDict | ImportFailure:
    """Import the photos a stopped split import never started on."""
    runner = service.get_runner()
    job = _finished_parts_job(runner, db, job_id)
    if isinstance(job, ImportFailure):
        return job
    bytes_left = job["result"].get("bytes_remaining") or 0
    if "photos_remaining" not in job["result"]:
        return ImportFailure("This import stopped before it listed its photos. Start a new import.", 409)
    if not job["result"]["photos_remaining"]:
        return ImportFailure("This import has no photos left to start.", 409)
    if owner := db.job_history.parts_continuation(job_id, db.catalog_key):
        return _already_continued(owner)
    earlier = [*job["config"].get("earlier_job_ids", []), job_id]
    if failed := incomplete_part(db, earlier):
        return ImportFailure(f"Retry the failed part in Jobs ({failed}) before importing the remaining photos.", 409)
    room = usable_bytes(media_root(service.config["THUMB_CACHE_DIR"]))
    parts, covered = estimate_parts(room, bytes_left)
    # Only the worker can measure reusable staged copies against the selected
    # card files. Do not credit the whole staging tree or read the card here.
    if not parts and not unfinished_part(db, earlier):
        return ImportFailure(
            "This computer still has too little free space for another part. Free up space, then try again.", 409)
    config = {
        **job["config"],
        "estimated_parts": parts if covered >= bytes_left else None,
        "earlier_job_ids": earlier,
        # Compared before anything is copied, so another card at the same path
        # is not imported as the rest of this one.
        "source_snapshots": job["result"].get("source_snapshots"),
        "photos_remaining": job["result"]["photos_remaining"],
        "bytes_remaining": bytes_left,
    }
    with runner.admission_guard():
        for other in runner.list_jobs():
            if other["type"] == PARTS_JOB_TYPE and other.get("parent_job_id") == job_id:
                return _already_continued(other["id"])
        if owner := db.job_history.parts_continuation(job_id, db.catalog_key):
            return _already_continued(owner)
        return _start(service, config, follows=job_id)


def _already_continued(owner: str) -> ImportFailure:
    return ImportFailure("This import was already continued. Continue from the later run in Jobs.", 409,
                         details={"continuation_job_id": owner})


def _finished_parts_job(runner: JobRunner, db: Database, job_id: str) -> JobDict | ImportFailure:
    """The ended split import ``job_id``, from memory or its history row."""
    live = runner.get(job_id)
    if live is not None:
        job = {**live, "config": live.get("config") or {}, "result": live.get("result") or {}}
    else:
        row = db.job_history.get(job_id)
        if row is None:
            return ImportFailure("Import not found", 404)
        job = {**dict(row), "config": json.loads(row["config"] or "{}"), "result": json.loads(row["result"] or "{}")}
    if job["type"] != PARTS_JOB_TYPE or job["workspace_id"] != db.catalog_key:
        return ImportFailure("Import not found", 404)
    if job["status"] in _LIVE:
        return ImportFailure("This import is still running.", 409)
    return job


def parts_estimate(staging_dir: str, source_bytes: int) -> JsonDict | None:
    """How the storage check describes a split, or None when one import fits."""
    usable = usable_bytes(staging_dir)
    return None if source_bytes <= max_source_bytes(usable) else _estimate(usable, source_bytes)


def _estimate(usable: int, source_bytes: int) -> JsonDict:
    parts, covered = estimate_parts(usable, source_bytes)
    return {
        "count": parts,
        "first_part_bytes": min(max_source_bytes(usable), source_bytes) if parts else 0,
        "covered_bytes": covered,
        "summary": _estimate_summary(parts, covered, source_bytes),
    }


def _estimate_summary(parts: int, covered: int, source_bytes: int) -> str:
    if not parts:
        return "This computer has too little free space to import these photos, even in parts."
    if covered < source_bytes:
        return (
            f"The photos do not fit on this computer at once. Vireo can import about {format_bytes(covered)} "
            f"in {parts} part{'' if parts == 1 else 's'} before the working copies it keeps fill the disk. "
            "Free up space to import the rest."
        )
    return (
        f"The photos do not fit on this computer at once. Vireo will import them in about {parts} parts, "
        "and send each part to the NAS before it starts the next."
    )
