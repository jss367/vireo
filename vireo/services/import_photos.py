"""Admission and background workflow for archive-copy imports."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, cast

import path_guard
import volume_reachability
from app_paths import media_root
from config import config_value
from db import Database
from disk_space_watch import DiskSpaceWatch
from import_job.part_plan import ImportPart
from import_job.remote_view import DestinationUnavailable
from job_contract import progress_event
from job_runner.lineage import JobLineage
from services import saved_processes
from services.imports import ImportFailure, import_photos_ok
from services.local_folder import local_copy_scan_conflict, stage_pending_source_paths
from services.local_workspace import stage_boundary_lock
from services.pipeline_launch import resolve_remote_archive_target
from video_import import VideoArchive

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from import_job import ImportParams
    from import_job.remote_view import RemoteDestination
    from jobs import JobRunner
    from services.imports import ImportService
    from services.service_types import JobDict, JsonDict

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class PartLaunch:
    """One part of a split import, launched by the job that runs the parts.

    ``frozen`` is that job's config. The part keeps the process stages the
    user accepted when the import started, and refuses a remote target that
    was edited since.
    """

    part: ImportPart
    parts_job_id: str
    frozen: JsonDict


def enqueue_import_photos(
    service: ImportService, db: Database, body: dict, launch: PartLaunch | None = None,
) -> dict | ImportFailure:
    """Copy card photos to the archive, hash-verify, and catalog incrementally.

    Distinct from ``POST /api/jobs/import`` (Lightroom catalog import),
    which keeps its route and shape. No pipeline slot involvement —
    imports are I/O-bound and must not queue behind a GPU run; that
    coupling is exactly what the split removes.
    """
    request = validate_import_request(service, db, body, launch)
    if isinstance(request, ImportFailure):
        return request
    return admit_import_request(service, db, request)


def admit_import_request(
    service: ImportService, db: Database, request: _ImportPhotosRequest,
) -> dict | ImportFailure:
    """Start the import job for a validated request."""
    outcome = _admit_import_job(service, db, request)
    return outcome if isinstance(outcome, ImportFailure) else {"job_id": outcome}


def validate_import_request(
    service: ImportService, db: Database, body: dict, launch: PartLaunch | None = None,
) -> _ImportPhotosRequest | ImportFailure:
    """Check an import-photos body without starting anything."""
    from image_loader import is_excluded_scan_path
    from ingest import _is_unsafe_path

    dependency_error = service._validate_import_metadata_dependency(body)
    if dependency_error is not None:
        return dependency_error

    request = _ImportPhotosRequest(
        service, db, body,
        is_excluded_scan_path=is_excluded_scan_path,
        is_unsafe_path=_is_unsafe_path,
        launch=launch,
    )
    for phase in (
        request.parse_sources,
        request.validate_selection,
        request.resolve_destination,
        request.check_destination_outside_sources,
        request.preflight_local_copy_conflict,
        request.validate_folder_template,
        request.resolve_after_import,
        request.validate_parent_import,
        request.validate_after_import_process,
        request.read_import_options,
        request.validate_carry_photo_ids,
        request.check_retry_source_drift,
        request.check_retry_remote_target,
        request.check_part_remote_target,
        request.plan_after_import_transfer,
        request.check_retry_move_target,
        request.check_pending_archive,
    ):
        failure = phase()
        if failure is not None:
            return failure

    if body.get("include_videos") and (request.local_processing or body.get("remote_target_id")
                                       or request.move_target_snapshot):
        return ImportFailure("Video copy requires a direct destination without a chained move.")
    if "new_workspace_name" in body:
        return ImportFailure("Import into the library, then save a view to organize your photos.")
    return request


def _admit_import_job(service: ImportService, db: Database, request: _ImportPhotosRequest) -> str | ImportFailure:
    """Admit an import to the library. Return a job id or
    an ``ImportFailure``. ``runner.start`` must stay the last step."""
    # The usable classifiers depend on the library's species lists.
    failure = request.snapshot_after_import_process()
    if failure is not None:
        return failure
    runner = service.get_runner()
    thumb_cache_dir = service.config["THUMB_CACHE_DIR"]
    vireo_dir = media_root(thumb_cache_dir)
    remote_target = request.remote_transport()
    job_config = request.job_config()
    failure = _competing_retry_failure(runner, job_config)
    if failure is not None:
        return failure
    # Resolved here, not under the runner lock below, which must not do I/O.
    workspace_paths = request.workspace_paths()

    # Re-check ``local_copy_scan_conflict`` and register the runner job
    # atomically under ``stage_boundary_lock``. A folder-stage request
    # that arrives after the earlier pre-flight release but before this
    # registration would otherwise see no import job and be admitted,
    # letting the stage rebase the destination this import is about to
    # copy into and scan.
    with stage_boundary_lock(), runner.admission_guard():
        # Snapshot validation can outlast a sibling import. Consult terminal
        # takeover again immediately before admitting this request.
        parent_id = job_config.get("parent_import_job_id")
        if parent_id:
            failure = request.recheck_parent_takeover()
            if failure is not None:
                return failure
        # Successful revalidation can change merged marks and landing scope.
        # Persist and execute the same fresh snapshot.
        job_config = request.job_config()
        failure = _competing_retry_failure(runner, job_config)
        if failure is not None:
            return failure
        conflict = _local_copy_conflict(
            runner, db, request.conflict_paths, share_root=request.share_root(),
        )
        if conflict:
            return ImportFailure(conflict, 409)
        import_job = _ImportPhotosJob(
            request, runner, remote_target,
            thumb_cache_dir=thumb_cache_dir, vireo_dir=vireo_dir,
        )
        return runner.start(
            "import", import_job.work, config=job_config,
            workspace_id=request.active_ws, pausable=True,
            workspace_paths=workspace_paths,
            lineage=JobLineage.following(request.launch.parts_job_id if request.launch else None),
        )


def _local_copy_conflict(
    runner: JobRunner | None, db: Database, paths: Sequence[str], *, share_root: str | None = None,
) -> str | None:
    """Return the local-copy conflict for ``paths``; hold ``stage_boundary_lock``."""
    pending_sources = stage_pending_source_paths(
        runner.list_jobs if runner is not None else None,
        db,
    )
    return local_copy_scan_conflict(
        db, paths,
        active_workspace_id=db.catalog_key,
        pending_stage_sources=pending_sources,
        share_root=share_root,
    )


def _competing_retry_failure(runner: JobRunner, job_config: JsonDict) -> ImportFailure | None:
    """Server-side retry-exclusivity gate: refuse a retry whose
    root ancestor already has an active retry in flight, even when the
    Jobs-page UI gate was bypassed (two tabs, a stale UI that didn't
    observe the sibling retry yet, or a direct API caller). Without this
    an overlapping retry can enqueue a second import against the same
    source and destination and race the chained after-import / NAS move
    against the first one. Runs after all snapshot validation so a
    rejected request costs no worker thread. Best-effort against
    exact-simultaneous starts — ``list_jobs`` releases the runner lock
    before ``start`` takes it — which is acceptable for the double-click
    / two-tab case it guards; closing that window needs both under one
    runner-side call.
    """
    retry_root = job_config.get("root_import_job_id")
    if not retry_root:
        return None
    for other in runner.list_jobs():
        if other.get("type") != "import":
            continue
        # ``pausing`` is a live status: ``pause_job`` publishes
        # it immediately, but the worker keeps running until it
        # reaches ``is_cancelled`` and only then flips to
        # ``paused``. Treating ``pausing`` as inactive would let a
        # second retry slip in during that window and race the
        # first one's chained processing / NAS move.
        if other.get("status") not in (
            "queued", "running", "pausing", "paused",
        ):
            continue
        other_cfg = other.get("config") or {}
        other_root = (
            other_cfg.get("root_import_job_id")
            or other_cfg.get("parent_import_job_id")
        )
        # Only reject a competing RETRY — one whose own
        # ancestry root matches ours. The failed parent itself
        # (still in ``_jobs`` briefly after finishing) has no
        # ancestry field so it never matches here, letting the
        # first retry through. The parent's own liveness is
        # gated separately by ``_validate_parent_import_job``.
        if other_root and other_root == retry_root:
            return ImportFailure(
                "Another retry for the same failed import is "
                "already in flight; wait for it to finish "
                "before starting a new one.",
                409,
            )
    return None


class _ImportPhotosRequest:
    """One import-photos request body, validated phase by phase.

    Each phase sets the fields it resolves and returns an
    ``ImportFailure`` to refuse the request, or ``None`` to continue.
    """

    def __init__(
        self, service: ImportService, db: Database, body: JsonDict, *,
        is_excluded_scan_path: Callable[[str], bool], is_unsafe_path: Callable[[str], bool],
        launch: PartLaunch | None = None,
    ) -> None:
        self.launch = launch
        self.service = service
        self.db = db
        self.active_ws = db.catalog_key
        self.body = body
        self.is_excluded_scan_path = is_excluded_scan_path
        self.is_unsafe_path = is_unsafe_path
        self.rsync_bin = None

    def parse_sources(self) -> ImportFailure | None:
        sources = self.body.get("sources")
        if isinstance(sources, str):
            sources = [sources]
        if not sources or not isinstance(sources, list) or not all(
            isinstance(s, str) and s for s in sources
        ):
            return ImportFailure("sources must be a non-empty list of paths")
        for s in sources:
            # Pre-stat rejection of other-app bundles: os.path.isdir on a
            # .photoslibrary path itself trips the macOS TCC prompt.
            if self.is_excluded_scan_path(s):
                return ImportFailure(
                    f"source is inside a macOS app-managed library and "
                    f"cannot be imported: {s}"
                )
            stalled = volume_reachability.stalled_volume_message(s)
            if stalled:
                return ImportFailure(stalled, 503)
            if not os.path.isdir(s):
                return ImportFailure(f"source directory not found: {s}")
        self.sources = sources
        return None

    def validate_selection(self) -> ImportFailure | None:
        body = self.body
        include_paths = body.get("include_paths")
        previewed_count = body.get("previewed_count")
        checked_count = body.get("checked_count")

        # All three travel together or none do. A partial set would fabricate
        # drift figures and then blow up on None inside the job.
        provided = [v is not None
                    for v in (include_paths, previewed_count, checked_count)]
        if any(provided) and not all(provided):
            return ImportFailure(
                "include_paths, previewed_count and checked_count must be "
                "sent together", 400,
            )

        if include_paths is not None:
            if not isinstance(include_paths, list) or not include_paths:
                return ImportFailure("include_paths must be a non-empty list", 400)
            if any(not isinstance(p, str) or not p for p in include_paths):
                return ImportFailure(
                    "include_paths must contain non-empty strings", 400,
                )
            # bool is a subclass of int — {"previewed_count": true} would
            # otherwise sail through as 1.
            for name, val in (("previewed_count", previewed_count),
                              ("checked_count", checked_count)):
                if type(val) is not int or val < 0:
                    return ImportFailure(
                        f"{name} must be a non-negative integer", 400,
                    )
            # The loop above returned unless both counts are ints.
            previewed_count = cast("int", previewed_count)
            checked_count = cast("int", checked_count)
            include_paths = set(include_paths)
            if len(include_paths) > previewed_count:
                return ImportFailure(
                    "include_paths cannot exceed previewed_count", 400,
                )
            if checked_count > len(include_paths):
                return ImportFailure(
                    "checked_count cannot exceed include_paths", 400,
                )

            # Containment is LEXICAL by design. normpath catches the real
            # threat (a client naming files outside the chosen folders:
            # "/src/../etc/passwd" collapses and fails). It deliberately does
            # not resolve symlinks — discover_source_files returns symlinked
            # files inside a source and ingest() copies them today, so
            # realpath here would newly reject working imports. Do not
            # "harden" this without reading the spec's §4.
            norm_sources = [os.path.normpath(s) for s in self.sources]
            for p in include_paths:
                np = os.path.normpath(p)
                try:
                    ok = any(os.path.commonpath([np, s]) == s
                             for s in norm_sources)
                except ValueError:
                    # Mixed absolute/relative — a containment failure, not a 500.
                    ok = False
                if not ok:
                    return ImportFailure(
                        f"include_paths contains a path outside the selected "
                        f"source folders: {p}", 400,
                    )
        self.include_paths = include_paths
        self.previewed_count = previewed_count
        self.checked_count = checked_count
        return None

    def resolve_destination(self) -> ImportFailure | None:
        # Remote (SSH) archive destination — mirrors the pipeline route's
        # remote-target request shape (remote_target_id + subpath). The card
        # is rsynced to remote_path/subpath and cataloged at
        # mount_path/subpath; ``destination`` is set to the resolved local
        # mount path so every downstream guard (destination-inside-source,
        # scan, catalog) applies to the mount exactly as for a local import.
        body = self.body
        remote_target_id = (body.get("remote_target_id") or "").strip()
        remote_subpath = body.get("remote_subpath", "")
        if remote_subpath and not isinstance(remote_subpath, str):
            return ImportFailure("remote_subpath must be a string")
        destination = body.get("destination")
        remote_archive_config = None
        if remote_target_id and destination:
            return ImportFailure(
                "destination and remote_target_id are mutually exclusive — "
                "pick a local archive path or a saved remote target, not both"
            )
        if remote_subpath and not remote_target_id:
            return ImportFailure("remote_subpath requires remote_target_id")
        after_process_move = body.get("after_process_move")
        local_processing = body.get("local_processing", False)
        if not isinstance(local_processing, bool):
            return ImportFailure("local_processing must be a boolean")
        self.retry_direct_to_nas = body.get("retry_direct_to_nas", False)
        if not isinstance(self.retry_direct_to_nas, bool):
            return ImportFailure("retry_direct_to_nas must be a boolean")
        defer_nas_transfer = body.get("defer_nas_transfer", False)
        if not isinstance(defer_nas_transfer, bool):
            return ImportFailure("defer_nas_transfer must be a boolean")
        if defer_nas_transfer and not local_processing:
            return ImportFailure("Keeping photos local until review requires local processing")
        if local_processing and after_process_move is not None:
            return ImportFailure("Choose automatic local processing or a local archive move, not both")
        if after_process_move is not None and remote_target_id:
            return ImportFailure(
                "after_process_move requires a local archive destination — "
                "a remote-destination import already lands on the NAS"
            )
        if remote_target_id:
            # Refuse at request time when no GNU rsync exists or the
            # target is unknown/unsafe — starting a job guaranteed to
            # fail its transfer helps nobody (mirrors the pipeline and
            # move-folder endpoints).
            remote_archive_config, self.rsync_bin, err = (
                resolve_remote_archive_target(
                    self.db, remote_target_id, remote_subpath,
                    json_error=ImportFailure,
                )
            )
            if err is not None:
                return err
            # Without an error the resolver returns the archive config.
            remote_archive_config = cast("JsonDict", remote_archive_config)
            # Catalog at the resolved local mount path.
            destination = remote_archive_config["mount_final"]

        if not destination:
            return ImportFailure("destination required")
        if not os.path.isabs(destination):
            return ImportFailure("destination must be an absolute path")
        self.remote_target_id = remote_target_id
        self.remote_subpath = remote_subpath
        self.destination = destination
        self.remote_archive_config = remote_archive_config
        self.after_process_move = after_process_move
        self.local_processing = local_processing
        self.defer_nas_transfer = defer_nas_transfer
        return None

    def check_destination_outside_sources(self) -> ImportFailure | None:
        # Reject destinations that are equal to, or nested under, any source
        # (after realpath so a symlink can't slip past). The importer copies
        # every card file into the destination and marks the card safe to
        # format once ``copied + skipped_duplicate == discovered``; if the
        # destination lives inside the card, formatting the card also erases
        # the supposed archive copy, so allowing this is a data-loss trap.
        # Case-fold handling (darwin/win32 unconditional, Linux per-mount
        # probe) lives in path_guard — see its module docstring and the
        # fs_is_case_insensitive() docstring for the full rationale.
        destination = self.destination
        # ``_resolve_destination`` reads the destination's volume unless the
        # import writes over SSH. A destination that is not mounted resolves
        # at once, so an import that stages locally still starts without it.
        if self.share_root() is None:
            stalled = volume_reachability.stalled_volume_message(destination)
            if stalled:
                return ImportFailure(stalled, 503)
        try:
            dest_real = self._resolve_destination(destination)
        except OSError as e:
            return ImportFailure(f"destination cannot be resolved: {e}")
        for s in self.sources:
            try:
                source_real = os.path.realpath(s)
            except OSError:
                # Source unresolvable — the os.path.isdir check above
                # already handled non-existent sources; nothing more to say.
                continue
            if path_guard.contains_resolved(source_real, dest_real):
                return ImportFailure(
                    f"destination cannot be inside a source directory "
                    f"(destination={destination!r}, source={s!r}); "
                    f"formatting the card would erase the archive copy"
                )
        return None

    def preflight_local_copy_conflict(self) -> ImportFailure | None:
        """Refuse a destination a local copy covers.

        The copied files are catalogued under the destination; if a local
        copy covers it, they would land beside rows the catalog only knows
        by their local path.

        ``include_descendants`` defaults to True. A staged folder beneath
        the destination is not automatically safe just because the import
        only walks the dated folders it writes: ``folder_template`` can
        render a dated folder that coincides with the staged source
        (``%Y-%m-%d`` when ``/archive/2024-05-01`` is staged and a card
        holds a photo from that day), and then the import copies into the
        original source and scans it. Refuse and let the user sync or
        discard the local copy first.
        """
        db_for_conflict = self.db
        card_runner = self.service.get_runner()
        with stage_boundary_lock():
            conflict = _local_copy_conflict(
                card_runner, db_for_conflict, [self.destination],
                share_root=self.share_root(),
            )
        if conflict:
            return ImportFailure(conflict, 409)
        # Re-checked atomically with ``runner.start`` below so a stage
        # request that races between the pre-flight release and job
        # registration still blocks on the same boundary lock.
        self.conflict_paths = [self.destination]
        return None

    def validate_folder_template(self) -> ImportFailure | None:
        folder_template = config_value(self.body, "folder_template", section="ingest")
        if folder_template and self.is_unsafe_path(folder_template):
            return ImportFailure(
                "folder_template must be a relative path without '..' or "
                "backslashes"
            )
        self.folder_template = folder_template
        return None

    def resolve_after_import(self) -> ImportFailure | None:
        """Resolve the after-import strategy.

        An explicit null selects import only. When omitted, use the library's
        effective ``pipeline.default_process_id``. Save the choice with the
        job so a later settings change cannot redirect the chain.
        """
        import config as cfg

        body = self.body
        explicit_after_import = "after_import" in body
        if explicit_after_import:
            after_import = body.get("after_import")
        else:
            effective_cfg = self.db.get_effective_config(cfg.load())
            after_import = (
                effective_cfg.get("pipeline", {}).get("default_process_id")
            )
        self.after_import = after_import
        return None

    def validate_parent_import(self) -> ImportFailure | None:
        """Bind a recovery retry to the failed import it inherits scope from.

        Recovery-retry imports carry forward the photo IDs a previous
        attempt already landed, so the after-import chain covers the
        complete original scope even though those files are skipped as
        duplicates in this run. Validated at request time so a
        malformed retry body is rejected before a job is created.

        ``parent_import_job_id`` binds this retry to the failed run
        whose scope it inherits: the server verifies the parent is an
        import job in the same workspace, then constrains
        ``carry_photo_ids`` to IDs the parent actually imported (or
        itself inherited from an earlier retry). Without this binding
        an API caller could inject arbitrary positive integers into
        the after-import chain scope — those IDs would then flow into
        ``_record_import_collection``'s scope and, with an
        ``after_process_move`` chain, into the folder lookup that
        decides which folders the NAS transfer sweeps up, potentially
        moving folders outside the library. Refuse the
        request rather than silently permit it.

        Resolved BEFORE ``_validate_after_import`` so a retry whose saved
        process was deleted between the failed run and this retry can
        still start: the parent's frozen ``after_import_snapshot`` is a
        legitimate substitute for the deleted process's stage flags, and
        rejecting the retry with "unknown process id" here would strand
        every deleted-process retry outright.
        """
        parent_id_raw = self.body.get("parent_import_job_id")
        self.parent_id_raw = parent_id_raw
        self.parent_config = None
        self.parent_resume = None
        self.parent_allowed_ids = None
        self.parent_allowed_fingerprints = None
        self.parent_source_snapshots = None
        self.parent_takeover_snapshot = {}
        if parent_id_raw is not None:
            if not isinstance(parent_id_raw, str) or not parent_id_raw.strip():
                return ImportFailure(
                    "parent_import_job_id must be a non-empty string"
                )
            if "new_workspace_name" in self.body:
                return ImportFailure("Retry the original import in this library.")
            (
                self.parent_config,
                self.parent_allowed_ids,
                self.parent_allowed_fingerprints,
                self.parent_source_snapshots,
                self.parent_resume,
                parent_err,
            ) = self.service._validate_parent_import_job(
                parent_id_raw.strip(), self.db.catalog_key, self.db,
                snapshot_out=self.parent_takeover_snapshot,
            )
            if parent_err is not None:
                return parent_err
            if (self.parent_config or {}).get("include_videos"):
                self.body["include_videos"] = True
            elif self.body.get("include_videos"):
                return ImportFailure("Start a new import to add videos to the selection.")
        return None

    def import_part(self) -> ImportPart | None:
        """The part of a split import this run carries; a retry keeps its parent's."""
        if self.launch is not None:
            return self.launch.part
        inherited = (self.parent_config or {}).get("import_part")
        return ImportPart(**inherited) if inherited else None

    def recheck_parent_takeover(self) -> ImportFailure | None:
        """Cheap DB/runner evidence only; caller holds the admission guard."""
        fresh: JsonDict = {}
        # Only a retry rechecks, and validate_parent_import required its
        # parent id to be a non-empty string.
        parent_id_raw = cast("str", self.parent_id_raw)
        *_, failure = self.service._validate_parent_import_job(
            parent_id_raw.strip(), self.active_ws, self.db,
            snapshot_out=fresh,
        )
        if failure is not None:
            return failure
        if fresh != self.parent_takeover_snapshot:
            # The earlier scope/identity validation may have read files.
            # Refuse changed evidence instead of repeating that I/O while
            # global admission and terminal transitions are locked.
            return ImportFailure(
                "A later import changed this retry's remaining work while "
                "it was being checked. Refresh Jobs and retry from its "
                "current state.", 409,
                details={"code": "import_retry_state_changed"},
            )
        return None

    def validate_after_import_process(self) -> ImportFailure | None:
        # Skip the "process still exists" check ONLY when the parent has a
        # frozen snapshot for THIS exact process id — that snapshot will
        # substitute for saved_processes.resolve_process() below. A retry that changed
        # the process id must still go through normal existence validation.
        parent_config = self.parent_config
        parent_has_snapshot_for_after_import = (
            parent_config is not None
            and parent_config.get("after_import") == self.after_import
            and parent_config.get("after_import_snapshot") is not None
        )
        return self.service._validate_after_import(
            self.after_import, self.db,
            allow_missing=parent_has_snapshot_for_after_import or self.launch is not None,
        )

    def read_import_options(self) -> ImportFailure | None:
        body = self.body
        self.file_types = body.get("file_types", "both")
        self.skip_duplicates = bool(body.get("skip_duplicates", True))
        self.verify_by_hash = bool(body.get("verify_by_hash", False))
        self.trust_likely_duplicates = bool(
            body.get("trust_likely_duplicates", False)
        ) and not self.verify_by_hash
        self.recursive = bool(body.get("recursive", True))
        self.import_tags, self.location_choices, tag_options_err = (
            self.service._validate_import_tag_options(body)
        )
        return tag_options_err

    def validate_carry_photo_ids(self) -> ImportFailure | None:
        carry_raw = self.body.get("carry_photo_ids")
        if carry_raw is None:
            self.carry_photo_ids = None
            return None
        if not isinstance(carry_raw, list) or not all(
            isinstance(x, int) and not isinstance(x, bool) and x > 0
            for x in carry_raw
        ):
            return ImportFailure(
                "carry_photo_ids must be a list of positive integers"
            )
        # A caller-supplied carry list must be bound to a real
        # parent import job. See parent_import_job_id above.
        if self.parent_allowed_ids is None:
            return ImportFailure(
                "carry_photo_ids requires parent_import_job_id "
                "(the failed import this retry inherits scope from)"
            )
        invalid = [pid for pid in carry_raw if pid not in self.parent_allowed_ids]
        if invalid:
            return ImportFailure(
                "carry_photo_ids contains IDs the parent import did "
                f"not land or inherit: {invalid[:5]}"
            )
        # Each carried ID's current file is compared with the fingerprint
        # the parent recorded, because SQLite reuses a deleted photo's ID.
        # That reads every carried file, so the import job does it before
        # it copies anything (``_RetryChecks``), not this request.
        # Preserve caller order but deduplicate — the chain does not
        # need repeats and a giant duplicated list wastes work.
        seen_carry = set()
        carry_photo_ids = []
        for pid in carry_raw:
            if pid in seen_carry:
                continue
            seen_carry.add(pid)
            carry_photo_ids.append(pid)
        self.carry_photo_ids = carry_photo_ids
        return None

    def check_retry_source_drift(self) -> ImportFailure | None:
        """Refuse a recovery retry whose sources changed since the parent ran.

        A recovery retry must not silently import files the parent
        never saw. Without this guard a retry against a source whose
        contents changed since the failed run — a different SD card
        mounted at the same path, or new photos added to the same
        card — would silently enumerate every current file and copy
        the newly-appeared ones, then flow their IDs into the
        carried processing / NAS-move scope. The button says "Retry
        failed files", not "Import whatever's at this path now".

        Each parent source's ``count`` + ``signature`` (sha256 over
        the sorted ``(rel_path, size, mtime_ns)`` list) is captured
        at parent DISCOVERY time in
        ``import_job._capture_source_snapshots`` and persisted on
        ``result["source_snapshots"]``. ``mtime_ns`` is in the tuple
        so a same-size in-place replacement doesn't slip past the
        size check; discovery-time capture keeps a card ejected
        mid-copy from stamping ``-1`` sizes that would refuse a
        legitimate reinsert-and-retry recovery. Here we recompute
        the current signature for every retry source and refuse the
        retry when any signature has drifted. A parent without
        snapshots is not checked.

        The request refuses a retry whose set of sources differs from
        the parent's. Comparing the signatures reads the sources, so the
        import job does that in ``_RetryChecks`` before any copy.
        """
        parent_source_snapshots = self.parent_source_snapshots
        if not parent_source_snapshots:
            return None

        sources = self.sources
        # Fail-closed on retry sources the parent never enumerated:
        # skipping validation for unknown paths would let a retry
        # import every file at that path (no prior catalog entry
        # gates them via ``skip_duplicates``) and stream those IDs
        # into the after-import chain / NAS-move scope, even though
        # the "Retry failed files" button only ever promised the
        # parent's failed files.
        parent_sources = {
            src for src, snapshot in parent_source_snapshots.items()
            if isinstance(snapshot, dict) and snapshot
        }
        requested_sources = set(sources)
        unknown_sources = sorted(requested_sources - parent_sources)
        if unknown_sources:
            unknown_source_text = ", ".join(unknown_sources[:3])
            return ImportFailure(
                "Retry submitted source paths the original import "
                "never enumerated (a different card mounted at the "
                "same path, or a new source added): "
                f"{unknown_source_text}. Start a new import instead "
                "of retrying."
            )
        missing_sources = sorted(parent_sources - requested_sources)
        if missing_sources:
            missing_source_text = ", ".join(missing_sources[:3])
            return ImportFailure(
                "A recovery retry must include every source from the "
                "original import. These sources are missing: "
                f"{missing_source_text}. Reconnect all original "
                "sources, or start a new import instead of retrying."
            )

        # The signature comparison walks every source, which on a stalled
        # card can take minutes; the import job runs it (``_RetryChecks``).
        return None

    def check_retry_remote_target(self) -> ImportFailure | None:
        """Refuse a retry whose remote target changed since the parent ran.

        A retry that keeps the same remote target must land on the
        same host/root/mount as the failed run — otherwise the retry
        would copy the remaining files to a different NAS, or (if
        only the mount changed) skip prior successes based on the
        old catalog view while transferring failures to a new
        location. When the parent recorded a remote_target_snapshot,
        verify that the current resolution matches; refuse the retry
        if the target has been edited since. The Import-page and
        Jobs-page retry helpers both send parent_import_job_id, so
        both go through this check.
        """
        parent_config = self.parent_config
        if parent_config is None:
            return None
        parent_snapshot = parent_config.get("remote_target_snapshot")
        parent_remote_target_id = parent_config.get("remote_target_id")
        if parent_snapshot is not None:
            current_snapshot = self.service._remote_target_snapshot(
                self.remote_archive_config,
            )
            if current_snapshot != parent_snapshot:
                return ImportFailure(
                    "The remote target for the original import has "
                    "changed (host, path, mount, or subpath differs). "
                    "Verify Settings → Remote targets and start a new "
                    "import instead of retrying."
                )
        elif parent_remote_target_id:
            # Parent job was a remote import from before the
            # snapshot check landed, so its persisted config
            # records only the target ID. Both retry helpers
            # reconstruct the request from that ID, and
            # ``_resolve_remote_archive_target`` then walks the
            # CURRENT Settings entry — a Settings edit since the
            # original run would silently redirect the transfer
            # to a different host/root/mount. Refuse the retry
            # instead of trusting the current resolution.
            return ImportFailure(
                "The original remote import predates the recovery-"
                "retry safety check (no remote-target snapshot was "
                "recorded). Verify Settings → Remote targets still "
                "point at the intended host, then start a new "
                "import instead of retrying."
            )
        return None

    def check_part_remote_target(self) -> ImportFailure | None:
        """Refuse a part whose remote target was edited since the import started."""
        if self.launch is None:
            return None
        if self.service._remote_target_snapshot(self.remote_archive_config) != self.launch.frozen.get("remote_target_snapshot"):
            return ImportFailure(
                "The remote target changed since this import started. Check "
                "Settings → Remote targets, then start a new import for the "
                "remaining photos."
            )
        return None

    def snapshot_after_import_process(self) -> ImportFailure | None:
        """Freeze the after-import process's stage flags.

        Snapshot the chosen saved process's stage flags at enqueue time
        so a mid-import edit or delete can't silently change (or void)
        the after-import run the user already accepted. An archive-copy
        import from a full card can take many minutes, and until the
        chain hook fires the pipeline_job's actual toggles are still up
        for grabs — resolving here freezes them (mirrors the remote-
        transport snapshot below).

        A recovery retry must inherit the parent's frozen snapshot when
        the retry still points at the same process id: the original
        enqueue already froze the stages the user accepted, and
        resolving again would silently pick up any Settings edit made
        after the failure (or fail outright if the process was
        deleted). Re-resolve only when the retry deliberately switches
        to a different process id — then the user is asking for
        whatever that process currently is.
        """
        after_import = self.after_import
        parent_config = self.parent_config
        self.after_import_snapshot = None
        if self.launch is not None:
            self.after_import_snapshot = self.launch.frozen["after_import_snapshot"]
        elif after_import is not None:
            reused_parent_snapshot = None
            if parent_config is not None:
                parent_after_import = parent_config.get("after_import")
                parent_snapshot_process = (
                    parent_config.get("after_import_snapshot")
                )
                if (
                    parent_snapshot_process is not None
                    and parent_after_import == after_import
                ):
                    reused_parent_snapshot = parent_snapshot_process
            if reused_parent_snapshot is not None:
                self.after_import_snapshot = reused_parent_snapshot
            else:
                try:
                    self.after_import_snapshot = saved_processes.resolve_process(self.db, after_import)
                except ValueError as e:
                    return ImportFailure(str(e), 404)
        return None

    def _same_selection(self, parent: JsonDict) -> bool:
        paths = parent.get("include_paths")
        return (
            self.include_paths == (set(paths) if paths is not None else None)
            and self.previewed_count == parent.get("previewed_count")
            and self.checked_count == parent.get("checked_count")
            and set(self.sources) == set(parent.get("sources") or [])
            and self.recursive == parent.get("recursive", True)
            and self.file_types == parent.get("file_types", "both")
        )

    def plan_after_import_transfer(self) -> ImportFailure | None:
        """Plan local processing staging or the chained NAS move.

        Validate the optional NAS move that chains after processing
        completes. Requires after_import (the move fires from the process
        job's completion hook) and a destination inside the target's
        local archive root; snapshotted now so a mid-chain Settings edit
        can't redirect the move.
        """
        parent_config = self.parent_config
        local_processing = self.local_processing
        self.managed_staging = None
        parent_staging = (parent_config or {}).get("managed_staging")
        if parent_config and parent_config.get("import_part") and not self._same_selection(parent_config):
            return ImportFailure("Retry this part with its entire original file selection.")
        if self.retry_direct_to_nas:
            if (parent_config is None or local_processing or self.defer_nas_transfer or self.after_process_move
                    or not parent_staging
                    or not self.parent_takeover_snapshot.get("direct_nas_retry_allowed")):
                return ImportFailure("Retry directly to NAS is available only before any photos were imported locally")
            if not self._same_selection(parent_config):
                return ImportFailure("Retry directly to NAS must preserve the original file selection")
            from import_staging import check_staged_mount, plan_staged_import
            from pipeline_job import _load_known_mount_roots
            try:
                # Reuse the staging planner's frozen destination/transport
                # validation without creating or copying anything locally.
                plan_staged_import(
                    media_root(self.service.config["THUMB_CACHE_DIR"]), self.destination,
                    self.remote_archive_config, parent_staging, _load_known_mount_roots(self.db),
                )
                check_staged_mount(self.destination, parent_staging.get("mount_baseline"),
                                   parent_staging.get("mount_identities"))
                staging_path = parent_staging["destination"]
                if os.path.exists(staging_path):
                    with os.scandir(staging_path) as entries:
                        if next(entries, None) is not None:
                            return ImportFailure("Photos remain in local temporary storage; retry with local processing")
            except (ValueError, OSError, RuntimeError) as exc:
                return ImportFailure(str(exc))
        if parent_config is not None and not self.retry_direct_to_nas and bool(parent_config.get("defer_nas_transfer")) != self.defer_nas_transfer:
            return ImportFailure("A recovery retry must preserve the original NAS transfer timing")
        if bool(parent_staging) != local_processing and parent_config is not None and not self.retry_direct_to_nas:
            return ImportFailure("A recovery retry must preserve the original local processing choice")
        if local_processing:
            if self.after_import is None:
                return ImportFailure("Local processing requires an after-import process")
            from import_staging import plan_staged_import
            from pipeline_job import _load_known_mount_roots
            try:
                self.managed_staging, self.move_target_snapshot = plan_staged_import(
                    media_root(self.service.config["THUMB_CACHE_DIR"]), self.destination,
                    self.remote_archive_config, parent_staging, _load_known_mount_roots(self.db),
                )
                staging_real = os.path.realpath(self.managed_staging["destination"])
                if any(path_guard.contains_resolved(os.path.realpath(s), staging_real) for s in self.sources):
                    return ImportFailure("Temporary processing storage cannot be inside a source directory")
            except (ValueError, OSError, RuntimeError) as e:
                return ImportFailure(str(e))
        else:
            self.move_target_snapshot, move_err = self.service._validate_after_process_move(
                self.after_process_move, self.after_import, self.destination, self.folder_template,
                file_types=self.file_types,
            )
            if move_err is not None:
                return move_err
        return None

    def check_retry_move_target(self) -> ImportFailure | None:
        """Refuse a retry whose chained NAS-move target changed.

        A retry with a chained NAS move must land on the same
        host/root/mount as the parent. When the parent recorded a
        ``target_snapshot`` for the chained target, verify the
        currently-resolved target matches — a Settings edit since
        enqueue-time could otherwise silently redirect the chained
        transfer even though the primary snapshot check above
        accepted the request. When the parent had a chained move but
        no snapshot (predates this check), refuse rather than trust
        the current resolution — same reasoning as the primary
        remote-target legacy check.
        """
        parent_config = self.parent_config
        if parent_config is None:
            return None
        parent_move_cfg = parent_config.get("after_process_move") or {}
        parent_move_snapshot = parent_move_cfg.get("target_snapshot")
        parent_move_target_id = parent_move_cfg.get("remote_target_id")
        if parent_move_snapshot is not None:
            current_move_snapshot = self.service._move_target_snapshot(
                self.move_target_snapshot,
            )
            if current_move_snapshot != parent_move_snapshot:
                return ImportFailure(
                    "The chained NAS-move target for the original "
                    "import has changed (host, path, mount, or archive "
                    "root differs). Verify Settings → Remote targets "
                    "and start a new import instead of retrying."
                )
        elif parent_move_target_id:
            return ImportFailure(
                "The original import's chained NAS-move target "
                "predates the recovery-retry safety check (no target "
                "snapshot was recorded). Verify Settings → Remote "
                "targets still point at the intended host, then start "
                "a new import instead of retrying."
            )
        return None

    def check_pending_archive(self) -> ImportFailure | None:
        # Deferring the transfer requires local processing, whose staging
        # plan always returns a move target.
        pending_archive_id = (
            os.path.basename(cast("JsonDict", self.move_target_snapshot)["managed_staging_root"])
            if self.defer_nas_transfer else None
        )
        self.pending_archive_id = pending_archive_id
        if pending_archive_id:
            completed = self.db.pending_archives.completed_row(pending_archive_id)
            if completed:
                return ImportFailure("These photos have already been sent to NAS. Start a new import instead of retrying.")
        return None

    def workspace_paths(self) -> list[str]:
        """The trees this import reads and writes, for NAS-transfer admission.

        The sources it copies from and the folder it copies into: local
        staging when processing runs before the NAS transfer, or the archive
        destination itself. Every file it writes is under these. Photos a
        recovery retry carries from an earlier attempt only get catalog
        writes (collection membership, tags still owed, whose sidecars wait
        for a sync job); the chained Process run declares their folders
        itself.
        """
        written = (self.managed_staging["destination"] if self.managed_staging
                   else self.destination)
        return [os.path.realpath(path) for path in self.sources] + [self._resolve_destination(written)]

    def remote_transport(self) -> JsonDict | None:
        """Snapshot the resolved remote transport at enqueue time so a
        settings edit between click-Start and job-run can't redirect the
        archive to a different host/mount than the panel is showing
        (mirrors the pipeline route's remote_target_snapshot).
        """
        remote_archive_config = self.remote_archive_config
        remote_target = None
        if remote_archive_config is not None and not self.local_processing:
            import move as move_mod

            spec = move_mod.build_remote_move_spec(
                remote_archive_config["target"],
                remote_archive_config["subpath"],
                self.rsync_bin,
            )
            target = remote_archive_config["target"]
            remote_target = {
                "rsync_bin": self.rsync_bin,
                "remote": spec,
                "ssh_base": remote_archive_config["ssh_final"],
                "mount_base": remote_archive_config["mount_final"],
                # The configured roots, so the job maps catalog paths in
                # every subpath of the target (twins, carried photos) to
                # the NAS, not only the selected one.
                "remote_root": target["remote_path"],
                "mount_root": target.get("mount_path") or "",
            }
        return remote_target

    def share_root(self) -> str | None:
        """The mount path of a direct remote-target import, which the request never reads."""
        config = self.remote_archive_config
        if config is None or self.local_processing:
            return None
        return (config["target"].get("mount_path") or "") or None

    def _resolve_destination(self, path: str) -> str:
        """``realpath`` of a local destination; a remote one as spelled.

        A remote-target import writes over SSH, and resolving its catalog
        path would read the share, which may be stale.
        """
        if self.share_root() is not None:
            return os.path.normpath(os.path.abspath(path))
        return os.path.realpath(path)

    def job_config(self) -> JsonDict:
        include_paths = self.include_paths
        move_target_snapshot = self.move_target_snapshot
        job_config = {
            "sources": self.sources,
            **({"include_videos": True} if self.body.get("include_videos") is True else {}),
            "destination": self.destination,
            "local_processing": self.local_processing,
            "managed_staging": self.managed_staging,
            "defer_nas_transfer": self.defer_nas_transfer,
            "pending_archive_id": self.pending_archive_id,
            "folder_template": self.folder_template,
            "file_types": self.file_types,
            "skip_duplicates": self.skip_duplicates,
            "verify_by_hash": self.verify_by_hash,
            "trust_likely_duplicates": self.trust_likely_duplicates,
            "recursive": self.recursive,
            "after_import": self.after_import,
            # Persist the enqueue-time snapshot alongside the process id so a
            # recovery retry can reuse the exact stages the user accepted.
            # Without this a retry silently re-resolves the current process
            # (an edit or delete between the failed run and the retry would
            # otherwise change or void what runs); see the reuse block above
            # and the corresponding remote-target snapshot handling.
            "after_import_snapshot": self.after_import_snapshot,
            "tags": self.import_tags,
            "location_choices": self.location_choices,
            "allow_missing_exiftool": bool(
                self.body.get("allow_missing_exiftool", False)
            ),
            "remote_target_id": self.remote_target_id or None,
            "remote_subpath": self.remote_subpath or None,
            "remote_target_snapshot": self.service._remote_target_snapshot(
                self.remote_archive_config,
            ),
            "workspace_id": self.active_ws,
        }
        part = self.import_part()
        if part is not None:
            job_config["import_part"] = asdict(part)
        job_config.update(self._recovery_job_config())
        if include_paths is not None:
            job_config["previewed_count"] = self.previewed_count
            job_config["checked_count"] = self.checked_count
            # Persist the actual path list so a recovery retry can
            # reconstruct the original selection. Without this a
            # ``retryBodyFromFinishedJob``-driven retry would either be
            # rejected by the source-signature drift check (parent
            # snapshot is now over the pre-selection set — see
            # ``_capture_source_snapshots`` — but the ``include_paths``
            # the parent actually ran is the useful thing to compare
            # against a retry that also filters) or, once that hurdle is
            # cleared, silently re-import the files the user deliberately
            # deselected. Stored as a sorted list so the JSON round-trips
            # deterministically; the set is rebuilt in ``_apply_selection``.
            # Size cost is bounded by ``previewed_count`` (thousands of
            # short path strings in the worst realistic case) and is
            # accepted deliberately as the price of a retry that stays
            # true to the parent's scope.
            job_config["include_paths"] = sorted(include_paths)
        if move_target_snapshot is not None and not self.local_processing:
            job_config["after_process_move"] = {
                "remote_target_id": move_target_snapshot["id"],
                "target_name": move_target_snapshot["name"],
                # Persisted alongside the id so a recovery retry can
                # detect a Settings edit that would redirect the
                # chained transfer to a different host or root.
                # Parallels ``remote_target_snapshot`` for the primary
                # remote destination. See the parent-verification
                # block above.
                "target_snapshot": self.service._move_target_snapshot(
                    move_target_snapshot,
                ),
            }
        return job_config

    def _recovery_job_config(self) -> JsonDict:
        """The retry/resume lineage keys of the persisted job config."""
        parent_config = self.parent_config
        parent_resume = self.parent_resume
        parent_allowed_fingerprints = self.parent_allowed_fingerprints
        parent_id_raw = self.parent_id_raw
        carry_photo_ids = self.carry_photo_ids
        return {
            "carry_photo_ids": carry_photo_ids,
            # Recovery scope from ``_validate_parent_import_job``: the paths
            # the parent's landings sit at,
            # so this run recovers rows the parent's checkpoint missed, and the
            # photos still owed the tag/GPS pass. Persisted so a resume of
            # this run, should it be interrupted too, inherits both.
            "recover_landed_files": (
                parent_resume["landed_files"] if parent_resume else {}
            ),
            "untagged_photo_ids": (
                parent_resume["untagged_ids"] if parent_resume else []
            ),
            "paid_tag_photo_ids": (
                parent_resume["paid_tag_photo_ids"] if parent_resume else []
            ),
            # A preparation failure happens before the result can mark the
            # already-paid chain; keep its inherited evidence in the config.
            "chain_already_ran": bool(parent_resume and parent_resume["chain_already_ran"]),
            "chain_process_job_ids": parent_resume.get("chain_process_job_ids", []) if parent_resume else [],
            "chain_process_job_groups": parent_resume.get("chain_process_job_groups", []) if parent_resume else [],
            # Fingerprint sidecar to carry_photo_ids so a retry-of-retry
            # can still verify the inherited scope by stable identity
            # even after the grandparent's job has aged out of history.
            # Keyed by str(id) for JSON round-tripping; empty for
            # first-attempt imports or legacy parents with no
            # fingerprints of their own.
            "carry_photo_fingerprints": (
                {
                    str(pid): parent_allowed_fingerprints[pid]
                    for pid in (carry_photo_ids or [])
                    if parent_allowed_fingerprints
                    and pid in parent_allowed_fingerprints
                }
                if parent_allowed_fingerprints
                else {}
            ),
            # Persist the parent's id so the Jobs page's parallel-retry
            # gate (``hasActiveRetryFor``) can recognize this retry as
            # belonging to that parent and suppress a second Retry button
            # click while this run is still in flight. Without the field
            # on ``job_config`` the gate reads ``undefined`` on every
            # active job, so reselecting the failed parent renders a
            # live Retry button that would race the in-flight retry.
            "parent_import_job_id": (
                parent_id_raw.strip() if parent_id_raw else None
            ),
            # Root of the retry chain: the original failed import that
            # every retry (and retry-of-retry) descends from. Persisted
            # separately from ``parent_import_job_id`` so the Jobs page
            # can gate parallel launches on the original selection even
            # when the active job's direct parent is another retry.
            # Without this a retry-of-retry's ``parent_import_job_id``
            # points at the first retry, so reselecting the original
            # failed import still renders a live Retry button that would
            # race the in-flight retry. Inherits the parent's root when
            # the parent already carries one; otherwise the parent IS
            # the root of this chain.
            "root_import_job_id": (
                (parent_config.get("root_import_job_id")
                 or parent_id_raw.strip())
                if parent_config is not None and parent_id_raw
                else None
            ),
        }


class _RetryCheckStopped(Exception):
    """Cancel reached ``_RetryChecks`` before the import started."""


class ImportRetryRefused(RuntimeError):
    """A recovery retry's carried photos or sources changed since its parent ran."""


def _remote_view_for(remote_target: JsonDict | None) -> RemoteDestination | None:
    """The NAS view of a direct remote-target import, or None."""
    if remote_target is None:
        return None
    from import_job.remote_view import RemoteDestination

    return RemoteDestination(
        remote_target["remote"],
        remote_root=remote_target.get("remote_root") or remote_target["ssh_base"],
        mount_root=remote_target.get("mount_root") or remote_target["mount_base"],
    )


class _RetryChecks:
    """The file checks a recovery retry runs in its job before any copy.

    A retry inherits photos its parent landed (``carry_photo_ids``) and
    the parent's record of its sources. Confirming them reads files:
    each carried photo is hashed where it sits now, often on a NAS share,
    and each source is walked again. A request that did this held the
    library reservation for as long as the share took (over half an
    hour on a stalled share), so the job runs these checks in its first
    step, where Pause and Cancel reach them. Nothing is copied, tagged,
    processed or moved until they pass. A failure ends the job with
    ``import_not_started``, so its parent keeps its retry.

    The checks, in order:

    - a photo a later run moved (``after_process_move``) keeps its scope
      under its new path when its bytes still match
      (``ImportService._recover_relocated_descendant_landings``);
    - each carried photo's current path, size and hash must equal the
      fingerprint its parent recorded, because SQLite reuses the ID of a
      deleted photo;
    - each source's signature must equal the parent's snapshot, so a
      different card at the same path is not imported as a retry.
    """

    CARRY_LABEL = "Checking the photos this retry carries over"
    SOURCE_LABEL = "Checking the sources have not changed"

    def __init__(self, request: _ImportPhotosRequest) -> None:
        self.service = request.service
        self.carry_photo_ids = list(request.carry_photo_ids or [])
        carried = set(self.carry_photo_ids)
        # Only carried IDs are compared and persisted, so only their
        # files are read.
        self.expected = {
            pid: fingerprint
            for pid, fingerprint in (request.parent_allowed_fingerprints or {}).items()
            if pid in carried
        }
        takeover = request.parent_takeover_snapshot.get("takeover")
        # A private copy: the relocation check adds the moved paths to it.
        self.takeover: JsonDict = (
            json.loads(json.dumps(takeover)) if isinstance(takeover, dict) else {}
        )
        parent_resume = request.parent_resume
        self.landed_files: dict[str, list[int | str]] | None = (
            dict(parent_resume["landed_files"]) if parent_resume else None
        )
        self.sources = list(request.sources)
        self.source_snapshots: JsonDict = request.parent_source_snapshots or {}
        self.file_types = request.file_types
        self.recursive = request.recursive
        self.relocated = False
        # A remote-target retry checks carried photos on the NAS over SSH,
        # never through the share.
        self.remote = _remote_view_for(request.remote_transport())

    def _descendant_ids(self) -> set[str]:
        fingerprints = self.takeover.get("descendant_photo_fingerprints")
        return set(fingerprints) if isinstance(fingerprints, dict) else set()

    def needed(self) -> bool:
        return bool(self.expected or self.source_snapshots or self._descendant_ids())

    def run(self, job: JobDict, runner: JobRunner, db: Database) -> str | None:
        """Return why the retry must not start, or None when it may.

        Raises ``_RetryCheckStopped`` when the job is cancelled.
        """
        job_id = job["id"]
        runner.set_steps(job_id, [{"id": "retry-check", "label": "Check the retry"}])
        runner.update_step(job_id, "retry-check", status="running")
        error = self._check_carried_photos(job, runner, db) or self._check_sources(job, runner)
        if error is not None:
            runner.update_step(job_id, "retry-check", status="failed", error=error)
        else:
            runner.update_step(job_id, "retry-check", status="completed")
        return error

    def _progress(self, job: JobDict, runner: JobRunner, label: str, done: int, total: int, name: str) -> None:
        job["progress"].update({
            "current": done, "total": total, "current_file": name, "phase_label": label,
        })
        runner.update_step(
            job["id"], "retry-check", current_file=name,
            progress={"current": done, "total": total, "phase_label": label},
        )
        runner.push_event(job["id"], "progress", progress_event(label, done, total, name))

    def _check_carried_photos(self, job: JobDict, runner: JobRunner, db: Database) -> str | None:
        if not (self.expected or self._descendant_ids()):
            return None
        total = len(self._descendant_ids() | {str(pid) for pid in self.expected})
        done = 0

        def on_file(path: str) -> None:
            nonlocal done
            if runner.is_cancelled(job["id"]):
                raise _RetryCheckStopped
            done += 1
            self._progress(job, runner, self.CARRY_LABEL, done, total, os.path.basename(path))

        before = dict(self.takeover.get("descendant_landed_files") or {})
        if self._descendant_ids():
            self.takeover.setdefault("descendant_landed_files", {})
        try:
            current = self.service._recover_relocated_descendant_landings(
                db, self.takeover, self.expected, on_file, self.remote,
            )
        except DestinationUnavailable as e:
            return f"the NAS could not be reached over SSH to check the carried photos: {e}"
        moved = {
            path: identity
            for path, identity in (self.takeover.get("descendant_landed_files") or {}).items()
            if path not in before
        }
        if moved and self.landed_files is not None:
            self.landed_files.update(moved)
            self.relocated = True
        stale = [
            pid for pid in self.carry_photo_ids
            if pid in self.expected and current.get(pid) != self.expected[pid]
        ]
        if stale:
            return (
                "carry_photo_ids no longer matches the files the "
                "parent import landed (the numeric IDs now point "
                "at different photos, likely because the parent's "
                f"photos were deleted and re-imported): {stale[:5]}"
            )
        return None

    def _check_sources(self, job: JobDict, runner: JobRunner) -> str | None:
        if not self.source_snapshots:
            return None
        from import_job import _capture_source_snapshots
        from ingest import discover_source_files

        drifted_sources = []
        for index, src in enumerate(self.sources):
            if runner.is_cancelled(job["id"]):
                raise _RetryCheckStopped
            self._progress(job, runner, self.SOURCE_LABEL, index, len(self.sources), src)
            # The request admitted only sources the parent snapshotted.
            parent_snap = cast("JsonDict", self.source_snapshots.get(src) or {})
            # Reuse the same discovery + snapshot helpers the parent
            # ran through so a mismatch here reflects a genuine
            # source change, not a difference in enumeration logic.
            try:
                current_files = discover_source_files(
                    src, self.file_types, recursive=self.recursive,
                )
            except Exception:  # broad: an unreadable source refuses the retry, logged with its traceback
                log.exception(
                    "Failed to re-enumerate source for retry snapshot "
                    "check: %s", src,
                )
                drifted_sources.append(src)
                continue
            current_snap = _capture_source_snapshots(
                current_files, [src],
            ).get(src) or {}
            if current_snap.get("signature") != parent_snap.get("signature"):
                drifted_sources.append(src)
        if drifted_sources:
            return (
                "The source contents have changed since the original "
                "import (a different SD card at the same path, or new "
                "or missing files). Retrying would import files the "
                "original run never saw. Verify the source, then "
                "start a new import instead of retrying: "
                f"{drifted_sources[:3]}"
            )
        return None

    def publish(self, job: JobDict, db: Database) -> None:
        """Save the scope the checks settled on the job's config.

        A resume of this job reads its saved config, so the moved paths
        and the carried photos' current fingerprints must be there before
        anything is copied, not only on the final row.
        """
        updates: JsonDict = {
            "carry_photo_fingerprints": {
                str(pid): self.expected[pid]
                for pid in self.carry_photo_ids if pid in self.expected
            },
        }
        if self.landed_files is not None:
            updates["recover_landed_files"] = self.landed_files
        config = job.get("config") or {}
        if all(config.get(key) == value for key, value in updates.items()):
            return
        # Replaced whole: a poll may be serializing the old dict.
        job["config"] = {**config, **updates}
        with db.transaction(retry_busy=True):
            db.job_history.set_running_config(job["id"], json.dumps(job["config"]))


class _ImportPhotosJob:
    """The background work for one admitted import-photos request.

    Holds only what the worker reads, never the request's ``Database``.
    """

    def __init__(
        self, request: _ImportPhotosRequest, runner: JobRunner, remote_target: JsonDict | None, *,
        thumb_cache_dir: str, vireo_dir: str,
    ) -> None:
        self.service = request.service
        self.runner = runner
        self.remote_target = remote_target
        self.thumb_cache_dir = thumb_cache_dir
        self.vireo_dir = vireo_dir
        self.video_archive: VideoArchive | None = None
        self.include_videos = request.body.get("include_videos") is True
        self.sources = request.sources
        self.destination = request.destination
        self.managed_staging = request.managed_staging
        self.pending_archive_id = request.pending_archive_id
        self.defer_nas_transfer = request.defer_nas_transfer
        self.folder_template = request.folder_template
        self.file_types = request.file_types
        self.skip_duplicates = request.skip_duplicates
        self.verify_by_hash = request.verify_by_hash
        self.trust_likely_duplicates = request.trust_likely_duplicates
        self.recursive = request.recursive
        self.include_paths = request.include_paths
        self.previewed_count = request.previewed_count
        self.checked_count = request.checked_count
        self.part = request.import_part()
        self.after_import = request.after_import
        self.after_import_snapshot = request.after_import_snapshot
        self.move_target_snapshot = request.move_target_snapshot
        # Admission refused the request unless the tag options parsed.
        self.import_tags = cast("list[str]", request.import_tags)
        self.location_choices = cast("list[JsonDict]", request.location_choices)
        self.carry_photo_ids = request.carry_photo_ids
        self.parent_resume = request.parent_resume
        self.source_snapshots = request.parent_source_snapshots
        self.retry_checks = _RetryChecks(request) if request.parent_config is not None else None
        # Admission verified the catalog key.
        self.active_ws = cast("int", request.active_ws)

    def work(self, job: JobDict) -> JsonDict:
        from import_job import ImportParams

        service = self.service
        runner = self.runner
        stopped = self._run_retry_checks(job)
        if stopped is not None:
            return stopped
        parent_resume = self.parent_resume
        try:
            import_destination = self._prepare_import_destination(service.db_path)
        except Exception as exc:
            # No copying, cataloging, tagging or processing has begun. Keep
            # that evidence on both live snapshots and persisted history so
            # recovery does not depend on a per-file failure count.
            job["result"] = {
                "ok": False, "error": str(exc), "import_not_started": True,
            }
            if self.source_snapshots:
                job["result"]["source_snapshots"] = self.source_snapshots
            raise

        params = ImportParams(
            sources=self.sources,
            destination=import_destination,
            on_destination_ready=self._capture_archive if self.include_videos else None,
            folder_template=self.folder_template,
            file_types=self.file_types,
            skip_duplicates=self.skip_duplicates,
            verify_by_hash=self.verify_by_hash,
            trust_likely_duplicates=self.trust_likely_duplicates,
            recursive=self.recursive,
            after_import=self.after_import,
            remote_target=self.remote_target,
            vireo_dir=self.vireo_dir,
            thumb_cache_dir=self.thumb_cache_dir,
            include_paths=self.include_paths,
            previewed_count=self.previewed_count,
            checked_count=self.checked_count,
            part=self.part,
            carry_photo_ids=self.carry_photo_ids,
            recover_landed_files=parent_resume["landed_files"] if parent_resume else None,
        )
        try:
            result = self._import_watching_disk(job, params)
            if self.managed_staging:
                result["local_processing"] = True
                result["final_destination"] = self.destination
                result["staging_destination"] = import_destination
            self._apply_tags(job, result)
            # Atomically honor a pending pause/cancel before collection
            # publication and child-job handoff. The shared runner gate
            # rejects new requests once this final phase begins.
            if not runner.begin_uncancellable(job["id"]):
                result["cancelled"] = True
            # Skip re-chaining when this run is a tag-only resume of a
            # parent whose chain already ran (see
            # ``_interrupted_parent_resume``): the collection and
            # processing child are already there.
            if not (parent_resume and parent_resume.get("chain_already_ran")):
                chain_paid = self._chain_after_import(job, result)
            else:
                chain_paid = True
                result["after_import_skipped"] = (
                    "chain already ran on the interrupted parent"
                )
            # Record the chain independently of the tag pass: a tag-only
            # resume must not publish a second collection or processing job.
            # A cancelled run skipped the chain and still owes it.
            if (chain_paid and not result.get("cancelled")
                    and import_photos_ok(result) is not False):
                self._mark_post_import_step(job, "chained", result)
                result["chained"] = True
            # Both marks land on the final row either way, so a row that
            # has neither key predates them (``import_resume_takeover``).
            result.setdefault("tags_applied", False)
            result.setdefault("chained", False)
            return result
        finally:
            # run_import_job can flip destination folders from
            # ``missing`` to ``ok`` and re-scans landed files, so a
            # ready /api/photos/missing cache computed before the
            # import can now list rows whose originals are back on
            # disk. The other scan/import paths (rescan-this-folder,
            # import-in-place) already invalidate the cache after
            # they touch disk; do the same here so the banner/modal
            # stop offering ghosts for photos this job just restored,
            # even if the job failed part-way (rows land
            # incrementally). Best-effort: never let a cache-drop
            # failure mask the underlying import result.
            try:
                service.invalidate_missing_originals()
            except Exception:
                log.exception(
                    "Failed to invalidate missing-originals cache "
                    "after import-photos job",
                )

    def _import_watching_disk(self, job: JobDict, params: ImportParams) -> JsonDict:
        """Copy the photos and videos, warning on the job while a disk they go to is nearly full."""
        from import_job import run_import_job

        db_path = self.service.db_path
        written = [self.vireo_dir, os.path.dirname(db_path)]
        if params.remote_target is None:
            # An SSH import never reads its mounted folder, which may be offline.
            written.append(params.destination)
        with DiskSpaceWatch(self.runner, job, written, pauses=False):
            result = run_import_job(job, self.runner, db_path, self.active_ws, params)
            if self.include_videos and not result.get("cancelled"):
                self._copy_videos(job, result, params.destination)
            return result

    def _capture_archive(self, destination: str, mounts: dict[str, bool]) -> None:
        self.video_archive = VideoArchive(destination, mounts)

    def _copy_videos(self, job: JobDict, result: JsonDict, import_destination: str) -> None:
        runner = self.runner
        from video_import import import_videos
        from video_media import VideoError

        def video_progress(current: int, total: int, name: str) -> bool:
            # Stop between clips by returning True rather than raising, so
            # the photo counts and clip outcomes already gathered stay on
            # the cancelled job's result.
            runner.wait_if_paused(job["id"])
            if runner.is_cancelled(job["id"]):
                return True
            runner.push_event(job["id"], "progress", {
                "current": current, "total": total, "current_file": name,
                "phase": "Verifying videos", "eta_state": None, "eta_seconds": None,
                "phase_current": None, "phase_total": None, "phase_label": None,
            })
            return False

        # Video files have no card-cleanup manifest. Do not extend
        # the photo verification verdict to the combined selection.
        result["safe_to_format"] = False
        with Database(self.service.db_path) as video_db:
            video_db.verify_catalog_key(self.active_ws)
            try:
                if not self.video_archive or self.video_archive.path != os.path.realpath(import_destination):
                    raise VideoError("The video destination changed. Reconnect the original drive and retry.")
                result["videos"] = import_videos(
                    video_db, self.sources, self.video_archive,
                    recursive=self.recursive, progress=video_progress,
                    snapshots=result.setdefault("source_snapshots", {}), previous=self.source_snapshots,
                )
            except (OSError, VideoError) as exc:
                # Clip discovery fails before any clip is copied. Report it
                # as a video error so the photos already imported keep
                # their result instead of the whole job failing.
                result["videos"] = {"indexed": 0, "errors": [str(exc)], "warnings": []}
        if result["videos"].pop("cancelled", False):
            result["cancelled"] = True
        if result["videos"]["errors"]:
            result["ok"] = False
            result.setdefault("unsafe_files", []).extend(
                {"path": "Video", "reason": error} for error in result["videos"]["errors"]
            )

    def _run_retry_checks(self, job: JobDict) -> JsonDict | None:
        """Run a retry's file checks; return the result of a cancelled run.

        Raises ``ImportRetryRefused`` when the carried photos or the
        sources changed since the parent ran.
        """
        checks = self.retry_checks
        if checks is None or not checks.needed():
            return None
        if self.source_snapshots:
            # The checks can run for a long time (hashing carried photos on
            # a slow share). If Vireo stops meanwhile, the startup sweep
            # keeps this checkpoint on the interrupted row, so a retry of
            # this run still compares its sources with the card the
            # original import saw. The import's own checkpoints replace it.
            job["partial_result"] = {"source_snapshots": self.source_snapshots}
            self.runner.flush_partial_result(job)
        db = Database(self.service.db_path)
        try:
            db.verify_catalog_key(self.active_ws)
            try:
                error = checks.run(job, self.runner, db)
            except _RetryCheckStopped:
                return {"ok": False, "cancelled": True, "import_not_started": True}
            if error is None:
                checks.publish(job, db)
                if self.parent_resume is not None and checks.landed_files is not None:
                    self.parent_resume["landed_files"] = checks.landed_files
                return None
        finally:
            db.close()
        # Nothing was copied, tagged or processed, as when preparing the
        # destination fails below; the parent keeps its retry.
        job["result"] = {"ok": False, "error": error, "import_not_started": True}
        if self.source_snapshots:
            job["result"]["source_snapshots"] = self.source_snapshots
        raise ImportRetryRefused(error)

    def _prepare_import_destination(self, db_path: str | None = None) -> str:
        """Return where this run copies to, preparing local staging if used."""
        import_destination = self.destination
        managed_staging = self.managed_staging
        if managed_staging:
            from local_processing import existing_archive_bytes, selected_source_files, storage_plan, total_file_bytes
            import_destination = managed_staging["destination"]
            files = selected_source_files(self.sources, self.file_types, self.recursive)
            if not self.source_snapshots:
                from import_job import _capture_source_snapshots
                # Match normal import discovery: snapshot every source file
                # before applying the user's per-file selection, so retries
                # can compare the unchanged card even after a space failure.
                self.source_snapshots = _capture_source_snapshots(files, self.sources)
            if self.include_paths is not None:
                files = [p for p in files if str(p) in self.include_paths]
            files = list(dict.fromkeys(files))
            from working_copy_cache import prepare_job_space

            total = total_file_bytes(files)
            staged = existing_archive_bytes(import_destination, files, self.folder_template)
            if db_path:
                from local_processing import RESERVED_FREE_BYTES, estimate_required_bytes

                prepare_job_space(
                    db_path, self.vireo_dir, self.vireo_dir,
                    estimate_required_bytes(total) - min(staged, total), RESERVED_FREE_BYTES,
                )
            space = storage_plan(self.vireo_dir, total, staged_bytes=staged)
            if not space["enough"]:
                raise ValueError("Not enough free space on this computer for temporary processing. Free up space or import fewer photos.")
            os.makedirs(import_destination, exist_ok=True)
            if self.pending_archive_id:
                from pending_archives import register_pending_archive
                with Database(self.service.db_path) as pending_db:
                    pending_db.verify_catalog_key(self.active_ws)
                    register_pending_archive(
                        pending_db, self.pending_archive_id, self.destination, import_destination,
                        self.move_target_snapshot,
                    )
        return import_destination

    def _apply_tags(self, job: JobDict, result: JsonDict) -> bool:
        """Run the tag/GPS pass; return whether it recorded errors.

        An interrupted parent never reached its tag/GPS pass, so a
        resume applies it to the photos that parent landed (its
        checkpointed ids, inherited untagged ids, and rows this run
        recovered by path) along with its own. Every other carried
        photo was tagged and located by the run that landed it;
        re-resolving GPS for those would overwrite any location the
        user has corrected since.
        """
        parent_resume = self.parent_resume
        carried = set(self.carry_photo_ids or ())
        # With duplicate skipping off, the parent's landings come back
        # as this run's adoptions; they are tagged only if owed.
        parent_landings = set(result.get("parent_landing_ids") or [])
        tag_photo_ids = [
            pid for pid in result.get("photo_ids") or []
            if pid not in parent_landings
        ]
        seen = set(tag_photo_ids)
        owed = [
            pid for pid in (parent_resume or {}).get("untagged_ids", [])
            if pid in carried
        ]
        if parent_resume and not parent_resume["tags_applied"]:
            owed += sorted(parent_landings - set(parent_resume.get("paid_tag_photo_ids", [])))
        for pid in owed:
            if pid not in seen:
                seen.add(pid)
                tag_photo_ids.append(pid)
        self.service._apply_import_tags(
            self.active_ws, tag_photo_ids, self.import_tags,
            self.location_choices, result, job=job, runner=self.runner,
        )
        tag_errors = bool((result.get("tagging") or {}).get("errors"))
        # A pass Stop cut short, or one with failed tags or locations,
        # still owes work; leave it unmarked so a resume replays it.
        if not result.get("cancelled") and not tag_errors:
            self._mark_post_import_step(job, "tags_applied")
            result["tags_applied"] = True
        return tag_errors

    def _mark_post_import_step(self, job: JobDict, step: str, result: JsonDict | None = None) -> None:
        """Record a finished post-import step on the history row now.

        A restart before the runner writes the final result leaves the row
        marked interrupted; these marks tell a resume which side effects
        already happened (``_interrupted_parent_resume``) so it doesn't
        tag, collect or chain the same photos twice. ``result``, once the
        run is otherwise done, rides along so the row still carries what
        an ordinary retry needs (``failed`` and the rest).

        Callers also set the mark on the returned result, so the final row
        keeps it: once this run is a resume, its marks are how a later
        Resume of the interrupted import it descends from learns the work
        was already done (``import_resume_takeover``).
        """
        job["partial_result"] = {
            **(job.get("partial_result") or {}), **(result or {}), step: True,
        }
        self.runner.flush_partial_result(job)

    def _chain_after_import(self, job: JobDict, result: JsonDict) -> bool:
        """Create the import collection and optionally enqueue processing.

        Every skip is written to the result as ``after_import_skipped``
        so the jobs panel shows exactly why processing did not run.  The
        Returns whether the requested chain was paid: a failed handoff
        remains resumable even when importing and tagging succeeded.
        The collection is independent: every successful import with new
        photos gets one, including the import-only choice.
        """
        service = self.service
        active_ws = self.active_ws
        after_import = self.after_import
        pending_archive_id = self.pending_archive_id
        photo_ids = result.get("photo_ids") or []
        carry_photo_ids = list(
            (job.get("config") or {}).get("carry_photo_ids") or []
        )
        carried_already = set(carry_photo_ids)
        carry_photo_ids += [
            pid for pid in result.get("recovered_photo_ids") or []
            if pid not in carried_already
        ]
        thread_db, col_id = service._record_import_collection(
            result, active_ws, chain_photo_ids=carry_photo_ids,
            label=f" (part {self.part.number})" if self.part is not None else "",
        )
        if pending_archive_id:
            if thread_db is not None:
                thread_db.pending_archives.attach_collection(col_id, pending_archive_id)
                thread_db.commit()
            result["nas_transfer_deferred"] = True
            result["pending_archive_id"] = pending_archive_id
        # Recovery-retry imports may carry forward files earlier
        # attempts landed. The original failed run skipped its
        # after-import chain because ``ok`` was False, so those files
        # were never processed. Roll them into the chain scope now so
        # the collection AND the folder-based after-move both cover
        # the complete original import, not just the newly-recovered
        # files. ``carried_photo_ids`` on the result is the validated
        # subset actually included, so a stale ID never leaks into
        # this scope.
        chain_scope = photo_ids + list(
            result.get("carried_photo_ids") or []
        )

        if after_import is None:
            result["after_import_skipped"] = "import-only"
            return not chain_scope or col_id is not None
        # ``photos_ok``: every photo was imported. A sidecar whose keywords
        # were not imported fails the job but not that: the photos are
        # cataloged, so processing still runs.
        if not import_photos_ok(result):
            result["after_import_skipped"] = "import failed"
            return False
        if result.get("cancelled"):
            result["after_import_skipped"] = "import cancelled"
            return False
        if not chain_scope:
            result["after_import_skipped"] = "no new photos"
            return True
        if col_id is None:
            result["after_import_skipped"] = (
                "failed to create import collection"
            )
            return False
        # ``_record_import_collection`` returns its database with the id.
        thread_db = cast("Database", thread_db)
        try:
            return self._enqueue_chained_processing(
                job, result, thread_db, col_id, chain_scope)
        except Exception as e:
            # The import itself succeeded — record the chaining failure
            # rather than flipping the whole job red, but never
            # silently: the user asked for processing and must see it
            # didn't start.
            log.exception("after-import chaining failed")
            result["after_import_skipped"] = (
                f"failed to enqueue processing: {e}"
            )
            return False

    def _enqueue_chained_processing(
        self, job: JobDict, result: JsonDict, thread_db: Database, col_id: int, chain_scope: list[int],
    ) -> bool:
        """Queue the after-import processing run (and its planned NAS move).

        Returns whether the chain was paid; a blocked process records why
        on ``result`` and still fires the accepted move off the import.
        """
        service = self.service
        active_ws = self.active_ws
        # ``_chain_after_import`` returned when there is no process id.
        after_import = cast("int", self.after_import)
        move_target_snapshot = self.move_target_snapshot
        after_move = None
        if move_target_snapshot is not None and not self.defer_nas_transfer:
            after_move = self._plan_after_move(thread_db, chain_scope)
        process_job_id, model_warning, process_blocker = (
            service.enqueue_process_job(
                thread_db, self.runner, active_ws,
                collection_id=col_id,
                process_id=after_import,
                chained_from=job["id"],
                expanded=self.after_import_snapshot,
                after_move=after_move,
            )
        )
        if process_blocker:
            result["after_import_skipped"] = process_blocker
            if after_move:
                # Processing is paused before any pipeline job was
                # enqueued (e.g. Classify needs a species list the
                # user hasn't downloaded yet), so the finally-hook
                # that normally fires the chained NAS move never
                # runs. But the user accepted a chain that ends on
                # the NAS — leaving these photos in the local
                # archive without saying so would break the promise
                # and hide the outcome behind an "after_import
                # skipped" pill that doesn't mention the move. Fire
                # the move here off the import job itself, so the
                # "photos end on the NAS" invariant holds the same
                # way it does for a runtime process failure. The
                # hook writes move_job_ids / after_move_errors on
                # the import result and adds a "Move to NAS" step
                # to the import job's tree, so the outcome is
                # visible either way.
                service.chain_after_move(
                    job, result, after_move, active_ws)
            return False
        result["process_job_id"] = process_job_id
        # ``after_move`` is only planned when there is a move target.
        if after_move is not None and move_target_snapshot is not None:
            # Surface the planned move on the import's result card so
            # the user can see what will happen before it fires —
            # including, honestly, that nothing (or not everything)
            # will move when folders were skipped.
            result["after_process_move_planned"] = {
                "target_name": move_target_snapshot["name"],
                "folders": after_move["folders"],
            }
            if after_move.get("skip_note"):
                result["after_process_move_planned"]["note"] = (
                    after_move["skip_note"])
        if model_warning:
            result["model_warning"] = model_warning
        return process_job_id is not None

    def _plan_after_move(self, thread_db: Database, chain_scope: Sequence[int]) -> JsonDict:
        """Which imported folders must the chained NAS move relocate?

        Computed here — not at request time — because the archive
        folder rows only exist once the copy has landed. Minimal
        non-nested set: moving an ancestor also moves its
        descendants. The target itself is the enqueue-time
        snapshot, so a Settings edit mid-chain can't redirect the
        move. Uses ``chain_scope`` so a recovery retry moves the
        folders holding the original run's successful files too.
        """
        from import_chain import minimal_move_set

        # Only planned when there is a move target.
        move_target_snapshot = cast("JsonDict", self.move_target_snapshot)
        folder_rows = []
        for i in range(0, len(chain_scope), 500):
            chunk = chain_scope[i:i + 500]
            folder_rows.extend(thread_db.photo_visibility.folder_rows_for_photos(chunk))
        root = move_target_snapshot["local_archive_root"]
        moves, move_skips = minimal_move_set(
            root, [(r["id"], r["path"]) for r in folder_rows])
        after_move = {
            "target": move_target_snapshot,
            "folders": moves,
        }
        if move_skips:
            # Importing straight into the archive root with a
            # template that renders empty catalogs photos ON
            # the root folder itself; minimal_move_set refuses
            # to move the root (it would sweep unrelated
            # shoots into the transfer). Say so instead of a
            # bare "no folders to move" — the user accepted a
            # chain that ends on the NAS, and these photos
            # won't get there.
            prefix = "photos" if not moves else "some photos"
            if any(s["reason"] == "root" for s in move_skips):
                after_move["skip_note"] = (
                    prefix + " landed directly in the archive "
                    "root — moving the root would sweep "
                    "unrelated shoots into the transfer, so "
                    "they stay local. Move them from the Organize "
                    "page")
            else:
                after_move["skip_note"] = (
                    prefix + " landed outside the archive "
                    "root, so they stay local. Move them from "
                    "the Organize page")
        return after_move
