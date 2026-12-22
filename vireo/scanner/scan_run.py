"""``scan()`` and ``_ScanRun``, the orchestrator that runs one scan's phases in order.

Each phase is a collaborator in its own module: ``discovery``
(``_Discovery``), ``folders`` (``_ScanFolders``), ``triage``
(``_IncrementalTriage``), ``features`` (``_FeatureHasher``), ``indexing``
(``_FileIndexer``), ``companion_keep`` and ``companion_attach``
(companion JPEGs), sharing the signals and tally in ``run_state``.
Metadata extraction and the end-of-scan pairing and working-copy pass
run here. The SQL lives in ``repositories/scanning.py`` (``db.scanning``).
"""

from __future__ import annotations

import errno
import logging
import os
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from image_loader import is_excluded_scan_path
from metadata import exiftool_timeouts, extract_metadata
from scanner.cache_invalidation import _sweep_untracked_previews_for_photos
from scanner.companion_attach import _CompanionGroups
from scanner.companion_keep import _CompanionFills, _KnownCompanionKeeper
from scanner.companions import _KnownCompanions, _pair_raw_jpeg_companions
from scanner.discovery import _Discovery
from scanner.features import _FeatureHasher
from scanner.file_source import FileSource, current_source, using_source
from scanner.folders import _ScanFolders
from scanner.indexing import _CollectionMembership, _FileIndexer
from scanner.options import ScanControl, ScanHooks, ScanOptions
from scanner.run_state import _ScanSignals, _ScanTally
from scanner.status import _status_callback_supports_phase
from scanner.triage import _incremental_photo_index, _IncrementalTriage
from scanner.volume_outage import (
    ScanVolumeOffline,
    ShareLostInsideLease,
    ShareProbes,
    _VolumeOutageWait,
    find_network_share,
)
from scanner.working_copies import _extract_working_copies
from volume_reachability import is_offline_error, network_root_reachable, probe_root

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable

    from db import Database
    from scanner.scan_types import CatalogFolderPath, ExifMetadata, FolderAliases, PhotoIdentity, StrPath

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class _ResolvedScanRoot:
    """The cataloged root a scan walks and the caller's inputs rebased under it.

    ``root_path`` is the catalog's spelling of the root; the path lists are
    the caller's ``ScanOptions`` values re-expressed under it, and
    ``frozen_files`` is the discovered-files manifest consumed into a list
    (None when the scan walks the filesystem).
    """

    root_path: Path
    restrict_dirs: Iterable[StrPath] | None
    restrict_files: Iterable[StrPath] | None
    skip_paths: Collection[StrPath] | None
    frozen_files: list[StrPath] | None


_EMPTY_SCAN_COUNTS = {
    "discovered": 0, "indexed": 0, "vanished": 0, "skipped_uncataloged": 0,
    "merged_companions": 0, "known_companions": 0, "metadata_timed_out": 0,
}


def scan(
    root: StrPath, db: Database, *, options: ScanOptions | None = None,
    hooks: ScanHooks | None = None, control: ScanControl | None = None,
    counts: dict[str, int] | None = None,
    reported_photo_identities: dict[int, PhotoIdentity] | None = None,
) -> dict[str, int]:
    """Walk a folder tree, discover photos, read metadata, populate database.

    Args:
        root: path to the root folder to scan
        db: Database instance
        options: ``ScanOptions`` — scope and catalog policy (defaults when
            omitted).
        hooks: ``ScanHooks`` — progress, status and per-photo callbacks.
        control: ``ScanControl`` — the cancel and pause probes.
        counts: optional dict the scan fills in as it runs, with the same
            keys it returns. Because scan() commits incrementally and can
            raise after many photos have landed (cancellation, a post-loop
            pass, a DB error), the return value alone would force callers
            to report zero for a run that really did catalog thousands.
            Pass a dict here to read accurate counts on any exit path.
        reported_photo_identities: optional dict shared across all scanner
            calls feeding one receiver. Stores the catalog identity reported
            for each id, so a later root cannot substitute an unrelated pair
            for a deleted photo reported by an earlier root.

    Returns:
        dict with ``discovered`` (files the walk turned up), ``indexed``
        (files that ended this run with a catalog row — including ones an
        incremental scan revalidated without changing, so this is "rows
        this run vouched for", not "rows newly created"), ``vanished``
        (discovered but gone by the time we stat'd them, the shape a
        network share dropping mid-scan takes), ``skipped_uncataloged``
        (update-only scans declining to insert), and
        ``merged_companions`` (JPEGs folded into a same-basename RAW's
        row, which are discounted from ``indexed`` because they stop
        being photos of their own), and ``known_companions`` (JPEGs the
        catalog already holds as their RAW's companion, found unchanged
        and left in place rather than re-imported and merged again).
        Build user-facing counts from ``indexed``, never from the progress
        counter — progress advances for skipped files too.
    """
    options = ScanOptions() if options is None else options
    hooks = ScanHooks() if hooks is None else hooks
    control = ScanControl() if control is None else control
    # Same object the caller passed (so it can read counts after an
    # exception) or a fresh one; either way start from a known shape.
    counts = {} if counts is None else counts
    counts.update(_EMPTY_SCAN_COUNTS)
    with using_source(FileSource(options.remote_files)):
        resolved = _resolve_scan_root(
            root, db, options.restrict_dirs, options.restrict_files,
            options.skip_paths, options.discovered_files,
        )
        if resolved is None:
            return counts
        from file_identity import catalog_folder_aliases, catalog_folder_path

        _ScanRun(
            root, resolved, db, counts,
            catalog_folder_path=catalog_folder_path,
            catalog_folder_aliases=catalog_folder_aliases,
            options=options,
            hooks=hooks,
            control=control,
            reported_photo_identities=reported_photo_identities,
        ).run()
    return counts


def _resolve_scan_root(
    root: StrPath, db: Database, restrict_dirs: Iterable[StrPath] | None,
    restrict_files: Iterable[StrPath] | None, skip_paths: Collection[StrPath] | None,
    discovered_files: Iterable[StrPath] | None,
) -> _ResolvedScanRoot | None:
    """The cataloged root and the caller's inputs rebased under it.

    Returns a ``_ResolvedScanRoot``, or ``None`` when the root must not be
    scanned (an other-app data bundle, or a missing root without a frozen
    manifest).
    """
    root_path = Path(root)
    # Don't open the root at all if the root is, or sits inside, an
    # other-app data bundle. prune_scan_dirs below only filters
    # *children*, so a root of e.g.
    # ``~/Pictures/Photos Library.photoslibrary`` — or a directly
    # selected/stale subfolder like ``.../Photos Library.photoslibrary/originals``
    # — would still trigger the macOS "access data from other apps" TCC
    # prompt this guard exists to avoid. Check every ancestor, not just
    # the leaf name. This must run BEFORE ``root_path.is_dir()``: is_dir
    # follows symlinks and stat's the target, so for a directly selected
    # bundle (or a symlink to one), the existence test alone is enough
    # to trip the TCC prompt — mirroring the restrict_dirs branch below.
    # Both bail-outs below return None, and ``scan()`` returns the same
    # counts shape as a completed scan (all zeros) rather than None, so
    # callers can total up ``indexed`` across roots without special-casing
    # the roots that never ran. See the summary block in
    # ``_ScanTally.log_summary``.
    source = current_source()
    if not source.covers(root_path) and is_excluded_scan_path(root_path):
        log.info(
            "Skipping other-app data bundle as scan root: %s", root_path,
        )
        return None
    from file_identity import catalog_scan_root

    original_root = os.path.abspath(root_path)
    # A remote-file scan names its root by catalog path already, and
    # mapping an alias would lstat the share.
    root_path = Path(original_root if source.remote else catalog_scan_root(db, original_root))
    if str(root_path) != original_root:
        restrict_dirs, restrict_files, skip_paths, discovered_files = (
            _rebase_scan_inputs(
                original_root, root_path,
                restrict_dirs, restrict_files, skip_paths, discovered_files,
            )
        )
    # A frozen manifest may be any iterable, including a generator. Consume
    # it exactly once so the missing-root guard can distinguish an empty
    # manifest from promised work without exhausting the later work queue.
    frozen_files = (
        None if discovered_files is None else list(discovered_files)
    )
    if not (source.covers(root_path) or root_path.is_dir()):
        # A frozen manifest promised these files exist; the missing root
        # is a source-level failure the caller must see (an SD card
        # ejected between discovery and scan, or a network mount that
        # dropped). Silently returning zero counts would hide the loss
        # from ``root_errors``, so the multi-source coordinator would
        # advance its "Overall" denominator without ever processing this
        # source and mark the import successful on an incomplete set.
        # Without a manifest, missing roots stay a benign no-op — an
        # empty-manifest run wants the same shape a completed one has.
        if frozen_files:
            raise FileNotFoundError(
                errno.ENOENT,
                "scan root disappeared between discovery and scan",
                str(root_path),
            )
        log.warning("Root path does not exist or is not a directory: %s", root)
        return None
    return _ResolvedScanRoot(
        root_path, restrict_dirs, restrict_files, skip_paths, frozen_files,
    )


def _rebase_scan_inputs(
    original_root: str, root_path: Path, restrict_dirs: Iterable[StrPath] | None,
    restrict_files: Iterable[StrPath] | None, skip_paths: Iterable[StrPath] | None,
    discovered_files: Iterable[StrPath] | None,
) -> tuple[list[str] | None, list[str] | None, set[str] | None, list[Path] | None]:
    """Re-express the caller's paths under the cataloged root spelling."""
    def rebase_scan_path(path: StrPath) -> str:
        path = os.path.abspath(path)
        try:
            if os.path.commonpath([original_root, path]) == original_root:
                return str(root_path / os.path.relpath(path, original_root))
        except ValueError:
            pass
        return path

    restrict_dirs = None if restrict_dirs is None else [rebase_scan_path(p) for p in restrict_dirs]
    restrict_files = None if restrict_files is None else [rebase_scan_path(p) for p in restrict_files]
    skip_paths = None if skip_paths is None else {rebase_scan_path(p) for p in skip_paths}
    discovered_files = None if discovered_files is None else [Path(rebase_scan_path(p)) for p in discovered_files]
    return restrict_dirs, restrict_files, skip_paths, discovered_files



class _MetadataTimeouts:
    """The ExifTool batches that timed out during one scan's metadata phase."""

    def __init__(self, total: int) -> None:
        self.current = 0
        self.total = total
        self.last_batch = 0
        self.retrying = False
        self.given_up: set[str] = set()

    def record(self, paths: list[str], retrying: bool) -> None:
        self.last_batch = len(paths)
        self.retrying = retrying
        if not retrying:
            self.given_up.update(paths)

    def note(self) -> str:
        """The status suffix for the timeouts so far, empty when there were none."""
        parts = []
        if self.retrying:
            files = "file" if self.last_batch == 1 else "files"
            parts.append(f"ExifTool gave no answer for {self.last_batch} {files}; retrying them in smaller batches")
        if self.given_up:
            files = "file" if len(self.given_up) == 1 else "files"
            parts.append(f"{len(self.given_up)} {files} left without metadata after ExifTool timed out")
        return ". " + ". ".join(parts) if parts else ""


class _ScanRun:
    """One ``scan()`` past its early exits.

    Walks the phases in order — discovery, the incremental pre-pass,
    batched metadata extraction, parallel hashing feeding the per-file
    catalog loop, then companion pairing and working copies. Each phase
    is a collaborator that owns the state only it mutates; the run hands
    each one the signals, the tally and the earlier phases' results it
    needs, and holds nothing else of its own.
    """

    # Set when the metadata phase starts.
    _metadata_timeouts: _MetadataTimeouts

    def __init__(
        self, root: StrPath, resolved: _ResolvedScanRoot, db: Database, counts: dict[str, int], *,
        catalog_folder_path: CatalogFolderPath, catalog_folder_aliases: Callable[[Database], FolderAliases],
        options: ScanOptions, hooks: ScanHooks, control: ScanControl,
        reported_photo_identities: dict[int, PhotoIdentity] | None = None,
    ) -> None:
        self.root = root
        self.root_path = resolved.root_path
        self.db = db
        self.catalog_folder_path = catalog_folder_path
        self.catalog_folder_aliases = catalog_folder_aliases
        self.options = options
        # The rebased spellings ``_resolve_scan_root`` returned, not the
        # caller's ``options`` values.
        # Discovery and folder registration both traverse this scope. Retain
        # it once so a caller-provided generator is reusable by both passes.
        self.restrict_dirs = (
            None if resolved.restrict_dirs is None else tuple(resolved.restrict_dirs)
        )
        self.signals = _ScanSignals(
            control.cancel_check, hooks.status,
            _status_callback_supports_phase(hooks.status),
        )
        # A remote-target import reads its files over SSH and from local
        # copies, never through the share, so it has no outage to wait out
        # (and probing a stale share would stall it for nothing).
        self.outage = _VolumeOutageWait(
            resolved.root_path, self.signals,
            share=(
                find_network_share(resolved.root_path)
                if options.volume_outage_wait_secs > 0 and not options.remote_files
                else None
            ),
            max_wait_secs=options.volume_outage_wait_secs,
            probes=ShareProbes(is_offline_error, probe_root, network_root_reachable),
        )
        self.tally = _ScanTally(
            counts,
            progress_callback=hooks.progress,
            photo_callback=hooks.photo,
            photo_merged_callback=hooks.photo_merged,
            reported_identities=reported_photo_identities,
            sidecar_error_callback=hooks.sidecar_error,
        )
        self.discovery = _Discovery(
            root, resolved.root_path, resolved.frozen_files,
            signals=self.signals,
            restrict_dirs=self.restrict_dirs,
            restrict_files=resolved.restrict_files,
            skip_paths=resolved.skip_paths,
            recursive=options.recursive,
            permission_error_callback=hooks.permission_error,
            is_outage=self.outage.is_outage,
        )
        self.hasher = _FeatureHasher(
            verified_destinations=options.verified_destinations,
            signals=self.signals,
            pause_check=control.pause_check,
            cancel_only_check=control.cancel_only_check,
        )

    def run(self) -> None:
        # Discovery keeps no state between attempts, so an outage mid-walk
        # restarts the walk once the share is back.
        self.outage.call(self.discovery.discover_files, self.root_path)
        self._count_discovered()
        self._load_catalog_state()
        files_to_process = self.triage.triage_files()
        paths_to_extract, metadata_map = self._extract_metadata(files_to_process)
        indexer = self._index_files(
            files_to_process, paths_to_extract, metadata_map,
        )
        self._finish_catalog(indexer.invalidated_photo_ids)
        self.tally.log_summary()

    def _count_discovered(self) -> None:
        excluded_frozen = self.discovery.excluded_frozen
        # Excluded frozen paths were part of the caller's promised manifest.
        # Account for them as vanished work so progress still reaches that
        # frozen denominator and import-in-place surfaces a partial-source
        # failure instead of silently succeeding on a smaller queue.
        self.tally.start(
            len(self.discovery.image_files) + excluded_frozen, excluded_frozen,
        )
        log.info("Found %d images in %s", self.tally.total, self.root)
        self.tally.report_progress()

    def _load_catalog_state(self) -> None:
        """Read what the pre-pass compares against and build its collaborators.

        The catalog reads run in a fixed order: the incremental baselines,
        the collection-change counter, then the folder aliases.
        """
        db = self.db
        options = self.options
        image_files = self.discovery.image_files
        existing_by_path = (
            _incremental_photo_index(db, image_files)
            if options.incremental else {}
        )
        known_companions = _KnownCompanions(db)
        # Cataloged rows the pre-pass sends for re-reading. The pre-pass
        # fills it; the companion keeper reads it in the per-file loop.
        reprocessed_row_ids = set()
        self.fills = _CompanionFills(db)
        self.collections = _CollectionMembership(db)
        self.folders = _ScanFolders(
            db, self.root_path,
            restrict_dirs=self.restrict_dirs,
            effective_restrict_dirs=self.discovery.effective_restrict_dirs,
            register_restrict_dirs_as_roots=options.register_restrict_dirs_as_roots,
            photo_grants_only=options.photo_grants_only,
            catalog_folder_path=self.catalog_folder_path,
            folder_aliases=self.catalog_folder_aliases(db),
        )
        self.keeper = _KnownCompanionKeeper(
            db,
            tally=self.tally,
            fills=self.fills,
            known_companions=known_companions,
            reprocessed_row_ids=reprocessed_row_ids,
            extract_full_metadata=options.extract_full_metadata,
        )
        self.triage = _IncrementalTriage(
            db, image_files,
            tally=self.tally,
            signals=self.signals,
            folders=self.folders,
            keeper=self.keeper,
            existing_by_path=existing_by_path,
            known_companions=known_companions,
            reprocessed_row_ids=reprocessed_row_ids,
            incremental=options.incremental,
            repair_missing_metadata=options.repair_missing_metadata,
            outage=self.outage,
        )

    # -- metadata ----------------------------------------------------

    def _extract_metadata(self, files_to_process: list[Path]) -> tuple[list[str], dict[str, ExifMetadata]]:
        """Batch-read ExifTool metadata.

        Returns the paths it was asked for and the metadata map.
        """
        # Batch extract metadata via ExifTool only for files that need
        # processing. A remote file is read from its local copy, and its
        # results are keyed back to the catalog path.
        source = current_source()
        paths_to_extract = [source.content(ip) for ip in files_to_process]
        self._metadata_timeouts = _MetadataTimeouts(len(paths_to_extract))
        if paths_to_extract:
            self._metadata_progress(0, len(paths_to_extract))
        self.signals.check_cancelled()

        given_up = self._metadata_timeouts.given_up
        unread = None
        with exiftool_timeouts(self._metadata_timed_out):
            metadata_map = (
                extract_metadata(
                    paths_to_extract,
                    progress_callback=self._metadata_progress,
                    checkpoint=self.signals.check_cancelled,
                )
                if paths_to_extract else {}
            )
            if source.remote:
                # Counted before the map is rekeyed to catalog paths.
                unread = given_up - metadata_map.keys()
                metadata_map = source.catalog_metadata(files_to_process, metadata_map)
            self.signals.check_cancelled()
            self._reextract_after_outage(paths_to_extract, metadata_map)
        if unread is None:
            unread = given_up - metadata_map.keys()
        self.tally.counts["metadata_timed_out"] += len(unread)
        return paths_to_extract, metadata_map

    def _reextract_after_outage(self, paths: list[str], metadata_map: dict[str, ExifMetadata]) -> None:
        """Read again the files ExifTool could not reach while the share was down.

        ExifTool leaves an unreadable file out of its answer rather than
        failing the batch, so a share that drops mid-extraction shows up
        as missing entries with the scan root gone. All re-reads share one
        wait deadline, so a share that keeps dropping cannot hold the scan
        past ``volume_outage_wait_secs``.
        """
        missing = [path for path in paths if path not in metadata_map]
        started = time.monotonic()
        try:
            while missing and self.outage.root_offline():
                self.outage.wait_for_share(Path(missing[0]), started=started)
                metadata_map.update(extract_metadata(
                    missing,
                    progress_callback=self._metadata_progress,
                    checkpoint=self.signals.check_cancelled,
                ))
                missing = [path for path in missing if path not in metadata_map]
        except ScanVolumeOffline as exc:
            # The pre-pass may already have committed work in this scope;
            # flag it partial so the folders do not read as fully scanned.
            try:
                self.folders.update_folder_status("partial", only_from_partial=False, error=exc)
            except sqlite3.Error:
                log.exception("Failed to flag folders partial after the share stayed away")
            raise

    def _metadata_progress(self, current: int, total: int) -> None:
        """A batch finished, retries included."""
        timeouts = self._metadata_timeouts
        timeouts.current, timeouts.total, timeouts.retrying = current, total, False
        self._emit_metadata_status()

    def _metadata_timed_out(self, paths: list[str], retrying: bool) -> None:
        """Say in the scan's status that ExifTool gave no answer for a batch.

        A batch that times out is split and run again, and each attempt
        waits out the whole timeout, so the file count can stand still for
        many minutes.
        """
        self._metadata_timeouts.record(paths, retrying)
        self._emit_metadata_status()

    def _emit_metadata_status(self) -> None:
        timeouts = self._metadata_timeouts
        self.signals.emit_status(
            f"Extracting metadata ({timeouts.current} / {timeouts.total} files){timeouts.note()}...",
            phase_current=timeouts.current,
            phase_total=timeouts.total,
            phase_label="Extracting metadata",
        )

    # -- main loop ---------------------------------------------------

    def _index_files(
        self, files_to_process: list[Path], paths_to_extract: list[str],
        metadata_map: dict[str, ExifMetadata],
    ) -> _FileIndexer:
        """Hash and catalog every file; returns the ``_FileIndexer`` that did."""
        options = self.options
        indexer = _FileIndexer(
            self.db, metadata_map,
            tally=self.tally,
            folders=self.folders,
            keeper=self.keeper,
            fills=self.fills,
            collections=self.collections,
            allow_photo_inserts=options.allow_photo_inserts,
            extract_full_metadata=options.extract_full_metadata,
            vireo_dir=options.vireo_dir,
            thumb_cache_dir=options.thumb_cache_dir,
            outage=self.outage,
        )
        groups = _CompanionGroups(
            self.db,
            tally=self.tally,
            keeper=self.keeper,
            catalog_file=indexer.catalog_file,
            extract_full_metadata=options.extract_full_metadata,
            vireo_dir=options.vireo_dir,
            thumb_cache_dir=options.thumb_cache_dir,
        )
        groups.track_companion_groups(files_to_process)
        try:
            self._hash_and_index(files_to_process, paths_to_extract, indexer, groups)
            groups.resolve_remaining_groups()
        except BaseException as exc:
            # broad: any interruption, cancel included, marks the folders partial and re-raises.
            # Waiting JPEGs have not been indexed or reported yet. Leave
            # them untouched if their group is interrupted: the partial
            # folder status makes the next scan retry the whole group.
            # Do not attempt new pairing writes after a database failure.
            # Per-file loop died mid-way (DB error, signal, etc). Roll back any
            # half-applied write so the partial-status UPDATE below runs on a
            # clean transaction, then flag every folder in scope as 'partial' so
            # callers can detect and re-scan.
            try:
                self.db.rollback()
            except Exception:  # broad: must not replace the scan failure re-raised below
                log.exception("Rollback after scan failure also failed")
            try:
                self.folders.update_folder_status("partial", only_from_partial=False, error=exc)
            except Exception:  # broad: must not replace the scan failure re-raised below
                log.exception("Failed to flag folders partial after scan failure")
            raise
        else:
            # Per-file loop completed cleanly. Clear any stale 'partial' flag on
            # scanned folders so a successful rescan restores full visibility.
            # Uses both the scan scope (root + restrict_dirs) AND the touched
            # folder ids: a successful no-op incremental scan has an empty
            # ``touched_folder_ids`` set but must still clear the badge for the
            # roots the user asked us to scan; a recursive scan that failed and
            # then succeeds needs the touched ids to reach touched subfolders.
            try:
                self.folders.update_folder_status("ok", only_from_partial=True)
            except Exception:  # broad: the scan succeeded; a stale partial flag only prompts a rescan
                log.exception("Failed to clear partial flag after scan success")
        return indexer

    def _hash_and_index(
        self, files: list[Path], paths: list[str], indexer: _FileIndexer,
        groups: _CompanionGroups,
    ) -> None:
        """Hash and catalog ``files`` in order, starting again at the file
        an outage of the share stopped.

        The loop body runs while ``iter_features`` holds the CPU lease and
        its worker pool, so the scan never waits for the share there. A
        share that stops answering raises ``ShareLostInsideLease``
        instead: closing the hasher stops its workers and releases the
        lease, the wait runs outside it (where a pause parks as usual), and
        hashing starts again at the file that failed. Results the old
        workers had already queued are dropped and computed again, so
        every file that failed during one outage is retried, not only the
        first. Outages that keep stopping the same file share one deadline.
        """
        source = current_source()
        start = 0
        lost_at: tuple[int, float] | None = None
        while True:
            features = self.hasher.iter_features(files[start:], paths[start:])
            try:
                with self.outage.inside_lease():
                    for image_path, (phash, file_hash) in features:
                        # A worker reports an unreadable file as a ``None``
                        # hash instead of raising.
                        if file_hash is None and self.outage.root_offline():
                            raise ShareLostInsideLease(image_path, None)
                        if not source.hash_matches(image_path, file_hash):
                            # The card file no longer holds the bytes the NAS
                            # holds, so its metadata would describe other bytes.
                            # No row: the import books the landing failed.
                            log.warning("Local copy of %s changed since it was copied; not cataloged", image_path)
                            self.tally.skip_file("vanished")
                            groups.mark_group_member_seen(image_path)
                            start += 1
                            continue
                        waiting = indexer.index_file(image_path, phash, file_hash)
                        if waiting is not None:
                            groups.wait_for_group(waiting)
                        groups.mark_group_member_seen(image_path)
                        start += 1
                return
            except ShareLostInsideLease as lost:
                features.close()
                started = lost_at[1] if lost_at is not None and lost_at[0] == start else time.monotonic()
                lost_at = (start, started)
                self.outage.wait_for_share(lost.path, lost.cause, started=started)
            finally:
                features.close()

    # -- post-processing ---------------------------------------------

    def _finish_catalog(self, invalidated_photo_ids: set[int]) -> None:
        db = self.db
        vireo_dir = self.options.vireo_dir
        # Pair raw+JPEG companions: raw is primary, JPEG becomes companion_path.
        # Wrap post-processing so folder counts are always updated, even on failure.
        # On exception, roll back any uncommitted partial writes before updating
        # counts — otherwise folders.update_counts()'s commit would persist
        # half-applied pairing or working-copy records.
        try:
            # A JPEG merged into its RAW's row stops being its own photo, so
            # discount it: both files were counted on the way in but only the
            # RAW survives. Applied to the sink immediately (not just the
            # returned dict) so a caller reading counts after a later failure
            # in this block still sees the corrected number.
            self.fills.refill_owners_from_companions()
            _merged_ids = _pair_raw_jpeg_companions(
                db, vireo_dir=vireo_dir, thumb_cache_dir=self.options.thumb_cache_dir,
            )
            self.tally.discount_merged_companions(_merged_ids)
            self.tally.report_merged_photos(db, _merged_ids)

            # Extract working copies for RAW photos (after pairing so companion is known).
            # Scope to the folders the caller just scanned so a fresh import doesn't
            # trigger library-wide backfill for every pre-existing large JPEG.
            # Match-mode mirrors what scan() actually traversed: restrict_dirs and
            # non-recursive scans only touch direct children, so the scope uses an
            # exact-folder match; a recursive walk from `root` matches the subtree.
            #
            # Deliberately do NOT forward ``progress_callback`` here: callers
            # like app.py's import job feed the scan callback into a shared
            # ``job["progress"]`` slot that gates downstream phase totals
            # (``scan_count = job["progress"]["total"]``). Emitting working-copy
            # (current, total) through the same callback would overwrite the
            # scan total with the working-copy total and visually jump the bar
            # backward. ``status_callback`` still announces the phase.
            if vireo_dir and not self.options.skip_working_copies:
                _extract_working_copies(
                    db, vireo_dir,
                    progress_callback=None,
                    status_callback=self.signals.status_callback,
                    scope=self.discovery.working_copy_scope(),
                    cancel_check=self.signals.cancel_check,
                )

            # Batched untracked-preview sweep. One os.listdir(previews/) for
            # the whole scan instead of one per invalidated photo — essential
            # when a rescan touches thousands of content-changed files.
            if invalidated_photo_ids:
                _sweep_untracked_previews_for_photos(
                    db, vireo_dir, invalidated_photo_ids,
                )
        except BaseException:
            db.rollback()
            raise
        finally:
            with db.transaction():
                db.folders.update_counts()
