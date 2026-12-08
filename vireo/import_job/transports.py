"""The local-copy and rsync (SSH) transports that move a batch's bytes."""

from __future__ import annotations

import collections
import functools
import logging
import os
import posixpath
import re
from typing import TYPE_CHECKING, Any, cast

from import_dedup import compute_file_hash
from import_job.adoption import _WALK_CANCELLED, _WALK_HANDLED, _CardFile, _resolve_dest_collision
from import_job.copy_verify import DestReadCancelled, copy_and_hash_verify
from import_job.progress import _IMPORT_ETA_PROGRESS_KEYS
from import_job.remote_view import DestinationUnavailable, RemoteToolError, new_stage_token
from import_job.state import _counts, _fail, _LandedFile, _record_checker
from import_job.timing import live_copy_rate
from job_contract import progress_event
from scanner import EMPTY_FILE_SHA256

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path

    from import_dedup import DuplicateChecker
    from import_job.destination import _DestContext
    from import_job.import_types import StopCheck
    from import_job.dest_fs import RemoteDestFS
    from import_job.remote_view import RemoteDestination
    from import_job.state import ImportParams, _ImportBatchState, _ImportRunState
    from jobs import JobRunner
    from services.service_types import JobDict
    # A file the batch rsync landed: ``(source_file, dest_basename, src_hash,
    # src_size, src_mtime_ns, nas_full_path)``.
    _TransferredFile = tuple[Path, str, str | None, int, int, str]

# Verdicts returned by the transports' ``enqueue``. The CALLER maps them
# onto the per-file loop's control flow, and the mapping is load-bearing:
# _ENQ_CANCELLED must map to ``break`` (Stop interrupted a destination
# read inside the transport — every further step this batch would touch
# the same, possibly dead, mount; mapping it to ``continue`` would pin
# cancellation on the wedged mount's timeout) — the
# same contract as ``_GATE_CANCELLED``. _ENQ_HANDLED maps to ``continue``
# (the file reached a terminal bucket or an adopted landing inside the
# transport); _ENQ_QUEUED also advances to the next file — the bytes move
# later, in ``flush_batch``.
log = logging.getLogger(__name__)

_ENQ_HANDLED = "handled"


_ENQ_QUEUED = "queued"


_ENQ_CANCELLED = "cancelled"


def _book_copied(state: _ImportRunState, rel: str, attests_bytes: bool) -> None:
    """Book one landed copy into the run counters.

    The two pre-merge sites incremented in different statement orders
    (local: copied → verified → folder count; rsync: copied → folder
    count → verified-if-attested). The statements are independent
    increments with no reads between them, so one order is picked here:
    copied → folder count → verified when the transport attests bytes
    (``attests_bytes=True`` reproduces the local transport's
    unconditional increment).
    """
    state.copied += 1
    _counts(state, rel)["copied"] += 1
    if attests_bytes:
        state.verified += 1


_RSYNC_ESCAPE = re.compile(rb"\\#([0-7]{3})")


def _unescape_rsync_name(name: str) -> str:
    """The file name behind one of rsync's ``--out-format=%n`` lines.

    rsync prints a byte it considers unprintable (a control character, or a
    byte that is not valid in its locale) as a backslash, a hash sign and
    the byte's value as three octal digits, and escapes a backslash the same
    way where it would otherwise read as the start of such a sequence.
    Undoing that gives back the name on disk, which is what the batch is
    keyed by.
    """
    raw = name.encode("utf-8", "surrogateescape")
    decoded = _RSYNC_ESCAPE.sub(lambda m: bytes([int(m.group(1), 8) & 0xFF]), raw)
    return decoded.decode("utf-8", "surrogateescape")


class _SentBytes:
    """Counts the bytes of the files rsync finished sending.

    Counted from the names rsync prints, not from its exit code:
    ``--ignore-existing`` lets it succeed without sending a file another
    writer already put there, and a batch that fails partway still sent the
    files before the failure. rsync prints a name when it STARTS that file,
    so a named file is credited only once rsync moves on to the next name
    or exits cleanly (``settle``); the file a Stop, a stall or an error
    interrupted is not counted. Each file counts once, at its full size:
    this is the volume of files transferred, not the bytes on the wire,
    which rsync can reduce when it resumes a partial file.
    """

    def __init__(self, state: _ImportRunState, flat: Sequence[tuple[Path, str, str | None, int, int]]) -> None:
        self._state = state
        # A flat batch's files land under their own, distinct basenames,
        # so the reported name identifies the file.
        self._unsent = {sf.name: sz or 0 for sf, _bn, _sh, sz, _mt in flat}
        # Size of the file rsync last named and may still be sending.
        self._in_flight = 0

    def named(self, name: str) -> None:
        """rsync started ``name`` from the flat batch, so it finished the one before."""
        self._state.transferred_bytes += self._in_flight
        self._in_flight = self._unsent.pop(
            os.path.basename(_unescape_rsync_name(name).rstrip("/")), 0)

    def single(self, size: int | None) -> Callable[..., None]:
        """A progress callback for one renamed file's own rsync.

        That rsync has a single source, so any name it reports means it
        started this file.
        """
        def _started(*_args: object) -> None:
            self._in_flight = size or 0
        return _started

    def settle(self, completed: bool) -> None:
        """An rsync returned: credit the file it was on if it exited cleanly."""
        if completed:
            self._state.transferred_bytes += self._in_flight
        self._in_flight = 0


def _landed_copied(source_file: Path, *, dest_path: str, verified_hash: str, src_size: int,
                   src_mtime_ns: int) -> _LandedFile:
    """The ``origin="copied"`` ledger entry, shared by both transports.

    ``verified_hash`` arrives ledger-normalized (``EMPTY_FILE_SHA256``
    for zero-byte, never None) — see the call sites' normalization
    comments for the raw-vs-normalized split.
    """
    return _LandedFile(
        dest_path=dest_path,
        verified_hash=verified_hash,
        source_path=str(source_file),
        origin="copied",
        src_size=src_size,
        src_mtime_ns=src_mtime_ns,
    )


def _lazy_source_hash(checker: DuplicateChecker | None, source_file: Path) -> Callable[[], str | None]:
    """Zero-arg callable returning ``source_file``'s hash, read at most once.

    The checker's ``content_hash`` when duplicate skipping is on (``None``
    for a zero-byte source), else ``compute_file_hash``. A read error
    propagates from the first call; later calls return None without
    re-reading.
    """
    _sh_cache = [False, None]

    def _src_hash_cached() -> str | None:
        if not _sh_cache[0]:
            _sh_cache[0] = True
            _sh_cache[1] = (
                checker.content_hash(source_file)
                if checker is not None
                else compute_file_hash(str(source_file))
            )
        return _sh_cache[1]

    return _src_hash_cached


class _LocalTransport:
    """Byte transport for a locally mounted archive destination.

    Every file is copied AND hash-verified inside ``enqueue``
    (``copy_and_hash_verify`` reads the landed bytes back), so every
    ``copied`` booking also increments ``verified`` — ``attests_bytes``
    is unconditionally True. Nothing is deferred to ``flush_batch``.
    """

    attests_bytes = True
    dest_noun = "archive"
    log_label = "Import"

    def __init__(self, params: ImportParams, ctx: _DestContext) -> None:
        self._params = params
        self._ctx = ctx

    def enqueue(
        self, state: _ImportRunState, batch_st: _ImportBatchState, *, source_file: Path, rel: str,
        checker: DuplicateChecker | None, stop_requested: StopCheck,
    ) -> str:
        # Local names for the per-file body below; its collision walk is
        # shared with the rsync transport.
        dest_folder = batch_st.dest_folder
        _stop_requested = stop_requested
        # Capture card-side (size, mtime_ns) BEFORE the copy so the
        # deferred working-copy pass can identity-check the card
        # override at extraction time. Byte-identical files have the
        # same size AND mtime; a rewrite between now and the end-of-
        # run extractor bumps mtime, and a remounted different card
        # at the same path has an unrelated mtime for its coincidence
        # of same-sized file. Without this the size-only check would
        # accept a same-size collision and cache a working copy for
        # the wrong bytes. Stat errors are the same class as
        # copy_and_hash_verify's OSError handling — fail just this
        # source rather than escape and kill the whole background job.
        try:
            src_stat = source_file.stat()
        except OSError as e:
            _fail(state, rel, source_file, str(e))
            return _ENQ_HANDLED
        src_size = src_stat.st_size
        src_mtime_ns = src_stat.st_mtime_ns
        try:
            # Source hash is potentially needed by the shared collision
            # walk (once per hashed candidate) and by the
            # copy_and_hash_verify src_hash arg. Compute lazily and cache
            # in a small closure so nothing hashes the card twice — and
            # so a run with no collisions never hashes the card at all.
            _src_hash_cached = _lazy_source_hash(checker, source_file)

            # Destination basename + collision handling, shared with
            # the rsync transport (``_resolve_dest_collision``). No
            # reservation map: bytes land inside this method, so the
            # filesystem itself is the reservation.
            verdict, dest_basename = _resolve_dest_collision(
                state, batch_st, self._ctx,
                _CardFile(source_file, rel, _src_hash_cached, src_size, src_mtime_ns),
                checker=checker, claims=None, stop_requested=_stop_requested,
            )
            if verdict is _WALK_HANDLED:
                return _ENQ_HANDLED
            if verdict is _WALK_CANCELLED:
                # Plain Stop between candidate probes. Book the run as
                # cancelled but leave ``dest_read_cancelled`` alone —
                # the mount is healthy, so this batch's earlier landings
                # must still be probed and cataloged.
                state.cancelled = True
                return _ENQ_CANCELLED
            # A placed verdict carries the destination basename.
            dest_file = os.path.join(dest_folder, cast("str", dest_basename))

            src_hash = (
                checker.content_hash(source_file)
                if checker is not None else None
            )
            def record_verified(digest: str, size: int, mtime_ns: int) -> None:
                batch_st.verified_destinations[dest_file] = (digest, size, mtime_ns)

            ok, file_hash = copy_and_hash_verify(
                str(source_file), dest_file, src_hash=src_hash, raise_on_io_error=True,
                on_verified=record_verified,
            )
        except DestReadCancelled:
            # Stop arrived mid-read against the destination (adopt/
            # collision hashing above). The file is neither copied nor
            # failed — it stays on the card for the next run, like any
            # file the cancel got to before its batch.
            state.cancelled = True
            batch_st.dest_read_cancelled = True
            return _ENQ_CANCELLED
        except OSError as e:
            _fail(state, rel, source_file, str(e))
            return _ENQ_HANDLED
        # The file was written and read back whether or not it verified, and
        # that time is in the copy phase, so its bytes count toward the
        # phase's rate either way (``import_job.timing``). A copy that raised
        # partway is not counted: how much of it was written is unknown.
        state.transferred_bytes += src_size
        if not ok:
            _fail(
                state, rel, source_file,
                "copy verification failed (destination bytes do not "
                "match the source)",
            )
            return _ENQ_HANDLED
        _book_copied(state, rel, self.attests_bytes)
        batch_st.landed.append(_landed_copied(
            source_file, dest_path=dest_file,
            # ``copy_and_hash_verify`` returns the destination-read hash
            # (EMPTY_FILE_SHA256 for zero-byte) — already ledger-normalized,
            # and never None alongside ``ok``.
            verified_hash=cast("str", file_hash),
            src_size=src_size, src_mtime_ns=src_mtime_ns,
        ))
        _record_checker(state, checker, source_file, dest_folder, file_hash)
        return _ENQ_HANDLED

    def flush_batch(
        self, state: _ImportRunState, batch_st: _ImportBatchState, *, rel: str,
        checker: DuplicateChecker | None,
    ) -> None:
        # Copies land (and are verified) inside ``enqueue``; nothing is
        # deferred, so there is never anything to flush —
        # ``batch_st.to_transfer`` is always empty on this transport. The
        # orchestrator calls this unconditionally on both transports.
        return


def _skip_queued_identical(
    state: _ImportRunState, batch_st: _ImportBatchState, *, source_file: Path, rel: str,
    checker: DuplicateChecker | None, src_hash: str | None,
) -> bool:
    """Book an rsync-transport duplicate skip against a byte-identical
    file this batch already queued; returns True when booked.
    """
    # Intra-batch same-content dedup: an earlier file THIS BATCH
    # queued a byte-identical source under a different basename
    # (e.g. ``DSC_0001.jpg`` and ``DSC_0002.jpg`` with the same
    # bytes). The batch's rsync hasn't happened yet, so the DB
    # twin lookup and ``checker.match()`` in ``_duplicate_gate`` can't see it —
    # skip here to match the local path's post-copy behaviour.
    # Gated on ``checker`` (``skip_duplicates=True``): the local
    # path only skips same-content/different-name twins through
    # ``DuplicateChecker``, so when the user disabled duplicate
    # skipping both files must be rsynced/cataloged under
    # distinct names instead of the second one being silently
    # counted as ``skipped_duplicate`` (which would otherwise let
    # a verified run report ``safe_to_format=True`` because
    # ``copied + skipped_duplicate == discovered`` without an
    # off-card row for the second file).
    if (
        checker is not None
        and src_hash is not None
        and src_hash in batch_st.queued_src_hashes
    ):
        state.skipped_duplicate += 1
        _counts(state, rel)["skipped_duplicate"] += 1
        batch_st.dup_skips.append((source_file, False))
        _record_checker(state, checker, source_file, batch_st.dest_folder, src_hash)
        return True
    return False


class _RsyncTransport:
    """Byte transport for a remote (SSH) archive destination.

    ``enqueue`` reserves a destination basename and queues the file on
    ``batch_st.to_transfer``; ``flush_batch`` moves the queued bytes with
    the per-batch rsync (flat batch + per-file renamed transfers +
    optional ``remote_verify_files``) and books the outcomes. Transfers
    go to ``remote_path/subpath/<rel>`` over SSH (``move.remote`` plumbing);
    photos are cataloged at ``mount_path/subpath/<rel>`` —
    ``params.destination`` is the local mount base, so ``scan()`` walks
    the just-rsynced files exactly as it would a local copy. The mount
    is also what makes the shared duplicate gate honest here: a
    duplicate skip is only honest when the cataloged twin's bytes are
    confirmed at the destination, and the twin's file is locally
    readable through the mount, so the gate's on-disk re-hash contract
    applies unchanged.

    Verification honesty contract: rsync's own transfer integrity by
    default; a ``--checksum`` dry-run (``move.remote_verify_files``)
    only when ``params.verify_by_hash``. Catalog rows get
    ``hash_status='ok'`` + ``hash_checked_at`` ONLY on the checksum
    path; otherwise both stay NULL (no invented status values).
    Consequently a remote import without ``verify_by_hash`` honestly
    reports ``safe_to_format=False`` with the reason
    ``"enable verify_by_hash for remote verification"`` — the card is
    off-loaded but its landing wasn't independently hash-confirmed.
    Each ``_LandedFile`` carries the card-side hash so the shared
    stamping loop can cross-check the scanned MOUNT row against the
    hash confirmed on the NAS: without that carry-through, a stale or
    misconfigured mount base already containing ``<folder>/<filename>``
    would let scan() populate the row from unrelated bytes (or an
    unmounted base would leave no catalog trail at all) while blind
    stamping flipped ``safe_to_format`` green over storage this run
    never touched.

    All ``move`` seams are resolved at call time as
    ``move_mod.<name>(...)`` (the package's re-exports), so tests can
    monkeypatch them on the ``move`` package.
    """

    dest_noun = "mount"
    log_label = "Remote import"

    def __init__(self, job: JobDict, runner: JobRunner, params: ImportParams, ctx: _DestContext) -> None:
        self._job = job
        self._runner = runner
        self._params = params
        self._ctx = ctx
        # ``_make_transport`` builds this transport only for a remote target.
        rt = cast("dict[str, Any]", params.remote_target)
        remote = rt["remote"]                 # build_remote_move_spec dict
        rsync_bin = rt.get("rsync_bin") or remote.get("rsync_bin")
        ssh_base = rt["ssh_base"]             # remote_path/subpath (NAS side)

        import move as move_mod

        self._remote = remote
        self._rsync_bin = rsync_bin
        self._ssh_base = ssh_base
        self._move_mod = move_mod
        self._stage_token = new_stage_token()

    @property
    def attests_bytes(self) -> bool:
        # Every landing is hashed on the NAS and compared with the hash the
        # import read from the card, in both ``verify_by_hash`` settings.
        return True

    def _emit_transfer(self, state: _ImportRunState, rel: str, transfer_current: int, transfer_total: int,
                       current_file: str) -> None:
        """Report one actually-transferred file of the current batch rsync.

        Leaves ``current``/``total`` (and the ETA fields derived from them)
        exactly as the last ordinary ``_emit`` set them: this is the truth
        channel next to the prepared-files counter, not a second driver of
        it. ``_emit`` clears the transfer keys, so they exist only while a
        batch is on the wire.

        (``state`` is a parameter rather than a capture: the pre-move
        closure captured the enclosing run's ``state`` for
        ``state.folder_counts``; a method constructed before the run state
        exists takes it per call instead.)
        """
        job = self._job
        runner = self._runner
        extra = {
            "phase_current": transfer_current,
            "phase_total": transfer_total,
            "phase_label": "Transferring batch",
            **live_copy_rate(state),
            **{k: job["progress"][k] for k in _IMPORT_ETA_PROGRESS_KEYS
               if k in job["progress"]},
        }
        job["progress"].update(extra)
        job["progress"]["current_file"] = current_file
        runner.update_step(
            job["id"], "import",
            current_file=current_file,
            progress={
                "current": job["progress"]["current"],
                "total": job["progress"]["total"], **extra,
            },
        )
        runner.push_event(
            job["id"], "progress",
            progress_event(
                f"{rel}: transferring",
                job["progress"]["current"], job["progress"]["total"],
                current_file,
                # The Import page re-renders the folder table from each
                # event, so a transfer event without the snapshot would
                # blank the table for the whole batch transfer. (``rel_``
                # to avoid confusion with this function's ``rel``
                # parameter.)
                folders={
                    rel_: dict(counts)
                    for rel_, counts in state.folder_counts.items()
                },
                **extra,
            ),
        )

    def enqueue(
        self, state: _ImportRunState, batch_st: _ImportBatchState, *, source_file: Path, rel: str,
        checker: DuplicateChecker | None, stop_requested: StopCheck,
    ) -> str:
        # Local names for the per-file body below.
        dest_folder = batch_st.dest_folder
        _fold_basename = self._ctx.fold_basename
        _stop_requested = stop_requested
        # Working-copy identity, captured at decision time — before
        # any bytes move — so a source that changes mid-transfer
        # cannot look clean to the working-copy identity check.
        # Mirrors the local path, which stats before it hashes (and,
        # like it, fails the file when the source cannot be stat'd —
        # stat-first also means a vanished source costs one syscall,
        # not a full hash read that gets thrown away). Spec
        # decision 7.
        try:
            st = source_file.stat()
            src_size, src_mtime_ns = st.st_size, st.st_mtime_ns
        except OSError as e:
            _fail(state, rel, source_file, str(e))
            return _ENQ_HANDLED
        try:
            src_hash = (
                checker.content_hash(source_file)
                if checker is not None
                else compute_file_hash(str(source_file))
            )
        except OSError as e:
            _fail(state, rel, source_file, str(e))
            return _ENQ_HANDLED
        if _skip_queued_identical(
            state, batch_st, source_file=source_file, rel=rel,
            checker=checker, src_hash=src_hash,
        ):
            return _ENQ_HANDLED
        # Collision parity (FIX 2): rsync lands files flat by basename,
        # so two different card files with the same basename in one batch
        # would clobber on the NAS. Assign a distinct dest basename per
        # colliding file, mirroring ingest()/the local path: a byte-
        # identical file already at the destination (a prior run's copy,
        # or an earlier card file this batch) is a skip; a different one
        # advances through numeric suffixes. ``claimed_basenames`` tracks
        # names taken by earlier files IN THIS BATCH; the mount is
        # locally readable so already-landed bytes are checked on disk.
        # The walk itself is shared with the local transport (PR 7b);
        # ``src_hash`` is already computed above for the intra-batch
        # dedup, so the callable is a constant here rather than lazy.
        try:
            verdict, dest_basename = _resolve_dest_collision(
                state, batch_st, self._ctx,
                _CardFile(source_file, rel, lambda: src_hash, src_size, src_mtime_ns),
                checker=checker, claims=batch_st.claimed_basenames,
                stop_requested=_stop_requested,
            )
        except DestReadCancelled:
            # Stop arrived mid-read against a candidate on the (possibly
            # dead) mount. Neither this file nor the rest of the batch
            # may take another step: every one of them touches the same
            # mount, and advancing would pin cancelling for the mount's
            # own timeout. The file stays on the card for the next run.
            # The walk propagates the cancel, so both transports book a
            # dest-read cancel in exactly one place.
            state.cancelled = True
            batch_st.dest_read_cancelled = True
            return _ENQ_CANCELLED
        if verdict is _WALK_HANDLED:
            return _ENQ_HANDLED
        if verdict is _WALK_CANCELLED:
            # Plain Stop between candidate probes — see the local
            # transport's twin. Not a dest-read cancel: the mount is
            # healthy, so this batch's earlier adoptions must still be
            # probed and cataloged.
            state.cancelled = True
            return _ENQ_CANCELLED
        # A placed verdict carries the destination basename.
        dest_basename = cast("str", dest_basename)
        batch_st.claimed_basenames[_fold_basename(dest_basename)] = src_hash
        # Only track queued source hashes when duplicate skipping is
        # enabled — the intra-batch dedup that consults this map is
        # gated on ``checker`` above, so populating it with
        # ``skip_duplicates=False`` would just be dead state.
        if checker is not None and src_hash is not None:
            batch_st.queued_src_hashes[src_hash] = dest_folder
        batch_st.to_transfer.append(
            (source_file, dest_basename, src_hash,
             src_size, src_mtime_ns))
        return _ENQ_QUEUED

    def flush_batch(
        self, state: _ImportRunState, batch_st: _ImportBatchState, *, rel: str,
        checker: DuplicateChecker | None,
    ) -> None:
        """Send the queued files to a private stage on the NAS, check, publish and book them.

        rsync never writes a final name: ``--ignore-existing`` is checked
        when rsync considers a file, so a file that appeared at that name
        during the transfer would be replaced. The batch instead runs:

        1. Stage: rsync sends the files into the job's
           ``.vireo-import-<token>`` folder inside the destination folder
           (same filesystem, so a hard link can publish them).
        2. Check: one NAS-side ``hash_files`` call; a staged file whose
           digest differs from the card hash recorded at enqueue is removed
           and its card file booked failed.
        3. Publish: ``link(2)`` each staged file to its final name, which
           refuses any existing entry.
        4. Reconcile: an occupant of a final name with the card's digest is
           a landing (a publish whose answer was lost, or a copy made by
           hand); other bytes are left untouched and the card file fails.
        5. List: one listing gives every landing's size and time for the
           catalog, and catches a name that differs only by case.

        Honors a Stop observed before the transfer: queued files that never
        reach the NAS stay on the card for the next run.
        """
        if not batch_st.to_transfer or state.cancelled:
            return
        view = cast("RemoteDestination", self._ctx.fs.remote)
        nas_folder = view.nas_path(batch_st.dest_folder)
        try:
            stage = self._open_stage(view, nas_folder)
        except (OSError, RemoteToolError) as e:
            for sf, _bn, _sh, _sz, _mt in batch_st.to_transfer:
                _fail(state, rel, sf, f"could not prepare the NAS folder {nas_folder}: {e}")
            return
        transferred = self._transfer_queued(
            state, batch_st, rel=rel, ssh_dest=stage,
            rsync_target=self._move_mod.rsync_dest_spec(self._remote, stage),
            extra_args=self._rsync_extra_args(),
        )
        booked: set[str] = set()
        try:
            self._check_publish_and_book(
                state, batch_st, rel=rel, checker=checker, view=view,
                nas_folder=nas_folder, transferred=transferred, booked=booked,
            )
        except DestinationUnavailable as e:
            for sf, *_rest in transferred:
                if str(sf) not in booked:
                    _fail(state, rel, sf, f"the NAS stopped answering after this file was sent: {e}")
        self._close_stage(state, view, stage)

    def _open_stage(self, view: RemoteDestination, nas_folder: str) -> str:
        """The job's staging folder inside ``nas_folder``, created if needed."""
        stage = view.open_stage(nas_folder, self._stage_token)
        if stage is None:
            # Something else holds that name: never reuse or clean it.
            self._stage_token = new_stage_token()
            stage = view.open_stage(nas_folder, self._stage_token)
        if stage is None:
            raise OSError(f"no private staging folder could be created in {nas_folder}")
        return stage

    def _close_stage(self, state: _ImportRunState, view: RemoteDestination, stage: str) -> None:
        """Remove an emptied stage; a stage still holding files is kept and reported."""
        try:
            left = view.close_stage(stage)
        except (OSError, RemoteToolError):
            log.warning("Could not inspect NAS staging folder %s", stage, exc_info=True)
            left = ["(unknown)"]
        if left:
            state.nas_stage_leftovers[view.catalog_path(stage)] = sorted(left)

    def _check_publish_and_book(
        self, state: _ImportRunState, batch_st: _ImportBatchState, *, rel: str,
        checker: DuplicateChecker | None, view: RemoteDestination, nas_folder: str,
        transferred: list[_TransferredFile], booked: set[str],
    ) -> None:
        """Steps 2 to 5 of ``flush_batch`` for the files rsync staged."""
        def fail(sf: Path, reason: str) -> None:
            booked.add(str(sf))
            _fail(state, rel, sf, reason)

        staged = {nas_full: (sf, bn, sh, sz, mt) for sf, bn, sh, sz, mt, nas_full in transferred}
        if not staged:
            return
        digests = view.hash_files(list(staged), stop_requested=self._stop_requested)
        pairs, bad = [], []
        for spath, (sf, bn, sh, _sz, _mt) in staged.items():
            if digests[spath].sha256 != (sh if sh is not None else EMPTY_FILE_SHA256):
                bad.append(spath)
                fail(sf, "the copy staged on the NAS does not match the card; it was removed and "
                         "nothing was published")
            else:
                pairs.append((spath, posixpath.join(nas_folder, bn)))
        view.unlink(bad)
        landed = self._publish_staged(view, pairs, staged, fail)
        self._book_published(state, batch_st, rel=rel, checker=checker, landed=landed, fail=fail,
                             booked=booked)

    def _publish_staged(
        self, view: RemoteDestination, pairs: list[tuple[str, str]],
        staged: dict[str, tuple[Path, str, str | None, int, int]], fail: Callable[[Path, str], None],
    ) -> list[tuple[Path, str, str | None, int, int]]:
        """Publish ``pairs`` and reconcile refused names; return what landed."""
        results = view.publish(pairs)
        landed, occupied = [], []
        for spath, final in pairs:
            info = staged[spath]
            outcome = results[final]
            if outcome.result == "published":
                landed.append(info)
            elif outcome.result == "exists":
                occupied.append((spath, final, info))
            else:
                fail(info[0], f"could not publish {info[1]} on the NAS ({outcome.result}: {outcome.detail})")
        if occupied:
            occupants = view.hash_files([final for _s, final, _i in occupied],
                                        stop_requested=self._stop_requested)
            for _spath, final, info in occupied:
                sf, bn, sh, _sz, _mt = info
                if occupants[final].sha256 == (sh if sh is not None else EMPTY_FILE_SHA256):
                    landed.append(info)
                else:
                    fail(sf, f"{bn} appeared on the NAS with other bytes while this batch was "
                             "copying; it was left untouched, and a retry imports the card file "
                             "under a new name")
            view.unlink([spath for spath, _f, _i in occupied])
        return landed

    def _book_published(
        self, state: _ImportRunState, batch_st: _ImportBatchState, *, rel: str,
        checker: DuplicateChecker | None, landed: list[tuple[Path, str, str | None, int, int]],
        fail: Callable[[Path, str], None], booked: set[str],
    ) -> None:
        """Book each published file as copied, after one listing of the folder."""
        dest_folder = batch_st.dest_folder
        fs = cast("RemoteDestFS", self._ctx.fs)
        fs.forget(dest_folder)
        listing = fs.listing(dest_folder)
        folded = collections.Counter(name.casefold() for name in listing)
        for sf, bn, sh, sz, mt in landed:
            if folded[bn.casefold()] > 1:
                fail(sf, f"{bn} differs only by letter case from another file in the folder, which "
                         "the share cannot tell apart; both files were left on the NAS")
                continue
            booked.add(str(sf))
            _book_copied(state, rel, self.attests_bytes)
            batch_st.landed.append(_landed_copied(
                sf, dest_path=os.path.join(dest_folder, bn),
                verified_hash=sh if sh is not None else EMPTY_FILE_SHA256,
                src_size=sz, src_mtime_ns=mt,
            ))
            _record_checker(state, checker, sf, dest_folder, sh)

    def _stop_requested(self) -> bool:
        return self._runner.cancellation_requested(self._job["id"])

    def _rsync_extra_args(self) -> list[str]:
        """The rsync flags every transfer of this run passes."""
        remote = self._remote
        # ``--ignore-existing`` protects against basename-race overwrites:
        # two remote import jobs (or a job racing another writer) that
        # both passed the earlier mount-side os.path.exists check for
        # DSC_0001.jpg would otherwise both rsync to the same NAS name
        # with plain ``rsync -a``, and the second writer would clobber
        # the first's already-verified bytes. ``--ignore-existing`` tells
        # rsync's receiver to skip files that already exist there, so
        # the first landing's bytes stay put. On the verify path, the
        # subsequent ``rsync -an --checksum`` step then detects the
        # mismatch between the second writer's card bytes and the
        # first-writer bytes on the NAS and fails that specific file
        # honestly; without verification the honesty gate already
        # reports safe_to_format=False for the whole run, so a masked
        # race can't quietly flip the pill green. Crash-recovery already
        # avoids re-transferring files it saw on the mount (hash match
        # -> skip; hash mismatch -> advance to a suffix that doesn't
        # exist), so no legitimate flow relies on rsync overwriting an
        # existing destination file.
        extra_args = [
            "-e", self._move_mod._ssh_rsh_string(remote),
            # The stage is private to this job, so rsync may update a
            # staged file left by an interrupted attempt; final names are
            # written only by ``publish``.
            "--partial-dir=.rsync-partial",
            # ``--copy-links`` dereferences symlinked source files so
            # the NAS receives their referenced bytes instead of a
            # symlink. The base command is ``rsync -a``, which preserves
            # symlinks; without ``-L`` a curated card folder that
            # symlinks to ``/Volumes/Card/DCIM/IMG_0001.JPG`` would send
            # the symlink itself to the NAS. With ``verify_by_hash``
            # the mount-side scan follows the symlink through the local
            # mount, so ``safe_to_format`` can still go green — and
            # then formatting/unmounting the card breaks the archived
            # copy. Card-local symlinks aren't legitimately preserved
            # by an archive of the card contents, and the local path's
            # ingest reads the referenced file bytes too.
            "--copy-links",
        ]
        if remote.get("bwlimit_kbps"):
            extra_args.append(f"--bwlimit={int(remote['bwlimit_kbps'])}")
        return extra_args

    def _do_rsync(self, src_specs: list[str], target: str, dest_is_dir: bool, extra_args: list[str],
                  progress_cb: Callable[..., object] | None = None) -> tuple[int, str, bool]:
        """One streamed rsync; returns ``(rc, stderr, timed_out)``."""
        try:
            rc, stderr, timed_out = self._move_mod._run_rsync_streamed(
                None, target, [], len(src_specs), progress_cb,
                rsync_bin=self._rsync_bin, extra_args=extra_args,
                src_specs=src_specs,
                src_specs_dest_is_dir=dest_is_dir,
                # Stop must reach the subprocess: a slow batch
                # can otherwise pin "cancelling" for hours,
                # since cancellation is only observed at file/
                # batch boundaries the transfer never yields.
                # Non-blocking probe: this fires from the rsync
                # watchdog thread, and ``is_cancelled`` would
                # park it inside ``wait_if_paused`` on Pause,
                # disabling both stall detection and Stop until
                # the user resumes. Pause is handled at the
                # existing batch-boundary check in ``_transfer_queued``.
                cancel_check=lambda: self._runner.cancellation_requested(
                    self._job["id"]),
            )
            return rc, stderr, timed_out
        except OSError as exc:
            return 1, str(exc), False

    def _flat_progress(
        self, state: _ImportRunState, sent: _SentBytes, rel: str, batch_size: int,
        done: int, _total: int, name: str, _label: object,
    ) -> None:
        """rsync named a file of the flat batch as it transferred it."""
        sent.named(name)
        self._emit_transfer(state, rel, done, batch_size, name)

    def _rsync_cancelled(self, rc: int) -> bool:
        # A Stop mid-transfer kills the subprocess via the
        # cancel_check in ``_do_rsync`` and surfaces as a nonzero exit.
        # That is cancelled work, not a pile of per-file
        # failures: queued files stay on the card for the next
        # run, and whatever rsync landed before the kill is
        # adopted by crash-recovery like any mid-batch stop
        # (--partial-dir preserves the interrupted file).
        # Non-blocking probe matches the watchdog; the
        # batch-boundary ``is_cancelled`` in ``_transfer_queued`` is where
        # pause is actually observed.
        return rc != 0 and self._runner.cancellation_requested(
            self._job["id"])

    def _transfer_queued(self, state: _ImportRunState, batch_st: _ImportBatchState, *, rel: str, ssh_dest: str,
                         rsync_target: str, extra_args: list[str]) -> list[_TransferredFile]:
        """Rsync this batch's queued files; return the ones that landed.

        Each returned entry is ``(sf, dest_basename, src_hash, src_size,
        src_mtime_ns, nas_full_path)``. Failures are booked here; a Stop
        sets ``state.cancelled`` and books nothing for the files it cut
        off.
        """
        job = self._job
        runner = self._runner
        remote = self._remote
        _emit_transfer = functools.partial(self._emit_transfer, state)
        # Split into the flat fast path (dest basename == card
        # basename) and collision-renamed files (transferred and
        # verified individually to an explicit NAS filename, since a
        # flat --files-from list to one dir can't rename).
        flat = [
            (sf, bn, sh, sz, mt)
            for sf, bn, sh, sz, mt in batch_st.to_transfer
            if bn == sf.name
        ]
        renamed = [
            (sf, bn, sh, sz, mt)
            for sf, bn, sh, sz, mt in batch_st.to_transfer
            if bn != sf.name
        ]
        transferred = []   # (sf, dest_basename, src_hash, src_size, src_mtime_ns, nas_full_path)
        batch_size = len(batch_st.to_transfer)
        sent = _SentBytes(state, flat)
        # Flat batch: one rsync into the dir. rsync names each file
        # as it lands; forward that as the batch's honest
        # actually-crossed-the-network counter next to the
        # prepared-files counter (which already reads ``emitted``).
        if flat:
            rc, stderr, timed_out = self._do_rsync(
                [str(sf) for sf, _bn, _sh, _sz, _mt in flat],
                rsync_target, True,
                extra_args,
                progress_cb=functools.partial(
                    self._flat_progress, state, sent, rel, batch_size))
            sent.settle(rc == 0 and not timed_out)
            if timed_out:
                for sf, _bn, _sh, _sz, _mt in flat:
                    _fail(state, rel, sf, "rsync stalled (no progress)")
            elif self._rsync_cancelled(rc):
                state.cancelled = True
            elif rc != 0:
                for sf, _bn, _sh, _sz, _mt in flat:
                    _fail(state, rel, sf, f"rsync failed: {stderr.strip()}")
            else:
                for sf, bn, sh, sz, mt in flat:
                    transferred.append((
                        sf, bn, sh, sz, mt,
                        posixpath.join(ssh_dest, bn)))
        # Renamed files: one rsync each to the explicit NAS file
        # path (rsync <card> user@host:/dir/DSC_0001_1.jpg).
        for sf, bn, sh, sz, mt in renamed:
            if state.cancelled or runner.is_cancelled(job["id"]):
                state.cancelled = True
                break
            nas_full = posixpath.join(ssh_dest, bn)
            rc, stderr, timed_out = self._do_rsync(
                [str(sf)],
                self._move_mod.rsync_dest_spec(remote, nas_full), False,
                extra_args,
                # A single source: whatever name rsync reports, it sent
                # this file.
                progress_cb=sent.single(sz))
            sent.settle(rc == 0 and not timed_out)
            if timed_out:
                _fail(state, rel, sf, "rsync stalled (no progress)")
            elif self._rsync_cancelled(rc):
                state.cancelled = True
                break
            elif rc != 0:
                _fail(state, rel, sf, f"rsync failed: {stderr.strip()}")
            else:
                transferred.append((sf, bn, sh, sz, mt, nas_full))
                # ``len(transferred)`` counts only files that truly
                # landed, so a failed flat batch can't inflate the
                # renamed files' transfer counter.
                _emit_transfer(rel, len(transferred), batch_size, bn)
        return transferred


def _make_transport(
    job: JobDict, runner: JobRunner, params: ImportParams, ctx: _DestContext,
) -> _LocalTransport | _RsyncTransport:
    """Pick the run's byte transport from ``params.remote_target``.

    Local: every file is copied and hash-verified inside ``enqueue``.
    Rsync (SSH): ``enqueue`` reserves and queues; ``flush_batch`` moves
    the batch's bytes.
    """
    return (
        _RsyncTransport(job, runner, params, ctx)
        if params.remote_target is not None
        else _LocalTransport(params, ctx)
    )
