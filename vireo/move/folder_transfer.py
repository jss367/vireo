"""``move_folder``'s copy and its verification (``_FolderTransfer``)."""

import contextlib
import logging
import os
import posixpath
import sys
import time

from job_runner.work_control import JobCancelled

from .folder_catalog import _plan_moved_file_mtimes
from .mounted_verify import mounted_verification_target, verification_notice, verify_mounted_copy
from .remote import _remote_mkdir_p, _ssh_rsh_string, resolve_rsync_bin
from .source_cleanup import discard_copies_with_originals, record_source_tree
from .transfer import (
    RSYNC_STALL_TIMEOUT,
    _copy_tree_with_progress,
    _rsync_finder_metadata_exclude_file,
    _run_rsync_streamed,
)
from .verify import (
    _first_missing_source_file,
    _fresh_copy_mismatch,
    _remote_verify_complete,
)

# The package's one logger, ``move``, shared by every module in it.
log = logging.getLogger("move")


def _folder_move_rsync_args(remote, dest_exists):
    """Choose ``move_folder``'s rsync binary, transport args and flags.

    Returns ``(rsync_bin, extra_args, rsync_flags, error)``; ``error`` is the
    move's refusal dict when a remote move has no usable GNU rsync.
    """
    # Use rsync for a robust copy. A merge/resume uses --ignore-existing so
    # rsync only creates files absent at the destination and NEVER overwrites
    # a file already there: this resumes an interrupted move (missing files get
    # copied, already-copied ones are left alone) while guaranteeing a merge
    # cannot destroy pre-existing destination data. A local fresh move uses
    # --checksum for integrity; a remote fresh move skips it (the destination
    # is empty, and the post-transfer --checksum dry-run verifies integrity).
    # Any genuine same-name collision (an existing dest file that differs from
    # the source) is left untouched here and caught by the post-copy
    # verification below, which then refuses to delete the originals.
    #
    # Remote uses --partial-dir (instead of plain --partial) so a stalled or
    # cancelled transfer leaves the partial in `.rsync-partial/` rather than
    # at the destination filename. That keeps --ignore-existing honest: only
    # *complete* dest files are skipped, so the next run resumes the partial
    # from `.rsync-partial/` instead of treating it as already-moved (which
    # would then fail the --checksum verify forever, stranding the partial
    # until the user manually deletes it).
    # Prefer a discovered GNU rsync for local moves on POSIX. Finder-launched
    # macOS apps usually inherit a sparse PATH, so a bare ``rsync`` resolves
    # to Apple's legacy openrsync even when Homebrew GNU rsync is installed.
    # openrsync has been observed spinning after a transient SMB short read;
    # GNU rsync exits with a useful error instead. Windows rsync distributions
    # expect POSIX-style paths and can misread a native ``C:\...`` source as
    # remote-shell syntax, so retain the prior bare-name behavior there. Keep
    # the bare-name fallback on POSIX when GNU rsync is unavailable (and the
    # shutil fallback in ``_FolderTransfer.copy_tree`` when no rsync exists at all).
    rsync_bin = "rsync"
    if sys.platform != "win32":
        rsync_bin = resolve_rsync_bin() or rsync_bin
    extra_args = None
    if remote:
        rsync_bin = remote.get("rsync_bin")
        if not rsync_bin:
            return None, None, None, {"moved": 0, "errors": [
                "No usable GNU rsync binary is available for remote moves. "
                "Install it or set the GNU rsync path in Settings."
            ]}
        extra_args = [
            "-e", _ssh_rsh_string(remote),
            "--partial-dir=.rsync-partial",
        ]
        if remote.get("bwlimit_kbps"):
            extra_args.append(f"--bwlimit={int(remote['bwlimit_kbps'])}")
        rsync_flags = ["--ignore-existing"] if dest_exists else []
    else:
        rsync_flags = ["--ignore-existing"] if dest_exists else ["--checksum"]
    return rsync_bin, extra_args, rsync_flags, None


# rsync exit codes for a lost connection (rsync(1) "EXIT VALUES": 10 socket
# I/O, 12 protocol data stream, 30 send/receive timeout, 35 daemon timeout)
# and 255, ssh's own exit status when the connection drops.
_CONNECTION_LOST_EXIT_CODES = frozenset({10, 12, 30, 35, 255})
# ssh refusals that exit 255 but that no retry fixes.
_PERMANENT_SSH_ERRORS = ("Permission denied", "Host key verification failed",
                         "Could not resolve hostname")
# Seconds to wait before each retry of a remote copy whose connection
# dropped. Each retry resumes: complete files are skipped and partial files
# continue from ``.rsync-partial``.
REMOTE_COPY_RETRY_DELAYS = (15, 60, 180)


def _connection_lost(returncode, stderr, timed_out):
    """Whether a remote rsync ended because the connection dropped.

    A stall stopped by the watchdog is not retried: it can be a wedged
    source file that a retry would only wait on again for the full timeout.
    """
    if timed_out or returncode not in _CONNECTION_LOST_EXIT_CODES:
        return False
    return not any(text in stderr for text in _PERMANENT_SSH_ERRORS)


def _resume_flags(flags):
    """``flags`` for a copy that continues into files already transferred.

    Complete destination files stay as they are (``--ignore-existing``), and
    ``--checksum`` is dropped because it would rewrite none of them anyway;
    the post-copy verification still compares every file.
    """
    flags = [flag for flag in flags if flag != "--checksum"]
    if "--ignore-existing" not in flags:
        flags.append("--ignore-existing")
    return flags


class _CumulativeCopyProgress:
    """Count copied files across every rsync run of one copy.

    A Pause or a dropped connection ends rsync, and the next run skips the
    files already at the destination (``--ignore-existing``), so its own
    count starts again at 1. Each run counts up by one per file, so a count
    that does not grow marks a new run, and the files the earlier runs
    copied are added to it. The total is capped at ``total`` because a run
    may name a file it did not finish before it was stopped.
    """

    def __init__(self, progress_cb, total):
        self._progress_cb = progress_cb
        self._total = total
        self._earlier_runs = 0
        self._last = 0

    @property
    def copied(self):
        """Files copied so far by every run."""
        return min(self._total, self._earlier_runs + self._last)

    def __call__(self, current, total, filename, phase):
        if current <= self._last:
            self._earlier_runs += self._last
        self._last = current
        self._progress_cb(self.copied, total, filename, phase)


def _rsync_copy_error(returncode, stderr, timed_out):
    """``move_folder``'s refusal dict for a stalled or failed rsync, or None."""
    if timed_out:
        mins = RSYNC_STALL_TIMEOUT // 60
        # rsync can emit the real cause (for example, the exact NAS file that
        # returned a short read) and then wedge instead of exiting.  Do not
        # throw that diagnostic away in favor of the generic watchdog text.
        # Bound it because stderr can contain one warning per source file.
        detail = stderr.strip()
        if len(detail) > 1000:
            detail = "…" + detail[-999:]
        reported = f" rsync reported: {detail}" if detail else ""
        return {"moved": 0, "errors": [
            f"rsync stalled — no progress for over {mins} minutes, so the "
            f"copy was stopped. Originals are untouched; re-run with "
            f"merge/resume to continue from where it left off.{reported}"
        ]}
    if returncode != 0:
        return {"moved": 0, "errors": [f"rsync failed: {stderr.strip()}"]}
    return None


class _FolderTransfer:
    """Copy the source tree to ``target`` and verify the copy.

    Owns the source-file count, the rsync binary, the planned
    ``file_mtime`` corrections and the record of the source entries the
    verification covered. Reads the destination views and
    ``dest_exists`` from ``target``. Each phase returns the result dict to
    abort with, or None to continue. A failed phase removes only a
    destination this move created, never a pre-existing merge target, and
    never touches the source.
    """

    def __init__(self, db, src_path, target, *, remote,
                 progress_cb, progress, control=None, verification_cb=None):
        self.db = db
        self.src_path = src_path
        self.target = target
        self.remote = remote
        self.verification_cb = verification_cb
        # ``progress_cb`` is the caller's raw callback (may be None), handed
        # to the copy and timestamp helpers; ``progress`` is the coordinator's
        # None-safe wrapper around it.
        self.progress_cb = progress_cb
        self.progress = progress
        self.control = control
        self.total_files = 0
        self.rsync_bin = None
        self.mtime_updates = []
        # Source entries the last passing verification covered, keyed by
        # relative path; None until a verification passes.
        self.source_record = None

    def report_verification_eligibility(self):
        if not self.remote and self.verification_cb:
            _, reason = mounted_verification_target(
                self.target.transfer_dest, self.db.effective_config())
            self.verification_cb("check", verification_notice(reason, preflight=True))

    def ensure_remote_parent(self):
        """For a fresh remote move, ensure the destination's PARENT directory
        exists on the NAS.

        rsync creates the leaf folder itself but not its intermediate parents,
        so a configured subpath like ``USA/2026`` that has never been written
        before would fail with ``mkdir ... failed: No such file or directory``
        even though every preceding check passed. Skip on a merge — if the leaf
        exists, the parents must too. Skip when the parent is empty (the bare
        base "/", or a transfer_dest with no parent component) since mkdir-p
        there is meaningless.
        """
        if self.remote and not self.target.dest_exists:
            parent_dir = posixpath.dirname(self.target.transfer_dest)
            if parent_dir and parent_dir != "/":
                ok, detail = _remote_mkdir_p(self.remote, parent_dir)
                if not ok:
                    return {"moved": 0, "errors": [
                        f"Couldn't create the remote destination's parent "
                        f"directory '{parent_dir}' on the NAS: {detail}. "
                        f"Check permissions or pre-create the subpath."
                    ]}
        return None

    def copy_tree(self):
        src_path = self.src_path
        remote = self.remote
        dest_exists = self.target.dest_exists
        progress_cb = self.progress_cb
        # Count source files up front so the copy phase reports against a real
        # denominator from the first file. This count is the progress denominator
        # only — the fresh-move verification below deliberately recounts the
        # source at verify time rather than trusting this pre-copy number.
        total_files = sum(1 for _, _, files in os.walk(src_path) for _ in files)
        self.total_files = total_files
        self.progress(0, total_files, "", "Copying files")

        rsync_bin, extra_args, rsync_flags, error = _folder_move_rsync_args(
            remote, dest_exists)
        if error is not None:
            return error
        self.rsync_bin = rsync_bin
        # A merge deliberately skips Finder metadata (``.DS_Store``). Without the
        # exclude, rsync ``--ignore-existing`` would leave a same-name file at the
        # destination in place -- fine on its own -- but the post-copy verifier
        # would then compare bytes/size and refuse the delete, so the originals
        # would be preserved for a difference that is not a photo collision.
        # Excluding on the copy AND the checks keeps the source's copy in place
        # until the whole tree is removed after a successful merge; a failed
        # merge leaves it untouched with the rest of the source.
        exclude_ctx = (_rsync_finder_metadata_exclude_file(src_path)
                       if dest_exists else contextlib.nullcontext([]))
        with exclude_ctx as metadata_excludes:
            rsync_flags += metadata_excludes
            try:
                returncode, stderr, timed_out = self._copy_rsync(
                    rsync_flags, total_files, progress_cb, rsync_bin, extra_args)
            except FileNotFoundError:
                if remote:
                    # No shutil fallback over SSH — the binary path was resolved
                    # before the move started, so this means it vanished. Surface
                    # it plainly.
                    return {"moved": 0, "errors": [
                        f"GNU rsync not found at '{rsync_bin}'. Install GNU rsync "
                        f"or set its path in Settings."
                    ]}
                # Local rsync missing: fall back to shutil. skip_existing mirrors
                # --ignore-existing for a merge; a fresh move copies everything.
                try:
                    _copy_tree_with_progress(
                        src_path, self.target.catalog_path, dest_exists, total_files,
                        self._copy_progress if self.control else progress_cb,
                        **({"control": self.control} if self.control else {}),
                    )
                    returncode, stderr, timed_out = 0, "", False
                except JobCancelled:
                    # A paused job released its serialization slot. Another
                    # transfer may now own files in this destination; cancel
                    # must never run destructive fresh-copy cleanup here.
                    raise
                except Exception as exc:
                    log.warning("Copy fallback failed for %s", src_path, exc_info=True)
                    # Only remove a destination we created — never one that
                    # pre-existed (a merge target may hold the user's own files).
                    if self._owns_destination():
                        discard_copies_with_originals(self.target.catalog_path, src_path)
                    return {"moved": 0, "errors": [f"Copy failed: {exc}"]}
            except OSError as exc:
                # rsync exists but could not be started: not executable
                # (PermissionError), an argv over the platform limit (E2BIG),
                # or the like. Popen failed, so nothing was copied and the
                # destination is as it was; report it as the move's failure
                # rather than letting a raw exception end the job.
                log.warning("Could not start rsync (%s) for %s", rsync_bin,
                            src_path, exc_info=True)
                return {"moved": 0, "errors": [
                    f"Couldn't start rsync ('{rsync_bin}'): {exc}. Nothing was "
                    f"copied. Originals untouched."
                ]}

        error = _rsync_copy_error(returncode, stderr, timed_out)
        if error is not None:
            return error
        # rsync emits only transferred files. A successful merge also handled
        # the already-present files (and deliberately excluded Finder metadata),
        # so finish the phase's source-file count before entering verification.
        self.progress(total_files, total_files, "", "Copying files")
        return None

    def _owns_destination(self):
        """A released transfer slot invalidates ownership of a fresh copy."""
        return not self.target.dest_exists and not (self.control and self.control.generation)

    def _copy_progress(self, current, total, filename, phase):
        """The shutil fallback has finished the file before this checkpoint."""
        self.control.checkpoint()
        self.progress(current, total, filename, phase)

    def _copy_rsync(self, flags, total, progress_cb, rsync_bin, extra_args):
        """Copy with rsync, resuming a remote copy whose connection dropped.

        A remote move retries up to ``len(REMOTE_COPY_RETRY_DELAYS)`` times
        after a lost connection, each time keeping the files already copied.
        The job's progress line says when it is waiting to reconnect.
        """
        retries = REMOTE_COPY_RETRY_DELAYS if self.remote else ()
        counter = _CumulativeCopyProgress(progress_cb, total) if progress_cb else None
        progress_cb = counter
        for attempt, delay in enumerate(retries, start=1):
            result = self._copy_rsync_attempt(
                flags, total, progress_cb, rsync_bin, extra_args)
            if not _connection_lost(*result):
                return result
            log.warning(
                "Connection to %s dropped during the copy (rsync exit %s); "
                "retrying in %ss (%s of %s): %s", self.remote.get("host"),
                result[0], delay, attempt, len(retries), result[1].strip())
            self.progress(counter.copied if counter else 0, total, "", (
                f"Connection to the NAS dropped; reconnecting in {delay}s "
                f"(retry {attempt} of {len(retries)})"))
            self._wait_before_retry(delay)
            flags = _resume_flags(flags)
        return self._copy_rsync_attempt(
            flags, total, progress_cb, rsync_bin, extra_args)

    def _wait_before_retry(self, delay):
        """Sleep ``delay`` seconds, honoring Pause and Cancel each second."""
        deadline = time.monotonic() + delay
        while (remaining := deadline - time.monotonic()) > 0:
            if self.control is not None:
                self.control.checkpoint()
            time.sleep(min(1.0, remaining))

    def _copy_rsync_attempt(self, flags, total, progress_cb, rsync_bin,
                            extra_args):
        """Reap rsync on Pause; keep completed files and resume partials."""
        if self.control is None:
            return _run_rsync_streamed(
                self.src_path, self.target.rsync_target, flags, total,
                progress_cb, rsync_bin=rsync_bin, extra_args=extra_args)
        # Partial files must never occupy final names: --ignore-existing
        # would otherwise skip a truncated file forever on Resume or Retry.
        flags = [*flags, "--partial-dir=.rsync-partial"]
        while True:
            self.control.checkpoint()
            if self.control.generation:
                # Files may have arrived while the transfer slot was released.
                # Resume must preserve them, even if this began as a fresh copy.
                flags = _resume_flags(flags)
            stopped = False

            def stop_requested():
                nonlocal stopped
                stopped = stopped or self.control.stop_requested()
                return stopped

            result = _run_rsync_streamed(
                self.src_path, self.target.rsync_target, flags, total,
                progress_cb, rsync_bin=rsync_bin, extra_args=extra_args,
                cancel_check=stop_requested)
            if not stopped:
                return result
            self.control.checkpoint()

    def plan_mtime_corrections(self):
        """Read the destination's timestamps BEFORE verifying, not after.

        This pass stats every catalogued photo on both sides, which on a
        network mount is minutes of wall clock. Running it between
        verification and the source cleanup would push those minutes into
        the one window where a destination file going missing, or being
        replaced, is never noticed before the originals are deleted. Ordering
        it ahead of verification means the byte-level check remains the last
        thing that touches the destination, exactly as it was before this pass
        existed -- so no re-verification is owed, and the expensive one never
        runs twice.

        Safe to read this early: rsync has finished, so the destination is
        final, and the plan is read-only until it is applied after the cascade.

        Local destinations only. For a remote move ``transfer_dest`` lives on
        the far side of an SSH connection and cannot be stat'd, and reaching
        the same files back through ``catalog_path`` would walk a mount that
        need not even be mounted for the transfer to have succeeded -- for a
        rename rsync performed on the remote filesystem, where the timestamp
        is preserved anyway.
        """
        if not self.remote:
            self.mtime_updates, problem = _plan_moved_file_mtimes(
                self.db, self.src_path, self.target.transfer_dest,
                progress_cb=self.progress,
            )
            if problem is not None:
                # Verification below would catch this too. Failing here just
                # spares the user a full byte-for-byte pass over a destination
                # already known to be incomplete.
                #
                # Clean up the same way the fresh-move count check does. A
                # destination this move created is ours to remove, and leaving a
                # partial tree behind would turn the documented all-or-nothing
                # retry into one that demands a merge. A destination that was
                # already there is never removed -- it may hold the user's own
                # files.
                if self._owns_destination():
                    discard_copies_with_originals(self.target.transfer_dest, self.src_path)
                return {"moved": 0, "errors": [
                    f"Verification failed: {problem}. Originals preserved."
                ]}
        return None

    def verify_copy(self):
        """Compare the copy with the source before originals are deleted.

        Every route compares contents, never sizes alone: a remote move asks
        rsync for checksums on the NAS, and a local or mounted move compares
        bytes (or NAS checksums over a proven SSH route). On success
        ``source_record`` holds the source entries this pass covered, which
        is the only thing ``_FolderMove.remove_originals`` may delete.
        """
        self.source_record = None
        try:
            # Listed before the verifier walks the tree: anything listed that
            # is missing or different at the destination fails the pass, and
            # anything that arrives later is not in the list.
            record = record_source_tree(self.src_path)
        except OSError as exc:
            return self._refuse(
                f"Verification failed: the source folder could not be read "
                f"({exc}). Originals preserved.", copy_disproven=False)
        try:
            error = (self._verify_remote_copy() if self.remote
                     else self._verify_local_copy())
        except OSError as exc:
            # A file could not be read, so the copy was neither confirmed nor
            # shown to be wrong.
            return self._refuse(
                f"Verification could not be completed ({exc}). "
                f"Originals preserved.", copy_disproven=False)
        if error is not None:
            return self._refuse(error, copy_disproven=bool(record))
        self.source_record = record
        return None

    def _refuse(self, message, *, copy_disproven):
        """Fail verification, removing only copies this move made and can spare.

        A destination that was already there may hold the user's own files and
        is never touched. A remote destination is not reachable from this
        filesystem, so it is left for the next run to resume into.

        The new copy is discarded only when it was compared with the source
        and found wrong (``copy_disproven``), and then only file by file: a
        destination file goes when its original is in the source at that
        moment. A file whose original is gone or cannot be reached (it
        vanished at any point after the copy, the drive disconnected, the
        mount dropped) may be the only copy left, so it stays and the message
        says so.
        """
        if copy_disproven and not self.remote and self._owns_destination():
            kept = discard_copies_with_originals(self.target.transfer_dest, self.src_path)
            if kept:
                message += (
                    f" {kept} {'file' if kept == 1 else 'files'} at the destination "
                    f"{'has' if kept == 1 else 'have'} no original in the source "
                    f"folder any more and {'was' if kept == 1 else 'were'} left "
                    f"there.")
        return {"moved": 0, "errors": [message]}

    def _verify_remote_copy(self):
        """Ask rsync on the NAS for checksums; the error message, or None."""
        # One rsync dry-run with no per-file output: no count to show.
        self.progress(0, 0, "", "Verifying copy")
        # The local filesystem can't be walked to confirm a remote copy, so
        # run a --checksum dry-run over SSH: any file it would still transfer
        # is missing or differs at the destination. Covers both fresh and
        # merge moves, and is the safety backstop replacing the local
        # content-conflict and file-count checks.
        verify = _remote_verify_complete(self.rsync_bin, self.src_path,
                                         self.target.rsync_target, self.remote,
                                         is_merge=self.target.dest_exists,
                                         **({"control": self.control} if self.control else {}))
        if verify is None:
            return None
        name, detail = verify
        if name == "__ERROR__":
            return (f"Verification could not be completed ({detail}). "
                    f"Originals preserved.")
        return (f"Verification failed: '{name}' is missing or differs at the "
                f"destination. Originals preserved.")

    def _verify_local_copy(self):
        """Compare a local or mounted copy's contents; the error message, or None.

        A proven SSH route lets the NAS checksum its own disk, which avoids
        rereading the destination over the mount. Without one, both sides
        are read here and compared byte for byte.
        """
        src_path = self.src_path
        transfer_dest = self.target.transfer_dest
        # Recounted rather than reusing the pre-copy ``total_files`` so the
        # bar's denominator is the tree the verifier actually walks.
        verify_total = sum(1 for _, _, files in os.walk(src_path)
                           for _ in files)
        phase = "Verifying copy"

        def report(checked, name):
            self.progress(checked, max(verify_total, checked), name, phase)

        report(0, "")
        remote, reason = mounted_verification_target(
            transfer_dest, self.db.effective_config())
        if self.verification_cb:
            self.verification_cb("verify", None)  # Clear any pre-pause verdict.
        if remote:
            reason, mismatch = verify_mounted_copy(
                src_path, transfer_dest, remote,
                is_merge=self.target.dest_exists, progress=self.progress,
                control=self.control,
            )
            if reason is None:
                return None if mismatch is None else _unconfirmed(mismatch)
            log.warning("NAS verification unavailable (%s), comparing bytes locally", reason)
        if self.verification_cb:
            self.verification_cb("verify", verification_notice(reason))
        if remote or self.verification_cb:
            # A NAS check was expected here (a saved route, or a caller that
            # reports on one), so say that this pass replaces it.
            phase = "Verifying copy locally (NAS verification unavailable)"
            report(0, "")

        if self.target.dest_exists or self.target.merge:
            # Merge: the destination may legitimately hold extra unrelated
            # files (and leftover temp files from an interrupted run), so a
            # count comparison is meaningless. Instead require that every
            # source file is present at the destination with the same bytes.
            # A move that asked to merge is checked this way even when the
            # destination turned out not to exist yet.
            missing = _first_missing_source_file(
                src_path, transfer_dest, verify_contents=True,
                is_merge=self.target.dest_exists, progress=report)
            return None if missing is None else _unconfirmed(missing)
        mismatch = _fresh_copy_mismatch(src_path, transfer_dest, progress=report)
        if mismatch is None:
            return None
        return f"Verification failed: {mismatch}. Originals preserved."


def _unconfirmed(problem):
    return (f"Verification failed ({problem}). The source and destination "
            f"could not be confirmed to match. Originals preserved.")
