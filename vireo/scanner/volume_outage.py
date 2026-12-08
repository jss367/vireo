"""Hold a scan at a dropped network share and continue where it stopped.

A scan of a folder on an SMB or NFS share reads every file over the
network. When the share drops (the server stops answering, the network
changes, the Mac sleeps), file calls raise ``ETIMEDOUT`` or ``ENOTCONN``,
and once macOS unmounts the share every path under it raises ``ENOENT``.
A scan that failed on the first such error started again from its first
file on the next run, which on a slow link meant hours of repeated work.

``_VolumeOutageWait`` turns a dropped share into a wait. The scan reports
that it is waiting, asks macOS to mount an unmounted SMB share again
(``osascript``'s ``mount volume``, which uses the Keychain password the
user saved when they first connected), checks every ``POLL_SECS`` whether
the scan root answers, and retries the file it stopped on. It gives up
after ``ScanOptions.volume_outage_wait_secs`` with ``ScanVolumeOffline``,
which names the share and the file so the user knows what to reconnect.

Only roots on a network mount found in the mount table when the scan
starts get this treatment; a missing file on a local disk stays a missing
file. The mount table is read on macOS only, so elsewhere the scan fails
on the first outage as before.

The volume checks (``volume_reachability.is_offline_error`` and
``probe_root``) are passed in by the scan as ``ShareProbes`` rather than
imported, because ``volume_reachability`` sits in the catalog's import
cycle and this module stays out of it.
"""

from __future__ import annotations

import contextlib
import errno
import logging
import os
import posixpath
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, TypeVar

import remote_setup
from proc import no_window_kwargs
from scan_cancelled import ScanCancelled

if TYPE_CHECKING:
    from pathlib import Path

    from scanner.run_state import _ScanSignals

log = logging.getLogger(__name__)

_T = TypeVar("_T")

DEFAULT_WAIT_SECS = 6 * 60 * 60
"""How long a scan waits for a dropped share before it fails."""

POLL_SECS = 30.0
"""How often a waiting scan checks whether the share answers again."""

REMOUNT_FIRST_DELAY_SECS = 60.0
REMOUNT_MAX_DELAY_SECS = 30 * 60.0
"""Remount attempts start a minute apart and double up to this spacing,
so a share whose password is not in the Keychain does not raise a login
dialog every minute all night."""

REMOUNT_TIMEOUT_SECS = 90.0

MOUNT_QUERY_TIMEOUT_SECS = 5

_MISSING_ERRNOS = frozenset({errno.ENOENT, errno.ENOTDIR})


class ScanVolumeOffline(RuntimeError):
    """The scan's share stayed unreachable for longer than the scan waits."""


@dataclass(frozen=True)
class ShareProbes:
    """The volume checks a scan uses to tell an outage from a bad file."""

    is_offline_error: Callable[[BaseException], bool]
    """Whether an ``OSError`` means the volume is gone, not one file."""

    probe_root: Callable[[str], bool]
    """Whether a mount root answers a listing within a time limit."""


@dataclass(frozen=True)
class NetworkShare:
    """The network mount a scan root lives on, as the mount table showed it."""

    mount_point: str
    source: str
    fs_type: str

    def remount_url(self) -> str | None:
        """``smb://user@host/share`` for an SMB mount, else ``None``.

        ``mount`` prints an SMB source as ``//user@host/share``. A source
        holding a double quote or backslash is refused because it would
        break out of the AppleScript string it is placed in.
        """
        if self.fs_type != "smbfs" or not self.source.startswith("//"):
            return None
        if '"' in self.source or "\\" in self.source:
            return None
        return f"smb:{self.source}"


def read_mount_table() -> list[dict[str, str]]:
    """The macOS mount table, read without touching any mounted share."""
    if sys.platform != "darwin":
        return []
    try:
        result = subprocess.run(
            ["/sbin/mount"], capture_output=True, text=True,
            timeout=MOUNT_QUERY_TIMEOUT_SECS, **no_window_kwargs(),
        )
    except (OSError, subprocess.SubprocessError):
        log.warning("Could not read the mount table", exc_info=True)
        return []
    if result.returncode != 0:
        return []
    return remote_setup.parse_mount_table(result.stdout or "")


def find_network_share(root_path: Path) -> NetworkShare | None:
    """The deepest network mount holding ``root_path``, if any."""
    root = posixpath.normpath(os.path.abspath(root_path))
    best = None
    for row in read_mount_table():
        mount_point = posixpath.normpath(row.get("mount_point") or "")
        if mount_point in ("", "/", "."):
            continue
        if not remote_setup.mount_type_is_network_or_unknown(row.get("fs_type")):
            continue
        if root != mount_point and not root.startswith(mount_point + "/"):
            continue
        if best is None or len(mount_point) > len(best.mount_point):
            best = NetworkShare(
                mount_point, row.get("source") or "", row.get("fs_type") or "",
            )
    return best


def share_mounted(share: NetworkShare) -> bool:
    """Whether the mount table lists ``share`` at its mount point again."""
    return any(
        posixpath.normpath(row.get("mount_point") or "") == share.mount_point
        and (row.get("source") or "") == share.source
        for row in read_mount_table()
    )


def share_answers(share: NetworkShare, root_path: Path, probe_root: Callable[[str], bool]) -> bool:
    """Whether the share is mounted, its server answers, and the root is there.

    ``probe_root`` lists the mount root in a subprocess with a time limit,
    so a share that is mounted but hung cannot hold the scan thread.
    """
    return (
        share_mounted(share)
        and probe_root(share.mount_point)
        and os.path.isdir(root_path)
    )


def remount_share(share: NetworkShare) -> bool:
    """Ask macOS to mount ``share`` again; ``True`` when the command succeeded."""
    url = share.remount_url()
    if url is None or sys.platform != "darwin":
        return False
    try:
        result = subprocess.run(
            ["/usr/bin/osascript", "-e", f'mount volume "{url}"'],
            capture_output=True, text=True, timeout=REMOUNT_TIMEOUT_SECS,
            **no_window_kwargs(),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        log.warning("Could not remount %s: %s", share.mount_point, exc)
        return False
    if result.returncode != 0:
        log.warning(
            "Remounting %s failed: %s", share.mount_point,
            (result.stderr or result.stdout or "").strip(),
        )
        return False
    log.info("Remounted %s", share.mount_point)
    return True


def _duration(seconds: float) -> str:
    minutes = int(seconds // 60)
    if minutes < 1:
        return "less than a minute"
    if minutes < 60:
        return f"{minutes} min"
    hours, minutes = divmod(minutes, 60)
    return f"{hours} h {minutes} min" if minutes else f"{hours} h"


class _VolumeOutageWait:
    """Retries a scan's file calls across an outage of its network share."""

    def __init__(
        self, root_path: Path, signals: _ScanSignals, *, share: NetworkShare | None,
        max_wait_secs: float, probes: ShareProbes,
        cancel_only_check: Callable[[], object] | None = None,
    ) -> None:
        self.root_path = root_path
        self.signals = signals
        self.share = share
        self.probes = probes
        self.max_wait_secs = max_wait_secs
        # The caller's NON-parking cancel probe (``ScanControl.cancel_only_check``).
        self.cancel_only_check = cancel_only_check
        # Set while the hasher holds its CPU lease and process pool (see
        # ``inside_lease``); the wait must not park there.
        self._inside_lease = False
        # Outages the scan waited through and recovered from.
        self.outages = 0

    @contextlib.contextmanager
    def inside_lease(self) -> Iterator[None]:
        """Wait without parking while the hasher holds its CPU lease.

        The caller's ``cancel_check`` may park for a whole pause, and
        inside ``_claim_worker_count`` that would hold the pool and its
        CPU permits for the pause. In this mode the wait polls only the
        non-parking ``cancel_only_check``: a cancel still stops it, and a
        pause takes effect once the share is back, at the hasher's next
        pause boundary, which releases the lease before it parks. With no
        ``cancel_only_check`` the parking probe is used as before (the
        fallback ``ScanControl.cancel_only_check`` describes).
        """
        previous = self._inside_lease
        self._inside_lease = True
        try:
            yield
        finally:
            self._inside_lease = previous

    def _check_cancelled(self) -> None:
        if self._inside_lease and self.cancel_only_check is not None:
            if self.cancel_only_check():
                raise ScanCancelled("scan cancelled")
            return
        self.signals.check_cancelled()

    @property
    def enabled(self) -> bool:
        return self.share is not None and self.max_wait_secs > 0

    def root_offline(self) -> bool:
        """``True`` when the scan root is on the share and cannot be reached.

        Uses the bounded share probe rather than ``os.path.isdir`` alone:
        a mounted but hung SMB/NFS share can answer ``isdir`` from cached
        attributes while every read fails.
        """
        share = self.share
        return (
            self.enabled and share is not None
            and not share_answers(share, self.root_path, self.probes.probe_root)
        )

    def is_outage(self, exc: BaseException) -> bool:
        """Whether ``exc`` came from the share going away, not from one file.

        A missing file counts only when the scan root is missing too: an
        unmounted share takes the whole tree with it, while a deleted
        photo or an absent sidecar leaves the root in place.
        """
        if not self.enabled or not isinstance(exc, OSError):
            return False
        if self.probes.is_offline_error(exc):
            return True
        if exc.errno in _MISSING_ERRNOS:
            return not os.path.isdir(self.root_path)
        return False

    def call(self, fn: Callable[[], _T], path: Path) -> _T:
        """``fn()``, retried after the share returns when an outage stops it.

        ``path`` is the file the call reads, named in the waiting status.
        Errors that are not an outage propagate unchanged.

        All retries of one call share a single ``max_wait_secs`` deadline.
        When the share answers at once, the error belongs to the file (a
        bad block, a per-file server error) rather than to an outage: the
        call is retried once in case the error was a brief blip, and a
        second such failure propagates instead of retrying forever.
        """
        started: float | None = None
        retried_without_wait = False
        while True:
            try:
                return fn()
            except OSError as exc:
                if not self.is_outage(exc):
                    raise
                if started is None:
                    started = time.monotonic()
                if not self.wait_for_share(path, exc, started=started):
                    if retried_without_wait:
                        raise
                    retried_without_wait = True

    def wait_for_share(
        self, path: Path, cause: BaseException | None = None, *,
        started: float | None = None,
    ) -> bool:
        """Block until the share answers again; raises ``ScanVolumeOffline``
        after ``max_wait_secs`` counted from ``started`` (default: now).
        Cancel and pause stay live while waiting, except that inside
        ``inside_lease`` a pause waits for the share (see there).

        Returns ``True`` when the share was unreachable at least once and
        came back, ``False`` when it answered on the first check.
        """
        share = self.share
        if share is None:
            raise ScanVolumeOffline(f"{self.root_path} is unreachable") from cause
        if started is None:
            started = time.monotonic()
        remount_delay = REMOUNT_FIRST_DELAY_SECS
        next_remount = time.monotonic()
        waited_once = False
        while True:
            self._check_cancelled()
            if share_answers(share, self.root_path, self.probes.probe_root):
                if not waited_once:
                    return False
                self.outages += 1
                log.info(
                    "%s is back after %s; the scan continues at %s",
                    share.mount_point, _duration(time.monotonic() - started), path,
                )
                return True
            if not waited_once:
                waited_once = True
                log.warning(
                    "Scan lost %s while reading %s (%s); waiting up to %s for it to return",
                    share.mount_point, path, cause, _duration(self.max_wait_secs),
                )
            now = time.monotonic()
            waited = now - started
            if waited >= self.max_wait_secs:
                raise ScanVolumeOffline(
                    f"{share.mount_point} stayed unreachable for {_duration(waited)}, "
                    f"so the scan stopped at {path.name}. Reconnect the share and "
                    f"scan the folder again; files already cataloged are kept."
                ) from cause
            if now >= next_remount and not share_mounted(share):
                self.signals.emit_status(f"Reconnecting {share.mount_point}...")
                remount_share(share)
                next_remount = time.monotonic() + remount_delay
                remount_delay = min(remount_delay * 2, REMOUNT_MAX_DELAY_SECS)
                continue
            self.signals.emit_status(
                f"Waiting for {share.mount_point} to reconnect "
                f"({_duration(waited)} so far). The scan will continue at {path.name}."
            )
            self._sleep(POLL_SECS)

    def _sleep(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while True:
            self._check_cancelled()
            remaining =deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(1.0, remaining))
