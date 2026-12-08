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

The volume checks (``volume_reachability.is_offline_error``,
``probe_root`` and ``network_root_reachable``) are passed in by the scan as ``ShareProbes`` rather than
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


class ShareOutage(OSError):
    """An ``OSError`` already judged to come from the share going away.

    Discovery raises it from its walk-error callback so the judgment made
    while the root was gone survives to ``_VolumeOutageWait.call``, which
    would otherwise judge the same error again after the root returned.
    """

    @classmethod
    def from_error(cls, err: OSError) -> ShareOutage:
        outage = cls(err.errno, err.strerror, err.filename)
        outage.__cause__ = err
        return outage


class ShareLostInsideLease(Exception):  # noqa: N818 - a signal, not an error
    """The share stopped answering while the hasher held its CPU lease.

    ``_VolumeOutageWait`` raises it there instead of waiting, so the
    caller can close the hasher (which stops its workers and releases the
    lease), wait with ``wait_for_share``, and hash again from ``path``.
    """

    def __init__(self, path: Path, cause: BaseException | None) -> None:
        super().__init__(f"share lost while reading {path}")
        self.path = path
        self.cause = cause


@dataclass(frozen=True)
class ShareProbes:
    """The volume checks a scan uses to tell an outage from a bad file."""

    is_offline_error: Callable[[BaseException], bool]
    """Whether an ``OSError`` means the volume is gone, not one file."""

    probe_root: Callable[[str], bool]
    """Whether a mount root answers a listing within a time limit."""

    is_dir: Callable[[str], bool]
    """Whether a path on the share is a directory, checked within a time limit."""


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
    return share.mount_point in share_mount_points(share)


def share_mount_points(share: NetworkShare) -> list[str]:
    """Every mount point where the mount table lists ``share``'s source."""
    return [
        posixpath.normpath(row.get("mount_point") or "")
        for row in read_mount_table()
        if (row.get("source") or "") == share.source
    ]


def share_answers(share: NetworkShare, root_path: Path, probes: ShareProbes) -> bool:
    """Whether the share's server answers, the root is there, and the
    mount table still lists the share at its mount point.

    Both file checks run in a subprocess with a time limit, so a share
    that is mounted but hung cannot hold the scan thread. The mount table
    is read last, so a different share mounted at the same path while the
    checks ran is not taken for this one.
    """
    root = posixpath.normpath(os.path.abspath(root_path))
    return (
        probes.probe_root(share.mount_point)
        and (root == share.mount_point or probes.is_dir(root))
        and share_mounted(share)
    )


def remount_share(share: NetworkShare, timeout: float = REMOUNT_TIMEOUT_SECS) -> bool:
    """Ask macOS to mount ``share`` again; ``True`` when the command succeeded."""
    url = share.remount_url()
    if url is None or sys.platform != "darwin":
        return False
    try:
        result = subprocess.run(
            ["/usr/bin/osascript", "-e", f'mount volume "{url}"'],
            capture_output=True, text=True, timeout=timeout,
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
    ) -> None:
        self.root_path = root_path
        self.signals = signals
        self.share = share
        self.probes = probes
        self.max_wait_secs = max_wait_secs
        # Set while the hasher holds its CPU lease and process pool (see
        # ``inside_lease``); the scan must not wait there.
        self._inside_lease = False
        # Outages the scan waited through and recovered from.
        self.outages = 0

    @contextlib.contextmanager
    def inside_lease(self) -> Iterator[None]:
        """Raise ``ShareLostInsideLease`` instead of waiting.

        The hasher holds the process-wide CPU lease and its worker pool
        while the scan consumes its results, and a wait of up to
        ``max_wait_secs`` there would keep those permits from every other
        job. In this mode a share that does not answer raises at once, so
        the caller can close the hasher, wait outside the lease (where a
        pause parks as usual), and hash again from the file it stopped on.
        """
        previous = self._inside_lease
        self._inside_lease = True
        try:
            yield
        finally:
            self._inside_lease = previous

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
            and not share_answers(share, self.root_path, self.probes)
        )

    def is_outage(self, exc: BaseException) -> bool:
        """Whether ``exc`` came from the share going away, not from one file.

        A missing file counts only when the share's tree is gone too: an
        unmounted share takes the scan root with it, or leaves only an
        empty mount-point folder that is no longer a mount, while a
        deleted photo or an absent sidecar leaves both in place.
        """
        share = self.share
        if not self.enabled or share is None or not isinstance(exc, OSError):
            return False
        if isinstance(exc, ShareOutage) or self.probes.is_offline_error(exc):
            return True
        if exc.errno in _MISSING_ERRNOS:
            return not os.path.isdir(self.root_path) or not os.path.ismount(share.mount_point)
        return False

    def call(self, fn: Callable[[], _T], path: Path, *, started: float | None = None) -> _T:
        """``fn()``, retried after the share returns when an outage stops it.

        ``path`` is the file the call reads, named in the waiting status.
        Errors that are not an outage propagate unchanged.

        All retries of one call share a single ``max_wait_secs`` deadline,
        counted from ``started`` when the caller passes one. When the share
        answers at once, the error belongs to the file (a bad block, a
        per-file server error) rather than to an outage: the call is
        retried once in case the error was a brief blip, and a second such
        failure propagates instead of retrying forever.
        """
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
        """Block until the share answers again.

        Raises ``ScanVolumeOffline`` once ``max_wait_secs`` have passed
        since ``started`` (default: now), checked before every probe, so a
        caller that passes the same ``started`` to repeated waits gets one
        deadline for all of them. Cancel and pause stay live while
        waiting. Inside ``inside_lease`` it never waits: a share that does
        not answer raises ``ShareLostInsideLease``.

        Returns ``True`` when the share was unreachable at least once and
        came back, ``False`` when it answered on the first check.
        """
        share = self.share
        if share is None:
            raise ScanVolumeOffline(f"{self.root_path} is unreachable") from cause
        if started is None:
            started = time.monotonic()
        deadline = started + self.max_wait_secs
        remount_delay = REMOUNT_FIRST_DELAY_SECS
        next_remount = time.monotonic()
        waited_once = False
        while True:
            if not self._inside_lease:
                self.signals.check_cancelled()
            if time.monotonic() >= deadline:
                raise self._gave_up(share, path, time.monotonic() - started, cause)
            if share_answers(share, self.root_path, self.probes):
                if not waited_once:
                    return False
                self.outages += 1
                log.info(
                    "%s is back after %s; the scan continues at %s",
                    share.mount_point, _duration(time.monotonic() - started), path,
                )
                return True
            if self._inside_lease:
                raise ShareLostInsideLease(path, cause)
            if not waited_once:
                waited_once = True
                log.warning(
                    "Scan lost %s while reading %s (%s); waiting up to %s for it to return",
                    share.mount_point, path, cause, _duration(self.max_wait_secs),
                )
            if not share_mounted(share):
                self._fail_if_moved(share, path, cause)
                if time.monotonic() >= next_remount:
                    self.signals.emit_status(f"Reconnecting {share.mount_point}...")
                    remount_share(share, timeout=max(1.0, min(
                        REMOUNT_TIMEOUT_SECS, deadline - time.monotonic(),
                    )))
                    next_remount = time.monotonic() + remount_delay
                    remount_delay = min(remount_delay * 2, REMOUNT_MAX_DELAY_SECS)
                    continue
            self.signals.emit_status(
                f"Waiting for {share.mount_point} to reconnect "
                f"({_duration(time.monotonic() - started)} so far). "
                f"The scan will continue at {path.name}."
            )
            self._sleep(min(POLL_SECS, deadline - time.monotonic()))

    def _gave_up(
        self, share: NetworkShare, path: Path, waited: float, cause: BaseException | None,
    ) -> ScanVolumeOffline:
        error = ScanVolumeOffline(
            f"{share.mount_point} stayed unreachable for {_duration(waited)}, "
            f"so the scan stopped at {path.name}. Reconnect the share and "
            f"scan the folder again; files already cataloged are kept."
        )
        error.__cause__ = cause
        return error

    def _fail_if_moved(self, share: NetworkShare, path: Path, cause: BaseException | None) -> None:
        """Fail at once when the share came back at a different mount point.

        ``mount volume`` cannot choose the mount point, and macOS mounts a
        share at ``/Volumes/<name>-1`` when the old folder is still there.
        The scan's paths all live under the old mount point, so waiting
        could never succeed.
        """
        moved_to = [point for point in share_mount_points(share) if point != share.mount_point]
        if not moved_to:
            return
        error = ScanVolumeOffline(
            f"{share.mount_point} came back at {moved_to[0]} instead, so the scan "
            f"stopped at {path.name}. Scan the folder at its new location, or "
            f"eject it and reconnect so it mounts at {share.mount_point} again."
        )
        error.__cause__ = cause
        raise error

    def _sleep(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while True:
            self.signals.check_cancelled()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(1.0, remaining))
