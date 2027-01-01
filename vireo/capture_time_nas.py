"""Correct capture times on a NAS without sending whole photos back to it.

ExifTool rewrites a whole photo to change a few bytes. Through a network share
that uploads every byte of a 50 MB RAW, which over a slow link takes minutes
and can outlast ExifTool's time limit. ``NasFiles`` downloads the photo over
SSH, lets the caller correct and verify the copy on this computer, and sends
the NAS only the bytes that differ. The NAS rebuilds the corrected file from
the original it already has, checks its digest and keeps the original beside
it as ``<name>_original``, where ExifTool would have put it.

Nothing here reads the corrected file back through the share, which can go on
showing the old size and time for a while. Sizes and times come from the NAS.

A file is left to the caller's ordinary rewrite when no saved NAS covers it or
the NAS cannot be used over SSH, and ``report`` says why.
"""

from __future__ import annotations

import logging
import os
import tempfile
import time
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Any

import config as cfg
import file_delta
from capture_time_verification import Original, VerifiedFile
from import_job.remote_view import DestinationUnavailable, RemoteDestination, RemoteEntry, RemoteToolError
from move.remote import build_remote_move_spec, resolve_ssh_bin
from remote_setup import mounted_from
from scanner.file_source import exiftool_date

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

log = logging.getLogger(__name__)

RETRY_WAITS = (2, 10)
"""Seconds before a second and a third try when the connection drops."""

# The share reports times in coarser steps than the NAS does.
_MTIME_TOLERANCE = 2


@dataclass(frozen=True)
class NasVerifiedFile(VerifiedFile):
    """A verified correction whose files are on the NAS.

    ``original.path`` is the catalog path. ``local_copy`` holds the corrected
    bytes until ``NasFiles.corrected`` exits.
    """

    nas: RemoteDestination
    local_copy: str
    listed: tuple[RemoteEntry, RemoteEntry] = field(repr=False)
    """The corrected file and its backup as the NAS listed them after the swap."""

    @property
    def content_path(self) -> str:
        return self.local_copy

    def catalog_file(self, metadata: dict[str, Any]) -> tuple[dict[str, Any], int, float]:
        # ExifTool described the local copy. Record what a scan would read.
        entry = self.listed[0]
        folder, name = os.path.split(self.original.path)
        described = {
            **(metadata.get("File") or {}), "FileName": name, "Directory": folder,
            "FileSize": entry.size, "FileModifyDate": exiftool_date(entry.mtime_ns),
        }
        return {**metadata, "File": described}, entry.size, self.nas.catalog_mtime(entry.mtime_ns)

    def digests(self) -> tuple[str | None, ...]:
        paths = [entry.name for entry in self.listed]
        found = self.nas.hash_files(paths)
        return tuple(found[path].sha256 for path in paths)

    def remove_backup(self) -> None:
        self.nas.remove_backup(
            self.listed[0].name, self.listed[1].name, before=self.original.digest, after=self.corrected_hash)

    def _seen_now(self) -> list[tuple[object, ...] | None]:
        found = self.nas.stat_paths(entry.name for entry in self.listed)
        return [entry and entry.unchanged_key for entry in (found[e.name] for e in self.listed)]

    def check_paths(self) -> None:
        now = self._seen_now()
        if now == [entry.unchanged_key for entry in self.listed]:
            return
        # An equal size and time can hide an edit, and a NAS can touch a file
        # without changing its bytes. The contents decide, if they hold still
        # while they are read.
        if (None in now or self.digests() != (self.corrected_hash, self.original.digest)
                or self._seen_now() != now):
            raise ValueError(f"Files changed after verification for {self.original.path}")


def _reachable(target: dict[str, Any]) -> RemoteDestination:
    """The saved NAS at its own address, or at the one its share is mounted from.

    Raises ``DestinationUnavailable`` or ``RemoteToolError`` when neither works.
    """
    if resolve_ssh_bin(target.get("ssh_bin", "")) is None:
        raise RemoteToolError("no ssh program was found")
    spec = build_remote_move_spec(target, "", "")

    def connect(remote: dict[str, Any]) -> RemoteDestination:
        nas = RemoteDestination(remote, remote_root=target["remote_path"], mount_root=target["mount_path"])
        if nas.stat_paths([nas.remote_root])[nas.remote_root] is None:
            raise RemoteToolError(f"{nas.remote_root} is not on the NAS")
        return nas

    try:
        return connect(spec)
    except DestinationUnavailable:
        address = mounted_from(target["mount_path"])
        if not address or address == target["host"]:
            raise
        log.info("%s is not reachable. Trying %s, where its share is mounted", target["host"], address)
        return connect({**spec, "host": address, "host_key_alias": target["host"]})


class NasFiles:
    """Corrects the photos of one job that are on a saved NAS."""

    def __init__(self, sleep: Callable[[float], object] = time.sleep) -> None:
        self._sleep = sleep
        self._targets = [t for t in cfg.get_remote_targets() if t.get("mount_path")]
        self._connected: dict[str, RemoteDestination | None] = {}
        self._backups: set[str] = set()
        self.problem: str | None = None
        """Why the files ``covers`` last refused must go through their NAS's share."""
        self._unusable: dict[str, str] = {}
        self._share_reason: str | None = None
        self.files = self.share_files = self.file_bytes = self.sent_bytes = 0

    def _destination(self, paths: list[str]) -> RemoteDestination | None:
        self.problem = None
        for target in self._targets:
            probe = RemoteDestination({}, remote_root=target["remote_path"], mount_root=target["mount_path"])
            if not all(probe.covers(path) for path in paths):
                continue
            if target["id"] not in self._connected:
                try:
                    self._connected[target["id"]] = self._retry(lambda _again, target=target: _reachable(target))
                except (DestinationUnavailable, RemoteToolError) as exc:
                    log.warning("Correcting photos on %s through its share: %s", target["name"], exc)
                    self._connected[target["id"]] = None
                    self._unusable[target["id"]] = f"{target['name']} could not be used over SSH ({exc})"
            self.problem = self._unusable.get(target["id"])
            return self._connected[target["id"]]
        return None

    def covers(self, paths: list[str]) -> bool:
        """Whether ``corrected`` can handle ``paths``. Connects on first use."""
        if self._destination(paths) is not None:
            return True
        if self.problem:
            self._share_reason = self.problem
        return False

    def sent_whole(self, paths: list[str]) -> None:
        """Count ``paths``, which the caller rewrote where they are."""
        if self.problem:
            self.share_files += len(paths)

    def kept_backup(self, paths: list[str]) -> bool:
        """Whether this job left a backup beside any of ``paths``."""
        return any(path in self._backups for path in paths)

    def report(self) -> dict[str, Any]:
        """What the job's result says about how the files were written."""
        out: dict[str, Any] = {}
        if self.files:
            out["nas_files"] = self.files
            out["nas_file_bytes"] = self.file_bytes
            out["nas_sent_bytes"] = self.sent_bytes
        if self._share_reason:
            out["share_files"] = self.share_files
            out["share_reason"] = self._share_reason
        return out

    def _retry[T](self, attempt: Callable[[bool], T]) -> T:
        """Call ``attempt(repeated)`` again when the connection drops."""
        for tries, wait in enumerate(RETRY_WAITS):
            try:
                return attempt(tries > 0)
            except DestinationUnavailable as exc:
                log.warning("The NAS connection dropped. Trying again in %s s: %s", wait, exc)
                self._sleep(wait)
        return attempt(True)

    @contextmanager
    def corrected(
        self, paths: list[str], rewrite: Callable[[list[str]], list[VerifiedFile]],
    ) -> Iterator[list[NasVerifiedFile]]:
        """Correct ``paths`` on the NAS and yield what was verified.

        ``rewrite`` corrects and verifies local copies. Every copy of a pair
        passes before the NAS changes the first file.
        """
        nas = self._destination(paths)
        assert nas is not None, "covers() must accept the paths first"
        with tempfile.TemporaryDirectory(prefix="vireo-capture-time-") as folder:
            copies = self._download(nas, paths, folder)
            try:
                checks = rewrite(copies)
            except (RuntimeError, ValueError) as exc:
                # Name the photo, not a temporary copy that is about to go.
                text = str(exc)
                for path, copy in zip(paths, copies, strict=True):
                    text = text.replace(copy, path)
                raise (ValueError if isinstance(exc, ValueError) else RuntimeError)(text) from exc
            yield [self._publish(nas, path, check) for path, check in zip(paths, checks, strict=True)]

    def _download(self, nas: RemoteDestination, paths: list[str], folder: str) -> list[str]:
        """Copy the originals here, once the NAS shows the files the share shows."""
        sources = [nas.nas_path(path) for path in paths]
        listing = self._retry(lambda _again: nas.stat_paths([*sources, *(s + "_original" for s in sources)]))
        copies = []
        for index, (path, source) in enumerate(zip(paths, sources, strict=True)):
            if listing[source + "_original"] is not None:
                raise ValueError(f"Existing backup at {path}_original. Review it before retrying.")
            entry, seen = listing[source], os.stat(path)
            if (entry is None or entry.type != "f" or entry.size != seen.st_size
                    or abs(nas.catalog_mtime(entry.mtime_ns) - seen.st_mtime) > _MTIME_TOLERANCE):
                raise ValueError(f"The NAS and its share disagree about {path}. Rescan it before correcting it.")
            # A folder each, because ExifTool needs the real name and extension.
            os.mkdir(os.path.join(folder, str(index)))
            copy = os.path.join(folder, str(index), os.path.basename(path))
            self._retry(lambda _again, source=source, copy=copy: nas.fetch(source, copy))
            copies.append(copy)
        return copies

    def _publish(self, nas: RemoteDestination, path: str, check: VerifiedFile) -> NasVerifiedFile:
        """Have the NAS build the corrected file that ``check`` verified here."""
        local = check.original
        with open(local.backup, "rb") as old, open(local.path, "rb") as new:
            pieces = file_delta.describe_changes(old.read(), new.read())
        source = nas.nas_path(path)
        self._backups.add(path)
        try:
            listed = self._retry(lambda again: nas.rewrite(
                source, source + "_original", pieces,
                before=local.digest, after=check.corrected_hash, resume=again))
        except DestinationUnavailable:
            raise
        except OSError:
            # An earlier attempt whose answer was lost may have made the
            # backup, and this refusal does not say. Only the NAS can rule it out.
            with suppress(OSError, RuntimeError):
                if nas.stat_paths([source + "_original"])[source + "_original"] is None:
                    self._backups.discard(path)
            raise
        self.files += 1
        self.file_bytes += listed[0].size
        self.sent_bytes += file_delta.new_bytes(pieces)
        verified = {f.name: getattr(check, f.name) for f in fields(VerifiedFile)}
        verified["original"] = Original(path, local.digest, local.fields)
        return NasVerifiedFile(**verified, nas=nas, local_copy=local.path, listed=listed)
