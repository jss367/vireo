"""Where a scan reads each file it catalogs.

An ordinary scan reads every file at its catalog path. A remote-target
import catalogs files on a NAS it reaches only over SSH, so the share
under the catalog path may be stale or unmounted. For those files the
import passes ``ScanOptions.remote_files``: per catalog path, the size
and modification time the NAS listed, the digest the NAS computed, and
a local file holding the same bytes (the card file the import copied).
The scan then never touches the catalog path of such a file:

- stat values come from the NAS listing, with ``st_mtime`` converted the
  way ``os.stat`` through the share reports it;
- ExifTool, pHash and the dimension fallback read ``content_path``;
- keywords come from a local copy of the destination's ``.xmp`` sidecar,
  and only when the NAS listing shows one (a card-side sidecar that was
  not copied is never read, because a scan of the share would not see it);
- the folder guards that ``lstat`` a path (``is_excluded_scan_path``,
  ``is_dir``) are answered from the entries instead.

``_ScanRun.run`` installs the source for the duration of the scan with
``using_source``; the sites read it with ``current_source()``. The scan
runs on one thread, and the hashing pool's worker processes receive only
the readable paths, so a context variable carries it without threading a
parameter through every collaborator.
"""

from __future__ import annotations

import contextlib
import contextvars
import os
import stat as stat_mod
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping

    from scanner.scan_types import ExifMetadata, StrPath


@dataclass(frozen=True)
class RemoteFile:
    """What a scan needs to catalog one NAS file without reading the share."""

    size: int
    mtime_ns: int
    """Modification time already truncated to the share's time unit."""
    sha256: str | None
    """The digest the NAS computed; equals the card hash the import recorded."""
    content_path: str
    """A local file with the same bytes (the card file)."""
    sidecar_path: str | None = None
    """A local copy of the destination's ``<stem>.xmp``, when the NAS has one."""
    sidecar_mtime_ns: int | None = None

    @property
    def mtime(self) -> float:
        """``st_mtime`` as ``os.stat`` through the share would report it."""
        return ns_to_st_mtime(self.mtime_ns)


def ns_to_st_mtime(mtime_ns: int) -> float:
    """The float CPython's ``os.stat`` builds from a nanosecond timestamp."""
    seconds, nanos = divmod(mtime_ns, 1_000_000_000)
    return seconds + nanos * 1e-9


class FileSource:
    """Answers a scan's file questions, from disk or from ``remote_files``."""

    def __init__(
        self, remote_files: Mapping[str, RemoteFile] | None = None, *, remote_root: str | None = None,
    ) -> None:
        self._remote = dict(remote_files or {})
        self._remote_root = os.path.normpath(remote_root) if remote_root else None
        self._remote_dirs = {os.path.dirname(p) for p in self._remote}
        self._remote_ancestors: set[str] = set()
        for d in self._remote_dirs:
            while d not in self._remote_ancestors:
                self._remote_ancestors.add(d)
                parent = os.path.dirname(d)
                if parent == d:
                    break
                d = parent

    @property
    def remote(self) -> bool:
        return bool(self._remote) or self._remote_root is not None

    def entry(self, path: StrPath) -> RemoteFile | None:
        return self._remote.get(str(path))

    def stat(self, path: Path) -> os.stat_result:
        """``path.stat()``, or the NAS listing's values for a remote file."""
        entry = self.entry(path)
        if entry is None:
            return path.stat()
        mtime_ns = entry.mtime_ns
        return os.stat_result(
            (stat_mod.S_IFREG | 0o644, 0, 0, 1, 0, 0, entry.size,
             int(entry.mtime), int(entry.mtime), int(entry.mtime)),
            {"st_mtime": entry.mtime, "st_atime": entry.mtime, "st_ctime": entry.mtime,
             "st_mtime_ns": mtime_ns, "st_atime_ns": mtime_ns, "st_ctime_ns": mtime_ns},
        )

    def sidecar(self, image_path: Path) -> tuple[Path, float | None]:
        """The readable ``.xmp`` path for ``image_path`` and its mtime (None if absent)."""
        entry = self.entry(image_path)
        if entry is None:
            xmp_path = image_path.with_suffix(".xmp")
            try:
                return xmp_path, xmp_path.stat().st_mtime
            except (FileNotFoundError, NotADirectoryError):
                return xmp_path, None
        if entry.sidecar_path is None or entry.sidecar_mtime_ns is None:
            return image_path.with_suffix(".xmp"), None
        return Path(entry.sidecar_path), ns_to_st_mtime(entry.sidecar_mtime_ns)

    def content(self, path: StrPath) -> str:
        """A path the scan may open to read ``path``'s bytes."""
        entry = self.entry(path)
        return str(path) if entry is None else entry.content_path

    def hash_matches(self, path: StrPath, file_hash: str | None) -> bool:
        """False when ``path`` is remote and its local copy hashed differently.

        An ordinary file always matches: the scan hashed the file itself.
        """
        entry = self.entry(path)
        return entry is None or entry.sha256 is None or file_hash == entry.sha256

    def catalog_metadata(
        self, files: Iterable[Path], metadata_map: Mapping[str, ExifMetadata],
    ) -> dict[str, ExifMetadata]:
        """Re-key ExifTool results of local copies to catalog paths.

        ExifTool's ``File`` group describes the file it read. For a remote
        file that is the card copy, so the name, folder and modification
        time are rewritten to what a scan of the share reports.
        """
        out = dict(metadata_map)
        for path in files:
            entry = self.entry(path)
            if entry is None:
                continue
            meta = out.pop(entry.content_path, None)
            if meta is None:
                continue
            file_group = dict(meta.get("File") or {})
            file_group["FileName"] = path.name
            file_group["Directory"] = str(path.parent)
            file_group["FileModifyDate"] = exiftool_date(entry.mtime_ns)
            out[str(path)] = {**meta, "File": file_group}
        return out

    def covers(self, path: StrPath) -> bool:
        """True for a remote file or a folder at or above one.

        The scan answers its guards for these without I/O: they are catalog
        paths under the remote target's mount, never inside another app's
        bundle, and every such folder exists on the NAS.
        """
        p = os.path.normpath(str(path))
        if p in self._remote or p in self._remote_ancestors:
            return True
        root = self._remote_root
        return root is not None and (p == root or p.startswith(root.rstrip(os.sep) + os.sep))

    def isfile(self, path: StrPath) -> bool:
        """``os.path.isfile``, but False without I/O for a path under the remote share."""
        return not self.covers(path) and os.path.isfile(path)



def exiftool_date(mtime_ns: int) -> str:
    """A modification time formatted as ExifTool prints ``File:FileModifyDate``."""
    from datetime import datetime
    stamp = datetime.fromtimestamp(mtime_ns // 1_000_000_000).astimezone()
    text = stamp.strftime("%Y:%m:%d %H:%M:%S%z")
    return text[:-2] + ":" + text[-2:]


_LOCAL = FileSource()
_CURRENT: contextvars.ContextVar[FileSource] = contextvars.ContextVar(
    "scanner_file_source", default=_LOCAL)


def current_source() -> FileSource:
    """The file source of the scan running on this thread."""
    return _CURRENT.get()


@contextlib.contextmanager
def using_source(source: FileSource) -> Iterator[FileSource]:
    """Install ``source`` for the scan running inside the block."""
    token = _CURRENT.set(source)
    try:
        yield source
    finally:
        _CURRENT.reset(token)
