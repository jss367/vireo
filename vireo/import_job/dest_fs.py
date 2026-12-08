"""How an import looks at its destination: the local disk, or the NAS over SSH.

Every destination-side question the import asks goes through a
``DestFS``: whether a name is taken, the stat of an occupant, the hash
of a file, the size and hash of a cataloged duplicate twin, and the
identity of a landing.

``LocalDestFS`` answers from the filesystem, which is what a local or
mounted destination has always used. ``RemoteDestFS`` answers for a
remote-target import from ``RemoteDestination`` and never touches the
SMB mount: names come from one NAS listing per destination folder per
batch, hashes are computed on the NAS. A name is taken when any listed
name casefolds to it, because the share resolves names
case-insensitively; an entry that is a directory, a symlink or differs
only by case is never adopted.

``DestinationUnavailable`` propagates from every ``RemoteDestFS``
method. Callers must not treat it as "absent" or "unreadable", which
would hand a card file a suffixed name or a second copy; the import
books the file failed instead.
"""

from __future__ import annotations

import os
import stat as stat_mod
from typing import TYPE_CHECKING, Protocol

from import_job.copy_verify import _hash_dest_file

if TYPE_CHECKING:
    from import_job.import_types import StopCheck
    from import_job.remote_view import RemoteDestination, RemoteEntry


class DestFS(Protocol):
    """The destination questions the import asks."""

    @property
    def remote(self) -> RemoteDestination | None:
        """The NAS view of a remote-target import; None for a local destination."""
        ...

    def begin_batch(self) -> None:
        """Forget what was learned about the destination before this batch."""
        ...

    def lexists(self, path: str) -> bool:
        """Whether any entry occupies the name ``path``."""
        ...

    def stat(self, path: str) -> os.stat_result:
        """The occupant of ``path``, not following a final symlink on the NAS."""
        ...

    def hash(self, path: str, stop_requested: StopCheck) -> str:
        """sha256 of the destination file at ``path``. Raises OSError when unreadable."""
        ...

    def twin_hash(self, path: str, stop_requested: StopCheck) -> str:
        """sha256 of a cataloged twin. Raises OSError when it is unreadable or ineligible."""
        ...

    def twin_size(self, path: str) -> int:
        """Size of a cataloged twin. Raises OSError when it is unreadable or ineligible."""
        ...

    def same_file(self, source: str, dest: str) -> bool:
        """Whether ``dest`` is the card file ``source`` itself."""
        ...

    def identity(self, path: str) -> list[int] | None:
        """``[size, mtime_ns]`` of a landed file, or None when it cannot be read."""
        ...


class LocalDestFS:
    """A destination reached through the local filesystem."""

    remote = None

    def begin_batch(self) -> None:
        return

    def lexists(self, path: str) -> bool:
        return os.path.lexists(path)

    def stat(self, path: str) -> os.stat_result:
        return os.stat(path)

    def hash(self, path: str, stop_requested: StopCheck) -> str:
        return _hash_dest_file(path, stop_requested)

    def twin_hash(self, path: str, stop_requested: StopCheck) -> str:
        return _hash_dest_file(path, stop_requested)

    def twin_size(self, path: str) -> int:
        return os.path.getsize(path)

    def same_file(self, source: str, dest: str) -> bool:
        try:
            return os.path.exists(dest) and os.path.samefile(source, dest)
        except OSError:
            return os.path.normpath(source) == os.path.normpath(dest)

    def identity(self, path: str) -> list[int] | None:
        try:
            st = os.stat(path)
        except OSError:
            return None
        return [st.st_size, st.st_mtime_ns]


class RemoteDestFS:
    """A remote-target destination, seen only over SSH.

    Listings are cached per folder until ``begin_batch``; hashes are
    cached for the run, keyed by path and the listed size and time, so a
    file that changed between batches is hashed again.
    """

    def __init__(self, remote: RemoteDestination) -> None:
        self.remote = remote
        self._listings: dict[str, dict[str, RemoteEntry]] = {}
        self._folded: dict[str, dict[str, RemoteEntry]] = {}
        self._hashes: dict[tuple[str, int, int], str] = {}
        self._network_roots: object = _UNREAD

    def begin_batch(self) -> None:
        self._listings.clear()
        self._folded.clear()

    def listing(self, folder: str) -> dict[str, RemoteEntry]:
        """The NAS entries of catalog folder ``folder`` by exact name (empty when absent)."""
        folder = os.path.normpath(folder)
        if folder not in self._listings:
            entries = self.remote.list_dir(self.remote.nas_path(folder)) or {}
            self._listings[folder] = entries
            self._folded[folder] = {name.casefold(): e for name, e in entries.items()}
        return self._listings[folder]

    def forget(self, folder: str) -> None:
        """Drop the cached listing of ``folder`` after the import changed it."""
        folder = os.path.normpath(folder)
        self._listings.pop(folder, None)
        self._folded.pop(folder, None)

    def _entry(self, path: str) -> RemoteEntry | None:
        folder, name = os.path.split(os.path.normpath(path))
        self.listing(folder)
        return self._folded[folder].get(name.casefold())

    def lexists(self, path: str) -> bool:
        return self._entry(path) is not None

    def stat(self, path: str) -> os.stat_result:
        entry = self._entry(path)
        if entry is None:
            raise FileNotFoundError(f"{path} is not on the NAS")
        exact = entry.name == os.path.basename(path)
        regular = entry.type == "f" and exact
        mode = (stat_mod.S_IFREG if regular else stat_mod.S_IFLNK if entry.type == "l" else
                stat_mod.S_IFDIR if entry.type == "d" else stat_mod.S_IFIFO)
        seconds = entry.mtime_ns // 1_000_000_000
        return os.stat_result(
            (mode | 0o644, 0, 0, 1, 0, 0, entry.size, seconds, seconds, seconds),
            {"st_mtime_ns": entry.mtime_ns, "st_atime_ns": entry.mtime_ns, "st_ctime_ns": entry.mtime_ns},
        )

    def hash(self, path: str, stop_requested: StopCheck) -> str:
        entry = self._entry(path)
        if entry is None or entry.type != "f" or entry.name != os.path.basename(path):
            raise FileNotFoundError(f"{path} is not a regular file on the NAS")
        return self._hash_listed(path, entry, stop_requested)

    def _hash_listed(self, path: str, entry: RemoteEntry, stop_requested: StopCheck) -> str:
        key = (os.path.normpath(path), entry.size, entry.mtime_ns)
        if key not in self._hashes:
            nas = self.remote.nas_path(path)
            answer = self.remote.hash_files([nas], stop_requested=stop_requested)[nas]
            if answer.sha256 is None:
                raise OSError(f"{path} could not be read on the NAS: {answer.error or 'missing'}")
            self._hashes[key] = answer.sha256
        return self._hashes[key]

    def hash_many(self, paths: list[str], stop_requested: StopCheck) -> dict[str, str | None]:
        """NAS digests of several catalog paths in one call; None for an unreadable one."""
        nas_paths = {self.remote.nas_path(p): p for p in paths}
        answers = self.remote.hash_files(list(nas_paths), stop_requested=stop_requested)
        out: dict[str, str | None] = {}
        for nas, answer in answers.items():
            out[nas_paths[nas]] = answer.sha256
        return out

    def twin_hash(self, path: str, stop_requested: StopCheck) -> str:
        if self.remote.covers(path):
            nas = self.remote.nas_path(path)
            answer = self.remote.hash_files([nas], stop_requested=stop_requested)[nas]
            if answer.sha256 is None:
                raise OSError(f"{path} is not readable on the NAS: {answer.error or 'missing'}")
            return answer.sha256
        if self._on_local_volume(path):
            return _hash_dest_file(path, stop_requested)
        raise OSError(f"{path} is on another network volume; it is not checked without that share")

    def twin_size(self, path: str) -> int:
        if self.remote.covers(path):
            nas = self.remote.nas_path(path)
            entry = self.remote.stat_paths([nas])[nas]
            if entry is None or entry.type != "f":
                raise FileNotFoundError(f"{path} is not on the NAS")
            return entry.size
        if self._on_local_volume(path):
            return os.path.getsize(path)
        raise OSError(f"{path} is on another network volume; it is not checked without that share")

    def same_file(self, source: str, dest: str) -> bool:
        # A NAS path is never the card file; containment under a source is
        # checked lexically by the caller.
        return os.path.normpath(source) == os.path.normpath(dest)

    def identity(self, path: str) -> list[int] | None:
        entry = self._entry(path)
        if entry is None or entry.type != "f":
            return None
        return [entry.size, entry.mtime_ns]

    def note(self, path: str, entry: RemoteEntry) -> None:
        """Record what a fresh listing said about ``path`` (after publishing)."""
        folder = os.path.normpath(os.path.dirname(path))
        if folder in self._listings:
            self._listings[folder][entry.name] = entry
            self._folded[folder][entry.name.casefold()] = entry


    def _on_local_volume(self, path: str) -> bool:
        """Whether ``path`` is on a local, non-network volume, decided from the mount table.

        The mount table is read once per run; it never touches a share.
        """
        from services.volumes import network_volume_roots, path_on_network_volume
        if self._network_roots is _UNREAD:
            self._network_roots = network_volume_roots()
        return not path_on_network_volume(path, self._network_roots)  # type: ignore[arg-type]


_UNREAD = object()
