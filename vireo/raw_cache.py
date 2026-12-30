"""Short-lived, read-only decode inputs for edits and exports on other volumes.

Only the decoder sees the temporary name. Source selection, metadata, masks
and the catalog always use the original. No cache hit without a fresh stat.
"""

import atexit
import contextlib
import contextvars
import logging
import os
import re
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from media_budget import MIB, raw_limit, shortage

log = logging.getLogger(__name__)
_root = contextvars.ContextVar("raw_cache_root", default=None)
_lock = threading.Lock()
_writers = [threading.Lock() for _ in range(64)]
_IDLE_SECONDS = 600
_timer = None


@dataclass
class _Copy:
    root: str
    size: int
    readers: int = 1
    last_use: float = 0
    path: Path | None = None
    identity: tuple | None = None


_copies: dict[tuple, _Copy] = {}


@contextlib.contextmanager
def cache_raw_reads(root):
    token = _root.set(root)
    try:
        yield
    finally:
        _root.reset(token)


def _identity(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _stat(path):
    """Stat that agrees with os.fstat on an open handle.

    On Windows a stat by name can be answered from the directory entry, whose
    size and timestamps lag behind the file just after a write, so identities
    taken by name and by handle disagree for a while. Ask an open handle there.
    """
    if os.name != "nt":
        return os.stat(path)
    with open(path, "rb") as handle:
        return os.fstat(handle.fileno())


def _discard(key, entry):
    if entry.path is not None:
        try:
            if entry.identity is not None and entry.path.exists() and (
                _identity(_stat(entry.path)) != entry.identity
            ):
                # A different file has replaced our private copy.
                _copies.pop(key, None)
                return
            entry.path.unlink(missing_ok=True)
        except OSError:
            log.warning("Could not release temporary RAW %s", entry.path, exc_info=True)
            return
    _copies.pop(key, None)


def release_idle(root=None, *, expired_only=False):
    """Never unlink a copy being written or decoded."""
    with _lock:
        for key, entry in list(_copies.items()):
            if entry.readers or (root and entry.root != os.path.abspath(root)):
                continue
            if not expired_only or time.monotonic() - entry.last_use >= _IDLE_SECONDS:
                _discard(key, entry)


atexit.register(release_idle)


def _expire():
    global _timer
    release_idle(expired_only=True)
    with _lock:
        _timer = None
        _schedule()


def _schedule():
    global _timer
    if _timer is None and _copies:
        _timer = threading.Timer(60, _expire)
        _timer.daemon = True
        _timer.start()


def sweep_abandoned(root):
    """At startup only, remove files from interrupted RAW decodes."""
    directory = Path(root) / "raw-cache"
    if not directory.is_dir() or directory.is_symlink():
        return
    try:
        for path in directory.iterdir():
            if re.fullmatch(r"vireo-[a-z0-9_]{8}\.tmp", path.name) and path.is_file():
                path.unlink(missing_ok=True)
    except OSError:
        log.warning("Could not clean temporary RAW files in %s", directory, exc_info=True)


def _reserve(key, root, size, limit):
    """Account for concurrent writers before doing any network I/O."""
    used = sum(e.size for e in _copies.values() if e.root == root)
    pending = sum(e.size for e in _copies.values() if e.identity is None)
    for old_key, entry in sorted(_copies.items(), key=lambda pair: pair[1].last_use):
        if used + size <= limit:
            break
        if entry.root == root and not entry.readers:
            _discard(old_key, entry)
            if old_key not in _copies:
                used -= entry.size
    if used + size > limit or shortage(root, pending + size):
        return None
    entry = _copies[key] = _Copy(root, size)
    return entry


def _fill(entry, source, identity):
    directory = Path(entry.root) / "raw-cache"
    directory.mkdir(mode=0o700, exist_ok=True)
    if directory.is_symlink():
        raise OSError("Temporary RAW directory is a symbolic link")
    with source.open("rb") as src, tempfile.NamedTemporaryFile(
        dir=directory, prefix="vireo-", suffix=".tmp", delete=False,
    ) as dst:
        entry.path = Path(dst.name)
        left = entry.size
        while left:
            chunk = src.read(min(MIB, left))
            if not chunk:
                raise OSError("Short RAW read")
            dst.write(chunk)
            left -= len(chunk)
        # Windows reports a different st_ctime for an open file than for its
        # path, so only the path's own reading can be held to that field.
        if _identity(os.fstat(src.fileno()))[:4] != identity[:4] or _identity(_stat(source)) != identity:
            raise OSError("RAW changed during copy")
    st = _stat(entry.path)
    if st.st_size != entry.size:
        raise OSError("Short RAW write")
    entry.identity = _identity(st)


def _other_volume(root, st):
    return st.st_dev != os.stat(root).st_dev


def _acquire(root, source):
    import config

    st = _stat(source)
    if not st.st_size or not _other_volume(root, st):
        return None
    limit = raw_limit(config.load())
    if st.st_size > limit:
        return None
    identity = _identity(st)
    key = (root, str(source.absolute()), identity)
    with _writers[hash(key) % len(_writers)]:
        # A concurrent reader can spend seconds filling this key.
        if _identity(_stat(source)) != identity:
            return None
        with _lock:
            entry = _copies.get(key)
            if entry:
                if entry.path and entry.path.is_file() and entry.identity == _identity(_stat(entry.path)) and (
                    entry.readers or time.monotonic() - entry.last_use < _IDLE_SECONDS
                ):
                    entry.readers += 1
                    return entry
                if entry.readers:
                    return None
                _discard(key, entry)
                if key in _copies:
                    return None
            entry = _reserve(key, root, st.st_size, limit)
        if entry is None:
            return None
        try:
            _fill(entry, source, identity)
            return entry
        finally:
            if entry.identity is None:
                with _lock:
                    entry.readers = 0
                    _discard(key, entry)


@contextlib.contextmanager
def decode_input(source):
    root = _root.get()
    entry = None
    if root:
        try:
            entry = _acquire(os.path.abspath(root), Path(source))
        except OSError:
            log.debug("Using the original RAW directly for %s", source, exc_info=True)
    try:
        yield entry.path if entry else source
    finally:
        if entry:
            with _lock:
                entry.readers -= 1
                entry.last_use = time.monotonic()
                _schedule()
