"""Filesystem identity checks used before cataloging and destructive cleanup."""

import os
import threading
from concurrent.futures import Future, TimeoutError

_lock = threading.Lock()
_probes = {}


def catalog_folder_aliases(db):
    """Build a lexical lookup once for a scan, without probing every folder."""
    aliases = {}
    for row in db.local_folders.catalog_paths():
        aliases.setdefault(os.path.normpath(row["path"]).casefold(), []).append(row["path"])
    return aliases


def catalog_folder_path(db, path, *, aliases=None):
    """Normalize aliases and reuse the spelling of an existing catalog folder."""
    supplied = os.fspath(path)
    if aliases is None:
        # ``folders.path`` uses binary collation, so an exact match is the
        # stored spelling itself.
        if db.folders.id_by_path(supplied) is not None:
            return supplied
        aliases = catalog_folder_aliases(db)
    elif supplied in aliases.get(os.path.normpath(supplied).casefold(), ()):
        return supplied
    canonical = os.path.realpath(os.path.abspath(supplied))
    candidates = aliases.get(os.path.normpath(canonical).casefold(), ())
    for existing in candidates:
        try:
            if os.path.samefile(existing, canonical):
                return existing
        except OSError:
            if existing == canonical:
                return existing
    return canonical


def catalog_scan_root(db, path):
    """The catalog spelling ``scanner.scan`` uses for the scan root ``path``.

    Made absolute, then mapped by ``catalog_folder_path``: a case, symlink or
    separator alias of a cataloged folder becomes that folder's stored path.
    Code that later asks which folders a scan covered resolves the root here,
    so it matches the folder rows the scan wrote instead of the spelling the
    user typed.
    """
    return catalog_scan_roots(db, [path])[0]


def catalog_scan_roots(db, paths):
    """``catalog_scan_root`` for each of ``paths``, in order.

    Any code that looks up catalog rows by a folder the user supplied (a
    working-copy scope, a cache invalidation) maps the folder here first: a
    scan reached through a symlink, or a case alias of a cataloged folder,
    files its rows under the resolved or stored spelling, never the one the
    user picked. Paths already stored verbatim cost one indexed lookup; the
    alias table is built at most once, on the first path that is not.

    A supplied path that textually names, or symlinks into, a macOS
    other-app bundle is left unresolved: ``is_excluded_scan_path`` is the
    same ``lstat``/``readlink``-only guard that the request-boundary scan
    walkers use, so a symlink retargeted between the initial check and this
    deferred mapping does not trigger the macOS TCC prompt here. The
    catalog has no rows under such a bundle, so returning the supplied
    spelling is a safe no-op for callers.
    """
    from image_loader import is_excluded_scan_path

    aliases = None
    resolved = []
    for path in paths:
        supplied = os.path.abspath(os.fspath(path))
        if (
            db.folders.id_by_path(supplied) is None
            and not is_excluded_scan_path(supplied)
        ):
            if aliases is None:
                aliases = catalog_folder_aliases(db)
            supplied = catalog_folder_path(db, supplied, aliases=aliases)
        resolved.append(supplied)
    return resolved


def catalog_file_paths(db, paths):
    """The catalog spelling of each file in ``paths``: its folder mapped by
    ``catalog_scan_roots``, its filename kept. For looking up the photo rows
    a scan wrote for files the caller knows by another spelling.
    """
    paths = [os.path.abspath(os.fspath(p)) for p in paths]
    folders = list(dict.fromkeys(os.path.dirname(p) for p in paths))
    spelled = dict(zip(folders, catalog_scan_roots(db, folders), strict=True))
    return [
        os.path.join(spelled[os.path.dirname(p)], os.path.basename(p))
        for p in paths
    ]


def _same_file_snapshot(expected, actual):
    # On Windows ``st_ctime`` is not an inode-change time: it is either the
    # creation time (already implied by the file id ``samestat`` compares) or
    # the NTFS metadata-change time, which antivirus and indexers bump when
    # they restore a file's access time after reading it. Comparing it there
    # rejects untouched duplicates; the file id, size, mtime and the byte
    # comparison still catch a replacement.
    return (os.path.samestat(expected, actual)
            and expected.st_size == actual.st_size
            and expected.st_mtime_ns == actual.st_mtime_ns
            and (os.name == "nt" or expected.st_ctime_ns == actual.st_ctime_ns))


def _matching_contents(path, other, a, b):
    """Compare the files themselves and reject replacements during the read."""
    if a.st_size != b.st_size or os.path.samestat(a, b):
        return False
    with open(path, 'rb') as source, open(other, 'rb') as keeper:
        if not (_same_file_snapshot(a, os.fstat(source.fileno()))
                and _same_file_snapshot(b, os.fstat(keeper.fileno()))):
            return False
        remaining = a.st_size
        while remaining:
            size = min(remaining, 1024 * 1024)
            data = source.read(size)
            if len(data) != size or data != keeper.read(size):
                return False
            remaining -= size
        return (_same_file_snapshot(a, os.stat(path))
                and _same_file_snapshot(b, os.stat(other)))


def verified_duplicate_file(path, other, *, timeout=None, allow_missing_source=False):
    """Verify independent regular files with identical contents. Fail closed on errors.

    Network calls run in capped daemon probes. A wedged mount must neither
    hang a request nor accumulate an unbounded number of worker threads.
    ``allow_missing_source`` permits an absent source with an existing winner
    to proceed to a separate bounded missing-file check. It does not prove
    that the source's catalog row can be removed.
    """
    def check():
        import stat

        try:
            b = os.stat(other)
            if not stat.S_ISREG(b.st_mode):
                return False
            try:
                a = os.stat(path)
            except FileNotFoundError:
                return allow_missing_source
            return stat.S_ISREG(a.st_mode) and _matching_contents(path, other, a, b)
        except OSError:
            return False

    if timeout is None:
        return check()
    key = (path, other, allow_missing_source)
    with _lock:
        future = _probes.get(key)
        if future is None:
            if len(_probes) >= 4:
                return False
            future = Future()
            _probes[key] = future

            def worker():
                try:
                    future.set_result(check())
                except BaseException as exc:
                    # broad: delivered to the waiting caller through the future.
                    future.set_exception(exc)
                finally:
                    with _lock:
                        _probes.pop(key, None)

            threading.Thread(target=worker, daemon=True).start()
    try:
        return future.result(timeout=timeout)
    except (TimeoutError, OSError):
        return False
