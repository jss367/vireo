"""Read-only folder inventories for saved SSH targets, independent of SMB.

A batch contains only the requested workspace folders. Paths are data on
stdin, never shell arguments. A failed or incomplete batch cannot establish
that any original is missing.
"""

from __future__ import annotations

import json
import logging
import os
import posixpath
import shlex
import subprocess
import threading
import time
from dataclasses import dataclass

import config
from image_loader import (
    _EXCLUDED_DIR_NAMES,
    _EXCLUDED_DIR_SUFFIXES,
    IMPORT_STAGE_MAGIC,
    IMPORT_STAGE_MARKER,
    IMPORT_STAGE_PREFIX,
)
from move.remote import resolve_ssh_bin, ssh_base_args
from proc import no_window_kwargs

log = logging.getLogger(__name__)

# Python 3.6+, as for SSH imports. Never descend through a symlink. For
# missing-original checks, even a link occupies its name, so an ambiguous
# link cannot cause a deletion suggestion.
_PROGRAM = r"""
import json, os, stat, sys
q = json.load(sys.stdin)
def excluded(name):
    key = name.lower()
    return key in q['bundles'] or key.endswith(tuple(q['suffixes'])) or name == '@eaDir'

def staging(path):
    if not os.path.basename(path).startswith(q['prefix']):
        return False
    marker = os.path.join(path, q['marker'])
    try:
        if not stat.S_ISREG(os.lstat(marker).st_mode):
            return False
        with open(marker, 'rb') as f:
            return f.read(len(q['magic'])) == q['magic'].encode()
    except FileNotFoundError:
        return False

def inventory(root):
    path = '/'
    for part in root.split('/'):
        if not part:
            continue
        path = os.path.join(path, part)
        if excluded(part) or not stat.S_ISDIR(os.lstat(path).st_mode) or staging(path):
            raise OSError('unavailable folder')
    # Build the prefix once per directory. Calling relpath on every file
    # can consume the entire timeout on a large library.
    pending = [(root, '')]
    folders = 0
    files = []
    while pending:
        path, prefix = pending.pop()
        folders += 1
        with os.scandir(path) as entries:
            for e in entries:
                if not q['recursive']:
                    files.append(e.name)
                elif e.is_dir(follow_symlinks=False):
                    if e.path not in q["exclude"] and not excluded(e.name) and not staging(e.path):
                        pending.append((e.path, prefix + e.name + '/'))
                elif e.is_file(follow_symlinks=False):
                    files.append(prefix + e.name)
    return [folders, files]

for root in q['roots']:
    try:
        result = inventory(root)
    except OSError as exc:
        result = {'error': str(exc)}
    print(json.dumps(result), flush=True)
print(json.dumps({'end': True}))
"""


@dataclass(frozen=True)
class Listing:
    folders: int
    files: list[str]


def _parse(output, roots, recursive):
    rows = [json.loads(line) for line in output.splitlines()]
    if len(rows) != len(roots) + 1 or rows[-1] != {"end": True}:
        raise ValueError("incomplete NAS inventory")
    result = {}
    for path, row in zip(roots, rows[:-1], strict=True):
        if isinstance(row, dict) and "error" in row:
            log.warning("NAS inventory skipped %s: %s", path, row["error"])
            result[path] = None
            continue
        if (not isinstance(row, list) or len(row) != 2 or type(row[0]) is not int
                or row[0] < 1 or not isinstance(row[1], list)):
            raise ValueError("invalid NAS inventory")
        names = []
        for name in row[1]:
            if not isinstance(name, str) or "\0" in name or any(
                0xD800 <= ord(char) <= 0xDFFF for char in name
            ):
                raise ValueError("invalid NAS filename")
            parts = name.split("/")
            if (not recursive and len(parts) != 1) or any(
                part in ("", ".", "..") or os.path.basename(part) != part for part in parts
            ):
                raise ValueError("invalid NAS path")
            names.append(os.path.join(*parts))
        result[path] = Listing(row[0], names)
    return result


def _read(target, roots, recursive, exclude):
    ssh = resolve_ssh_bin(config.load().get("ssh_bin"))
    if not ssh:
        raise OSError("OpenSSH is unavailable")
    # Background checks may only contact already trusted hosts. OpenSSH
    # takes the first value for each option, ahead of transfer defaults.
    argv = [ssh, "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=5",
            *ssh_base_args(target), "--", f"{target['user']}@{target['host']}",
            shlex.join(["python3", "-c", _PROGRAM])]
    request = dict(roots=list(roots.values()), recursive=recursive, exclude=exclude,
                   bundles=sorted(_EXCLUDED_DIR_NAMES), suffixes=_EXCLUDED_DIR_SUFFIXES,
                   prefix=IMPORT_STAGE_PREFIX, marker=IMPORT_STAGE_MARKER, magic=IMPORT_STAGE_MAGIC)
    # ConnectTimeout bounds SSH setup. A recursive batch must also walk and
    # return the entire tree, which can take tens of seconds on a busy NAS.
    reply = subprocess.run(argv, input=json.dumps(request).encode(), capture_output=True,
                           timeout=60 if recursive else 15, **no_window_kwargs())
    if reply.returncode:
        raise OSError(reply.stderr.decode(errors="replace").strip()[-300:] or "SSH failed")
    return _parse(reply.stdout, roots, recursive)


# A failed connection affects every folder on that target and both checks.
# Only failures are shared. A successful result belongs to one scan generation.
_lock = threading.Lock()
_retry_at = {}
BACKOFF_SECONDS = 300


def _batch(target, roots, recursive, manual, exclude, timed_out):
    key = tuple(target[k] for k in ("host", "port", "user", "ssh_key", "remote_path"))
    with _lock:
        if not manual and _retry_at.get(key, 0) > time.monotonic():
            return dict.fromkeys(roots)
    try:
        answer = _read(target, roots, recursive, exclude)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        if isinstance(exc, subprocess.TimeoutExpired):
            # TimeoutExpired includes the entire remote program in its message.
            log.warning("SSH inventory of %s timed out after %s seconds", target["name"], exc.timeout)
            if timed_out is not None:
                timed_out.extend(roots)
        else:
            log.warning("Could not check %s over SSH: %s", target["name"], exc)
        with _lock:
            _retry_at[key] = time.monotonic() + BACKOFF_SECONDS
        return dict.fromkeys(roots)
    # An unreadable subfolder is a valid answer from a reachable NAS.
    # Its siblings can still be checked on the next automatic pass.
    with _lock:
        _retry_at.pop(key, None)
    return answer


class Inventory:
    """Resolve catalog paths lexically, including when the mount does not exist."""

    def __init__(self):
        self.targets = [t for t in config.get_remote_targets()
                        if os.path.isabs(t["mount_path"]) and ".." not in t["remote_path"].split("/")]

    def _matches(self, path):
        if not os.path.isabs(path):
            return
        for index, target in enumerate(self.targets):
            mount = os.path.normpath(target["mount_path"])
            try:
                rel = os.path.relpath(path, mount)
            except ValueError:  # Different Windows drives.
                continue
            if rel == os.pardir or rel.startswith(os.pardir + os.sep):
                continue
            yield index, posixpath.normpath(posixpath.join(target["remote_path"], *rel.split(os.sep)))

    def covers(self, path):
        return next(self._matches(path), None) is not None

    def read(self, paths, *, recursive, manual, checkpoint, exclusions=None, timed_out=None):
        """Return only mapped folders. A None entry means coverage is unknown.

        If supplied, timed_out collects paths whose batch hit its deadline
        during this check, excluding paths skipped by connection backoff.
        """
        batches = {}
        results = {}
        for path in paths:
            matches = list(self._matches(path))
            if len(matches) == 1:
                index, remote = matches[0]
                batches.setdefault(index, {})[path] = remote
            elif matches:
                log.warning("Multiple SSH targets cover %s, skipping inventory", path)
                results[path] = None
        for index, batch in batches.items():
            checkpoint()
            exclude = [posixpath.join(remote, *os.path.relpath(child, path).split(os.sep))
                       for path, remote in batch.items() for child in (exclusions or {}).get(path, [])]
            results.update(_batch(self.targets[index], batch, recursive, manual, exclude, timed_out))
            checkpoint()
        return results
