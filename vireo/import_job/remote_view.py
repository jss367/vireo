"""The NAS side of a remote-target import, read and written over SSH only.

A remote-target import copies with rsync over SSH, and every other look
at the destination goes through ``RemoteDestination`` too: listing a
folder, hashing files, creating folders, staging a batch and publishing
it under final names. Nothing here touches the SMB mount, so an import
keeps working when the share is stale or unmounted.

Each call runs one ``ssh`` command. The command runs a small Python
program on the NAS (``_REMOTE_PROGRAM``) that reads its requests as JSON
lines on stdin and answers with JSON lines on stdout, ending with an
``{"end": true}`` line. JSON keeps any file name intact, including names
with tabs, newlines, leading dashes or bytes that are not UTF-8
(``surrogateescape`` on both ends). A reply without the end line is an
error, never a short answer, so a dropped connection can never read as
"this name is free".

Failures fall in three classes because each leads somewhere else:

- ``DestinationUnavailable``: the connection failed, timed out, or went
  quiet for longer than the call's idle deadline. Retrying later can fix
  it.
- A per-path result (missing, not a regular file, permission denied) is
  part of the answer, and the caller treats it as it treats the same
  answer from a local disk.
- ``RemoteToolError``: the NAS lacks ``python3``, rejected the login or
  the host key, or answered something unparseable. Waiting cannot fix
  it, so the import stops with the message.

Paths: the catalog spells a remote photo as ``mount_path/<sub>/<name>``,
the NAS as ``remote_path/<sub>/<name>``. ``nas_path`` and
``catalog_path`` translate between the two without touching either.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import logging
import ntpath
import os
import posixpath
import secrets
import shlex
import stat
import subprocess
import threading
import time
from dataclasses import dataclass, field
from typing import IO, TYPE_CHECKING, Any, cast

from image_loader import IMPORT_STAGE_MAGIC, IMPORT_STAGE_MARKER, IMPORT_STAGE_PREFIX
from import_job.copy_verify import DestReadCancelled
from proc import no_window_kwargs

if TYPE_CHECKING:
    from collections.abc import Callable, Container, Iterable, Mapping

log = logging.getLogger(__name__)

STAGE_PREFIX = IMPORT_STAGE_PREFIX
"""Name prefix of a batch's staging folder inside its destination folder."""

STAGE_MARKER = IMPORT_STAGE_MARKER
"""File inside a staging folder holding the token of the job that owns it.

Scanner discovery and the new-images walk skip a folder named with
``STAGE_PREFIX`` only when this marker is a regular file whose contents
start with ``STAGE_MARKER_MAGIC``, so a user folder that merely shares
the prefix stays visible.
"""

STAGE_MARKER_MAGIC = IMPORT_STAGE_MAGIC

SMB_TIME_UNIT_NS = 100
"""SMB carries file times in 100 ns units.

A catalog row's ``file_mtime`` must equal what ``os.stat`` through the
share reports later, so NAS times are truncated to this unit first.
"""

_CONNECT_ERRORS = (
    "connection timed out", "connection refused", "connection reset",
    "network is unreachable", "no route to host", "broken pipe",
    "could not resolve hostname", "operation timed out",
    "connection closed", "kex_exchange_identification",
)
_ACCESS_ERRORS = (
    "permission denied (publickey", "host key verification failed",
    "remote host identification has changed", "too many authentication failures",
)

# The program ``python3 -c`` runs on the NAS. Python 3.6 or later
# (DSM 7 ships 3.8). One operation per call; requests are JSON lines on
# stdin, answers JSON lines on stdout, flushed per line so the caller's
# idle deadline restarts while a long hash makes progress.
_REMOTE_PROGRAM = r'''
import base64, errno, hashlib, json, os, shutil, stat, sys
def dec(s):
    return os.fsencode(s)
def enc(b):
    return os.fsdecode(b)
def out(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
def err(e):
    return {"error": type(e).__name__, "errno": getattr(e, "errno", None), "detail": str(e)}
def kind(m):
    if stat.S_ISREG(m): return "f"
    if stat.S_ISDIR(m): return "d"
    if stat.S_ISLNK(m): return "l"
    return "o"
def entry(name, st):
    return {"name": name, "type": kind(st.st_mode), "size": st.st_size, "mtime_ns": st.st_mtime_ns,
            "inode": st.st_ino, "ctime_ns": st.st_ctime_ns}
def requests():
    for line in sys.stdin:
        line = line.strip()
        if line:
            yield json.loads(line)
def digest(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(1048576)
            if not b: break
            h.update(b)
    return h.hexdigest()
def identity(p):
    # The change time shows an edit that put the size and modification time back.
    st = os.lstat(p)
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns
def build(source, target, pieces):
    with open(source, "rb") as old, open(target, "xb") as new:
        for piece in pieces:
            if isinstance(piece, str):
                new.write(base64.b64decode(piece))
                continue
            old.seek(piece[0])
            left = piece[1]
            while left:
                b = old.read(min(left, 1048576))
                if not b: raise EOFError("the original is shorter than expected")
                new.write(b)
                left -= len(b)
        new.flush()
        os.fsync(new.fileno())
def holds(p, sha):
    return os.path.lexists(p) and stat.S_ISREG(os.lstat(p).st_mode) and digest(p) == sha
def lock_folder(path):
    # A call whose connection dropped can still be running when it is
    # repeated. The repeat waits here, so the two never act on a photo
    # together. The lock goes when the file is closed or the process ends.
    import fcntl
    fd = os.open(os.path.dirname(path), os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
    except OSError:
        os.close(fd)
        raise
    return fd
def back_up(path, backup, before):
    try:
        os.link(path, backup)
        return
    except OSError as e:
        if e.errno not in (errno.EPERM, errno.EOPNOTSUPP, errno.ENOSYS, errno.EMLINK): raise
    # No hard links here. Opening with "x" cannot replace another backup, and
    # the photo keeps its own name throughout.
    with open(path, "rb") as old, open(backup, "xb") as new:
        try:
            shutil.copyfileobj(old, new, 1048576)
            new.flush()
            os.fsync(new.fileno())
        except OSError:
            # If the photo was replaced meanwhile, this copy may be the only
            # original left.
            if identity(path) == before: os.unlink(backup)
            raise
    shutil.copystat(path, backup)
def swap(path, backup, temp, kept, before, sha):
    if not kept:
        back_up(path, backup, before)
        # A new link moves the photo's change time. The backup is then the
        # photo itself, so its digest below vouches for both.
        if os.path.samefile(path, backup): before = identity(path)
    verified = False
    saved = identity(backup)
    try:
        # Another program may have changed either file since it was checked.
        # Look at both last: reading the backup takes as long as a save.
        verified = digest(backup) == sha
        if not verified or (identity(path), identity(backup)) != (before, saved): raise ValueError()
        os.replace(temp, path)
    except (OSError, ValueError):
        # Remove only the backup made here, and only while the photo's name still holds the same bytes.
        if not kept and os.path.lexists(path) and os.path.lexists(backup) and (
                os.path.samefile(path, backup)
                or (verified and (identity(path), identity(backup)) == (before, saved))):
            os.unlink(backup)
        raise
def rewrite(path, backup, temp, req):
    st = os.lstat(path)
    if not stat.S_ISREG(st.st_mode): return "not_regular"
    before = identity(path)
    kept = os.path.lexists(backup)
    if kept and not (req["resume"] and holds(backup, req["before"])): return "backup_exists"
    if digest(path) != req["before"]: return "changed"
    build(path, temp, req["pieces"])
    if digest(temp) != req["after"]: return "mismatch"
    new = os.lstat(temp)
    # Setting a mode the folder already gave would drop a Synology ACL.
    if new.st_mode != st.st_mode: os.chmod(temp, stat.S_IMODE(st.st_mode))
    if (new.st_uid, new.st_gid) != (st.st_uid, st.st_gid):
        try:
            os.chown(temp, st.st_uid, st.st_gid)
        except OSError:
            pass
    if identity(path) != before: return "changed"
    try:
        swap(path, backup, temp, kept, before, req["before"])
    except ValueError:
        return "changed"
    return "rewritten"
def rewritten(path, backup, req):
    if not (os.path.lexists(path) and os.path.lexists(backup)): return False
    seen = identity(path), identity(backup)
    if not holds(path, req["after"]) or not holds(backup, req["before"]): return False
    # Either file may have been replaced while the two were being read.
    return (identity(path), identity(backup)) == seen
def drop_backup(req):
    path, backup = dec(req["path"]), dec(req["backup"])
    if not os.path.lexists(backup): return "backup is missing"
    if not rewritten(path, backup, req): return "changed"
    os.unlink(backup)
    return "removed"
op = sys.argv[1]
if op == "list":
    d = dec(sys.argv[2])
    try:
        names = os.listdir(d)
    except FileNotFoundError:
        out({"missing": True})
        names = None
    except OSError as e:
        out(err(e))
        names = None
    for n in names or ():
        try:
            out(entry(enc(n), os.lstat(os.path.join(d, n))))
        except FileNotFoundError:
            pass
        except OSError as e:
            r = err(e); r["name"] = enc(n); out(r)
elif op == "stat":
    for req in requests():
        try:
            r = entry(req["path"], os.lstat(dec(req["path"])))
        except FileNotFoundError:
            r = {"missing": True}
        except OSError as e:
            r = err(e)
        r["path"] = req["path"]; out(r)
elif op == "hash":
    for req in requests():
        p = dec(req["path"])
        r = {"path": req["path"]}
        try:
            st = os.lstat(p)
            if not stat.S_ISREG(st.st_mode):
                r["type"] = kind(st.st_mode)
            else:
                h = hashlib.sha256()
                with open(p, "rb") as f:
                    while True:
                        b = f.read(1048576)
                        if not b: break
                        h.update(b)
                r.update(entry(req["path"], st)); r["sha256"] = h.hexdigest()
        except FileNotFoundError:
            r["missing"] = True
        except OSError as e:
            r.update(err(e))
        out(r)
elif op == "mkdir":
    try:
        os.makedirs(dec(sys.argv[2]), exist_ok=True)
        out({"ok": True})
    except OSError as e:
        out(err(e))
elif op == "stage":
    d, token, magic = dec(sys.argv[2]), sys.argv[3], sys.argv[4]
    marker = os.path.join(d, b".vireo-stage")
    try:
        os.mkdir(d)
        with open(marker, "x") as f:
            f.write(magic + token + "\n")
        out({"stage": "created"})
    except FileExistsError:
        try:
            st = os.lstat(d)
            with open(marker) as f:
                owned = stat.S_ISDIR(st.st_mode) and f.read() == magic + token + "\n"
        except OSError:
            owned = False
        out({"stage": "reused" if owned else "foreign"})
    except OSError as e:
        out(err(e))
elif op == "publish":
    for req in requests():
        s, t = dec(req["staged"]), dec(req["final"])
        r = {"final": req["final"]}
        try:
            if not stat.S_ISREG(os.lstat(s).st_mode):
                r["result"] = "not_regular"
            else:
                os.link(s, t)
                r["result"] = "published"
                os.unlink(s)
        except FileExistsError:
            r["result"] = "exists"
        except FileNotFoundError:
            r["result"] = "staged_missing"
        except OSError as e:
            r.update(err(e)); r["result"] = "error"
        out(r)
elif op == "rewrite":
    for req in requests():
        path, r = dec(req["path"]), {"path": req["path"]}
        backup, temp = dec(req["backup"]), os.path.join(os.path.dirname(path), dec(req["temp"]))
        lock = None
        try:
            lock = lock_folder(path)
            try:
                r["result"] = rewrite(path, backup, temp, req)
            except OSError:
                if not req["resume"]: raise
                r["result"] = "missing"
            # The call being repeated may have finished, even just now.
            if r["result"] != "rewritten" and req["resume"] and rewritten(path, backup, req):
                r["result"] = "rewritten"
            if r["result"] == "rewritten":
                r.update(entry(req["path"], os.lstat(path)))
                r["backup"] = entry(req["backup"], os.lstat(backup))
        except FileExistsError:
            r["result"] = "backup_exists"
        except FileNotFoundError:
            r["result"] = "missing"
        except (OSError, EOFError) as e:
            r.update(err(e)); r["result"] = "error"
        finally:
            try:
                os.unlink(temp)
            except OSError:
                pass
            if lock is not None: os.close(lock)
        out(r)
elif op == "drop_backup":
    for req in requests():
        r, lock = {"path": req["path"]}, None
        try:
            lock = lock_folder(dec(req["path"]))
            r["result"] = drop_backup(req)
        except OSError as e:
            r.update(err(e)); r["result"] = "error"
        finally:
            if lock is not None: os.close(lock)
        out(r)
elif op == "unlink":
    for req in requests():
        try:
            os.unlink(dec(req["path"])); r = {"ok": True}
        except FileNotFoundError:
            r = {"missing": True}
        except OSError as e:
            r = err(e)
        r["path"] = req["path"]; out(r)
elif op == "unstage":
    d = dec(sys.argv[2])
    try:
        try:
            os.rmdir(os.path.join(d, b".rsync-partial"))
        except OSError:
            pass
        left = [enc(n) for n in os.listdir(d) if n != b".vireo-stage"]
        if not left:
            os.unlink(os.path.join(d, b".vireo-stage"))
            os.rmdir(d)
        out({"left": left})
    except FileNotFoundError:
        out({"left": []})
    except OSError as e:
        out(err(e))
elif op == "cat":
    sys.stdout.flush()
    with open(dec(sys.argv[2]), "rb") as f:
        while True:
            b = f.read(1048576)
            if not b: break
            sys.stdout.buffer.write(b)
    sys.stdout.buffer.flush()
    sys.exit(0)
else:
    sys.stderr.write("unknown operation " + op + "\n"); sys.exit(3)
out({"end": True})
'''

_REWRITE_REFUSALS = {
    "backup_exists": "a file ending in _original is already beside it. Review it before retrying",
    "changed": "the file changed after it was read. Rescan it before retrying",
    "mismatch": "the new file did not match the verified one",
    "missing": "the file is no longer there",
    "not_regular": "it is not a regular file",
}


class DestinationUnavailable(OSError):
    """The NAS could not be reached, or stopped answering mid-call.

    Subclasses OSError so a caller with no special handling treats it like
    an unreadable destination file: the file is never assumed absent.
    """


class RemoteToolError(RuntimeError):
    """The NAS answered in a way no retry can fix.

    Raised when ``python3`` is missing, the login or host key is refused,
    or a reply cannot be parsed. The import stops with this message.
    """


@dataclass(frozen=True)
class RemoteEntry:
    """One directory entry as ``lstat`` on the NAS reports it."""

    name: str
    type: str
    """``f`` regular file, ``d`` directory, ``l`` symlink, ``o`` anything else."""
    size: int
    mtime_ns: int
    inode: int = field(default=0, compare=False)
    ctime_ns: int = field(default=0, compare=False)
    """With ``inode``, shows an edit that kept the size and modification time."""

    @classmethod
    def from_answer(cls, name: str, answer: dict[str, Any]) -> RemoteEntry:
        return cls(name, answer["type"], int(answer["size"]), int(answer["mtime_ns"]),
                   int(answer["inode"]), int(answer["ctime_ns"]))

    @property
    def unchanged_key(self) -> tuple[object, ...]:
        return self.type, self.size, self.mtime_ns, self.inode, self.ctime_ns


@dataclass(frozen=True)
class RemoteHash:
    """The NAS's answer for one path of a ``hash_files`` call."""

    path: str
    sha256: str | None
    """The digest, or None when the path is missing, not a regular file, or unreadable."""
    size: int | None = None
    mtime_ns: int | None = None
    missing: bool = False
    error: str | None = None


@dataclass(frozen=True)
class PublishResult:
    """The NAS's answer for one staged file of a ``publish`` call."""

    final: str
    result: str
    """``published``, ``exists``, ``staged_missing``, ``not_regular`` or ``error``."""
    detail: str = ""


def classify_ssh_failure(returncode: int, stderr: str) -> type[OSError] | type[RemoteToolError]:
    """Which failure class an ssh exit belongs to.

    ssh exits 255 when the session itself failed: a connection problem
    is temporary, a refused key or host key is not. 127 means the remote
    shell found no ``python3``.
    """
    low = stderr.lower()
    if any(text in low for text in _ACCESS_ERRORS):
        return RemoteToolError
    if returncode == 127 or "python3: not found" in low or "command not found" in low:
        return RemoteToolError
    if returncode == 255 or any(text in low for text in _CONNECT_ERRORS):
        return DestinationUnavailable
    return RemoteToolError


def smb_mtime(mtime_ns: int, unit_ns: int = SMB_TIME_UNIT_NS) -> float:
    """The ``st_mtime`` float ``os.stat`` through the share returns for ``mtime_ns``.

    Truncates to the share's time unit, then converts with the same
    arithmetic CPython uses for ``st_mtime`` (seconds plus nanoseconds
    times 1e-9), so a later incremental scan's exact float comparison
    accepts the row.
    """
    ns = mtime_ns - (mtime_ns % unit_ns) if unit_ns > 1 else mtime_ns
    seconds, nanos = divmod(ns, 1_000_000_000)
    return seconds + nanos * 1e-9


class RemoteDestination:
    """The destination of one remote-target import, reached over SSH.

    ``remote`` is the ``build_remote_move_spec`` dict without a subpath
    folded in (host, user, port, ssh_key, ssh_bin). ``remote_root`` and
    ``mount_root`` are the target's configured ``remote_path`` and
    ``mount_path``: the pair every catalog path under the target maps
    through, including twins and carried photos in sibling subpaths.
    """

    def __init__(
        self, remote: Mapping[str, Any], *, remote_root: str, mount_root: str,
        time_unit_ns: int = SMB_TIME_UNIT_NS, idle_timeout: float = 120.0,
    ) -> None:
        self._remote = dict(remote)
        self.remote_root = posixpath.normpath(remote_root)
        self.mount_root = os.path.normpath(mount_root) if mount_root else ""
        self.time_unit_ns = time_unit_ns
        self.idle_timeout = idle_timeout

    # -- paths ---------------------------------------------------------

    def covers(self, catalog_path: str) -> bool:
        """True when ``catalog_path`` lies under the target's mount path (lexically)."""
        if not self.mount_root:
            return False
        p = os.path.normpath(catalog_path)
        return p == self.mount_root or p.startswith(self.mount_root.rstrip(os.sep) + os.sep)

    def nas_path(self, catalog_path: str) -> str:
        """The NAS path of a catalog path under the mount. Raises ValueError otherwise."""
        if not self.covers(catalog_path):
            raise ValueError(f"{catalog_path} is not under {self.mount_root}")
        rel = os.path.relpath(os.path.normpath(catalog_path), self.mount_root)
        if rel == ".":
            return self.remote_root
        parts = rel.split(os.sep)
        if os.sep != "/":
            parts = [p for chunk in parts for p in chunk.split(ntpath.altsep or "/")]
        return posixpath.join(self.remote_root, *parts)

    def catalog_path(self, nas_path: str) -> str:
        """The catalog path of a NAS path under the remote root."""
        rel = posixpath.relpath(posixpath.normpath(nas_path), self.remote_root)
        if rel == ".":
            return self.mount_root
        if rel.startswith(".."):
            raise ValueError(f"{nas_path} is not under {self.remote_root}")
        return os.path.join(self.mount_root, *rel.split("/"))

    def catalog_mtime(self, mtime_ns: int) -> float:
        """The ``file_mtime`` a mount scan would store for a NAS ``mtime_ns``."""
        return smb_mtime(mtime_ns, self.time_unit_ns)

    # -- operations ----------------------------------------------------

    def list_dir(self, folder: str) -> dict[str, RemoteEntry] | None:
        """The immediate entries of NAS ``folder`` by exact name; None if it does not exist."""
        records = self._call("list", [folder])
        if records and records[0].get("missing"):
            return None
        entries: dict[str, RemoteEntry] = {}
        for r in records:
            if "error" in r and "name" not in r:
                raise DestinationUnavailable(f"could not list {folder}: {r.get('detail')}")
            if "name" not in r:
                continue
            if "error" in r:
                # An entry that cannot be inspected still occupies its name.
                entries[r["name"]] = RemoteEntry(r["name"], "o", 0, 0)
                continue
            entries[r["name"]] = RemoteEntry.from_answer(r["name"], r)
        return entries

    def stat_paths(self, paths: Iterable[str]) -> dict[str, RemoteEntry | None]:
        """``lstat`` of each NAS path; None for a missing one."""
        paths = list(paths)
        if not paths:
            return {}
        out: dict[str, RemoteEntry | None] = {}
        for r in self._call("stat", [], [{"path": p} for p in paths]):
            if r.get("missing"):
                out[r["path"]] = None
            elif "error" in r:
                out[r["path"]] = RemoteEntry(posixpath.basename(r["path"]), "o", 0, 0)
            else:
                out[r["path"]] = RemoteEntry.from_answer(r["name"], r)
        self._require_all(paths, out, "stat")
        return out

    def hash_files(
        self, paths: Iterable[str], *, stop_requested: Callable[[], bool] | None = None,
    ) -> dict[str, RemoteHash]:
        """sha256 of each NAS path, computed on the NAS.

        Every requested path comes back with a digest or the reason it has
        none. The idle deadline restarts whenever a digest arrives, so a
        long healthy hash never trips it.
        """
        paths = list(dict.fromkeys(paths))
        if not paths:
            return {}
        out: dict[str, RemoteHash] = {}
        for r in self._call("hash", [], [{"path": p} for p in paths], stop_requested=stop_requested):
            p = r["path"]
            if r.get("missing"):
                out[p] = RemoteHash(p, None, missing=True)
            elif "error" in r:
                out[p] = RemoteHash(p, None, error=r.get("detail") or r["error"])
            elif "sha256" not in r:
                out[p] = RemoteHash(p, None, error=f"not a regular file ({r.get('type')})")
            else:
                out[p] = RemoteHash(p, r["sha256"], size=int(r["size"]), mtime_ns=int(r["mtime_ns"]))
        self._require_all(paths, out, "hash")
        return out

    def mkdir_p(self, folder: str) -> None:
        """Create NAS ``folder`` and its parents. Raises OSError on a refusal."""
        records = self._call("mkdir", [folder])
        if not records or "error" in records[0]:
            detail = records[0].get("detail") if records else "no answer"
            raise OSError(f"could not create {folder} on the NAS: {detail}")

    def open_stage(self, folder: str, token: str) -> str | None:
        """Create or reopen the staging folder owned by ``token`` inside ``folder``.

        Returns its NAS path, or None when something else occupies that
        name (a user folder, a symlink, another job's stage); the caller
        then allocates a fresh token.
        """
        stage = posixpath.join(folder, STAGE_PREFIX + token)
        records = self._call("stage", [stage, token, STAGE_MARKER_MAGIC])
        if not records or "error" in records[0]:
            detail = records[0].get("detail") if records else "no answer"
            raise OSError(f"could not create staging folder {stage}: {detail}")
        return stage if records[0]["stage"] in ("created", "reused") else None

    def publish(self, pairs: Iterable[tuple[str, str]]) -> dict[str, PublishResult]:
        """Hard-link each staged file to its final name without replacing anything.

        ``link(2)`` refuses an existing name of any type (file, directory,
        symlink), so a file that appeared at the final name is never
        replaced and no entry is created inside a directory there. The
        staged name is removed only after its link succeeded.
        """
        pairs = list(pairs)
        if not pairs:
            return {}
        out: dict[str, PublishResult] = {}
        for r in self._call("publish", [], [{"staged": s, "final": f} for s, f in pairs]):
            out[r["final"]] = PublishResult(r["final"], r["result"], r.get("detail") or "")
        self._require_all([f for _s, f in pairs], out, "publish")
        return out

    def rewrite(
        self, path: str, backup: str, pieces: Iterable[tuple[int, int] | bytes],
        *, before: str, after: str, resume: bool = False,
    ) -> tuple[RemoteEntry, RemoteEntry]:
        """Replace the NAS file ``path`` with one built from its own bytes.

        ``pieces`` come from ``file_delta.describe_changes``. The NAS builds
        the new file beside the old one and refuses to go on unless the old
        file's sha256 is ``before`` and the new one's is ``after``. It then
        gives the old file the second name ``backup`` (or copies it there on
        a filesystem without hard links) and renames the new file into place,
        so ``path`` names a complete file at every moment and no existing
        ``backup`` is replaced. If another program saves the photo meanwhile,
        its version stays and the original stays in ``backup``.

        Pass ``resume`` only to repeat a call whose answer was lost: a backup
        holding ``before`` is then that call's own, and work it finished is
        reported as done. If that call is still running, this one waits for it. Returns what the NAS lists for the new file and the
        backup. Raises OSError when nothing was replaced.
        """
        request = {
            "path": path, "backup": backup, "temp": f".vireo-rewrite-{secrets.token_hex(8)}.tmp",
            "before": before, "after": after, "resume": resume,
            "pieces": [base64.b64encode(p).decode("ascii") if isinstance(p, bytes) else list(p) for p in pieces],
        }
        records = self._call("rewrite", [], [request])
        self._require_all([path], {r.get("path") for r in records}, "rewrite")
        answer = records[0]
        if answer["result"] != "rewritten":
            reason = _REWRITE_REFUSALS.get(answer["result"]) or answer.get("detail") or answer["result"]
            raise OSError(f"The NAS did not replace {path}: {reason}")
        return RemoteEntry.from_answer(path, answer), RemoteEntry.from_answer(backup, answer["backup"])

    def remove_backup(self, path: str, backup: str, *, before: str, after: str) -> None:
        """Remove ``backup`` while it still holds ``before`` and ``path`` holds ``after``.

        The NAS reads both files again in the same call, because sizes and
        times do not show every change. Raises OSError unless it was removed.
        """
        records = self._call("drop_backup", [], [
            {"path": path, "backup": backup, "before": before, "after": after}])
        self._require_all([path], {r.get("path") for r in records}, "drop_backup")
        result = records[0]["result"]
        if result == "changed":
            raise OSError(f"Files changed after verification for {path}. Kept {backup}")
        if result != "removed":
            raise OSError(f"The NAS did not remove {backup}: {records[0].get('detail') or result}")

    def unlink(self, paths: Iterable[str]) -> None:
        """Remove NAS files (staged copies only). Missing files are fine."""
        paths = list(paths)
        if paths:
            self._call("unlink", [], [{"path": p} for p in paths])

    def close_stage(self, stage: str) -> list[str]:
        """Remove ``stage`` if it holds nothing but its marker; return what it still holds."""
        records = self._call("unstage", [stage])
        if not records or "error" in records[0]:
            detail = records[0].get("detail") if records else "no answer"
            raise OSError(f"could not inspect staging folder {stage}: {detail}")
        return list(records[0]["left"])

    def fetch(self, nas_path: str, local_path: str) -> None:
        """Copy one NAS file to ``local_path`` (a private temporary file)."""
        argv = self._argv("cat", [nas_path])
        with open(local_path, "wb") as out:
            try:
                proc = subprocess.run(argv, stdout=out, stderr=subprocess.PIPE,
                                      timeout=max(self.idle_timeout, 600), check=False,
                                      **no_window_kwargs())
            except subprocess.TimeoutExpired as exc:
                raise DestinationUnavailable(f"fetching {nas_path} timed out") from exc
            except OSError as exc:
                raise DestinationUnavailable(f"could not run ssh: {exc}") from exc
        if proc.returncode != 0:
            stderr = proc.stderr.decode("utf-8", "replace")
            if proc.returncode == 1 and "FileNotFoundError" in stderr:
                raise FileNotFoundError(f"{nas_path} is not on the NAS")
            raise classify_ssh_failure(proc.returncode, stderr)(
                f"could not fetch {nas_path}: {stderr.strip()[-300:]}")

    def self_test(self) -> None:
        """Prove the NAS can do what an import asks before the first copy.

        Creates an awkward file name in a private folder under the
        remote root, lists and hashes it, checks that ``publish`` refuses
        an existing file, a directory and a symlink to a directory, and
        removes everything. Raises ``RemoteToolError`` when an answer is
        wrong and ``DestinationUnavailable`` when the NAS cannot be
        reached.
        """
        token = "selftest-" + secrets.token_hex(6)
        stage = self.open_stage(self.remote_root, token)
        if stage is None:
            raise RemoteToolError(f"could not create a test folder in {self.remote_root}")
        try:
            self._self_test_body(stage, posixpath.join(stage, "-a b\tcé.txt"))
        finally:
            self._remove_tree_quietly(stage)

    # -- internals -----------------------------------------------------

    def _self_test_body(self, stage: str, path: str) -> None:
        """Run the self-test's checks inside the private ``stage`` folder."""
        cmd = (f"printf vireo > {shlex.quote(path)} && mkdir {shlex.quote(stage + '/dir')}"
               f" && ln -s dir {shlex.quote(stage + '/link')}"
               f" && printf x > {shlex.quote(stage + '/file')}"
               f" && printf y > {shlex.quote(stage + '/staged')}")
        self._shell(cmd)
        listing = self.list_dir(stage) or {}
        if posixpath.basename(path) not in listing:
            raise RemoteToolError("the NAS listing lost a file name with spaces, tabs or accents")
        if self.hash_files([path])[path].sha256 != hashlib.sha256(b"vireo").hexdigest():
            raise RemoteToolError("the NAS computed a wrong sha256 for a test file")
        staged = posixpath.join(stage, "staged")
        results = self.publish([(staged, posixpath.join(stage, n)) for n in ("file", "dir", "link")])
        if any(r.result != "exists" for r in results.values()):
            raise RemoteToolError("publishing on the NAS replaced or linked into an existing name")
        after = self.list_dir(stage) or {}
        if "staged" not in after or after["dir"].type != "d":
            raise RemoteToolError("publishing on the NAS changed a refused staged file or directory")

    def _remove_tree_quietly(self, stage: str) -> None:
        """Best-effort removal of the self-test folder; a failure is only logged."""
        try:
            self._shell(f"rm -rf -- {shlex.quote(stage)}")
        except (OSError, RemoteToolError):
            log.warning("Could not remove the NAS self-test folder %s", stage, exc_info=True)

    def _shell(self, command: str) -> None:
        """Run a plain shell command on the NAS (self-test setup only)."""
        argv = self._ssh_prefix() + [command]
        try:
            proc = subprocess.run(argv, capture_output=True, text=True, timeout=60,
                                  check=False, **no_window_kwargs())
        except subprocess.TimeoutExpired as exc:
            raise DestinationUnavailable("the NAS did not answer within 60 s") from exc
        except OSError as exc:
            raise DestinationUnavailable(f"could not run ssh: {exc}") from exc
        if proc.returncode != 0:
            raise classify_ssh_failure(proc.returncode, proc.stderr)(proc.stderr.strip()[-300:])

    def _ssh_prefix(self) -> list[str]:
        """``ssh <options> user@host``, from the same helpers rsync's ``-e`` uses."""
        from move import remote as move_remote
        remote = self._remote
        return ([move_remote._ssh_command(remote)] + move_remote.ssh_base_args(remote)
                + _connection_reuse_args(remote.get("host_key_alias") or "") + [move_remote._ssh_target(remote)])

    def _argv(self, op: str, args: list[str]) -> list[str]:
        """The ssh argv that runs ``_REMOTE_PROGRAM`` for ``op``."""
        remote_cmd = shlex.join(["python3", "-c", _REMOTE_PROGRAM, op, *args])
        return self._ssh_prefix() + [remote_cmd]

    def _call(
        self, op: str, args: list[str], requests: list[dict[str, Any]] | None = None, *,
        stop_requested: Callable[[], bool] | None = None,
    ) -> list[dict[str, Any]]:
        """Run one operation and return its answer lines (without the end line)."""
        payload = "".join(json.dumps(r) + "\n" for r in requests or ())
        lines, returncode, stderr = self._run(self._argv(op, args), payload, stop_requested)
        if returncode != 0:
            raise classify_ssh_failure(returncode, stderr)(
                f"NAS {op} failed (exit {returncode}): {stderr.strip()[-300:]}")
        records: list[dict[str, Any]] = []
        for line in lines:
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as exc:
                raise RemoteToolError(f"unreadable answer from the NAS ({op}): {line[:200]!r}") from exc
        if not records or records[-1] != {"end": True}:
            raise DestinationUnavailable(f"the NAS answer to {op} was cut off")
        return records[:-1]

    def _run(
        self, argv: list[str], payload: str, stop_requested: Callable[[], bool] | None,
    ) -> tuple[list[str], int, str]:
        """Run ``argv``, feed ``payload``, and collect stdout lines under the idle deadline."""
        try:
            proc = cast(
                "subprocess.Popen[bytes]",
                subprocess.Popen(
                    argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    **no_window_kwargs()),
            )
        except OSError as exc:
            raise DestinationUnavailable(f"could not run ssh: {exc}") from exc
        try:
            return self._pump(proc, payload, stop_requested)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None and not stream.closed:
                    stream.close()

    def _pump(
        self, proc: subprocess.Popen[bytes], payload: str,
        stop_requested: Callable[[], bool] | None,
    ) -> tuple[list[str], int, str]:
        """Write the requests and read the answer until EOF, a stop, or the idle deadline.

        The pipes are used on threads, not with ``selectors``: on Windows
        ``select()`` takes only sockets, never subprocess pipes.
        """
        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
        out_buf, err_buf = bytearray(), bytearray()
        last = [time.monotonic()]

        def read(stream: IO[bytes], buf: bytearray, is_out: bool) -> None:
            fd = stream.fileno()
            while True:
                try:
                    chunk = os.read(fd, 65536)
                except (OSError, ValueError):
                    return
                if not chunk:
                    return
                buf.extend(chunk)
                if is_out:
                    last[0] = time.monotonic()

        def write(stream: IO[bytes], data: memoryview) -> None:
            # A large request on a slow link takes minutes. Each part that
            # leaves restarts the idle deadline, and one that cannot ends it.
            sent = 0
            try:
                while sent < len(data):
                    sent += os.write(stream.fileno(), data[sent:sent + 65536])
                    last[0] = time.monotonic()
                stream.close()
            except (OSError, ValueError):  # BrokenPipeError, or EINVAL on Windows when ssh already exited
                pass

        request = memoryview(payload.encode("utf-8", "surrogateescape"))
        writer = threading.Thread(target=write, args=(proc.stdin, request), daemon=True)
        readers = [
            threading.Thread(target=read, args=(proc.stdout, out_buf, True), daemon=True),
            threading.Thread(target=read, args=(proc.stderr, err_buf, False), daemon=True),
        ]
        for thread in (*readers, writer):
            thread.start()
        finished = False
        try:
            while any(reader.is_alive() for reader in readers):
                if stop_requested is not None and stop_requested():
                    raise DestReadCancelled("stopped while waiting for the NAS")
                if time.monotonic() - last[0] > self.idle_timeout:
                    raise DestinationUnavailable(
                        f"the NAS did not answer for {int(self.idle_timeout)} s")
                for reader in readers:
                    if reader.is_alive():
                        reader.join(timeout=0.5)
                        break
            finished = True
        finally:
            if not finished:
                # Kill ssh so the readers see EOF and finish before the
                # caller closes the pipes under them; the error propagates.
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
                for reader in readers:
                    reader.join(timeout=1)
            writer.join(timeout=1)
        returncode = proc.wait()
        text = out_buf.decode("utf-8", "surrogateescape")
        return [ln for ln in text.split("\n") if ln.strip()], returncode, err_buf.decode("utf-8", "replace")

    @staticmethod
    def _require_all(requested: Iterable[str], answered: Container[str], op: str) -> None:
        """A reply that skipped a requested path is cut off, never "absent"."""
        missing = [p for p in requested if p not in answered]
        if missing:
            raise DestinationUnavailable(
                f"the NAS answer to {op} left out {len(missing)} of the requested paths")


def _connection_reuse_args(host_key_alias: str = "") -> list[str]:
    """ssh options that share one connection across an import's NAS calls.

    An import makes several small calls per batch; over a slow link each
    new connection costs seconds of handshake. The first call starts a
    master connection that later calls reuse for a minute after the last
    one. The socket lives in a private folder (mode 0700) under ``/tmp``,
    named by ssh's hash of the connection: a Unix socket path must stay
    under about 100 bytes, which macOS's per-user temporary folder exceeds.

    That hash leaves out ``host_key_alias``, so the alias is part of the name:
    a connection that must match the key saved under it never reuses one that
    was opened to the same address without that check.
    """
    if os.name == "nt" or not hasattr(os, "getuid") or not os.path.isdir("/tmp"):
        return []
    folder = f"/tmp/vireo-ssh-{os.getuid()}"
    with contextlib.suppress(FileExistsError, OSError):
        os.mkdir(folder, 0o700)
    # ``/tmp`` is shared: another user could create this folder first and
    # plant a socket there. Share connections only through a real folder
    # this user owns that nobody else can open.
    try:
        st = os.lstat(folder)
    except OSError:
        return []
    if (not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid()
            or stat.S_IMODE(st.st_mode) != 0o700):
        log.warning("Not sharing SSH connections: %s is not a private folder", folder)
        return []
    checked = hashlib.sha256(host_key_alias.encode()).hexdigest()[:12] + "-" if host_key_alias else ""
    # Keepalives end a shared connection that went dead within about 45 s,
    # so the next call reconnects instead of waiting on it.
    return ["-o", "ControlMaster=auto", "-o", f"ControlPath={folder}/{checked}%C",
            "-o", "ControlPersist=60", "-o", "ServerAliveInterval=15",
            "-o", "ServerAliveCountMax=3"]


def new_stage_token() -> str:
    """A fresh opaque identifier for a staging folder."""
    return secrets.token_hex(8)
