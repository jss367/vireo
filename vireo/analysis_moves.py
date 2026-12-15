"""Request-scoped evidence for reading analysis across verified catalog moves."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
import uuid
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path

from frame_identity import SourceState


class VerificationError(ValueError):
    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def _state(path, info):
    if not stat.S_ISREG(info.st_mode):
        raise OSError("Expected a regular original")
    return SourceState(os.path.realpath(path), info.st_dev, info.st_ino, info.st_size,
                       info.st_mtime_ns, info.st_ctime_ns)


def observe(path):
    return _state(path, os.lstat(path))


def _opened_as(path, opened, state):
    # On Windows a by-name stat can be answered from the directory entry while
    # a handle's stat reads the file record, so the two may disagree on times
    # for the same untouched file. Recheck the name while the handle is open
    # there instead of comparing the two kinds of observation.
    if os.name == "nt":
        return stat.S_ISREG(opened.st_mode) and observe(path) == state
    return _state(path, opened) == state


def digest_file(path, state, checkpoint=None, *, snapshot=None, stats=None):
    """Copy exactly the hashed bytes for decoding on mounts with unreliable stat caches."""
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        opened = os.fstat(source.fileno())
        if not _opened_as(path, opened, state):
            raise OSError("Original changed before verification")
        opened = _state(path, opened)
        if stats is not None:
            stats["reads"] = stats.get("reads", 0) + 1
        total = 0
        while True:
            if checkpoint:
                checkpoint()
            block = source.read(1024 * 1024)
            if not block:
                break
            total += len(block)
            if stats is not None:
                stats["bytes"] = stats.get("bytes", 0) + len(block)
            digest.update(block)
            if snapshot:
                snapshot.write(block)
        if (total != state.size or _state(path, os.fstat(source.fileno())) != opened
                or observe(path) != state):
            raise OSError("Original changed during verification")
    return digest.hexdigest()


def estimate(db, photo_ids):
    sizes = db.moves_merge.pending_analysis_sizes(photo_ids)
    return {"photos": len(sizes), "bytes": sum(n for n in sizes if n is not None),
            "unknown_sizes": sizes.count(None),
            "note": "Extra verification only. Excludes ordinary decoding and may change after reconnecting."}


@dataclass(frozen=True)
class Proof:
    db: object
    photo_id: int
    row: dict
    state: SourceState
    ancestors: tuple[SourceState, ...]
    snapshot: Path | None


_current: ContextVar[Proof | None] = ContextVar("analysis_move", default=None)


def earlier(state):
    proof = _current.get()
    return proof.ancestors if proof and proof.state == state else ()


def decode_path(path, state):
    proof = _current.get()
    if proof and proof.snapshot and state == proof.state:
        return proof.snapshot
    return path


def validate(db, photo_id, *, mapping_only=False):
    """Recheck the proof in the publication transaction, independently of cache keys."""
    proof = _current.get()
    if not proof or proof.db is not db or proof.photo_id != photo_id:
        return
    if (db.moves_merge.analysis_moves([photo_id]).get(photo_id) != proof.row
            or (not mapping_only and observe(proof.row["destination"]) != proof.state)):
        raise VerificationError("original_changed", "Original changed since verification")


_session = ContextVar("analysis_session", default=None)


class VerificationSession:
    """Share exact bytes across sequential passes of one Process job only.

    Keep at most 128 MiB on local disk. Larger jobs can reread a photo in a
    later stage. Never trade an unbounded local copy for a network saving.
    """

    def __init__(self):
        self.snapshots = {}
        self.retained_bytes = 0
        self.stack = ExitStack()
        self.directory = None
        self.stats = {"reads": 0, "bytes": 0}

    @contextmanager
    def stage(self, stats):
        token = _session.set((self, stats))
        try:
            yield
        finally:
            _session.reset(token)
            for field in self.stats:
                self.stats[field] += stats[field]

    def close(self):
        self.stack.close()
        self.snapshots.clear()
        self.retained_bytes = 0

    def target(self, key, size):
        if self.retained_bytes + size > 128 * 1024 * 1024:
            return None
        if self.directory is None:
            self.directory = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        return self.directory / (uuid.uuid4().hex + Path(key[-1].realpath).suffix)


def _snapshot(pid, path, row, state, stack, checkpoint, stats):
    session, stage_stats = _session.get() or (None, None)
    key = (pid, row["attempt"], row["sha256"], state)
    if session and key in session.snapshots:
        return session.snapshots[key]
    retained = session.target(key, state.size) if session else None
    snapshot = retained or Path(stack.enter_context(tempfile.TemporaryDirectory())) / ("original" + Path(path).suffix)
    with ExitStack() as incomplete:
        incomplete.callback(snapshot.unlink, missing_ok=True)
        with snapshot.open("xb") as out:
            digest = digest_file(path, state, checkpoint, snapshot=out, stats=stats if stats is not None else stage_stats)
        if digest != row["sha256"]:
            raise VerificationError("digest_mismatch", "Mounted original differs from the verified copy")
        incomplete.pop_all()
    if retained:
        session.snapshots[key] = snapshot
        session.retained_bytes += state.size
    return snapshot


def _resolve(db, pid, path, row, stack, checkpoint, stats):
    if not row["confirmed"]:
        raise VerificationError("unverified_transfer", "Move verification is incomplete")
    state = observe(path)
    snapshot = None
    if row["pin"]:
        if state != SourceState(**json.loads(row["pin"])):
            raise VerificationError("original_changed", "Original changed since the move")
    else:
        snapshot = _snapshot(pid, path, row, state, stack, checkpoint, stats)
    return Proof(db, pid, row, state, tuple(SourceState(**v) for v in json.loads(row["ancestors"])), snapshot)


@contextmanager
def reading(db, photo_id, path, *, verify=False, checkpoint=None, stats=None):
    """Only an explicit request for analysis can initiate a transfer proof read."""
    active = _current.get()
    if active and active.db is db and active.photo_id == photo_id and active.row["destination"] == path:
        validate(db, photo_id, mapping_only=True)
        yield active
        return
    row = db.moves_merge.analysis_moves([photo_id]).get(photo_id)
    with ExitStack() as stack:
        proof = None
        if row and row["destination"] == path and (verify or row["pin"]):
            try:
                proof = _resolve(db, photo_id, path, row, stack, checkpoint, stats)
            except (OSError, VerificationError):
                if verify:
                    raise
        token = _current.set(proof)
        try:
            if proof:
                validate(db, photo_id)
            yield proof
        finally:
            _current.reset(token)


def failure_details(exc):
    reason = failure(exc)
    if reason == "automatic_frame_failure":
        if exc.generation:
            return {"reason": reason, "source_generation": exc.generation}
        reason = "frame_needs_inspection"
    return {"reason": reason}


def failure(exc):
    from detection_id import AutomaticFrameError, PromptFrameError

    if isinstance(exc, VerificationError):
        return exc.reason
    if isinstance(exc, AutomaticFrameError):
        return "automatic_frame_failure"
    if isinstance(exc, PromptFrameError):
        return "frame_needs_inspection"
    if isinstance(exc, OSError):
        return "source_unavailable"
    return "analysis_failed"
