"""Preview and remove known cache files without sacrificing offline browsing."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path
from tempfile import SpooledTemporaryFile
from typing import TYPE_CHECKING

from app_paths import media_root
from services.retained_cache import source_verifier

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

    from db import Database
    from services.service_types import JsonDict

PATTERNS = {
    "thumbnails": re.compile(r"([0-9]+)\.jpg"),
    "previews": re.compile(r"([0-9]+)(?:_([0-9]+))?\.jpg"),
    "paired": re.compile(r"([0-9]+)_[0-9]+_(?:jpeg|raw)_[a-f0-9]{16}\.jpg"),
    "embeddings": re.compile(r"[a-f0-9]{64}\.npy"),
}


@dataclass(slots=True)
class Candidate:
    family: str
    path: Path
    identity: tuple[int, ...]
    photo_id: int
    size: int

    def unchanged(self) -> bool:
        return (not self.path.parent.is_symlink() and not self.path.parent.is_junction()
                and self.path.resolve(strict=True) == self.path and _identity(self.path) == self.identity)


def _identity(path: Path) -> tuple[int, ...]:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        return ()
    return info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size


def _available(source: dict | None, *, paired: bool) -> bool:
    """Inexpensive estimate only. Removal verifies the complete source content."""
    if not source or not source["file_hash"] or (paired and not source["companion_path"]):
        return False
    for prefix, key in (("file", "filename"), ("companion", "companion_path")):
        if not source[key]:
            continue
        info = os.stat(os.path.join(source["folder_path"], source[key]))
        if (not stat.S_ISREG(info.st_mode) or not source[prefix + "_hash"]
                or info.st_size != source[prefix + "_size"] or info.st_mtime != source[prefix + "_mtime"]):
            return False
    return True


def _scan(root: Path, family: str, db: Database, sources: set[Path], kept: JsonDict,
          checkpoint: Callable[[], object]) -> Iterator[Candidate]:
    if not root.exists():
        return
    resolved = root.resolve(strict=True)
    if root.is_symlink() or root.is_junction() or any(
        resolved.is_relative_to(folder) or folder.is_relative_to(resolved) for folder in sources
    ):
        kept["excluded_folders"] += 1
        return
    for name in sorted(os.listdir(resolved)):
        checkpoint()
        match = PATTERNS[family].fullmatch(name)
        if not match:
            continue
        path = resolved / name
        identity = ()
        try:
            identity = _identity(path)
            if not identity:
                continue
            pid = int(match[1]) if family != "embeddings" else 0
            size = int(match[2] or 0) if family == "previews" else 0
            if family != "embeddings" and (
                not 0 < pid < 2**63 or size >= 2**63
                or not _available(db.storage.retained_source(pid), paired=family == "paired")
            ):
                kept["bytes"] += identity[-1]
                kept["files"] += 1
                continue
            yield Candidate(family, path, identity, pid, size)
        except OSError:
            kept["files"] += 1
            if identity:
                kept["bytes"] += identity[-1]


def _remove(db: Database, item: Candidate) -> None:
    with db.transaction():
        item.path.unlink()
        if item.family == "thumbnails":
            db.photos.clear_thumb_paths([item.photo_id])
        elif item.family == "paired":
            db.caches.paired_preview_delete(item.path.name)
        elif item.family == "previews" and item.size:
            db.caches.preview_delete(item.photo_id, item.size)


def review(db: Database, config: Mapping, embedding_dir: str, selection: dict[str, str] | None,
           checkpoint: Callable[[], object], progress: Callable[[int, int, str], None],
           cancelled: Callable[[], object]) -> JsonDict:
    """Only act on the exact sets the user reviewed. Recheck files after source I/O."""
    # Validate every selected category before the first removal. Spool large
    # plans so a library with millions of previews does not pin a Path and
    # stat tuple in memory for each of them. A failed write leaves files intact.
    with SpooledTemporaryFile(max_size=8 * 1024**2, mode="w+t", encoding="utf-8") as pending:
        return _review(db, config, embedding_dir, selection, pending, checkpoint, progress, cancelled)


def _review(db: Database, config: Mapping, embedding_dir: str, selection: dict[str, str] | None,
            pending: SpooledTemporaryFile[str], checkpoint: Callable[[], object],
            progress: Callable[[int, int, str], None], cancelled: Callable[[], object]) -> JsonDict:
    preview = Path(media_root(config["THUMB_CACHE_DIR"])) / "previews"
    roots = {"thumbnails": Path(config["THUMB_CACHE_DIR"]), "previews": preview,
             "paired": preview / "paired", "embeddings": Path(embedding_dir)}
    sources = {Path(path).resolve() for path in db.storage.source_folder_paths() if path}
    groups = {}
    kept = {"bytes": 0, "files": 0, "excluded_folders": 0}
    total = 0
    for family, root in roots.items():
        if selection is not None and family not in selection:
            continue
        digest = hashlib.sha256()
        count = size = 0
        if family == "paired" and (preview.is_symlink() or preview.is_junction()):
            continue
        for item in _scan(root, family, db, sources, kept, checkpoint):
            digest.update(repr((str(item.path), item.identity)).encode("utf-8", "surrogatepass"))
            count += 1
            size += item.identity[-1]
            if selection is not None:
                pending.write(json.dumps([family, str(item.path), item.identity, item.photo_id, item.size]) + "\n")
                total += 1
            progress(count, 0, item.path.name)
        groups[family] = {"token": digest.hexdigest(), "count": count, "bytes": size, "path": str(root)}
    if selection is None:
        return {"groups": groups, "kept": kept, "summary": "Reviewed browsing caches. No files changed."}
    if any(groups.get(k, {}).get("token") != token for k, token in selection.items()):
        return {"stale": True, "summary": "Files or source availability changed. Review cleanup again."}
    verify = source_verifier(db, config, cancelled, read_checkpoint=checkpoint)
    deleted = freed = skipped = 0
    pending.seek(0)
    for index, record in enumerate(pending, 1):
        family, path, identity, pid, tier = json.loads(record)
        item = Candidate(family, Path(path), tuple(identity), pid, tier)
        checkpoint()
        progress(index, total, item.path.name)
        try:
            if item.photo_id and (not verify(str(item.path)) or not verify.recheck(str(item.path))):
                skipped += 1
                continue
            if not item.unchanged():
                skipped += 1
                continue
            _remove(db, item)
            deleted += 1
            freed += item.identity[-1]
        except OSError:
            skipped += 1
    return {"deleted": deleted, "freed_bytes": freed, "skipped": skipped,
            "summary": f"Removed {deleted:,} cache files ({freed:,} bytes). Skipped {skipped:,}."}
