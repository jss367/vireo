"""Narrow cleanup choices for files outside Vireo's cache and model managers."""

from __future__ import annotations

import hashlib
import os
import re
import stat
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from app_paths import default_path

if TYPE_CHECKING:
    from services.trash import TrashService

# Published BioCLIP 2.5 files in jss367/vireo-onnx-models. Sizes are a cheap
# preview filter. Check both digests on removal, never during a Storage visit.
_TOL_FILES = {
    "tol_classes.json": (147457532, "4e62e6a9af112a051025b374a070d9ae11e5f8f4fe3d681840d01518a6e620fa"),
    "tol_embeddings.npy": (3553095808, "787c509488b7992e9cd1d8c5362d91aef75d92752e984eda390ed7e49631df22"),
}
_MODEL = "bioclip-2.5-vith14"


@dataclass(frozen=True)
class Cleanup:
    kind: str
    files: tuple[Path, ...]
    size: int
    token: str


def _candidate(kind: str, files: tuple[Path, ...]) -> Cleanup | None:
    digest = hashlib.sha256(kind.encode())
    size = 0
    for path in files:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            return None
        if kind == "species" and info.st_size != _TOL_FILES[path.name][0]:
            return None
        size += info.st_size
        digest.update(repr((path, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)).encode())
    return Cleanup(kind, files, size, digest.hexdigest()) if size else None


def _species_files(root: Path) -> Cleanup | None:
    import models

    folder = root / _MODEL
    if (root.is_symlink() or root.is_junction() or folder.is_symlink() or folder.is_junction()
            or set(root.iterdir()) != {folder}
            or {p.name for p in folder.iterdir()} != set(_TOL_FILES)):
        return None
    files = tuple(folder / name for name in _TOL_FILES)
    candidate = _candidate("species", files)
    if not candidate or models.references_species_files(folder, files):
        return None
    return candidate


def is_old_catalog(path: str, db_path: str) -> bool:
    return bool(re.fullmatch(re.escape(db_path) + r"\.old-\d{8}", path))


def cleanup_for(path: str, db_path: str) -> Cleanup | None:
    item = Path(path)
    try:
        if item.name == "tol-artifacts" and item == Path(default_path("data")) / item.name:
            return _species_files(item)
        if (item.name == "com.vireo.app" and sys.platform == "darwin"
                and item == Path(default_path("desktop_logs_macos"))):
            if item.is_symlink():
                return None
            logs = sorted(p for p in item.iterdir() if re.fullmatch(
                r"Vireo_\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}\.log", p.name))
            return _candidate("logs", tuple(logs))
        if re.fullmatch(r"vireo\.log\.[123]", item.name) and path[:-2] == default_path("log"):
            return _candidate("logs", (item,))
        if is_old_catalog(path, db_path):
            candidate = _candidate("catalog", (item,))
            if not candidate or any(os.path.lexists(path + suffix) for suffix in ("-wal", "-shm", "-journal")):
                return None
            with item.open("rb") as stream:
                if stream.read(16) == b"SQLite format 3\x00":
                    return candidate
    except OSError:
        return None
    return None


def remove(reviewed: Cleanup, path: str, db_path: str, trash: TrashService) -> None:
    from model_verify import sha256_file
    from services.hf_cache_lock import DOWNLOAD_LOCK

    if reviewed.kind != "species":
        _remove_if_unchanged(reviewed, path, db_path, trash)
        return
    for file in reviewed.files:
        if sha256_file(str(file)) != _TOL_FILES[file.name][1]:
            raise ValueError("These files differ from the published BioCLIP files. Nothing was removed.")
    # Registration and downloads share this lock. Only hold it for the final
    # reference check and removal, never during the multi-gigabyte hash.
    if not DOWNLOAD_LOCK.acquire(blocking=False):
        raise ValueError("A model operation is in progress. Try again when it finishes.")
    try:
        _remove_if_unchanged(reviewed, path, db_path, trash)
    finally:
        DOWNLOAD_LOCK.release()


def _remove_if_unchanged(reviewed: Cleanup, path: str, db_path: str, trash: TrashService) -> None:
    if cleanup_for(path, db_path) != reviewed:
        raise ValueError("The files changed. Refresh Storage and review them again.")
    if reviewed.kind == "catalog":
        moved, _, failures = trash.trash_paths([path])
        if failures or not moved:
            raise OSError("Could not move the old catalog to the Trash.")
    else:
        for file in reviewed.files:
            file.unlink()
