"""Optional second copies of published daily and manual catalog backups."""

from __future__ import annotations

import os
import shutil
import tempfile
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from services.service_types import JsonDict


def configure(root: Path, folder: str) -> JsonDict:
    """Bind this catalog to a new, private subfolder on the chosen volume."""
    if not folder:
        return {}
    base = Path(folder)
    if not base.is_absolute() or not base.is_dir():
        raise ValueError("Choose an existing folder using its full path.")
    base = base.resolve(strict=True)
    if base.is_relative_to(root.resolve()):
        raise ValueError("Choose a folder outside the local catalog backups.")
    destination = base / f"Vireo backups {uuid.uuid4().hex[:12]}"
    destination.mkdir(mode=0o700)
    return {"directory": str(destination), "same_device": destination.stat().st_dev == root.stat().st_dev}


def _verified_copy(source: Path, target: Path, cancelled: Callable[[], bool]) -> None:
    with source.open("rb") as src, target.open("xb") as dst:
        while block := src.read(1024 * 1024):
            if cancelled():
                raise OSError("Secondary copy interrupted.")
            dst.write(block)
        dst.flush()
        os.fsync(dst.fileno())
    with source.open("rb") as src, target.open("rb") as dst:
        while True:
            if cancelled():
                raise OSError("Secondary verification interrupted.")
            block = src.read(1024 * 1024)
            if dst.read(1024 * 1024) != block:
                raise OSError(f"Verification failed for {source.name}.")
            if not block:
                break


def _entries(folder: Path) -> Iterator[Path]:
    # Propagate enumeration errors, including failures inside edit-masks.
    for path in folder.iterdir():
        if path.is_symlink() or path.is_junction():
            raise OSError("Unexpected link in the backup.")
        yield path
        if path.is_dir():
            yield from _entries(path)


def publish(source: Path, directory: Path, cancelled: Callable[[], bool],
            validate: Callable[[Path], None]) -> JsonDict:
    """Never create a missing mount, follow links, or replace an earlier copy."""
    if not directory.is_absolute() or directory.resolve(strict=True) != directory or not directory.is_dir():
        raise OSError("Reconnect the secondary backup folder.")
    if source.is_symlink() or source.is_junction() or not source.is_dir():
        raise OSError("The local backup folder is unavailable.")
    staging = Path(tempfile.mkdtemp(dir=directory, prefix=".partial-"))
    published = False
    try:
        for entry in _entries(source):
            target = staging / entry.relative_to(source)
            if entry.is_dir():
                target.mkdir()
            elif entry.is_file():
                _verified_copy(entry, target, cancelled)
            else:
                raise OSError("Unexpected file in the backup.")
        validate(staging)
        if cancelled():
            raise OSError("Secondary copy interrupted.")
        destination = directory / source.name
        if os.path.lexists(destination):
            raise OSError("A copy with this name already exists. Make a fresh backup.")
        staging.rename(destination)
        published = True
    finally:
        # Remove the partial copy on any failure or interruption.
        if not published:
            shutil.rmtree(staging, ignore_errors=True)
    return {"verified": source.name, "verified_at": datetime.now(UTC).isoformat(), "error": None}
