"""Explicit, additive video import. Card cleanup stays photo-only."""

import contextlib
import os
from pathlib import Path

from image_loader import is_excluded_scan_path, safe_scan_walk
from repositories.videos import index_clip
from scanner.hashing import compute_file_hash
from staged_copy import copy_via_temp
from video_media import VIDEO_EXTENSIONS, VideoError, probe_video
from xmp.readers import read_sync_preview_metadata


def clip_sidecar(path):
    lower = Path(str(path) + ".xmp")
    upper = Path(str(path) + ".XMP")
    if lower.is_symlink() or upper.is_symlink():
        raise VideoError("A linked video sidecar needs manual review.")
    if upper.exists():
        if lower.exists() and not lower.samefile(upper):
            raise VideoError("Two video sidecars need manual review.")
        return upper
    return lower


def read_review(path):
    data = read_sync_preview_metadata(clip_sidecar(path))
    if data["status"] == "unreadable":
        raise VideoError("Cannot read the video sidecar.")
    rating = str(data["rating"])
    return {"rating": int(rating) if rating in ("1", "2", "3", "4", "5") else 0,
            "flag": data["flag"] or "none", "keywords": sorted(data["keywords"])}


def _walk_error(exc):
    raise exc


def _clips(root, recursive):
    if not root.is_absolute() or is_excluded_scan_path(root) or not root.is_dir():
        raise VideoError("Select an accessible source folder.")
    for folder, _, filenames in safe_scan_walk(str(root), onerror=_walk_error):
        for name in filenames:
            path = Path(folder, name)
            if name.startswith(".") or path.suffix.lower() not in VIDEO_EXTENSIONS:
                continue
            if path.is_symlink() or not path.is_file():
                raise VideoError(f"Cannot verify linked or inaccessible video: {path}")
            yield path
        if not recursive:
            break


def _verified_copy(source, target, digest):
    if not os.path.lexists(target):
        # If another import won the slot, verify its bytes below.
        with contextlib.suppress(FileExistsError):
            copy_via_temp(str(source), str(target))
    if target.is_symlink() or not target.is_file() or compute_file_hash(target) != digest:
        raise VideoError(f"Conflicting or incomplete copy at {target}. Original retained.")


def _archive(root, source, destination, digest):
    # Keep the card's subfolders, separate from the photo folder template.
    target = destination / "Videos" / source.relative_to(root)
    if not target.resolve().is_relative_to(destination) or target.resolve() != target:
        raise VideoError("Video destination contains a symbolic link.")
    target.parent.mkdir(parents=True, exist_ok=True)
    sidecar = clip_sidecar(source)
    output = clip_sidecar(target)
    if not target.exists() and output.exists():
        raise VideoError(f"Existing sidecar without a matching clip: {output}")
    _verified_copy(source, target, digest)
    if sidecar.exists():
        _verified_copy(sidecar, output, compute_file_hash(sidecar))
    return target


def import_videos(db, sources, destination=None, *, recursive=True, progress=None):
    roots = [Path(s).resolve() for s in sources]
    archive = Path(destination).resolve() if destination else None
    if archive and (is_excluded_scan_path(archive) or any(archive.is_relative_to(root) for root in roots)):
        raise VideoError("Choose a video destination outside the source folders.")
    files = {p: root for root in roots for p in _clips(root, recursive)}
    indexed = 0
    errors = []
    warnings = []
    for i, (source, root) in enumerate(files.items()):
        # A truthy return from ``progress`` stops between clips; the clips
        # already copied and indexed are still reported.
        if progress and progress(i, len(files), source.name):
            return {"indexed": indexed, "errors": errors, "warnings": warnings,
                    "cancelled": True}
        try:
            before = source.stat()
            if not before.st_size:
                raise VideoError("Empty clip")
            digest = compute_file_hash(source)
            path = _archive(root, source, archive, digest) if archive else source
            stat = path.stat()
            try:
                metadata = probe_video(path)
            except VideoError as exc:
                metadata = {"warning": str(exc)}
                warnings.append(f"{source}: {exc}")
            after = source.stat()
            if (before.st_mtime_ns, before.st_size, before.st_ino) != (
                    after.st_mtime_ns, after.st_size, after.st_ino):
                raise VideoError("Source changed during video import")
            review = read_review(path)
            with db.transaction():
                index_clip(db, path, digest, stat, metadata, review)
            indexed += 1
        except (OSError, VideoError) as exc:
            errors.append(f"{source}: {exc}")
    return {"indexed": indexed, "errors": errors, "warnings": warnings}
