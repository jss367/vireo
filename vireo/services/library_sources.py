"""Catalog folder discovery. Only explicitly enabled sources can schedule work."""
from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from typing import TYPE_CHECKING

import volume_reachability
from app_paths import media_root
from db import Database
from image_loader import is_excluded_scan_path
from library_view import canonical, digest, positive

if TYPE_CHECKING:
    from services.service_types import JsonDict



def identity(path: str) -> str:
    if not volume_reachability.get_shared().check(path)[1] or is_excluded_scan_path(path):
        raise ValueError("Folder is offline or inside a managed package")
    info = os.stat(path)
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("Choose a folder")
    return canonical([info.st_dev, info.st_ino])


def inside(path: str, parent: str) -> bool:
    try:
        return os.path.commonpath([os.path.normcase(path), os.path.normcase(parent)]) == os.path.normcase(parent)
    except ValueError:
        return False


def configure(db: Database, body: JsonDict, *, preview: bool = False) -> JsonDict:
    key = positive(body["id"]) if "id" in body else None
    mode = body.get("mode", "review")
    recursive = body.get("recursive", True)
    if mode not in ("review", "auto", "paused") or not isinstance(recursive, bool):
        raise ValueError("Choose a folder policy")
    process = positive(body["process_id"]) if body.get("process_id") is not None else None
    raw = body.get("path")
    if not isinstance(raw, str) or not os.path.isabs(raw) or is_excluded_scan_path(raw):
        raise ValueError("Choose an absolute folder path outside managed packages")
    path = os.path.realpath(raw)
    if os.path.dirname(path) == path:
        raise ValueError("Choose a photo folder below the filesystem root")
    exclusions = body.get("exclusions", [])
    if not isinstance(exclusions, list):
        raise ValueError("Expected a list of excluded subfolders")
    skip = []
    for entry in exclusions:
        if not isinstance(entry, str) or not entry or os.path.isabs(entry) or ".." in Path(entry).parts:
            raise ValueError("Enter subfolders relative to this folder")
        child = os.path.realpath(os.path.join(path, entry))
        if child == path or not inside(child, path):
            raise ValueError("Exclusions must be inside this folder")
        skip.append(os.path.relpath(child, path))
    old = db.library.source_by_id(key) if key else None
    signature = old["identity"] if old and mode == "paused" and old["path"] == path else identity(path)
    if old and signature != old["identity"] and body.get("relink") is not True:
        raise ValueError("The folder has changed. Verify the original location and relink it.")
    source = dict(path=path, identity=signature, mode=mode, recursive=recursive, exclusions=canonical(skip),
                  process_id=process, import_context=(old and old["import_context"]) or db.require_workspace_id())
    with db.transaction(immediate=True):
        if old and db.library.source_by_id(key)["revision"] != body.get("revision"):
            raise ValueError("Folder settings changed. Reopen Library folders.")
        for row in db.library.sources():
            if row["id"] != key and (inside(path, row["path"]) or inside(row["path"], path)
                                     or signature == row["identity"]):
                raise ValueError(f"Overlaps an existing library folder: {row['path']}")
        if preview:
            return dict(source, id=key or 0, revision=body.get("revision", 0))
        if "coverage" in body and digest(source) != body["coverage"]:
            raise ValueError("Folder changed. Preview it again.")
        key = db.library.configure_source(key, source)
    return db.library.source_by_id(key)


def stamp(path: str) -> tuple[int, ...]:
    info = os.stat(path, follow_symlinks=False)
    if not info.st_size or not stat.S_ISREG(info.st_mode) or os.path.realpath(path) != path:
        raise ValueError("File is empty, a link, or unavailable")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def exclusions(db: Database, source: JsonDict, cache: str) -> list[str]:
    root = source["path"]
    skip = [os.path.join(root, name) for name in json.loads(source["exclusions"])]
    data = media_root(cache)
    if inside(data, root) and data != root:
        skip.append(data)
    for candidate in [*db.library.outputs(), cache]:
        if not isinstance(candidate, str) or not os.path.isabs(candidate):
            continue
        path = os.path.normpath(candidate)
        if inside(root, path):
            raise ValueError("This folder overlaps a known output or cache. Choose a separate originals folder.")
        if inside(path, root):
            skip.append(path)
    return skip


def reserve_output(db: Database, destination: str) -> None:
    """Exclude outputs before the first file is created, even across restarts."""
    if not destination:
        return
    path = os.path.realpath(destination)
    with db.transaction(immediate=True):
        for row in db.library.sources():
            if inside(row["path"], path):
                raise ValueError("Choose an output folder separate from your library folders.")
            if inside(path, row["path"]) and next(iter(db.library.catalog_paths(path)), None):
                raise ValueError("This folder contains originals. Choose a dedicated output folder.")
        db.library.register_output(path)


def reserve_photo_outputs(db: Database, options: JsonDict) -> None:
    destination = options["destination"]
    subfolder = options["subfolder_name"] if options["export_to_subfolder"] else None
    if destination:
        reserve_output(db, os.path.join(destination, subfolder) if subfolder else destination)
        return
    sources = db.library.sources()
    if not sources:
        return
    ids = options["photo_ids"]
    originals = {row["path"] for start in range(0, len(ids), 500)
                 for row in db.photo_visibility.folder_rows_for_photos(ids[start:start + 500])}
    for path in originals:
        if any(inside(path, source["path"]) for source in sources):
            if not subfolder:
                raise ValueError("Export to a separate subfolder to avoid automatically importing the copies.")
            reserve_output(db, os.path.join(path, subfolder))


def validate_batch(db: Database, batch: JsonDict, cache: str) -> None:
    source = db.library.source_by_id(batch["id"])
    root = source["path"]
    if (source["revision"] != batch["revision"] or source["mode"] == "paused"
            or source["identity"] != identity(root)):
        raise ValueError("Folder changed or paused. Check it again.")
    skip = exclusions(db, source, cache)
    if db.library.existing_files(batch["files"]):
        raise ValueError("Files were imported elsewhere. Check again.")
    for path, before in batch["files"].items():
        if (not inside(path, root) or any(inside(path, parent) for parent in skip)
                or stamp(path) != before or is_excluded_scan_path(path)):
            raise ValueError("Files changed while waiting. Check this folder again.")
