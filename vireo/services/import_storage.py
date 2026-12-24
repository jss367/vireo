"""Read-only capacity check for a card selection staged locally for a saved NAS."""

from __future__ import annotations

from typing import TYPE_CHECKING

from app_paths import media_root
from local_processing import storage_plan
from services.import_photos import _ImportPhotosRequest
from services.imports import ImportFailure

if TYPE_CHECKING:
    from db import Database
    from services.imports import ImportService
    from services.service_types import JsonDict


def _capacity(required: int, free: int | None, reserve: int) -> JsonDict:
    shortfall = None if free is None else max(0, required + reserve - free)
    return {
        "required_bytes": required,
        "free_bytes": free,
        "shortfall_bytes": shortfall,
        "enough": None if shortfall is None else shortfall == 0,
    }


def photo_storage_budget(staging: str, source_bytes: int, remote_free: int | None) -> JsonDict:
    """Allow for derived files locally and one copy of the originals on the NAS."""
    plan = storage_plan(staging, source_bytes)
    reserve = plan["reserved_free_bytes"]
    return {
        "source_bytes": source_bytes,
        "derived_bytes": plan["required_bytes"] - source_bytes,
        "reserved_free_bytes": reserve,
        "staging": _capacity(plan["required_bytes"], plan["free_bytes"], reserve),
        "archive": _capacity(source_bytes, remote_free, reserve),
    }


def _selection_size(req: _ImportPhotosRequest) -> tuple[int, int] | ImportFailure:
    from ingest import discover_source_files

    types = req.body.get("file_types", "both")
    recursive = req.body.get("recursive", True)
    if types not in ("raw", "jpeg", "both") and not (
        isinstance(types, list) and types and all(isinstance(t, str) and t for t in types)
    ):
        return ImportFailure("Choose a file type or list of extensions")
    if not isinstance(recursive, bool):
        return ImportFailure("recursive must be a boolean")

    def unreadable(error: OSError) -> None:
        raise error

    paths = {
        str(path): path for source in req.sources
        for path in discover_source_files(source, types, recursive=recursive, onerror=unreadable)
    }
    selected = set(req.include_paths) if req.include_paths is not None else set(paths)
    if not selected.issubset(paths) or (req.previewed_count is not None and req.previewed_count != len(paths)):
        return ImportFailure("The source changed. Preview the selection again.", 409)
    if not selected:
        return ImportFailure("No matching photos found")
    # Unlike a best-effort scan, a missing stat cannot count as zero bytes.
    return len(selected), sum(paths[p].stat().st_size for p in selected)


def preview_import_storage(service: ImportService, db: Database, body: JsonDict) -> JsonDict | ImportFailure:
    from image_loader import is_excluded_scan_path
    from ingest import _is_unsafe_path
    from move import _remote_free_bytes

    target_id = body.get("remote_target_id")
    if not isinstance(target_id, str) or not target_id.strip():
        return ImportFailure("Choose a saved NAS target")
    if not isinstance(body.get("remote_subpath", ""), str):
        return ImportFailure("remote_subpath must be a string")
    req = _ImportPhotosRequest(
        service, db, body, is_excluded_scan_path=is_excluded_scan_path, is_unsafe_path=_is_unsafe_path,
    )
    for validate in (req.parse_sources, req.validate_selection, req.resolve_destination):
        if error := validate():
            return error
    assert req.remote_archive_config is not None
    target = req.remote_archive_config["target"]
    try:
        sizes = _selection_size(req)
        if isinstance(sizes, ImportFailure):
            return sizes
        count, total = sizes
        remote_free = _remote_free_bytes(target, target["remote_path"])
        budget = photo_storage_budget(media_root(service.config["THUMB_CACHE_DIR"]), total, remote_free)
    except OSError:
        return ImportFailure("Unable to measure all selected photos or local storage. Check the source and retry.", 503)
    return {"file_count": count, **budget}
