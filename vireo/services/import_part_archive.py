"""Check the NAS evidence behind a split import's whole-card verdict."""

from __future__ import annotations

import os
import stat
from typing import TYPE_CHECKING

from import_job.dest_fs import LocalDestFS, RemoteDestFS
from import_job.remote_view import RemoteDestination
from services.imports import ImportFailure
from services.pipeline_launch import resolve_remote_archive_target

if TYPE_CHECKING:
    from collections.abc import Callable

    from db import Database
    from services.imports import ImportService
    from services.service_types import JsonDict


def _under(path: str, root: str) -> bool:
    try:
        return bool(root) and os.path.commonpath((path, root)) == root
    except ValueError:
        return False


def archive_checks(
    destination: str, staging: str, paths: set[str], result: JsonDict, *, just_moved: bool,
) -> dict[str, str]:
    """Map verified copies to final paths. A fresh verified move covers its
    own staging folder only. Check every other match on the selected NAS.
    """
    copies = result.get("part_copies") or {}
    if not paths or not paths.issubset(copies):
        raise ValueError("Missing NAS verification records for this part. Keep the card and check the archive.")
    checks: dict[str, str] = {}
    root = os.path.normpath(destination)
    for source, candidates in copies.items():
        for path, digest in candidates.items():
            path = os.path.normpath(path)
            if not digest:
                continue
            if _under(path, staging):
                if just_moved:
                    break
                path = os.path.join(root, os.path.relpath(path, staging))
            if _under(path, root):
                if checks.setdefault(path, digest) != digest:
                    raise ValueError(f"Conflicting NAS copies for {path}. Keep the card.")
                break
        else:
            raise ValueError(f"No verified copy of {source} in the selected NAS archive. Keep the card.")
    return checks


def _remote_fs(db: Database, service: ImportService, config: JsonDict) -> RemoteDestFS:
    import move

    archive, binary, error = resolve_remote_archive_target(
        db, config["remote_target_id"], config.get("remote_subpath") or "", json_error=ImportFailure,
    )
    if error or not archive or not binary:
        raise ValueError(error.message if error else "Cannot reach the selected NAS.")
    if service._remote_target_snapshot(archive) != config.get("remote_target_snapshot"):
        raise ValueError("The selected NAS changed. Keep the card and check the destination.")
    spec = move.build_remote_move_spec(archive["target"], archive["subpath"], binary)
    return RemoteDestFS(RemoteDestination(
        spec, remote_root=archive["ssh_final"], mount_root=archive["mount_final"],
    ))


def verify_archive(
    db: Database, service: ImportService, config: JsonDict, expected: dict[str, str], stop: Callable[[], bool],
) -> None:
    """Hash on the NAS in batches for SSH targets, even if the share is mounted."""
    if not expected:
        return
    if config.get("remote_target_id"):
        actual = _remote_fs(db, service, config).hash_many(list(expected), stop)
    else:
        actual = {}
        fs = LocalDestFS()
        root = os.path.realpath(config["destination"])
        for path in expected:
            if stop():
                raise OSError("NAS check cancelled")
            if not _under(os.path.realpath(path), root) or not stat.S_ISREG(os.lstat(path).st_mode):
                raise ValueError(f"Not a regular file in the NAS archive: {path}")
            actual[path] = fs.hash(path, stop)
    for path, digest in expected.items():
        if actual.get(path) != digest:
            raise ValueError(f"The NAS copy is missing or changed: {path}. Keep the card.")
