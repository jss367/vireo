"""Offline catalog recovery for the desktop launcher, without starting Flask."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

import runtime
from app_paths import default_path, migration_journal
from canonical_schema import SCHEMA_VERSION
from services import catalog_backups as backups
from services.service_types import JsonDict


def _blocked_reason(db_path: str) -> str | None:
    marker = Path(backups.backups_dir(db_path)) / backups.PENDING_RESTORE
    if os.path.lexists(marker):
        return "A restore is already pending. Retry startup to finish it before choosing another backup."
    path = Path(db_path)
    if path.is_symlink():
        return "The catalog is a linked file. Review it manually before restoring."
    if path.exists():
        try:
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
                version = db.execute("PRAGMA user_version").fetchone()[0]
        except sqlite3.Error:
            return "Vireo cannot safely preserve this catalog. Keep the original and contact support."
        if version > SCHEMA_VERSION:
            return "A newer Vireo created this catalog. Update Vireo to open it."
    return None


def recovery(db_path: str, name: str | None) -> JsonDict:
    """List without opening the catalog for writes. Stage only under the startup lock."""
    if os.path.lexists(migration_journal()):
        raise backups.BackupError("Finish the storage migration before recovering a catalog.")
    if name is None:
        return {
            "blocked": _blocked_reason(db_path),
            "backups": [
                {key: row.get(key) for key in (
                    "name", "created_at", "kind", "photos", "workspaces",
                    "restorable", "not_restorable_reason",
                )}
                for row in backups.list_backups(db_path)
            ],
        }
    if runtime.acquire_single_instance(os.getpid())[0] != "acquired":
        raise backups.BackupError("Quit all other Vireo servers before restoring.")
    try:
        blocked = _blocked_reason(db_path)
        if blocked:
            raise backups.BackupError(blocked)
        # Re-read the inventory and validate the selected copy. The normal
        # startup restore preserves the current catalog and edit snapshots.
        hooks = backups.BackupHooks(cancelled=lambda: False, progress=lambda *_: None)
        backups.stage_restore(db_path, name, hooks)
        return {"staged": True}
    finally:
        runtime.release_single_instance()


def run_recovery(request: str) -> int:
    try:
        name = json.loads(request)
        if name is not None and (not isinstance(name, str) or not name):
            raise ValueError("Choose a catalog backup.")
        print(json.dumps(recovery(default_path("database"), name)))
        return 0
    except (backups.BackupError, OSError, sqlite3.Error, ValueError) as error:
        print(json.dumps({"error": str(error)}))
        return 1
