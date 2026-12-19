"""On-demand diagnostics. Keep the desktop startup probes independent of these."""

from __future__ import annotations

import shutil
import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path

from app_paths import media_root

_check_lock = threading.Lock()


def catalog_health(db_path: str, *, budget_seconds: float = 15) -> str:
    """Check a consistent snapshot without modifying the live connection.

    Bound SQLite work on large catalogs and avoid stacking scans across tabs.
    An interrupted, busy or inaccessible database is not evidence of damage.
    """
    if not _check_lock.acquire(blocking=False):
        return "busy"
    try:
        deadline = time.monotonic() + budget_seconds
        uri = Path(db_path).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=1)) as connection:
            connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
            row = connection.execute("PRAGMA quick_check(1)").fetchone()
            return "ok" if row == ("ok",) else "failed"
    except sqlite3.Error as error:
        code = getattr(error, "sqlite_errorcode", 0) & 0xFF
        if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
            return "failed"
        if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return "busy"
        if code == sqlite3.SQLITE_INTERRUPT:
            return "timeout"
        return "unavailable"
    except OSError:
        return "unavailable"
    finally:
        _check_lock.release()


def _space(path: Path) -> dict[str, int] | None:
    # Caches may not have been created yet. Never mask permission or I/O errors
    # by reporting free space on a different parent volume. A file in place of a
    # directory is an error too, even where disk_usage accepts file paths.
    for candidate in (path, *path.parents):
        try:
            if candidate.exists() and not candidate.is_dir():
                return None
            usage = shutil.disk_usage(candidate)
            return {"free": usage.free, "capacity": usage.total}
        except FileNotFoundError:
            continue
        except OSError:
            return None
    return None


def disk_health(db_path: str, thumbnails: str, models: str) -> dict[str, dict[str, int] | None]:
    """Check capacity without walking the storage trees or exposing local paths."""
    return {
        "catalog": _space(Path(db_path).absolute().parent),
        "media": _space(Path(media_root(thumbnails)).absolute()),
        "thumbnails": _space(Path(thumbnails).absolute()),
        "models": _space(Path(models).absolute()),
    }
