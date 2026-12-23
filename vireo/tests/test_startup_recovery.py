"""Exercise the offline entry point against an isolated home and a real catalog."""

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
import runtime
from app_paths import default_path
from canonical_schema import SCHEMA_VERSION
from db import Database
from services import catalog_backups as backups
from services import startup_recovery

VIREO = Path(__file__).resolve().parents[1]


@pytest.fixture
def home(tmp_path, monkeypatch):
    for key in ("HOME", "USERPROFILE", "XDG_DATA_HOME", "XDG_CACHE_HOME", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(tmp_path))
    (tmp_path / ".vireo").mkdir()
    return tmp_path


# The offline entry point runs in a child process, which the autouse
# ``_ample_free_disk`` fixture cannot patch. Apply the same ample-space view
# there so the restore's free-space reserve does not depend on how full the
# disk of the machine running the tests happens to be.
_AMPLE_DISK_BOOTSTRAP = """
import os, runpy, shutil, sys
real_disk_usage = shutil.disk_usage
def disk_usage(path):
    real = real_disk_usage(path)
    total = max(real.total, 4 * 1024**4)
    free = max(real.free, total // 2)
    return type(real)(total, total - free, free)
shutil.disk_usage = disk_usage
app = sys.argv[1]
sys.argv = sys.argv[1:]
sys.path[0] = os.path.dirname(os.path.abspath(app))
runpy.run_path(app, run_name="__main__")
"""


def _offline(name=None):
    result = subprocess.run(
        [sys.executable, "-c", _AMPLE_DISK_BOOTSTRAP, str(VIREO / "app.py"),
         "--startup-recovery", json.dumps(name)],
        capture_output=True, text=True, timeout=30,
    )
    data = json.loads(result.stdout)
    assert result.returncode == (1 if "error" in data else 0), result.stderr
    return data


@pytest.fixture
def catalog(home):
    db_path = default_path("database")
    with Database(db_path):
        pass
    hooks = backups.BackupHooks(cancelled=lambda: False, progress=lambda *_: None)
    name = backups.create_backup(db_path, kind="manual", keep=3, hooks=hooks)["backup"]
    return db_path, name


def test_offline_inventory_does_not_create_catalog(home):
    assert _offline() == {"backups": [], "blocked": None}
    assert not Path(default_path("database")).exists()


def test_offline_restore_waits_for_restart_and_keeps_previous_catalog(catalog):
    db_path, name = catalog
    with Database(db_path) as db:
        db.collections.add("Created after backup", "[]")
        db.commit()
    preview = _offline()
    assert preview["backups"][0]["name"] == name
    assert preview["backups"][0]["restorable"]
    assert not backups.pending_restore(db_path)
    assert _offline(name) == {"staged": True}
    assert backups.pending_restore(db_path)["backup"] == name
    assert "already pending" in _offline(name)["error"]
    outcome = backups.apply_pending_restore(db_path)
    assert outcome["ok"]
    previous = Path(backups.backups_dir(db_path)) / outcome["before_restore"] / backups.BACKUP_DB
    for path, count in [(previous, 1), (db_path, 0)]:
        conn = sqlite3.connect(path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM collections WHERE name='Created after backup'").fetchone()[0] == count
        finally:
            conn.close()


def test_live_server_blocks_recovery(catalog):
    db_path, name = catalog
    assert runtime.acquire_single_instance(os.getpid())[0] == "acquired"
    try:
        assert "Quit all other" in _offline(name)["error"]
        assert not backups.pending_restore(db_path)
    finally:
        runtime.release_single_instance()


def test_newer_or_unreadable_catalog_never_replaced(catalog):
    db_path, name = catalog
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
    finally:
        conn.close()
    assert "newer" in startup_recovery.recovery(db_path, None)["blocked"]
    with pytest.raises(backups.BackupError, match="newer"):
        startup_recovery.recovery(db_path, name)
    Path(db_path).write_bytes(b"unreadable catalog")
    with pytest.raises(backups.BackupError, match="cannot safely preserve"):
        startup_recovery.recovery(db_path, name)
    assert Path(db_path).read_bytes() == b"unreadable catalog"
    assert not backups.pending_restore(db_path)


def test_interrupted_restore_is_never_overwritten(catalog):
    db_path, name = catalog
    marker = Path(backups.backups_dir(db_path)) / backups.PENDING_RESTORE
    marker.write_text('{"phase":"moved_live"}')
    with pytest.raises(backups.BackupError, match="already pending"):
        startup_recovery.recovery(db_path, name)
    assert marker.read_text() == '{"phase":"moved_live"}'


def test_defaults_isolate_reads_and_writes_for_one_process(home):
    saved = Path(default_path("config"))
    saved.write_text('{"open_in_browser":true}')
    script = """
import config
assert config.load().get("open_in_browser") is not True
assert "temporary" in config.config_recovery_notice()["message"]
config.save({"temporary_key": "isolated"})
assert config.read_raw_config_file()["temporary_key"] == "isolated"
print(config.CONFIG_PATH)
"""
    result = subprocess.run(
        [sys.executable, "-c", script], cwd=VIREO, capture_output=True, text=True,
        env={**os.environ, "VIREO_TEMPORARY_SETTINGS": "1"}, timeout=20, check=True,
    )
    assert saved.read_text() == '{"open_in_browser":true}'
    assert not Path(result.stdout.strip()).exists()
