"""Integration checks for cache priorities, disk headroom and temporary RAW reads."""

import os
import time
from pathlib import Path
from types import SimpleNamespace

import config
import media_budget
import preview_cache
import pytest
import raw_cache
import working_copy_cache
from media_budget import GIB, MIB
from test_working_copy_cache import _seed_working_copies


def _preview(db, root, pid, size, days=0, paired=False):
    folder = root / "previews"
    if paired:
        folder /= "paired"
    folder.mkdir(exist_ok=True, parents=True)
    path = folder / f"{pid}_1920.jpg"
    path.write_bytes(b"a" * size)
    with db.transaction():
        if paired:
            db.caches.paired_preview_insert(pid, path.name, size)
        else:
            db.caches.preview_insert(pid, 1920, size)
            db.conn.execute("UPDATE preview_cache SET last_access_at=? WHERE photo_id=?",
                            (time.time() - days * 86400, pid))
    return path


def test_keep_picks_edits_and_active_review_ahead_of_newer_files(tmp_path):
    db, folder, ids = _seed_working_copies(tmp_path, [320_000] * 5)
    with db:
        with db.transaction():
            db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=?", (ids[0],))
            db.set_photo_edit_recipe(ids[1], {"rotation": 90})
            db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (ids[4],))
        media_budget.note_review(db, ids[2])
        result = working_copy_cache.evict_if_over_quota(db, tmp_path, quota_mb=1)
        assert result["evicted_paths"] == [str(folder / f"{pid}.jpg") for pid in ids[4:2:-1]]
        assert db.get_photo_edit_recipe(ids[1]) is not None


@pytest.mark.parametrize("writer", ["working", "preview"])
def test_combined_ceiling_drops_reject_and_stale_preview_first(tmp_path, monkeypatch, writer):
    db, folder, ids = _seed_working_copies(tmp_path, [500_000] * 2)
    monkeypatch.setattr(config, "load", lambda: {"media_cache_max_mb": 1})
    with db:
        with db.transaction():
            db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (ids[1],))
        stale = _preview(db, tmp_path, ids[0], 500_000, days=40)
        fresh = _preview(db, tmp_path, ids[0], 500_000, paired=True)
        if writer == "working":
            working_copy_cache.evict_if_over_quota(db, tmp_path)
        else:
            preview_cache.evict_if_over_quota(db, tmp_path)
        assert not stale.exists() and fresh.exists()
        assert db.caches.preview_total_bytes() == 500_000
        assert (folder / f"{ids[0]}.jpg").exists()
        assert not (folder / f"{ids[1]}.jpg").exists()


def test_make_room_only_on_same_volume_and_only_for_caches(tmp_path, monkeypatch):
    db, folder, ids = _seed_working_copies(tmp_path, [MIB] * 3)
    original = tmp_path / "offline" / "mine.nef"
    original.parent.mkdir()
    original.write_bytes(b"photograph")
    with db:
        def usage(root):
            return SimpleNamespace(total=900 * GIB, free=20 * GIB + (3 - len(list(folder.iterdir()))) * MIB)
        monkeypatch.setattr(media_budget.shutil, "disk_usage", usage)
        working_copy_cache.make_room(db, tmp_path, tmp_path / "unmounted", 2 * MIB)
        working_copy_cache.make_room(db, tmp_path, tmp_path, 50 * GIB)
        assert len(list(folder.iterdir())) == 3
        working_copy_cache.make_room(db, tmp_path, tmp_path, 2 * MIB)
        assert len(list(folder.iterdir())) == 1
        assert (folder / f"{ids[-1]}.jpg").exists()
        assert original.read_bytes() == b"photograph"
        working_copy_cache.make_room(db, tmp_path, tmp_path, 2 * MIB)
        assert len(list(folder.iterdir())) == 1


def test_shared_reduction_requires_confirmation_and_applies_immediately(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    root = Path(app.config["THUMB_CACHE_DIR"]).parent
    path = root / "working" / "123456789.jpg"
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(b"generated")
    body = {"key": "media_cache_max_mb", "value": 0}
    response = client.patch("/api/settings/global", json=body)
    assert response.status_code == 409
    assert response.json["requested_media_cache_max_mb"] == 0
    assert path.exists()
    body["_confirm_working_copy_eviction"] = True
    assert client.patch("/api/settings/global", json=body).status_code == 200
    assert not path.exists()


@pytest.fixture
def remote(tmp_path, monkeypatch):
    source = tmp_path / "bird.NEF"
    source.write_bytes(b"camera bytes")
    monkeypatch.setattr(raw_cache, "_other_volume", lambda *_: True)
    monkeypatch.setattr(raw_cache, "shortage", lambda *_: 0)
    with raw_cache.cache_raw_reads(tmp_path):
        yield source
    raw_cache.release_idle(tmp_path)


def test_raw_reuse_source_replacement_and_reader_protection(remote):
    with raw_cache.decode_input(remote) as first:
        assert first != remote and first.read_bytes() == remote.read_bytes()
        with raw_cache.decode_input(remote) as second:
            assert second == first
        raw_cache.release_idle(remote.parent)
        assert first.is_file()
        replacement = remote.with_suffix(".new")
        replacement.write_bytes(b"new contents")
        os.utime(replacement, ns=(remote.stat().st_atime_ns, remote.stat().st_mtime_ns))
        replacement.replace(remote)
        with raw_cache.decode_input(remote) as new:
            assert new != first and new.read_bytes() == b"new contents"
    raw_cache.release_idle(remote.parent)
    assert not new.exists() and not first.exists()
    assert remote.read_bytes() == b"new contents"


def test_raw_reservation_never_evicts_live_reader(remote, monkeypatch):
    other = remote.with_name("other.nef")
    other.write_bytes(b"another")
    monkeypatch.setattr(raw_cache, "raw_limit", lambda _: remote.stat().st_size)
    with raw_cache.decode_input(remote) as first, raw_cache.decode_input(other) as second:
        assert first != remote and second == other
    with raw_cache.decode_input(other) as third:
        assert third != other and not first.exists()
    monkeypatch.setattr(raw_cache, "_IDLE_SECONDS", 0)
    raw_cache.release_idle(expired_only=True)
    assert not third.exists()


def test_raw_copy_race_or_disk_pressure_falls_back_to_source(remote, monkeypatch):
    monkeypatch.setattr(raw_cache, "shortage", lambda *_: 1)
    with raw_cache.decode_input(remote) as local:
        assert local == remote
    monkeypatch.setattr(raw_cache, "shortage", lambda *_: 0)
    identity = raw_cache._identity
    calls = 0

    def changed(st):
        nonlocal calls
        calls += 1
        return identity(st) if calls < 3 else ("changed",)

    monkeypatch.setattr(raw_cache, "_identity", changed)
    with raw_cache.decode_input(remote) as local:
        assert local == remote
    assert not list((remote.parent / "raw-cache").iterdir())


@pytest.mark.parametrize("field,copied", [("st_ctime_ns", True), ("st_mtime_ns", False), ("st_ino", False)])
def test_raw_copy_allows_only_the_change_time_to_differ_on_the_open_file(remote, monkeypatch, field, copied):
    fields = ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns")
    fstat = os.fstat

    def opened(fd):
        st = SimpleNamespace(**{name: getattr(fstat(fd), name) for name in fields})
        setattr(st, field, getattr(st, field) + 1)
        return st

    def by_path(path):
        # Path identities keep the real readings, even where _stat() asks an
        # open handle, so only the copy reader's own fstat sees the change.
        if os.name != "nt":
            return os.stat(path)
        with open(path, "rb") as handle:
            return fstat(handle.fileno())

    monkeypatch.setattr(raw_cache, "_stat", by_path)
    monkeypatch.setattr(raw_cache.os, "fstat", opened)
    with raw_cache.decode_input(remote) as local:
        assert (local != remote) is copied
        assert local.read_bytes() == b"camera bytes"


def test_raw_loader_only_redirects_scoped_decodes(tmp_path, monkeypatch):
    import image_loader

    source = tmp_path / "bird.NEF"
    source.write_bytes(b"camera bytes")
    monkeypatch.setattr(raw_cache, "_other_volume", lambda *_: True)
    monkeypatch.setattr(raw_cache, "shortage", lambda *_: 0)
    monkeypatch.setattr(image_loader, "_load_raw", lambda path, *_args, **_kw: path)
    assert image_loader._load_raw_with_retry(source, None) == source
    with raw_cache.cache_raw_reads(tmp_path):
        local = image_loader._load_raw_with_retry(source, None)
        assert local != source and local.read_bytes() == source.read_bytes()
    raw_cache.release_idle(tmp_path)


def test_picking_and_editing_restore_backfill_eligibility(tmp_path):
    from scanner import working_copy_backfill_candidate_count
    from scanner.working_copies import _working_copy_candidate_rows

    db, _, ids = _seed_working_copies(tmp_path, [100] * 5)
    with db:
        working_copy_cache.evict_if_over_quota(db, tmp_path, quota_mb=0)
        assert working_copy_backfill_candidate_count(db) == 0
        with db.transaction():
            db.photo_review.set_flag(ids[0], "flagged")
            db.photo_review.set_flags([ids[1]], "flagged")
            db.set_photo_edit_recipe(ids[2], {"rotation": 90})
            db.photo_review.set_flag(ids[4], "rejected")
        assert working_copy_backfill_candidate_count(db) == 3
        with db.transaction():
            db.photos.clear_working_copy_evictions()
        rows = _working_copy_candidate_rows(db, 4096, None)
        assert [r["id"] for r in rows] == [ids[2], ids[1], ids[0], ids[3], ids[4]]


def test_backup_frees_cache_and_checks_actual_free_space(tmp_path, monkeypatch):
    from services import catalog_backups

    db, folder, _ = _seed_working_copies(tmp_path, [MIB])
    db.close()
    db_path = str(tmp_path / "vireo.db")

    def usage(root):
        free = 5 * GIB + os.path.getsize(db_path) - (MIB if list(folder.iterdir()) else 0)
        return SimpleNamespace(total=100 * GIB, free=free)

    monkeypatch.setattr(media_budget.shutil, "disk_usage", usage)
    hooks = catalog_backups.BackupHooks(cancelled=lambda: False, progress=lambda *_: None)
    result = catalog_backups.create_backup(db_path, kind="daily", keep=1, hooks=hooks)
    assert result["backup"] and not list(folder.iterdir())


def test_storage_reports_shared_limit_and_raw_use(app_and_db):
    app, _ = app_and_db
    root = Path(app.config["THUMB_CACHE_DIR"]).parent / "raw-cache"
    root.mkdir(exist_ok=True)
    (root / "vireo-abc12345.tmp").write_bytes(b"copy")
    cache = app.test_client().get("/api/storage").get_json()["photo_cache"]
    assert cache == {"quota_bytes": 100 * GIB, "raw_limit_bytes": 512 * MIB, "raw_bytes": 4}


def test_no_shared_space_disables_backfill_and_both_caches(tmp_path, monkeypatch):
    from scanner import working_copy_backfill_candidate_count

    db, folder, ids = _seed_working_copies(tmp_path, [100])
    monkeypatch.setattr(config, "load", lambda: {"media_cache_max_mb": 0})
    with db:
        path = _preview(db, tmp_path, ids[0], 100)
        working_copy_cache.evict_if_over_quota(db, tmp_path)
        assert not list(folder.iterdir()) and not path.exists()
        assert working_copy_backfill_candidate_count(db) == 0
