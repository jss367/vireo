"""Remote-target imports reach the NAS over SSH only, never through the share.

These run the real import job, real rsync and the real NAS program
against a local directory standing in for the NAS, reached through the
fake ``ssh`` in ``fake_nas``. The share's mount path does not exist, and
an in-process trap records any stat, open or listing of a path under it.
"""

import os
import sys
from datetime import datetime
from pathlib import Path

import pytest
from db import Database
from fake_nas import write_fake_ssh
from import_job import ImportParams, run_import_job
from import_job.remote_view import DestinationUnavailable, RemoteDestination
from move import build_remote_move_spec
from move.remote import resolve_rsync_bin
from scanner import ScanOptions, scan
from test_import_job import FakeRunner, _make_card, _make_job

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="the fake NAS needs a POSIX shell"),
    pytest.mark.skipif(resolve_rsync_bin() is None, reason="needs GNU rsync"),
]

DAY = datetime(2026, 12, 6, 10, 0, 0)


@pytest.fixture
def target(tmp_path):
    """A remote target whose NAS is ``tmp_path/nas`` and whose share is absent."""
    nas = tmp_path / "nas"
    nas.mkdir()
    mount = tmp_path / "Volumes" / "Photography"
    rsync_bin = resolve_rsync_bin()
    cfg = {
        "id": "nas1", "name": "NAS", "host": "nas", "user": "me", "port": 22,
        "ssh_key": "", "bwlimit_kbps": 0, "remote_path": str(nas),
        "mount_path": str(mount), "ssh_bin": write_fake_ssh(tmp_path),
    }
    return {
        "target": cfg, "rsync_bin": rsync_bin,
        "remote": build_remote_move_spec(cfg, "", rsync_bin),
        "ssh_base": str(nas), "mount_base": str(mount), "time_unit_ns": 1,
    }


def _import(tmp_path, target, card, **params):
    db_path = str(tmp_path / "catalog.db")
    db = Database(db_path)
    result = run_import_job(
        _make_job(), FakeRunner(), db_path, db.catalog_key,
        ImportParams(sources=[str(card)], destination=target["mount_base"],
                     remote_target=target, **params),
    )
    return db, result


def _rows(db):
    return db.conn.execute(
        "SELECT f.path AS folder, p.filename, p.file_hash, p.hash_status "
        "FROM photos p JOIN folders f ON f.id = p.folder_id ORDER BY p.filename").fetchall()


def _trap_mount(monkeypatch, mount: str) -> list[str]:
    """Record every in-process filesystem call on a path under ``mount``."""
    import builtins
    touched: list[str] = []

    def wrap(mod, name):
        real = getattr(mod, name)

        def trapped(path, *a, **kw):
            if isinstance(path, (str, os.PathLike)) and os.fspath(path).startswith(mount):
                touched.append(f"{name}:{os.fspath(path)}")
            return real(path, *a, **kw)
        monkeypatch.setattr(mod, name, trapped)

    for name in ("stat", "lstat", "listdir", "scandir", "mkdir", "makedirs", "open"):
        wrap(os, name)
    wrap(builtins, "open")
    return touched


def test_import_lands_on_the_nas_and_never_touches_the_share(tmp_path, target, monkeypatch):
    card = _make_card(tmp_path, [(f"DSC_000{i}.jpg", DAY, c) for i, c in
                                 enumerate(("red", "green", "blue"))])
    touched = _trap_mount(monkeypatch, target["mount_base"])

    db, result = _import(tmp_path, target, card)

    assert touched == []
    assert (result["copied"], result["failed"]) == (3, 0), result["unsafe_files"]
    # Every landing was hashed on the NAS against the card, so the card is
    # safe to format even without verify_by_hash.
    assert result["safe_to_format"] is True
    assert result["nas_staging_folders"] == {}
    day = Path(target["ssh_base"]) / "2026" / "2026-12-06"
    for i in range(3):
        assert (day / f"DSC_000{i}.jpg").read_bytes() == (card / f"DSC_000{i}.jpg").read_bytes()
    assert not [p for p in day.iterdir() if p.name.startswith(".vireo-import-")]
    rows = _rows(db)
    assert {r["folder"] for r in rows} == {os.path.join(target["mount_base"], "2026", "2026-12-06")}
    assert {r["hash_status"] for r in rows} == {"ok"}


def test_a_file_appearing_at_the_final_name_is_never_replaced(tmp_path, target, monkeypatch):
    card = _make_card(tmp_path, [("DSC_0001.jpg", DAY, "red")])
    final = Path(target["ssh_base"]) / "2026" / "2026-12-06" / "DSC_0001.jpg"
    real_publish = RemoteDestination.publish

    def racing_publish(self, pairs):
        pairs = list(pairs)
        if any(f == str(final) for _s, f in pairs):
            final.write_bytes(b"another writer's bytes")
        return real_publish(self, pairs)
    monkeypatch.setattr(RemoteDestination, "publish", racing_publish)

    db, result = _import(tmp_path, target, card)

    assert final.read_bytes() == b"another writer's bytes"
    assert result["failed"] == 1 and result["copied"] == 0
    assert "appeared on the NAS with other bytes" in result["unsafe_files"][0]["reason"]
    assert _rows(db) == []
    assert result["safe_to_format"] is False


def test_bytes_already_at_the_final_name_are_adopted_not_copied_again(tmp_path, target):
    card = _make_card(tmp_path, [("DSC_0001.jpg", DAY, "red")])
    day = Path(target["ssh_base"]) / "2026" / "2026-12-06"
    day.mkdir(parents=True)
    (day / "DSC_0001.jpg").write_bytes((card / "DSC_0001.jpg").read_bytes())

    db, result = _import(tmp_path, target, card, skip_duplicates=False)

    assert (result["copied"], result["skipped_duplicate"], result["failed"]) == (0, 1, 0)
    assert sorted(p.name for p in day.iterdir()) == ["DSC_0001.jpg"]
    assert [r["filename"] for r in _rows(db)] == ["DSC_0001.jpg"]


def test_other_bytes_at_the_final_name_take_a_suffixed_name(tmp_path, target):
    card = _make_card(tmp_path, [("DSC_0001.jpg", DAY, "red")])
    day = Path(target["ssh_base"]) / "2026" / "2026-12-06"
    day.mkdir(parents=True)
    (day / "DSC_0001.jpg").write_bytes(b"an older, different photo")

    db, result = _import(tmp_path, target, card)

    assert (result["copied"], result["failed"]) == (1, 0)
    assert (day / "DSC_0001.jpg").read_bytes() == b"an older, different photo"
    assert (day / "DSC_0001_1.jpg").read_bytes() == (card / "DSC_0001.jpg").read_bytes()
    assert [r["filename"] for r in _rows(db)] == ["DSC_0001_1.jpg"]


def test_an_unreachable_nas_fails_the_batch_without_extra_copies(tmp_path, target, monkeypatch):
    card = _make_card(tmp_path, [("DSC_0001.jpg", DAY, "red"), ("DSC_0002.jpg", DAY, "green")])
    real_hash = RemoteDestination.hash_files

    def hash_then_drop(self, paths, **kw):
        paths = list(paths)
        if any("/.vireo-import-" in p and "selftest" not in p for p in paths):
            raise DestinationUnavailable("connection reset")
        return real_hash(self, paths, **kw)
    monkeypatch.setattr(RemoteDestination, "hash_files", hash_then_drop)

    db, result = _import(tmp_path, target, card)

    assert (result["copied"], result["failed"]) == (0, 2)
    assert all("stopped answering" in u["reason"] for u in result["unsafe_files"])
    day = Path(target["ssh_base"]) / "2026" / "2026-12-06"
    assert not (day / "DSC_0001.jpg").exists()
    assert not list(day.glob("DSC_000?_1.jpg"))
    # The staged copies stay for a retry, and the result names their folder.
    [(stage, left)] = result["nas_staging_folders"].items()
    assert os.path.basename(stage).startswith(".vireo-import-")
    assert left == ["DSC_0001.jpg", "DSC_0002.jpg"]
    assert _rows(db) == []


def test_a_refused_login_stops_the_job_before_anything_is_copied(tmp_path, target, monkeypatch):
    card = _make_card(tmp_path, [("DSC_0001.jpg", DAY, "red")])
    monkeypatch.setenv("FAKE_SSH_MODE", "denied")
    with pytest.raises(RuntimeError, match="cannot be used for this import"):
        _import(tmp_path, target, card)
    assert os.listdir(target["ssh_base"]) == []


def test_scan_skips_a_marked_staging_folder_but_not_a_lookalike(tmp_path):
    from PIL import Image
    root = tmp_path / "share"
    stage = root / ".vireo-import-0123abcd"
    lookalike = root / ".vireo-import-trip"
    for folder in (stage, lookalike):
        folder.mkdir(parents=True)
        Image.new("RGB", (8, 8), "red").save(folder / "DSC_0001.jpg")
    (stage / ".vireo-stage").write_text("vireo-import-stage\n0123abcd\n")
    db = Database(str(tmp_path / "c.db"))

    scan(str(root), db, options=ScanOptions())

    folders = {r["path"] for r in db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id = p.folder_id")}
    assert folders == {str(lookalike)}


class _SettingsDb:
    """A db whose effective config holds the Settings → Paths executables."""

    def __init__(self, paths):
        self.paths = paths

    def get_effective_config(self, base):
        return {**base, **self.paths}


def _settings_preview_view(target, monkeypatch):
    """``_preview_remote_view`` for a target whose ssh is set only in Settings → Paths."""
    from web.imports import _preview_remote_view

    # config.get_remote_target never carries the executables.
    stored = {k: v for k, v in target["target"].items() if k != "ssh_bin"}
    monkeypatch.setattr("config.get_remote_target", lambda _id: stored)
    monkeypatch.setattr("config.load", lambda: {})
    return _preview_remote_view("nas1", _SettingsDb(
        {"ssh_bin": target["target"]["ssh_bin"], "rsync_bin": target["rsync_bin"]}))


def _preview(tmp_path, target, card, monkeypatch=None):
    """Run the Import page's duplicate preview for ``card`` against the remote target."""
    import json

    from import_dedup import CatalogIndex, DuplicateChecker, recover_companion_identities, source_capture_timestamps
    from ingest import build_destination_path
    from scanner import compute_file_hash
    from web.imports import _DuplicateCheckStream, _RecoveryPlan

    db_path = str(tmp_path / "preview.db")
    Database(db_path).close()
    stream = _DuplicateCheckStream(
        db_path, [str(p) for p in sorted(card.iterdir())],
        verify_by_hash=False, include_capture_dates=False, skip_duplicates=True,
        recovery_plan=_RecoveryPlan(target["mount_base"], "%Y/%Y-%m-%d", (str(card),),
                                    remote_view=_settings_preview_view(target, monkeypatch)),
        catalog_index=CatalogIndex, duplicate_checker=DuplicateChecker,
        recover_companion_identities=recover_companion_identities,
        source_capture_timestamps=source_capture_timestamps,
        build_destination_path=build_destination_path, compute_file_hash=compute_file_hash,
    )
    frames = [json.loads(line[6:]) for line in "".join(stream.generate()).split("\n\n")
              if line.startswith("data: ")]
    return frames[-1]


def test_preview_finds_files_already_on_the_nas_without_the_share(tmp_path, target, monkeypatch):
    card = _make_card(tmp_path, [("DSC_0001.jpg", DAY, "red"), ("DSC_0002.jpg", DAY, "green")])
    day = Path(target["ssh_base"]) / "2026" / "2026-12-06"
    day.mkdir(parents=True)
    (day / "DSC_0001.jpg").write_bytes((card / "DSC_0001.jpg").read_bytes())
    touched = _trap_mount(monkeypatch, target["mount_base"])

    done = _preview(tmp_path, target, card, monkeypatch)

    assert touched == []
    assert done["recovered_count"] == 1
    assert "nas_unchecked" not in done


def test_preview_uses_the_ssh_set_in_settings_paths(tmp_path, target, monkeypatch):
    # No ssh anywhere Vireo would discover it on its own.
    monkeypatch.setenv("PATH", str(tmp_path / "empty-bin"))
    monkeypatch.delenv("VIREO_SSH_BIN", raising=False)

    view = _settings_preview_view(target, monkeypatch)

    assert view._remote["ssh_bin"] == os.path.abspath(target["target"]["ssh_bin"])
    assert view._remote["rsync_bin"] == target["rsync_bin"]


def test_preview_says_when_the_nas_could_not_be_checked(tmp_path, target, monkeypatch):
    card = _make_card(tmp_path, [("DSC_0001.jpg", DAY, "red")])
    monkeypatch.setenv("FAKE_SSH_MODE", "down")

    done = _preview(tmp_path, target, card, monkeypatch)

    assert done["done"] is True
    assert done["recovered_count"] == 0
    assert done["nas_unchecked"] is True


def test_retry_check_hashes_carried_photos_on_the_nas(tmp_path, target, monkeypatch):
    import hashlib

    from services.imports import _current_identities

    nas_day = Path(target["ssh_base"]) / "2026"
    nas_day.mkdir()
    (nas_day / "a.NEF").write_bytes(b"raw bytes")
    (nas_day / "empty.NEF").write_bytes(b"")
    view = RemoteDestination(target["remote"], remote_root=target["ssh_base"],
                             mount_root=target["mount_base"], time_unit_ns=1)
    mount_day = os.path.join(target["mount_base"], "2026")
    paths = [os.path.join(mount_day, n) for n in ("a.NEF", "empty.NEF", "gone.NEF")]
    seen: list[str] = []
    touched = _trap_mount(monkeypatch, target["mount_base"])

    identities = _current_identities(paths, seen.append, view)

    assert touched == []
    assert seen == paths
    assert identities == {
        paths[0]: (9, hashlib.sha256(b"raw bytes").hexdigest()),
        paths[1]: (0, ""),
        paths[2]: (None, ""),
    }


def test_remote_import_preserves_card_metadata_without_a_mount(tmp_path, target, monkeypatch):
    from xmp import write_sidecar

    card = _make_card(tmp_path, [("bird.jpg", DAY)])
    sidecar = card / "bird.xmp"
    write_sidecar(str(sidecar), {"Card"}, set())
    touched = _trap_mount(monkeypatch, target["mount_base"])
    _, result = _import(tmp_path, target, card)
    assert touched == []
    assert result["safe_to_format"], result["unsafe_files"]
    assert (Path(target["ssh_base"]) / "2026" / "2026-12-06" / "bird.xmp").read_bytes() == sidecar.read_bytes()


def test_resumed_part_checks_original_and_sidecar_over_ssh(tmp_path, target, monkeypatch):
    import hashlib
    from unittest.mock import Mock

    from pipeline_job import resolve_remote_archive
    from services import import_part_archive
    from services.imports import ImportService

    archive = resolve_remote_archive(target["target"], "Trip")
    nas = Path(archive["ssh_final"])
    nas.mkdir()
    expected = {}
    for name, data in (("a.NEF", b"photo"), ("a.xmp", b"metadata")):
        (nas / name).write_bytes(data)
        expected[os.path.join(archive["mount_final"], name)] = hashlib.sha256(data).hexdigest()
    service = ImportService(Mock(), str(tmp_path / "catalog.db"), {}, invalidate_missing_originals=Mock(),
                            enqueue_process_job=Mock(), chain_after_move=Mock())
    config = {"remote_target_id": "nas1", "remote_subpath": "Trip",
              "remote_target_snapshot": service._remote_target_snapshot(archive)}
    monkeypatch.setattr(import_part_archive, "resolve_remote_archive_target",
                        lambda *a, **kw: (archive, target["rsync_bin"], None))
    touched = _trap_mount(monkeypatch, target["mount_base"])

    def check():
        import_part_archive.verify_archive(Mock(), service, config, expected, lambda: False)

    check()
    (nas / "a.xmp").unlink()
    with pytest.raises(ValueError, match="a.xmp"):
        check()
    archive["target"]["host"] = "different"
    with pytest.raises(ValueError, match="NAS changed"):
        check()
    assert not touched
