"""Tests for photo move operations."""

import os
import sqlite3
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest
from db import Database
from scanner import ScanOptions
from services import catalog_deletion, folder_merges, photo_ingest, workspace_folders


def _tmp_folds_case():
    """True if the filesystem holding pytest's temp dir folds case (macOS
    APFS default, Windows NTFS). Some tests below build scenarios where two
    case variants of an ancestor path must resolve to DISTINCT on-disk
    directories — only possible on a case-sensitive parent FS. On a folding
    host the two variants are the same directory and the assertion under
    test can't hold; skip rather than miscompare.
    """
    with tempfile.TemporaryDirectory(suffix="A") as d:
        flipped = d[:-1] + "a"
        if flipped == d:
            return False
        try:
            return os.path.samefile(d, flipped)
        except OSError:
            return False


_TMP_FOLDS_CASE = _tmp_folds_case()


@pytest.fixture
def move_env(tmp_path):
    """Set up a DB with two folders and photos on disk."""
    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src = tmp_path / "src"
    src.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()

    fid_src = workspace_folders.add_folder(db, str(src), name="src")
    fid_dst = workspace_folders.add_folder(db, str(dst), name="dst")

    # Create real files
    (src / "bird1.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 100)
    (src / "bird1.xmp").write_text("<xmp/>")
    (src / "bird2.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 200)

    p1 = photo_ingest.add_photo(db, folder_id=fid_src, filename="bird1.jpg", extension=".jpg",
                       file_size=102, file_mtime=1.0)
    p2 = photo_ingest.add_photo(db, folder_id=fid_src, filename="bird2.jpg", extension=".jpg",
                       file_size=202, file_mtime=2.0)

    return {
        "db": db, "tmp_path": tmp_path,
        "src": src, "dst": dst,
        "fid_src": fid_src, "fid_dst": fid_dst,
        "p1": p1, "p2": p2,
    }


def test_move_photos_copies_and_deletes(move_env):
    """move_photos copies files to destination and removes originals."""
    from move import move_photos

    env = move_env
    result = move_photos(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=str(env["dst"]),
    )
    assert result["moved"] == 2
    assert result["errors"] == []
    # Files exist at destination
    assert (env["dst"] / "bird1.jpg").exists()
    assert (env["dst"] / "bird2.jpg").exists()
    # XMP sidecar also moved
    assert (env["dst"] / "bird1.xmp").exists()
    # Originals removed
    assert not (env["src"] / "bird1.jpg").exists()
    assert not (env["src"] / "bird2.jpg").exists()
    assert not (env["src"] / "bird1.xmp").exists()


def test_move_photos_leaves_photos_already_in_destination_alone(move_env):
    """A photo whose folder already is the destination is a no-op, not an
    error. The collision check used to find the photo's own file and report
    "already exists at destination", which failed the whole move job."""
    from move import move_photos

    env = move_env
    db = env["db"]
    (env["dst"] / "owl.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 50)
    (env["dst"] / "owl.xmp").write_text("<xmp/>")
    in_place = photo_ingest.add_photo(db, folder_id=env["fid_dst"], filename="owl.jpg",
                            extension=".jpg", file_size=52, file_mtime=3.0)

    result = move_photos(
        db=db, photo_ids=[in_place, env["p1"]], destination=str(env["dst"]),
    )

    assert result["errors"] == []
    assert result["moved"] == 1
    assert result["already_in_place"] == 1
    assert (env["dst"] / "owl.jpg").exists()
    assert (env["dst"] / "owl.xmp").exists()
    assert db.photos.get(in_place)["folder_id"] == env["fid_dst"]
    assert db.photos.get(env["p1"])["folder_id"] == env["fid_dst"]


@pytest.mark.skipif(not _TMP_FOLDS_CASE, reason="needs a case-folding filesystem")
def test_move_photos_in_place_check_matches_other_case_spelling(move_env):
    """On a case-insensitive volume a destination typed in another case is
    the photo's own folder; the photo stays put rather than "colliding"
    with itself."""
    from move import move_photos

    env = move_env
    result = move_photos(
        db=env["db"], photo_ids=[env["p1"]],
        destination=str(env["src"]).upper(),
    )

    assert result["errors"] == []
    assert result["moved"] == 0
    assert result["already_in_place"] == 1
    assert (env["src"] / "bird1.jpg").exists()
    assert env["db"].photos.get(env["p1"])["folder_id"] == env["fid_src"]


def test_move_photos_in_place_check_matches_alias_folder_row(move_env):
    """Two catalog rows can name one directory (a symlinked mount next to
    its target). Moving to one of them a photo filed under the other is
    still a no-op."""
    from move import move_photos

    env = move_env
    alias = env["tmp_path"] / "src-alias"
    try:
        os.symlink(env["src"], alias, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks unavailable")
    workspace_folders.add_folder(env["db"], str(alias), name="src-alias")

    result = move_photos(
        db=env["db"], photo_ids=[env["p1"]], destination=str(alias),
    )

    assert result["errors"] == []
    assert result["moved"] == 0
    assert result["already_in_place"] == 1
    assert (env["src"] / "bird1.jpg").exists()


def test_move_photos_updates_db(move_env):
    """move_photos updates folder_id in the database."""
    from move import move_photos

    env = move_env
    move_photos(db=env["db"], photo_ids=[env["p1"]], destination=str(env["dst"]))
    photo = env["db"].photos.get(env["p1"])
    assert photo["folder_id"] == env["fid_dst"]


def test_move_folder_by_date_splits_photos_and_moves_sidecars(tmp_path):
    """A date template can fan one source folder into multiple destinations."""
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")

    (src / "first.jpg").write_bytes(b"first")
    (src / "first.xmp").write_text("<xmp/>")
    (src / "second.jpg").write_bytes(b"second")
    p1 = photo_ingest.add_photo(
        db, folder_id=fid, filename="first.jpg", extension=".jpg",
        file_size=5, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    p2 = photo_ingest.add_photo(
        db, folder_id=fid, filename="second.jpg", extension=".jpg",
        file_size=6, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )

    result = move_folder_by_date(
        db, fid, str(archive), "%Y-%m-%d",
    )

    assert result["moved"] == 2
    assert result["errors"] == []
    assert result["destination_count"] == 2
    assert (archive / "2026-07-12" / "first.jpg").read_bytes() == b"first"
    assert (archive / "2026-07-12" / "first.xmp").exists()
    assert (archive / "2026-07-13" / "second.jpg").read_bytes() == b"second"
    assert not (src / "first.jpg").exists()
    assert not (src / "second.jpg").exists()
    assert not src.exists()
    assert result["source_cleanup"]["state"] == "removed"
    assert src.parent.exists()
    rows = db.conn.execute(
        """SELECT p.id, f.path FROM photos p
           JOIN folders f ON f.id = p.folder_id
           WHERE p.id IN (?, ?)""",
        (p1, p2),
    ).fetchall()
    assert {row["path"] for row in rows} == {
        str(archive / "2026-07-12"),
        str(archive / "2026-07-13"),
    }


def test_move_folder_by_date_progress_counts_each_photo_once(tmp_path):
    """Date-organized progress counts every photo exactly once, skipped
    ones included, and ends at the total."""
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    db.set_active_workspace(db.ensure_default_workspace())
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    (archive / "2026-07-12").mkdir(parents=True)
    fid = workspace_folders.add_folder(db, str(src), name="card")
    for name, stamp in (("a.jpg", "2026-07-12T09:00:00"),
                        ("b.jpg", "2026-07-12T09:01:00"),
                        ("c.jpg", "2026-07-13T09:00:00")):
        (src / name).write_bytes(name.encode())
        photo_ingest.add_photo(db, folder_id=fid, filename=name, extension=".jpg",
                               file_size=5, file_mtime=1.0, timestamp=stamp)
    # b.jpg collides at its date folder and is skipped.
    (archive / "2026-07-12" / "b.jpg").write_bytes(b"other")

    calls = []
    result = move_folder_by_date(
        db, fid, str(archive), "%Y-%m-%d",
        progress_cb=lambda cur, tot, fn, phase: calls.append((cur, tot)),
    )

    assert result["moved"] == 2
    assert len(result["errors"]) == 1
    assert calls == [(1, 3), (2, 3), (3, 3)]


def test_move_folder_by_date_copies_shared_xmp_to_each_date(tmp_path):
    """Same-stem photos split by date each retain their shared XMP."""
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")

    (src / "IMG.CR3").write_bytes(b"raw")
    (src / "IMG.JPG").write_bytes(b"jpeg")
    (src / "IMG.xmp").write_bytes(b"shared-xmp")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.CR3", extension=".cr3",
        file_size=3, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.JPG", extension=".jpg",
        file_size=4, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )

    result = move_folder_by_date(db, fid, str(archive), "%Y-%m-%d")

    assert result["moved"] == 2
    assert result["errors"] == []
    assert (
        archive / "2026-07-12" / "IMG.xmp"
    ).read_bytes() == b"shared-xmp"
    assert (
        archive / "2026-07-13" / "IMG.xmp"
    ).read_bytes() == b"shared-xmp"
    assert not (src / "IMG.xmp").exists()


def test_move_photos_reuses_shared_xmp_within_one_destination(tmp_path):
    """Same-batch siblings reuse the first verified XMP copy."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    destination = tmp_path / "archive"
    fid = workspace_folders.add_folder(db, str(src), name="card")
    (src / "IMG.CR3").write_bytes(b"raw")
    (src / "IMG.JPG").write_bytes(b"jpeg")
    (src / "IMG.xmp").write_bytes(b"shared-xmp")
    raw_pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.CR3", extension=".cr3",
        file_size=3, file_mtime=1.0,
    )
    jpeg_pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.JPG", extension=".jpg",
        file_size=4, file_mtime=2.0,
    )

    result = move_photos(db, [raw_pid, jpeg_pid], str(destination))

    assert result["moved"] == 2
    assert result["errors"] == []
    assert (destination / "IMG.xmp").read_bytes() == b"shared-xmp"
    assert not (src / "IMG.xmp").exists()


def test_move_folder_by_date_rebases_developed_outputs(tmp_path):
    """Regression: when photos in one folder fan out to per-date destinations,
    each photo's developed-output file must move from the OLD folder-key
    subdir to the NEW folder-key subdir. Without this rebase, previously
    developed renders stay under the old key while the catalog points each
    photo at its date folder — export/full-resolution lookups then miss the
    render and fall back to RAW.
    """
    from export import developed_folder_key
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")

    (src / "first.jpg").write_bytes(b"first")
    (src / "second.jpg").write_bytes(b"second")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="first.jpg", extension=".jpg",
        file_size=5, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=fid, filename="second.jpg", extension=".jpg",
        file_size=6, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )

    developed = tmp_path / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(src))
    (developed / old_key).mkdir()
    (developed / old_key / "first.jpg").write_bytes(b"first-dev")
    (developed / old_key / "second.tiff").write_bytes(b"second-dev")

    result = move_folder_by_date(
        db, fid, str(archive), "%Y-%m-%d",
        developed_dir=str(developed),
    )
    assert result["errors"] == []
    assert result["moved"] == 2

    # Each photo's developed render moved to its new date-folder key.
    new_first_key = developed_folder_key(str(archive / "2026-07-12"))
    new_second_key = developed_folder_key(str(archive / "2026-07-13"))
    assert (developed / new_first_key / "first.jpg").read_bytes() == b"first-dev"
    assert (developed / new_second_key / "second.tiff").read_bytes() == b"second-dev"
    # Old key's subdir is emptied and cleaned up.
    assert not (developed / old_key).exists()


def test_move_folder_by_date_without_developed_dir_leaves_disk_alone(tmp_path):
    """When ``darktable_output_dir`` is unset (or the caller doesn't pass
    ``developed_dir``), the date move must not touch any external dir —
    same as before the rebase was added.
    """
    from export import developed_folder_key
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")
    (src / "first.jpg").write_bytes(b"first")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="first.jpg", extension=".jpg",
        file_size=5, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )

    developed = tmp_path / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(src))
    (developed / old_key).mkdir()
    (developed / old_key / "first.jpg").write_bytes(b"first-dev")

    move_folder_by_date(db, fid, str(archive), "%Y-%m-%d")

    # No developed_dir passed → the old key's subdir stays untouched.
    assert (developed / old_key / "first.jpg").read_bytes() == b"first-dev"


def test_move_photos_relocates_developed_output_per_photo(move_env):
    """``move_photos`` relocates each moved photo's developed render to the
    destination folder's key when ``developed_dir`` is supplied — the same
    helper that ``move_folder_by_date`` relies on for date-fanned moves.
    """
    from export import developed_folder_key
    from move import move_photos

    env = move_env
    developed = env["tmp_path"] / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(env["src"]))
    (developed / old_key).mkdir()
    (developed / old_key / "bird1.jpg").write_bytes(b"bird1-dev")
    # A sibling render stays behind because its photo isn't in this move.
    (developed / old_key / "bird2.jpg").write_bytes(b"bird2-dev")

    result = move_photos(
        db=env["db"],
        photo_ids=[env["p1"]],
        destination=str(env["dst"]),
        developed_dir=str(developed),
    )
    assert result["errors"] == []

    new_key = developed_folder_key(str(env["dst"]))
    assert (developed / new_key / "bird1.jpg").read_bytes() == b"bird1-dev"
    # bird2's render is left alone under the old key — its photo didn't move.
    assert (developed / old_key / "bird2.jpg").read_bytes() == b"bird2-dev"


@pytest.mark.parametrize("sep", ["\\", "/"])
def test_move_folder_relocates_subfolder_renders_for_either_separator(tmp_path, sep):
    """``move_folder`` rebases the developed renders of every moved
    subfolder, whichever separator the catalog stores.

    Windows stores folder paths with ``\\``. The subfolder lookup used to
    match ``base + "/"`` (in SQL and in Python), so on Windows only the top
    folder's renders moved and every subfolder's exports fell back to the
    RAW. The stored paths are plain strings here, so this runs on every OS.
    """
    from types import SimpleNamespace

    from export import developed_folder_key
    from move.folder_catalog import _FolderCatalogRewrite

    db = Database(str(tmp_path / "test.db"))
    db.set_active_workspace(db.ensure_default_workspace())

    def path(*parts):
        return sep.join(("C:" if sep == "\\" else "", *parts))

    src = path("Staging", "Birds")
    dst = path("Archive", "Birds")
    # The catalog as ``update_catalog`` leaves it: rows already rebased.
    root = workspace_folders.add_folder(db, dst, name="Birds")
    sub = workspace_folders.add_folder(db, path("Archive", "Birds", "Day 1"), name="Day 1",
                        parent_id=root)
    workspace_folders.add_folder(db, path("Archive", "Birds", "Day 1", "Eagles"), name="Eagles",
                  parent_id=sub)
    # A sibling whose name only shares a prefix is not part of the move.
    workspace_folders.add_folder(db, path("Archive", "Birds2"), name="Birds2")

    developed = tmp_path / "developed"
    renders = {
        src: "top.jpg",
        path("Staging", "Birds", "Day 1"): "day1.jpg",
        path("Staging", "Birds", "Day 1", "Eagles"): "eagle.jpg",
    }
    for folder, render in renders.items():
        (developed / developed_folder_key(folder)).mkdir(parents=True)
        (developed / developed_folder_key(folder) / render).write_bytes(b"dev")

    target = SimpleNamespace(merge_into_tracked=None, catalog_path=dst,
                             merge_reconcile_base=None)
    rewrite = _FolderCatalogRewrite(
        db, root, src, "Birds", target, progress=lambda *a: None,
        pre_commit_check=None, thumb_cache_dir=None,
        developed_dir=str(developed),
    )
    rewrite.relocate_developed_dirs()

    for old, render in renders.items():
        new = dst + old[len(src):]
        assert (developed / developed_folder_key(new) / render).exists(), new
        assert not (developed / developed_folder_key(old)).exists(), old


def test_move_photos_rejects_stale_developed_render_at_destination(move_env):
    """A pre-existing render at the destination key blocks the move.

    ``_iter_developed_outputs`` resolves developed renders by destination
    folder + stem alone. An untracked ``<new_key>/bird1.jpg`` left behind
    from a previously deleted photo, a manually placed file, or a partial
    copy from an aborted earlier move would silently be served as the
    moved photo's render if we repointed the row against it. Treat that
    as a move collision instead so the source photo and its render stay
    intact for manual reconciliation.
    """
    from export import developed_folder_key
    from move import move_photos

    env = move_env
    developed = env["tmp_path"] / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(env["src"]))
    new_key = developed_folder_key(str(env["dst"]))
    (developed / old_key).mkdir()
    (developed / new_key).mkdir()
    (developed / old_key / "bird1.jpg").write_bytes(b"src-dev")
    (developed / new_key / "bird1.jpg").write_bytes(b"dst-dev")

    result = move_photos(
        db=env["db"],
        photo_ids=[env["p1"]],
        destination=str(env["dst"]),
        developed_dir=str(developed),
    )

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render" in result["errors"][0]
    # Both developed files remain exactly where they were.
    assert (developed / new_key / "bird1.jpg").read_bytes() == b"dst-dev"
    assert (developed / old_key / "bird1.jpg").read_bytes() == b"src-dev"
    # Source photo file and catalog row untouched.
    assert (env["src"] / "bird1.jpg").exists()
    assert not (env["dst"] / "bird1.jpg").exists()
    assert env["db"].photos.get(env["p1"])["folder_id"] == env["fid_src"]


def test_move_photos_rejects_stale_default_developed_render_at_destination(
    tmp_path,
):
    """When ``darktable_output_dir`` is unset the develop job writes to
    ``<folder>/developed/``. A leftover file there for the same stem
    would be silently picked up as the moved photo's render after the
    row is repointed, so the pre-move guard must cover this layout too.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()
    fid_src = workspace_folders.add_folder(db, str(src), name="src")
    workspace_folders.add_folder(db, str(dst), name="dst")

    (src / "bird.cr3").write_bytes(b"raw")
    pid = photo_ingest.add_photo(
        db, folder_id=fid_src, filename="bird.cr3", extension=".cr3",
        file_size=3, file_mtime=1.0,
    )

    stale_dev_dir = dst / "developed"
    stale_dev_dir.mkdir()
    (stale_dev_dir / "bird.jpg").write_bytes(b"stale-dev")

    result = move_photos(
        db=db,
        photo_ids=[pid],
        destination=str(dst),
    )

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render" in result["errors"][0]
    assert (src / "bird.cr3").exists()
    assert not (dst / "bird.cr3").exists()
    assert (stale_dev_dir / "bird.jpg").read_bytes() == b"stale-dev"
    assert db.photos.get(pid)["folder_id"] == fid_src


def test_move_photos_rejects_blocked_default_developed_path(tmp_path):
    """A file at the target render directory must fail before catalog update."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()
    fid_src = workspace_folders.add_folder(db, str(src), name="src")
    workspace_folders.add_folder(db, str(dst), name="dst")

    source_file = src / "bird.cr3"
    source_file.write_bytes(b"raw")
    pid = photo_ingest.add_photo(
        db, folder_id=fid_src, filename=source_file.name, extension=".cr3",
        file_size=3, file_mtime=1.0,
    )
    blocked = dst / "developed"
    blocked.write_bytes(b"not-a-directory")

    result = move_photos(db, [pid], str(dst))

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed output path is not a directory" in result["errors"][0]
    assert source_file.exists()
    assert not (dst / source_file.name).exists()
    assert blocked.read_bytes() == b"not-a-directory"
    assert db.photos.get(pid)["folder_id"] == fid_src


def test_move_photos_rejects_case_folded_stale_developed_render(
    tmp_path, monkeypatch,
):
    """A case-only stale render blocks moves on case-folding volumes."""
    import move as move_module
    from move import move_photos

    monkeypatch.setattr(
        move_module.photos, "_is_case_insensitive_path", lambda _: True,
    )

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()
    fid_src = workspace_folders.add_folder(db, str(src), name="src")
    workspace_folders.add_folder(db, str(dst), name="dst")

    incoming = src / "img.cr3"
    incoming.write_bytes(b"raw")
    pid = photo_ingest.add_photo(
        db, folder_id=fid_src, filename=incoming.name, extension=".cr3",
        file_size=3, file_mtime=1.0,
    )
    stale_dev_dir = dst / "developed"
    stale_dev_dir.mkdir()
    (stale_dev_dir / "IMG.jpg").write_bytes(b"stale-dev")

    result = move_photos(db, [pid], str(dst))

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render" in result["errors"][0]
    assert incoming.exists()
    assert not (dst / incoming.name).exists()
    assert db.photos.get(pid)["folder_id"] == fid_src


def test_move_photos_out_of_developed_folder_ignores_source_original(
    tmp_path,
):
    """A source folder named developed is not a stale-render directory."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    destination = tmp_path / "archive"
    source = destination / "developed"
    source.mkdir(parents=True)
    destination_id = workspace_folders.add_folder(db, str(destination), name="archive")
    source_id = workspace_folders.add_folder(
        db, str(source), name="developed", parent_id=destination_id,
    )
    source_file = source / "bird.jpg"
    source_file.write_bytes(b"original")
    pid = photo_ingest.add_photo(
        db, folder_id=source_id, filename=source_file.name, extension=".jpg",
        file_size=source_file.stat().st_size, file_mtime=1.0,
    )

    result = move_photos(db, [pid], str(destination))

    assert result["moved"] == 1
    assert result["errors"] == []
    assert (destination / "bird.jpg").read_bytes() == b"original"
    assert not source_file.exists()
    assert db.photos.get(pid)["folder_id"] == destination_id


def test_move_photos_stale_check_allows_same_source_shared_stem(tmp_path):
    """A same-source RAW+JPEG pair legitimately shares its render. When
    the earlier sibling has already relocated the render, the later
    sibling must not be tripped up by the stale-render guard -- the
    catalog origin proves the file belongs to their shared stem, not a
    stray leftover.
    """
    from export import developed_folder_key
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()
    fid_src = workspace_folders.add_folder(db, str(src), name="src")
    workspace_folders.add_folder(db, str(dst), name="dst")

    (src / "IMG.raw").write_bytes(b"raw")
    (src / "IMG.jpg").write_bytes(b"jpeg")
    pid_raw = photo_ingest.add_photo(
        db, folder_id=fid_src, filename="IMG.raw", extension=".raw",
        file_size=3, file_mtime=1.0,
    )
    pid_jpg = photo_ingest.add_photo(
        db, folder_id=fid_src, filename="IMG.jpg", extension=".jpg",
        file_size=4, file_mtime=2.0,
    )

    developed = tmp_path / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(src))
    (developed / old_key).mkdir()
    (developed / old_key / "IMG.jpg").write_bytes(b"shared-dev")

    result = move_photos(
        db=db,
        photo_ids=[pid_raw, pid_jpg],
        destination=str(dst),
        developed_dir=str(developed),
    )

    assert result["errors"] == []
    assert result["moved"] == 2
    new_key = developed_folder_key(str(dst))
    assert (developed / new_key / "IMG.jpg").read_bytes() == b"shared-dev"


def test_move_photos_keeps_render_for_unselected_same_stem_photo(tmp_path):
    """A same-stem photo left in the source must retain its shared render."""
    from export import developed_folder_key
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    dst = tmp_path / "dst"
    dst.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    workspace_folders.add_folder(db, str(dst), name="dst")

    (src / "IMG.raw").write_bytes(b"raw")
    (src / "IMG.jpg").write_bytes(b"jpeg")
    moved_pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.raw", extension=".raw",
        file_size=3, file_mtime=1.0,
    )
    photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.jpg", extension=".jpg",
        file_size=4, file_mtime=2.0,
    )
    source_developed = src / "developed"
    source_developed.mkdir()
    (source_developed / "IMG.tiff").write_bytes(b"shared-render")
    configured = tmp_path / "configured-developed"
    configured.mkdir()
    old_key = developed_folder_key(str(src))
    (configured / old_key).mkdir()
    (configured / old_key / "IMG.jpg").write_bytes(b"configured-render")

    result = move_photos(
        db, [moved_pid], str(dst), developed_dir=str(configured),
    )

    assert result["errors"] == []
    assert (source_developed / "IMG.tiff").read_bytes() == b"shared-render"
    assert (dst / "developed" / "IMG.tiff").read_bytes() == b"shared-render"
    new_key = developed_folder_key(str(dst))
    assert (configured / old_key / "IMG.jpg").read_bytes() \
        == b"configured-render"
    assert (configured / new_key / "IMG.jpg").read_bytes() \
        == b"configured-render"


def test_move_folder_by_date_rebases_default_developed_renders(tmp_path):
    """Regression: when ``darktable_output_dir`` is unset, the develop job
    writes to ``<folder>/developed/<stem>.<ext>`` — the export/full-
    resolution lookup's default probe location. Per-photo date-organized
    moves must rebase those renders too, or the catalog silently points
    at a destination folder whose ``developed/`` subdir is empty and the
    app falls back to the RAW/original.
    """
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")

    (src / "first.jpg").write_bytes(b"first")
    (src / "second.jpg").write_bytes(b"second")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="first.jpg", extension=".jpg",
        file_size=5, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=fid, filename="second.jpg", extension=".jpg",
        file_size=6, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )

    default_developed = src / "developed"
    default_developed.mkdir()
    (default_developed / "first.jpg").write_bytes(b"first-dev")
    (default_developed / "second.tiff").write_bytes(b"second-dev")

    result = move_folder_by_date(db, fid, str(archive), "%Y-%m-%d")
    assert result["errors"] == []
    assert result["moved"] == 2

    # Each photo's default-location developed render moved alongside its
    # photo to the destination date folder's ``developed/`` subdir.
    assert (archive / "2026-07-12" / "developed" / "first.jpg").read_bytes() \
        == b"first-dev"
    assert (archive / "2026-07-13" / "developed" / "second.tiff").read_bytes() \
        == b"second-dev"
    # Source ``developed/`` is cleaned up once emptied.
    assert not default_developed.exists()


def test_move_folder_by_date_preserves_tracked_developed_child(tmp_path):
    """A tracked child named ``developed`` contains originals, not renders."""
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    tracked_child = src / "developed"
    tracked_child.mkdir(parents=True)
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")
    child_fid = workspace_folders.add_folder(
        db, str(tracked_child), name="developed", parent_id=fid,
    )

    # Matching stems reproduce the bug: moving the parent's bird first used
    # to mistake the child's tracked original for a generated render.
    (src / "bird.jpg").write_bytes(b"parent")
    (tracked_child / "bird.jpg").write_bytes(b"child")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="bird.jpg", extension=".jpg",
        file_size=6, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    child_pid = photo_ingest.add_photo(
        db, folder_id=child_fid, filename="bird.jpg", extension=".jpg",
        file_size=5, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )

    result = move_folder_by_date(db, fid, str(archive), "%Y-%m-%d")

    assert result["errors"] == []
    assert result["moved"] == 2
    assert (archive / "2026-07-12" / "bird.jpg").read_bytes() == b"parent"
    assert (archive / "2026-07-13" / "bird.jpg").read_bytes() == b"child"
    child_row = db.conn.execute(
        """SELECT f.path FROM photos p
           JOIN folders f ON f.id = p.folder_id
           WHERE p.id = ?""",
        (child_pid,),
    ).fetchone()
    assert child_row["path"] == str(archive / "2026-07-13")


def test_move_folder_by_date_copies_shared_stem_render_to_each_date(tmp_path):
    """Same-stem photo rows fanned to different dates share one render."""
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")

    (src / "IMG.raw").write_bytes(b"raw")
    (src / "IMG.jpg").write_bytes(b"jpeg")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.raw", extension=".raw",
        file_size=3, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.jpg", extension=".jpg",
        file_size=4, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )
    default_developed = src / "developed"
    default_developed.mkdir()
    (default_developed / "IMG.tiff").write_bytes(b"shared-render")

    result = move_folder_by_date(db, fid, str(archive), "%Y-%m-%d")

    assert result["errors"] == []
    assert result["moved"] == 2
    for date in ("2026-07-12", "2026-07-13"):
        assert (
            archive / date / "developed" / "IMG.tiff"
        ).read_bytes() == b"shared-render"
    assert not default_developed.exists()


def test_move_folder_by_date_copies_shared_stem_render_configured_dir(
    tmp_path,
):
    """Same shared-stem fan-out regression, configured-``darktable_output_dir``
    variant. Sibling of
    ``test_move_folder_by_date_copies_shared_stem_render_to_each_date`` —
    that one only exercises the default ``<folder>/developed/`` layout via
    ``relocate_default_developed_file``. This one exercises the flat-key
    layout via ``relocate_developed_file``, which routes through the same
    ``_relocate_stem_files`` helper but from a different call site with
    different old/new subdirs. Without the shared-move record in the
    listing cache, the second destination's folder key would be empty
    even though the render existed under the source key.
    """
    from export import developed_folder_key
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")

    (src / "IMG.CR3").write_bytes(b"raw")
    (src / "IMG.JPG").write_bytes(b"jpg")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.CR3", extension=".cr3",
        file_size=3, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=fid, filename="IMG.JPG", extension=".jpg",
        file_size=3, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )

    developed = tmp_path / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(src))
    (developed / old_key).mkdir()
    (developed / old_key / "IMG.jpg").write_bytes(b"shared-dev")

    result = move_folder_by_date(
        db, fid, str(archive), "%Y-%m-%d",
        developed_dir=str(developed),
    )
    assert result["errors"] == []
    assert result["moved"] == 2

    first_key = developed_folder_key(str(archive / "2026-07-12"))
    second_key = developed_folder_key(str(archive / "2026-07-13"))
    # Both new folder keys carry the render — one arrived via
    # ``shutil.move`` and the other via ``shutil.copy2`` from the first
    # destination — so neither photo silently loses its edit under the
    # flat-key layout.
    assert (developed / first_key / "IMG.jpg").read_bytes() == b"shared-dev"
    assert (developed / second_key / "IMG.jpg").read_bytes() == b"shared-dev"


def test_move_folder_by_date_rejects_distinct_same_stem_renders(tmp_path):
    """Distinct source-folder renders cannot share one destination stem."""
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    parent = tmp_path / "card"
    first_src = parent / "a"
    second_src = parent / "b"
    first_src.mkdir(parents=True)
    second_src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    parent_fid = workspace_folders.add_folder(db, str(parent), name="card")
    first_fid = workspace_folders.add_folder(db, str(first_src), name="a", parent_id=parent_fid)
    second_fid = workspace_folders.add_folder(db, str(second_src), name="b", parent_id=parent_fid)

    (first_src / "IMG.CR3").write_bytes(b"first-raw")
    (second_src / "IMG.NEF").write_bytes(b"second-raw")
    first_pid = photo_ingest.add_photo(
        db, folder_id=first_fid, filename="IMG.CR3", extension=".cr3",
        file_size=9, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    second_pid = photo_ingest.add_photo(
        db, folder_id=second_fid, filename="IMG.NEF", extension=".nef",
        file_size=10, file_mtime=2.0, timestamp="2026-07-12T10:15:00",
    )
    (first_src / "developed").mkdir()
    (second_src / "developed").mkdir()
    (first_src / "developed" / "IMG.jpg").write_bytes(b"first-render")
    (second_src / "developed" / "IMG.jpg").write_bytes(b"second-render")

    result = move_folder_by_date(
        db, parent_fid, str(archive), "%Y-%m-%d",
    )

    assert result["moved"] == 1
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    destination = archive / "2026-07-12"
    assert (destination / "IMG.CR3").read_bytes() == b"first-raw"
    assert (destination / "developed" / "IMG.jpg").read_bytes() \
        == b"first-render"
    assert (second_src / "IMG.NEF").read_bytes() == b"second-raw"
    assert (second_src / "developed" / "IMG.jpg").read_bytes() \
        == b"second-render"
    assert db.photos.get(first_pid)["folder_id"] != first_fid
    assert db.photos.get(second_pid)["folder_id"] == second_fid


def test_move_folder_by_date_lists_developed_dir_once_per_source(
    tmp_path, monkeypatch,
):
    """Regression: fanning N developed photos through per-date destinations
    must not rescan the source developed subdir once per photo. Prior to
    the shared listing cache, ``move_folder_by_date`` would call the
    per-photo relocate helper N times and each call would re-list the
    same directory — quadratic on large libraries.
    """
    import export as export_mod
    from export import developed_folder_key
    from move import move_folder_by_date

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "card"
    src.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="card")

    # Three distinct capture-date destinations so the group loop runs
    # three times, each of which used to list the source developed subdir
    # independently.
    photos = [
        ("first.jpg", "2026-07-12T09:30:00"),
        ("second.jpg", "2026-07-13T10:15:00"),
        ("third.jpg", "2026-07-14T08:00:00"),
    ]
    for name, ts in photos:
        (src / name).write_bytes(b"x")
        photo_ingest.add_photo(
            db, folder_id=fid, filename=name, extension=".jpg",
            file_size=1, file_mtime=1.0, timestamp=ts,
        )

    developed = tmp_path / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(src))
    (developed / old_key).mkdir()
    for name, _ in photos:
        (developed / old_key / name).write_bytes(b"dev")

    target = str(developed / old_key)
    listdir_calls = []
    real_listdir = os.listdir

    def counting_listdir(path):
        if str(path) == target:
            listdir_calls.append(str(path))
        return real_listdir(path)

    monkeypatch.setattr(export_mod.os, "listdir", counting_listdir)

    result = move_folder_by_date(
        db, fid, str(archive), "%Y-%m-%d",
        developed_dir=str(developed),
    )
    assert result["errors"] == []
    assert result["moved"] == 3
    # With the shared listing cache the initial scan of the old-key subdir
    # runs once for the whole run instead of once per photo — so we allow
    # at most 1 initial listdir + one post-rename cleanup listdir per
    # relocated photo (3 here). Without the cache we would see 3 initial
    # scans + 3 cleanup scans = 6.
    assert len(listdir_calls) <= 4, (
        f"expected at most 4 listdirs of the source developed subdir, "
        f"got {len(listdir_calls)}"
    )


@pytest.mark.parametrize("template,expected", [("%Y-%m-%d", "unsorted"), ("{file_type}/%Y", "JPEG/unsorted")])
def test_plan_folder_date_moves_uses_unsorted_without_a_usable_time(tmp_path, template, expected):
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    (src / "unknown.jpg").write_bytes(b"x")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="unknown.jpg", extension=".jpg",
        file_size=1, file_mtime=None,
    )

    plan = plan_folder_date_moves(db, fid, str(tmp_path / "archive"), template)

    assert len(plan) == 1
    assert plan[0]["relative_path"] == expected


def test_folder_subtree_photos_reads_only_date_columns(tmp_path):
    """Date planning must not pull whole photo rows.

    ``photos`` carries two DINOv2 embedding BLOBs plus the full ``exif_data``
    JSON. A ``SELECT p.*`` here dragged ~800MB into Python on a real
    60k-photo subtree just to resolve one date per row — and the move
    preflight runs this on every keystroke in the destination field.
    """
    from move import _folder_subtree_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )

    rows = _folder_subtree_photos(db, fid)

    assert len(rows) == 1
    assert set(rows[0].keys()) == {"id", "filename", "exif_data", "timestamp", "file_mtime", "source_path"}


def test_plan_folder_date_moves_normalizes_dot_components(tmp_path):
    """Rendered dot components never leak into catalog destination paths."""
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    archive = tmp_path / "archive"

    plan = plan_folder_date_moves(
        db, fid, str(archive), "./%Y-%m-%d",
    )

    assert plan[0]["relative_path"] == "2026-07-12"
    assert plan[0]["destination"] == str(archive / "2026-07-12")


def test_plan_folder_date_moves_rejects_dot_only_template(tmp_path):
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )

    with pytest.raises(ValueError, match="empty path"):
        plan_folder_date_moves(db, fid, str(tmp_path / "archive"), ".")


def test_plan_folder_date_moves_rejects_template_that_escapes_destination(tmp_path):
    """Defense-in-depth: even when a caller reaches the underlying planner
    without the API-layer template validator, a rendered path that
    resolves outside ``destination`` must be rejected rather than
    silently placing a group above the chosen root.

    ``build_destination_path`` already rejects a template with a literal
    ``..`` segment (``ingest._is_unsafe_path``); this test locks in the
    belt-and-suspenders resolved-path check that catches anything that
    slips past the string-level guard.
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    (src / "photo.jpg").write_bytes(b"x")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )

    with pytest.raises(ValueError):
        plan_folder_date_moves(
            db, fid, str(tmp_path / "archive"), "%Y/../%m",
        )


def test_plan_folder_date_moves_rejects_destination_occupied_by_file(tmp_path):
    """A rendered date path must be a directory or available to create."""
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    archive = tmp_path / "archive"
    archive.mkdir()
    (archive / "2026-07-12").write_bytes(b"occupied")

    with pytest.raises(ValueError, match="not a directory"):
        plan_folder_date_moves(db, fid, str(archive), "%Y-%m-%d")


def test_plan_folder_date_moves_rejects_destination_root_regular_file(tmp_path):
    """The destination root itself must be validated as a directory.

    The ancestor walk only checks paths *inside* ``destination`` (``depth``
    starts at 1), so a destination path that is itself a regular file (or
    dangling symlink) would slip past preflight — none of ``destination/2026``,
    ``destination/2026/07`` lexist yet — and ``os.makedirs`` in the worker
    would then raise ``NotADirectoryError``/``FileExistsError`` inside the
    background job. Preflight must reject the destination root itself.
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    # ``archive`` is a regular file, not a directory. Any nested template
    # rendered under it would end up trying to ``makedirs`` a child of a
    # regular file.
    archive = tmp_path / "archive"
    archive.write_bytes(b"blocked")

    with pytest.raises(ValueError, match="not a directory"):
        plan_folder_date_moves(db, fid, str(archive), "%Y/%m")


def test_plan_folder_date_moves_rejects_parent_of_missing_destination_root(tmp_path):
    """When the requested destination root does not exist yet and one of its
    parents is already a regular file, preflight must reject the plan.

    The destination check at the top of ``plan_folder_date_moves`` only fires
    when ``destination`` itself lexists, and the intermediate-ancestor walk
    only visits paths *inside* ``destination``. Without walking
    ``destination``'s own parents, a request like
    ``destination='/archive/root'`` where ``/archive`` is a plain file would
    pass preflight, and ``move_photos`` would then call
    ``os.makedirs('/archive/root/2026/07', exist_ok=True)`` and raise
    ``NotADirectoryError`` inside the background job — losing the structured
    date-destination error this guard is meant to provide.
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    # ``archive`` is a regular file — a nested destination root under it
    # ('/archive/root') doesn't lexist, but the parent is blocking.
    archive = tmp_path / "archive"
    archive.write_bytes(b"blocked")
    blocked_destination = archive / "root"

    with pytest.raises(ValueError, match="not a directory"):
        plan_folder_date_moves(db, fid, str(blocked_destination), "%Y/%m")


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Broken symlinks are unusual on Windows and require admin.",
)
def test_plan_folder_date_moves_rejects_dangling_symlink_parent_of_root(tmp_path):
    """A dangling-symlink parent of a not-yet-existing destination root must
    fail preflight for the same reason a plain-file parent does.
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    archive_parent = tmp_path / "archive"
    os.symlink(str(tmp_path / "disconnected-volume"), str(archive_parent))
    blocked_destination = archive_parent / "root"

    with pytest.raises(ValueError, match="not a directory"):
        plan_folder_date_moves(db, fid, str(blocked_destination), "%Y/%m")


def test_plan_folder_date_moves_rejects_ancestor_occupied_by_file(tmp_path):
    """A nested template must reject a plan whose intermediate ancestor is a
    regular file.

    For template ``%Y/%m`` rendering ``2026/07``, the leaf-only check misses
    a case where ``<destination>/2026`` is already a regular file — the leaf
    ``<destination>/2026/07`` does not lexist yet. ``move_photos`` would then
    call ``os.makedirs(<destination>/2026/07, exist_ok=True)`` and raise
    ``NotADirectoryError`` inside the background job. Preflight must walk
    each ancestor and surface a structured error instead.
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    archive = tmp_path / "archive"
    archive.mkdir()
    # ``<archive>/2026`` is a regular file, blocking any ``2026/*`` child.
    (archive / "2026").write_bytes(b"blocked")

    with pytest.raises(ValueError, match="not a directory"):
        plan_folder_date_moves(db, fid, str(archive), "%Y/%m")


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Broken symlinks are unusual on Windows and require admin.",
)
def test_plan_folder_date_moves_rejects_dangling_symlink_ancestor(tmp_path):
    """A dangling-symlink intermediate ancestor must fail preflight.

    For template ``%Y/%m`` rendering ``2026/07`` where ``<destination>/2026``
    is a dangling symlink, the leaf check accepts the plan because
    ``<destination>/2026/07`` does not lexist. ``os.makedirs(..., exist_ok=True)``
    would then raise ``FileExistsError``/``NotADirectoryError`` inside the
    worker — this is especially plausible for mounted-drive symlinks whose
    target is disconnected.
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    archive = tmp_path / "archive"
    archive.mkdir()
    # Point the symlink at a sibling *inside* the destination root so the
    # traversal safety check doesn't fire first — the intermediate ancestor
    # is the scenario we're guarding against.
    os.symlink(str(archive / "target"), str(archive / "2026"))

    with pytest.raises(ValueError, match="not a directory"):
        plan_folder_date_moves(db, fid, str(archive), "%Y/%m")


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Broken symlinks are unusual on Windows and require admin.",
)
def test_plan_folder_date_moves_rejects_dangling_symlink_destination(tmp_path):
    """A rendered date destination that is a dangling symlink must be
    rejected in preflight.

    ``os.path.exists`` follows the link and reports False for a dangling
    symlink, so the older check accepted it and the background job later
    crashed with ``FileExistsError`` inside ``move_photos``' ``makedirs``.
    Use ``os.path.lexists`` so preflight fails cleanly instead.
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    archive = tmp_path / "archive"
    archive.mkdir()
    # Point the symlink at a would-be sibling *inside* the destination
    # root so the traversal safety check doesn't fire first — the
    # scenario we're guarding against is a preflight-accepted dangling
    # link that then trips makedirs's FileExistsError in the worker.
    os.symlink(str(archive / "target"), str(archive / "2026-07-12"))

    with pytest.raises(ValueError, match="not a directory"):
        plan_folder_date_moves(db, fid, str(archive), "%Y-%m-%d")


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Windows doesn't allow '\\' in folder names, so folding '\\' to '/' "
    "in the descendants query is the correct Windows behavior; the leak only "
    "affects POSIX where a literal backslash IS a legal filename character.",
)
def test_plan_folder_date_moves_does_not_leak_slash_siblings_on_posix(tmp_path):
    """Regression: a POSIX folder whose name contains '\\' must not swallow
    a sibling '/'-separated subtree.

    ``/photos/a\\b`` and ``/photos/a/b/nested`` are distinct directories on
    POSIX. If the descendants query folds '\\' to '/' before comparing
    prefixes, the ``/photos/a\\b`` prefix becomes ``/photos/a/b/`` and matches
    every row under ``/photos/a/b/…`` — pulling photos that don't belong to
    the selected folder into the plan (and, worse, into the move that
    executes it).
    """
    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    photos_root = tmp_path / "photos"
    photos_root.mkdir()

    backslash_dir = photos_root / "a\\b"
    backslash_dir.mkdir()
    (backslash_dir / "target.jpg").write_bytes(b"target")

    slash_parent = photos_root / "a"
    slash_parent.mkdir()
    (slash_parent / "b").mkdir()
    slash_nested = slash_parent / "b" / "nested"
    slash_nested.mkdir()
    (slash_nested / "sibling.jpg").write_bytes(b"sibling")

    fid_target = workspace_folders.add_folder(db, str(backslash_dir), name="a\\b")
    fid_nested = workspace_folders.add_folder(db, str(slash_nested), name="nested")
    photo_ingest.add_photo(
        db, folder_id=fid_target, filename="target.jpg", extension=".jpg",
        file_size=6, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=fid_nested, filename="sibling.jpg", extension=".jpg",
        file_size=7, file_mtime=2.0, timestamp="2026-07-13T10:15:00",
    )

    plan = plan_folder_date_moves(
        db, fid_target, str(tmp_path / "archive"), "%Y-%m-%d",
    )

    # Only the photo actually under /photos/a\b appears in the plan.
    planned_ids = {pid for group in plan for pid in group["photo_ids"]}
    assert len(planned_ids) == 1
    only_id = next(iter(planned_ids))
    only_photo = db.photos.get(only_id)
    assert only_photo["filename"] == "target.jpg"


def test_plan_folder_date_moves_matches_descendant_by_case_on_windows(
    tmp_path, monkeypatch,
):
    """Regression: on Windows, tracked descendants whose stored path differs
    from the selected folder only by case must still be picked up by the
    descendants prefix query. Before the fix the query only normalized
    separators (``REPLACE(f.path, '\\', '/')``), so a folder stored as
    ``C:\\Photos`` with a descendant row ``c:\\photos\\2026`` would drop
    the descendant and leave those photos behind.

    Executes on non-Windows hosts by swapping ``move.dates``' ``sys`` for a
    shim that reports ``platform == "win32"`` — patching the real
    ``sys.platform`` would leak into stdlib modules that gate
    Windows-only imports (multiprocessing, etc.).
    """
    import types

    import move as move_mod
    from move import plan_folder_date_moves

    shim = types.SimpleNamespace(platform="win32")
    monkeypatch.setattr(move_mod.dates, "sys", shim)

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    # Rows are stored with mixed case; the actual on-disk paths are used
    # only to satisfy add_folder's isdir check.
    parent_disk = tmp_path / "photos"
    parent_disk.mkdir()
    child_disk = parent_disk / "2026"
    child_disk.mkdir()
    alias_disk = tmp_path / "alias"
    alias_disk.mkdir()
    (parent_disk / "root.jpg").write_bytes(b"root")
    (child_disk / "child.jpg").write_bytes(b"child")
    (alias_disk / "alias.jpg").write_bytes(b"alias")

    # Insert the folder rows directly so we can control the exact case that
    # gets stored — add_folder normalizes through the filesystem.
    parent_fid = workspace_folders.add_folder(db, str(parent_disk), name="photos")
    child_fid = workspace_folders.add_folder(db, str(child_disk), name="2026")
    alias_fid = workspace_folders.add_folder(db, str(alias_disk), name="alias")
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE id = ?",
        ("C:\\Photos", parent_fid),
    )
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE id = ?",
        ("c:\\photos\\2026", child_fid),
    )
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE id = ?",
        ("c:\\PHOTOS", alias_fid),
    )
    db.conn.commit()

    photo_ingest.add_photo(
        db, folder_id=parent_fid, filename="root.jpg", extension=".jpg",
        file_size=4, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=child_fid, filename="child.jpg", extension=".jpg",
        file_size=5, file_mtime=2.0, timestamp="2026-07-13T09:30:00",
    )
    photo_ingest.add_photo(
        db, folder_id=alias_fid, filename="alias.jpg", extension=".jpg",
        file_size=5, file_mtime=3.0, timestamp="2026-07-14T09:30:00",
    )

    # The destination itself is host-OS absolute so os.path.isabs and the
    # traversal check pass under the test runner; only the descendants
    # query needs the Windows-style stored rows to trigger the case-fold
    # branch.
    plan = plan_folder_date_moves(
        db, parent_fid, str(tmp_path / "archive"), "%Y-%m-%d",
    )

    planned_ids = {pid for group in plan for pid in group["photo_ids"]}
    assert len(planned_ids) == 3, (
        "differently-cased descendant and exact alias should be included"
    )


def test_plan_folder_date_moves_matches_case_alias_on_casefolding_posix(
    tmp_path, monkeypatch,
):
    """Case-only aliases on a case-insensitive POSIX volume are descendants."""
    import move as move_mod

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    parent_disk = tmp_path / "Photos"
    child_disk = parent_disk / "2026"
    child_disk.mkdir(parents=True)
    parent_fid = workspace_folders.add_folder(db, str(parent_disk), name="Photos")
    child_fid = workspace_folders.add_folder(db, str(child_disk), name="2026")
    parent_path = str(parent_disk)
    child_alias = str(tmp_path / "photos" / "2026")
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE id = ?",
        (child_alias, child_fid),
    )
    db.conn.commit()
    child_pid = photo_ingest.add_photo(
        db, folder_id=child_fid, filename="child.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )
    # Simulate a case-insensitive POSIX filesystem while retaining the
    # host's POSIX path implementation. Root-scoped fallback in
    # _path_equal_or_descends then folds the case-only alias safely.
    monkeypatch.setattr(move_mod.dates, "_case_insensitive_root", lambda path: "/")

    plan = move_mod.plan_folder_date_moves(
        db, parent_fid, str(tmp_path / "archive"), "%Y-%m-%d",
    )

    assert parent_path != child_alias
    assert [pid for item in plan for pid in item["photo_ids"]] == [child_pid]


def test_plan_folder_date_moves_matches_symlink_alias_descendants_on_posix(
    tmp_path,
):
    """A tracked child stored through a symlink target must still be planned
    as a descendant of the selected folder.

    Regression: on case-sensitive POSIX the descendants query used a raw
    ``substr(f.path, ...)`` prefix, which is false when the selected folder is
    stored as ``/photos/card`` (a symlink to ``/mnt/card``) but the child row
    is stored as ``/mnt/card/day``. Those photos were silently dropped from
    the date-move plan and left behind on disk.
    """
    if sys.platform == "win32":
        pytest.skip("POSIX-only symlink semantics")

    from move import plan_folder_date_moves

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    target_root = tmp_path / "mnt" / "card"
    target_root.mkdir(parents=True)
    (target_root / "day").mkdir()

    alias_root = tmp_path / "photos" / "card"
    alias_root.parent.mkdir(parents=True)
    try:
        os.symlink(target_root, alias_root, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("filesystem does not support symlinks")

    parent_fid = workspace_folders.add_folder(db, str(alias_root), name="card")
    child_fid = workspace_folders.add_folder(db, str(target_root / "day"), name="day")
    child_pid = photo_ingest.add_photo(
        db, folder_id=child_fid, filename="child.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp="2026-07-12T09:30:00",
    )

    plan = plan_folder_date_moves(
        db, parent_fid, str(tmp_path / "archive"), "%Y-%m-%d",
    )

    assert [pid for item in plan for pid in item["photo_ids"]] == [child_pid]


def test_move_photos_allows_incremental_same_stem_siblings(tmp_path):
    """A RAW/JPEG pair may be moved to one destination in separate calls."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    destination = tmp_path / "destination"
    raw = src / "IMG.CR3"
    jpeg = src / "IMG.JPG"
    raw.write_bytes(b"raw")
    jpeg.write_bytes(b"jpeg")
    raw_pid = photo_ingest.add_photo(
        db, folder_id=workspace_folders.add_folder(db, str(src), name="src"),
        filename=raw.name, extension=".cr3", file_size=3, file_mtime=1.0,
    )
    source_fid = db.photos.get(raw_pid)["folder_id"]
    jpeg_pid = photo_ingest.add_photo(
        db, folder_id=source_fid, filename=jpeg.name, extension=".jpg",
        file_size=4, file_mtime=2.0,
    )
    developed = src / "developed"
    developed.mkdir()
    (developed / "IMG.jpg").write_bytes(b"render")

    first = move_photos(db, [raw_pid], str(destination))
    second = move_photos(db, [jpeg_pid], str(destination))

    assert first["moved"] == 1
    assert first["errors"] == []
    assert second["moved"] == 1
    assert second["errors"] == []
    assert (destination / raw.name).read_bytes() == b"raw"
    assert (destination / jpeg.name).read_bytes() == b"jpeg"
    assert not raw.exists()
    assert not jpeg.exists()


def test_move_photos_rejects_unknown_destination_same_stem_origin(tmp_path):
    """A pre-existing same-stem photo is not assumed to be a moved sibling."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    source_fid = workspace_folders.add_folder(db, str(source), name="source")
    destination_fid = workspace_folders.add_folder(db, str(destination), name="destination")
    incoming = source / "IMG.CR3"
    existing = destination / "IMG.JPG"
    incoming.write_bytes(b"unrelated-raw")
    existing.write_bytes(b"existing-jpeg")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=source_fid, filename=incoming.name, extension=".cr3",
        file_size=incoming.stat().st_size, file_mtime=1.0,
    )
    photo_ingest.add_photo(
        db, folder_id=destination_fid, filename=existing.name, extension=".jpg",
        file_size=existing.stat().st_size, file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming.read_bytes() == b"unrelated-raw"
    assert existing.read_bytes() == b"existing-jpeg"
    assert db.photos.get(incoming_pid)["folder_id"] == source_fid


def test_move_photos_provenance_survives_folder_id_reuse(tmp_path):
    """SQLite ``INTEGER PRIMARY KEY`` without AUTOINCREMENT reuses freed
    rowids after ``delete_folder``. Storing the source folder's *id* on
    ``last_move_source_folder_*`` would let a brand-new unrelated folder
    that lands on the same rowid compare equal to a stale reference and
    bypass the same-stem developed-render collision guard. The check must
    use a non-reusable identifier (the source folder's path).
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    original_source = tmp_path / "original"
    destination = tmp_path / "destination"
    original_source.mkdir()
    original_fid = workspace_folders.add_folder(db, str(original_source), name="original")
    original_file = original_source / "IMG.JPG"
    original_file.write_bytes(b"original-jpeg")
    original_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=original_file.name,
        extension=".jpg", file_size=original_file.stat().st_size,
        file_mtime=1.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, original_fid)

    first = move_photos(db, [original_pid], str(destination))
    assert first["moved"] == 1
    assert first["errors"] == []
    dest_fid = db.photos.get(original_pid)["folder_id"]
    assert dest_fid != original_fid

    # Drop the original source folder. SQLite is now free to reuse its
    # rowid on the next folders INSERT.
    catalog_deletion.delete_folder(db, original_fid)

    # Force a rowid collision by inserting a synthetic folder row at the
    # freed id. This mirrors what SQLite would do on the next real
    # add_folder if that id happens to be at max(id)+1.
    replacement_source = tmp_path / "replacement"
    replacement_source.mkdir()
    db.conn.execute(
        "INSERT INTO folders (id, path, name) VALUES (?, ?, ?)",
        (original_fid, str(replacement_source), "replacement"),
    )
    db.conn.commit()
    workspace_folders.add_workspace_folder(db, ws_id, original_fid)

    incoming_file = replacement_source / "IMG.CR3"
    incoming_file.write_bytes(b"replacement-raw")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=incoming_file.name,
        extension=".cr3", file_size=incoming_file.stat().st_size,
        file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    # The replacement folder shares its rowid with the deleted original,
    # but its path is different, so the collision guard must reject the
    # move rather than treat it as a same-source sibling.
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming_file.read_bytes() == b"replacement-raw"
    assert db.photos.get(incoming_pid)["folder_id"] == original_fid


def test_move_photos_provenance_cleared_when_source_folder_deleted(tmp_path):
    """When a source folder is deleted after some of its photos were moved
    out, any destination-photo rows that still reference the deleted path
    via ``last_move_source_folder_path`` must have that provenance cleared.
    Otherwise a new unrelated folder later appearing at the same path — for
    example a removable card re-mounted at ``/Volumes/CARD`` after the old
    scan was dropped — would compare equal to the stale reference and slip
    a same-stem developed-render collision past the guard in
    ``move_photos``.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    reusable_path = tmp_path / "CARD"
    destination = tmp_path / "archive"
    reusable_path.mkdir()
    original_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    original_file = reusable_path / "IMG.JPG"
    original_file.write_bytes(b"original-jpeg")
    original_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=original_file.name,
        extension=".jpg", file_size=original_file.stat().st_size,
        file_mtime=1.0,
    )
    # Add a same-stem sibling that stays behind so the source stem is not
    # drained by the move below — otherwise ``move_photos`` correctly
    # expires the moved row's provenance immediately (covered by
    # ``test_move_photos_provenance_cleared_when_source_stem_drained``)
    # and there is nothing left for ``delete_folder``'s cascade to clear.
    sibling_file = reusable_path / "IMG.NEF"
    sibling_file.write_bytes(b"sibling-raw")
    photo_ingest.add_photo(
        db, folder_id=original_fid, filename=sibling_file.name,
        extension=".nef", file_size=sibling_file.stat().st_size,
        file_mtime=1.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, original_fid)

    first = move_photos(db, [original_pid], str(destination))
    assert first["moved"] == 1
    assert first["errors"] == []
    # The destination row records the source path as provenance while a
    # same-stem sibling remains behind.
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(reusable_path)
    )

    # Drop the original source folder — the on-disk path is still there
    # (imagine the card being re-inserted with different content later),
    # but the earlier scan is gone from the catalog.
    catalog_deletion.delete_folder(db, original_fid)

    # Provenance must be cleared so a new folder at the reused path can't
    # inherit the earlier claim.
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] is None
    )

    # A brand-new folder appears at the same path with an unrelated photo
    # that happens to share the stem.
    replacement_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    workspace_folders.add_workspace_folder(db, ws_id, replacement_fid)
    incoming_file = reusable_path / "IMG.CR3"
    incoming_file.write_bytes(b"replacement-raw")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=replacement_fid, filename=incoming_file.name,
        extension=".cr3", file_size=incoming_file.stat().st_size,
        file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    # The new folder shares the deleted folder's path, but that stale
    # provenance was invalidated on delete, so the collision guard sees an
    # unknown origin for the existing stem and rejects rather than merging
    # unrelated content into one destination folder+stem.
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming_file.read_bytes() == b"replacement-raw"
    assert db.photos.get(incoming_pid)["folder_id"] == replacement_fid


def test_move_photos_provenance_cleared_when_missing_folder_merges_into_existing(tmp_path):
    """When a missing source folder is relocated onto a path already tracked
    by another folder, ``folders.merge_into_existing`` deletes the source folder
    row and frees its old path. Any destination photo still carrying that
    old path in ``last_move_source_folder_path`` must have that provenance
    cleared. Otherwise, a new unrelated folder scanned at that freed path
    later would compare equal to the stale reference in ``move_photos`` and
    slip a same-stem developed-render collision past the guard — the same
    class of bug fixed for ``delete_folder``, applied to the merge path.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    reusable_path = tmp_path / "CARD"
    destination = tmp_path / "archive"
    reusable_path.mkdir()
    original_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    original_file = reusable_path / "IMG.JPG"
    original_file.write_bytes(b"original-jpeg")
    original_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=original_file.name,
        extension=".jpg", file_size=original_file.stat().st_size,
        file_mtime=1.0,
    )
    # Same-stem sibling that stays behind so the source stem is not drained
    # by the move — otherwise ``move_photos`` would clear provenance
    # immediately (covered by the drain test) and the merge cleanup under
    # test would have nothing to clear.
    sibling_file = reusable_path / "IMG.NEF"
    sibling_file.write_bytes(b"sibling-raw")
    photo_ingest.add_photo(
        db, folder_id=original_fid, filename=sibling_file.name,
        extension=".nef", file_size=sibling_file.stat().st_size,
        file_mtime=1.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, original_fid)

    first = move_photos(db, [original_pid], str(destination))
    assert first["moved"] == 1
    assert first["errors"] == []
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(reusable_path)
    )

    # Simulate the missing-folder-merge flow: the original card folder goes
    # missing, then the user relocates that missing entry onto a path that
    # another folder already tracks (e.g. a replacement archive folder).
    target_path = tmp_path / "REPLACEMENT"
    target_path.mkdir()
    target_fid = workspace_folders.add_folder(db, str(target_path), name="REPLACEMENT")
    db.conn.execute(
        "UPDATE folders SET status = 'missing' WHERE id = ?",
        (original_fid,),
    )
    db.conn.commit()
    # Delete the on-disk source directory so folders.relocate's
    # revalidation doesn't refresh the source instead of merging.
    sibling_file.unlink()
    reusable_path.rmdir()

    folder_merges.relocate(db, original_fid, str(target_path))
    db.commit()

    # The original source folder row must be gone (merged into target).
    assert db.conn.execute(
        "SELECT id FROM folders WHERE id = ?", (original_fid,)
    ).fetchone() is None
    # Provenance must be cleared so a new folder at the freed path can't
    # inherit the stale claim.
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] is None
    )

    # A brand-new unrelated folder now appears at the freed path with a
    # same-stem photo but a different extension.
    reusable_path.mkdir()
    replacement_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    workspace_folders.add_workspace_folder(db, ws_id, replacement_fid)
    incoming_file = reusable_path / "IMG.CR3"
    incoming_file.write_bytes(b"replacement-raw")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=replacement_fid, filename=incoming_file.name,
        extension=".cr3", file_size=incoming_file.stat().st_size,
        file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    # The collision guard now sees an unknown origin for the existing stem
    # (provenance was cleared by the merge) and rejects rather than
    # merging unrelated content into one destination folder+stem.
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming_file.read_bytes() == b"replacement-raw"
    assert db.photos.get(incoming_pid)["folder_id"] == replacement_fid


def test_move_provenance_rebased_for_child_cascaded_by_missing_merge(tmp_path):
    """Missing-root merges rebase provenance for surviving child folders."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    old_root = tmp_path / "OLD"
    old_child = old_root / "child"
    old_child.mkdir(parents=True)
    new_root = tmp_path / "NEW"
    new_child = new_root / "child"
    new_child.mkdir(parents=True)
    destination = tmp_path / "archive"

    old_root_id = workspace_folders.add_folder(db, str(old_root), name="OLD")
    child_id = workspace_folders.add_folder(
        db, str(old_child), name="child", parent_id=old_root_id,
    )
    new_root_id = workspace_folders.add_folder(db, str(new_root), name="NEW")

    moved_file = old_child / "IMG.JPG"
    sibling_file = old_child / "IMG.CR3"
    moved_file.write_bytes(b"jpeg")
    sibling_file.write_bytes(b"raw")
    moved_pid = photo_ingest.add_photo(
        db, folder_id=child_id, filename=moved_file.name, extension=".jpg",
        file_size=4, file_mtime=1.0,
    )
    photo_ingest.add_photo(
        db, folder_id=child_id, filename=sibling_file.name, extension=".cr3",
        file_size=3, file_mtime=2.0,
    )

    first = move_photos(db, [moved_pid], str(destination))
    assert first["moved"] == 1
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (moved_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(old_child)
    )

    # The old root is now missing. Relocating it onto an already-tracked
    # root merges the root row while cascading the surviving child row onto
    # the real child directory beneath the target.
    db.conn.execute(
        "UPDATE folders SET status = 'missing' WHERE id IN (?, ?)",
        (old_root_id, child_id),
    )
    db.conn.commit()
    sibling_file.unlink()
    old_child.rmdir()
    old_root.rmdir()

    cascaded = folder_merges.relocate(db, old_root_id, str(new_root))
    db.commit()

    assert cascaded == [{
        "id": child_id,
        "old_path": str(old_child),
        "new_path": str(new_child),
    }]
    assert db.conn.execute(
        "SELECT path, parent_id FROM folders WHERE id = ?", (child_id,),
    ).fetchone()["parent_id"] == new_root_id
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (moved_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(new_child)
    )

    # Reuse the freed old child path with unrelated same-stem content. The
    # rebased provenance must make the destination collision guard reject it.
    old_child.mkdir(parents=True)
    replacement_id = workspace_folders.add_folder(db, str(old_child), name="child")
    incoming = old_child / "IMG.NEF"
    incoming.write_bytes(b"replacement")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=replacement_id, filename=incoming.name, extension=".nef",
        file_size=incoming.stat().st_size, file_mtime=3.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming.exists()
    assert db.photos.get(incoming_pid)["folder_id"] == replacement_id


def test_move_photos_provenance_rebased_when_source_folder_moved(tmp_path):
    """Renaming/moving a source folder via ``moves_merge.move_folder_path`` (e.g. the
    whole-folder move flow) frees the old path for reuse. Without cascading
    the rename into ``photos.last_move_source_folder_path``, a new unrelated
    folder later scanned at the freed path would compare equal to the stale
    stored origin and slip past the same-stem developed-render collision
    guard in ``move_photos``, letting two unrelated destination rows share
    the developed-output lookup by folder+stem. The cascade must rebase the
    stored provenance so it still points at the renamed folder — preserving
    the shared-render relationship with siblings that stay behind — and
    stops matching against any future occupant of the freed path.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    reusable_path = tmp_path / "CARD"
    destination = tmp_path / "archive"
    reusable_path.mkdir()
    original_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    original_file = reusable_path / "IMG.JPG"
    original_file.write_bytes(b"original-jpeg")
    original_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=original_file.name,
        extension=".jpg", file_size=original_file.stat().st_size,
        file_mtime=1.0,
    )
    # Same-stem sibling that stays behind — see analogous note in the
    # source-folder-deleted test above; without it, ``move_photos``
    # correctly expires provenance immediately and the cascade under test
    # has nothing to rebase.
    sibling_file = reusable_path / "IMG.NEF"
    sibling_file.write_bytes(b"sibling-raw")
    photo_ingest.add_photo(
        db, folder_id=original_fid, filename=sibling_file.name,
        extension=".nef", file_size=sibling_file.stat().st_size,
        file_mtime=1.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, original_fid)

    first = move_photos(db, [original_pid], str(destination))
    assert first["moved"] == 1
    assert first["errors"] == []
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(reusable_path)
    )

    # Rename the original source folder in the catalog (mirrors what the
    # whole-folder move flow does before the on-disk directory is moved
    # out). The old path is now free for reuse.
    renamed_path = tmp_path / "CARD.bak"
    reusable_path.rename(renamed_path)
    db.moves_merge.move_folder_path(original_fid, str(renamed_path), new_name="CARD.bak")
    db.commit()

    # The provenance must have been rebased to the new path, not left
    # pointing at the freed one.
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(renamed_path)
    )

    # A brand-new folder appears at the freed path with an unrelated photo
    # that happens to share the stem.
    reusable_path.mkdir()
    replacement_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    workspace_folders.add_workspace_folder(db, ws_id, replacement_fid)
    incoming_file = reusable_path / "IMG.CR3"
    incoming_file.write_bytes(b"replacement-raw")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=replacement_fid, filename=incoming_file.name,
        extension=".cr3", file_size=incoming_file.stat().st_size,
        file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    # The new folder shares the freed path, but the provenance was rebased
    # onto the renamed folder, so the collision guard rejects rather than
    # merging two unrelated content trees onto one destination folder+stem.
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming_file.read_bytes() == b"replacement-raw"
    assert db.photos.get(incoming_pid)["folder_id"] == replacement_fid


def test_move_photos_provenance_cleared_when_source_stem_drained(tmp_path):
    """When the last same-stem sibling is moved out of a source folder, any
    destination rows still carrying that source path in
    ``last_move_source_folder_path`` must have the provenance expired.
    Otherwise a later rescan/import of an unrelated ``IMG.*`` into the same
    source path could match ``existing_origin == src_dir`` in the collision
    guard and slip into the destination, where developed-output lookup is
    keyed by destination folder + stem only and the incoming photo would
    display/export the old row's developed render.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    source_path = tmp_path / "CARD"
    destination = tmp_path / "archive"
    source_path.mkdir()
    src_fid = workspace_folders.add_folder(db, str(source_path), name="CARD")
    src_file = source_path / "IMG.JPG"
    src_file.write_bytes(b"original-jpeg")
    src_pid = photo_ingest.add_photo(
        db, folder_id=src_fid, filename=src_file.name,
        extension=".jpg", file_size=src_file.stat().st_size,
        file_mtime=1.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, src_fid)

    first = move_photos(db, [src_pid], str(destination))
    assert first["moved"] == 1
    assert first["errors"] == []

    # The source folder is now drained of same-stem photos, so the
    # destination row must not still claim that source as its provenance
    # (otherwise a rescan into the same path could inherit its render).
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (src_pid,),
        ).fetchone()["last_move_source_folder_path"] is None
    )

    # A brand-new unrelated photo lands in the same source folder path
    # (imagine a card wiped and re-populated). Its stem happens to match
    # the earlier row, but they don't share a developed render.
    incoming_file = source_path / "IMG.CR3"
    incoming_file.write_bytes(b"replacement-raw")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=src_fid, filename=incoming_file.name,
        extension=".cr3", file_size=incoming_file.stat().st_size,
        file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    # The collision guard now sees an unknown origin for the existing stem
    # (provenance was expired when the source drained) and rejects rather
    # than merging unrelated rows into one destination folder+stem.
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming_file.read_bytes() == b"replacement-raw"
    assert db.photos.get(incoming_pid)["folder_id"] == src_fid


def test_delete_photos_expires_provenance_when_source_stem_drains(tmp_path):
    """Deleting the final source sibling expires moved-row provenance."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    source_path = tmp_path / "CARD"
    destination = tmp_path / "archive"
    source_path.mkdir()
    src_fid = workspace_folders.add_folder(db, str(source_path), name="CARD")
    workspace_folders.add_workspace_folder(db, ws_id, src_fid)

    raw = source_path / "IMG.CR3"
    jpeg = source_path / "IMG.JPG"
    raw.write_bytes(b"raw")
    jpeg.write_bytes(b"jpeg")
    raw_pid = photo_ingest.add_photo(
        db, folder_id=src_fid, filename=raw.name, extension=".cr3",
        file_size=3, file_mtime=1.0,
    )
    jpeg_pid = photo_ingest.add_photo(
        db, folder_id=src_fid, filename=jpeg.name, extension=".jpg",
        file_size=4, file_mtime=2.0,
    )

    first = move_photos(db, [raw_pid], str(destination))
    assert first["moved"] == 1
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (raw_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(source_path)
    )

    deleted = catalog_deletion.delete_photos(db, [jpeg_pid])
    assert deleted["deleted"] == 1
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (raw_pid,),
        ).fetchone()["last_move_source_folder_path"] is None
    )

    jpeg.unlink()
    incoming = source_path / "IMG.NEF"
    incoming.write_bytes(b"replacement")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=src_fid, filename=incoming.name, extension=".nef",
        file_size=incoming.stat().st_size, file_mtime=3.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming.exists()
    assert db.photos.get(incoming_pid)["folder_id"] == src_fid


def test_move_photos_provenance_cleared_across_date_fanout(tmp_path):
    """A single source folder can fan same-stem siblings out to multiple
    date-organized destinations. When the last sibling drains the source,
    the provenance on the earlier siblings (moved to a different date
    destination) must also be expired — otherwise a later unrelated
    ``IMG.*`` reappearing at the source path could slip into whichever
    destination still carries the stale claim.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    source_path = tmp_path / "CARD"
    dest_a = tmp_path / "archive" / "2026-07-19"
    dest_b = tmp_path / "archive" / "2026-07-20"
    source_path.mkdir()
    src_fid = workspace_folders.add_folder(db, str(source_path), name="CARD")
    file_a = source_path / "IMG.JPG"
    file_a.write_bytes(b"jpeg-bytes")
    file_b = source_path / "IMG.CR3"
    file_b.write_bytes(b"raw-bytes")
    pid_a = photo_ingest.add_photo(
        db, folder_id=src_fid, filename=file_a.name, extension=".jpg",
        file_size=file_a.stat().st_size, file_mtime=1.0,
    )
    pid_b = photo_ingest.add_photo(
        db, folder_id=src_fid, filename=file_b.name, extension=".cr3",
        file_size=file_b.stat().st_size, file_mtime=2.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, src_fid)

    # First sibling moves to date A (source still has the other sibling —
    # provenance should be preserved on this call).
    first = move_photos(db, [pid_a], str(dest_a))
    assert first["moved"] == 1
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (pid_a,),
        ).fetchone()["last_move_source_folder_path"] == str(source_path)
    )

    # Second sibling moves to date B and drains the source folder. Both
    # destination rows now need their provenance expired.
    second = move_photos(db, [pid_b], str(dest_b))
    assert second["moved"] == 1
    for pid in (pid_a, pid_b):
        assert (
            db.conn.execute(
                "SELECT last_move_source_folder_path "
                "FROM photos WHERE id = ?",
                (pid,),
            ).fetchone()["last_move_source_folder_path"] is None
        )


def test_move_photos_provenance_rebased_when_missing_folder_relocated(tmp_path):
    """Renaming a missing source folder via ``FolderRepository.relocate`` (the
    "remap missing folder to a new location" flow) frees the old path for
    reuse. Without cascading the rebase into
    ``photos.last_move_source_folder_path``, a later unrelated folder scanned
    at the freed path would compare equal to the stale stored origin and
    slip past the same-stem developed-render collision guard in
    ``move_photos``, letting two unrelated destination rows share the
    developed-output lookup by folder+stem. The cascade must rebase the
    stored provenance onto the new path — preserving the shared-render
    relationship with any sibling that stays behind — and stop matching
    against any future occupant of the freed path.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    reusable_path = tmp_path / "CARD"
    destination = tmp_path / "archive"
    reusable_path.mkdir()
    original_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    original_file = reusable_path / "IMG.JPG"
    original_file.write_bytes(b"original-jpeg")
    original_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=original_file.name,
        extension=".jpg", file_size=original_file.stat().st_size,
        file_mtime=1.0,
    )
    # Same-stem sibling that stays behind so the destination row keeps its
    # provenance after the move — otherwise ``move_photos`` correctly
    # expires it immediately and the ``folders.relocate`` cascade has
    # nothing to rebase.
    sibling_file = reusable_path / "IMG.NEF"
    sibling_file.write_bytes(b"sibling-raw")
    photo_ingest.add_photo(
        db, folder_id=original_fid, filename=sibling_file.name,
        extension=".nef", file_size=sibling_file.stat().st_size,
        file_mtime=1.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, original_fid)

    first = move_photos(db, [original_pid], str(destination))
    assert first["moved"] == 1
    assert first["errors"] == []
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(reusable_path)
    )

    # Mark the folder as missing (its on-disk path is gone) and remap it
    # via ``folders.relocate`` to a fresh location. This is the flow used
    # when a user tells the app "this folder now lives here". The old
    # path is now free for reuse.
    relocated_path = tmp_path / "CARD_RELOCATED"
    reusable_path.rename(relocated_path)
    db.conn.execute(
        "UPDATE folders SET status = 'missing' WHERE id = ?",
        (original_fid,),
    )
    db.conn.commit()
    folder_merges.relocate(db, original_fid, str(relocated_path))
    db.commit()

    # The provenance must have been rebased onto the new path, not left
    # pointing at the freed one.
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(relocated_path)
    )

    # A brand-new unrelated folder appears at the freed path with an
    # unrelated photo whose stem matches.
    reusable_path.mkdir()
    replacement_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    workspace_folders.add_workspace_folder(db, ws_id, replacement_fid)
    incoming_file = reusable_path / "IMG.CR3"
    incoming_file.write_bytes(b"replacement-raw")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=replacement_fid, filename=incoming_file.name,
        extension=".cr3", file_size=incoming_file.stat().st_size,
        file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    # The collision guard rejects the incoming photo because its source
    # path does not match the rebased provenance on the existing
    # destination row.
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming_file.read_bytes() == b"replacement-raw"
    assert db.photos.get(incoming_pid)["folder_id"] == replacement_fid


def test_move_photos_provenance_cleared_when_source_folder_marked_missing(tmp_path):
    """When ``folders.check_health`` flips a folder to ``'missing'`` because
    its on-disk path is gone, the folder row is preserved so a later rescan
    can bring it back — but its stored path is now free for reuse by an
    unrelated mount. ``add_folder``'s ``INSERT OR IGNORE`` maps a fresh scan
    of the same path back onto the surviving folder row, so photos from a
    different card land under the same ``folder_id`` and ``src_dir``. Any
    destination photo still carrying that path in
    ``last_move_source_folder_path`` would then compare equal to the new
    card's ``src_dir`` in ``move_photos`` and slip past the same-stem
    developed-render collision guard, letting two unrelated destination rows
    share the developed-output lookup by folder+stem. The health check must
    invalidate that provenance on the ``ok`` → ``missing`` transition.
    """
    import shutil

    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    reusable_path = tmp_path / "CARD"
    destination = tmp_path / "archive"
    reusable_path.mkdir()
    original_fid = workspace_folders.add_folder(db, str(reusable_path), name="CARD")
    original_file = reusable_path / "IMG.JPG"
    original_file.write_bytes(b"original-jpeg")
    original_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=original_file.name,
        extension=".jpg", file_size=original_file.stat().st_size,
        file_mtime=1.0,
    )
    # A same-stem sibling stays behind so ``move_photos`` does not expire
    # provenance immediately on drain — the sibling-drain path is covered
    # by its own test. This one exercises the health-check cascade.
    sibling_file = reusable_path / "IMG.NEF"
    sibling_file.write_bytes(b"sibling-raw")
    photo_ingest.add_photo(
        db, folder_id=original_fid, filename=sibling_file.name,
        extension=".nef", file_size=sibling_file.stat().st_size,
        file_mtime=1.0,
    )
    workspace_folders.add_workspace_folder(db, ws_id, original_fid)

    first = move_photos(db, [original_pid], str(destination))
    assert first["moved"] == 1
    assert first["errors"] == []
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] == str(reusable_path)
    )

    # The card is ejected — the on-disk directory disappears. The next
    # health-check cycle notices and flips the folder to ``'missing'``.
    # The folder row and its remaining photo rows survive in case the
    # same card returns.
    shutil.rmtree(reusable_path)
    changed = db.folders.check_health()
    db.commit()
    assert changed >= 1
    assert db.conn.execute(
        "SELECT status FROM folders WHERE id = ?", (original_fid,),
    ).fetchone()["status"] == "missing"

    # Provenance pointing at the freed path must have been cleared by the
    # health check — otherwise a different card mounted at the same path
    # later would inherit the earlier scan's claim on the destination
    # developed render.
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (original_pid,),
        ).fetchone()["last_move_source_folder_path"] is None
    )

    # A different card is mounted at the same path and rescanned. INSERT
    # OR IGNORE in ``add_folder`` reuses the surviving folder row for that
    # path, so the new card's photos land under the same ``folder_id`` as
    # the old scan. Without the provenance clear above, ``move_photos``
    # would see the destination stem's stored origin (``/CARD``) equal to
    # this incoming photo's ``src_dir`` (also ``/CARD``) and merge two
    # unrelated developed renders under one destination folder+stem.
    reusable_path.mkdir()
    incoming_file = reusable_path / "IMG.CR3"
    incoming_file.write_bytes(b"replacement-raw")
    incoming_pid = photo_ingest.add_photo(
        db, folder_id=original_fid, filename=incoming_file.name,
        extension=".cr3", file_size=incoming_file.stat().st_size,
        file_mtime=2.0,
    )

    result = move_photos(db, [incoming_pid], str(destination))

    # With provenance cleared, the destination stem is now unknown-origin,
    # so the collision guard rejects the incoming photo instead of
    # silently letting it share the earlier scan's render.
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert incoming_file.read_bytes() == b"replacement-raw"
    assert db.photos.get(incoming_pid)["folder_id"] == original_fid


def test_move_photos_rejects_case_folded_stem_collision(tmp_path, monkeypatch):
    """On case-insensitive destinations (Windows, default macOS APFS), two
    unrelated source folders can contain ``IMG.CR3`` and ``img.NEF`` and
    both originals land in the same date folder. Their ``*.jpg`` developed
    renders both want a case-only variant of the same filename, so exactly
    one wins; the second photo's row would then serve the first's render.
    The same-stem destination collision guard in ``move_photos`` must fold
    the stem to the destination filesystem's case sensitivity before
    consulting the origin map, so this collision is refused up front.
    """
    import move as move_module
    from move import move_photos

    # ``move.photos`` folds render stems with this probe; ``move.paths``
    # asks it again for the tracked-``developed`` check.
    for module in (move_module.photos, move_module.paths):
        monkeypatch.setattr(module, "_is_case_insensitive_path", lambda _: True)

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    source_a = tmp_path / "cardA"
    source_b = tmp_path / "cardB"
    destination = tmp_path / "archive"
    source_a.mkdir()
    source_b.mkdir()

    fid_a = workspace_folders.add_folder(db, str(source_a), name="cardA")
    fid_b = workspace_folders.add_folder(db, str(source_b), name="cardB")
    workspace_folders.add_workspace_folder(db, ws_id, fid_a)
    workspace_folders.add_workspace_folder(db, ws_id, fid_b)

    file_a = source_a / "IMG.CR3"
    file_a.write_bytes(b"raw-a")
    pid_a = photo_ingest.add_photo(
        db, folder_id=fid_a, filename=file_a.name, extension=".cr3",
        file_size=file_a.stat().st_size, file_mtime=1.0,
    )
    file_b = source_b / "img.NEF"
    file_b.write_bytes(b"raw-b")
    pid_b = photo_ingest.add_photo(
        db, folder_id=fid_b, filename=file_b.name, extension=".nef",
        file_size=file_b.stat().st_size, file_mtime=2.0,
    )

    result = move_photos(db, [pid_a, pid_b], str(destination))

    # First photo moves, second is rejected because its case-folded stem
    # collides with the existing destination stem from a different source.
    assert result["moved"] == 1
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    # The winning photo is the one processed first.
    assert db.photos.get(pid_a)["folder_id"] != fid_a
    assert db.photos.get(pid_b)["folder_id"] == fid_b
    assert file_b.read_bytes() == b"raw-b"


def test_move_photos_folds_stems_for_configured_developed_volume(
    tmp_path, monkeypatch,
):
    """A case-folding developed volume governs render stem collisions."""
    import move as move_module
    from move import move_photos

    destination = tmp_path / "case-sensitive-archive"
    developed_dir = tmp_path / "case-folding-developed"
    developed_dir.mkdir()

    def fake_case_probe(path):
        return os.path.normpath(path) == os.path.normpath(developed_dir)

    # ``move.photos`` folds render stems with this probe; ``move.paths``
    # asks it again for the tracked-``developed`` check.
    for module in (move_module.photos, move_module.paths):
        monkeypatch.setattr(module, "_is_case_insensitive_path", fake_case_probe)

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    source_a = tmp_path / "cardA"
    source_b = tmp_path / "cardB"
    source_a.mkdir()
    source_b.mkdir()
    fid_a = workspace_folders.add_folder(db, str(source_a), name="cardA")
    fid_b = workspace_folders.add_folder(db, str(source_b), name="cardB")
    workspace_folders.add_workspace_folder(db, ws_id, fid_a)
    workspace_folders.add_workspace_folder(db, ws_id, fid_b)

    file_a = source_a / "IMG.CR3"
    file_b = source_b / "img.NEF"
    file_a.write_bytes(b"raw-a")
    file_b.write_bytes(b"raw-b")
    pid_a = photo_ingest.add_photo(
        db, folder_id=fid_a, filename=file_a.name, extension=".cr3",
        file_size=file_a.stat().st_size, file_mtime=1.0,
    )
    pid_b = photo_ingest.add_photo(
        db, folder_id=fid_b, filename=file_b.name, extension=".nef",
        file_size=file_b.stat().st_size, file_mtime=2.0,
    )

    result = move_photos(
        db, [pid_a, pid_b], str(destination),
        developed_dir=str(developed_dir),
    )

    assert result["moved"] == 1
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert db.photos.get(pid_a)["folder_id"] != fid_a
    assert db.photos.get(pid_b)["folder_id"] == fid_b
    assert file_b.exists()


def test_move_photos_rejects_same_source_case_only_stem_collision(
    tmp_path, monkeypatch,
):
    """Same-source provenance only permits an exact shared render stem."""
    import move as move_module
    from move import move_photos

    # ``move.photos`` folds render stems with this probe; ``move.paths``
    # asks it again for the tracked-``developed`` check.
    for module in (move_module.photos, move_module.paths):
        monkeypatch.setattr(module, "_is_case_insensitive_path", lambda _: True)

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    source = tmp_path / "case-sensitive-source"
    destination = tmp_path / "case-folding-destination"
    source.mkdir()
    fid = workspace_folders.add_folder(db, str(source), name="source")
    files = {
        "IMG.CR3": b"raw-upper",
        "IMG.JPG": b"jpeg-upper",
        "img.NEF": b"raw-lower",
    }
    pids = {}
    for index, (filename, content) in enumerate(files.items(), start=1):
        path = source / filename
        path.write_bytes(content)
        pids[filename] = photo_ingest.add_photo(
            db, folder_id=fid, filename=filename,
            extension=os.path.splitext(filename)[1].lower(),
            file_size=len(content), file_mtime=float(index),
        )

    first = move_photos(db, [pids["IMG.CR3"]], str(destination))
    assert first["moved"] == 1
    # The exact-stem IMG.JPG sibling keeps the source provenance alive.
    assert (
        db.conn.execute(
            "SELECT last_move_source_folder_path FROM photos WHERE id = ?",
            (pids["IMG.CR3"],),
        ).fetchone()["last_move_source_folder_path"] == str(source)
    )

    result = move_photos(db, [pids["img.NEF"]], str(destination))

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "developed render stem" in result["errors"][0]
    assert (source / "img.NEF").exists()
    assert db.photos.get(pids["img.NEF"])["folder_id"] == fid


def test_move_photos_allows_case_folded_stem_on_case_sensitive_destination(
    tmp_path, monkeypatch,
):
    """The case-folded guard must NOT punish case-sensitive destinations,
    where ``IMG.CR3`` and ``img.NEF`` legitimately coexist as distinct
    files with distinct renders. Both photos should move successfully.
    """
    import move as move_module
    from move import move_photos

    # ``move.photos`` folds render stems with this probe; ``move.paths``
    # asks it again for the tracked-``developed`` check.
    for module in (move_module.photos, move_module.paths):
        monkeypatch.setattr(module, "_is_case_insensitive_path", lambda _: False)

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    source_a = tmp_path / "cardA"
    source_b = tmp_path / "cardB"
    destination = tmp_path / "archive"
    source_a.mkdir()
    source_b.mkdir()

    fid_a = workspace_folders.add_folder(db, str(source_a), name="cardA")
    fid_b = workspace_folders.add_folder(db, str(source_b), name="cardB")
    workspace_folders.add_workspace_folder(db, ws_id, fid_a)
    workspace_folders.add_workspace_folder(db, ws_id, fid_b)

    file_a = source_a / "IMG.CR3"
    file_a.write_bytes(b"raw-a")
    pid_a = photo_ingest.add_photo(
        db, folder_id=fid_a, filename=file_a.name, extension=".cr3",
        file_size=file_a.stat().st_size, file_mtime=1.0,
    )
    file_b = source_b / "img.NEF"
    file_b.write_bytes(b"raw-b")
    pid_b = photo_ingest.add_photo(
        db, folder_id=fid_b, filename=file_b.name, extension=".nef",
        file_size=file_b.stat().st_size, file_mtime=2.0,
    )

    result = move_photos(db, [pid_a, pid_b], str(destination))

    assert result["moved"] == 2
    assert result["errors"] == []


def test_move_photos_refuses_destination_that_is_a_file(tmp_path):
    """Regression: ``os.makedirs(destination, exist_ok=True)`` raises
    ``FileExistsError`` when the path exists as a regular file, so a
    date-organized move that lands on such a path would crash the batch
    with an opaque error. ``move_photos`` must detect that up front and
    return a structured error instead.
    """
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    (src / "photo.jpg").write_bytes(b"x")
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="photo.jpg", extension=".jpg",
        file_size=1, file_mtime=1.0,
    )

    blocked = tmp_path / "blocked"
    blocked.write_bytes(b"not a directory")

    result = move_photos(
        db=db, photo_ids=[pid], destination=str(blocked),
    )

    assert result["moved"] == 0
    assert result["errors"]
    assert any("not a directory" in err for err in result["errors"])
    # The photo row stays at the original folder and the on-disk source
    # file is untouched.
    assert db.photos.get(pid)["folder_id"] == fid
    assert (src / "photo.jpg").exists()
    assert blocked.read_bytes() == b"not a directory"


@pytest.mark.skipif(sys.platform == "win32", reason="symlink setup is POSIX-only")
def test_move_photos_refuses_broken_symlink_destination(tmp_path):
    """The worker returns structured errors for a dangling destination."""
    from move import move_photos

    db = Database(str(tmp_path / "test.db"))
    src = tmp_path / "src"
    src.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name="src")
    photo = src / "photo.jpg"
    photo.write_bytes(b"x")
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename=photo.name, extension=".jpg",
        file_size=1, file_mtime=1.0,
    )
    blocked = tmp_path / "blocked"
    blocked.symlink_to(tmp_path / "disconnected-volume", target_is_directory=True)

    result = move_photos(db, [pid], str(blocked))

    assert result["moved"] == 0
    assert any("not a directory" in error for error in result["errors"])
    assert photo.read_bytes() == b"x"
    assert os.path.lexists(blocked)


def test_relocate_stem_files_cleans_up_partial_copy_on_failure(
    tmp_path, monkeypatch,
):
    """Regression: if ``shutil.copy2`` creates the destination file and
    then fails (full disk, flaky mount), the partial file must be
    removed. Otherwise ``_iter_developed_outputs`` picks up the
    truncated render at the new key and serves it to exports/full-res
    instead of falling back to the intact source or the RAW.
    """
    from export import _relocate_stem_files

    old_dir = tmp_path / "old"
    old_dir.mkdir()
    (old_dir / "img.jpg").write_bytes(b"payload-full-content")
    new_dir = tmp_path / "new"

    def failing_copy2(src, dst, *a, **kw):
        # Simulate a real full-disk / flaky-mount failure: only part of
        # the source bytes make it to the destination before the error.
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        with open(dst, "wb") as fh:
            fh.write(b"partial")
        raise OSError("no space left on device")

    monkeypatch.setattr("export.shutil.copy2", failing_copy2)

    relocated = _relocate_stem_files(
        str(old_dir), str(new_dir), "img", listing_cache={},
        preserve_source=True,
    )
    assert relocated == 0
    # The partial destination file must be gone so the fallback path in
    # _iter_developed_outputs doesn't pick it up.
    assert not (new_dir / "img.jpg").exists()
    # The source render stayed in place.
    assert (old_dir / "img.jpg").read_bytes() == b"payload-full-content"


def test_relocate_stem_files_keeps_complete_copy_when_unlink_fails(
    tmp_path, monkeypatch,
):
    """Regression: on cross-filesystem moves, ``shutil.move`` copies the
    file and then unlinks the source. If only the unlink fails (locked
    source, read-only source dir), the destination is already complete
    and must be preserved — otherwise exports miss the render even
    though we did write it successfully.
    """
    from export import _relocate_stem_files

    old_dir = tmp_path / "old"
    old_dir.mkdir()
    source = old_dir / "img.jpg"
    source.write_bytes(b"payload")
    new_dir = tmp_path / "new"

    real_rename = os.rename
    real_unlink = os.unlink

    def cross_device_rename(src, dst):
        if os.fspath(src) == str(source):
            raise OSError("cross-device rename")
        return real_rename(src, dst)

    def locked_source_unlink(path):
        if os.fspath(path) == str(source):
            raise PermissionError("permission denied removing source")
        return real_unlink(path)

    monkeypatch.setattr(os, "rename", cross_device_rename)
    monkeypatch.setattr(os, "unlink", locked_source_unlink)

    listing_cache = {}
    relocated = _relocate_stem_files(
        str(old_dir), str(new_dir), "img", listing_cache=listing_cache,
        preserve_source=False,
    )
    assert relocated == 1
    # The complete destination copy stays in place so
    # _iter_developed_outputs still finds the render at the new key.
    assert (new_dir / "img.jpg").read_bytes() == b"payload"
    assert source.read_bytes() == b"payload"
    # The listing cache records the successful destination so later
    # same-stem calls can reuse it.
    assert any(v == str(new_dir / "img.jpg")
               for v in listing_cache.values())


def test_move_photos_reports_leftover_companion_not_original(move_env, monkeypatch):
    """When the original is deleted but a companion is left behind, the error
    names the companion and does not claim the original was kept.

    Before the fix every post-commit cleanup failure read "original not
    deleted", which sends the user looking for a duplicate original that is
    not there.
    """
    import move as move_mod

    env = move_env
    original_remove = move_mod.photos.os.remove
    locked = os.path.normcase(os.path.normpath(str(env["src"] / "bird1.xmp")))

    def failing_remove(path):
        if os.path.normcase(os.path.normpath(path)) == locked:
            raise PermissionError("locked by an editor")
        return original_remove(path)

    monkeypatch.setattr(move_mod.photos.os, "remove", failing_remove)

    result = move_mod.move_photos(
        db=env["db"], photo_ids=[env["p1"], env["p2"]],
        destination=str(env["dst"]),
    )

    assert result["moved"] == 2
    assert not (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird1.xmp").exists()
    assert (env["dst"] / "bird1.xmp").exists()
    assert len(result["errors"]) == 1
    error = result["errors"][0]
    assert "original not deleted" not in error
    assert "bird1.xmp" in error and "locked by an editor" in error
    assert str(env["src"]) in error


def test_move_photos_original_left_behind_names_kept_companions(move_env, monkeypatch):
    """When the original itself cannot be deleted, the error says so and
    that its companions were left at the source with it."""
    import move as move_mod

    env = move_env
    original_remove = move_mod.photos.os.remove
    locked = os.path.normcase(os.path.normpath(str(env["src"] / "bird1.jpg")))

    def failing_remove(path):
        if os.path.normcase(os.path.normpath(path)) == locked:
            raise PermissionError("locked by an editor")
        return original_remove(path)

    monkeypatch.setattr(move_mod.photos.os, "remove", failing_remove)

    result = move_mod.move_photos(
        db=env["db"], photo_ids=[env["p1"]], destination=str(env["dst"]),
    )

    assert result["moved"] == 1
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird1.xmp").exists()
    assert len(result["errors"]) == 1
    error = result["errors"][0]
    assert "original" in error and "locked by an editor" in error
    assert "bird1.xmp" in error


def test_move_photos_original_left_behind_still_names_companions_when_stat_fails(
    move_env, monkeypatch,
):
    """When the source directory or mount is inaccessible, ``os.path.isfile``
    on a companion silently returns False even though the companion is still
    there (we never attempted to delete it on this branch). The error must
    still name the companion as left with the original — otherwise it falsely
    implies only the original remains.
    """
    import move as move_mod

    env = move_env
    original_remove = move_mod.photos.os.remove
    original_isfile = move_mod.photos.os.path.isfile
    locked = os.path.normcase(os.path.normpath(str(env["src"] / "bird1.jpg")))
    xmp_src = os.path.normcase(os.path.normpath(str(env["src"] / "bird1.xmp")))
    # The simulated mount outage only takes effect once the original's
    # delete has been attempted — before that, discovery and copy must see
    # the real filesystem so the companion makes it into ``item.companions``.
    mount_inaccessible = {"flag": False}

    def failing_remove(path):
        if os.path.normcase(os.path.normpath(path)) == locked:
            mount_inaccessible["flag"] = True
            raise PermissionError("source mount inaccessible")
        return original_remove(path)

    def stat_failing_isfile(path):
        # Simulate the stat-failure-swallowed-as-False behaviour of
        # ``os.path.isfile`` on an inaccessible mount. The companion is
        # physically still there — we just copied from it moments ago.
        if (mount_inaccessible["flag"]
                and os.path.normcase(os.path.normpath(path)) == xmp_src):
            return False
        return original_isfile(path)

    monkeypatch.setattr(move_mod.photos.os, "remove", failing_remove)
    monkeypatch.setattr(move_mod.photos.os.path, "isfile", stat_failing_isfile)

    result = move_mod.move_photos(
        db=env["db"], photo_ids=[env["p1"]], destination=str(env["dst"]),
    )

    assert result["moved"] == 1
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird1.xmp").exists()
    assert len(result["errors"]) == 1
    error = result["errors"][0]
    assert "original" in error and "source mount inaccessible" in error
    # The companion must still be reported as left with the original even
    # when isfile() silently returned False for it.
    assert "bird1.xmp" in error


def test_move_photos_reports_cleanup_error_after_commit(move_env, monkeypatch):
    """A post-commit os.remove failure must not roll back the catalog and
    must not abort remaining photos in the batch.

    Before the fix, os.remove on a locked or read-only source file raised
    out of the loop after the ``UPDATE photos`` commit — the catalog for
    the current photo already pointed at the destination, its developed
    render was still under the old folder key, and every subsequent photo
    in the batch was skipped.
    """
    import move as move_mod

    env = move_env

    original_remove = move_mod.photos.os.remove
    target_src = os.path.normcase(os.path.normpath(str(env["src"] / "bird1.jpg")))

    def failing_remove(path):
        if os.path.normcase(os.path.normpath(path)) == target_src:
            raise OSError("permission denied")
        return original_remove(path)

    monkeypatch.setattr(move_mod.photos.os, "remove", failing_remove)

    result = move_mod.move_photos(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=str(env["dst"]),
    )

    # The batch completes: bird1 counts as moved (destination has the file
    # and the catalog is repointed) and bird2 is unaffected. bird1's
    # leftover original is reported as a per-photo error.
    assert result["moved"] == 2
    assert any("bird1.jpg" in err for err in result["errors"])
    assert (env["dst"] / "bird1.jpg").exists()
    assert (env["dst"] / "bird2.jpg").exists()
    # Catalog points at the new folder for both.
    p1_row = env["db"].photos.get(env["p1"])
    p2_row = env["db"].photos.get(env["p2"])
    assert p1_row["folder_id"] == env["fid_dst"]
    assert p2_row["folder_id"] == env["fid_dst"]


def test_move_photos_rebases_developed_before_source_cleanup(
    move_env, monkeypatch,
):
    """Regression: even when os.remove of the source fails, the developed
    render must already be relocated to the new folder key so full-res /
    export lookups don't silently fall back to RAW.
    """
    import move as move_mod
    from export import developed_folder_key

    env = move_env

    developed = env["tmp_path"] / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(env["src"]))
    new_key = developed_folder_key(str(env["dst"]))
    (developed / old_key).mkdir()
    (developed / old_key / "bird1.jpg").write_bytes(b"bird1-dev")

    original_remove = move_mod.photos.os.remove
    target_src = os.path.normcase(os.path.normpath(str(env["src"] / "bird1.jpg")))

    def failing_remove(path):
        if os.path.normcase(os.path.normpath(path)) == target_src:
            raise OSError("permission denied")
        return original_remove(path)

    monkeypatch.setattr(move_mod.photos.os, "remove", failing_remove)

    move_mod.move_photos(
        db=env["db"],
        photo_ids=[env["p1"]],
        destination=str(env["dst"]),
        developed_dir=str(developed),
    )

    # Developed render followed the catalog even though source cleanup
    # blew up mid-loop.
    assert (developed / new_key / "bird1.jpg").read_bytes() == b"bird1-dev"


def test_move_photos_collision_skips(move_env):
    """move_photos reports collision and skips conflicting files."""
    from move import move_photos

    env = move_env
    # Pre-place a file at destination
    (env["dst"] / "bird1.jpg").write_bytes(b"existing")

    result = move_photos(db=env["db"], photo_ids=[env["p1"]], destination=str(env["dst"]))
    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    assert "bird1.jpg" in result["errors"][0]
    # Original still exists
    assert (env["src"] / "bird1.jpg").exists()


def test_move_photos_creates_dest_folder_record(move_env):
    """move_photos creates a new folder DB record if destination folder is new."""
    from move import move_photos

    env = move_env
    new_dst = env["tmp_path"] / "new_dest"
    new_dst.mkdir()

    move_photos(db=env["db"], photo_ids=[env["p1"]], destination=str(new_dst))
    row = env["db"].conn.execute("SELECT id FROM folders WHERE path = ?", (str(new_dst),)).fetchone()
    assert row is not None


def test_move_photos_dest_folder_nests_under_ancestor(move_env):
    """A new destination under an existing folder gets parent_id set to that
    ancestor so it nests in the browse tree instead of floating as a root."""
    from move import move_photos

    env = move_env
    # Destination is a brand-new subfolder of the existing `dst` folder.
    sub_dst = env["dst"] / "sub"
    sub_dst.mkdir()

    move_photos(db=env["db"], photo_ids=[env["p1"]], destination=str(sub_dst))
    row = env["db"].conn.execute(
        "SELECT parent_id FROM folders WHERE path = ?", (str(sub_dst),)
    ).fetchone()
    assert row["parent_id"] == env["fid_dst"]


def test_move_photos_companion_files(move_env):
    """move_photos moves companion (RAW) files alongside the photo."""
    from move import move_photos

    env = move_env
    # Set companion_path on p1
    env["db"].conn.execute("UPDATE photos SET companion_path = 'bird1.nef' WHERE id = ?", (env["p1"],))
    env["db"].conn.commit()
    (env["src"] / "bird1.nef").write_bytes(b"\x00" * 50)

    move_photos(db=env["db"], photo_ids=[env["p1"]], destination=str(env["dst"]))
    assert (env["dst"] / "bird1.nef").exists()
    assert not (env["src"] / "bird1.nef").exists()


def test_move_photos_reports_partial_copy_cleanup_failure(move_env, monkeypatch):
    """A failed companion copy whose partial-copy cleanup also fails stays a
    per-photo error: the rest of the batch moves, the errors already
    collected are kept, and the error names the copy left at the destination.

    Before the fix the cleanup's ``os.remove`` raised out of ``move_photos``,
    aborting the batch with a raw exception and dropping every error it had
    collected.
    """
    import move as move_mod

    env = move_env
    db = env["db"]
    # bird0 is missing on disk, so the batch collects an error before bird1.
    p0 = photo_ingest.add_photo(db, folder_id=env["fid_src"], filename="bird0.jpg",
                                extension=".jpg", file_size=10, file_mtime=0.5)
    db.conn.execute("UPDATE photos SET companion_path = 'bird1.nef' WHERE id = ?",
                    (env["p1"],))
    db.conn.commit()
    (env["src"] / "bird1.nef").write_bytes(b"\x00" * 50)

    real_copy = move_mod.photos._copy_and_verify

    def failing_companion_copy(src, dst):
        if os.path.basename(src) == "bird1.nef":
            raise OSError("share dropped")
        return real_copy(src, dst)

    monkeypatch.setattr(move_mod.photos, "_copy_and_verify", failing_companion_copy)
    original_remove = move_mod.photos.os.remove
    locked = os.path.normcase(os.path.normpath(str(env["dst"] / "bird1.jpg")))

    def failing_remove(path):
        if os.path.normcase(os.path.normpath(path)) == locked:
            raise PermissionError("locked by antivirus")
        return original_remove(path)

    monkeypatch.setattr(move_mod.photos.os, "remove", failing_remove)

    result = move_mod.move_photos(
        db=db, photo_ids=[p0, env["p1"], env["p2"]], destination=str(env["dst"]),
    )

    assert result["moved"] == 1  # bird2 still moved
    assert (env["dst"] / "bird2.jpg").exists()
    errors = result["errors"]
    assert any("bird0.jpg: source file missing" in e for e in errors)
    assert any("bird1.nef" in e and "companion copy failed" in e for e in errors)
    leftover = [e for e in errors if "bird1.jpg" in e and "locked by antivirus" in e]
    assert leftover, errors
    assert str(env["dst"] / "bird1.jpg") in leftover[0]
    # The original and its companion are untouched at the source, and the
    # catalog still points there.
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird1.nef").exists()
    row = db.conn.execute("SELECT folder_id FROM photos WHERE id = ?",
                          (env["p1"],)).fetchone()
    assert row["folder_id"] == env["fid_src"]


def test_move_folder_copies_tree(move_env):
    """move_folder moves entire folder tree preserving structure."""
    from move import move_folder

    env = move_env
    # Create subfolder with file
    sub = env["src"] / "sub"
    sub.mkdir()
    (sub / "nest.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 50)
    fid_sub = workspace_folders.add_folder(env["db"], str(sub), name="sub", parent_id=env["fid_src"])
    photo_ingest.add_photo(env["db"], folder_id=fid_sub, filename="nest.jpg", extension=".jpg",
                        file_size=52, file_mtime=3.0)

    result = move_folder(db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]))
    assert result["moved"] >= 2  # at least bird1 + bird2 from src
    # Subfolder structure preserved
    assert (env["dst"] / "src" / "sub" / "nest.jpg").exists()
    # DB paths updated
    folder = env["db"].conn.execute("SELECT path FROM folders WHERE id = ?", (env["fid_src"],)).fetchone()
    assert folder["path"] == str(env["dst"] / "src")


def test_move_folder_can_rename_during_move(move_env):
    """An explicit destination name moves and renames in one safe operation."""
    from move import move_folder

    env = move_env
    result = move_folder(
        db=env["db"],
        folder_id=env["fid_src"],
        destination=str(env["dst"]),
        destination_name="2026-07-12",
    )

    landing = env["dst"] / "2026-07-12"
    assert result["errors"] == []
    assert (landing / "bird1.jpg").exists()
    assert not env["src"].exists()
    folder = env["db"].conn.execute(
        "SELECT path, name FROM folders WHERE id = ?", (env["fid_src"],)
    ).fetchone()
    assert folder["path"] == str(landing)
    assert folder["name"] == "2026-07-12"


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Windows strips trailing spaces from path components, so a ' shoot ' "
    "directory can't exist on disk — the untrimmed-name invariant is a POSIX concern.",
)
def test_move_folder_no_op_rename_preserves_untrimmed_source_name(tmp_path):
    """A no-op rename lands at the source's raw name — spaces and all.

    When the user leaves the Folder name field unchanged, the UI sends
    ``destination_name=""`` so the backend keeps the source folder name
    verbatim. If move_folder trims that fallback, the copy lands at
    ``/archive/shoot`` while preflight showed ``/archive/ shoot `` — the
    catalog then points at a folder that doesn't match what the user
    approved and could silently merge with a different existing folder.
    """
    from move import move_folder

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src = tmp_path / " shoot "
    src.mkdir()
    (src / "bird.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 100)
    dst = tmp_path / "archive"
    dst.mkdir()

    fid = workspace_folders.add_folder(db, str(src), name=" shoot ")
    photo_ingest.add_photo(db, folder_id=fid, filename="bird.jpg", extension=".jpg",
                 file_size=102, file_mtime=1.0)

    result = move_folder(
        db=db,
        folder_id=fid,
        destination=str(dst),
        destination_name="",
    )

    landing = dst / " shoot "
    assert result["errors"] == []
    assert landing.is_dir()
    assert (landing / "bird.jpg").exists()
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (fid,)
    ).fetchone()
    assert folder["path"] == str(landing)


def test_move_folder_no_op_rename_uses_source_leaf_when_name_missing(tmp_path):
    """A nameless folder row whose path ends in '/' must still land at its leaf.

    Legacy/relocated rows can carry an empty ``name`` alongside a ``path``
    stored with a trailing separator. ``os.path.basename("/photos/shoot/")``
    is ``""``, so without stripping the separator the no-op rename fallback
    collapses to ``""`` and the copy lands directly in the selected parent
    (potentially merging with a different folder). Preflight and
    ``resolve_folder_dest`` already ``rstrip("/\\")`` before basename();
    ``move_folder`` must too.
    """
    from move import move_folder

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src = tmp_path / "shoot"
    src.mkdir()
    (src / "bird.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 100)
    dst = tmp_path / "archive"
    dst.mkdir()

    fid = workspace_folders.add_folder(db, str(src), name="shoot")
    # Simulate a legacy row: blank name, trailing separator on path.
    db.conn.execute(
        "UPDATE folders SET name = '', path = ? WHERE id = ?",
        (str(src) + "/", fid),
    )
    db.conn.commit()

    photo_ingest.add_photo(db, folder_id=fid, filename="bird.jpg", extension=".jpg",
                 file_size=102, file_mtime=1.0)

    result = move_folder(
        db=db,
        folder_id=fid,
        destination=str(dst),
        destination_name="",
    )

    landing = dst / "shoot"
    assert result["errors"] == []
    assert landing.is_dir()
    assert (landing / "bird.jpg").exists()
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (fid,)
    ).fetchone()
    assert folder["path"] == str(landing)


def test_move_folder_rejects_destination_name_with_path_segments(move_env):
    """The rename field cannot escape the separately selected parent."""
    from move import move_folder

    env = move_env
    result = move_folder(
        db=env["db"],
        folder_id=env["fid_src"],
        destination=str(env["dst"]),
        destination_name="../somewhere-else",
    )

    assert result["moved"] == 0
    assert "without slashes" in result["errors"][0]
    assert env["src"].exists()


def test_move_folder_rejects_drive_qualified_destination_name(move_env):
    """A Windows drive-qualified leaf like C:shoot must not escape the parent.

    os.path.join(r"D:\\archive", "C:shoot") returns the drive-relative path
    "C:shoot" on Windows, so accepting a colon-bearing leaf would drop the
    copy — and repoint catalog_path — outside the selected destination.
    """
    from move import move_folder

    env = move_env
    result = move_folder(
        db=env["db"],
        folder_id=env["fid_src"],
        destination=str(env["dst"]),
        destination_name="C:shoot",
    )

    assert result["moved"] == 0
    assert "colons" in result["errors"][0]
    assert env["src"].exists()


def test_normalize_destination_name_rejects_colon():
    """Drive-qualified and colon-containing leaves are rejected everywhere."""
    import pytest
    from move import normalize_destination_name

    for bad in ("C:shoot", "D:\\archive", "foo:bar", ":", "bird:cage/nest"):
        with pytest.raises(ValueError):
            normalize_destination_name(bad)

    # Valid single-component names still pass through.
    assert normalize_destination_name("2026-07-12") == "2026-07-12"
    assert normalize_destination_name("") == ""
    assert normalize_destination_name(None) == ""


def test_move_folder_reports_cleanup_error_after_commit(move_env, monkeypatch):
    """Catalog repoints first, so a post-commit cleanup failure is committed.

    If an original cannot be deleted after moves_merge.move_folder_path has already pointed
    the catalog at the destination, the archive IS published — the files
    exist at the destination and the catalog resolves there. Surfacing
    that as a normal ``errors`` entry would tell the caller the move
    failed (the pipeline reports "results remain in staging") even though
    the data is safely at final_destination and the freshly created
    tracked folder row is in the catalog. Returning ``cleanup_error``
    separately lets callers warn about leftover originals without
    misreporting the move.
    """
    import move as move_mod

    env = move_env

    real_unlink = os.unlink

    def locked_original(path, *args, **kwargs):
        if os.path.dirname(os.fspath(path)) == str(env["src"]):
            raise PermissionError(13, "permission denied")
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(move_mod.source_cleanup.os, "unlink", locked_original)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )
    assert result["errors"] == []
    assert result["moved"] >= 1
    assert "3 copied originals could not be deleted" in result["cleanup_error"]
    assert "permission denied" in result["cleanup_error"]
    assert result["source_leftovers"]["failed_total"] == 3
    assert result["source_leftovers"]["kept_total"] == 0
    assert sorted(os.listdir(env["src"])) == ["bird1.jpg", "bird1.xmp", "bird2.jpg"]
    # Catalog now points at the new destination (commit step ran before
    # the cleanup) — verifying we don't roll that back on the cleanup failure.
    folder = env["db"].conn.execute(
        "SELECT path FROM folders WHERE id = ?", (env["fid_src"],)
    ).fetchone()
    assert folder["path"] == str(env["dst"] / "src")


def test_move_folder_no_cleanup_error_on_clean_run(move_env):
    """When the originals are all removed, ``cleanup_error`` is not present.

    Locks in that the new key is opt-in and the existing happy-path
    return shape is unchanged for the typical case.
    """
    from move import move_folder

    env = move_env
    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )
    assert "cleanup_error" not in result
    assert result["errors"] == []


def test_move_folder_refuses_existing_dest_without_merge(move_env):
    """move_folder refuses an existing destination and preserves originals."""
    from move import move_folder

    env = move_env
    # Pre-create the resolved landing path (dst/src)
    landing = env["dst"] / "src"
    landing.mkdir()

    result = move_folder(db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]))
    assert result["moved"] == 0
    assert result.get("needs_merge") is True
    assert any("already exists" in e for e in result["errors"])
    # Originals untouched
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird2.jpg").exists()


def test_move_folder_merge_resumes(move_env):
    """merge=True copies only missing files into an existing destination,
    verifies, then removes originals and updates the DB path."""
    from move import move_folder

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    # Simulate a partially-completed prior move: bird1 already copied.
    (landing / "bird1.jpg").write_bytes((env["src"] / "bird1.jpg").read_bytes())
    # And a leftover rsync temp file from the interrupted run.
    (landing / ".bird2.jpg.AbCdEf").write_bytes(b"partial")

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["errors"] == []
    # Missing file got copied; both now present at destination
    assert (landing / "bird1.jpg").exists()
    assert (landing / "bird2.jpg").exists()
    # Originals removed
    assert not env["src"].exists()
    # DB path updated to the merged location
    folder = env["db"].conn.execute(
        "SELECT path FROM folders WHERE id = ?", (env["fid_src"],)
    ).fetchone()
    assert folder["path"] == str(landing)


def test_preview_merge_counts_copy_and_skip(move_env):
    """preview_merge classifies every source file (sidecars included) as copy
    or skip by name, matching what rsync --ignore-existing actually does."""
    from move import preview_merge

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    # bird1.jpg already present at the destination -> skip; bird1.xmp and
    # bird2.jpg are missing -> copy.
    (landing / "bird1.jpg").write_bytes((env["src"] / "bird1.jpg").read_bytes())

    preview = preview_merge(str(env["src"]), str(landing))
    assert preview["will_skip"] == 1
    assert preview["will_copy"] == 2
    assert preview["will_block"] == 0
    assert preview["source_total"] == 3


def test_preview_merge_blocks_unverifiable_destination_entries(move_env, tmp_path):
    """A source file whose destination entry is something the post-copy
    verifier rejects — a symlink, a directory, or a path that resolves to
    the same inode as the source — must surface as ``will_block``, not
    ``will_skip``. rsync --ignore-existing would silently skip these by
    name, but _first_missing_source_file then refuses to delete the
    originals and the move aborts with "Verification failed". Reporting
    them as "already present and will be left untouched" would tell the
    user the merge is a no-op resume when it actually wouldn't complete.
    """
    from move import preview_merge

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()

    # bird1.jpg at the destination is a symlink — the verifier's islink
    # check rejects this even when the link target's bytes match.
    real_bird1 = tmp_path / "real_bird1.jpg"
    real_bird1.write_bytes((env["src"] / "bird1.jpg").read_bytes())
    os.symlink(str(real_bird1), str(landing / "bird1.jpg"))

    # bird1.xmp at the destination is a directory, not a file — the
    # verifier's isfile check rejects.
    (landing / "bird1.xmp").mkdir()

    # bird2.jpg missing -> a normal will_copy. Establishes that blocks
    # don't displace genuine copies.
    preview = preview_merge(str(env["src"]), str(landing))
    assert preview["will_block"] == 2
    assert preview["will_copy"] == 1
    assert preview["will_skip"] == 0
    assert preview["source_total"] == 3


def test_preview_merge_blocks_samefile_via_symlinked_parent(move_env, tmp_path):
    """A destination path that resolves to the same inode as the source
    file (e.g. the destination's parent is a symlink back into the source
    tree) is rejected by the verifier's samefile probe. preview_merge must
    classify it as ``will_block`` so the merge dialog doesn't claim the
    merge is a no-op when it would in fact fail to verify and abort.

    The trap this catches: rmtree(src) after a merge that "verified" via
    an aliased destination would destroy the only on-disk copy.
    """
    from move import preview_merge

    env = move_env
    # Add a nested source file that we can reach at the destination via a
    # symlinked parent (not a symlinked leaf — the islink branch already
    # catches that case; samefile guards the parent-alias path).
    sub = env["src"] / "nested"
    sub.mkdir()
    (sub / "bird3.jpg").write_bytes(b"x")

    landing = env["dst"] / "src"
    landing.mkdir()
    # landing/nested -> src/nested: when preview_merge computes dst_file =
    # landing/nested/bird3.jpg, path resolution follows the symlinked
    # parent so the leaf itself is a regular file (islink check is False),
    # but the inode matches the source — the case _first_missing_source_file
    # protects against by calling samefile.
    os.symlink(str(env["src"] / "nested"), str(landing / "nested"))

    dst_leaf = landing / "nested" / "bird3.jpg"
    assert os.path.samefile(str(env["src"] / "nested" / "bird3.jpg"), str(dst_leaf))
    assert not os.path.islink(str(dst_leaf))  # parent is the symlink, not the leaf

    preview = preview_merge(str(env["src"]), str(landing))
    # bird1.jpg, bird1.xmp, bird2.jpg at top-level: all missing -> copy.
    # nested/bird3.jpg: samefile with the source -> blocked.
    assert preview["will_block"] == 1
    assert preview["will_skip"] == 0
    assert preview["will_copy"] == 3
    assert preview["source_total"] == 4


def test_preview_merge_counts_directory_symlinks(move_env, tmp_path):
    """A directory symlink under the source is one transfer item: rsync -a /
    the shutil fallback recreate it as a symlink without descending. Omitting
    it would make the confirm dialog undercount and, for a source that's just
    a symlinked subdir, claim 0 files would transfer."""
    from move import preview_merge

    env = move_env
    # Real directory the symlinked subdir points at — kept outside the source
    # tree so its contents don't count on their own. The number of files it
    # holds is irrelevant: the preview must not descend.
    link_target = tmp_path / "linked_tree"
    link_target.mkdir()
    (link_target / "unused.jpg").write_bytes(b"x")
    os.symlink(str(link_target), str(env["src"] / "extras"))

    landing = env["dst"] / "src"
    landing.mkdir()
    preview = preview_merge(str(env["src"]), str(landing))
    # 3 source files + 1 directory symlink, none present at destination.
    assert preview["will_copy"] == 4
    assert preview["will_skip"] == 0
    assert preview["source_total"] == 4

    # Re-create the symlink at the destination — now the preview must classify
    # it as a skip rather than a copy, mirroring rsync --ignore-existing.
    os.symlink(str(link_target), str(landing / "extras"))
    preview = preview_merge(str(env["src"]), str(landing))
    assert preview["will_copy"] == 3
    assert preview["will_skip"] == 1
    assert preview["source_total"] == 4


def test_preview_merge_copies_source_file_symlinks_with_missing_dest(move_env, tmp_path):
    """Missing source-file symlinks are recreated and accepted by verification."""
    from move import preview_merge

    env = move_env
    # Source file symlink pointing outside the source tree. The link target
    # itself doesn't matter — the merge preserves the link's literal target.
    link_target = tmp_path / "real_bird3.jpg"
    link_target.write_bytes(b"x")
    os.symlink(str(link_target), str(env["src"] / "bird3.jpg"))

    landing = env["dst"] / "src"
    landing.mkdir()
    preview = preview_merge(str(env["src"]), str(landing))
    # 3 plain source files (bird1.jpg, bird1.xmp, bird2.jpg) are missing
    # at the destination, as is the source-file symlink bird3.jpg.
    assert preview["will_copy"] == 4
    assert preview["will_block"] == 0
    assert preview["will_skip"] == 0
    assert preview["source_total"] == 4


def test_preview_merge_is_name_only(move_env):
    """A same-name destination file counts as a skip even when its bytes
    differ — rsync --ignore-existing skips by name, and the differing-content
    case is caught separately as a hard conflict at merge time."""
    from move import preview_merge

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    # Same name, different content: still classified as a skip by the preview.
    (landing / "bird1.jpg").write_bytes(b"totally different bytes")

    preview = preview_merge(str(env["src"]), str(landing))
    assert preview["will_skip"] == 1
    assert preview["will_copy"] == 2


def test_move_folder_merge_never_overwrites_differing_dest_file(move_env):
    """A same-name destination file with DIFFERENT content (different size)
    is a hard conflict: the merge aborts before copying, leaving both the
    destination file and the originals untouched."""
    from move import move_folder

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    # User's own file sharing bird1's name but with different content/size.
    (landing / "bird1.jpg").write_bytes(b"USER DATA - do not clobber")

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("Conflict" in e for e in result["errors"])
    # Pre-existing destination file untouched, originals preserved.
    assert (landing / "bird1.jpg").read_bytes() == b"USER DATA - do not clobber"
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_merge_detects_same_size_different_content(move_env):
    """The dangerous case: a destination file with the SAME size but different
    bytes must still be detected as a conflict (size alone is insufficient),
    so the source is never deleted in favor of the wrong destination bytes."""
    from move import move_folder

    env = move_env
    src_bytes = (env["src"] / "bird1.jpg").read_bytes()
    landing = env["dst"] / "src"
    landing.mkdir()
    # Same length as the source, different content.
    decoy = bytes((b + 1) % 256 for b in src_bytes)
    assert len(decoy) == len(src_bytes) and decoy != src_bytes
    (landing / "bird1.jpg").write_bytes(decoy)

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("Conflict" in e for e in result["errors"])
    # Destination decoy untouched, source preserved (no silent data loss).
    assert (landing / "bird1.jpg").read_bytes() == decoy
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_merge_ignores_differing_finder_metadata(move_env):
    """Finder's .DS_Store differs between a browsed staging folder and the
    archive folder it merges into. That must not refuse the merge: the
    destination keeps its own copy and the source's vanishes with the rest
    of the source tree after the successful merge."""
    from move import move_folder, preview_merge

    env = move_env
    (env["src"] / ".DS_Store").write_bytes(b"source window layout")
    landing = env["dst"] / "src"
    landing.mkdir()
    (landing / ".DS_Store").write_bytes(b"archive window layout")

    preview = preview_merge(str(env["src"]), str(landing))
    assert preview["will_skip"] == 0

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert not result.get("errors"), result
    assert (landing / ".DS_Store").read_bytes() == b"archive window layout"
    assert (landing / "bird1.jpg").exists()
    assert not env["src"].exists()


def test_preview_merge_surfaces_ds_store_symlink(tmp_path):
    """A source ``.DS_Store`` that is a symlink is NOT excluded by
    ``_rsync_finder_metadata_excludes`` — rsync copies it and the verifier
    checks its target. A basename-only skip in
    ``preview_merge`` would report zero copy/skip/block for that entry,
    silently promising the confirm dialog a no-op while the actual job
    still transfers (or fails verifying) the symlink. The predicate must
    match the exclude helper's: only regular non-symlink ``.DS_Store``
    files are discarded here."""
    from move import preview_merge

    src = tmp_path / "src"
    src.mkdir()
    (src / "photo.jpg").write_bytes(b"\xff\xd8")
    real_file = tmp_path / "elsewhere.bin"
    real_file.write_bytes(b"pointed-to")
    try:
        os.symlink(str(real_file), str(src / ".DS_Store"))
    except (OSError, NotImplementedError):
        pytest.skip("Filesystem does not support symlinks")

    landing = tmp_path / "dst"
    landing.mkdir()
    # No destination entry for the symlinked .DS_Store: rsync -a would
    # recreate a matching symlink. Count it as a copy, not a discarded
    # Finder metadata file or an unverifiable entry.
    preview = preview_merge(str(src), str(landing))
    assert preview["will_block"] == 0, preview
    assert preview["will_copy"] == 2, preview  # photo.jpg and the symlink
    assert preview["will_skip"] == 0, preview


def test_rsync_finder_metadata_excludes_targets_only_regular_files(tmp_path):
    """The filter must skip Finder-managed ``.DS_Store`` files without
    dropping same-named directories or symlinks. A pattern-based
    ``--exclude=.DS_Store`` matches every entry type and would silently
    drop those subtrees or links from the transfer, the conflict probe
    and the checksum verify -- ``shutil.rmtree(src_path)`` after a
    "successful" merge would then remove them from the source. rsync's
    filter language can't distinguish entry type, so the helper walks the
    source itself and emits anchored ``--exclude=/<relpath>`` for each
    regular ``.DS_Store`` file only."""
    from move import _rsync_finder_metadata_excludes

    src = tmp_path / "src"
    (src / "sub").mkdir(parents=True)
    (src / ".DS_Store").write_bytes(b"top")
    (src / "sub" / ".DS_Store").write_bytes(b"sub")
    (src / "sub" / "keeper.jpg").write_bytes(b"\xff\xd8")
    # Something else with the same NAME as .DS_Store that must survive: a
    # directory in one place, a symlink-to-directory in another. Both
    # would be swept up by an untyped exclude pattern.
    quirky_dir = src / "quirky"
    quirky_dir.mkdir()
    (quirky_dir / ".DS_Store").mkdir()  # directory named .DS_Store
    (quirky_dir / ".DS_Store" / "keeper.jpg").write_bytes(b"in-dir")
    real_dir = tmp_path / "elsewhere"
    real_dir.mkdir()
    (real_dir / "photo.jpg").write_bytes(b"pointed-to")
    (src / "linked").mkdir()
    try:
        os.symlink(str(real_dir), str(src / "linked" / ".DS_Store"),
                   target_is_directory=True)
    except (OSError, NotImplementedError):
        # Windows without symlink privilege; the other assertions still
        # exercise the file/dir split. Guard so the test remains portable.
        symlink_supported = False
    else:
        symlink_supported = True

    args = _rsync_finder_metadata_excludes(str(src))
    # Every regular .DS_Store file has an anchored, relative-path exclude.
    assert "--exclude=/.DS_Store" in args, args
    assert "--exclude=/sub/.DS_Store" in args, args
    # No pattern-form exclude that would sweep up dirs/symlinks by name.
    assert "--exclude=.DS_Store" not in args, args
    assert "--include=.DS_Store/" not in args, args
    # The directory and (when supported) the symlink share the same
    # basename as the metadata file, but neither is a regular file: they
    # must NOT get an exclude.
    assert "--exclude=/quirky/.DS_Store" not in args, args
    if symlink_supported:
        assert "--exclude=/linked/.DS_Store" not in args, args


def test_rsync_finder_metadata_excludes_missing_source_returns_empty(tmp_path):
    """An absent or non-directory source (a caller passing a path that
    hasn't been created yet, or a file) yields no excludes rather than an
    error. Callers still layer the excludes onto rsync's args safely."""
    from move import _rsync_finder_metadata_excludes

    assert _rsync_finder_metadata_excludes(str(tmp_path / "missing")) == []
    stray_file = tmp_path / "file"
    stray_file.write_text("x")
    assert _rsync_finder_metadata_excludes(str(stray_file)) == []


@pytest.mark.skipif(
    sys.platform == "win32", reason="Windows filenames cannot contain * or ?",
)
def test_rsync_finder_metadata_excludes_escape_wildmatch_metacharacters(tmp_path):
    """When a parent directory's name contains rsync wildmatch
    metacharacters (``*``, ``?``, ``[``, ``\\``), the generated exclude
    must escape them. A bare ``--exclude=/a*/.DS_Store`` would otherwise
    also drop any unrelated ``a<anything>/.DS_Store`` subtree from the
    transfer, the conflict probe and the verify — and the post-merge
    ``shutil.rmtree(src_path)`` would then destroy that neighbor without
    ever copying it. Every wildmatch char in each parent component gets
    a leading backslash so the pattern matches its own literal path."""
    from move import _rsync_finder_metadata_excludes

    src = tmp_path / "src"
    src.mkdir()
    tricky = src / "a*b"
    tricky.mkdir()
    (tricky / ".DS_Store").write_bytes(b"one")
    bracket = src / "c[d]"
    bracket.mkdir()
    (bracket / ".DS_Store").write_bytes(b"two")
    question = src / "q?x"
    question.mkdir()
    (question / ".DS_Store").write_bytes(b"three")

    args = _rsync_finder_metadata_excludes(str(src))
    # Every wildmatch metacharacter in a parent path component is escaped
    # so the exclude matches only its own literal spelling.
    assert "--exclude=/a\\*b/.DS_Store" in args, args
    assert "--exclude=/c\\[d]/.DS_Store" in args, args
    assert "--exclude=/q\\?x/.DS_Store" in args, args
    # A neighbor that would be caught by an unescaped ``a*`` glob must
    # not appear as a target.
    assert "--exclude=/a*/.DS_Store" not in args, args


def test_escape_rsync_pattern_encodes_backslash_as_char_class():
    """A literal backslash in a parent component must be encoded so
    wildmatch matches exactly one on-disk backslash. Doubling to ``\\\\``
    would emit a pattern that matches two literal backslashes when the
    pattern has no other wildcards to trigger wildmatch's escape handling
    (rsync only interprets ``\\`` as an escape when at least one other
    wildcard is present), so a real ``back\\\\slash`` sibling would swap
    places with the intended target ``back\\slash`` and take its
    ``.DS_Store`` subtree with it when the source tree is later removed.
    The character-class form ``[\\\\]`` matches exactly one literal ``\\``
    and its brackets also force wildmatch mode for the other escapes."""
    from move import _escape_rsync_pattern

    # A component with one literal backslash between two letters. The
    # escaped form is a character class matching exactly one backslash.
    assert _escape_rsync_pattern("a\\b") == "a[\\\\]b"
    # A doubled sibling must produce a distinct escape (two character
    # classes), not the same pattern as the single-backslash spelling.
    assert _escape_rsync_pattern("a\\\\b") == "a[\\\\][\\\\]b"
    assert _escape_rsync_pattern("a\\b") != _escape_rsync_pattern("a\\\\b")
    # A plain component is unchanged so uncontroversial paths stay short.
    assert _escape_rsync_pattern("plain") == "plain"


def test_rsync_finder_metadata_excludes_skips_non_regular_ds_store(tmp_path):
    """A FIFO/socket/device named ``.DS_Store`` lands in ``os.walk``'s
    ``files`` list. ``rsync -a`` includes ``-D`` and would recreate it at
    the destination, but an anchored exclude would drop it from the
    transfer, the conflict probe and the checksum verify while the
    post-merge ``shutil.rmtree`` still deletes it from the source. Only
    regular files match Finder's own metadata, so the exclude must skip
    every other entry type."""
    from move import _rsync_finder_metadata_excludes

    if not hasattr(os, "mkfifo"):
        pytest.skip("Platform does not support mkfifo")

    src = tmp_path / "src"
    src.mkdir()
    # A real .DS_Store file in a sibling directory: an exclude MUST be
    # emitted for it so the merge behavior around regular Finder metadata
    # keeps working.
    (src / "ok").mkdir()
    (src / "ok" / ".DS_Store").write_bytes(b"real")
    # A FIFO named .DS_Store: no exclude should be emitted for it.
    fifo_dir = src / "special"
    fifo_dir.mkdir()
    try:
        os.mkfifo(str(fifo_dir / ".DS_Store"))
    except OSError:
        pytest.skip("Filesystem does not support mkfifo")

    args = _rsync_finder_metadata_excludes(str(src))
    assert "--exclude=/ok/.DS_Store" in args, args
    assert "--exclude=/special/.DS_Store" not in args, args


def test_rsync_finder_metadata_exclude_file_writes_patterns_to_tempfile(
        tmp_path):
    """A merge with many ``.DS_Store`` files must not append one
    ``--exclude=`` argv entry per file: on macOS especially, ``execve``'s
    argument-size limit is small enough that a large photo archive can hit
    ``E2BIG`` before rsync starts. The file-form helper writes the same
    anchored patterns to a temp file and passes just
    ``--exclude-from=<path>`` to rsync, so argv stays constant regardless
    of how many files are excluded. This test verifies the file exists
    during the ``with`` block with the expected patterns, and is cleaned
    up on exit."""
    from move import _rsync_finder_metadata_exclude_file

    src = tmp_path / "src"
    (src / "sub").mkdir(parents=True)
    (src / ".DS_Store").write_bytes(b"top")
    (src / "sub" / ".DS_Store").write_bytes(b"sub")
    (src / "sub" / "keeper.jpg").write_bytes(b"\xff\xd8")
    # A directory named .DS_Store must NOT get a pattern — matches the
    # regular-file predicate used by _rsync_finder_metadata_excludes.
    (src / "quirky").mkdir()
    (src / "quirky" / ".DS_Store").mkdir()
    (src / "quirky" / ".DS_Store" / "keeper.jpg").write_bytes(b"in-dir")

    with _rsync_finder_metadata_exclude_file(str(src)) as flags:
        # ``--from0`` + ``--exclude-from=<path>`` — regardless of how many
        # patterns are inside the file, argv stays fixed-size. ``--from0``
        # is required so rsync reads the file as NUL-delimited records
        # (newline is a legal POSIX filename byte, so line-oriented
        # parsing would split ``/foo\nbar/.DS_Store`` into two filters).
        assert flags[0] == "--from0", flags
        assert len(flags) == 2, flags
        prefix = "--exclude-from="
        assert flags[1].startswith(prefix), flags
        exclude_file = flags[1][len(prefix):]
        assert os.path.exists(exclude_file), exclude_file
        with open(exclude_file, "rb") as f:
            body = f.read()
        # Records are separated by NUL and each record ends with NUL, so
        # splitting on NUL yields the patterns plus a trailing empty
        # entry from the final terminator.
        parts = body.split(b"\0")
        assert parts[-1] == b"", parts
        records = [os.fsdecode(p) for p in parts[:-1]]
        # The anchored patterns match the argv form emitted by
        # _rsync_finder_metadata_excludes, minus the ``--exclude=`` prefix.
        assert "/.DS_Store" in records, records
        assert "/sub/.DS_Store" in records, records
        # A .DS_Store directory shares the basename but isn't a regular
        # file, so it must not receive a pattern.
        assert "/quirky/.DS_Store" not in records, records

    # Once the context exits the temp file is removed, so callers never
    # leak per-merge scratch state.
    assert not os.path.exists(exclude_file), exclude_file


def test_rsync_finder_metadata_exclude_file_preserves_newlines_in_filenames(
        tmp_path):
    """A parent directory whose name contains an embedded newline is a
    legal POSIX filename. A line-oriented ``--exclude-from`` would split
    one pattern (e.g. ``/foo\\nbar/.DS_Store``) into two filter records
    (``/foo`` and ``bar/.DS_Store``), causing rsync to exclude an
    unrelated ``/foo`` subtree on both the transfer and the
    ``--checksum`` verify. The ``rmtree`` after the merge would then
    delete the source files that never landed at the destination.

    The exclude file must be NUL-delimited (with ``--from0`` passed to
    rsync), so an embedded newline stays inside one record."""
    from move import _rsync_finder_metadata_exclude_file

    src = tmp_path / "src"
    src.mkdir()
    # Some filesystems (macOS HFS+/APFS) disallow newlines in filenames,
    # so skip cleanly if the fixture can't be created. Every POSIX
    # filesystem we care about here (ext4, xfs, btrfs, tmpfs) allows it.
    weird = src / "foo\nbar"
    try:
        weird.mkdir()
    except OSError:
        pytest.skip("filesystem rejects newlines in filenames")
    (weird / ".DS_Store").write_bytes(b"weird")

    with _rsync_finder_metadata_exclude_file(str(src)) as flags:
        assert flags[0] == "--from0", flags
        prefix = "--exclude-from="
        exclude_file = flags[1][len(prefix):]
        with open(exclude_file, "rb") as f:
            body = f.read()
        parts = body.split(b"\0")
        assert parts[-1] == b"", parts
        records = [os.fsdecode(p) for p in parts[:-1]]
        # The whole path stays inside a single record — the newline is
        # part of the directory name, not a record separator.
        assert "/foo\nbar/.DS_Store" in records, records
        # And it was not split into pieces that could match unrelated
        # subtrees.
        assert "/foo" not in records, records
        assert "bar/.DS_Store" not in records, records


def test_rsync_finder_metadata_exclude_file_empty_tree_yields_no_flags(
        tmp_path):
    """A source tree without any regular ``.DS_Store`` files yields an
    empty flag list and creates no temp file: adding an
    ``--exclude-from=<empty>`` argument would still cost an argv slot for
    a merge that has nothing to exclude, and creating an unused temp file
    every merge is wasteful."""
    from move import _rsync_finder_metadata_exclude_file

    src = tmp_path / "src"
    src.mkdir()
    (src / "photo.jpg").write_bytes(b"\xff\xd8")

    with _rsync_finder_metadata_exclude_file(str(src)) as flags:
        assert flags == [], flags


def test_first_missing_source_file_flags_ds_store_symlink_at_destination(
        tmp_path):
    """A source ``.DS_Store`` that is a symlink is NOT excluded by
    ``_rsync_finder_metadata_excludes`` (which preserves symlinks with that
    name), so rsync tries to transfer it — but ``--ignore-existing`` skips
    it when the destination already has an entry at that path. The
    post-copy verifier must therefore NOT waive the check for the symlink:
    a basename-only skip would authorize deleting the source tree without
    the symlink ever landing at the destination. The exemption applies
    only to REGULAR non-symlink ``.DS_Store`` files."""
    from move import _first_missing_source_file

    src = tmp_path / "src"
    src.mkdir()
    (src / "photo.jpg").write_bytes(b"\xff\xd8")
    real_file = tmp_path / "elsewhere.bin"
    real_file.write_bytes(b"pointed-to")
    try:
        os.symlink(str(real_file), str(src / ".DS_Store"))
    except (OSError, NotImplementedError):
        pytest.skip("Filesystem does not support symlinks")

    dst = tmp_path / "dst"
    dst.mkdir()
    (dst / "photo.jpg").write_bytes(b"\xff\xd8")
    # Destination has a regular .DS_Store (Finder wrote its own layout);
    # the source-side symlink was skipped by rsync --ignore-existing.
    (dst / ".DS_Store").write_bytes(b"archive window layout")

    # Verification must flag the source symlink as missing at the
    # destination so the source tree is not deleted.
    assert _first_missing_source_file(
        str(src), str(dst), is_merge=True) == ".DS_Store"


def test_first_missing_source_file_still_skips_regular_ds_store(tmp_path):
    """The verification exemption for regular-file ``.DS_Store`` still
    applies to merges: the rsync helper excludes those from transfer and
    verify, so a differently-sized destination counterpart -- or none at
    all -- must not be reported as missing and refuse the delete. Guards
    against the symlink-only fix over-tightening the check."""
    from move import _first_missing_source_file

    src = tmp_path / "src"
    src.mkdir()
    (src / "photo.jpg").write_bytes(b"\xff\xd8")
    (src / ".DS_Store").write_bytes(b"source window layout")
    dst = tmp_path / "dst"
    dst.mkdir()
    (dst / "photo.jpg").write_bytes(b"\xff\xd8")
    (dst / ".DS_Store").write_bytes(b"archive window layout, larger")

    assert _first_missing_source_file(
        str(src), str(dst), is_merge=True) is None


def test_first_missing_source_file_fresh_move_verifies_ds_store(tmp_path):
    """A fresh (non-merge) local move with ``verify_contents=True`` reaches
    this verifier too. ``.DS_Store`` is NOT excluded from a fresh move's
    rsync transfer, so the destination must actually hold a matching copy
    before the source is removed -- otherwise a destination ``.DS_Store``
    that disappears between copy and verify would be silently forgiven and
    the source's copy would be lost with the rest of the tree. Without
    ``is_merge=True`` (the caller passes ``dest_exists``), the exemption
    does not apply."""
    from move import _first_missing_source_file

    src = tmp_path / "src"
    src.mkdir()
    (src / "photo.jpg").write_bytes(b"\xff\xd8")
    (src / ".DS_Store").write_bytes(b"source window layout")
    dst = tmp_path / "dst"
    dst.mkdir()
    (dst / "photo.jpg").write_bytes(b"\xff\xd8")
    # Destination .DS_Store went missing after the copy, before verify.

    # Fresh move: verifier must NOT exempt .DS_Store and must report it
    # missing so the source is preserved.
    assert _first_missing_source_file(str(src), str(dst)) == ".DS_Store"

    # Same source and destination, but the caller declares a merge (the
    # rsync path excluded .DS_Store from transfer, so a missing destination
    # copy is expected): the exemption kicks back in.
    assert _first_missing_source_file(
        str(src), str(dst), is_merge=True) is None


def test_find_content_conflict_flags_ds_store_symlink_with_differing_dest(
        tmp_path):
    """A source ``.DS_Store`` that is a symlink to a regular file with
    the SAME size but DIFFERENT bytes than the destination's regular
    ``.DS_Store`` must be caught as a content conflict. A basename-only
    skip here would let the merge proceed: ``_rsync_finder_metadata_excludes``
    keeps ``.DS_Store`` symlinks in the transfer, ``--ignore-existing`` then
    leaves the destination unchanged, and the verifier's size compare
    (``os.path.getsize`` follows the source link) accepts the same-sized
    destination — silently losing the source symlink when the source tree
    is removed. So the exemption applies only to REGULAR non-symlink
    ``.DS_Store`` files."""
    from move import _find_content_conflict

    src = tmp_path / "src"
    src.mkdir()
    (src / "photo.jpg").write_bytes(b"\xff\xd8")
    real_file = tmp_path / "elsewhere.bin"
    real_file.write_bytes(b"aaaaaaaaaa")  # 10 bytes
    try:
        os.symlink(str(real_file), str(src / ".DS_Store"))
    except (OSError, NotImplementedError):
        pytest.skip("Filesystem does not support symlinks")

    dst = tmp_path / "dst"
    dst.mkdir()
    (dst / "photo.jpg").write_bytes(b"\xff\xd8")
    # Same size as the symlink target, different bytes: the size-only
    # verifier would accept this without a content conflict check.
    (dst / ".DS_Store").write_bytes(b"bbbbbbbbbb")

    assert _find_content_conflict(str(src), str(dst)) == ".DS_Store"


def test_find_content_conflict_still_skips_regular_ds_store(tmp_path):
    """The conflict-check exemption for regular-file ``.DS_Store`` still
    applies: the rsync helper drops those from the transfer, the verifier
    exempts them, and a Finder-written difference here is not a photo
    collision. Guards against the symlink-only fix over-tightening the
    check and re-introducing the original bug the merge is meant to
    tolerate."""
    from move import _find_content_conflict

    src = tmp_path / "src"
    src.mkdir()
    (src / "photo.jpg").write_bytes(b"\xff\xd8")
    (src / ".DS_Store").write_bytes(b"source window layout")
    dst = tmp_path / "dst"
    dst.mkdir()
    (dst / "photo.jpg").write_bytes(b"\xff\xd8")
    (dst / ".DS_Store").write_bytes(b"archive window layout")

    assert _find_content_conflict(str(src), str(dst)) is None


def test_move_folder_merge_preserves_directory_named_ds_store(move_env):
    """A source subtree whose directory is literally named ``.DS_Store``
    must survive a merge. ``--exclude=.DS_Store`` alone would match the
    directory too, rsync would silently skip the whole subtree, the
    checksum verify would find nothing to fault, and the post-merge
    ``shutil.rmtree`` on the source would then destroy it."""
    from move import move_folder

    env = move_env
    # A directory named .DS_Store holding a real photo. Unusual on macOS
    # (Finder always writes a file), but nothing on other filesystems
    # prevents it, and a silently-dropped subtree combined with the
    # post-merge source removal would lose data.
    quirky_dir = env["src"] / ".DS_Store"
    quirky_dir.mkdir()
    (quirky_dir / "keeper.jpg").write_bytes(b"\xff\xd8" + b"\x11" * 128)
    (quirky_dir / "extra.xmp").write_text("<xmp/>")
    # Destination exists (merge path). No pre-existing entry named
    # .DS_Store at the destination -- rsync must create the directory.
    landing = env["dst"] / "src"
    landing.mkdir()

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert not result.get("errors"), result
    # The photo nested under the .DS_Store directory must have transferred.
    assert (landing / ".DS_Store").is_dir()
    assert (landing / ".DS_Store" / "keeper.jpg").is_file()
    assert (landing / ".DS_Store" / "keeper.jpg").read_bytes() == \
        b"\xff\xd8" + b"\x11" * 128
    assert (landing / ".DS_Store" / "extra.xmp").is_file()
    # And the source is gone after the successful merge.
    assert not env["src"].exists()


def test_move_folder_merge_preserves_ds_store_directory_symlink(move_env):
    """A source ``.DS_Store`` entry that is a symlink to a directory must
    survive a merge. rsync classifies such an entry as a symlink, not a
    directory, so an ``--include=.DS_Store/`` guard doesn't cover it — a
    pattern-form ``--exclude=.DS_Store`` would then drop it from the
    transfer, the conflict probe and the checksum verify, and the
    post-merge ``shutil.rmtree`` on the source would remove the symlink
    itself. Matches how ``preview_merge`` and the shutil fallback both
    preserve directory symlinks."""
    from move import move_folder

    env = move_env
    # Something for the symlink to point at, outside the src tree so the
    # merge doesn't traverse it as part of the source.
    target_dir = env["tmp_path"] / "linked_target"
    target_dir.mkdir()
    (target_dir / "pointed.jpg").write_bytes(b"link-target")

    linked_parent = env["src"] / "linked"
    linked_parent.mkdir()
    try:
        os.symlink(str(target_dir), str(linked_parent / ".DS_Store"),
                   target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("Filesystem does not support directory symlinks")

    landing = env["dst"] / "src"
    landing.mkdir()

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=True,
    )
    assert not result.get("errors"), result
    # The symlink itself must land at the destination, still pointing at
    # the same target (rsync -a preserves symlinks rather than following
    # them, matching the shutil fallback's os.symlink handling).
    dst_link = landing / "linked" / ".DS_Store"
    assert dst_link.is_symlink(), (
        "the .DS_Store symlink must land at the destination, not be dropped"
    )
    link_target = os.readlink(str(dst_link))
    if sys.platform == "win32":
        # Windows reports the substitute name, which carries the \\?\ prefix.
        link_target = link_target.removeprefix("\\\\?\\")
    assert link_target == str(target_dir)
    # And the source is gone after the successful merge (a lingering
    # source symlink would mean the merge only pretended to carry it).
    assert not env["src"].exists()


def test_move_folder_failed_merge_preserves_source_finder_metadata(move_env):
    """When a merge is refused (a real photo collision), the source
    ``.DS_Store`` must be left in place along with the rest of the source.
    The failure path reports ``moved: 0`` and preserves originals, and a
    silent pre-scrub of Finder metadata would contradict that guarantee —
    the user could not re-run without re-recording their window layout."""
    from move import move_folder

    env = move_env
    (env["src"] / ".DS_Store").write_bytes(b"source window layout")
    landing = env["dst"] / "src"
    landing.mkdir()
    (landing / ".DS_Store").write_bytes(b"archive window layout")
    # A real photo collision cancels the merge with nothing changed.
    src_bytes = (env["src"] / "bird1.jpg").read_bytes()
    decoy = bytes((b + 1) % 256 for b in src_bytes)
    (landing / "bird1.jpg").write_bytes(decoy)

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("Conflict" in e for e in result["errors"])
    # Nothing changed on either side, including Finder metadata.
    assert (env["src"] / ".DS_Store").read_bytes() == b"source window layout"
    assert (env["src"] / "bird1.jpg").exists()
    assert (landing / ".DS_Store").read_bytes() == b"archive window layout"
    assert (landing / "bird1.jpg").read_bytes() == decoy


def test_move_folder_merge_refuses_tracked_destination(move_env):
    """Merging into a destination Vireo already tracks as a folder is refused
    (a correct tracked-tree merge is out of scope and would dangle descendant
    paths). Originals are preserved."""
    from move import move_folder

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    for fn in ("bird1.jpg", "bird1.xmp", "bird2.jpg"):
        (landing / fn).write_bytes((env["src"] / fn).read_bytes())
    # Destination already exists as its own folder row in the DB.
    workspace_folders.add_folder(env["db"], str(landing), name="src")

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    # Source intact.
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_merge_refuses_tracked_descendant(move_env):
    """A tracked folder *below* the (untracked) destination must also block the
    merge — its path would collide when the source's children cascade onto it."""
    from move import move_folder

    env = move_env
    landing = env["dst"] / "src"
    (landing / "sub").mkdir(parents=True)
    # A tracked folder below the destination root.
    workspace_folders.add_folder(env["db"], str(landing / "sub"), name="sub")

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_refuses_destination_inside_tracked_ancestor(move_env):
    """Moving into a subfolder of a tracked root would create overlapping roots."""
    from move import move_folder

    env = move_env
    destination = env["dst"] / "Archive"

    result = move_folder(
        db=env["db"],
        folder_id=env["fid_src"],
        destination=str(destination),
        reject_tracked_ancestor=True,
    )

    assert result["moved"] == 0
    assert any("inside a folder Vireo already manages" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()
    assert not destination.exists()


def test_move_folder_refuses_tracked_merge_by_default(move_env):
    """Regression guard: without allow_tracked_merge, merging into a tracked
    destination is still refused (default behaviour byte-for-byte unchanged)."""
    from move import move_folder

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    for fn in ("bird1.jpg", "bird1.xmp", "bird2.jpg"):
        (landing / fn).write_bytes((env["src"] / fn).read_bytes())
    # Destination already exists as its own folder row in the DB.
    workspace_folders.add_folder(env["db"], str(landing), name="src")

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=True,
    )
    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    # Source intact — nothing merged.
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_merges_into_tracked_when_allowed(move_env):
    """With allow_tracked_merge=True the staged tree's files land in the
    existing archive on disk, the result reports merge counts, and the catalog
    has no leftover staged folder rows (they fold into the archive)."""
    from move import move_folder

    env = move_env
    db = env["db"]

    # The archive destination is the path the staged 'src' folder lands at when
    # placed inside 'dst' (move_folder preserves the source folder name).
    landing = env["dst"] / "src"
    landing.mkdir()
    # Prior shoot already in the archive on disk + in the catalog as a tracked
    # workspace-root folder.
    (landing / "prior.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 50)
    fid_archive = workspace_folders.add_folder(db, str(landing), name="src")
    photo_ingest.add_photo(db, folder_id=fid_archive, filename="prior.jpg", extension=".jpg",
                 file_size=52, file_mtime=3.0)

    staged_prefix = str(env["src"])

    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=True, allow_tracked_merge=True,
    )

    assert result["errors"] == []
    assert result["moved"] >= 1
    # Staged files merged onto disk into the existing archive.
    assert (landing / "bird1.jpg").exists()
    assert (landing / "bird2.jpg").exists()
    assert (landing / "prior.jpg").exists()
    # Staging cleaned up.
    assert not env["src"].exists()

    # Merge counts surfaced. The two staged photos fold into the existing
    # archive folder; the prior photo is untouched.
    assert result["merged_into_existing"] == str(landing)
    merge = result["merge"]
    assert merge["new_photos"] == 2
    assert merge["merged_folders"] >= 1
    assert merge["already_present"] == 0

    # No leftover staged folder rows — the staged tree folded into the archive.
    assert db.conn.execute(
        "SELECT 1 FROM folders WHERE path LIKE ?", (staged_prefix + "%",)
    ).fetchone() is None
    # The archive folder now holds all three photos under one row.
    names = {r["filename"] for r in db.conn.execute(
        "SELECT filename FROM photos WHERE folder_id = ?", (fid_archive,))}
    assert names == {"prior.jpg", "bird1.jpg", "bird2.jpg"}


def test_move_folder_merge_alias_destination_uses_stored_tracked_path(
        move_env, monkeypatch):
    """Regression: when the archive destination is a symlink/case-only alias of
    an already-tracked folder, the exact-overlap merge must reconcile onto the
    STORED tracked path, not the aliased ``catalog_path``. Otherwise
    ``merge_staged_tree_into_archive``'s exact ``WHERE path = ?`` lookups miss
    the existing row and create a SECOND folder row for the same on-disk
    archive.

    Simulated on Linux the same way as the case-alias refusal tests:
      1. Symlink so two distinct path strings share an inode.
      2. realpath/normcase patched to no-ops so the string-based tracked check
         misses and the samefile fallback in ``_path_equal_or_descends`` folds
         the alias to the tracked row.
    """
    from move import move_folder

    env = move_env
    db = env["db"]

    # The real archive folder, tracked at its real path with a prior shoot.
    real_dst = env["tmp_path"] / "realdst"
    landing = real_dst / "src"
    landing.mkdir(parents=True)
    (landing / "prior.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 50)
    fid_archive = workspace_folders.add_folder(db, str(landing), name="src")
    photo_ingest.add_photo(db, folder_id=fid_archive, filename="prior.jpg", extension=".jpg",
                 file_size=52, file_mtime=3.0)

    alias_dst = env["tmp_path"] / "alias_dst"
    try:
        os.symlink(str(real_dst), str(alias_dst))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    monkeypatch.setattr(os.path, "realpath", lambda p: p)
    monkeypatch.setattr(os.path, "normcase", lambda p: p)

    # destination=alias_dst → resolved dest = alias_dst/src, an alias of the
    # tracked realdst/src. The merge is accepted (exact overlap via samefile)
    # and must fold into the existing row, not create a second one.
    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(alias_dst),
        merge=True, allow_tracked_merge=True,
    )

    assert result["errors"] == []
    # The reconciliation base is the STORED tracked path, so the existing
    # archive row absorbs the staged photos — exactly ONE folder row for the
    # on-disk archive, no alias-path duplicate.
    archive_rows = db.conn.execute(
        "SELECT id FROM folders WHERE path = ?", (str(landing),)
    ).fetchall()
    assert len(archive_rows) == 1
    assert archive_rows[0]["id"] == fid_archive
    # No folder row was created under the alias path.
    assert db.conn.execute(
        "SELECT 1 FROM folders WHERE path = ?", (str(alias_dst / "src"),)
    ).fetchone() is None
    # All three photos live under the single archive row.
    names = {r["filename"] for r in db.conn.execute(
        "SELECT filename FROM photos WHERE folder_id = ?", (fid_archive,))}
    assert names == {"prior.jpg", "bird1.jpg", "bird2.jpg"}
    # Staging folded away.
    assert not env["src"].exists()


def test_move_folder_ancestor_merge_reconciles_onto_stored_ancestor(
        move_env, monkeypatch):
    """Regression: when the destination sits INSIDE a tracked folder that was
    matched via a symlink or case-only alias, the ancestor-merge branch must
    rebase the reconciliation onto the STORED ancestor path, not the
    aliased ``catalog_path``. Otherwise ``merge_staged_tree_into_archive``'s
    exact ``WHERE path = ?`` parent lookups miss the stored ancestor row and
    land the staged root under an alias-prefixed path with ``parent_id=NULL``,
    spawning a parallel row set outside the managed archive tree.

    Simulated on Linux the same way as
    ``test_move_folder_merge_alias_destination_uses_stored_tracked_path``:
    a symlink so two path strings share an inode, plus ``realpath``/
    ``normcase`` patched to no-ops so ``_tracked_destination_ancestor`` misses
    the string-prefix check and falls into the samefile walk-up.
    """
    from move import move_folder

    env = move_env
    db = env["db"]

    # Real tracked ancestor archive with no rows below it yet.
    real_archive = env["tmp_path"] / "realarch"
    real_archive.mkdir()
    fid_ancestor = workspace_folders.add_folder(db, str(real_archive), name="realarch")

    # Alias destination pointing at the same on-disk directory.
    alias_archive = env["tmp_path"] / "aliasarch"
    try:
        os.symlink(str(real_archive), str(alias_archive))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    monkeypatch.setattr(os.path, "realpath", lambda p: p)
    monkeypatch.setattr(os.path, "normcase", lambda p: p)

    # destination=alias_archive -> resolved dest = alias_archive/src. The
    # ancestor probe only matches ``real_archive`` via the samefile walk-up,
    # so ``catalog_path`` is the alias-prefixed ``alias_archive/src``.
    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(alias_archive),
        reject_tracked_ancestor=True, allow_tracked_merge=True,
    )

    assert result["errors"] == []
    assert result["merged_into_existing"] == str(real_archive)

    # The staged folder was reconciled onto STORED ancestor + "src", NOT the
    # alias-prefixed ``aliasarch/src``.
    stored_landing = str(real_archive / "src")
    alias_landing = str(alias_archive / "src")
    stored_row = db.conn.execute(
        "SELECT id, parent_id FROM folders WHERE path = ?", (stored_landing,)
    ).fetchone()
    assert stored_row is not None
    # Parent resolves to the stored ancestor row — not NULL (which would
    # mean an alias-prefixed row floating outside the managed tree).
    assert stored_row["parent_id"] == fid_ancestor
    # No alias-prefixed row was created.
    assert db.conn.execute(
        "SELECT 1 FROM folders WHERE path = ?", (alias_landing,)
    ).fetchone() is None
    # Files land on disk under the real archive (same inode either way).
    assert (real_archive / "src" / "bird1.jpg").exists()
    assert (real_archive / "src" / "bird2.jpg").exists()


def test_move_folder_merge_relocates_developed_dir_onto_reconciled_base(
        move_env, monkeypatch):
    """Regression: on the exact-overlap merge path with a symlink/case-only
    alias destination, ``developed_folder_key`` hashes the STORED tracked
    path (that's what the catalog stores after reconciliation), so the
    developed-dir relocation must move outputs onto the same reconciled
    base. Relocating onto the aliased ``catalog_path`` would leave renders
    under a hash exports never read from, silently falling back to RAW
    after import.
    """
    from export import developed_folder_key
    from move import move_folder

    env = move_env
    db = env["db"]

    # Real archive folder, tracked at its real path.
    real_dst = env["tmp_path"] / "realdst2"
    landing = real_dst / "src"
    landing.mkdir(parents=True)
    fid_archive = workspace_folders.add_folder(db, str(landing), name="src")

    alias_dst = env["tmp_path"] / "alias_dst2"
    try:
        os.symlink(str(real_dst), str(alias_dst))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    # Pre-existing developed subdir keyed off the STAGED source path (that's
    # where renders lived before this move ran). Also pre-create the target
    # keyed off the ALIAS so a bug that relocates onto the alias would look
    # correct on disk but rot the export path — force the assertion to
    # distinguish "moved to alias key" from "moved to stored key".
    developed = env["tmp_path"] / "developed"
    developed.mkdir()
    old_key = developed_folder_key(str(env["src"]))
    (developed / old_key).mkdir()
    (developed / old_key / "bird1.jpg").write_bytes(b"developed-bytes")

    monkeypatch.setattr(os.path, "realpath", lambda p: p)
    monkeypatch.setattr(os.path, "normcase", lambda p: p)

    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(alias_dst),
        merge=True, allow_tracked_merge=True,
        developed_dir=str(developed),
    )
    assert result["errors"] == []

    # The developed subdir moved to the STORED-path key (what export reads
    # from the catalog after reconciliation), not the alias-path key.
    stored_key = developed_folder_key(str(landing))
    alias_key = developed_folder_key(str(alias_dst / "src"))
    assert stored_key != alias_key
    assert (developed / stored_key / "bird1.jpg").read_bytes() == b"developed-bytes"
    assert not (developed / alias_key).exists()
    # Old (staged-path) key is gone.
    assert not (developed / old_key).exists()
    # Catalog still has one archive row — the stored one.
    assert db.conn.execute(
        "SELECT COUNT(*) c FROM folders WHERE path = ?", (str(landing),)
    ).fetchone()["c"] == 1
    assert db.conn.execute(
        "SELECT id FROM folders WHERE path = ?", (str(landing),)
    ).fetchone()["id"] == fid_archive


def test_move_folder_refuses_descendant_tracked_overlap_even_when_merging(move_env):
    """Regression: ``allow_tracked_merge`` must only accept the "tracked row
    IS the destination" case, not a tracked row that sits STRICTLY BELOW the
    resolved destination. The descendant case is "wrap a fresh parent around
    an existing tracked subtree" (e.g. ``/Photos/USA/2024`` scanned as its
    own workspace root, then a fresh staged tree lands at ``/Photos/USA``);
    the reconciliation would rebase the staged tree onto the wrapper path
    while leaving the pre-existing tracked descendant's parentage untouched,
    creating two overlapping catalog subtrees managing the same on-disk area.
    Refuse before any copy — same guard as the default-off case."""
    from move import move_folder

    env = move_env
    db = env["db"]

    # Landing resolves to <dst>/src. Register a tracked row STRICTLY BELOW
    # that landing so ``_tracked_destination_overlap`` returns a descendant
    # (not an exact match). The row doesn't need to exist on disk — the
    # overlap probe is folder-row based.
    landing = env["dst"] / "src"
    inner = landing / "existing-shoot"
    inner_fid = workspace_folders.add_folder(db, str(inner), name="existing-shoot")

    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=True, allow_tracked_merge=True,
    )
    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    # Source intact — the guard fires before any copy or delete.
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird2.jpg").exists()
    # Landing was never materialized and no wrapper folder row was created
    # for it. The pre-existing tracked descendant row is untouched.
    assert not landing.exists()
    assert db.conn.execute(
        "SELECT 1 FROM folders WHERE path = ?", (str(landing),)
    ).fetchone() is None
    assert db.conn.execute(
        "SELECT id FROM folders WHERE path = ?", (str(inner),)
    ).fetchone()["id"] == inner_fid


def test_tracked_destination_overlap_prefers_exact_match_over_descendant(move_env):
    """Regression: when both an exact-match tracked row (destination itself)
    and a strict-descendant tracked row exist, ``_tracked_destination_overlap``
    must return the EXACT match. Without the preference, SQLite returns rows in
    arbitrary order (insertion / rowid by default); a descendant row inserted
    BEFORE its later-scanned parent would come back first, and the caller's
    ``tracked_is_destination`` check would then reject the exact-match merge as
    the unsupported "wrap around a tracked subfolder" case."""
    from move import _tracked_destination_overlap

    env = move_env
    db = env["db"]
    landing = env["dst"] / "src"

    # Insert the DESCENDANT row first so a plain unordered scan returns it
    # before the exact-match row that arrives later. Neither row needs to
    # exist on disk — the overlap probe is folder-row based.
    desc_fid = workspace_folders.add_folder(db, str(landing / "existing-shoot"),
                             name="existing-shoot")
    exact_fid = workspace_folders.add_folder(db, str(landing), name="src")
    # Confirm the intended insertion order (descendant has the lower rowid,
    # so a naive SELECT would hit it first).
    assert desc_fid < exact_fid

    row = _tracked_destination_overlap(db, env["fid_src"], str(landing))
    assert row is not None
    assert row["id"] == exact_fid
    assert row["path"] == str(landing)


def test_move_folder_accepts_exact_tracked_merge_despite_descendant_row(move_env):
    """End-to-end regression for the ordering fix: ``move_folder`` with
    ``allow_tracked_merge=True`` must accept an EXACT tracked destination
    (destination IS the tracked row) even when a strict-descendant tracked row
    also exists and was inserted first. Before the exact-match preference in
    ``_tracked_destination_overlap`` the descendant row could be returned first
    and get treated as the unsupported "wrap" case, refusing the merge."""
    from move import move_folder

    env = move_env
    db = env["db"]
    landing = env["dst"] / "src"
    landing.mkdir()

    # Descendant tracked row first (lower rowid than the exact-match row),
    # then the exact-match row for the landing path itself.
    workspace_folders.add_folder(db, str(landing / "existing-shoot"), name="existing-shoot")
    fid_archive = workspace_folders.add_folder(db, str(landing), name="src")

    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=True, allow_tracked_merge=True,
    )
    # The exact-match tracked row means this is the accept-as-merge case, NOT
    # the descendant-only "wrap" case. Merge succeeds, no errors.
    assert result["errors"] == []
    merge = result.get("merge")
    assert merge is not None
    # Two staged photos, neither collides with anything in the empty archive:
    # both become newly-archived rows.
    assert merge["new_photos"] == 2
    # The two staged photos are now catalog-parented on the archive folder.
    assert db.conn.execute(
        "SELECT COUNT(*) c FROM photos WHERE folder_id = ?",
        (fid_archive,),
    ).fetchone()["c"] == 2


def test_move_folder_merge_moved_excludes_already_present(move_env):
    """On the merge path, identical-filename collisions are dropped as
    ``already_present`` and must NOT be counted in ``result['moved']``.
    ``moved`` reflects photos actually added to the archive
    (== merge['new_photos']), not every staged source photo."""
    from move import move_folder

    env = move_env
    db = env["db"]

    # The staged 'src' folder lands at <dst>/src. Pre-seed that archive folder
    # with a byte-identical copy of one staged photo (bird1.jpg) so it collides
    # by filename AND content -> dropped as already_present (rsync
    # --ignore-existing keeps the archive copy; the catalog drops the staged
    # row). bird1.jpg in the fixture is b"\xff\xd8" + b"\x00"*100.
    landing = env["dst"] / "src"
    landing.mkdir()
    identical_bytes = (env["src"] / "bird1.jpg").read_bytes()
    (landing / "bird1.jpg").write_bytes(identical_bytes)
    fid_archive = workspace_folders.add_folder(db, str(landing), name="src")
    # Matching ``file_hash`` on both sides is required for the merge to
    # treat the collision as real (see merge_staged_tree_into_archive's
    # hash-only invariant — size alone can't distinguish a real collision
    # from a rsync-copied phantom in the post-copy path). Pre-seed both
    # rows with the same hash, and stamp the staged fixture row with it
    # too so the drop path fires.
    photo_ingest.add_photo(db, folder_id=fid_archive, filename="bird1.jpg", extension=".jpg",
                 file_size=len(identical_bytes), file_mtime=3.0,
                 file_hash="BIRD1HASH")
    db.conn.execute(
        "UPDATE photos SET file_hash = ? WHERE folder_id = ? AND filename = ?",
        ("BIRD1HASH", env["fid_src"], "bird1.jpg"),
    )
    db.conn.commit()

    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=True, allow_tracked_merge=True,
    )

    assert result["errors"] == []
    merge = result["merge"]
    # bird1.jpg collides (identical) -> already_present; bird2.jpg is new.
    assert merge["already_present"] >= 1
    assert merge["new_photos"] == 1
    # moved must exclude the already_present photo.
    assert result["moved"] == merge["new_photos"]
    # The archive still has exactly one bird1.jpg row (no duplicate).
    assert db.conn.execute(
        "SELECT COUNT(*) c FROM photos WHERE folder_id = ? AND filename = ?",
        (fid_archive, "bird1.jpg"),
    ).fetchone()["c"] == 1


def test_move_folder_merge_reports_dropped_ids_for_cache_cleanup(move_env):
    """Regression: cached thumbnails/previews/working copies are keyed by
    ``photos.id``. When the merge drops a staged photo as
    ``already_present``, the freed rowid would leave orphan cache files on
    disk (SQLite reuses rowids, so a future import that lands on the same
    id inherits stale imagery). ``move_folder`` must surface the freed
    staged ids at ``result['dropped_photo_ids']`` so the pipeline archive
    stage can hand them to ``cleanup_cached_files_for_deleted_photos``.

    Kept OFF ``result['merge']`` — that dict is serialized into the
    archive-stage summary/API payload, and internal photo ids are not
    part of the user-facing shape."""
    from move import move_folder

    env = move_env
    db = env["db"]

    # Same setup as ``moved_excludes_already_present`` — bird1.jpg is
    # byte-identical between staged src and pre-seeded archive landing, so
    # the merge drops the staged bird1.jpg row.
    landing = env["dst"] / "src"
    landing.mkdir()
    identical_bytes = (env["src"] / "bird1.jpg").read_bytes()
    (landing / "bird1.jpg").write_bytes(identical_bytes)
    fid_archive = workspace_folders.add_folder(db, str(landing), name="src")
    # Matching ``file_hash`` on both rows exercises the real-collision
    # drop path (see merge_staged_tree_into_archive's hash-only invariant).
    photo_ingest.add_photo(db, folder_id=fid_archive, filename="bird1.jpg",
                 extension=".jpg",
                 file_size=len(identical_bytes), file_mtime=3.0,
                 file_hash="BIRD1HASH")
    db.conn.execute(
        "UPDATE photos SET file_hash = ? WHERE folder_id = ? AND filename = ?",
        ("BIRD1HASH", env["fid_src"], "bird1.jpg"),
    )
    db.conn.commit()

    staged_bird1_pid = db.conn.execute(
        "SELECT id FROM photos WHERE folder_id = ? AND filename = ?",
        (env["fid_src"], "bird1.jpg"),
    ).fetchone()["id"]

    result = move_folder(
        db=db, folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=True, allow_tracked_merge=True,
    )

    assert result["errors"] == []
    assert staged_bird1_pid in result.get("dropped_photo_ids", [])
    # The user-facing merge dict stays clean of internal ids.
    assert "dropped_photo_ids" not in result["merge"]


def test_move_folder_refuses_missing_tracked_destination_before_copy(move_env):
    """A stale tracked destination row must block the move even when the
    resolved destination does not currently exist on disk."""
    from move import move_folder

    env = move_env
    landing = env["dst"] / "src"
    assert not landing.exists()
    workspace_folders.add_folder(env["db"], str(landing), name="src")

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )

    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()
    assert not landing.exists()


def test_move_folder_refuses_missing_tracked_descendant_before_copy(move_env):
    """A stale tracked descendant row would collide when source children
    cascade to the destination path, so it must block before any copy."""
    from move import move_folder

    env = move_env
    source_child = env["src"] / "sub"
    source_child.mkdir()
    workspace_folders.add_folder(env["db"], str(source_child), name="sub")

    landing = env["dst"] / "src"
    tracked_child = landing / "sub"
    assert not landing.exists()
    workspace_folders.add_folder(env["db"], str(tracked_child), name="sub")

    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )

    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()
    assert source_child.exists()
    assert not landing.exists()


def test_move_folder_merge_refuses_symlinked_tracked_destination(move_env):
    """A tracked folder reached via a symlink alias must be detected by the
    tracked-destination check (canonical realpath compare), not slip past a
    raw-string match."""
    from move import move_folder

    env = move_env
    real_dst = env["tmp_path"] / "realdst"
    landing = real_dst / "src"
    landing.mkdir(parents=True)
    workspace_folders.add_folder(env["db"], str(landing), name="src")  # tracked at its real path

    link = env["tmp_path"] / "dstlink"
    try:
        os.symlink(str(real_dst), str(link))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    # Destination via the alias resolves (realpath) to the tracked landing.
    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(link), merge=True
    )
    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_merge_refuses_symlinked_self_destination(move_env):
    """A destination that is a symlink alias of the source's parent resolves
    (via realpath) to the source itself and must be refused, not no-op-copied
    then deleted."""
    from move import move_folder

    env = move_env
    link = env["tmp_path"] / "alias"
    try:
        os.symlink(str(env["src"].parent), str(link))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    # destination = alias → resolved dest == alias/src, realpath == src path
    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(link), merge=True
    )
    assert result["moved"] == 0
    assert any("overlaps the source" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_merge_refuses_case_alias_self_destination(move_env, monkeypatch):
    """On a case-insensitive POSIX filesystem (default macOS APFS),
    os.path.normcase is a no-op and os.path.realpath does not fold case, so
    a destination that differs from the source only by case still resolves
    to the same inode but string-compares unequal. The overlap guard must
    fall back to os.path.samefile (device + inode) so the merge is refused
    before shutil.rmtree deletes the only copy of the source files.

    Simulated on Linux by:
      1. Using a symlink so two distinct path strings share an inode.
      2. Patching realpath/normcase to no-ops so the existing string-based
         check doesn't pre-empt the samefile fallback we want to exercise.
    """
    from move import move_folder

    env = move_env
    alias_parent = env["tmp_path"] / "alias_parent"
    try:
        os.symlink(str(env["src"].parent), str(alias_parent))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    monkeypatch.setattr(os.path, "realpath", lambda p: p)
    monkeypatch.setattr(os.path, "normcase", lambda p: p)

    # destination=alias_parent → resolved dest = alias_parent/src; samefile
    # against env["src"] returns True because the symlink shares the inode.
    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(alias_parent), merge=True
    )
    assert result["moved"] == 0
    assert any("overlaps the source" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird2.jpg").exists()


def test_move_folder_merge_refuses_case_alias_tracked_destination(move_env, monkeypatch):
    """On a case-insensitive POSIX filesystem (default macOS APFS), a tracked
    folder reached via a case-only alias must also be refused. realpath +
    normcase don't fold case there, so the tracked-destination string compare
    misses; the samefile fallback in `_path_equal_or_descends` catches it and
    keeps two folder rows from managing the same on-disk tree.

    Simulated on Linux the same way as the self-destination case-alias test:
      1. Symlink so two distinct path strings share an inode.
      2. realpath/normcase patched to no-ops so the string-based check doesn't
         pre-empt the samefile fallback we want to exercise.
    """
    from move import move_folder

    env = move_env
    real_dst = env["tmp_path"] / "realdst"
    landing = real_dst / "src"
    landing.mkdir(parents=True)
    # Pre-populate landing so dest_exists is True and the tracked check runs.
    (landing / "bird1.jpg").write_bytes((env["src"] / "bird1.jpg").read_bytes())
    workspace_folders.add_folder(env["db"], str(landing), name="src")  # tracked at the real path

    alias_dst = env["tmp_path"] / "alias_dst"
    try:
        os.symlink(str(real_dst), str(alias_dst))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    monkeypatch.setattr(os.path, "realpath", lambda p: p)
    monkeypatch.setattr(os.path, "normcase", lambda p: p)

    # destination=alias_dst → resolved dest = alias_dst/src; string-compares
    # unequal to the tracked landing path, but samefile makes them collapse.
    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(alias_dst), merge=True
    )
    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    # Source intact.
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird2.jpg").exists()


def test_move_folder_refuses_case_alias_missing_tracked_destination(move_env, monkeypatch):
    """On a case-insensitive POSIX filesystem (default macOS APFS), a stale
    tracked folder row whose path differs from the resolved destination only
    by case must still be refused even when both leaves are missing on disk.
    realpath/normcase don't fold case there and samefile has nothing to
    compare across two non-existing paths, so without the FS case-insensitivity
    probe, _path_equal_or_descends would let the move copy first and leave two
    folder rows managing the same on-disk tree.

    Simulated on Linux by patching the case-insensitivity probe to True so the
    case-folded fallback runs without requiring an actual case-insensitive FS.
    """
    import move as move_mod

    env = move_env
    # User asks to move src into a missing destination whose path differs only
    # by case from a stale tracked DB row. Both parent and leaf are absent so
    # samefile has nothing to compare, even on a case-insensitive filesystem.
    dest_input = env["tmp_path"] / "missing_dest"
    assert not dest_input.exists()
    stale_parent = env["tmp_path"] / "MISSING_DEST"
    assert not stale_parent.exists()
    # On a case-insensitive FS this is the same directory as the resolved
    # landing /tmp_path/missing_dest/src, but neither path exists on disk.
    stale_landing = stale_parent / "src"
    assert not stale_landing.exists()
    workspace_folders.add_folder(env["db"], str(stale_landing), name="src")

    monkeypatch.setattr(move_mod.paths, "_is_case_insensitive_path", lambda p: True)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(dest_input)
    )
    assert result["moved"] == 0
    assert any("already manage" in e for e in result["errors"])
    # Source untouched, no copy started.
    assert (env["src"] / "bird1.jpg").exists()
    assert not stale_landing.exists()
    assert not stale_parent.exists()
    assert not dest_input.exists()


@pytest.mark.skipif(
    _TMP_FOLDS_CASE,
    reason="Scenario requires a case-sensitive parent FS so the "
           "case-flipped ancestor names resolve to distinct directories.",
)
def test_path_equal_or_descends_case_fold_scoped_to_ci_root(tmp_path):
    """The case-folded fallback in `_path_equal_or_descends` must only fold
    the suffix below the probed case-insensitive root — not the whole path.
    Otherwise a tracked row whose path differs from the resolved destination
    in a component ABOVE the case-folding subtree (a case-insensitive APFS
    or CIFS volume mounted at /mnt/photos under a case-sensitive Linux root
    FS: stale row /MNT/photos/dst/src vs move into /mnt/photos/dst/src) would
    falsely collapse as overlap and refuse a valid move, even though `/MNT`
    is a distinct directory from `/mnt` on the parent (case-sensitive) FS.
    Case-only differences BELOW the root must still collapse."""
    import move as move_mod

    ci_root = tmp_path / "ci_root"
    ci_root.mkdir()
    ci_root_real = os.path.realpath(str(ci_root))
    dest = str(ci_root / "dst" / "src")

    # Above the root — a case-flipped component on the case-sensitive parent
    # FS is a genuinely distinct path. Must NOT register as overlap.
    above_root = str(tmp_path / "CI_ROOT" / "dst" / "src")
    assert move_mod._path_equal_or_descends(
        above_root, dest, case_insensitive_root=ci_root_real
    ) is False

    # Below the root — case-only difference on the case-folding FS aliases
    # to the same on-disk directory. Must register as overlap.
    below_root = str(ci_root / "DST" / "src")
    assert move_mod._path_equal_or_descends(
        below_root, dest, case_insensitive_root=ci_root_real
    ) is True

    # Sibling of the root on the parent FS — distinct path, must NOT
    # register even when both paths happen to case-fold to the same string
    # when lowercased in full.
    sibling = str(tmp_path / "ci_root2" / "dst" / "src")
    assert move_mod._path_equal_or_descends(
        sibling, dest, case_insensitive_root=ci_root_real
    ) is False


@pytest.mark.skipif(
    _TMP_FOLDS_CASE,
    reason="Sibling-root assertion requires a case-sensitive parent FS so "
           "the case-flipped root spelling is a distinct on-disk directory.",
)
def test_path_equal_or_descends_folds_root_case_alias_in_candidate(
    tmp_path, monkeypatch,
):
    """The probed case-insensitive root itself can be spelled differently
    by case in a stale candidate row (e.g. row `/Photos/DST/src` against
    move target `/Photos/dst/src`, where `/Photos/dst` is the deepest
    existing case-folding ancestor). The literal `startswith(root)` check
    rejected such a row before the suffix was folded, so
    `_tracked_destination_overlap` missed the stale row and a move could
    leave two folder rows managing the same on-disk tree. The fix matches
    the root prefix case-insensitively and confirms via samefile that the
    candidate's variant is the same on-disk directory."""
    import move as move_mod

    base = tmp_path / "Photos"
    base.mkdir()
    root_dir = base / "dst"
    root_dir.mkdir()
    root_real = os.path.realpath(str(root_dir))

    # Move target's missing leaf under the existing case-folding root.
    dest = str(root_dir / "src")
    # Stale tracked row whose root-level segment is a case-only alias of
    # `root_dir`. Missing on disk on the case-sensitive Linux CI host.
    stale = str(base / "DST" / "src")

    real_samefile = move_mod._samefile_or_false

    def fake_samefile(a, b):
        # Mimic case-folding FS at `base`: two children of `base` whose
        # basenames differ only by case resolve to the same inode, even
        # when one of them doesn't actually exist on the underlying
        # case-sensitive host FS. Fall through to the real probe for
        # everything else so unrelated paths still behave normally.
        if (os.path.dirname(a) == str(base) and os.path.dirname(b) == str(base)
                and os.path.basename(a).lower() == os.path.basename(b).lower()):
            return True
        return real_samefile(a, b)

    monkeypatch.setattr(move_mod.paths, "_samefile_or_false", fake_samefile)

    assert move_mod._path_equal_or_descends(
        stale, dest, case_insensitive_root=root_real
    ) is True

    # Sanity: an ABOVE-root case variant (parent FS case-sensitive) must
    # still be rejected — the samefile check on the candidate's root-level
    # prefix is what distinguishes the two scenarios.
    sibling_root = str(tmp_path / "PHOTOS" / "dst" / "src")
    assert move_mod._path_equal_or_descends(
        sibling_root, dest, case_insensitive_root=root_real
    ) is False


@pytest.mark.skipif(
    os.name == "nt",
    reason="POSIX filesystem-root scenario; Windows uses drive-rooted paths",
)
def test_path_equal_or_descends_handles_case_fold_root_at_filesystem_root():
    """When the probed case-insensitive root is the filesystem root itself
    (a writable case-insensitive POSIX volume mounted at `/`, or any
    destination whose first missing component sits directly under `/`),
    `root + os.sep` doubles to "//" and no real path starts with it.
    Without the trailing-separator handling, the case-folded compare is
    silently skipped and a stale tracked row like `/photos/src` slips past
    `_tracked_destination_overlap` against a move into `/Photos/src` —
    leaving two folder rows managing the same on-disk tree once the copy
    starts.
    """
    import move as move_mod

    # Both paths missing on disk (typical stale-row + fresh-move scenario).
    # The existence-based samefile checks early-return None for missing
    # paths, so the case-folded suffix compare is the only path that
    # catches this — with case_insensitive_root="/", the root prefix is the
    # bare separator and the suffix strip leaves the full path minus "/".
    assert move_mod._path_equal_or_descends(
        "/__vireo_missing_for_test/PHOTOS/src",
        "/__vireo_missing_for_test/photos/src",
        case_insensitive_root="/",
    ) is True

    # Equal paths under the root (canonical match through the case-folded
    # fallback when both leaves are missing).
    assert move_mod._path_equal_or_descends(
        "/__vireo_missing_for_test/photos/src",
        "/__vireo_missing_for_test/photos/src",
        case_insensitive_root="/",
    ) is True

    # Descendant of a case-aliased ancestor — the candidate's longer suffix
    # must still match the ancestor's via the prefix compare.
    assert move_mod._path_equal_or_descends(
        "/__vireo_missing_for_test/Photos/dst/inner",
        "/__vireo_missing_for_test/photos/dst",
        case_insensitive_root="/",
    ) is True

    # Genuinely distinct paths (not just case-different) still return False
    # — the case-fold-at-root edge must not cause over-folding.
    assert move_mod._path_equal_or_descends(
        "/__vireo_missing_for_test/other/src",
        "/__vireo_missing_for_test/photos/src",
        case_insensitive_root="/",
    ) is False


@pytest.mark.skipif(
    _TMP_FOLDS_CASE,
    reason="Scenario requires a case-sensitive parent FS so the "
           "above-root case-flipped row is a distinct on-disk path.",
)
def test_tracked_destination_overlap_skips_rows_outside_ci_root(move_env, monkeypatch):
    """End-to-end: `_tracked_destination_overlap` must NOT return a stale
    row whose path differs from the destination above the case-insensitive
    boundary. Before the fix, the full-path `.lower()` fallback collapsed
    /MNT/photos/dst/src with /mnt/photos/dst/src on a Linux box with a
    case-insensitive subvolume mounted at /mnt/photos and refused valid
    moves into that subvolume as "already managed"."""
    import move as move_mod

    env = move_env
    ci_root = env["tmp_path"] / "ci_root"
    ci_root.mkdir()
    dest = str(ci_root / "dst" / "src")
    assert not os.path.exists(dest)

    above_root = str(env["tmp_path"] / "CI_ROOT" / "dst" / "src")
    workspace_folders.add_folder(env["db"], above_root, name="src")

    # Force the probe True so the case-fold branch is exercised regardless
    # of the host FS (CI tends to be case-sensitive ext4).
    monkeypatch.setattr(move_mod.paths, "_is_case_insensitive_path", lambda p: True)

    assert move_mod._tracked_destination_overlap(
        env["db"], env["fid_src"], dest
    ) is None


def test_tracked_destination_overlap_caches_case_insensitivity_probe(move_env, monkeypatch):
    """The FS case-insensitivity probe is os.listdir-backed and re-running it
    per tracked-folder row turns the preflight guard into
    O(tracked_folders × destination_entries) before any copy starts. The
    overlap check must compute it once for the resolved destination and
    reuse that result for every row it scans.
    """
    import move as move_mod

    env = move_env
    # Many unrelated tracked rows. Each forces the missing-leaves fallback
    # in _path_equal_or_descends (realpath compare unequal, both leaves
    # missing or ancestor missing), which is the branch that calls the
    # probe — so without caching, the probe fires once per row.
    dest_input = env["tmp_path"] / "missing_dest_cache_probe"
    assert not dest_input.exists()
    for i in range(8):
        workspace_folders.add_folder(
            env["db"], str(env["tmp_path"] / f"unrelated_{i}" / "leaf"), name="leaf"
        )

    calls = []
    real_probe = move_mod._is_case_insensitive_path

    def counting_probe(path):
        calls.append(path)
        return real_probe(path)

    monkeypatch.setattr(move_mod.paths, "_is_case_insensitive_path", counting_probe)

    move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(dest_input)
    )

    # Count probes whose argument is the resolved destination. move_folder
    # resolves `destination` to `destination/<source_folder_name>` before
    # the overlap check, so the probed path is the landing dir, not the raw
    # input. The expected pattern with caching is 2 probes: one from
    # _destination_overlaps_source(src, dest)'s symmetric check against
    # dest, and one cached probe from _tracked_destination_overlap. Without
    # caching, the row loop would add 8 more (one per added row) — the
    # regression we're guarding against. The exact bound matters: bumping
    # the row count must not bump the probe count.
    resolved_dest = os.path.realpath(str(dest_input / "src"))
    dest_probes = [p for p in calls if os.path.realpath(p) == resolved_dest]
    # Lower bound on POSIX: the destination probe MUST be exercised at
    # least once. Without this, the upper-bound assertion passes vacuously
    # if a future refactor skips the resolved-destination probe entirely.
    # Windows short-circuits to True without listing, so no probe fires.
    if os.name != "nt":
        assert len(dest_probes) >= 1, (
            f"expected at least one resolved-destination probe on POSIX, "
            f"got 0 (all calls: {calls})"
        )
    assert len(dest_probes) <= 2, (
        f"expected dest probe to be cached (≤2 calls), "
        f"got {len(dest_probes)} (all calls: {calls})"
    )


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_probes_inside_target_fs(tmp_path, monkeypatch):
    """The case-insensitivity probe must test the FS at the deepest existing
    ancestor by case-flipping a CHILD entry, not by case-flipping the
    ancestor's own basename. Otherwise a case-sensitive APFS volume mounted
    at /Volumes/Photos under default case-insensitive macOS HFS+ is wrongly
    classified case-insensitive (the basename probe asks /Volumes how it
    resolves "Photos", which is case-insensitive, instead of asking the
    mounted volume how it resolves its own children), and valid moves into
    the volume get refused as overlapping a stale case-only alias.
    """
    import move as move_mod

    mount = tmp_path / "Mount"
    mount.mkdir()
    # Letter-named child so a child probe has something to flip.
    (mount / "child").mkdir()
    mount_str = str(mount)

    def fake_samefile(a, b):
        # Mimic the misleading scenario: case-flipping the mount point's
        # own basename in its parent directory collapses (the parent FS
        # folds case), while case-flipping a child name under the mount
        # does not (the mount's FS is case-sensitive).
        names = {os.path.basename(a), os.path.basename(b)}
        return names == {"Mount", "mOUNT"}

    monkeypatch.setattr(move_mod.paths, "_samefile_tristate", fake_samefile)

    # Deepest existing ancestor of the missing leaf is `mount`. The fixed
    # probe must look inside `mount` and report case-sensitive (False).
    # The pre-fix code probed `os.path.basename(mount)` in its parent and
    # returned True — the regression we're guarding against.
    assert move_mod._is_case_insensitive_path(
        os.path.join(mount_str, "missing", "sub")
    ) is False


def test_is_case_insensitive_path_detects_case_insensitive_fs(tmp_path, monkeypatch):
    """When the deepest existing ancestor's FS folds case, the probe must
    return True — confirmed via the temp-dir probe, since `samefile` True
    on a pre-existing child name could be a user-created hard link / symlink
    alias rather than real case folding."""
    import move as move_mod

    target = tmp_path / "dir"
    target.mkdir()
    (target / "child").touch()
    target_str = str(target)

    def fake_samefile(a, b):
        # Mimic case-insensitive FS at `target`: any two child names
        # (including the temp probe dir we create) that differ only by
        # case resolve to the same inode.
        return (
            os.path.dirname(a) == target_str
            and os.path.dirname(b) == target_str
            and os.path.basename(a).lower() == os.path.basename(b).lower()
        )

    # Child probe alone is no longer authoritative for True — patch both
    # entry points so the temp-dir confirmation also sees the case fold.
    monkeypatch.setattr(move_mod.paths, "_samefile_tristate", fake_samefile)
    monkeypatch.setattr(move_mod.paths, "_samefile_or_false", fake_samefile)

    assert move_mod._is_case_insensitive_path(
        os.path.join(target_str, "missing_leaf")
    ) is True


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_inconclusive_child_probe_keeps_scanning(
    tmp_path, monkeypatch,
):
    """A letter-bearing child whose case-flipped probe raises (broken
    symlink, permission/race) must not abort the scan as case-sensitive —
    only a definitive `samefile` False (two distinct entries) does that.
    Inconclusive Nones are skipped; True is non-authoritative and confirmed
    via the temp-dir probe below.
    """
    import move as move_mod

    target = tmp_path / "dir"
    target.mkdir()
    (target / "broken").touch()
    (target / "child").touch()
    target_str = str(target)

    def fake_tristate(a, b):
        names = {os.path.basename(a).lower(), os.path.basename(b).lower()}
        if "broken" in names:
            # Mimic stat raising on the flipped spelling of a broken entry.
            return None
        # `child`/`CHILD` looks like an alias on a case-insensitive FS, but
        # the new logic doesn't trust child True — the result comes from the
        # temp-probe path below.
        return os.path.basename(a).lower() == os.path.basename(b).lower()

    def fake_samefile_or_false(a, b):
        # Temp-probe confirmation: mimic case-insensitive FS at `target`.
        return (
            os.path.dirname(a) == target_str
            and os.path.dirname(b) == target_str
            and os.path.basename(a).lower() == os.path.basename(b).lower()
        )

    monkeypatch.setattr(move_mod.paths, "_samefile_tristate", fake_tristate)
    monkeypatch.setattr(move_mod.paths, "_samefile_or_false", fake_samefile_or_false)

    assert move_mod._is_case_insensitive_path(
        os.path.join(target_str, "missing_leaf")
    ) is True


@pytest.mark.skipif(
    os.name == "nt" or _TMP_FOLDS_CASE,
    reason="Setup creates `foo` and `FOO` as distinct sibling files; only "
           "possible on a case-sensitive parent FS (not Windows / macOS APFS).",
)
def test_is_case_insensitive_path_child_alias_confirmed_by_temp_probe(
    tmp_path, monkeypatch,
):
    """On a case-SENSITIVE POSIX FS, `samefile` can be True for two distinct
    child entries when they are hard links or symlink aliases (e.g. `foo`
    and `FOO` both pointing to the same inode by user choice). Trusting that
    child True would misclassify Linux ext4 as case-insensitive and let
    `_tracked_destination_overlap` refuse a valid move into `dst/src` just
    because a stale row `Dst/src` exists. The temp-dir probe is the
    confirmation: it creates a fresh entry whose flipped spelling can't be
    a pre-existing alias.
    """
    import move as move_mod

    target = tmp_path / "dir"
    target.mkdir()
    (target / "foo").touch()
    (target / "FOO").touch()  # pretend these are aliases for samefile
    target_str = str(target)

    def fake_tristate(a, b):
        # Pre-existing children look aliased (matches a user hard-link /
        # symlink setup on a case-sensitive FS).
        names = {os.path.basename(a), os.path.basename(b)}
        if names == {"foo", "FOO"}:
            return True
        return None

    # Temp probe uses the real `_samefile_or_false`; on real case-sensitive
    # POSIX tmp_path the probe and its flipped spelling do NOT resolve to
    # the same inode, so the final answer is False.
    monkeypatch.setattr(move_mod.paths, "_samefile_tristate", fake_tristate)

    assert move_mod._is_case_insensitive_path(
        os.path.join(target_str, "missing_leaf")
    ) is False

    # Probe dir cleaned up — only the originals remain.
    assert sorted(os.listdir(target)) == ["FOO", "foo"]


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_child_scan_short_circuits_on_definitive_false(
    tmp_path, monkeypatch,
):
    """When the temp probe can't write (read-only ancestor), the child-scan
    fallback returns False as soon as it sees a case-twin pair with
    distinct inodes (`samefile` == False) — impossible on a case-folding
    FS — without statting every other entry under the ancestor."""
    import move as move_mod

    target = tmp_path / "dir"
    target.mkdir()
    (target / "alpha").touch()
    (target / "ALPHA").touch()
    target_str = str(target)

    def fake_mkdtemp(*_a, **_kw):
        # Simulate a read-only ancestor so the child-scan fallback runs.
        raise OSError("read-only — exercise child-scan fallback")

    def fake_tristate(a, b):
        # Mimic real case-sensitive FS: alpha and ALPHA are distinct files
        # and samefile returns False on the pair.
        names = {os.path.basename(a), os.path.basename(b)}
        if names == {"alpha", "ALPHA"}:
            return False
        return None

    monkeypatch.setattr(move_mod.paths.tempfile, "mkdtemp", fake_mkdtemp)
    monkeypatch.setattr(move_mod.paths, "_samefile_tristate", fake_tristate)

    assert move_mod._is_case_insensitive_path(
        os.path.join(target_str, "missing_leaf")
    ) is False


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_temp_probe_runs_before_child_scan(
    tmp_path, monkeypatch,
):
    """The temp probe is conclusive in both directions with O(1) syscalls,
    so it must run first when the ancestor is writable — the child-scan
    fallback is read-only and only worthwhile when mkdtemp can't write.
    Before this ordering, `move_folder()` re-stat'd every entry under the
    destination's deepest existing ancestor on every move (the per-entry
    samefile probe is inconclusive on a typical case-sensitive directory
    with no case-twin children), turning the preflight guard into
    O(entries) wasted syscalls per move on big photo trees.
    """
    import move as move_mod

    target = tmp_path / "dir"
    target.mkdir()
    # Many letter-bearing entries — the OLD scan-first order would call
    # _samefile_tristate once per entry before reaching the temp probe.
    for i in range(50):
        (target / f"entry_{i}").touch()

    call_order = []
    real_mkdtemp = move_mod.paths.tempfile.mkdtemp
    real_tristate = move_mod._samefile_tristate

    def tracked_mkdtemp(*a, **kw):
        call_order.append("mkdtemp")
        return real_mkdtemp(*a, **kw)

    def tracked_tristate(a, b):
        # Only count per-entry child-scan probes against pre-existing
        # entries; ignore the temp probe's own samefile call (which goes
        # through _samefile_or_false → _samefile_tristate).
        if not (os.path.basename(a).startswith(".vireo_case_probe_")
                or os.path.basename(b).startswith(".vireo_case_probe_")):
            call_order.append("tristate")
        return real_tristate(a, b)

    monkeypatch.setattr(move_mod.paths.tempfile, "mkdtemp", tracked_mkdtemp)
    monkeypatch.setattr(move_mod.paths, "_samefile_tristate", tracked_tristate)

    # Real tmp_path is case-sensitive on Linux CI; the temp probe creates
    # a fresh dir whose flipped name doesn't exist, so samefile raises and
    # `_samefile_or_false` returns False. That answer is final, with zero
    # child-scan calls — the regression we're guarding against.
    move_mod._is_case_insensitive_path(
        os.path.join(str(target), "missing_leaf")
    )

    assert "mkdtemp" in call_order, "temp probe should have run"
    assert "tristate" not in call_order, (
        f"child-scan probes should not run when temp probe succeeds; "
        f"call order was {call_order}"
    )


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_all_inconclusive_falls_back_to_temp_probe(
    tmp_path, monkeypatch,
):
    """When every letter-bearing child's probe is inconclusive (every
    flipped spelling raises), the scan must fall through to the temp-dir
    probe rather than declaring the FS case-sensitive off the inconclusive
    children. Mirrors the no-letter-children fallback for the case where
    letter children exist but can't be resolved.
    """
    import move as move_mod

    target = tmp_path / "dir"
    target.mkdir()
    (target / "broken1").touch()
    (target / "broken2").touch()
    target_str = str(target)

    def fake_tristate(a, b):
        # Every child probe inconclusive — but the temp-probe fallback
        # uses `_samefile_or_false`, which we leave alone so the real
        # probe-dir path runs. With the case-insensitive simulation
        # below, the temp probe should return True.
        return None

    def fake_samefile_or_false(a, b):
        # Mimic case-insensitive FS at `target`: anything whose dirname
        # is `target` and whose basenames match case-folded is "same".
        return (
            os.path.dirname(a) == target_str
            and os.path.dirname(b) == target_str
            and os.path.basename(a).lower() == os.path.basename(b).lower()
        )

    monkeypatch.setattr(move_mod.paths, "_samefile_tristate", fake_tristate)
    monkeypatch.setattr(move_mod.paths, "_samefile_or_false", fake_samefile_or_false)

    assert move_mod._is_case_insensitive_path(
        os.path.join(target_str, "missing_leaf")
    ) is True

    # Probe dir cleaned up — only the originals remain.
    assert sorted(os.listdir(target)) == ["broken1", "broken2"]


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_no_letter_children_falls_back_to_temp_probe(
    tmp_path, monkeypatch,
):
    """When no existing child has a letter to flip, the probe creates its
    own temp dir inside the ancestor and asks samefile whether the
    case-flipped spelling resolves to the same inode. The probe result is
    returned, and the probe dir must be cleaned up so the destination is left
    as the function found it."""
    import move as move_mod

    target = tmp_path / "digits"
    target.mkdir()
    (target / "123").touch()
    (target / "456").mkdir()
    monkeypatch.setattr(move_mod.paths, "_samefile_or_false", lambda _a, _b: False)

    assert move_mod._is_case_insensitive_path(
        os.path.join(str(target), "missing")
    ) is False

    # No leftover probe dir — listdir still sees only the originals.
    assert sorted(os.listdir(target)) == ["123", "456"]


def test_is_case_insensitive_path_empty_ancestor_detects_case_insensitive_fs(
    tmp_path, monkeypatch,
):
    """A fresh case-insensitive POSIX destination tree (default macOS APFS at
    /Volumes/Photos with nothing in it yet) must still be classified as
    case-insensitive, so a stale tracked row like /Photos/Dst/src vs a
    move into /Photos/dst/src is still caught by the case-folded overlap
    check. Before the temp-probe fallback, an empty ancestor returned
    False unconditionally and let the stale alias slip through, leaving
    two folder rows managing the same on-disk tree.
    """
    import move as move_mod

    target = tmp_path / "empty_dest_root"
    target.mkdir()
    target_str = str(target)

    def fake_samefile(a, b):
        # Mimic case-insensitive FS at `target`: any two sibling names
        # under it that differ only by case resolve to the same inode.
        return (
            os.path.dirname(a) == target_str
            and os.path.dirname(b) == target_str
            and os.path.basename(a).lower() == os.path.basename(b).lower()
        )

    monkeypatch.setattr(move_mod.paths, "_samefile_or_false", fake_samefile)

    assert move_mod._is_case_insensitive_path(
        os.path.join(target_str, "missing", "sub")
    ) is True

    # Probe dir cleaned up — only originals (none, here) remain.
    assert os.listdir(target) == []


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_empty_ancestor_unwritable_returns_false(tmp_path):
    """If the deepest existing ancestor is empty AND read-only, the
    temp-probe fallback can't write a probe dir. Return False rather than
    guessing — spuriously folding case could collapse two genuinely
    distinct paths."""
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        pytest.skip("root bypasses dir-write permissions")
    import move as move_mod

    target = tmp_path / "ro_empty"
    target.mkdir()
    original_mode = target.stat().st_mode
    os.chmod(target, 0o500)  # readable+executable, not writable
    try:
        assert move_mod._is_case_insensitive_path(
            os.path.join(str(target), "missing")
        ) is False
    finally:
        os.chmod(target, original_mode)


@pytest.mark.skipif(
    os.name == "nt",
    reason="Windows paths are treated case-insensitive without POSIX probing",
)
def test_is_case_insensitive_path_unreadable_ancestor_falls_back_to_temp_probe(
    tmp_path, monkeypatch,
):
    """A +wx (drop-box) ancestor without read permission can still receive
    a fresh temp dir, so an os.listdir denial must be inconclusive — fall
    through to the temp probe instead of declaring the FS case-sensitive.
    Otherwise a stale tracked row like /Photos/Dst/src can slip past the
    case-folded overlap check on a case-insensitive POSIX destination."""
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        pytest.skip("root bypasses dir-read permissions")
    import move as move_mod

    target = tmp_path / "dropbox"
    target.mkdir()
    target_str = str(target)

    def fake_samefile(a, b):
        return (
            os.path.dirname(a) == os.path.dirname(b)
            and os.path.basename(a).lower() == os.path.basename(b).lower()
        )

    monkeypatch.setattr(move_mod.paths, "_samefile_or_false", fake_samefile)

    original_mode = target.stat().st_mode
    os.chmod(target, 0o300)  # write+execute, not readable
    try:
        with pytest.raises(OSError):
            os.listdir(target_str)
        assert move_mod._is_case_insensitive_path(
            os.path.join(target_str, "missing", "sub")
        ) is True
    finally:
        os.chmod(target, original_mode)

    # Probe dir cleaned up.
    assert os.listdir(target) == []


def test_move_folder_refuses_self_overlapping_destination(move_env):
    """A move whose resolved destination overlaps the source (here, the
    source's own parent → resolved dest == source) must be refused rather
    than no-op-copy then delete the source."""
    from move import move_folder

    env = move_env
    parent = str(env["src"].parent)  # resolve_folder_dest(...) == src path
    result = move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=parent, merge=True
    )
    assert result["moved"] == 0
    assert any("overlaps" in e for e in result["errors"])
    # Source folder fully intact.
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird2.jpg").exists()


def test_move_folder_merge_verify_fail_preserves_originals_and_dest(move_env, monkeypatch):
    """If a source file is missing at the destination after copy, the merge
    aborts without deleting originals or the pre-existing destination."""
    import move as move_mod

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    sentinel = landing / "user_file.txt"
    sentinel.write_text("pre-existing")

    # Force the copy step to be a no-op so a source file is "missing" at dest.
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("Verification failed" in e for e in result["errors"])
    # Originals preserved, pre-existing destination file untouched
    assert (env["src"] / "bird1.jpg").exists()
    assert sentinel.exists()


def test_move_folder_merge_rejects_symlinked_dest_file(move_env, monkeypatch):
    """A destination entry that is a symlink to the source file must fail
    verification, not be accepted as an independent copy. Otherwise rsync
    --ignore-existing leaves the symlink alone and the post-copy
    rmtree(src_path) would destroy the symlink's target — the only copy."""
    import move as move_mod

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    # Place real copies of the files we DON'T want the test to trip over,
    # so verification reaches the symlinked entry rather than failing on
    # the first plain-missing file.
    (landing / "bird1.xmp").write_bytes((env["src"] / "bird1.xmp").read_bytes())
    (landing / "bird2.jpg").write_bytes((env["src"] / "bird2.jpg").read_bytes())
    # bird1.jpg at dest is a SYMLINK back to the source file.
    try:
        os.symlink(str(env["src"] / "bird1.jpg"), str(landing / "bird1.jpg"))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    # Force rsync to no-op (it would normally honor --ignore-existing and
    # leave the symlink anyway; this just removes the dependency on rsync).
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("Verification failed" in e and "bird1.jpg" in e
               for e in result["errors"])
    # The source file MUST still exist — that's the safety property.
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird1.jpg").read_bytes() != b""


def test_move_folder_merge_rejects_symlinked_dest_subdir(move_env, monkeypatch):
    """A destination subdirectory that is a symlink back into the source
    tree must be rejected before copying. os.path.isfile/getsize on the joined
    path would silently follow the link to the source's own bytes and
    pass — and then rmtree(src_path) would destroy the only copy."""
    import move as move_mod

    env = move_env
    # Reshape source: put bird1 inside a real subdirectory.
    sub_src = env["src"] / "sub"
    sub_src.mkdir()
    (env["src"] / "bird1.jpg").rename(sub_src / "bird1.jpg")
    (env["src"] / "bird1.xmp").rename(sub_src / "bird1.xmp")

    landing = env["dst"] / "src"
    landing.mkdir()
    # Real copy of the file in src root (bird2) so verification reaches
    # the symlinked subdirectory entries.
    (landing / "bird2.jpg").write_bytes((env["src"] / "bird2.jpg").read_bytes())
    # The "sub" dir at the destination is a SYMLINK back into the source.
    try:
        os.symlink(str(sub_src), str(landing / "sub"))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    def must_not_copy(*args, **kwargs):
        pytest.fail("preflight must reject the linked directory before copying")

    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", must_not_copy)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("Conflict" in e for e in result["errors"])
    # Source files still present at the real path — not destroyed via the
    # symlinked-parent shortcut.
    assert (sub_src / "bird1.jpg").exists()


def test_move_folder_merge_rejects_broken_symlink(move_env, monkeypatch):
    """A broken symlink at the destination (lexists True, isfile False) must
    also fail verification, not be silently accepted as missing-then-fine."""
    import move as move_mod

    env = move_env
    landing = env["dst"] / "src"
    landing.mkdir()
    (landing / "bird1.xmp").write_bytes((env["src"] / "bird1.xmp").read_bytes())
    (landing / "bird2.jpg").write_bytes((env["src"] / "bird2.jpg").read_bytes())
    # Broken symlink — target doesn't exist.
    try:
        os.symlink(str(env["tmp_path"] / "nope.jpg"), str(landing / "bird1.jpg"))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]), merge=True
    )
    assert result["moved"] == 0
    assert any("Verification failed" in e for e in result["errors"])
    assert (env["src"] / "bird1.jpg").exists()


def test_resolve_folder_dest():
    """resolve_folder_dest places the folder inside the destination."""
    from move import resolve_folder_dest

    # Compare against os.path.join so the expectation is platform-correct
    # (Windows joins with a backslash).
    assert resolve_folder_dest("/a/birds", "birds", "/nas/photos") == \
        os.path.join("/nas/photos", "birds")
    # Falls back to basename when name is empty
    assert resolve_folder_dest("/a/birds/", "", "/nas/photos") == \
        os.path.join("/nas/photos", "birds")
    # An explicit final name supports rename-while-moving.
    assert resolve_folder_dest(
        "/a/12", "12", "/nas/photos/2026", "2026-07-12"
    ) == os.path.join("/nas/photos/2026", "2026-07-12")


def test_move_folder_updates_counts(move_env):
    """move_folder updates photo_count on folders."""
    from move import move_folder

    env = move_env
    move_folder(db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]))
    env["db"].folders.update_counts()
    env['db'].commit()
    row = env["db"].conn.execute(
        "SELECT photo_count FROM folders WHERE path = ?",
        (str(env["dst"] / "src"),),
    ).fetchone()
    assert row["photo_count"] == 2


def test_move_photos_progress_callback(move_env):
    """move_photos calls progress callback with current/total."""
    from move import move_photos

    env = move_env
    calls = []
    move_photos(
        db=env["db"],
        photo_ids=[env["p1"], env["p2"]],
        destination=str(env["dst"]),
        progress_cb=lambda cur, tot, fn: calls.append((cur, tot, fn)),
    )
    assert len(calls) == 2
    assert calls[0][0] == 1  # current=1
    assert calls[1][0] == 2  # current=2
    assert calls[0][1] == 2  # total=2


def test_move_photos_progress_counts_skipped_and_failed_photos(move_env, monkeypatch):
    """Every photo the batch settles advances the bar, not only the moved
    ones: a missing source, a destination collision and a failed copy each
    report their position, so the bar reaches the total."""
    import move as move_mod

    env = move_env
    db = env["db"]
    missing = photo_ingest.add_photo(db, folder_id=env["fid_src"], filename="gone.jpg",
                                     extension=".jpg", file_size=10, file_mtime=0.5)
    (env["src"] / "clash.jpg").write_bytes(b"\xff\xd8" + b"\x01" * 30)
    (env["dst"] / "clash.jpg").write_bytes(b"\xff\xd8" + b"\x02" * 30)
    clash = photo_ingest.add_photo(db, folder_id=env["fid_src"], filename="clash.jpg",
                                   extension=".jpg", file_size=32, file_mtime=0.6)
    real_copy = move_mod.photos._copy_and_verify

    def failing_copy(src, dst):
        if os.path.basename(src) == "bird2.jpg":
            raise OSError("share dropped")
        return real_copy(src, dst)

    monkeypatch.setattr(move_mod.photos, "_copy_and_verify", failing_copy)
    calls = []
    result = move_mod.move_photos(
        db=db,
        photo_ids=[missing, env["p1"], clash, env["p2"], 999999],
        destination=str(env["dst"]),
        progress_cb=lambda cur, tot, fn: calls.append((cur, tot, fn)),
    )

    assert result["moved"] == 1
    assert len(result["errors"]) == 4
    assert [c[0] for c in calls] == [1, 2, 3, 4, 5]
    assert {c[1] for c in calls} == {5}
    assert [c[2] for c in calls] == [
        "gone.jpg", "bird1.jpg", "clash.jpg", "bird2.jpg", "",
    ]


def test_move_photos_refused_batch_reports_full_progress(move_env):
    """A batch refused up front (destination is a file) still finishes the
    bar, so the job does not sit at 0 of N while reporting N errors."""
    from move import move_photos

    env = move_env
    blocker = env["tmp_path"] / "not-a-dir"
    blocker.write_text("x")
    calls = []
    result = move_photos(
        db=env["db"], photo_ids=[env["p1"], env["p2"]],
        destination=str(blocker),
        progress_cb=lambda cur, tot, fn: calls.append((cur, tot, fn)),
    )
    assert result["moved"] == 0
    assert len(result["errors"]) == 2
    assert calls[-1][:2] == (2, 2)


def test_move_folder_reports_phases_and_per_file_progress(move_env):
    """move_folder streams the move through named phases and reports each
    file as it is copied, instead of one progress call at the end."""
    from move import move_folder

    env = move_env
    calls = []
    result = move_folder(
        db=env["db"],
        folder_id=env["fid_src"],
        destination=str(env["dst"]),
        progress_cb=lambda cur, tot, fn, phase: calls.append(
            (cur, tot, fn, phase)
        ),
    )
    assert result["errors"] == []
    phases = [c[3] for c in calls]
    # The move walks through these phases in order.
    for expected in ("Checking destination", "Copying files",
                     "Verifying copy", "Updating catalog",
                     "Removing originals", "Done"):
        assert expected in phases, f"missing phase {expected!r} in {phases}"

    # The copy phase reports a real denominator (3 files: 2 jpgs + 1 xmp)
    # and at least one per-file update naming the file being copied.
    copy_calls = [c for c in calls if c[3] == "Copying files"]
    assert copy_calls, "no copy-phase progress reported"
    total = copy_calls[-1][1]
    assert total == 3
    named = [c for c in copy_calls if c[0] > 0 and c[2]]
    assert named, "no per-file progress during copy"
    assert all(c[1] == total for c in copy_calls)


@pytest.mark.parametrize("merge", [False, True])
def test_move_folder_counts_files_through_verification(move_env, merge):
    """Verification and the timestamp pass each count their own items, so a
    long byte-for-byte compare on a slow mount shows how far it has got
    instead of a bar left full from the copy."""
    from move import move_folder

    env = move_env
    if merge:
        (env["dst"] / "src").mkdir()
    calls = []
    result = move_folder(
        db=env["db"],
        folder_id=env["fid_src"],
        destination=str(env["dst"]),
        merge=merge,
        progress_cb=lambda cur, tot, fn, phase: calls.append(
            (cur, tot, fn, phase)
        ),
    )
    assert result["errors"] == []

    def counts(phase):
        return [(c[0], c[1]) for c in calls if c[3] == phase]

    local_phase = "Verifying copy"
    verify = counts(local_phase)
    assert verify[0] == (0, 3)
    assert verify[-1] == (3, 3)
    assert [cur for cur, _ in verify] == sorted(cur for cur, _ in verify)
    named = {c[2] for c in calls if c[3] == local_phase and c[2]}
    assert named == {"bird1.jpg", "bird1.xmp", "bird2.jpg"}

    timestamps = counts("Checking timestamps")
    assert timestamps[0] == (0, 2)
    assert timestamps[-1] == (2, 2)

    # A single operation with nothing to count reports no total rather than
    # a full bar.
    assert set(counts("Updating catalog")) == {(0, 0)}

    # Originals are deleted one verified file at a time.
    removal = counts("Removing originals")
    assert removal[0] == (0, 3)
    assert removal[-1] == (3, 3)


@pytest.mark.parametrize("existing", [1, 3])
def test_merge_copy_progress_finishes_with_skipped_files(move_env, monkeypatch, existing):
    import shutil

    import move

    env = move_env
    destination = env["dst"] / "src"
    destination.mkdir()
    files = sorted(env["src"].iterdir())
    for path in files[:existing]:
        shutil.copy2(path, destination / path.name)

    def resume(src, dest, flags, total, progress, **kwargs):
        assert "--ignore-existing" in flags
        copied = 0
        for path in files:
            if not (destination / path.name).exists():
                shutil.copy2(path, destination / path.name)
                copied += 1
                progress(copied, total, path.name, "Copying files")
        return 0, "", False

    monkeypatch.setattr(move.folder_transfer, "_run_rsync_streamed", resume)
    calls = []
    result = move.move_folder(env["db"], env["fid_src"], str(env["dst"]), merge=True,
                              progress_cb=lambda *args: calls.append(args))
    assert not result["errors"]
    copy = [(cur, total) for cur, total, _, phase in calls if phase == "Copying files"]
    assert copy[0] == (0, 3) and copy[-1] == (3, 3)
    assert not env["src"].exists()


@pytest.mark.parametrize("merge", [False, True])
@pytest.mark.parametrize("launch_error", [
    PermissionError(13, "Permission denied"),
    OSError(7, "Argument list too long"),
])
def test_move_folder_reports_rsync_launch_failure(move_env, monkeypatch,
                                                  launch_error, merge):
    """An rsync that cannot be started (not executable, E2BIG, ...) is a
    reported move failure, not a raw exception out of ``move_folder``.

    Only ``FileNotFoundError`` used to be caught; any other ``OSError`` from
    launching rsync escaped the job. The originals and catalog stay put.
    """
    import move as move_mod

    def _cannot_start(*a, **k):
        raise launch_error

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen", _cannot_start)

    env = move_env
    if merge:
        (env["dst"] / "src").mkdir()
    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]),
        merge=merge,
    )

    assert result["moved"] == 0
    assert len(result["errors"]) == 1
    error = result["errors"][0]
    assert "rsync" in error and str(launch_error.strerror) in error
    assert "Originals untouched" in error
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird1.xmp").exists()
    folder = env["db"].conn.execute(
        "SELECT path FROM folders WHERE id = ?", (env["fid_src"],)).fetchone()
    assert folder["path"] == str(env["src"])
    # A merge target that already existed is never removed.
    assert (env["dst"] / "src").exists() is merge


def test_move_folder_progress_shutil_fallback(move_env, monkeypatch):
    """When rsync is unavailable, the shutil fallback still reports per-file
    copy progress through the same phase contract."""
    import move as move_mod

    def _no_rsync(*a, **k):
        raise FileNotFoundError("rsync")

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen", _no_rsync)

    env = move_env
    calls = []
    result = move_mod.move_folder(
        db=env["db"],
        folder_id=env["fid_src"],
        destination=str(env["dst"]),
        progress_cb=lambda cur, tot, fn, phase: calls.append(
            (cur, tot, fn, phase)
        ),
    )
    assert result["errors"] == []
    assert (env["dst"] / "src" / "bird1.jpg").exists()
    copy_calls = [c for c in calls if c[3] == "Copying files" and c[0] > 0]
    assert copy_calls, "shutil fallback reported no per-file progress"
    assert copy_calls[-1][1] == 3  # same 3-file denominator


def test_move_folder_prefers_discovered_gnu_rsync(move_env, monkeypatch):
    """Local NAS moves use discovered GNU rsync instead of a Finder app's
    bare ``rsync`` resolving to macOS openrsync."""
    import move as move_mod

    env = move_env
    captured = {}
    monkeypatch.setattr(move_mod.folder_transfer.sys, "platform", "darwin")
    monkeypatch.setattr(
        move_mod.folder_transfer, "resolve_rsync_bin", lambda configured="": "/gnu/rsync",
    )

    def fake_run(*args, **kwargs):
        captured["rsync_bin"] = kwargs.get("rsync_bin")
        return 1, "simulated failure", False

    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_run)
    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"],
        destination=str(env["dst"]),
    )

    assert captured["rsync_bin"] == "/gnu/rsync"
    assert result["moved"] == 0


def test_move_folder_windows_skips_discovered_rsync(move_env, monkeypatch):
    """Native Windows paths must not be passed to auto-discovered POSIX rsync."""
    import move as move_mod

    env = move_env
    captured = {}
    monkeypatch.setattr(move_mod.folder_transfer.sys, "platform", "win32")

    def unexpected_resolve(configured=""):
        raise AssertionError("Windows local moves must not discover rsync")

    monkeypatch.setattr(move_mod.folder_transfer, "resolve_rsync_bin", unexpected_resolve)

    def fake_run(*args, **kwargs):
        captured["rsync_bin"] = kwargs.get("rsync_bin")
        return 1, "simulated failure", False

    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_run)
    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"],
        destination=str(env["dst"]),
    )

    assert captured["rsync_bin"] == "rsync"
    assert result["moved"] == 0


def test_move_folder_stall_preserves_rsync_diagnostic(move_env, monkeypatch):
    """A watchdog timeout includes stderr's filename/root cause instead of
    replacing it with a generic 30-minute stall message."""
    import move as move_mod

    env = move_env
    monkeypatch.setattr(
        move_mod.folder_transfer,
        "_run_rsync_streamed",
        lambda *args, **kwargs: (
            -9,
            "rsync: DSC_2042.NEF: file truncated while hashing\n",
            True,
        ),
    )

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"],
        destination=str(env["dst"]),
    )

    assert result["moved"] == 0
    assert "stalled" in result["errors"][0]
    assert "DSC_2042.NEF" in result["errors"][0]
    assert "file truncated while hashing" in result["errors"][0]


def test_move_folder_shutil_fallback_preserves_dir_symlink(move_env, monkeypatch):
    """The shutil fallback (rsync unavailable) must not silently drop a
    symlinked subdirectory. os.walk doesn't recurse into one, so without
    explicit handling its contents would never reach the destination yet the
    count verification would still pass and delete the originals. The symlink
    must be recreated at the destination, matching rsync -a."""
    import move as move_mod

    env = move_env
    # A symlinked subdirectory inside the source pointing at an external dir.
    external = env["tmp_path"] / "external"
    external.mkdir()
    (external / "target.txt").write_text("payload")
    try:
        os.symlink(str(external), str(env["src"] / "linkdir"))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen",
                        lambda *a, **k: (_ for _ in ()).throw(
                            FileNotFoundError("rsync")))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )
    assert result["errors"] == []
    landing = env["dst"] / "src"
    link = landing / "linkdir"
    # The symlink is preserved as a symlink, still resolving to the payload.
    assert link.is_symlink()
    assert (link / "target.txt").read_text() == "payload"
    # External target untouched; source removed after a verified copy.
    assert (external / "target.txt").exists()
    assert not env["src"].exists()


def test_move_folder_shutil_fallback_aborts_on_unreadable_subdir(move_env, monkeypatch):
    """If the shutil fallback can't read a source subdirectory, it must abort
    the move rather than silently skip the subtree. The count verification
    would otherwise also skip it (same default walk), match, and delete the
    originals leaving the destination incomplete."""
    import move as move_mod

    env = move_env
    sub = env["src"] / "sub"
    sub.mkdir()
    (sub / "nest.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 30)

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen",
                        lambda *a, **k: (_ for _ in ()).throw(
                            FileNotFoundError("rsync")))

    # Force os.walk to surface a scandir error for the subdirectory, as it
    # would on a permission failure (default os.walk swallows this).
    real_walk = move_mod.transfer.os.walk

    def _walk_with_error(path, *a, **k):
        onerror = k.get("onerror")
        for root, dirs, files in real_walk(path, *a, **k):
            if onerror is not None and os.path.basename(root) == "sub":
                onerror(OSError(13, "Permission denied", str(sub)))
            yield root, dirs, files

    monkeypatch.setattr(move_mod.transfer.os, "walk", _walk_with_error)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )
    # Move aborted, originals preserved.
    assert result["moved"] == 0
    assert any("Copy failed" in e for e in result["errors"])
    assert env["src"].exists()
    assert (env["src"] / "bird1.jpg").exists()


def test_move_folder_shutil_fallback_preserves_dir_mode(move_env, monkeypatch):
    """The shutil fallback must preserve directory permissions on a fresh
    move (matching rsync -a / the old copytree). os.makedirs alone would
    drop a private 0700 folder down to the umask default before the source
    is deleted, permanently losing the metadata."""
    import move as move_mod

    if os.name == "nt":
        pytest.skip("POSIX directory modes not meaningful on Windows")

    env = move_env
    sub = env["src"] / "private"
    sub.mkdir()
    (sub / "secret.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 20)
    os.chmod(str(sub), 0o700)

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen",
                        lambda *a, **k: (_ for _ in ()).throw(
                            FileNotFoundError("rsync")))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )
    assert result["errors"] == []
    dest_sub = env["dst"] / "src" / "private"
    assert dest_sub.is_dir()
    assert (os.stat(str(dest_sub)).st_mode & 0o777) == 0o700
    assert not env["src"].exists()


def test_move_folder_shutil_fallback_preserves_file_symlink(move_env, monkeypatch):
    """The shutil fallback must preserve a symlinked file as a symlink rather
    than dereferencing it through copy2 (matching rsync -a). Dereferencing
    would silently replace the link with its target's bytes and could write
    through a symlinked destination entry."""
    import move as move_mod

    env = move_env
    external = env["tmp_path"] / "ext_target.txt"
    external.write_text("external payload")
    try:
        os.symlink(str(external), str(env["src"] / "alias.txt"))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen",
                        lambda *a, **k: (_ for _ in ()).throw(
                            FileNotFoundError("rsync")))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"])
    )
    assert result["errors"] == []
    dest_link = env["dst"] / "src" / "alias.txt"
    assert dest_link.is_symlink()
    # samefile compares by inode/device, so it tolerates the `\\?\` extended-length
    # prefix Windows stamps onto absolute symlink targets returned by os.readlink.
    assert os.path.samefile(str(dest_link), str(external))
    # External target untouched; source removed after a verified copy.
    assert external.read_text() == "external payload"
    assert not env["src"].exists()


def test_move_folder_fresh_move_detects_late_source_file(move_env, monkeypatch):
    """A file added to the source after the upfront file count but before
    verification — a concurrent writer race rsync's scan missed — must be
    detected before `shutil.rmtree(src_path)` would silently delete it.

    Trusting the upfront `total_files` as the source count makes this
    silently incorrect: src now holds total_files+1 files, rsync copied
    only total_files of them, dst_count equals total_files, and a stale
    count compare passes — then rmtree wipes the new source file.
    Verification must re-examine the source against the destination
    instead of reusing the pre-copy count."""
    import shutil as _shutil

    import move as move_mod

    env = move_env
    landing = env["dst"] / "src"
    assert not landing.exists()  # fresh move (no merge path)

    def _copy_then_inject(src_path, dest_path, *args, **kwargs):
        # Stand in for rsync: copy the tree as it looked when scanning began,
        # then simulate a concurrent writer adding a new file to the source
        # before verification runs.
        _shutil.copytree(src_path, dest_path)
        (env["src"] / "late_arrival.jpg").write_bytes(b"new content")
        return 0, "", False

    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", _copy_then_inject)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid_src"], destination=str(env["dst"]),
    )
    # The move must abort — assert the safety property (originals survive,
    # late arrival is not silently deleted) without coupling to the exact
    # error wording. A count-mismatch fix surfaces this differently from a
    # per-source-file presence check; both are valid signals.
    assert result["moved"] == 0
    assert result["errors"], "expected an error explaining why verification failed"
    assert (env["src"] / "late_arrival.jpg").exists(), \
        "the late source file was silently deleted"
    assert (env["src"] / "late_arrival.jpg").read_bytes() == b"new content"
    # The pre-existing source files must also still be present — a fresh
    # move that aborts at verification preserves originals.
    assert (env["src"] / "bird1.jpg").exists()
    assert (env["src"] / "bird2.jpg").exists()


class _FakeStderr:
    """rsync stderr that's empty: iterating it yields no lines, so the drain
    loop (for line in proc.stderr) ends immediately."""

    def __iter__(self):
        return iter(())


class _SilentStdout:
    """stdout that never yields a line and blocks until the process is
    killed — simulates a wedged rsync producing no progress."""

    def __init__(self, killed):
        self._killed = killed

    def __iter__(self):
        return self

    def __next__(self):
        # Block until the watchdog kills the process, then end the stream.
        self._killed.wait(timeout=5)
        raise StopIteration


class _StreamingStdout:
    """stdout that emits ``n`` file lines with a small gap between each, then
    ends — simulates a slow-but-progressing transfer."""

    def __init__(self, n, gap):
        self._remaining = n
        self._gap = gap

    def __iter__(self):
        return self

    def __next__(self):
        if self._remaining <= 0:
            raise StopIteration
        time.sleep(self._gap)
        self._remaining -= 1
        return f"DSC_{self._remaining}.NEF\n"


class _FakeProc:
    def __init__(self, stdout, returncode=0):
        self.killed = threading.Event()
        self.stdout = stdout
        self.stderr = _FakeStderr()
        self.returncode = returncode

    def kill(self):
        self.returncode = -9
        self.killed.set()

    def wait(self):
        # The streamed read loop only reaches wait() after stdout iteration
        # has ended, so the fake "process" is already done — return at once.
        return self.returncode


def test_rsync_stall_watchdog_kills_silent_process(monkeypatch):
    """A rsync that produces no output for longer than the stall window is
    treated as wedged and killed, with timed_out=True — even though no
    total-runtime cap was hit."""
    import move as move_mod
    monkeypatch.setattr(move_mod.transfer, "stop_process_tree", lambda proc: proc.kill())

    proc_holder = {}

    def _fake_popen(*_a, **_k):
        proc = _FakeProc.__new__(_FakeProc)
        proc.killed = threading.Event()
        proc.stdout = _SilentStdout(proc.killed)
        proc.stderr = _FakeStderr()
        proc.returncode = 0
        proc_holder["proc"] = proc
        return proc

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen", _fake_popen)

    rc, stderr, timed_out = move_mod._run_rsync_streamed(
        "/src", "/dst", ["--checksum"], 10, None, stall_timeout=0.3,
    )
    assert timed_out is True
    assert proc_holder["proc"].killed.is_set()


def test_rsync_streamed_runs_as_long_as_it_progresses(monkeypatch):
    """A slow transfer that keeps emitting files past the stall window is NOT
    killed: each transferred file resets the stall clock, so a copy can run
    far longer than stall_timeout as long as it keeps moving data."""
    import move as move_mod

    def _fake_popen(*_a, **_k):
        # 12 files, one every 0.1s = 1.2s total — comfortably past the
        # 1.0s stall window, so the runtime exceeds it and the watchdog
        # would fire if progress didn't reset the clock. The 10x gap of
        # per-file jitter margin (0.1s emit vs 1.0s window) keeps the
        # test robust against CI runner scheduling stalls that pushed
        # the previous 0.1s-vs-0.3s spacing over the edge on macOS.
        return _FakeProc(_StreamingStdout(n=12, gap=0.1))

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen", _fake_popen)

    seen = []
    rc, stderr, timed_out = move_mod._run_rsync_streamed(
        "/src", "/dst", ["--ignore-existing"], 12,
        lambda cur, tot, name, phase: seen.append(name),
        stall_timeout=1.0,
    )
    assert timed_out is False
    assert rc == 0
    assert len(seen) == 12  # progress reported for every transferred file


def test_rsync_streamed_cancel_check_kills_transfer(monkeypatch):
    """When ``cancel_check`` flips true the in-flight rsync subprocess is
    killed promptly instead of running to batch completion — Stop must reach
    the transfer, not wait hours for a slow 200-file batch to drain. The
    kill is reported as an ordinary nonzero exit, NOT as a stall
    (timed_out stays False): the caller distinguishes cancellation by its
    own cancel flag."""
    import move as move_mod
    monkeypatch.setattr(move_mod.transfer, "stop_process_tree", lambda proc: proc.kill())

    proc_holder = {}

    def _fake_popen(*_a, **_k):
        proc = _FakeProc.__new__(_FakeProc)
        proc.killed = threading.Event()
        proc.stdout = _SilentStdout(proc.killed)
        proc.stderr = _FakeStderr()
        proc.returncode = 0
        proc_holder["proc"] = proc
        return proc

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen", _fake_popen)

    start = time.monotonic()
    rc, stderr, timed_out = move_mod._run_rsync_streamed(
        "/src", "/dst", [], 10, None, stall_timeout=60.0,
        cancel_check=lambda: True,
    )
    elapsed = time.monotonic() - start
    assert proc_holder["proc"].killed.is_set()
    assert timed_out is False
    assert rc != 0
    # Killed on the fast cancel poll, not the 30s watchdog interval and
    # not the 60s stall window. Generous bound for slow CI schedulers.
    assert elapsed < 20, f"cancel took {elapsed:.1f}s to kill rsync"


def test_rsync_streamed_cancel_check_false_leaves_transfer_alone(monkeypatch):
    """A cancel_check that stays false must not disturb a healthy transfer:
    every file streams through progress_cb and rsync exits normally."""
    import move as move_mod

    monkeypatch.setattr(
        move_mod.transfer.subprocess, "Popen",
        lambda *_a, **_k: _FakeProc(_StreamingStdout(n=5, gap=0.05)),
    )

    seen = []
    rc, stderr, timed_out = move_mod._run_rsync_streamed(
        "/src", "/dst", [], 5,
        lambda cur, tot, name, phase: seen.append(name),
        stall_timeout=60.0, cancel_check=lambda: False,
    )
    assert rc == 0
    assert timed_out is False
    assert len(seen) == 5


@pytest.mark.skipif(not hasattr(os, "openpty"), reason="pty is POSIX-only")
def test_rsync_streamed_survives_block_buffered_rsync(tmp_path):
    """A real child that block-buffers stdout (as Apple's openrsync does when
    writing to a pipe) must still stream per-file lines to the parent and
    survive the stall watchdog. Regression test: over a pipe, openrsync's
    --out-format lines all arrive in one burst at exit, so the watchdog saw
    pure silence and killed healthy NAS transfers slower than the stall
    window. The pty keeps the child line-buffered."""
    import move as move_mod

    fake_rsync = tmp_path / "fake_rsync"
    fake_rsync.write_text(
        "#!/usr/bin/env python3\n"
        "import sys, time\n"
        "for i in range(4):\n"
        # No flush: block-buffered when stdout is a pipe, line-buffered
        # when stdout is a tty — same behavior split as openrsync.
        "    sys.stdout.write('DSC_%04d.NEF\\n' % i)\n"
        "    time.sleep(0.4)\n"
    )
    fake_rsync.chmod(0o755)

    seen = []
    rc, stderr, timed_out = move_mod._run_rsync_streamed(
        str(tmp_path / "src"), str(tmp_path / "dst"), [], 4,
        lambda cur, tot, name, phase: seen.append(name),
        rsync_bin=str(fake_rsync),
        # Total runtime (4 x 0.4s = 1.6s) exceeds the stall window, so the
        # watchdog only stays quiet if lines genuinely stream one by one.
        stall_timeout=1.2,
    )
    assert timed_out is False
    assert rc == 0
    assert seen == [f"DSC_{i:04d}.NEF" for i in range(4)]


@pytest.mark.skipif(not hasattr(os, "openpty"), reason="pty is POSIX-only")
def test_rsync_streamed_closes_pty_fds_when_popen_fails(monkeypatch):
    """If Popen raises after os.openpty() succeeded (e.g. a bad rsync_bin),
    both pty fds must be closed before the exception propagates — otherwise
    every failed invocation leaks two fds and eventually exhausts the table.
    """
    import move as move_mod

    opened = []
    real_openpty = os.openpty

    def _tracking_openpty():
        master, slave = real_openpty()
        opened.extend((master, slave))
        return master, slave

    monkeypatch.setattr(move_mod.transfer.os, "openpty", _tracking_openpty)

    def _boom(*_a, **_k):
        raise FileNotFoundError("no such rsync binary")

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen", _boom)

    with pytest.raises(FileNotFoundError):
        move_mod._run_rsync_streamed(
            "/src", "/dst", [], 4, None, rsync_bin="/nonexistent/rsync",
        )

    assert len(opened) == 2  # openpty ran, so there are fds to worry about
    for fd in opened:
        with pytest.raises(OSError):
            os.fstat(fd)  # closed: fstat on a closed fd raises EBADF


def _catalog_folder_with_current_stats(tmp_path, names=("a.jpg", "b.jpg"),
                                       root_name="shoot"):
    """A folder whose rows describe its files exactly: a scan would skip it.

    Timestamps are pinned to a fixed past value so a copy that stamps the
    destination with the current time is distinguishable from one that
    carried the source's timestamp across -- on a fast filesystem, files
    written and copied inside one test can otherwise share an mtime.
    """
    db = Database(str(tmp_path / "test.db"))
    db.set_active_workspace(db.ensure_default_workspace())

    src = tmp_path / root_name
    src.mkdir()
    dst = tmp_path / "archive"
    dst.mkdir()
    fid = workspace_folders.add_folder(db, str(src), name=root_name)

    ids = {}
    for index, name in enumerate(names):
        path_ = src / name
        path_.write_bytes(b"\xff\xd8" + b"\x00" * (64 + index))
        os.utime(path_, (1577880000, 1577880000))
        st = path_.stat()
        ids[name] = photo_ingest.add_photo(
            db, folder_id=fid, filename=name, extension=".jpg",
            file_size=st.st_size, file_mtime=st.st_mtime,
        )
    # Leave nothing else for a scan to do: with a hash and extracted
    # metadata on every row, the timestamp is the only thing that can send
    # a file back through feature computation.
    db.conn.execute(
        "UPDATE photos SET file_hash = 'hash-' || id, exif_data = '{}'")
    db.conn.commit()
    return db, src, dst, fid, ids


def _lose_timestamps_in_transfer(monkeypatch, skip=None):
    """Copy the tree's bytes without its timestamps.

    Stands in for what rsync's temp-write-then-rename does on a mount that
    stamps the renamed file with the current time (measured on macOS smbfs
    against a Synology share) — the copy is byte-for-byte correct and every
    destination file carries a fresh mtime.

    ``skip`` omits one basename from the copy, standing in for a destination
    file that never arrived or vanished before the timestamps were read.
    """
    import shutil

    import move as move_mod

    def fake_transfer(src_path, dest_spec, rsync_flags, total_files,
                      progress_cb, **kwargs):
        for root, _dirs, files in os.walk(src_path):
            rel = os.path.relpath(root, src_path)
            target = dest_spec if rel == "." else os.path.join(dest_spec, rel)
            os.makedirs(target, exist_ok=True)
            for fn in files:
                if fn == skip:
                    continue
                # copyfile, not copy2: bytes land, timestamps do not.
                shutil.copyfile(os.path.join(root, fn),
                                os.path.join(target, fn))
        return 0, "", False

    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_transfer)


def _count_feature_computations(monkeypatch):
    """Record every file the scanner recomputes hash/phash for."""
    import scanner

    computed = []
    real = scanner.hashing._compute_file_features

    def counting(path_str, verified=None):
        computed.append(os.path.basename(path_str))
        return real(path_str, verified)

    monkeypatch.setattr(scanner.features, "_compute_file_features", counting)
    return computed


def test_move_folder_restamps_mtimes_a_copy_did_not_preserve(tmp_path, monkeypatch):
    """A timestamp the copy dropped is re-read from the destination.

    Without this the catalog describes an mtime no file on disk has, and
    the next incremental scan re-hashes the whole folder to find out
    nothing changed.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    _lose_timestamps_in_transfer(monkeypatch)

    result = move_folder(db=db, folder_id=fid, destination=str(dst))

    assert result["errors"] == []
    assert result["mtimes_refreshed"] == len(ids)
    landing = dst / "shoot"
    for name, photo_id in ids.items():
        row = db.conn.execute(
            "SELECT file_mtime FROM photos WHERE id = ?", (photo_id,)
        ).fetchone()
        assert row["file_mtime"] == os.stat(landing / name).st_mtime
        assert row["file_mtime"] != 1577880000


def test_scan_after_a_timestamp_losing_move_recomputes_nothing(tmp_path, monkeypatch):
    """The point of the re-stamp: the next scan skips the moved files."""
    import scanner
    from move import move_folder

    db, _src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    _lose_timestamps_in_transfer(monkeypatch)
    move_folder(db=db, folder_id=fid, destination=str(dst))

    computed = _count_feature_computations(monkeypatch)
    scanner.scan(str(dst / "shoot"), db, options=ScanOptions(incremental=True))

    assert computed == []


def test_move_folder_leaves_a_source_edited_since_its_last_scan_stale(
        tmp_path, monkeypatch):
    """A row that no longer describes its source keeps its stale timestamp.

    Adopting the destination's timestamp there would make the row look
    current while its hash and metadata still described the pre-edit bytes,
    and no later scan would ever revisit it.
    """
    import scanner
    from move import move_folder

    db, src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    edited = src / "a.jpg"
    size = edited.stat().st_size
    edited.write_bytes(b"\xff\xd8" + b"\x01" * (size - 2))
    os.utime(edited, (1600000000, 1600000000))
    stale = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id = ?", (ids["a.jpg"],)
    ).fetchone()["file_mtime"]

    _lose_timestamps_in_transfer(monkeypatch)
    result = move_folder(db=db, folder_id=fid, destination=str(dst))

    # Only the untouched photo is re-stamped.
    assert result["mtimes_refreshed"] == 1
    assert db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id = ?", (ids["a.jpg"],)
    ).fetchone()["file_mtime"] == stale

    computed = _count_feature_computations(monkeypatch)
    scanner.scan(str(dst / "shoot"), db, options=ScanOptions(incremental=True))
    assert computed == ["a.jpg"]


def test_move_folder_leaves_preserved_timestamps_alone(tmp_path):
    """A copy that carried the timestamps across needs no catalog write."""
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)

    result = move_folder(db=db, folder_id=fid, destination=str(dst))

    assert result["errors"] == []
    assert result["mtimes_refreshed"] == 0
    for name, photo_id in ids.items():
        row = db.conn.execute(
            "SELECT file_mtime FROM photos WHERE id = ?", (photo_id,)
        ).fetchone()
        assert row["file_mtime"] == 1577880000
        assert os.stat(dst / "shoot" / name).st_mtime == 1577880000


def test_tracked_merge_restamps_mtimes_a_copy_did_not_preserve(
        tmp_path, monkeypatch):
    """The send-to-NAS shape re-stamps too.

    A merge into a tracked archive reconciles the staged rows into the
    archive instead of cascading their folder path. The reconcile
    reparents those rows rather than recreating them, so timestamps
    planned before it still land on the right rows afterwards -- and the
    archive's own photos, which never moved, are left alone.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    landing = dst / "shoot"
    landing.mkdir()
    (landing / "prior.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 50)
    fid_archive = workspace_folders.add_folder(db, str(landing), name="shoot")
    prior = photo_ingest.add_photo(db, folder_id=fid_archive, filename="prior.jpg",
                         extension=".jpg", file_size=52, file_mtime=3.0)

    _lose_timestamps_in_transfer(monkeypatch)
    result = move_folder(db=db, folder_id=fid, destination=str(dst),
                         merge=True, allow_tracked_merge=True)

    assert result["errors"] == []
    assert result["mtimes_refreshed"] == len(ids)
    for name, photo_id in ids.items():
        row = db.conn.execute(
            "SELECT file_mtime FROM photos WHERE id = ?", (photo_id,)
        ).fetchone()
        assert row["file_mtime"] == os.stat(landing / name).st_mtime
    # Never moved, never re-stamped.
    assert db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id = ?", (prior,)
    ).fetchone()["file_mtime"] == 3.0


def test_mtime_plan_ignores_a_sibling_tree_a_like_pattern_would_match(
        tmp_path, monkeypatch):
    """A folder name containing ``_`` must not drag in sibling subtrees.

    ``LIKE '<src>/%'`` reads ``_`` as "any character", so ``shoot_1/%`` also
    matches ``shootX1/sub`` — and that row resolves through ``..`` to a file
    outside the destination this move wrote. Re-stamping it would hand an
    untouched photo the timestamp of an unrelated file.
    """
    from move import move_folder

    db, _src, dst, fid, _ids = _catalog_folder_with_current_stats(
        tmp_path, names=("a.jpg", "b.jpg"), root_name="shoot_1")

    # Sibling tree the wildcard would sweep in, catalogued accurately.
    decoy_dir = tmp_path / "shootX1" / "sub"
    decoy_dir.mkdir(parents=True)
    decoy = decoy_dir / "decoy.jpg"
    decoy.write_bytes(b"\xff\xd8" + b"\x00" * 64)
    os.utime(decoy, (1577880000, 1577880000))
    fid_decoy = workspace_folders.add_folder(db, str(decoy_dir), name="sub")
    decoy_id = photo_ingest.add_photo(
        db, folder_id=fid_decoy, filename="decoy.jpg", extension=".jpg",
        file_size=decoy.stat().st_size, file_mtime=decoy.stat().st_mtime)

    # The file the escaped path would land on: same size, different mtime.
    escaped = dst / "shootX1" / "sub"
    escaped.mkdir(parents=True)
    (escaped / "decoy.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 64)
    os.utime(escaped / "decoy.jpg", (1600000000, 1600000000))

    _lose_timestamps_in_transfer(monkeypatch)
    result = move_folder(db=db, folder_id=fid, destination=str(dst))

    assert result["errors"] == []
    assert db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id = ?", (decoy_id,)
    ).fetchone()["file_mtime"] == 1577880000


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="A literal backslash in a folder name is only possible on POSIX — "
    "on Windows it is a path separator, so the two trees under test would "
    "resolve to the same directory and could not be distinct.",
)
def test_mtime_plan_ignores_a_posix_backslash_path_collision(tmp_path):
    """A POSIX folder named ``shoot\\1`` must not sweep in ``shoot/1``.

    The SQL prefilter normalizes ``\\`` to ``/`` on every platform, and ``\\``
    is a legal POSIX filename character, so those two distinct trees share a
    normalized prefix. They can also agree on a relative path, which without
    a real containment check lets a photo that never moved be re-stamped
    from a file under the destination.

    Exercises the planner directly rather than a whole ``move_folder``: the
    same normalization lives in ``db.moves_merge.move_folder_path``'s cascade, where
    this layout raises ``UNIQUE constraint failed: folders.path`` on ``main``
    today. That is a pre-existing bug in a different module — this test pins
    the planner's own behavior without depending on it.
    """
    import move as move_mod

    db = Database(str(tmp_path / "test.db"))
    db.set_active_workspace(db.ensure_default_workspace())

    def _add(folder_id, directory, name, mtime=1577880000):
        path_ = directory / name
        path_.write_bytes(b"\xff\xd8" + b"\x00" * 64)
        os.utime(path_, (mtime, mtime))
        st = path_.stat()
        return photo_ingest.add_photo(db, folder_id=folder_id, filename=name,
                            extension=".jpg", file_size=st.st_size,
                            file_mtime=st.st_mtime)

    # The tree being moved: one directory whose NAME contains a backslash.
    src = tmp_path / "shoot\\1"
    sub = src / "sub"
    sub.mkdir(parents=True)
    fid = workspace_folders.add_folder(db, str(src), name="shoot\\1")
    fid_sub = workspace_folders.add_folder(db, str(sub), name="sub", parent_id=fid)
    moved_id = _add(fid_sub, sub, "d.jpg")

    # Unrelated tree that normalizes to the same prefix, at the same relative
    # path so the escaped lookup would find a same-sized file.
    decoy_dir = tmp_path / "shoot" / "1" / "sub"
    decoy_dir.mkdir(parents=True)
    fid_decoy = workspace_folders.add_folder(db, str(decoy_dir), name="sub")
    decoy_id = _add(fid_decoy, decoy_dir, "d.jpg")

    # The copy as the transfer left it: same bytes, a fresh timestamp.
    dest = tmp_path / "archive" / "shoot\\1"
    (dest / "sub").mkdir(parents=True)
    (dest / "sub" / "d.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 64)
    os.utime(dest / "sub" / "d.jpg", (1600000000, 1600000000))

    updates, problem = move_mod._plan_moved_file_mtimes(
        db, str(src), str(dest))

    assert problem is None
    assert [u[1] for u in updates] == [moved_id]
    assert decoy_id not in [u[1] for u in updates]


def test_move_folder_tolerates_a_catalog_row_whose_source_is_gone(
        tmp_path, monkeypatch):
    """A stale row is skipped, not treated as a missing copy.

    Verification walks the source tree, so it never vouched for a row whose
    file was deleted outside Vireo. Aborting on those would make an
    unrelated stale row block every future move of the folder.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    ghost = photo_ingest.add_photo(db, folder_id=fid, filename="ghost.jpg", extension=".jpg",
                         file_size=66, file_mtime=1577880000)

    _lose_timestamps_in_transfer(monkeypatch)
    result = move_folder(db=db, folder_id=fid, destination=str(dst))

    assert result["errors"] == []
    assert result["mtimes_refreshed"] == len(ids)
    assert db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id = ?", (ghost,)
    ).fetchone()["file_mtime"] == 1577880000


def test_timestamp_plan_runs_before_the_copy_is_verified(tmp_path, monkeypatch):
    """Verification must remain the last thing that touches the destination.

    The plan stats every photo on both sides — minutes on a network mount.
    Run after verification, those minutes would land in the one window where
    a destination file going missing is never noticed before the originals
    are deleted. Run before it, the byte-level check still has the
    final word and nothing is owed a second pass.
    """
    import move as move_mod

    db, _src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    order = []
    real_plan = move_mod._plan_moved_file_mtimes
    real_verify = move_mod._first_missing_source_file

    def traced_plan(*a, **kw):
        order.append("plan")
        return real_plan(*a, **kw)

    def traced_verify(*a, **kw):
        order.append("verify")
        return real_verify(*a, **kw)

    monkeypatch.setattr(move_mod.folder_transfer, "_plan_moved_file_mtimes", traced_plan)
    monkeypatch.setattr(move_mod.folder_transfer, "_first_missing_source_file", traced_verify)
    _lose_timestamps_in_transfer(monkeypatch)

    result = move_mod.move_folder(db=db, folder_id=fid, destination=str(dst),
                                 merge=True)

    assert result["errors"] == []
    assert order == ["plan", "verify"]


def test_a_copy_lost_during_planning_still_aborts_the_move(
        tmp_path, monkeypatch):
    """Anything lost while timestamps are read is caught by verification.

    Covers the files the plan itself never looks at — an ``.xmp`` sidecar is
    not a catalog row — which is the reason the plan cannot be the thing
    standing between the copy and the delete.
    """
    import move as move_mod

    db, src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    (src / "a.xmp").write_text("<xmp/>")
    real_plan = move_mod._plan_moved_file_mtimes

    def plan_then_lose_a_sidecar(*a, **kw):
        result = real_plan(*a, **kw)
        # As if the share dropped the file mid-pass, mount still healthy.
        (dst / "shoot" / "a.xmp").unlink()
        return result

    monkeypatch.setattr(move_mod.folder_transfer, "_plan_moved_file_mtimes",
                        plan_then_lose_a_sidecar)
    _lose_timestamps_in_transfer(monkeypatch)

    result = move_mod.move_folder(db=db, folder_id=fid, destination=str(dst),
                                 merge=True)

    assert result["moved"] == 0
    assert any("Originals preserved" in e for e in result["errors"])
    assert (src / "a.xmp").exists()
    assert (src / "a.jpg").exists()
    assert db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (fid,)
    ).fetchone()["path"] == str(src)


def test_mtime_plan_reports_an_unreadable_destination_file(tmp_path):
    """The plan fails fast rather than reading bytes it already knows are gone.

    Verification would catch this anyway; reporting it here just spares a
    full byte-for-byte pass over a destination already known to be
    incomplete. A missing *source*, by contrast, is a stale catalog row that
    verification never vouched for, and must not block the move.
    """
    import move as move_mod

    db, src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    landing = dst / "shoot"
    landing.mkdir()
    for name in ("a.jpg", "b.jpg"):
        (landing / name).write_bytes((src / name).read_bytes())

    updates, problem = move_mod._plan_moved_file_mtimes(
        db, str(src), str(landing))
    assert problem is None
    assert len(updates) == len(ids)

    (landing / "a.jpg").unlink()
    updates, problem = move_mod._plan_moved_file_mtimes(
        db, str(src), str(landing))
    assert str(landing / "a.jpg") in problem
    assert "unreadable" in problem
    assert updates == []


def test_a_failed_fresh_move_leaves_no_partial_destination(
        tmp_path, monkeypatch):
    """All-or-nothing survives the early return.

    The fresh-move contract is that a failure leaves nothing behind, so a
    retry is another fresh move rather than one that demands a merge. The
    count check downstream removes the tree it created; this earlier exit
    has to do the same.
    """
    from move import move_folder

    db, src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    _lose_timestamps_in_transfer(monkeypatch, skip="a.jpg")

    result = move_folder(db=db, folder_id=fid, destination=str(dst))

    assert result["moved"] == 0
    assert any("Originals preserved" in e for e in result["errors"])
    assert not (dst / "shoot").exists()
    assert (src / "a.jpg").exists()
    assert (src / "b.jpg").exists()


def test_a_failed_merge_never_removes_a_pre_existing_destination(
        tmp_path, monkeypatch):
    """...but a destination we did not create is not ours to delete.

    A merge target can hold the user's own files, so the cleanup above must
    not fire for one.
    """
    from move import move_folder

    db, src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    landing = dst / "shoot"
    landing.mkdir()
    (landing / "theirs.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 32)

    _lose_timestamps_in_transfer(monkeypatch, skip="a.jpg")
    result = move_folder(db=db, folder_id=fid, destination=str(dst),
                         merge=True)

    assert result["moved"] == 0
    assert (landing / "theirs.jpg").exists()
    assert (src / "a.jpg").exists()


def test_restamping_carries_the_working_copy_markers_along(
        tmp_path, monkeypatch):
    """Markers pinned to the corrected timestamp move with it.

    ``working_copy_evicted_mtime`` and ``working_copy_failed_mtime`` both
    record the ``file_mtime`` a decision was made against. Correcting
    ``file_mtime`` alone would read as "the file changed", so every moved
    folder would re-read its RAWs over the NAS to regenerate renditions the
    quota dropped on purpose, and to retry extractions that will fail again.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    evicted, failed = ids["a.jpg"], ids["b.jpg"]
    db.conn.execute(
        "UPDATE photos SET working_copy_path = NULL,"
        " working_copy_evicted_mtime = file_mtime WHERE id = ?", (evicted,))
    db.conn.execute(
        "UPDATE photos SET working_copy_failed_at = datetime('now'),"
        " working_copy_failed_mtime = file_mtime WHERE id = ?", (failed,))
    db.conn.commit()

    _lose_timestamps_in_transfer(monkeypatch)
    result = move_folder(db=db, folder_id=fid, destination=str(dst))
    assert result["errors"] == []

    rows = {r["id"]: r for r in db.conn.execute(
        "SELECT id, file_mtime, working_copy_evicted_mtime,"
        " working_copy_failed_mtime FROM photos").fetchall()}
    # Still pinned: the bytes never changed, so the decisions still hold.
    assert (rows[evicted]["working_copy_evicted_mtime"]
            == rows[evicted]["file_mtime"] != 1577880000)
    assert (rows[failed]["working_copy_failed_mtime"]
            == rows[failed]["file_mtime"] != 1577880000)


def test_restamping_leaves_unrelated_marker_timestamps_alone(
        tmp_path, monkeypatch):
    """A marker recorded against some other timestamp is not ours to move.

    Only a marker pinned to the exact timestamp being corrected describes
    the same state; anything else — including the ``-1`` sentinel used when
    a row had no mtime at all — was decided against something this
    correction knows nothing about.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    db.conn.execute(
        "UPDATE photos SET working_copy_evicted_mtime = -1,"
        " working_copy_failed_mtime = 12345.0 WHERE id = ?", (ids["a.jpg"],))
    db.conn.commit()

    _lose_timestamps_in_transfer(monkeypatch)
    assert move_folder(db=db, folder_id=fid,
                       destination=str(dst))["errors"] == []

    row = db.conn.execute(
        "SELECT file_mtime, working_copy_evicted_mtime,"
        " working_copy_failed_mtime FROM photos WHERE id = ?",
        (ids["a.jpg"],)).fetchone()
    assert row["file_mtime"] != 1577880000
    assert row["working_copy_evicted_mtime"] == -1
    assert row["working_copy_failed_mtime"] == 12345.0


def test_a_differently_sized_copy_stops_a_fresh_move(tmp_path, monkeypatch):
    """A damaged copy is reported, not skipped.

    A fresh local move verifies by file count, so a truncated or replaced
    destination file passes that check. The timestamp pass is the only thing
    that compares sizes, and skipping the row would let the rmtree delete
    the intact original.
    """
    import move as move_mod

    db, src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    real = move_mod._run_rsync_streamed

    def truncating_transfer(src_path, dest_spec, rsync_flags, total_files,
                            progress_cb, **kwargs):
        import shutil
        os.makedirs(dest_spec, exist_ok=True)
        for name in os.listdir(src_path):
            shutil.copyfile(os.path.join(src_path, name),
                            os.path.join(dest_spec, name))
        # As if the copy were truncated after rsync reported success.
        with open(os.path.join(dest_spec, "a.jpg"), "wb") as handle:
            handle.write(b"\xff\xd8")
        return 0, "", False

    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", truncating_transfer)
    result = move_mod.move_folder(db=db, folder_id=fid, destination=str(dst))

    assert result["moved"] == 0
    assert any("does not match the source's size" in e
               for e in result["errors"])
    assert (src / "a.jpg").exists()
    assert (dst / "shoot" / "a.jpg").read_bytes() == b"\xff\xd8"


def test_a_destination_truncated_after_planning_stops_a_fresh_move(
        tmp_path, monkeypatch):
    """A destination file truncated after the planning pass is caught.

    ``_plan_moved_file_mtimes`` stats every catalogued photo sequentially,
    and on a network mount that takes minutes. A destination photo stat'd
    early in the pass could be truncated or replaced while the pass keeps
    working through the rest of the tree — the pass's later iterations
    never revisit it, and a count-only fresh-move verification would still
    match, so ``rmtree(src)`` would delete the intact original. Per-file
    size verification is the last thing that touches the destination
    before the catalog update, closing that window.
    """
    import move as move_mod

    db, src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    transfer_dest = dst / "shoot"
    real_plan = move_mod._plan_moved_file_mtimes

    def plan_then_truncate(db_, src_path, dest_path, **kwargs):
        result = real_plan(db_, src_path, dest_path, **kwargs)
        # As if the mount truncated a.jpg after the planning pass had
        # already stat'd it and moved on.
        with open(os.path.join(dest_path, "a.jpg"), "wb") as handle:
            handle.write(b"\xff\xd8")
        return result

    monkeypatch.setattr(move_mod.folder_transfer, "_plan_moved_file_mtimes", plan_then_truncate)
    _lose_timestamps_in_transfer(monkeypatch)
    result = move_mod.move_folder(db=db, folder_id=fid, destination=str(dst))

    assert result["moved"] == 0
    assert any("size mismatch" in e for e in result["errors"])
    # A different destination file could belong to another writer.
    assert (src / "a.jpg").exists()
    assert (src / "b.jpg").exists()
    assert (transfer_dest / "a.jpg").read_bytes() == b"\xff\xd8"


def test_restamping_carries_the_offline_cache_row(tmp_path, monkeypatch):
    """A cached original stays fresh across the correction.

    ``offline_originals.source_mtime`` records the ``file_mtime`` its cached
    copy was taken from. Leaving it behind would mark every cached original
    stale and have the next cache preparation re-copy bytes that never
    changed — over the same slow link this PR exists to spare.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    kept, unrelated = ids["a.jpg"], ids["b.jpg"]
    size = db.conn.execute("SELECT file_size FROM photos WHERE id = ?",
                           (kept,)).fetchone()["file_size"]
    db.conn.execute(
        "INSERT INTO offline_originals (photo_id, original_path, source_size,"
        " source_mtime, cached_at, status)"
        " VALUES (?, ?, ?, ?, datetime('now'), 'ready')",
        (kept, "offline/a.jpg", size, 1577880000))
    # Pinned to some other timestamp: not this correction's to move.
    db.conn.execute(
        "INSERT INTO offline_originals (photo_id, original_path, source_size,"
        " source_mtime, cached_at, status)"
        " VALUES (?, ?, ?, ?, datetime('now'), 'ready')",
        (unrelated, "offline/b.jpg", size, 999.0))
    db.conn.commit()

    _lose_timestamps_in_transfer(monkeypatch)
    assert move_folder(db=db, folder_id=fid,
                       destination=str(dst))["errors"] == []

    rows = {r["photo_id"]: r["source_mtime"] for r in db.conn.execute(
        "SELECT photo_id, source_mtime FROM offline_originals").fetchall()}
    fresh = db.conn.execute("SELECT file_mtime FROM photos WHERE id = ?",
                            (kept,)).fetchone()["file_mtime"]
    assert rows[kept] == fresh != 1577880000
    assert rows[unrelated] == 999.0


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Relative file symlinks in a catalog are a POSIX concern here; "
    "Windows needs privileges to create them and the scanner path differs.",
)
def test_a_symlinked_photo_row_is_never_restamped(tmp_path, monkeypatch):
    """A relative symlink resolves differently once it has moved.

    ``os.stat`` follows the link, so the planner would read whatever the
    destination-side target happens to be. If that is a same-sized file the
    re-stamp would tell the incremental scanner that bytes it has never seen
    are unchanged, leaving the row's hash and metadata on the wrong file.
    """
    import move as move_mod

    db, src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)

    # 'link.jpg' points at 'target.jpg' *relatively*, so it resolves to a
    # different file at the source than at the destination.
    (src / "target.jpg").write_bytes(b"\xff\xd8" + b"\x00" * 64)
    os.utime(src / "target.jpg", (1577880000, 1577880000))
    os.symlink("target.jpg", src / "link.jpg")
    st = os.stat(src / "link.jpg")
    link_id = photo_ingest.add_photo(db, folder_id=fid, filename="link.jpg",
                           extension=".jpg", file_size=st.st_size,
                           file_mtime=st.st_mtime)
    db.conn.execute("UPDATE photos SET file_hash = 'hash-' || id,"
                    " exif_data = '{}' WHERE id = ?", (link_id,))
    db.conn.commit()

    landing = dst / "shoot"
    landing.mkdir()
    for name in ("a.jpg", "b.jpg", "target.jpg"):
        (landing / name).write_bytes((src / name).read_bytes())
    # The destination-side target: same size, different bytes and timestamp.
    os.utime(landing / "target.jpg", (1600000000, 1600000000))
    os.symlink("target.jpg", landing / "link.jpg")

    updates, problem = move_mod._plan_moved_file_mtimes(
        db, str(src), str(landing))

    assert problem is None
    assert link_id not in [u[1] for u in updates]
    assert sorted(u[1] for u in updates) == sorted(ids.values())


def test_restamped_photo_thumbnails_stay_fresh(tmp_path, monkeypatch):
    """A cached thumbnail is touched to the corrected mtime.

    ``generate_thumbnail`` pegs its output's file mtime to the source's
    ``file_mtime`` so the endpoint's ``cached_mtime >= file_mtime`` check
    treats it as fresh on the next request. Advancing ``file_mtime`` here
    without touching the thumbnail would mark every cached thumbnail in the
    moved folder stale, and the first fetch of each would regenerate it --
    for pixels that describe the same unchanged bytes.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    thumb_dir = tmp_path / "thumbs"
    thumb_dir.mkdir()
    thumb_files = {}
    for pid in ids.values():
        thumb_name = f"{pid}.jpg"
        thumb = thumb_dir / thumb_name
        thumb.write_bytes(b"\xff\xd8thumb")
        os.utime(thumb, (1577880000, 1577880000))
        db.conn.execute("UPDATE photos SET thumb_path = ? WHERE id = ?",
                        (thumb_name, pid))
        thumb_files[pid] = thumb
    db.conn.commit()

    _lose_timestamps_in_transfer(monkeypatch)
    result = move_folder(db=db, folder_id=fid, destination=str(dst),
                         thumb_cache_dir=str(thumb_dir))
    assert result["errors"] == []

    for pid, thumb in thumb_files.items():
        fresh = db.conn.execute(
            "SELECT file_mtime FROM photos WHERE id = ?",
            (pid,)).fetchone()["file_mtime"]
        assert fresh != 1577880000
        # Freshness invariant: cached mtime >= source file_mtime.
        assert os.path.getmtime(str(thumb)) >= fresh


def test_thumbnail_touch_without_thumb_cache_dir_is_a_no_op(tmp_path, monkeypatch):
    """Callers that don't pass ``thumb_cache_dir`` see the pre-fix behavior.

    Not every caller has the thumbnail cache directory to hand, and a
    missing one is not a reason to fail the move. The touch pass is
    strictly opt-in, so leaving the argument off keeps the on-disk
    thumbnails untouched -- the worst case is a one-shot regeneration on
    next access, exactly what happens on ``main`` today.
    """
    from move import move_folder

    db, _src, dst, fid, ids = _catalog_folder_with_current_stats(tmp_path)
    thumb_dir = tmp_path / "thumbs"
    thumb_dir.mkdir()
    thumb = thumb_dir / f"{ids['a.jpg']}.jpg"
    thumb.write_bytes(b"\xff\xd8thumb")
    os.utime(thumb, (1577880000, 1577880000))
    db.conn.execute("UPDATE photos SET thumb_path = ? WHERE id = ?",
                    (thumb.name, ids["a.jpg"]))
    db.conn.commit()

    _lose_timestamps_in_transfer(monkeypatch)
    result = move_folder(db=db, folder_id=fid, destination=str(dst))
    assert result["errors"] == []
    # No touch requested, so the thumbnail keeps its original mtime.
    assert os.path.getmtime(str(thumb)) == 1577880000


def test_thumbnail_alignment_never_fails_a_committed_move(
        tmp_path, monkeypatch):
    """Nothing after the catalog commit may fail the move.

    The thumbnail pass runs once the folder paths and mtimes are already
    committed, so an exception escaping it would leave the catalog pointing
    at the destination, the originals still at the source, and the move
    reported failed. A stale thumbnail is not worth that half-state.
    """
    import move as move_mod

    db, src, dst, fid, _ids = _catalog_folder_with_current_stats(tmp_path)
    thumb_dir = tmp_path / "thumbs"
    thumb_dir.mkdir()
    db.conn.execute("UPDATE photos SET thumb_path = 't.jpg'")
    db.conn.commit()

    def explode(*_a, **_kw):
        raise sqlite3.OperationalError("too many SQL variables")

    monkeypatch.setattr(move_mod.folder_catalog, "_chunks", explode)
    _lose_timestamps_in_transfer(monkeypatch)

    result = move_mod.move_folder(db=db, folder_id=fid, destination=str(dst),
                                 thumb_cache_dir=str(thumb_dir))

    assert result["errors"] == []
    assert result["moved"] >= 1
    # The move completed: originals gone, catalog at the destination.
    assert not src.exists()
    assert db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (fid,)
    ).fetchone()["path"] == str(dst / "shoot")


def test_thumbnail_lookup_is_chunked_under_the_sqlite_bind_limit(tmp_path):
    """Photo ids are bound in bounded chunks, not one variable per photo."""
    import move as move_mod

    seen = []
    for chunk in move_mod.folder_catalog._chunks(list(range(2500))):
        seen.append(len(chunk))
    assert max(seen) <= 999
    assert sum(seen) == 2500


def test_missing_original_is_not_counted_already_in_place(move_env):
    from move import move_photos

    env = move_env
    (env["src"] / "bird1.jpg").unlink()
    result = move_photos(env["db"], [env["p1"]], str(env["src"]))
    assert result["already_in_place"] == 0
    assert result["moved"] == 0
    assert any("source file missing" in error for error in result["errors"])


def test_date_move_reports_photos_already_in_each_destination(tmp_path):
    from move import move_folder_by_date

    archive = tmp_path / "archive"
    date = archive / "2026-07-12"
    date.mkdir(parents=True)
    (date / "bird.jpg").write_bytes(b"bird")
    with Database(str(tmp_path / "catalog.db")) as db:
        root_id = workspace_folders.add_folder(db, str(archive))
        date_id = workspace_folders.add_folder(db, str(date), parent_id=root_id)
        photo_ingest.add_photo(db, date_id, "bird.jpg", ".jpg", 4, 1.0, timestamp="2026-07-12T09:30:00")
        result = move_folder_by_date(db, root_id, str(archive), "%Y-%m-%d")
        assert result["errors"] == []
        assert result["moved"] == 0
        assert result["already_in_place"] == 1
        assert result["destinations"][0]["already_in_place"] == 1


def test_photo_move_checks_directory_identity_once_per_folder(move_env, monkeypatch):
    import move

    calls = []
    original = move._is_same_directory
    def counted(*args):
        calls.append(args)
        return original(*args)
    monkeypatch.setattr(move.photos, "_is_same_directory", counted)
    env = move_env
    result = move.move_photos(env["db"], [env["p1"], env["p2"]], str(env["dst"]))
    assert result["moved"] == 2
    assert len(calls) == 1


@pytest.mark.parametrize('mode', ['nas', 'fallback', 'corrupt', 'fallback_corrupt'])
def test_mounted_checksum_move_deletes_originals_only_after_verification(move_env, monkeypatch, mode):
    """Exercise the entire copy -> verify -> catalog -> delete boundary."""
    import move.folder_transfer as ft
    import move.mounted_verify as mv
    from move import move_folder

    binary = mv.resolve_rsync_bin()
    if binary is None:
        pytest.skip('GNU rsync is not installed')
    env = move_env
    remote = {'host': 'nas', 'user': 'user', 'verify_path': '/Photos/src',
              'rsync_bin': binary, 'ssh_bin': 'ssh'}
    monkeypatch.setattr(ft, 'mounted_verification_target', lambda *a: (remote, None))
    monkeypatch.setattr(mv, '_probe_matches', lambda *a: not mode.startswith('fallback'))
    monkeypatch.setattr(mv, 'rsync_dest_spec', lambda *a: str(env['dst'] / 'src'))
    original_copy = ft._FolderTransfer.copy_tree

    def copy_then_corrupt(transfer):
        result = original_copy(transfer)
        if 'corrupt' in mode:
            landed = env['dst'] / 'src' / 'bird1.jpg'
            landed.write_bytes(b'x' * landed.stat().st_size)
        return result

    monkeypatch.setattr(ft._FolderTransfer, 'copy_tree', copy_then_corrupt)
    result = move_folder(env['db'], env['fid_src'], str(env['dst']))
    if 'corrupt' in mode:
        assert result['errors'] and result['moved'] == 0
        assert (env['src'] / 'bird1.jpg').exists()
        assert env['db'].folders.get(env['fid_src'])['path'] == str(env['src'])
    else:
        assert not result['errors'] and result['moved'] == 2
        assert not env['src'].exists()
        assert env['db'].folders.get(env['fid_src'])['path'] == str(env['dst'] / 'src')


def test_creation_time_platform_preserves_originals_and_catalog_on_corruption(move_env, monkeypatch):
    """Windows-style timestamp semantics must select full byte verification."""
    import move.folder_transfer as ft
    import move.mounted_verify as mv
    from move import move_folder

    env = move_env
    monkeypatch.setattr(mv, '_supports_destination_change_tracking', lambda: False)
    monkeypatch.setattr(mv, '_probe_matches', lambda *a: pytest.fail('must not use SSH'))
    monkeypatch.setattr(env['db'], 'effective_config', lambda: {'remote_targets': [{
        'host': 'nas', 'user': 'user', 'remote_path': '/Photos',
        'mount_path': str(env['dst']),
    }]})

    def no_rsync(*a, **k):
        raise FileNotFoundError()

    monkeypatch.setattr(ft, '_run_rsync_streamed', no_rsync)
    original_copy = ft._FolderTransfer.copy_tree

    def copy_then_corrupt(transfer):
        result = original_copy(transfer)
        landed = env['dst'] / 'src' / 'bird1.jpg'
        before = landed.stat()
        landed.write_bytes(b'x' * before.st_size)
        os.utime(landed, ns=(before.st_atime_ns, before.st_mtime_ns))
        return result

    monkeypatch.setattr(ft._FolderTransfer, 'copy_tree', copy_then_corrupt)
    result = move_folder(env['db'], env['fid_src'], str(env['dst']))
    assert result['moved'] == 0 and result['errors']
    assert any("'bird1.jpg' contents differ at destination" in e for e in result['errors'])
    assert (env['src'] / 'bird1.jpg').read_bytes() == b"\xff\xd8" + b"\x00" * 100
    # Preserve both versions when their contents differ.
    assert (env["dst"] / "src" / "bird1.jpg").read_bytes() == b"x" * 102
    assert env['db'].folders.get(env['fid_src'])['path'] == str(env['src'])
    assert env['db'].photos.get(env['p1'])['folder_id'] == env['fid_src']


@pytest.mark.parametrize("event", ["edit photo", "edit sidecar", "lose destination"])
def test_move_photos_rechecks_files_after_catalog_update(move_env, monkeypatch, event):
    import move.photos as photos

    env = move_env
    update = photos._PhotoCatalogRewrite.update_catalog
    name = "bird1.xmp" if event == "edit sidecar" else "bird1.jpg"
    original = (env["src"] / name).read_bytes()

    def concurrent_edit(self, item):
        update(self, item)
        if event == "lose destination":
            (env["dst"] / name).unlink()
        else:
            (env["src"] / name).write_bytes(b"edit")

    monkeypatch.setattr(photos._PhotoCatalogRewrite, "update_catalog", concurrent_edit)
    result = photos.move_photos(env["db"], [env["p1"]], str(env["dst"]))
    assert result["errors"]
    expected = original if event == "lose destination" else b"edit"
    assert (env["src"] / name).read_bytes() == expected


def test_move_photos_carries_both_sidecar_styles(move_env):
    from move import move_photos

    env = move_env
    (env["src"] / "bird1.jpg.xmp").write_bytes(b"full name")
    result = move_photos(env["db"], [env["p1"]], str(env["dst"]))
    assert not result["errors"]
    assert (env["dst"] / "bird1.jpg.xmp").read_bytes() == b"full name"
    assert (env["dst"] / "bird1.xmp").read_text() == "<xmp/>"
    assert not (env["src"] / "bird1.jpg.xmp").exists()


def test_mixed_case_sibling_keeps_shared_xmp(move_env, monkeypatch):
    import move.photos as photos

    env = move_env
    monkeypatch.setattr(photos, "directory_folds_case", lambda path: True)
    (env["src"] / "BIRD1.CR3").write_bytes(b"raw")
    photo_ingest.add_photo(env["db"], folder_id=env["fid_src"], filename="BIRD1.CR3",
                           extension=".cr3", file_size=3, file_mtime=1.0)
    result = photos.move_photos(env["db"], [env["p1"]], str(env["dst"]))
    assert not result["errors"]
    assert (env["src"] / "bird1.xmp").read_text() == "<xmp/>"


def test_photo_move_refuses_unrelated_sidecar(move_env):
    from move import move_photos

    env = move_env
    orphan = env["dst"] / "bird2.jpg.xmp"
    orphan.write_bytes(b"unrelated edit")
    result = move_photos(env["db"], [env["p2"]], str(env["dst"]))
    assert result["errors"] and result["moved"] == 0
    assert orphan.read_bytes() == b"unrelated edit"
    assert (env["src"] / "bird2.jpg").exists()
